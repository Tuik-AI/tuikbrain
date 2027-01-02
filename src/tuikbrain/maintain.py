from __future__ import annotations

import logging
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any

import httpx

from tuikbrain.config import BrainConfig
from tuikbrain.connectors.composio_ingest import (
    has_composio,
    ingest_composio,
    list_composio_accounts,
)
from tuikbrain.connectors.creds import ingest_session, load_cred, set_cursor
from tuikbrain.connectors.fireflies_ingest import _get_fireflies_key, has_fireflies_oauth, ingest_fireflies
from tuikbrain.connectors.google_ingest import ingest_google
from tuikbrain.connectors.granola_ingest import _get_granola_key, has_granola_oauth, ingest_granola
from tuikbrain.connectors.notion_ingest import _get_notion_token, has_notion_oauth, ingest_notion
from tuikbrain.db import get_conn
from tuikbrain.dream import run_dream
from tuikbrain.enrich import enrich_stale
from tuikbrain.indexer import sync_vault
from tuikbrain.schema import load_schema

logger = logging.getLogger(__name__)


def _toolkit_account_snapshot(tk_res: dict[str, Any], now_iso: str) -> dict[str, Any]:
    tk_status = str(tk_res.get("status") or "unknown")
    tk_err = str(tk_res.get("error") or "")
    accounts = tk_res.get("accounts")
    if not tk_err and isinstance(accounts, dict):
        acc_errs = [
            str(ares.get("error") or "sync failed")
            for ares in accounts.values()
            if isinstance(ares, dict) and str(ares.get("status") or "").lower() in {"error", "partial_error"}
        ]
        if acc_errs:
            tk_err = "; ".join(acc_errs)
            if tk_status == "ok":
                tk_status = "partial_error"
    written_raw = tk_res.get("written") or 0
    return {
        "status": tk_status,
        "written": int(written_raw) if isinstance(written_raw, (int, float)) else 0,
        "error": tk_err[:300],
        "ts": now_iso,
    }


def _record_ingest_status(cfg: BrainConfig, native_res: dict[str, Any]) -> None:
    try:
        now_iso = datetime.now(UTC).isoformat()
        status_snapshot: dict[str, dict[str, Any]] = {}
        for name, res in native_res.items():
            if not isinstance(res, dict):
                continue
            written_raw = res.get("written") or 0
            status_snapshot[name] = {
                "status": str(res.get("status") or "unknown"),
                "written": int(written_raw) if isinstance(written_raw, (int, float)) else 0,
                "error": str(res.get("error") or "")[:300],
                "ts": now_iso,
            }
            if name == "composio" and isinstance(res.get("toolkits"), dict):
                for tk_slug, tk_res in res["toolkits"].items():
                    if isinstance(tk_res, dict):
                        status_snapshot[f"composio:{tk_slug}"] = _toolkit_account_snapshot(tk_res, now_iso)
        set_cursor(cfg, "ingest:last_status", status_snapshot)
    except Exception as exc:
        logger.debug("Failed persisting ingest:last_status snapshot: %s", exc)


def run_ingest(cfg: BrainConfig, *, embed: bool = True, force: bool = False) -> dict[str, Any]:
    native_res: dict[str, Any] = {}
    with ingest_session(cfg):
        for name, fn in (
            ("composio", ingest_composio),
            ("google", ingest_google),
            ("fireflies", ingest_fireflies),
            ("notion", ingest_notion),
            ("granola", ingest_granola),
        ):
            comp_toolkits = (native_res.get("composio") or {}).get("toolkits") or {}
            if (
                (name == "granola" and "granola_mcp" in comp_toolkits and not _get_granola_key())
                or (name == "fireflies" and "fireflies" in comp_toolkits and not _get_fireflies_key())
                or (name == "notion" and "notion" in comp_toolkits and not _get_notion_token())
            ):
                native_res[name] = {"status": "skipped", "reason": "Handled by Composio", "written": 0}
                continue
            try:
                native_res[name] = fn(cfg)
            except Exception as exc:
                native_res[name] = {"status": "error", "error": str(exc)}

    sync_res = sync_vault(cfg, embed=embed, force=force)
    _record_ingest_status(cfg, native_res)
    return {
        "native": native_res,
        "vault_sync": asdict(sync_res),
    }


def run_doctor(cfg: BrainConfig, *, check_remote: bool = False) -> dict[str, Any]:
    checks: dict[str, Any] = {
        "vault_exists": cfg.vault_path.exists(),
        "vault_path": str(cfg.vault_path),
        "schema_exists": cfg.schema_path.exists(),
        "schema_errors": [],
        "openrouter_key_set": bool(cfg.openrouter_api_key),
        "treg_token_set": bool(cfg.treg_token),
        "native_connectors": {
            "composio": has_composio(),
            "gmail": bool(load_cred("google") or has_composio()),
            "googlecalendar": bool(load_cred("google") or has_composio()),
            "outlook": has_composio(),
            "notion": bool(_get_notion_token() or has_notion_oauth() or has_composio()),
            "googledrive": has_composio(),
            "slack": has_composio(),
            "hubspot": has_composio(),
            "clickup": has_composio(),
            "google": bool(load_cred("google")),
            "fireflies": bool(_get_fireflies_key()),
            "fireflies_oauth": has_fireflies_oauth(),
            "notion_oauth": has_notion_oauth(),
            "granola_api": bool(_get_granola_key()),
            "granola_oauth": has_granola_oauth(),
        },
        "db_ok": False,
        "pgvector_ok": False,
        "stats": {},
    }

    if cfg.schema_path.exists():
        try:
            schema = load_schema(cfg.schema_path)
            checks["schema_name"] = schema.name
            checks["schema_types"] = list(schema.types.keys())
            checks["schema_errors"] = schema.validate()
        except Exception as exc:
            checks["schema_errors"] = [str(exc)]

    try:
        with get_conn(cfg) as conn:
            ext = conn.execute(
                "SELECT extname, extversion FROM pg_extension WHERE extname IN ('vector', 'pg_trgm')"
            ).fetchall()
            checks["db_ok"] = True
            checks["extensions"] = {r["extname"]: r["extversion"] for r in ext}
            checks["pgvector_ok"] = "vector" in checks["extensions"]

            counts = conn.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM pages WHERE deleted_at IS NULL) AS pages,
                    (SELECT COUNT(*) FROM pages WHERE deleted_at IS NOT NULL) AS deleted_pages,
                    (SELECT COUNT(*) FROM pages WHERE deleted_at IS NULL AND page_type = 'media') AS media_pages,
                    (SELECT COUNT(*) FROM chunks) AS chunks,
                    (SELECT COUNT(*) FROM chunks WHERE embedding IS NULL) AS unembedded_chunks,
                    (SELECT COUNT(*) FROM chunks WHERE modality = 'image' AND embedding IS NOT NULL) AS embedded_images,
                    (SELECT COUNT(*) FROM edges) AS edges,
                    (SELECT COUNT(*) FROM page_versions) AS page_versions,
                    (
                        SELECT COUNT(*) FROM open_loops ol
                        WHERE ol.status = 'open'
                          AND NOT EXISTS (
                              SELECT 1 FROM pages p
                              WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
                          )
                    ) AS open_loops,
                    (SELECT COUNT(*) FROM raw_records) AS raw_records
                """
            ).fetchone()
            checks["stats"] = dict(counts or {})
    except Exception as exc:
        checks["db_error"] = str(exc)

    if check_remote and cfg.openrouter_api_key:
        try:
            with httpx.Client(timeout=10.0) as client:
                r = client.get(
                    f"{cfg.openrouter_base_url}/key",
                    headers={"Authorization": f"Bearer {cfg.openrouter_api_key}"},
                )
                checks["openrouter_live_ok"] = r.status_code == 200
        except Exception as exc:
            checks["openrouter_live_ok"] = False
            checks["openrouter_error"] = str(exc)

    healthy = (
        checks["vault_exists"]
        and checks["db_ok"]
        and checks["pgvector_ok"]
        and checks["openrouter_key_set"]
        and not checks["schema_errors"]
    )
    checks["healthy"] = healthy
    return checks


def run_maintain(
    cfg: BrainConfig,
    *,
    enrich_limit: int | None = None,
    skip_enrich: bool = True,
    skip_dream: bool = False,
) -> dict[str, Any]:
    sync_res = sync_vault(cfg, embed=True)

    dream_res: dict[str, Any] = {}
    if not skip_dream:
        try:
            dream_res = run_dream(cfg, days=7, limit=15, apply=True)
        except Exception as exc:
            dream_res = {"status": "error", "error": str(exc)}

    orphan_pages = 0
    try:
        with get_conn(cfg) as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM pages p
                WHERE p.deleted_at IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM edges e
                      WHERE e.source_slug = p.slug OR e.target_slug = p.slug
                  )
                """
            ).fetchone()
            orphan_pages = int((row or {}).get("cnt", 0))
    except Exception as exc:
        logger.debug("Orphan page count failed during maintain: %s", exc)

    enrich_res: list[dict[str, Any]] = []
    if not skip_enrich:
        enrich_res = enrich_stale(cfg, limit=enrich_limit)

    doctor_res = run_doctor(cfg)
    return {
        "vault_sync": asdict(sync_res),
        "dream": dream_res,
        "orphan_pages": orphan_pages,
        "enrichment": enrich_res,
        "doctor": doctor_res,
    }


_ORIGIN_LABELS = {
    "granola": "Granola Meetings",
    "google": "Google",
    "gmail": "Gmail",
    "googlecalendar": "Google Calendar",
    "googlecontacts": "Google Contacts",
    "googlecontacts_other": "Google Contacts",
    "calendar_ics": "Calendar",
    "notion": "Notion",
    "fireflies": "Fireflies Meetings",
    "outlook": "Outlook",
    "googledrive": "Google Drive",
    "slack": "Slack",
    "hubspot": "HubSpot",
    "clickup": "ClickUp",
    "voice": "Voice Memos",
    "dream": "Overnight Synthesis",
    "vault": "Saved Directly",
}


def build_connected_sources_status(comp_accounts: dict[str, dict[str, Any]]) -> dict[str, bool]:
    """Compute canonical connected/disconnected status across all supported apps."""
    return {
        "gmail": bool((comp_accounts.get("gmail") or {}).get("active") or load_cred("google")),
        "google_calendar": bool((comp_accounts.get("googlecalendar") or {}).get("active") or load_cred("google")),
        "outlook": bool((comp_accounts.get("outlook") or {}).get("active")),
        "google_drive": bool((comp_accounts.get("googledrive") or {}).get("active")),
        "notion": bool((comp_accounts.get("notion") or {}).get("active") or _get_notion_token() or has_notion_oauth()),
        "slack": bool((comp_accounts.get("slack") or {}).get("active")),
        "hubspot": bool((comp_accounts.get("hubspot") or {}).get("active")),
        "clickup": bool((comp_accounts.get("clickup") or {}).get("active")),
        "granola": bool(
            (comp_accounts.get("granola_mcp") or {}).get("active")
            or _get_granola_key()
            or has_granola_oauth()
        ),
        "fireflies": bool(
            (comp_accounts.get("fireflies") or {}).get("active")
            or _get_fireflies_key()
            or has_fireflies_oauth()
        ),
    }


_CONNECTED_DISPLAY_NAMES = {
    "gmail": "Gmail",
    "google_calendar": "Google Calendar",
    "outlook": "Outlook",
    "google_drive": "Google Drive",
    "notion": "Notion",
    "slack": "Slack",
    "hubspot": "HubSpot",
    "clickup": "ClickUp",
    "granola": "Granola",
    "fireflies": "Fireflies",
}


def _fetch_digest_rows(
    cfg: BrainConfig,
    hours: int,
) -> tuple[int, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    recent_pages: list[dict[str, Any]] = []
    open_loops: list[dict[str, Any]] = []
    with get_conn(cfg) as conn:
        t_row = conn.execute("SELECT COUNT(*) AS cnt FROM pages WHERE deleted_at IS NULL").fetchone()
        total_pages = int((t_row or {}).get("cnt", 0))

        rows = conn.execute(
            """
            SELECT slug, title, page_type, frontmatter, updated_at
            FROM pages
            WHERE deleted_at IS NULL
              AND updated_at >= NOW() - (%s * INTERVAL '1 hour')
            ORDER BY updated_at DESC
            LIMIT 50
            """,
            (hours,),
        ).fetchall()
        for r in rows:
            fm = r.get("frontmatter") or {}
            source = str(fm.get("source") or fm.get("origin") or "vault").lower()
            recent_pages.append(
                {
                    "title": r["title"],
                    "category": r["page_type"],
                    "source": source,
                    "updated_at": str(r["updated_at"]),
                }
            )

        erows = conn.execute(
            """
            SELECT title, page_type
            FROM pages
            WHERE deleted_at IS NULL
              AND last_enriched_at IS NOT NULL
              AND last_enriched_at >= NOW() - (%s * INTERVAL '1 hour')
            ORDER BY last_enriched_at DESC
            LIMIT 15
            """,
            (hours,),
        ).fetchall()
        enriched_pages = [{"title": r["title"], "category": r["page_type"]} for r in erows]

        lrows = conn.execute(
            """
            SELECT ol.id, ol.title, ol.owner, ol.counterparty, ol.due_date,
                   (NULLIF(ol.due_date, '') IS NOT NULL AND ol.due_date <= CURRENT_DATE::text) AS due_or_overdue
            FROM open_loops ol
            WHERE ol.status = 'open'
              AND NOT EXISTS (
                  SELECT 1 FROM pages p
                  WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
              )
            ORDER BY
                CASE WHEN NULLIF(ol.due_date, '') IS NOT NULL AND ol.due_date <= CURRENT_DATE::text THEN 0 ELSE 1 END,
                NULLIF(ol.due_date, '') ASC NULLS LAST,
                ol.created_at DESC
            LIMIT 12
            """
        ).fetchall()
        for lr in lrows:
            open_loops.append(
                {
                    "id": lr["id"],
                    "title": lr["title"],
                    "owner": lr["owner"],
                    "counterparty": lr["counterparty"],
                    "due_date": str(lr["due_date"]) if lr["due_date"] else None,
                    "due_or_overdue": bool(lr["due_or_overdue"]),
                }
            )
    return total_pages, recent_pages, enriched_pages, open_loops


def _format_digest_markdown(
    *,
    hours: int,
    total_pages: int,
    recent_pages: list[dict[str, Any]],
    by_source: dict[str, int],
    enriched_pages: list[dict[str, Any]],
    open_loops: list[dict[str, Any]],
    connected_names: list[str],
) -> str:
    period_label = "Last 24 Hours" if hours == 24 else f"Last {hours} Hours"
    lines: list[str] = [f"🧠 **Your Tuik Brain Summary ({period_label})**"]

    if recent_pages:
        src_bits = ", ".join(f"{cnt} from {src}" for src, cnt in by_source.items())
        lines.append(f"\n📥 **Added or Updated ({len(recent_pages)})**")
        lines.append(f"Sources: {src_bits}\n")
        for item in recent_pages[:8]:
            cat = item["category"].replace("_", " ").title()
            lines.append(f"• **{item['title']}** ({cat})")
        if len(recent_pages) > 8:
            lines.append(f"• ...and {len(recent_pages) - 8} more")
    else:
        lines.append("\n📥 **Added or Updated**\n\nNothing new synced in this window.")

    if enriched_pages:
        names = ", ".join(p["title"] for p in enriched_pages[:6])
        lines.append(f"\n✨ **Background Research Updated ({len(enriched_pages)})**\n\n{names}")

    if open_loops:
        urgent = [lp for lp in open_loops if lp["due_or_overdue"]]
        header = f"✅ **Open Follow-Ups ({len(open_loops)}"
        header += f", {len(urgent)} due now)**" if urgent else ")**"
        lines.append(f"\n{header}\n")
        for lp in open_loops[:6]:
            meta_parts: list[str] = []
            if lp["counterparty"]:
                meta_parts.append(f"with {lp['counterparty']}")
            if lp["due_date"]:
                flag = "⚠️ due " if lp["due_or_overdue"] else "due "
                meta_parts.append(f"{flag}{lp['due_date']}")
            suffix = f" ({', '.join(meta_parts)})" if meta_parts else ""
            lines.append(f"• **{lp['title']}**{suffix}")
    else:
        lines.append("\n✅ **Open Follow-Ups**\n\nAll caught up, no open follow-ups.")

    if connected_names:
        lines.append(
            f"\n🔗 **Connected Sources**\n\n{', '.join(connected_names)} ({total_pages} total items in your brain)"
        )
    else:
        lines.append(
            f"\n🔗 **Connected Sources**\n\nNone yet ({total_pages} items saved). "
            "Use /connect anytime to link Granola, Notion, Fireflies, or Google."
        )
    return "\n".join(lines)


def generate_digest(
    cfg: BrainConfig,
    *,
    hours: int = 24,
    run_sync_first: bool = False,
) -> dict[str, Any]:
    """Build a plain-English daily summary of ingested notes, enriched contacts, and open follow-ups."""
    hours = max(1, int(hours))
    if run_sync_first:
        try:
            run_ingest(cfg, embed=True)
        except Exception as exc:
            logger.debug("Pre-digest ingest skipped due to error: %s", exc)

    total_pages, recent_pages, enriched_pages, open_loops = _fetch_digest_rows(cfg, hours)

    by_category: dict[str, int] = {}
    by_source: dict[str, int] = {}
    for p in recent_pages:
        by_category[p["category"]] = by_category.get(p["category"], 0) + 1
        src_label = _ORIGIN_LABELS.get(p["source"], p["source"].title())
        by_source[src_label] = by_source.get(src_label, 0) + 1

    comp_accounts: dict[str, dict[str, Any]] = {}
    if has_composio():
        try:
            comp_accounts = list_composio_accounts()
        except Exception as exc:
            logger.debug("Composio status lookup failed during digest: %s", exc)
            comp_accounts = {}

    connected_flags = build_connected_sources_status(comp_accounts)
    connected_names = [_CONNECTED_DISPLAY_NAMES[k] for k, active in connected_flags.items() if active]
    summary_md = _format_digest_markdown(
        hours=hours,
        total_pages=total_pages,
        recent_pages=recent_pages,
        by_source=by_source,
        enriched_pages=enriched_pages,
        open_loops=open_loops,
        connected_names=connected_names,
    )
    return {
        "hours": hours,
        "total_items": total_pages,
        "new_or_updated_count": len(recent_pages),
        "by_category": by_category,
        "by_source": by_source,
        "recent_items": recent_pages[:12],
        "enriched": enriched_pages,
        "open_loops": open_loops,
        "connected_sources": connected_names,
        "summary_markdown": summary_md,
    }
