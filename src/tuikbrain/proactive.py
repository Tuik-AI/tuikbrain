from __future__ import annotations

import logging
import re
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from tuikbrain.billing import COMPOSIO_TOPUP_URL, OPENROUTER_TOPUP_URL, ProviderCreditsError
from tuikbrain.config import BrainConfig
from tuikbrain.connectors.composio_ingest import (
    MANAGED_TOOLKITS,
    fetch_composio_calendar_window,
    has_composio,
    list_all_composio_accounts,
)
from tuikbrain.errors import friendly_sync_issue_detailed
from tuikbrain.connectors.creds import (
    get_cursor,
    infer_company_from_email,
    load_cred,
    set_cursor,
)
from tuikbrain.connectors.fireflies_ingest import (
    FIREFLIES_GRAPHQL,
    _get_fireflies_key,
    has_fireflies_oauth,
)
from tuikbrain.connectors.google_ingest import (
    _get_google_token,
    fetch_google_events_window,
)
from tuikbrain.connectors.granola_ingest import (
    GRANOLA_API_BASE,
    _get_granola_key,
    has_granola_oauth,
)
from tuikbrain.connectors.notion_ingest import (
    NOTION_API,
    NOTION_VERSION,
    _get_notion_token,
    has_notion_oauth,
)
from tuikbrain.db import get_conn

logger = logging.getLogger(__name__)

_COMPANY_SUFFIX_RE = re.compile(
    r"\b(inc|llc|ltd|corp|corporation|co|gmbh|lda|sa|ai|io|hq)\b\.?",
    flags=re.IGNORECASE,
)


def _norm_company_or_name(title: str) -> str:
    cleaned = _COMPANY_SUFFIX_RE.sub("", title.lower())
    cleaned = re.sub(r"[^a-z0-9\s]", " ", cleaned)
    return " ".join(cleaned.split())


def _add_duplicate_pair(
    dupes: list[dict[str, str]],
    seen_pairs: set[tuple[str, str]],
    a: str,
    b: str,
    reason: str,
) -> None:
    pair: tuple[str, str] = (a, b) if a <= b else (b, a)
    if a == b or pair in seen_pairs:
        return
    seen_pairs.add(pair)
    dupes.append({"first": pair[0], "second": pair[1], "reason": reason})


def _collect_email_duplicate_pairs(
    people: list[dict[str, Any]],
    dupes: list[dict[str, str]],
    seen_pairs: set[tuple[str, str]],
) -> None:
    by_email: dict[str, list[str]] = {}
    for p in people:
        fm = p.get("frontmatter") or {}
        emails: set[str] = set()
        if fm.get("email"):
            emails.add(str(fm["email"]).strip().lower())
        for e in fm.get("emails") or []:
            if e:
                emails.add(str(e).strip().lower())
        for em in emails:
            by_email.setdefault(em, []).append(str(p["title"]))
    for em, names in by_email.items():
        if len(names) >= 2:
            _add_duplicate_pair(dupes, seen_pairs, names[0], names[1], f"same email ({em})")


def _collect_person_name_duplicate_pairs(
    people: list[dict[str, Any]],
    dupes: list[dict[str, str]],
    seen_pairs: set[tuple[str, str]],
) -> None:
    for i, p1 in enumerate(people):
        t1 = str(p1["title"]).strip()
        w1 = t1.lower().split()
        for p2 in people[i + 1 :]:
            t2 = str(p2["title"]).strip()
            w2 = t2.lower().split()
            if not w1 or not w2:
                continue
            if w1 == w2:
                _add_duplicate_pair(dupes, seen_pairs, t1, t2, "matching contact name")
            elif (len(w1) == 1 and len(w2) >= 2 and len(w1[0]) >= 3 and w1[0] == w2[0]) or (
                len(w2) == 1 and len(w1) >= 2 and len(w2[0]) >= 3 and w2[0] == w1[0]
            ):
                _add_duplicate_pair(dupes, seen_pairs, t1, t2, "first name matches full contact")


def _collect_company_duplicate_pairs(
    companies: list[dict[str, Any]],
    dupes: list[dict[str, str]],
    seen_pairs: set[tuple[str, str]],
) -> None:
    by_norm_co: dict[str, list[str]] = {}
    for c in companies:
        norm = _norm_company_or_name(str(c["title"]))
        if len(norm) >= 2:
            by_norm_co.setdefault(norm, []).append(str(c["title"]))
    for names in by_norm_co.values():
        if len(names) >= 2:
            _add_duplicate_pair(dupes, seen_pairs, names[0], names[1], "similar company name")


def find_duplicate_candidates(pages: list[dict[str, Any]]) -> list[dict[str, str]]:
    """Detect likely duplicate contacts or companies using plain-English rules."""
    people = [p for p in pages if p.get("page_type") == "person"]
    companies = [p for p in pages if p.get("page_type") == "company"]
    dupes: list[dict[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()
    _collect_email_duplicate_pairs(people, dupes, seen_pairs)
    _collect_person_name_duplicate_pairs(people, dupes, seen_pairs)
    _collect_company_duplicate_pairs(companies, dupes, seen_pairs)
    return dupes[:10]


def _brief_snippet(content: str, max_chars: int = 180) -> str:
    lines = []
    for raw in content.splitlines():
        s = raw.strip()
        if not s or s.startswith("#") or s.startswith("---"):
            continue
        lines.append(s)
        if sum(len(x) for x in lines) >= max_chars:
            break
    joined = " ".join(lines)
    return (joined[: max_chars - 1].rstrip() + "…") if len(joined) > max_chars else joined


# ---------------------------------------------------------------------------
# Cron #1: Pre-Meeting Cheat Sheet (conditional — silent when no call soon)
# ---------------------------------------------------------------------------
def _collect_saved_meeting_events(
    cfg: BrainConfig,
    win_start: datetime,
    win_end: datetime,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    with get_conn(cfg) as conn:
        saved_meetings = conn.execute(
            """
            SELECT slug, title, frontmatter
            FROM pages
            WHERE deleted_at IS NULL AND page_type = 'meeting'
            ORDER BY updated_at DESC
            LIMIT 60
            """
        ).fetchall()
    for sm in saved_meetings:
        fm = sm.get("frontmatter") or {}
        d_str = str(fm.get("date") or "").strip()
        if "T" not in d_str:
            continue
        try:
            meeting_dt = datetime.fromisoformat(d_str.replace("Z", "+00:00")).astimezone(UTC)
        except Exception as exc:
            logger.debug("Skipping saved meeting %s with invalid date %r: %s", sm.get("slug"), d_str, exc)
            continue
        if not (win_start <= meeting_dt <= win_end):
            continue
        names = fm.get("attendees") or []
        emails = fm.get("attendee_emails") or []
        attendees = [
            {"name": str(nm), "email": str(emails[idx_a] if idx_a < len(emails) else "")}
            for idx_a, nm in enumerate(names)
        ]
        events.append(
            {
                "uid": str(fm.get("external_id") or sm["slug"]),
                "summary": str(sm["title"]),
                "start_dt": meeting_dt,
                "start_iso": d_str,
                "all_day": False,
                "attendees": attendees,
            }
        )
    return events


def _gather_upcoming_events(
    cfg: BrainConfig,
    win_start: datetime,
    win_end: datetime,
) -> list[dict[str, Any]]:
    upcoming: list[dict[str, Any]] = []
    seen_event_sigs: set[tuple[str, str]] = set()

    def _add_ev(ev: dict[str, Any]) -> None:
        if ev.get("all_day"):
            return
        title = str(ev.get("summary") or "").strip()
        start_iso = str(ev.get("start_iso") or "")
        sig = (title.lower(), start_iso[:16])
        if not title or sig in seen_event_sigs:
            return
        seen_event_sigs.add(sig)
        upcoming.append(ev)

    if has_composio():
        try:
            for ev in fetch_composio_calendar_window(start_utc=win_start, end_utc=win_end):
                _add_ev(ev)
        except Exception as exc:
            logger.debug("Composio calendar window check skipped: %s", exc)

    if load_cred("google"):
        try:
            for ev in fetch_google_events_window(start_utc=win_start, end_utc=win_end):
                _add_ev(ev)
        except Exception as exc:
            logger.debug("Native Google calendar window check skipped: %s", exc)

    for ev in _collect_saved_meeting_events(cfg, win_start, win_end):
        _add_ev(ev)
    return upcoming


def run_pre_meeting_briefs(
    cfg: BrainConfig,
    *,
    min_ahead_minutes: int = 5,
    max_ahead_minutes: int = 30,
    alert_only: bool = True,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    now = now_utc or datetime.now(UTC)
    win_start = now + timedelta(minutes=max(0, min_ahead_minutes))
    win_end = now + timedelta(minutes=max(min_ahead_minutes + 1, max_ahead_minutes))
    upcoming = _gather_upcoming_events(cfg, win_start, win_end)

    cursor_data, _ = get_cursor(cfg, "proactive:pre_meeting_sent")
    sent_map: dict[str, int] = {
        str(k): int(v)
        for k, v in (cursor_data.get("sent") or {}).items()
        if int(v) > int(time.time()) - 72 * 3600
    }

    brief_cards: list[str] = []
    briefed_events: list[dict[str, Any]] = []

    if upcoming:
        with get_conn(cfg) as conn:
            entity_rows = conn.execute(
                """
                SELECT slug, title, page_type, content, frontmatter
                FROM pages
                WHERE deleted_at IS NULL
                  AND page_type NOT IN ('meeting', 'media', 'note')
                """
            ).fetchall()

            for ev in upcoming:
                dedupe_key = f"{ev.get('uid') or ev['summary']}::{str(ev.get('start_iso'))[:16]}"
                if alert_only and dedupe_key in sent_map:
                    continue

                ev_attendees: list[dict[str, str]] = ev.get("attendees") or []
                matched_entities = _match_event_entities(ev, entity_rows)
                if not ev_attendees and not matched_entities:
                    continue

                start_dt: datetime = ev["start_dt"]
                mins_until = max(1, round((start_dt - now).total_seconds() / 60.0))
                search_terms = [me["title"] for me in matched_entities[:4]] + [
                    a["name"] for a in ev_attendees[:3] if a.get("name") and "@" not in a["name"]
                ]
                past_notes, open_promises = _collect_meeting_context(conn, ev["summary"], search_terms)
                brief_cards.append(
                    _render_pre_meeting_card(ev, mins_until, matched_entities, past_notes, open_promises)
                )
                sent_map[dedupe_key] = int(time.time())
                briefed_events.append({"title": ev["summary"], "starts_in_minutes": mins_until})

    if briefed_events:
        set_cursor(cfg, "proactive:pre_meeting_sent", {"sent": sent_map})

    summary_md = "\n\n---\n\n".join(brief_cards) if brief_cards else (
        "" if alert_only else "📅 No external meetings starting in the next 30 minutes."
    )
    return {
        "upcoming_checked": len(upcoming),
        "briefs_count": len(briefed_events),
        "briefed_meetings": briefed_events,
        "summary_markdown": summary_md,
    }


def _entity_matches_event(
    ent: dict[str, Any],
    *,
    att_emails: set[str],
    att_names: set[str],
    inferred_cos: set[str],
    title_low: str,
) -> bool:
    et_low = str(ent["title"]).strip().lower()
    fm = ent.get("frontmatter") or {}
    ent_emails = {str(fm.get("email") or "").lower()} | {
        str(x).lower() for x in (fm.get("emails") or []) if x
    }
    ent_emails.discard("")
    return bool(
        (ent_emails & att_emails)
        or (et_low in att_names)
        or (et_low in inferred_cos)
        or (len(et_low) >= 4 and re.search(rf"\b{re.escape(et_low)}\b", title_low))
    )


def _match_event_entities(
    ev: dict[str, Any],
    entity_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    atts: list[dict[str, str]] = ev.get("attendees") or []
    att_emails = {a.get("email", "").lower() for a in atts if a.get("email")}
    att_names = {a.get("name", "").lower() for a in atts if a.get("name") and "@" not in a.get("name", "")}
    inferred_cos = {
        c.lower()
        for e in att_emails
        for c in [infer_company_from_email(e)]
        if c
    }
    title_low = str(ev["summary"]).lower()
    return [
        ent
        for ent in entity_rows
        if _entity_matches_event(
            ent,
            att_emails=att_emails,
            att_names=att_names,
            inferred_cos=inferred_cos,
            title_low=title_low,
        )
    ]


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _collect_meeting_context(
    conn: Any,
    ev_summary: str,
    search_terms: list[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    past_notes: list[dict[str, Any]] = []
    open_promises: list[dict[str, Any]] = []
    seen_notes: set[str] = set()
    seen_promises: set[str] = set()

    for term in dict.fromkeys(search_terms):
        if len(term) < 3:
            continue
        like_pat = f"%{_escape_like(term)}%"
        prows = conn.execute(
            """
            SELECT title, page_type, updated_at
            FROM pages
            WHERE deleted_at IS NULL
              AND page_type IN ('meeting', 'note')
              AND title != %s
              AND (title ILIKE %s ESCAPE '\\' OR content ILIKE %s ESCAPE '\\')
            ORDER BY updated_at DESC
            LIMIT 2
            """,
            (ev_summary, like_pat, like_pat),
        ).fetchall()
        for pr in prows:
            if pr["title"] not in seen_notes:
                seen_notes.add(pr["title"])
                past_notes.append(pr)

        lrows = conn.execute(
            """
            SELECT ol.title, ol.owner, ol.counterparty, ol.due_date
            FROM open_loops ol
            WHERE ol.status = 'open'
              AND NOT EXISTS (
                  SELECT 1 FROM pages p
                  WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
              )
              AND (ol.counterparty ILIKE %s ESCAPE '\\' OR ol.title ILIKE %s ESCAPE '\\')
            LIMIT 4
            """,
            (like_pat, like_pat),
        ).fetchall()
        for lr in lrows:
            if lr["title"] not in seen_promises:
                seen_promises.add(lr["title"])
                open_promises.append(lr)

    return past_notes, open_promises


def _format_pre_meeting_entity_line(me: dict[str, Any]) -> str:
    fm = me.get("frontmatter") or {}
    role_bits = [str(fm.get("role") or "").strip(), str(fm.get("company") or "").strip()]
    role_str = " at ".join(b for b in role_bits if b)
    snip = _brief_snippet(str(me.get("content") or ""), 150)
    label = f"*{me['title']}*" + (f" ({role_str})" if role_str else "")
    return f"• {label}: {snip}" if snip else f"• {label}"


def _format_pre_meeting_promise_line(op: dict[str, Any]) -> str:
    who = "Waiting on them" if op.get("owner") == "them" else "Your action"
    due = f", due {op['due_date']}" if op.get("due_date") else ""
    return f"• {op['title']} ({who}{due})"


def _render_pre_meeting_card(
    ev: dict[str, Any],
    mins_until: int,
    matched_entities: list[dict[str, Any]],
    past_notes: list[dict[str, Any]],
    open_promises: list[dict[str, Any]],
) -> str:
    atts: list[dict[str, str]] = ev.get("attendees") or []
    card: list[str] = [f"📅 *Pre-Meeting Cheat Sheet: {ev['summary']}* (in ~{mins_until} min)"]

    if atts:
        who_str = ", ".join(a.get("name") or a.get("email", "") for a in atts[:6])
        card.append(f"👥 *Attendees:* {who_str}")

    if matched_entities:
        card.append("\n🗂️ *Who & Context from Your Brain:*")
        card.extend(_format_pre_meeting_entity_line(me) for me in matched_entities[:4])

    if past_notes:
        card.append("\n🕘 *Recent History:*")
        card.extend(f"• {pn['title']}" for pn in past_notes[:3])

    if open_promises:
        card.append("\n✅ *Open Follow-Ups Together:*")
        card.extend(_format_pre_meeting_promise_line(op) for op in open_promises[:4])

    return "\n".join(card)


def _last_ingest_error(ingest_status: dict[str, Any], key: str) -> str:
    entry = ingest_status.get(key)
    if isinstance(entry, dict) and str(entry.get("status") or "").lower() in {"error", "partial_error"}:
        return str(entry.get("error") or "sync failed").strip()
    return ""


def _check_openrouter_health(cfg: BrainConfig) -> list[dict[str, Any]]:
    if not cfg.openrouter_api_key:
        return []
    try:
        with httpx.Client(timeout=12.0) as client:
            kr = client.get(
                f"{cfg.openrouter_base_url.rstrip('/')}/key",
                headers={"Authorization": f"Bearer {cfg.openrouter_api_key}"},
            )
        if kr.status_code == 402:
            return [
                {
                    "provider": "OpenRouter",
                    "configured": True,
                    "ok": False,
                    "reason": f"out of credits — [top up on OpenRouter]({OPENROUTER_TOPUP_URL})",
                }
            ]
        if kr.status_code == 200:
            rem = (kr.json().get("data") or {}).get("limit_remaining")
            if isinstance(rem, (int, float)) and rem <= 0:
                return [
                    {
                        "provider": "OpenRouter",
                        "configured": True,
                        "ok": False,
                        "reason": f"out of credits — [top up on OpenRouter]({OPENROUTER_TOPUP_URL})",
                    }
                ]
    except Exception:
        return []
    return []


def _check_composio_health(ingest_status: dict[str, Any], *, cfg: BrainConfig | None = None) -> list[dict[str, Any]]:
    if not has_composio():
        return []
    out: list[dict[str, Any]] = []
    try:
        comp_all = list_all_composio_accounts()
        for slug, meta in MANAGED_TOOLKITS.items():
            tk_err = _last_ingest_error(ingest_status, f"composio:{slug}")
            for acc in comp_all.get(slug) or []:
                status_str = str(acc.get("status") or "").upper()
                if status_str in ("INITIATED", "INITIALIZING"):
                    continue
                ok = bool(acc.get("active"))
                alias = str(acc.get("alias") or "").strip()
                email = str(acc.get("email") or "").strip()
                account_name = str(acc.get("account_name") or "").strip()
                ident_parts = [p for p in (alias, email or account_name) if p]
                disp = f"{meta['label']} ({' · '.join(ident_parts)})" if ident_parts else meta["label"]
                reason = "" if ok else "sign-in expired"
                transient = False
                if ok and tk_err:
                    ok = False
                    issue = friendly_sync_issue_detailed(tk_err, cfg=cfg, provider_name=disp)
                    reason = str(issue["summary"])
                    transient = bool(issue["transient"])
                entry: dict[str, Any] = {
                    "provider": disp,
                    "toolkit": slug,
                    "alias": alias,
                    "email": email,
                    "account_name": account_name,
                    "configured": True,
                    "ok": ok,
                    "reason": reason,
                }
                if transient:
                    entry["transient"] = True
                out.append(entry)
    except ProviderCreditsError:
        out.append(
            {
                "provider": "Composio",
                "configured": True,
                "ok": False,
                "reason": f"credit or plan limit reached — [top up on Composio]({COMPOSIO_TOPUP_URL})",
            }
        )
    except Exception:
        out.append(
            {
                "provider": "Connected Apps",
                "configured": True,
                "ok": False,
                "transient": True,
                "reason": (
                    "couldn't verify your app sign-ins right now "
                    "(temporary check error — will retry automatically)"
                ),
            }
        )
    return out


def _check_oauth_cred_health(
    provider_label: str,
    cred_name: str,
    ingest_key: str,
    ingest_status: dict[str, Any],
    *,
    cfg: BrainConfig | None = None,
) -> dict[str, Any]:
    saved = load_cred(cred_name) or {}
    toks = saved.get("tokens") or {}
    ok = bool(toks.get("refresh_token") or toks.get("access_token"))
    reason = "" if ok else "sign-in expired"
    transient = False
    if ok:
        err = _last_ingest_error(ingest_status, ingest_key)
        if err:
            ok = False
            issue = friendly_sync_issue_detailed(err, cfg=cfg, provider_name=provider_label)
            reason = str(issue["summary"])
            transient = bool(issue["transient"])
    res: dict[str, Any] = {"provider": provider_label, "configured": True, "ok": ok, "reason": reason}
    if transient:
        res["transient"] = True
    return res


def _probe_native_provider(
    provider_label: str,
    ingest_key: str,
    ingest_status: dict[str, Any],
    probe_fn: Any,
    *,
    expired_reason: str,
    failure_reason: str,
    cfg: BrainConfig | None = None,
) -> dict[str, Any]:
    try:
        ok = bool(probe_fn())
        reason = "" if ok else expired_reason
        transient = False
        if ok and (err := _last_ingest_error(ingest_status, ingest_key)):
            ok = False
            issue = friendly_sync_issue_detailed(err, cfg=cfg, provider_name=provider_label)
            reason = str(issue["summary"])
            transient = bool(issue["transient"])
        row: dict[str, Any] = {"provider": provider_label, "configured": True, "ok": ok, "reason": reason}
        if transient:
            row["transient"] = True
        return row
    except Exception:
        return {"provider": provider_label, "configured": True, "ok": False, "reason": failure_reason}


def _probe_notion_token(tok: str) -> bool:
    with httpx.Client(timeout=15.0) as client:
        r = client.get(
            f"{NOTION_API}/users/me",
            headers={"Authorization": f"Bearer {tok}", "Notion-Version": NOTION_VERSION},
        )
        return r.status_code == 200


def _probe_fireflies_key(ff_key: str) -> bool:
    with httpx.Client(timeout=15.0) as client:
        r = client.post(
            FIREFLIES_GRAPHQL,
            headers={"Authorization": f"Bearer {ff_key}", "Content-Type": "application/json"},
            json={"query": "{ user { email } }"},
        )
        body = r.json() if r.status_code == 200 else {"errors": True}
        return r.status_code == 200 and not body.get("errors")


def _probe_granola_key(gr_key: str) -> bool:
    with httpx.Client(timeout=15.0) as client:
        r = client.get(
            f"{GRANOLA_API_BASE}/notes",
            headers={"Authorization": f"Bearer {gr_key}"},
            params={"limit": 1},
        )
        return r.status_code == 200


def _check_native_connectors_health(
    ingest_status: dict[str, Any],
    *,
    cfg: BrainConfig | None = None,
    composio_toolkits: set[str] | None = None,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    managed = composio_toolkits or set()

    if load_cred("google"):
        results.append(
            _probe_native_provider(
                "Google",
                "google",
                ingest_status,
                _get_google_token,
                expired_reason="sign-in expired",
                failure_reason="sign-in expired",
                cfg=cfg,
            )
        )

    if notion_tok := _get_notion_token():
        results.append(
            _probe_native_provider(
                "Notion",
                "notion",
                ingest_status,
                lambda: _probe_notion_token(notion_tok),
                expired_reason="access token expired or revoked",
                failure_reason="connection check failed",
                cfg=cfg,
            )
        )
    elif has_notion_oauth() and "notion" not in managed:
        results.append(_check_oauth_cred_health("Notion", "notion_mcp_oauth", "notion", ingest_status, cfg=cfg))

    if ff_key := _get_fireflies_key():
        results.append(
            _probe_native_provider(
                "Fireflies",
                "fireflies",
                ingest_status,
                lambda: _probe_fireflies_key(ff_key),
                expired_reason="sign-in key expired",
                failure_reason="connection check failed",
                cfg=cfg,
            )
        )
    elif has_fireflies_oauth() and "fireflies" not in managed:
        results.append(
            _check_oauth_cred_health("Fireflies", "fireflies_mcp_oauth", "fireflies", ingest_status, cfg=cfg)
        )

    if gr_key := _get_granola_key():
        results.append(
            _probe_native_provider(
                "Granola",
                "granola",
                ingest_status,
                lambda: _probe_granola_key(gr_key),
                expired_reason="sign-in expired",
                failure_reason="connection check failed",
                cfg=cfg,
            )
        )
    elif has_granola_oauth() and "granola_mcp" not in managed:
        results.append(_check_oauth_cred_health("Granola", "granola_mcp_oauth", "granola", ingest_status, cfg=cfg))

    return results


_TOOLKIT_LABELS = (
    ("gmail", "gmail"),
    ("googlecalendar", "google calendar"),
    ("outlook", "outlook"),
    ("googledrive", "google drive"),
    ("slack", "slack"),
    ("hubspot", "hubspot"),
    ("clickup", "clickup"),
    ("granola_mcp", "granola"),
    ("fireflies", "fireflies"),
)


def _hybrid_reconnect_url(prefix: str, item: dict[str, Any]) -> str:
    from tuikbrain.connectors.composio_ingest import get_composio_api_key, start_composio_connect

    composio_slugs = {"granola": "granola_mcp", "fireflies": "fireflies", "notion": "notion"}
    alias = str(item.get("alias") or "") or None
    if get_composio_api_key():
        res = start_composio_connect(composio_slugs[prefix], alias=alias if prefix != "notion" else None)
        return str(res.get("redirect_url") or res.get("auth_url") or "")
    if prefix == "granola":
        from tuikbrain.connectors.granola_ingest import start_granola_oauth

        return str(start_granola_oauth(paste_mode=True).get("auth_url") or "")
    if prefix == "fireflies":
        from tuikbrain.connectors.fireflies_ingest import start_fireflies_oauth

        return str(start_fireflies_oauth(paste_mode=True).get("auth_url") or "")
    from tuikbrain.connectors.notion_ingest import start_notion_oauth

    return str(start_notion_oauth(paste_mode=True).get("auth_url") or "")


def _build_reconnect_url(item: dict[str, Any]) -> str:
    """Best-effort sign-in URL for an expired app connection (Composio 1-tap or localhost paste-mode)."""
    if item.get("ok") or item.get("transient"):
        return ""
    prov_low = str(item.get("provider") or "").lower()
    if "openrouter" in prov_low or "credits" in prov_low:
        return ""
    try:
        for prefix in ("granola", "fireflies", "notion"):
            if prov_low.startswith(prefix):
                return _hybrid_reconnect_url(prefix, item)
        toolkit = str(item.get("toolkit") or "").strip().lower()
        if not toolkit:
            toolkit = next((slug for slug, label in _TOOLKIT_LABELS if label in prov_low), "")
        if toolkit:
            from tuikbrain.connectors.composio_ingest import start_composio_connect

            res = start_composio_connect(toolkit, alias=str(item.get("alias") or "") or None)
            return str(res.get("redirect_url") or res.get("auth_url") or "")
    except Exception:
        return ""
    return ""


def _is_paste_reconnect_provider(item: dict[str, Any]) -> bool:
    prov_low = str(item.get("provider") or "").lower()
    if prov_low.startswith(("granola", "fireflies", "notion")):
        try:
            from tuikbrain.connectors.composio_ingest import get_composio_api_key

            return not bool(get_composio_api_key())
        except Exception:
            return True
    return False


def _format_connection_summary(
    results: list[dict[str, Any]],
    to_alert: list[dict[str, Any]],
    *,
    alert_only: bool,
) -> str:
    if to_alert:
        lines = ["⚠️ *App Connection Needs Attention*\n"]
        needs_reconnect = False
        has_auto_links = False
        has_paste_links = False
        for item in to_alert:
            if item.get("transient"):
                lines.append(f"• **{item['provider']}**: {item['reason']}.")
            else:
                needs_reconnect = True
                url = str(item.get("reconnect_url") or "").strip()
                if url:
                    if _is_paste_reconnect_provider(item):
                        has_paste_links = True
                    else:
                        has_auto_links = True
                    lines.append(
                        f"• *{item['provider']}* — {item['reason']}, so new updates aren't syncing right now. "
                        f"→ [Tap here to sign in]({url})"
                    )
                else:
                    lines.append(
                        f"• *{item['provider']}* — {item['reason']}, so new updates aren't syncing right now."
                    )
        if needs_reconnect and not (has_auto_links or has_paste_links):
            lines.append("\nTap /connect if you need to sign in again, or /sync to retry.")
        elif has_paste_links and has_auto_links:
            lines.append(
                "\nGoogle/Outlook/Slack links activate automatically; for Granola/Fireflies, "
                "copy the `127.0.0.1` redirect URL after approving and paste it back here (or send an API key)."
            )
        elif has_paste_links:
            lines.append(
                "\nAfter approving access in your browser, copy the `127.0.0.1` redirect URL "
                "from your address bar and paste it back here (or send an API key instead)."
            )
        elif needs_reconnect:
            lines.append("\nOnce you sign in, everything will sync automatically (or tap /sync anytime).")
        return "\n".join(lines)
    if alert_only:
        return ""
    if not results:
        return (
            "🔗 *App Connections:* No external apps connected yet. "
            "Use /connect anytime to link Gmail, Google Calendar, Outlook, Granola, Notion, or Fireflies."
        )
    ok_names = ", ".join(r["provider"] for r in results)
    return f"✅ *App Connections Healthy:* {ok_names} all syncing normally."


def _load_ingest_status_cursor(cfg: BrainConfig) -> dict[str, Any]:
    try:
        ingest_status, _ = get_cursor(cfg, "ingest:last_status")
    except Exception:
        return {}
    return ingest_status if isinstance(ingest_status, dict) else {}


def _select_connections_to_alert(
    broken: list[dict[str, Any]],
    last_alerted: dict[str, int],
    *,
    alert_only: bool,
    now_ts: int,
    cooldown_s: int,
    want_reconnect_links: bool,
) -> list[dict[str, Any]]:
    broken_names = {b["provider"] for b in broken}
    for k in list(last_alerted.keys()):
        if k not in broken_names:
            last_alerted.pop(k, None)

    to_alert: list[dict[str, Any]] = []
    for b in broken:
        if alert_only and b.get("transient"):
            continue
        prev = last_alerted.get(b["provider"], 0)
        if alert_only and now_ts - prev < cooldown_s:
            continue
        if want_reconnect_links and not b.get("reconnect_url"):
            url = _build_reconnect_url(b)
            if url:
                b["reconnect_url"] = url
        to_alert.append(b)
        if alert_only:
            last_alerted[b["provider"]] = now_ts
    return to_alert


def check_connection_health(
    cfg: BrainConfig,
    *,
    alert_only: bool = False,
    cooldown_hours: int = 24,
    generate_reconnect_links: bool = False,
    include_reconnect_links: bool | None = None,
) -> dict[str, Any]:
    want_reconnect_links = (
        bool(generate_reconnect_links)
        if include_reconnect_links is None
        else bool(include_reconnect_links or generate_reconnect_links)
    )
    ingest_status = _load_ingest_status_cursor(cfg)

    results: list[dict[str, Any]] = []
    results.extend(_check_openrouter_health(cfg))
    comp_results = _check_composio_health(ingest_status, cfg=cfg)
    results.extend(comp_results)
    composio_toolkits = {
        str(r.get("toolkit") or "").strip().lower()
        for r in comp_results
        if r.get("toolkit") and not r.get("transient")
    }
    results.extend(_check_native_connectors_health(ingest_status, cfg=cfg, composio_toolkits=composio_toolkits))

    broken = [r for r in results if not r["ok"]]
    cursor_data, _ = get_cursor(cfg, "proactive:conn_alerts")
    last_alerted: dict[str, int] = {
        str(k): int(v) for k, v in (cursor_data.get("alerted_at") or {}).items()
    }
    to_alert = _select_connections_to_alert(
        broken,
        last_alerted,
        alert_only=alert_only,
        now_ts=int(time.time()),
        cooldown_s=max(1, cooldown_hours) * 3600,
        want_reconnect_links=want_reconnect_links,
    )

    set_cursor(cfg, "proactive:conn_alerts", {"alerted_at": last_alerted})
    summary_md = _format_connection_summary(results, to_alert, alert_only=alert_only)

    return {
        "checked_count": len(results),
        "broken_count": len(broken),
        "providers": results,
        "summary_markdown": summary_md,
    }


# ---------------------------------------------------------------------------
# Cron #4: "Slipping Through the Cracks" Nudge (conditional — silent if none)
# ---------------------------------------------------------------------------
def _fetch_slipping_items(
    cfg: BrainConfig,
    *,
    waiting_days: int,
    cold_days: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    with get_conn(cfg) as conn:
        overdue_loops = conn.execute(
            """
            SELECT ol.id, ol.title, ol.owner, ol.counterparty, ol.due_date
            FROM open_loops ol
            WHERE ol.status = 'open'
              AND NOT EXISTS (
                  SELECT 1 FROM pages p
                  WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
              )
              AND NULLIF(ol.due_date, '') IS NOT NULL
              AND ol.due_date < CURRENT_DATE::text
            ORDER BY ol.due_date ASC
            LIMIT 6
            """
        ).fetchall()

        waiting_loops = conn.execute(
            """
            SELECT ol.id, ol.title, ol.counterparty, ol.created_at
            FROM open_loops ol
            WHERE ol.status = 'open'
              AND NOT EXISTS (
                  SELECT 1 FROM pages p
                  WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
              )
              AND ol.owner = 'them'
              AND ol.created_at <= NOW() - (%s * INTERVAL '1 day')
            ORDER BY ol.created_at ASC
            LIMIT 6
            """,
            (max(1, waiting_days),),
        ).fetchall()

        cold_threads = conn.execute(
            """
            SELECT p.slug, p.title, p.page_type, p.frontmatter, p.updated_at,
                   COUNT(e.id) AS conn_count
            FROM pages p
            JOIN edges e ON (e.source_slug = p.slug OR e.target_slug = p.slug)
            WHERE p.deleted_at IS NULL
              AND p.page_type IN ('person', 'company', 'deal', 'client')
              AND p.updated_at <= NOW() - (%s * INTERVAL '1 day')
              AND NOT EXISTS (
                  SELECT 1
                  FROM edges e2
                  JOIN pages p2 ON (
                      (e2.source_slug = p.slug AND p2.slug = e2.target_slug)
                      OR (e2.target_slug = p.slug AND p2.slug = e2.source_slug)
                  )
                  WHERE p2.deleted_at IS NULL
                    AND p2.updated_at > NOW() - (%s * INTERVAL '1 day')
              )
            GROUP BY p.id, p.slug, p.title, p.page_type, p.frontmatter, p.updated_at
            ORDER BY conn_count DESC, p.updated_at ASC
            LIMIT 24
            """,
            (max(7, cold_days), max(7, cold_days)),
        ).fetchall()
    from tuikbrain.contact_filter import classify_contact_noise

    clean_cold: list[dict[str, Any]] = []
    for row in cold_threads:
        fm = row.get("frontmatter") or {}
        is_noise, _, _ = classify_contact_noise(
            name=str(row.get("title") or ""),
            email=str(fm.get("email") or ""),
            company=str(fm.get("company") or ""),
            page_type=str(row.get("page_type") or "person"),
            source=str(fm.get("source") or ""),
            frontmatter=fm,
        )
        if not is_noise:
            clean_cold.append(row)
        if len(clean_cold) >= 6:
            break
    return list(overdue_loops), list(waiting_loops), clean_cold


def _nudge_item_key(prefix: str, item: dict[str, Any], id_field: str) -> str:
    return f"{prefix}:{item.get(id_field) or item['title']}"


def _apply_slipping_nudge_cooldown(
    cfg: BrainConfig,
    overdue_loops: list[dict[str, Any]],
    waiting_loops: list[dict[str, Any]],
    cold_threads: list[dict[str, Any]],
    *,
    cooldown_hours: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    now_ts = int(time.time())
    cooldown_s = max(1, cooldown_hours) * 3600
    try:
        cursor_data, _ = get_cursor(cfg, "proactive:slipping_nudges")
    except Exception:
        cursor_data = {}
    max_age_s = max(cooldown_s * 2, 14 * 86400)
    nudged_at: dict[str, int] = {
        str(k): int(v)
        for k, v in (cursor_data.get("nudged_at") or {}).items()
        if now_ts - int(v) < max_age_s
    }

    buckets = (
        ("overdue", "id", overdue_loops),
        ("waiting", "id", waiting_loops),
        ("cold", "slug", cold_threads),
    )
    filtered: list[list[dict[str, Any]]] = []
    for prefix, id_field, items in buckets:
        kept = [
            it
            for it in items
            if now_ts - nudged_at.get(_nudge_item_key(prefix, it, id_field), 0) >= cooldown_s
        ]
        filtered.append(kept)

    if any(filtered):
        for (prefix, id_field, _), kept in zip(buckets, filtered, strict=True):
            for it in kept:
                nudged_at[_nudge_item_key(prefix, it, id_field)] = now_ts
        set_cursor(cfg, "proactive:slipping_nudges", {"nudged_at": nudged_at})

    return filtered[0], filtered[1], filtered[2]


def _format_slipping_nudges_markdown(
    overdue_loops: list[dict[str, Any]],
    waiting_loops: list[dict[str, Any]],
    cold_threads: list[dict[str, Any]],
    *,
    waiting_days: int,
    cold_days: int,
) -> str:
    lines = ["🤝 **Threads Worth a Quick Check-In**"]
    if overdue_loops:
        lines.append(f"\n⏰ **Past-Due Follow-Ups ({len(overdue_loops)})**\n")
        for lp in overdue_loops:
            who = f" with {lp['counterparty']}" if lp.get("counterparty") else ""
            lines.append(f"• **{lp['title']}**{who} (was due {lp['due_date']})")

    if waiting_loops:
        lines.append(f"\n⏳ **Waiting on Others ({waiting_days}+ days)**\n")
        for wl in waiting_loops:
            who = f" ({wl['counterparty']})" if wl.get("counterparty") else ""
            lines.append(f"• **{wl['title']}**{who}")

    if cold_threads:
        lines.append(f"\n🧊 **Warm Contacts & Companies Quiet for {cold_days}+ Days**\n")
        for ct in cold_threads:
            cat = str(ct["page_type"]).replace("_", " ").title()
            lines.append(f"• **{ct['title']}** ({cat})")

    lines.append("\nReply naturally to mark any follow-up done or draft a check-in.")
    return "\n".join(lines)


def run_slipping_nudges(
    cfg: BrainConfig,
    *,
    waiting_days: int = 7,
    cold_days: int = 30,
    alert_only: bool = False,
    cooldown_hours: int = 72,
) -> dict[str, Any]:
    overdue_loops, waiting_loops, cold_threads = _fetch_slipping_items(
        cfg, waiting_days=waiting_days, cold_days=cold_days
    )
    if alert_only:
        overdue_loops, waiting_loops, cold_threads = _apply_slipping_nudge_cooldown(
            cfg,
            overdue_loops,
            waiting_loops,
            cold_threads,
            cooldown_hours=cooldown_hours,
        )

    if not (overdue_loops or waiting_loops or cold_threads):
        return {
            "overdue_count": 0,
            "waiting_on_them_count": 0,
            "cold_threads_count": 0,
            "summary_markdown": "" if alert_only else "✅ Nothing slipping through the cracks right now!",
        }

    return {
        "overdue_count": len(overdue_loops),
        "waiting_on_them_count": len(waiting_loops),
        "cold_threads_count": len(cold_threads),
        "summary_markdown": _format_slipping_nudges_markdown(
            overdue_loops,
            waiting_loops,
            cold_threads,
            waiting_days=waiting_days,
            cold_days=cold_days,
        ),
    }


# ---------------------------------------------------------------------------
# Cron #2: Weekly Review + Plain-English "Brain Health"
# ---------------------------------------------------------------------------
def _fetch_weekly_review_data(
    cfg: BrainConfig,
    *,
    days: int,
    stale_loop_days: int,
) -> dict[str, Any]:
    with get_conn(cfg) as conn:
        week_pages = conn.execute(
            """
            SELECT title, page_type, updated_at
            FROM pages
            WHERE deleted_at IS NULL
              AND updated_at >= NOW() - (%s * INTERVAL '1 day')
            ORDER BY updated_at DESC
            """,
            (days,),
        ).fetchall()

        all_entities = conn.execute(
            """
            SELECT slug, title, page_type, frontmatter, last_enriched_at
            FROM pages
            WHERE deleted_at IS NULL
            """
        ).fetchall()

        done_loops_row = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM open_loops ol
            WHERE ol.status = 'done'
              AND NOT EXISTS (
                  SELECT 1 FROM pages p
                  WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
              )
              AND ol.updated_at >= NOW() - (%s * INTERVAL '1 day')
            """,
            (days,),
        ).fetchone()
        done_this_week = int((done_loops_row or {}).get("cnt", 0))

        open_loops_row = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM open_loops ol
            WHERE ol.status = 'open'
              AND NOT EXISTS (
                  SELECT 1 FROM pages p
                  WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
              )
            """
        ).fetchone()
        open_total = int((open_loops_row or {}).get("cnt", 0))

        stale_loops = conn.execute(
            """
            SELECT ol.id, ol.title, ol.counterparty, ol.created_at
            FROM open_loops ol
            WHERE ol.status = 'open'
              AND NOT EXISTS (
                  SELECT 1 FROM pages p
                  WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL
              )
              AND ol.created_at <= NOW() - (%s * INTERVAL '1 day')
            ORDER BY ol.created_at ASC
            LIMIT 5
            """,
            (max(7, stale_loop_days),),
        ).fetchall()

        orphan_row = conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM pages p
            WHERE p.deleted_at IS NULL
              AND p.page_type NOT IN ('media')
              AND NOT EXISTS (
                  SELECT 1 FROM edges e
                  WHERE e.source_slug = p.slug OR e.target_slug = p.slug
              )
            """
        ).fetchone()
        unlinked_notes = int((orphan_row or {}).get("cnt", 0))
    return {
        "week_pages": list(week_pages),
        "all_entities": list(all_entities),
        "done_this_week": done_this_week,
        "open_total": open_total,
        "stale_loops": list(stale_loops),
        "unlinked_notes": unlinked_notes,
    }


def _build_weekly_hygiene_bullets(
    *,
    duplicates: list[dict[str, str]],
    stale_loops: list[dict[str, Any]],
    stale_loop_days: int,
    unresearched_contacts: int,
    total_entities: int,
    unlinked_notes: int,
    conn_health: dict[str, Any],
) -> list[str]:
    hygiene_bullets: list[str] = []
    for d in duplicates[:4]:
        hygiene_bullets.append(
            f"• *Possible duplicate:* *{d['first']}* & *{d['second']}* "
            f"({d['reason']}) — ask me if you'd like to merge them."
        )
    for sl in stale_loops[:3]:
        who = f" ({sl['counterparty']})" if sl.get("counterparty") else ""
        hygiene_bullets.append(
            f"• *Follow-up open {stale_loop_days}+ days:* \"{sl['title']}\"{who} — still active or close it?"
        )
    if unresearched_contacts > 0:
        hygiene_bullets.append(
            f"• *{unresearched_contacts} contact(s)/compan(ies)* haven't been researched yet "
            "(they'll enrich automatically overnight, or ask me to research anyone now)."
        )
    if total_entities >= 5 and unlinked_notes > 0:
        hygiene_bullets.append(
            f"• *{unlinked_notes} standalone note(s)* aren't linked to a person, company, or project yet."
        )
    if conn_health["broken_count"] > 0:
        for p in conn_health["providers"]:
            if not p["ok"]:
                url = str(p.get("reconnect_url") or "").strip()
                if url and _is_paste_reconnect_provider(p):
                    link_part = (
                        f" → [Tap here to sign in]({url}) "
                        "*(then copy the `127.0.0.1` redirect URL back here, or send an API key)*"
                    )
                elif url:
                    link_part = f" → [Tap here to sign in]({url})"
                else:
                    link_part = " — use /connect to sign back in."
                hygiene_bullets.append(f"• ⚠️ *{p['provider']}* ({p['reason']}){link_part}")
    return hygiene_bullets


def _build_weekly_health_header(
    *,
    days: int,
    apps_ok: int,
    apps_total: int,
    apps_broken: int,
    open_total: int,
    duplicates: list[dict[str, Any]],
    stale_loops: list[dict[str, Any]],
) -> tuple[str, list[str]]:
    has_tidy_items = bool(duplicates or stale_loops or apps_broken)
    if apps_broken > 0:
        health_badge = "🟠 Needs attention"
    elif duplicates or stale_loops:
        health_badge = "🟡 Needs a quick tidy"
    else:
        health_badge = "🟢 Great"

    score_parts: list[str] = []
    if apps_total > 0:
        score_parts.append(f"*{apps_ok}/{apps_total} apps syncing*")
    score_parts.append(f"*{open_total} open follow-up{'s' if open_total != 1 else ''}*")
    if duplicates:
        score_parts.append(
            f"*{len(duplicates)} duplicate contact{'s' if len(duplicates) != 1 else ''} ready to merge*"
        )
    elif stale_loops:
        score_parts.append(f"*{len(stale_loops)} older follow-up{'s' if len(stale_loops) != 1 else ''}*")

    health_cta = (
        '_Reply *"Clean these up"* and I\'ll walk through them with you one by one._'
        if has_tidy_items
        else "_Everything is in great shape this week!_"
    )
    return health_badge, [
        f"🗓️ *Your Weekly Brain Review & Tidy-Up (Last {days} Days)*",
        f"\n🧠 *Brain Health:* {health_badge}",
        " · ".join(score_parts),
        health_cta,
    ]


def _format_weekly_captured_lines(
    week_pages: list[dict[str, Any]],
    by_cat: dict[str, int],
) -> list[str]:
    if not week_pages:
        return ["\n📈 **Captured This Week**\n\nQuiet week: no new items added."]
    cat_summary = ", ".join(
        f"{cnt} {cat.replace('_', ' ')}{'s' if cnt != 1 and not cat.endswith('s') else ''}"
        for cat, cnt in by_cat.items()
    )
    lines = [f"\n📈 **Captured This Week ({len(week_pages)})**\n\n{cat_summary}"]
    meetings = [p["title"] for p in week_pages if p["page_type"] == "meeting"][:4]
    if meetings:
        lines.append("\n• **Recent Meetings:** " + ", ".join(meetings))
    return lines


def run_weekly_review(
    cfg: BrainConfig,
    *,
    days: int = 7,
    stale_loop_days: int = 14,
    generate_reconnect_links: bool = False,
) -> dict[str, Any]:
    days = max(1, int(days))
    data = _fetch_weekly_review_data(cfg, days=days, stale_loop_days=stale_loop_days)
    week_pages: list[dict[str, Any]] = data["week_pages"]
    all_entities: list[dict[str, Any]] = data["all_entities"]
    done_this_week: int = data["done_this_week"]
    open_total: int = data["open_total"]
    stale_loops: list[dict[str, Any]] = data["stale_loops"]
    unlinked_notes: int = data["unlinked_notes"]

    by_cat: dict[str, int] = {}
    for p in week_pages:
        cat = str(p["page_type"])
        by_cat[cat] = by_cat.get(cat, 0) + 1

    from tuikbrain.contact_filter import classify_contact_noise

    duplicates = find_duplicate_candidates([dict(r) for r in all_entities])
    unresearched_contacts = 0
    for r in all_entities:
        if r["page_type"] not in ("person", "company") or r.get("last_enriched_at") is not None:
            continue
        fm = r.get("frontmatter") or {}
        is_noise, _, _ = classify_contact_noise(
            name=str(r.get("title") or ""),
            email=str(fm.get("email") or ""),
            company=str(fm.get("company") or ""),
            page_type=str(r.get("page_type") or "person"),
            source=str(fm.get("source") or ""),
            frontmatter=fm,
        )
        if not is_noise:
            unresearched_contacts += 1
    conn_health = check_connection_health(
        cfg,
        alert_only=False,
        generate_reconnect_links=generate_reconnect_links,
    )

    apps_total = int(conn_health.get("checked_count", 0))
    apps_broken = int(conn_health.get("broken_count", 0))
    apps_ok = max(0, apps_total - apps_broken)
    health_badge, lines = _build_weekly_health_header(
        days=days,
        apps_ok=apps_ok,
        apps_total=apps_total,
        apps_broken=apps_broken,
        open_total=open_total,
        duplicates=duplicates,
        stale_loops=stale_loops,
    )
    lines.extend(_format_weekly_captured_lines(week_pages, by_cat))
    lines.append(
        f"\n✅ **Follow-Ups**\n\n**{done_this_week}** completed this week · **{open_total}** currently open"
    )

    hygiene_bullets = _build_weekly_hygiene_bullets(
        duplicates=duplicates,
        stale_loops=stale_loops,
        stale_loop_days=stale_loop_days,
        unresearched_contacts=unresearched_contacts,
        total_entities=len(all_entities),
        unlinked_notes=unlinked_notes,
        conn_health=conn_health,
    )
    lines.append("\n🧹 **Brain Health & Tidy-Up**\n")
    if hygiene_bullets:
        lines.extend(hygiene_bullets)
    else:
        lines.append("• Everything looks clean: no duplicate contacts, stuck follow-ups, or broken app connections!")

    return {
        "days": days,
        "health_score": {
            "status": health_badge,
            "apps_ok": apps_ok,
            "apps_total": apps_total,
            "open_loops": open_total,
            "duplicates_count": len(duplicates),
            "stale_loops_count": len(stale_loops),
        },
        "captured_this_week": len(week_pages),
        "by_category": by_cat,
        "completed_loops_this_week": done_this_week,
        "open_loops_total": open_total,
        "duplicate_candidates": duplicates,
        "stale_loops_count": len(stale_loops),
        "unresearched_contacts": unresearched_contacts,
        "unlinked_notes": unlinked_notes,
        "broken_connections": conn_health["broken_count"],
        "summary_markdown": "\n".join(lines),
    }
