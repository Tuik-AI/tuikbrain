from __future__ import annotations

import logging
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tuikbrain.ai import OpenRouterClient, parse_json_object
from tuikbrain.config import BrainConfig
from tuikbrain.db import ensure_timeline_table, get_conn
from tuikbrain.enrich import _split_protected_sections, load_enrichment_config
from tuikbrain.indexer import parse_markdown, serialize_markdown, sync_single_file
from tuikbrain.schema import load_schema
from tuikbrain.search import _safe_vault_path, snapshot_page_version

logger = logging.getLogger(__name__)

_ENTITY_LINK_TYPES = {"person", "company", "project"}


def _parse_json_block(raw_text: str) -> dict[str, Any]:
    return parse_json_object(raw_text)


def extract_deterministic_links(
    cfg: BrainConfig,
    *,
    days: int = 7,
    limit: int = 40,
) -> dict[str, Any]:
    """Scan recent pages for unlinked mentions of known people, companies, and projects."""
    with get_conn(cfg) as conn:
        entities = conn.execute(
            """
            SELECT slug, title, page_type
            FROM pages
            WHERE deleted_at IS NULL
              AND page_type = ANY(%s)
              AND LENGTH(TRIM(title)) >= 4
            """,
            (list(_ENTITY_LINK_TYPES),),
        ).fetchall()

        recent = conn.execute(
            """
            SELECT slug, title, page_type, content
            FROM pages
            WHERE deleted_at IS NULL
              AND updated_at >= NOW() - (%s || ' days')::interval
            ORDER BY updated_at DESC
            LIMIT %s
            """,
            (days, limit),
        ).fetchall()

        existing_edges = {
            (r["source_slug"], r["target_slug"], r["relation"])
            for r in conn.execute("SELECT source_slug, target_slug, relation FROM edges").fetchall()
        }

        patterns: list[tuple[str, str, str, re.Pattern[str]]] = []
        for ent in entities:
            title = str(ent["title"] or "").strip()
            # Avoid noisy single common short words; require >= 5 chars or multi-word
            if len(title) < 5 and " " not in title:
                continue
            pat = re.compile(rf"(?<!\w){re.escape(title)}(?!\w)", re.IGNORECASE)
            patterns.append((str(ent["slug"]), title, str(ent["page_type"]), pat))

        added: list[dict[str, str]] = []
        for page in recent:
            src_slug = str(page["slug"])
            text = f"{page.get('title') or ''}\n{page.get('content') or ''}"
            for tgt_slug, tgt_title, tgt_type, pat in patterns:
                if tgt_slug == src_slug:
                    continue
                rel = (
                    "attended_by"
                    if (page["page_type"] == "meeting" and tgt_type == "person")
                    else "about_project"
                    if tgt_type == "project"
                    else "mentions"
                )
                if (src_slug, tgt_slug, rel) in existing_edges:
                    continue
                if pat.search(text):
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO edges (source_slug, target_slug, relation, evidence, origin)
                            VALUES (%s, %s, %s, %s, 'dream_extract')
                            ON CONFLICT (source_slug, target_slug, relation) DO NOTHING
                            """,
                            (src_slug, tgt_slug, rel, f"Matched '{tgt_title}'"),
                        )
                    existing_edges.add((src_slug, tgt_slug, rel))
                    added.append(
                        {"source": src_slug, "target": tgt_slug, "relation": rel}
                    )
        conn.commit()
    return {"edges_added": len(added), "edges": added}


def _resolve_reclassification_target(
    cfg: BrainConfig,
    schema: Any,
    item: Any,
) -> tuple[str, str, str, str, Path, Path] | None:
    """Validate one LLM reclassification proposal and return safe source/destination paths."""
    if not isinstance(item, dict):
        return None
    old_slug = str(item.get("slug") or "").strip()
    raw_target = str(item.get("target_type") or "").strip()
    conf = float(item.get("confidence") or 0.0)
    reason = str(item.get("reason") or "").strip()
    if not old_slug or not old_slug.startswith("notes/") or conf < 0.85:
        return None
    if Path(old_slug).name.startswith("dream-log-"):
        return None
    target_type = schema.resolve_type(raw_target)
    if not target_type or target_type in {"note", "media"}:
        return None

    try:
        old_path = _safe_vault_path(cfg.vault_path, f"{old_slug}.md")
    except ValueError:
        return None
    if not old_path.exists():
        return None

    new_slug = f"{schema.folder_for(target_type)}/{Path(old_slug).name}"
    try:
        new_path = _safe_vault_path(cfg.vault_path, f"{new_slug}.md")
    except ValueError:
        return None
    if new_path.exists() or new_slug == old_slug:
        return None
    return old_slug, new_slug, target_type, reason, old_path, new_path


def _apply_note_reclassification(
    cfg: BrainConfig,
    *,
    old_slug: str,
    new_slug: str,
    target_type: str,
    old_path: Path,
    new_path: Path,
) -> None:
    """Snapshot, move a reclassified note, migrate its DB edges, and re-index it."""
    raw = old_path.read_text(encoding="utf-8")
    fm, body = parse_markdown(raw)
    title = str(fm.get("title") or Path(old_slug).stem)
    snapshot_page_version(
        cfg,
        slug=old_slug,
        title=title,
        page_type="note",
        raw_markdown=raw,
        reason="pre-dream-reclassify",
    )
    fm["type"] = target_type
    new_path.parent.mkdir(parents=True, exist_ok=True)
    new_path.write_text(serialize_markdown(fm, body), encoding="utf-8")
    old_path.unlink(missing_ok=True)

    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE pages SET deleted_at = NOW() WHERE slug = %s", (old_slug,))
            cur.execute(
                """
                UPDATE edges SET source_slug = %s
                WHERE source_slug = %s
                  AND NOT EXISTS (
                      SELECT 1 FROM edges e2
                      WHERE e2.source_slug = %s
                        AND e2.target_slug = edges.target_slug
                        AND e2.relation = edges.relation
                  )
                """,
                (new_slug, old_slug, new_slug),
            )
            cur.execute(
                """
                UPDATE edges SET target_slug = %s
                WHERE target_slug = %s
                  AND NOT EXISTS (
                      SELECT 1 FROM edges e2
                      WHERE e2.source_slug = edges.source_slug
                        AND e2.target_slug = %s
                        AND e2.relation = edges.relation
                  )
                """,
                (new_slug, old_slug, new_slug),
            )
        conn.commit()
    sync_single_file(cfg, new_path, embed=True, force=True)


def _reclassify_misfiled_notes(
    cfg: BrainConfig,
    classifications: list[dict[str, Any]],
    *,
    apply: bool = True,
) -> list[dict[str, str]]:
    """Move high-confidence misfiled `notes/` pages to their matching schema folder safely."""
    if not classifications:
        return []
    schema = load_schema(cfg.schema_path)
    moved: list[dict[str, str]] = []

    for item in classifications:
        resolved = _resolve_reclassification_target(cfg, schema, item)
        if resolved is None:
            continue
        old_slug, new_slug, target_type, reason, old_path, new_path = resolved
        if not apply:
            moved.append(
                {
                    "from": old_slug,
                    "to": new_slug,
                    "type": target_type,
                    "reason": reason,
                    "status": "proposed",
                }
            )
            continue

        _apply_note_reclassification(
            cfg,
            old_slug=old_slug,
            new_slug=new_slug,
            target_type=target_type,
            old_path=old_path,
            new_path=new_path,
        )
        moved.append(
            {
                "from": old_slug,
                "to": new_slug,
                "type": target_type,
                "reason": reason,
                "status": "moved",
            }
        )
    return moved


def _fetch_dream_context(
    cfg: BrainConfig,
    *,
    days: int,
    limit: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    with get_conn(cfg) as conn:
        recent_pages = conn.execute(
            """
            SELECT slug, title, page_type, source_origin, LEFT(content, 1200) AS excerpt, updated_at
            FROM pages
            WHERE deleted_at IS NULL
              AND updated_at >= NOW() - (%s || ' days')::interval
              AND slug NOT LIKE 'notes/dream-log-%%'
            ORDER BY updated_at DESC
            LIMIT %s
            """,
            (days, limit),
        ).fetchall()

        known_entities = conn.execute(
            """
            SELECT slug, title, page_type
            FROM pages
            WHERE deleted_at IS NULL
              AND page_type IN ('person', 'company', 'project')
            ORDER BY updated_at DESC
            LIMIT 60
            """
        ).fetchall()

        misfiled_candidates = conn.execute(
            """
            SELECT slug, title, LEFT(content, 700) AS excerpt
            FROM pages
            WHERE deleted_at IS NULL
              AND page_type = 'note'
              AND slug LIKE 'notes/%%'
              AND slug NOT LIKE 'notes/dream-log-%%'
              AND updated_at >= NOW() - (%s || ' days')::interval
            ORDER BY updated_at DESC
            LIMIT 12
            """,
            (days,),
        ).fetchall()
    return list(recent_pages), list(known_entities), list(misfiled_candidates)


def _insert_dream_relationships(
    conn: Any,
    items: list[Any],
    valid_slugs: set[str],
) -> int:
    added = 0
    for rel in items:
        if not isinstance(rel, dict):
            continue
        src = str(rel.get("source_slug") or "").strip()
        tgt = str(rel.get("target_slug") or "").strip()
        rname = str(rel.get("relation") or "related_to").strip()
        ev = str(rel.get("evidence") or "dream synthesis").strip()[:240]
        if src in valid_slugs and tgt in valid_slugs and src != tgt:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO edges (source_slug, target_slug, relation, evidence, origin)
                    VALUES (%s, %s, %s, %s, 'dream_synthesis')
                    ON CONFLICT (source_slug, target_slug, relation) DO NOTHING
                    """,
                    (src, tgt, rname, ev),
                )
                if cur.rowcount:
                    added += 1
    return added


def _insert_dream_timeline_facts(
    conn: Any,
    items: list[Any],
    valid_slugs: set[str],
) -> int:
    added = 0
    for tf in items:
        if not isinstance(tf, dict):
            continue
        eslug = str(tf.get("entity_slug") or "").strip()
        summary = str(tf.get("summary") or "").strip()
        fdate = str(tf.get("fact_date") or "").strip()[:20]
        cat = str(tf.get("category") or "event").strip()[:32]
        ssrc = str(tf.get("source_slug") or "").strip()
        if eslug in valid_slugs and summary:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO timeline_facts (entity_slug, fact_date, category, summary, source_slug)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (entity_slug, fact_date, summary) DO NOTHING
                    """,
                    (eslug, fdate, cat, summary, ssrc),
                )
                if cur.rowcount:
                    added += 1
    return added


def _insert_dream_open_loops(
    conn: Any,
    items: list[Any],
    valid_slugs: set[str],
) -> int:
    added = 0
    for lp in items:
        if not isinstance(lp, dict):
            continue
        title = str(lp.get("title") or "").strip()
        ssrc = str(lp.get("source_slug") or "").strip()
        owner = "them" if str(lp.get("owner") or "").lower() == "them" else "me"
        cp = str(lp.get("counterparty") or "").strip()
        due = str(lp.get("due_date") or "").strip()
        if title and ssrc in valid_slugs:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO open_loops (title, owner, counterparty, status, due_date, source_slug, evidence)
                    VALUES (%s, %s, %s, 'open', %s, %s, 'dream_synthesis')
                    ON CONFLICT (source_slug, title) DO NOTHING
                    """,
                    (title, owner, cp, due, ssrc),
                )
                if cur.rowcount:
                    added += 1
    return added


def _synthesize_dream_with_llm(
    cfg: BrainConfig,
    *,
    recent_pages: list[dict[str, Any]],
    known_entities: list[dict[str, Any]],
    misfiled_candidates: list[dict[str, Any]],
    auto_fix_types: bool,
) -> tuple[dict[str, Any], str | None]:
    import json

    schema = load_schema(cfg.schema_path)
    ai = OpenRouterClient(cfg)
    categories_desc = {
        name: tdef.description or tdef.folder
        for name, tdef in schema.types.items()
        if name not in {"note", "media"}
    }
    relations_list = list(schema.relations.keys()) or [
        "works_at",
        "founded_by",
        "works_on",
        "related_to",
        "mentions",
    ]
    payload = {
        "today": datetime.now(UTC).date().isoformat(),
        "known_entities": [dict(e) for e in known_entities],
        "allowed_relations": relations_list,
        "available_categories_for_reclassify": categories_desc,
        "recent_pages": [dict(p) for p in recent_pages],
        "notes_to_check_for_type_drift": [dict(c) for c in misfiled_candidates] if auto_fix_types else [],
    }
    try:
        raw_resp = ai.chat(
            [
                {
                    "role": "system",
                    "content": (
                        "You are the overnight knowledge-synthesis ('dream') engine for Tuik Brain. "
                        "Analyze the recent notes and return STRICT JSON only (no prose) with these keys:\n"
                        "1. `relationships`: list of {source_slug, target_slug, relation, evidence} "
                        "between existing slugs.\n"
                        "2. `timeline_facts`: list of {entity_slug, fact_date (YYYY-MM-DD or YYYY-MM), "
                        "category (role|deal|launch|milestone|decision), summary, source_slug}.\n"
                        "3. `contradictions`: list of {topic, old_claim, new_claim, source_slugs: [...], "
                        "recommendation}.\n"
                        "4. `open_loops`: list of {title, owner ('me'|'them'), counterparty, due_date, "
                        "source_slug} clearly missed by checklists.\n"
                        "5. `themes`: list of {title, summary, supporting_slugs: [...]} "
                        "for recurring patterns worth noting.\n"
                        "6. `reclassifications`: list of {slug, target_type, confidence (0..1), reason} "
                        "ONLY for notes clearly belonging in another category (confidence >= 0.85).\n"
                        "Never invent slugs that do not appear in the input. Keep every field concise and factual."
                    ),
                },
                {"role": "user", "content": json.dumps(payload, default=str)[:22000]},
            ],
            role="query",
            temperature=0.1,
            max_tokens=3000,
            reasoning_effort="low",
        )
        return _parse_json_block(raw_resp), None
    except Exception as exc:
        logger.debug("Dream synthesis pass failed: %s", exc)
        return {}, f"Dream synthesis pass skipped: {exc}"


def _write_dream_log_note(
    cfg: BrainConfig,
    *,
    links_total: int,
    timeline_added: int,
    loops_added: int,
    contradictions: list[dict[str, Any]],
    emergent_themes: list[dict[str, Any]],
    type_moves: list[dict[str, str]],
) -> str:
    today = datetime.now(UTC).date().isoformat()
    log_slug = f"notes/dream-log-{today}"
    log_path = (cfg.vault_path / f"{log_slug}.md").resolve()
    lines = [f"# Overnight Brain Synthesis — {today}", ""]
    if contradictions:
        lines.append("## Potential Contradictions to Check")
        for c in contradictions:
            lines.append(
                f"- **{c.get('topic', 'Update')}**: {c.get('old_claim', '')} → {c.get('new_claim', '')}"
            )
            if c.get("recommendation"):
                lines.append(f"  - _Suggested action:_ {c['recommendation']}")
        lines.append("")
    if emergent_themes:
        lines.append("## Emerging Themes")
        for t in emergent_themes:
            lines.append(f"- **{t.get('title', 'Pattern')}**: {t.get('summary', '')}")
        lines.append("")
    if type_moves:
        lines.append("## Automatically Organized Notes")
        for mv in type_moves:
            lines.append(f"- Moved `{mv['from']}` → `{mv['to']}` ({mv.get('reason', '')})")
        lines.append("")
    lines.append(
        f"_Stats: {links_total} connection(s) added, "
        f"{timeline_added} timeline update(s), {loops_added} follow-up(s) captured._"
    )
    fm = {
        "type": "note",
        "title": f"Overnight Brain Synthesis — {today}",
        "source": "dream",
        "origin": "dream",
        "date": today,
    }
    ecfg = load_enrichment_config(cfg)
    protected_names = list(ecfg.get("protected_sections") or ["Assessment", "Private Notes"])
    if log_path.exists():
        old_raw = log_path.read_text(encoding="utf-8")
        _, old_body = parse_markdown(old_raw)
        _, preserved = _split_protected_sections(old_body, protected_names)
        for pname in protected_names:
            if pname in preserved:
                lines.extend(["", preserved[pname]])
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(serialize_markdown(fm, "\n".join(lines) + "\n"), encoding="utf-8")
    sync_single_file(cfg, log_path, embed=True, force=True)
    return log_slug


def _apply_dream_synthesis(
    cfg: BrainConfig,
    *,
    parsed: dict[str, Any],
    recent_pages: list[dict[str, Any]],
    known_entities: list[dict[str, Any]],
    apply: bool,
    auto_fix_types: bool,
) -> tuple[int, int, int, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, str]]]:
    """Persist structured LLM dream synthesis outputs inside one DB transaction."""
    llm_links_added = 0
    timeline_added = 0
    loops_added = 0
    valid_slugs = {str(p["slug"]) for p in recent_pages} | {str(e["slug"]) for e in known_entities}
    if apply:
        with get_conn(cfg) as conn:
            llm_links_added = _insert_dream_relationships(conn, parsed.get("relationships") or [], valid_slugs)
            timeline_added = _insert_dream_timeline_facts(conn, parsed.get("timeline_facts") or [], valid_slugs)
            loops_added = _insert_dream_open_loops(conn, parsed.get("open_loops") or [], valid_slugs)
            conn.commit()
    contradictions = [c for c in (parsed.get("contradictions") or []) if isinstance(c, dict)]
    emergent_themes = [t for t in (parsed.get("themes") or []) if isinstance(t, dict)]
    type_moves = (
        _reclassify_misfiled_notes(cfg, parsed.get("reclassifications") or [], apply=apply)
        if auto_fix_types
        else []
    )
    return llm_links_added, timeline_added, loops_added, contradictions, emergent_themes, type_moves


def run_dream(
    cfg: BrainConfig,
    *,
    days: int = 7,
    limit: int = 15,
    apply: bool = True,
    auto_fix_types: bool = True,
    write_log_note: bool = True,
) -> dict[str, Any]:
    """Overnight synthesis ('dream') cycle:
    1. Deterministic + LLM entity/relationship extraction across recent notes.
    2. Dated timeline facts stored on people/companies/projects.
    3. Cross-page contradiction detection & emergent idea synthesis.
    4. Type-drift auto-fix for misfiled notes (reversible via page_versions).
    """
    with get_conn(cfg) as conn:
        ensure_timeline_table(conn)

    det_res = extract_deterministic_links(cfg, days=days, limit=max(limit * 2, 30))
    recent_pages, known_entities, misfiled_candidates = _fetch_dream_context(cfg, days=days, limit=limit)

    llm_links_added = 0
    timeline_added = 0
    loops_added = 0
    contradictions: list[dict[str, Any]] = []
    emergent_themes: list[dict[str, Any]] = []
    type_moves: list[dict[str, str]] = []
    warnings: list[str] = []

    if recent_pages and cfg.openrouter_api_key:
        parsed, warning = _synthesize_dream_with_llm(
            cfg,
            recent_pages=recent_pages,
            known_entities=known_entities,
            misfiled_candidates=misfiled_candidates,
            auto_fix_types=auto_fix_types,
        )
        if warning:
            warnings.append(warning)
        if parsed:
            (
                llm_links_added,
                timeline_added,
                loops_added,
                contradictions,
                emergent_themes,
                type_moves,
            ) = _apply_dream_synthesis(
                cfg,
                parsed=parsed,
                recent_pages=recent_pages,
                known_entities=known_entities,
                apply=apply,
                auto_fix_types=auto_fix_types,
            )
    elif recent_pages:
        warnings.append("AI synthesis skipped; deterministic link extraction ran cleanly.")

    log_slug = ""
    if apply and write_log_note and (contradictions or emergent_themes or type_moves or timeline_added):
        log_slug = _write_dream_log_note(
            cfg,
            links_total=det_res["edges_added"] + llm_links_added,
            timeline_added=timeline_added,
            loops_added=loops_added,
            contradictions=contradictions,
            emergent_themes=emergent_themes,
            type_moves=type_moves,
        )

    return {
        "status": "ok",
        "days": days,
        "pages_reviewed": len(recent_pages),
        "deterministic_links_added": det_res["edges_added"],
        "synthesis_links_added": llm_links_added,
        "timeline_facts_added": timeline_added,
        "open_loops_added": loops_added,
        "contradictions": contradictions,
        "themes": emergent_themes,
        "type_moves": type_moves,
        "log_slug": log_slug,
        "warnings": warnings,
    }


def format_dream_markdown(report: dict[str, Any]) -> str:
    links_total = int(report.get("deterministic_links_added", 0)) + int(
        report.get("synthesis_links_added", 0)
    )
    lines = ["🌙 *Brain Synthesis Complete*", ""]
    lines.append(
        f"• Reviewed *{report.get('pages_reviewed', 0)}* recent item(s)\n"
        f"• Added *{links_total}* new connection(s)\n"
        f"• Recorded *{report.get('timeline_facts_added', 0)}* timeline update(s) "
        f"and *{report.get('open_loops_added', 0)}* follow-up(s)"
    )
    moves = report.get("type_moves") or []
    if moves:
        lines.append("")
        lines.append("*Organized Misfiled Notes:*")
        for mv in moves[:8]:
            lines.append(f"• `{mv.get('from')}` → `{mv.get('to')}`")
    contras = report.get("contradictions") or []
    if contras:
        lines.append("")
        lines.append("*Potential Contradictions Spotted:*")
        for c in contras[:5]:
            lines.append(f"• *{c.get('topic', 'Conflict')}*: {c.get('old_claim', '')} vs. {c.get('new_claim', '')}")
    themes = report.get("themes") or []
    if themes:
        lines.append("")
        lines.append("*Emerging Themes:*")
        for t in themes[:5]:
            lines.append(f"• *{t.get('title', 'Theme')}* — {t.get('summary', '')}")
    return "\n".join(lines)
