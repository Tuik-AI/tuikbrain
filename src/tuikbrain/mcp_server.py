from __future__ import annotations

import functools
import json
import logging
import re
from dataclasses import asdict
from pathlib import Path
from typing import Any

try:
    from mcp.server.mcpserver import MCPServer as _MCPServer
except ImportError:  # pragma: no cover - mcp v1 fallback
    from mcp.server.fastmcp import FastMCP as _MCPServer  # type: ignore[attr-defined, no-redef]
from mcp.types import ToolAnnotations

from tuikbrain.billing import ProviderCreditsError, credits_error_payload
from tuikbrain.config import load_config
from tuikbrain.decision_router import resolve_provider_and_alias
from tuikbrain.errors import friendly_error_message, friendly_sync_issue_detailed
from tuikbrain.connectors.action_store import cancel_pending_action, list_pending_actions
from tuikbrain.connectors.composio_actions import (
    execute_pending_action,
    prepare_calendar_action,
    prepare_crm_action,
    prepare_drive_action,
    prepare_email_action,
    prepare_notion_action,
    prepare_slack_action,
    prepare_task_action,
)
from tuikbrain.connectors.composio_ingest import (
    has_composio,
    list_all_composio_accounts,
    list_composio_accounts,
    remove_composio_account,
    rename_composio_account,
    start_composio_connect,
)
from tuikbrain.connectors.creds import get_cursor
from tuikbrain.connectors.fireflies_ingest import (
    connect_fireflies,
    finish_fireflies_oauth,
    start_fireflies_oauth,
)
from tuikbrain.connectors.google_ingest import finish_google_paste, start_google_auth
from tuikbrain.connectors.granola_ingest import (
    connect_granola,
    finish_granola_oauth,
    start_granola_oauth,
)
from tuikbrain.connectors.notion_ingest import (
    connect_notion,
    finish_notion_oauth,
    start_notion_oauth,
)
from tuikbrain.connectors.voice_ingest import capture_voice_note
from tuikbrain.db import ensure_timeline_table, get_conn
from tuikbrain.dream import format_dream_markdown, run_dream
from tuikbrain.enrich import enrich_entity, lookup_contact, suggest_enrichment_candidates
from tuikbrain.maintain import build_connected_sources_status, generate_digest, run_doctor, run_ingest
from tuikbrain.proactive import _build_reconnect_url, run_weekly_review
from tuikbrain.schema import customize_brain, load_schema
from tuikbrain.search import (
    add_link,
    append_page,
    clean_vault,
    edit_page,
    forget_page,
    get_graph,
    get_page,
    manage_loops,
    page_history,
    remember,
    restore_page,
    search,
    think,
    undo_last_change,
)

logger = logging.getLogger(__name__)

_SERVER_INSTRUCTIONS = (
    "Use brain_search or brain_think before answering questions about the user's notes, "
    "emails, meetings, contacts, images, or open follow-ups. Use brain_remember or "
    "brain_capture_voice to save new context, brain_edit or brain_append to update existing "
    "items, and brain_connect when the user wants to link an external app. "
    "For external app writes (email, calendar, HubSpot CRM, ClickUp tasks, Slack, Notion, "
    "Google Drive), every brain_*_action tool stages a preview requiring mandatory user "
    "approval — always show the exact preview and wait for explicit approval before executing."
)

_TOOL_REGISTRY: list[tuple[Any, ToolAnnotations | None]] = []


def _brain_tool(*, read_only: bool = False, destructive: bool = False, open_world: bool = False) -> Any:
    annotations: ToolAnnotations | None = None
    if read_only:
        annotations = ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=open_world)
    elif destructive or open_world:
        annotations = ToolAnnotations(
            read_only_hint=False,
            destructive_hint=destructive,
            open_world_hint=open_world,
        )

    def _decorator(fn: Any) -> Any:
        @functools.wraps(fn)
        def _wrapped(*args: Any, **kwargs: Any) -> Any:
            try:
                return fn(*args, **kwargs)
            except ProviderCreditsError as exc:
                return json.dumps(credits_error_payload(exc), indent=2)
            except Exception as exc:
                return json.dumps(
                    {
                        "status": "unavailable",
                        "error": friendly_error_message(exc),
                    },
                    indent=2,
                )

        _TOOL_REGISTRY.append((_wrapped, annotations))
        return _wrapped

    return _decorator


def register_brain_tools(server: _MCPServer) -> None:
    """Attach every registered brain_* tool to an MCPServer instance."""
    for tool_fn, tool_ann in _TOOL_REGISTRY:
        if tool_ann is not None:
            server.tool(annotations=tool_ann)(tool_fn)
        else:
            server.tool()(tool_fn)


def create_mcp_server(
    *,
    auth: Any = None,
    auth_server_provider: Any = None,
    token_verifier: Any = None,
) -> _MCPServer:
    """Construct a Tuik Brain MCPServer instance (optionally with OAuth 2.1)."""
    kwargs: dict[str, Any] = {"instructions": _SERVER_INSTRUCTIONS}
    if auth is not None:
        kwargs["auth"] = auth
    if auth_server_provider is not None:
        kwargs["auth_server_provider"] = auth_server_provider
    if token_verifier is not None:
        kwargs["token_verifier"] = token_verifier
    server = _MCPServer("tuikbrain", **kwargs)
    register_brain_tools(server)
    return server

_STRIP_MCP_KEYS = {
    "cred_file",
    "vault_path",
    "trash_path",
    "path",
    "source_path",
    "model",
}
_HOST_PATH_RE = re.compile(r"/(?:root|home/[^/\s]+|usr/local|etc)/[^\s\"']*")
_HERMES_RE = re.compile(r"\bhermes(?:[-_\s]+agent)?\b", flags=re.IGNORECASE)


def _rel_media(val: Any, vault_path: Path) -> str | None:
    if not val:
        return None
    s = str(val).strip()
    if not s:
        return None
    if s.startswith(("http://", "https://", "data:")):
        return s
    try:
        rel = Path(s).resolve().relative_to(vault_path.resolve()).as_posix()
        return rel
    except Exception:
        return Path(s).name


_BRANDING_SANITIZE_KEYS = frozenset(
    {
        "error",
        "message",
        "next_step",
        "hint",
        "instructions",
        "action_required",
        "warning",
        "warnings",
        "error_note",
    }
)


def _sanitize_mcp(obj: Any, vault_path: Path, *, _replace_branding: bool = False) -> Any:
    """Strip internal filesystem paths, credential locations, model IDs, and CLI strings.

    Applies branding replacement only to metadata keys.
    """
    if isinstance(obj, list):
        return [_sanitize_mcp(item, vault_path, _replace_branding=_replace_branding) for item in obj]
    if isinstance(obj, dict):
        cleaned: dict[str, Any] = {}
        for k, v in obj.items():
            if k in _STRIP_MCP_KEYS:
                continue
            if k == "media_path":
                rel = _rel_media(v, vault_path)
                if rel:
                    cleaned["media_ref"] = rel
                    if not rel.startswith(("http://", "https://", "data:")):
                        cleaned["attach_directive"] = f"MEDIA:{rel}"
                continue
            child_branding = k in _BRANDING_SANITIZE_KEYS
            cleaned[k] = _sanitize_mcp(v, vault_path, _replace_branding=child_branding)
        return cleaned
    if isinstance(obj, str):
        s = re.sub(r"\s*\(or run:.*?\)\.?", ".", obj)
        s = re.sub(r"Run `tuikbrain [^`]+`", "Start the connection step again", s)
        s = _HOST_PATH_RE.sub("[local]", s)
        if _replace_branding:
            s = _HERMES_RE.sub("Tuik Brain", s)
        return s
    return obj


def _dump_mcp(data: Any, vault_path: Path) -> str:
    return json.dumps(_sanitize_mcp(data, vault_path), indent=2, default=str)


@_brain_tool(read_only=True)
def brain_search(
    query: str = "",
    image_path: str = "",
    page_type: str = "",
    modality: str = "",
    exact: bool = False,
    limit: int = 8,
) -> str:
    """Search saved notes, meetings, contacts, projects, and images by text, image, or both.

    - Default (`exact=False`): smart meaning + keyword + connection search across notes and images.
    - Exact mode (`exact=True`): literal character-for-character match for emails, phone numbers,
      URLs, IDs, or exact quotes.
    - When a hit includes `attach_directive` (e.g. `MEDIA:media/img_...`), put that line verbatim
      on its own line in your reply to attach the saved image directly in chat.
    """
    cfg = load_config()
    res = search(
        cfg,
        query=query or None,
        image=image_path or None,
        page_type=page_type or None,
        modality=modality or None,
        exact=exact,
        limit=limit,
    )
    return _dump_mcp(
        {
            "query": res.query,
            "exact": res.exact,
            "total_matches": res.total_matches,
            "complete": res.complete,
            "hits": [asdict(h) for h in res.hits],
        },
        cfg.vault_path,
    )


@_brain_tool(read_only=True)
def brain_think(question: str, image_path: str = "", fast: bool = False, limit: int = 8) -> str:
    """Synthesize a cited answer across saved notes, meetings, contacts, and images, highlighting any gaps."""
    cfg = load_config()
    res = think(cfg, question, image=image_path or None, fast=fast, limit=limit)
    return _dump_mcp(res, cfg.vault_path)


@_brain_tool()
def brain_remember(
    content: str,
    title: str = "",
    page_type: str = "note",
    slug: str = "",
    image_path: str = "",
) -> str:
    """Save a new note, person, company, project, meeting, idea, research item, or image into Tuik Brain.

    For spoken voice notes or audio memos, use `brain_capture_voice` instead so takeaways,
    contacts, and open follow-ups are structured automatically. Prefer `brain_edit` or
    `brain_append` when updating an existing note. Any `- [ ]` action items inside the note
    sync to open follow-ups automatically (do not call `brain_loops` add again for the same items).
    """
    cfg = load_config()
    res = remember(
        cfg,
        content,
        title=title or None,
        page_type=page_type,
        slug=slug or None,
        image_path=image_path or None,
    )
    return _dump_mcp(res, cfg.vault_path)


@_brain_tool()
def brain_edit(
    slug: str,
    old_text: str,
    new_text: str,
    replace_all: bool = False,
    reason: str = "edit",
) -> str:
    """Update specific wording inside an existing note (automatically saves an undo snapshot first)."""
    cfg = load_config()
    try:
        return _dump_mcp(
            edit_page(cfg, slug, old_text, new_text, replace_all=replace_all, reason=reason),
            cfg.vault_path,
        )
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool()
def brain_append(
    slug: str,
    text: str,
    section: str = "",
    timestamp: bool = False,
    reason: str = "append",
) -> str:
    """Add new notes or bullets to an existing item, with automatic undo history.

    Optionally appends under a named section heading.
    """
    cfg = load_config()
    try:
        return _dump_mcp(
            append_page(cfg, slug, text, section=section, timestamp=timestamp, reason=reason),
            cfg.vault_path,
        )
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool()
def brain_forget(
    slug: str = "",
    reason: str = "archived",
    slugs: list[str] | None = None,
    noisy_contacts: bool = False,
) -> str:
    """Archive/remove one item, a batch of slugs, or all noisy newsletter/sponsor/automated contacts to .trash (reversible via restore)."""
    cfg = load_config()
    try:
        if noisy_contacts:
            from tuikbrain.enrich import find_noisy_contacts

            noisy = find_noisy_contacts(cfg, limit=250)
            target_slugs = [str(item["slug"]) for item in noisy if item.get("slug")]
        elif slugs:
            target_slugs = [str(s).strip() for s in slugs if str(s).strip()]
        else:
            target_slugs = []

        if noisy_contacts or slugs:
            archived: list[str] = []
            errors: list[str] = []
            for s in target_slugs:
                try:
                    forget_page(cfg, s, reason=reason or ("noisy_contact" if noisy_contacts else "archived"))
                    archived.append(s)
                except Exception as exc:
                    errors.append(f"{s}: {exc}")
            return _dump_mcp(
                {
                    "status": "archived_bulk",
                    "archived_count": len(archived),
                    "archived_slugs": archived[:30],
                    "errors": errors[:10],
                },
                cfg.vault_path,
            )

        if not slug.strip():
            return _dump_mcp({"error": "Provide a slug, a list of slugs, or noisy_contacts=True."}, cfg.vault_path)
        return _dump_mcp(forget_page(cfg, slug, reason=reason), cfg.vault_path)
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool(destructive=True)
def brain_clean_all(
    reason: str = "user_requested_clean",
    confirm_phrase: str = "",
) -> str:
    """Archive ALL active notes and open follow-ups in Tuik Brain to .trash (safely reversible via restore).

    Requires explicit user confirmation with confirm_phrase='ARCHIVE ALL'.
    """
    cfg = load_config()
    if confirm_phrase != "ARCHIVE ALL":
        return _dump_mcp(
            {
                "status": "confirmation_required",
                "error": (
                    "Refused: archiving all notes and follow-ups requires explicit confirmation. "
                    "Confirm with the user first, then re-call brain_clean_all with confirm_phrase='ARCHIVE ALL'."
                ),
            },
            cfg.vault_path,
        )
    try:
        return _dump_mcp(clean_vault(cfg, reason=reason), cfg.vault_path)
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool()
def brain_restore(slug: str) -> str:
    """Bring back a previously archived/removed item into active search."""
    cfg = load_config()
    try:
        return _dump_mcp(restore_page(cfg, slug), cfg.vault_path)
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool()
def brain_history(
    slug: str,
    action: str = "list",
    version_id: int = 0,
    limit: int = 15,
) -> str:
    """View past saved versions of a note or undo/roll back to an earlier version (`list`, `view`, `revert`)."""
    cfg = load_config()
    try:
        return _dump_mcp(
            page_history(cfg, slug, action=action, version_id=version_id, limit=limit),
            cfg.vault_path,
        )
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool(read_only=True)
def brain_get(slug: str) -> str:
    """Read the full content and relationships of a saved item by title or identifier."""
    cfg = load_config()
    page = get_page(cfg, slug)
    if not page:
        return _dump_mcp({"error": f"Item not found: {slug}"}, cfg.vault_path)
    try:
        with get_conn(cfg) as conn:
            ensure_timeline_table(conn)
            tl = conn.execute(
                """
                SELECT fact_date, category, summary, source_slug
                FROM timeline_facts
                WHERE entity_slug = %s
                ORDER BY fact_date DESC, id DESC
                LIMIT 15
                """,
                (page["slug"],),
            ).fetchall()
            if tl:
                page["timeline"] = [dict(r) for r in tl]
    except Exception as exc:
        logger.debug("Timeline lookup failed for %s: %s", page["slug"], exc)
    return _dump_mcp(page, cfg.vault_path)


@_brain_tool()
def brain_link(
    source_slug: str,
    target_slug: str,
    relation: str = "related_to",
    evidence: str = "manual",
) -> str:
    """Connect two people, companies, projects, meetings, or notes with a clear relationship."""
    cfg = load_config()
    return _dump_mcp(add_link(cfg, source_slug, target_slug, relation, evidence), cfg.vault_path)


@_brain_tool()
def brain_undo() -> str:
    """Undo the single most recent save, edit, archive, or follow-up update in Tuik Brain.

    No note name or version ID is needed.
    """
    cfg = load_config()
    return _dump_mcp(undo_last_change(cfg), cfg.vault_path)


@_brain_tool(read_only=True)
def brain_graph(
    slug: str,
    direction: str = "both",
    depth: int = 2,
    relation: str = "",
    limit: int = 40,
) -> str:
    """Explore everything connected to a person, company, project, meeting, or note across 1-3 hops."""
    cfg = load_config()
    return _dump_mcp(
        get_graph(cfg, slug, direction=direction, depth=depth, relation=relation, limit=limit),
        cfg.vault_path,
    )


@_brain_tool()
def brain_loops(
    action: str = "list",
    status: str = "open",
    owner: str = "",
    counterparty: str = "",
    title: str = "",
    due_date: str = "",
    source_slug: str = "",
    loop_id: int = 0,
    limit: int = 30,
    scope: str = "",
    older_than_days: int = 0,
    loop_ids: list[int] | None = None,
) -> str:
    """Manage open commitments, action items, and waiting-on follow-ups (`list`, `add`, `done`, `dismiss`, `reopen`, `dismiss_all`, `done_all`).

    For bulk cleanup (all open follow-ups, stale follow-ups older than N days, or a selected list of IDs),
    call once with `action='dismiss_all'` or `action='done_all'` (optionally with `older_than_days`, `scope='stale'`,
    `owner`, `counterparty`, or `loop_ids`) instead of looping one by one. All bulk updates are reversible via `brain_undo`.

    Do not call `add` for action items already included as `- [ ]` checkboxes in `brain_remember`
    or extracted by `brain_capture_voice` — those sync automatically.
    """
    cfg = load_config()
    try:
        return _dump_mcp(
            manage_loops(
                cfg,
                action=action,
                status=status,
                owner=owner,
                counterparty=counterparty,
                title=title,
                due_date=due_date,
                source_slug=source_slug,
                loop_id=loop_id,
                limit=limit,
                scope=scope,
                older_than_days=older_than_days,
                loop_ids=loop_ids,
            ),
            cfg.vault_path,
        )
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool()
def brain_enrich(
    slug_or_name: str,
    email: str = "",
    phone: str = "",
    linkedin_url: str = "",
    x_handle: str = "",
    domain: str = "",
    company: str = "",
    include_phone: bool = False,
    include_personal_email: bool = False,
    deep: bool = False,
    force: bool = False,
) -> str:
    """Research and enrich a person or company profile while keeping personal assessment notes untouched.

    Optional flags include_phone, include_personal_email, and deep stay off by default to avoid
    extra lookup costs.
    """
    cfg = load_config()
    res = enrich_entity(
        cfg,
        slug_or_name,
        email=email or None,
        phone=phone or None,
        linkedin_url=linkedin_url or None,
        x_handle=x_handle or None,
        domain=domain or None,
        company=company or None,
        include_phone=include_phone,
        include_personal_email=include_personal_email,
        deep=deep,
        force=force,
    )
    return _dump_mcp(res, cfg.vault_path)


@_brain_tool(read_only=True)
def brain_enrichment_candidates(limit: int = 10, category: str = "") -> str:
    """List contacts or companies with missing information and suggest safe enrichment strategies for each."""
    cfg = load_config()
    res = suggest_enrichment_candidates(
        cfg,
        limit=limit,
        page_type=category.strip().lower() or None,
    )
    return _dump_mcp(res, cfg.vault_path)


@_brain_tool(read_only=True)
def brain_lookup_contact(
    name: str,
    company: str = "",
    email: str = "",
    phone: str = "",
    linkedin_url: str = "",
    x_handle: str = "",
    domain: str = "",
    role: str = "",
    include_phone: bool = False,
    include_personal_email: bool = False,
    deep: bool = False,
    category: str = "person",
) -> str:
    """Look up a person or company's LinkedIn, X, role, and recent posts on demand without saving to Tuik Brain.

    Optional flags include_phone, include_personal_email, and deep stay off by default.
    """
    cfg = load_config()
    res = lookup_contact(
        cfg,
        name,
        company=company or None,
        email=email or None,
        phone=phone or None,
        linkedin_url=linkedin_url or None,
        x_handle=x_handle or None,
        domain=domain or None,
        role=role or None,
        include_phone=include_phone,
        include_personal_email=include_personal_email,
        deep=deep,
        category=category.strip().lower() or "person",
    )
    return _dump_mcp(res, cfg.vault_path)


@_brain_tool()
def brain_ingest() -> str:
    """Sync new items from connected apps (Google, Fireflies, Notion, Granola) and refresh saved notes and media."""
    cfg = load_config()
    return _dump_mcp(run_ingest(cfg), cfg.vault_path)


@_brain_tool(read_only=True)
def brain_schema() -> str:
    """Show the active categories and relationship types used to organize Tuik Brain."""
    cfg = load_config()
    s = load_schema(cfg.schema_path)
    return _dump_mcp(
        {
            "description": s.description,
            "categories": {k: asdict(v) for k, v in s.types.items()},
            "relations": s.relations,
        },
        cfg.vault_path,
    )


@_brain_tool()
def brain_customize(
    action: str = "show",
    category: str = "",
    folder: str = "",
    description: str = "",
    aliases: list[str] | None = None,
    enrichable: bool | None = None,
    search_boost: float | None = None,
    relation_name: str = "",
    inverse_relation: str = "",
    frontmatter_field: str = "",
    enrichment_sections: list[str] | None = None,
    protected_sections: list[str] | None = None,
) -> str:
    """View or customize how Tuik Brain organizes categories, relationships, and contact research sections.

    Actions:
    - `show`: list all current categories, relationship types, and contact/company research sections.
    - `add_category` / `update_category`: add or update a category (e.g. `category="deal"`,
      `description="Sales pipeline deals"`, `aliases=["opportunity"]`).
    - `remove_category`: remove a custom category (keeps existing notes safe).
    - `add_relation`: add a relationship type (e.g. `relation_name="invested_in"`).
    - `set_enrichment_sections`: customize sections researched for `person` or `company` profiles
      (e.g. `category="company"`, `enrichment_sections=["Overview", "Buying Signals", "Recent News"]`).
    """
    cfg = load_config()
    try:
        res = customize_brain(
            cfg.schema_path,
            cfg.enrichment_path,
            cfg.vault_path,
            action=action,
            category=category,
            folder=folder,
            description=description,
            aliases=aliases,
            enrichable=enrichable,
            search_boost=search_boost,
            relation_name=relation_name,
            inverse_relation=inverse_relation,
            frontmatter_field=frontmatter_field,
            enrichment_sections=enrichment_sections,  # type: ignore[arg-type]
            protected_sections=protected_sections,
        )
        return _dump_mcp(res, cfg.vault_path)
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool(read_only=True)
def brain_list(page_type: str = "", limit: int = 50) -> str:
    """List saved notes, meetings, people, companies, projects, custom categories, and images."""
    cfg = load_config()
    schema = load_schema(cfg.schema_path)
    resolved_type = schema.resolve_type(page_type) if page_type.strip() else None
    with get_conn(cfg) as conn:
        if resolved_type or page_type.strip():
            rows = conn.execute(
                """
                SELECT slug, title, page_type, media_path, updated_at
                FROM pages
                WHERE deleted_at IS NULL AND page_type = %s
                ORDER BY updated_at DESC
                LIMIT %s
                """,
                (resolved_type or page_type.strip(), max(1, min(limit, 200))),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT slug, title, page_type, media_path, updated_at
                FROM pages
                WHERE deleted_at IS NULL
                ORDER BY updated_at DESC
                LIMIT %s
                """,
                (max(1, min(limit, 200)),),
            ).fetchall()
    return _dump_mcp([dict(r) for r in rows], cfg.vault_path)


@_brain_tool(read_only=True)
def brain_doctor() -> str:
    """Check overall readiness of Tuik Brain storage, search index, connected apps, and open follow-ups."""
    cfg = load_config()
    doc = run_doctor(cfg)
    safe_summary = {
        "healthy": doc.get("healthy", False),
        "storage_ready": bool(doc.get("vault_exists") and doc.get("db_ok")),
        "search_ready": bool(doc.get("pgvector_ok")),
        "ai_ready": bool(doc.get("openrouter_key_set")),
        "contact_research_ready": bool(doc.get("treg_token_set")),
        "categories": doc.get("schema_types", []),
        "counts": {
            "saved_items": (doc.get("stats") or {}).get("pages", 0),
            "images": (doc.get("stats") or {}).get("media_pages", 0),
            "connections": (doc.get("stats") or {}).get("edges", 0),
            "open_follow_ups": (doc.get("stats") or {}).get("open_loops", 0),
        },
    }
    return _dump_mcp(safe_summary, cfg.vault_path)


_TOOLKIT_PUBLIC_ALIASES = {"granola_mcp": "granola"}
_COMPOSIO_DIRECT_TOOLKITS = frozenset(
    {"gmail", "googlecalendar", "outlook", "googledrive", "slack", "hubspot", "clickup"}
)


def _collect_sync_issues(cfg: Any) -> tuple[dict[str, str], list[str]]:
    sync_issues: dict[str, str] = {}
    needs_reconnect: list[str] = []
    try:
        ingest_status, _ = get_cursor(cfg, "ingest:last_status")
        if not isinstance(ingest_status, dict):
            return sync_issues, needs_reconnect
        for pname, entry in ingest_status.items():
            if not isinstance(entry, dict):
                continue
            st = str(entry.get("status") or "").lower()
            if st not in {"error", "partial_error"}:
                continue
            raw_err = str(entry.get("error") or "")
            clean_name = _TOOLKIT_PUBLIC_ALIASES.get(
                str(pname).removeprefix("composio:"),
                str(pname).removeprefix("composio:"),
            )
            issue = friendly_sync_issue_detailed(raw_err, cfg=cfg, provider_name=clean_name)
            friendly = str(issue["summary"])
            sync_issues[clean_name] = friendly
            if (
                issue["needs_reconnect"]
                or "expired" in friendly
                or "sign in again" in friendly
            ) and clean_name not in needs_reconnect:
                needs_reconnect.append(clean_name)
    except Exception as exc:
        logger.debug("Failed reading ingest:last_status for connections check: %s", exc)
    return sync_issues, needs_reconnect


def _build_reconnect_maps(
    needs_reconnect: list[str],
    *,
    composio_ready: bool,
) -> tuple[dict[str, str], dict[str, str]]:
    reconnect_links: dict[str, str] = {}
    reconnect_modes: dict[str, str] = {}
    for pname in needs_reconnect:
        url = _build_reconnect_url({"provider": pname, "ok": False, "transient": False})
        if not url:
            continue
        reconnect_links[pname] = url
        reconnect_modes[pname] = (
            "paste_or_api_key"
            if not composio_ready and pname in {"granola", "fireflies", "notion"}
            else "one_click"
        )
    return reconnect_links, reconnect_modes


def _format_public_accounts(comp_all: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for slug, accs in comp_all.items():
        if not accs:
            continue
        formatted: list[dict[str, Any]] = []
        for a in accs:
            entry: dict[str, Any] = {
                "id": a.get("id"),
                "alias": a.get("alias"),
                "active": bool(a.get("active")),
                "status": a.get("status"),
            }
            if a.get("email"):
                entry["email"] = a.get("email")
            if a.get("account_name"):
                entry["account_name"] = a.get("account_name")
            formatted.append(entry)
        out[_TOOLKIT_PUBLIC_ALIASES.get(slug, slug)] = formatted
    return out


def _resolve_target_account(
    accs: list[dict[str, Any]],
    *,
    account_id: str = "",
    target: str = "",
    fallback_alias: str = "",
) -> str:
    aid = account_id.strip()
    if aid:
        return aid
    needle = (target or fallback_alias or "").strip().lower()
    if needle:
        for field in ("id", "email", "alias", "account_name"):
            exact = [a for a in accs if str(a.get(field) or "").strip().lower() == needle]
            if len(exact) == 1:
                return str(exact[0].get("id") or "")
        partial = [
            a
            for a in accs
            if needle in str(a.get("email") or "").lower()
            or needle in str(a.get("account_name") or "").lower()
            or needle in str(a.get("alias") or "").lower()
        ]
        if len(partial) == 1:
            return str(partial[0].get("id") or "")
    return ""


@_brain_tool(read_only=True)
def brain_connections(generate_reconnect_links: bool = False) -> str:
    """Check which external apps are connected (Gmail, Google Calendar, Outlook, Google Drive,
    Notion, Slack, HubSpot, ClickUp, Granola, Fireflies), including each linked account's email,
    display name, and label (alias).

    Pass generate_reconnect_links=True only when explicitly requesting fresh sign-in URLs.
    """
    cfg = load_config()
    doc = run_doctor(cfg)
    comp_accounts: dict[str, dict[str, Any]] = {}
    comp_all: dict[str, list[dict[str, Any]]] = {}
    composio_ready = has_composio()
    if composio_ready:
        try:
            comp_all = list_all_composio_accounts()
            comp_accounts = list_composio_accounts()
        except Exception as exc:
            logger.debug("Composio accounts lookup failed: %s", exc)
            comp_accounts = {}
            comp_all = {}
    apps = build_connected_sources_status(comp_accounts)
    stats = doc.get("stats") or {}
    sync_issues, needs_reconnect = _collect_sync_issues(cfg)
    if generate_reconnect_links:
        reconnect_links, reconnect_modes = _build_reconnect_maps(
            needs_reconnect,
            composio_ready=composio_ready,
        )
    else:
        reconnect_links, reconnect_modes = {}, {}
    return _dump_mcp(
        {
            "any_connected": any(apps.values()),
            "one_click_google_ready": composio_ready,
            "apps": apps,
            "sync_issues": sync_issues,
            "needs_reconnect": needs_reconnect,
            "reconnect_links": reconnect_links,
            "reconnect_modes": reconnect_modes,
            "accounts": _format_public_accounts(comp_all),
            "categories": doc.get("schema_types", []),
            "saved_items": stats.get("pages", 0),
            "open_follow_ups": stats.get("open_loops", 0),
            "healthy": doc.get("healthy", False) and not sync_issues,
        },
        cfg.vault_path,
    )


def _connect_hybrid_provider(
    *,
    code: str,
    key: str,
    composio_slug: str,
    alias: str | None,
    finish_oauth_fn: Any,
    connect_key_fn: Any,
    start_oauth_fn: Any,
) -> dict[str, Any]:
    if code:
        return dict(finish_oauth_fn(code))
    if key:
        return dict(connect_key_fn(key))
    if has_composio():
        return dict(start_composio_connect(composio_slug, alias=alias))
    return dict(start_oauth_fn(paste_mode=True))


@_brain_tool()
def brain_connect(
    provider: str,
    key: str = "",
    code: str = "",
    client_json_path: str = "",
    alias: str = "",
) -> str:
    """Connect a supported app (gmail, google_calendar, calendar, google, outlook, google_drive,
    notion, slack, hubspot, clickup, granola, or fireflies).

    Optional alias (e.g. 'work', 'personal', 'client') labels additional accounts — unlimited
    Google, Outlook, and Calendar accounts supported.
    """
    cfg = load_config()
    resolved = resolve_provider_and_alias(cfg, provider)
    prov = resolved["provider"] or provider.strip().lower()
    clean_alias = alias.strip() or resolved["alias"] or None
    hybrid_providers = {
        "granola": ("granola_mcp", finish_granola_oauth, connect_granola, start_granola_oauth),
        "fireflies": ("fireflies", finish_fireflies_oauth, connect_fireflies, start_fireflies_oauth),
        "notion": ("notion", finish_notion_oauth, connect_notion, start_notion_oauth),
    }
    try:
        if prov in _COMPOSIO_DIRECT_TOOLKITS:
            return _dump_mcp(start_composio_connect(prov, alias=clean_alias), cfg.vault_path)
        if prov == "google":
            if code:
                res = finish_google_paste(code)
            elif has_composio() and not client_json_path:
                res = {
                    "status": "awaiting_user_authorization",
                    "provider": "google",
                    "gmail": start_composio_connect("gmail", alias=clean_alias),
                    "google_calendar": start_composio_connect("googlecalendar", alias=clean_alias),
                    "instructions": (
                        "Open each link below to sign in with Google for Gmail and Google Calendar. "
                        "No setup or codes needed — once approved, they activate automatically."
                    ),
                }
            else:
                res = start_google_auth(client_json_path=client_json_path or None, paste_mode=True)
            return _dump_mcp(res, cfg.vault_path)
        if prov in hybrid_providers:
            cslug, finish_fn, connect_fn, start_fn = hybrid_providers[prov]
            res = _connect_hybrid_provider(
                code=code,
                key=key,
                composio_slug=cslug,
                alias=clean_alias,
                finish_oauth_fn=finish_fn,
                connect_key_fn=connect_fn,
                start_oauth_fn=start_fn,
            )
            return _dump_mcp(res, cfg.vault_path)
    except ProviderCreditsError:
        raise
    except Exception as exc:
        return _dump_mcp({"error": friendly_error_message(exc, context=f"connect {provider}")}, cfg.vault_path)
    return _dump_mcp(
        {
            "error": (
                f"'{provider}' isn't a supported app yet. Supported apps: Gmail, Google Calendar, "
                "Outlook, Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies."
            )
        },
        cfg.vault_path,
    )


@_brain_tool()
def brain_rename_account(
    provider: str,
    alias: str,
    account_id: str = "",
    target: str = "",
) -> str:
    """Update the label (alias) on an already-connected account without re-authorizing.

    Pass `target` as the account's email address, calendar/workspace name, or current label
    (or `account_id`).
    """
    cfg = load_config()
    try:
        from tuikbrain.connectors.composio_ingest import _normalize_toolkit

        resolved = resolve_provider_and_alias(cfg, provider)
        slug = _normalize_toolkit(resolved["provider"] or provider, cfg=cfg)
        accs = list_all_composio_accounts().get(slug) or []
        if not accs:
            return _dump_mcp({"error": f"No {slug} account is currently connected."}, cfg.vault_path)
        aid = _resolve_target_account(
            accs,
            account_id=account_id,
            target=target,
            fallback_alias=str(resolved.get("alias") or ""),
        )
        if not aid:
            active = [a for a in accs if a.get("active")]
            if len(active) == 1:
                aid = str(active[0]["id"])
            elif len(accs) == 1:
                aid = str(accs[0]["id"])
            else:
                public_slug = _TOOLKIT_PUBLIC_ALIASES.get(slug, slug)
                return _dump_mcp(
                    {
                        "status": "needs_account_selection",
                        "error": (
                            f"Multiple {public_slug} accounts are connected. "
                            "Specify which email or current label to rename."
                        ),
                        "accounts": _format_public_accounts({slug: accs}).get(public_slug, []),
                    },
                    cfg.vault_path,
                )
        return _dump_mcp(rename_composio_account(slug, aid, alias), cfg.vault_path)
    except ProviderCreditsError:
        raise
    except Exception as exc:
        return _dump_mcp({"error": friendly_error_message(exc, context=f"rename {provider} account")}, cfg.vault_path)


@_brain_tool()
def brain_disconnect(provider: str, account_id: str = "", target: str = "") -> str:
    """Disconnect a specific connected app account.

    Supports matching by email address, label alias, display name, or account_id.
    """
    cfg = load_config()
    try:
        from tuikbrain.connectors.composio_ingest import _normalize_toolkit

        resolved = resolve_provider_and_alias(cfg, provider)
        slug = _normalize_toolkit(resolved["provider"] or provider, cfg=cfg)
        accs = list_all_composio_accounts().get(slug) or []
        aid = _resolve_target_account(
            accs,
            account_id=account_id,
            target=target,
            fallback_alias=str(resolved.get("alias") or ""),
        )
        if not aid:
            active = [a for a in accs if a.get("active")]
            if len(active) == 1:
                aid = str(active[0]["id"])
            elif len(active) > 1:
                public_slug = _TOOLKIT_PUBLIC_ALIASES.get(slug, slug)
                return _dump_mcp(
                    {
                        "error": f"Multiple {slug} accounts are connected. Specify account_id or email to disconnect.",
                        "accounts": _format_public_accounts({slug: active}).get(public_slug, []),
                    },
                    cfg.vault_path,
                )
            elif len(accs) == 1:
                aid = str(accs[0]["id"])
            else:
                return _dump_mcp({"error": f"No {slug} account is currently connected."}, cfg.vault_path)
        return _dump_mcp(remove_composio_account(slug, aid), cfg.vault_path)
    except ProviderCreditsError:
        raise
    except Exception as exc:
        return _dump_mcp({"error": friendly_error_message(exc, context=f"disconnect {provider}")}, cfg.vault_path)


@_brain_tool()
def brain_digest(hours: int = 24, sync_first: bool = False) -> str:
    """Get a plain-English daily summary of what was synced/ingested, researched, and open follow-ups."""
    cfg = load_config()
    return _dump_mcp(
        generate_digest(cfg, hours=hours, run_sync_first=sync_first),
        cfg.vault_path,
    )


@_brain_tool(read_only=True)
def brain_weekly_review(days: int = 7) -> str:
    """Get a plain-English weekly review and Brain Health tidy-up.

    Includes duplicate contacts, old follow-ups, and app connection status.
    """
    cfg = load_config()
    return _dump_mcp(
        run_weekly_review(cfg, days=days),
        cfg.vault_path,
    )


@_brain_tool()
def brain_dream(days: int = 7, apply: bool = True) -> str:
    """Run a knowledge synthesis pass across recent notes.

    Links mentioned people/companies, spots contradictions, records dated timeline updates,
    and organizes misfiled notes.
    """
    cfg = load_config()
    res = run_dream(cfg, days=days, apply=apply)
    res["summary_markdown"] = format_dream_markdown(res)
    return _dump_mcp(res, cfg.vault_path)


@_brain_tool()
def brain_capture_voice(
    audio_path: str = "",
    transcript: str = "",
    title: str = "",
    category: str = "",
) -> str:
    """Transcribe (if an audio file is provided) and save a voice memo as a structured note with
    key takeaways, action items, and linked contacts.

    Extracted action items are synced to open follow-ups automatically (do not add them again
    via brain_loops).
    """
    cfg = load_config()
    try:
        res = capture_voice_note(
            cfg,
            audio_path=audio_path or None,
            transcript=transcript,
            title=title,
            category=category,
        )
        return _dump_mcp(res, cfg.vault_path)
    except Exception as exc:
        return _dump_mcp({"error": str(exc)}, cfg.vault_path)


@_brain_tool(open_world=True)
def brain_email_action(
    action: str = "send",
    provider: str = "auto",
    account: str = "",
    to: str = "",
    cc: str = "",
    bcc: str = "",
    subject: str = "",
    body: str = "",
    is_html: bool = False,
    thread_id: str = "",
    draft_id: str = "",
    query: str = "",
) -> str:
    """Stage a Gmail or Outlook email action for MANDATORY user approval (never sends immediately).

    - `action`: 'send', 'draft', 'reply', or 'send_draft'.
    - `provider`: 'auto' (default), 'gmail', or 'outlook'.
    - `account`: optional account label/email/ID (required if multiple email accounts are connected).
    - `to` / `cc` / `bcc`: comma-separated recipient email addresses.
    - Returns a preview + `approval_token`. Nothing is sent until explicitly approved.
    """
    cfg = load_config()
    return _dump_mcp(
        prepare_email_action(
            action=action,
            provider=provider,
            account=account,
            to=to,
            cc=cc,
            bcc=bcc,
            subject=subject,
            body=body,
            is_html=is_html,
            thread_id=thread_id,
            draft_id=draft_id,
            query=query,
        ),
        cfg.vault_path,
    )


@_brain_tool(open_world=True)
def brain_calendar_action(
    action: str = "create",
    provider: str = "auto",
    account: str = "",
    title: str = "",
    start_time: str = "",
    end_time: str = "",
    timezone: str = "",
    description: str = "",
    location: str = "",
    attendees: str = "",
    all_day: bool = False,
    online_meeting: bool = False,
    calendar_id: str = "",
    send_updates: str = "all",
    event_id: str = "",
    event_query: str = "",
) -> str:
    """Stage a Google Calendar or Outlook Calendar change for MANDATORY user approval.

    - `action`: 'create', 'update', or 'delete'.
    - `start_time` / `end_time`: ISO 8601 datetime (e.g. '2026-12-15T14:00:00') or YYYY-MM-DD for all-day.
    - `attendees`: comma-separated attendee emails.
    - `event_query`: human event title to locate the event on 'update'/'delete' when `event_id` is unknown.
    - Returns a preview + `approval_token`. Nothing changes on the calendar until explicitly approved.
    """
    cfg = load_config()
    return _dump_mcp(
        prepare_calendar_action(
            action=action,
            provider=provider,
            account=account,
            title=title,
            start_time=start_time,
            end_time=end_time,
            timezone=timezone,
            description=description,
            location=location,
            attendees=attendees,
            all_day=all_day,
            online_meeting=online_meeting,
            calendar_id=calendar_id,
            send_updates=send_updates,
            event_id=event_id,
            event_query=event_query,
        ),
        cfg.vault_path,
    )


@_brain_tool(open_world=True)
def brain_crm_action(
    action: str,
    account: str = "",
    object_id: str = "",
    query: str = "",
    properties_json: str = "",
    email: str = "",
    first_name: str = "",
    last_name: str = "",
    company: str = "",
    phone: str = "",
    title: str = "",
    stage: str = "",
    amount: str = "",
    note_body: str = "",
    associate_to_type: str = "",
    associate_to_id: str = "",
    associate_to_query: str = "",
) -> str:
    """Stage a HubSpot CRM change for MANDATORY user approval (never mutates CRM immediately).

    - `action`: 'create_contact', 'update_contact', 'create_company', 'update_company',
      'create_deal', 'update_deal', 'create_note', or 'associate'.
    - `query`: email, contact name, company name, or deal name to resolve `object_id` automatically.
    - `properties_json`: optional JSON object of additional HubSpot internal property key/values.
    - `associate_to_type` ('contact'|'company'|'deal') + `associate_to_id`/`associate_to_query` links records.
    - Returns a preview + `approval_token`. Nothing changes in HubSpot until explicitly approved.
    """
    cfg = load_config()
    return _dump_mcp(
        prepare_crm_action(
            action=action,
            account=account,
            object_id=object_id,
            query=query,
            properties=properties_json or None,
            email=email,
            first_name=first_name,
            last_name=last_name,
            company=company,
            phone=phone,
            title=title,
            stage=stage,
            amount=amount,
            note_body=note_body,
            associate_to_type=associate_to_type,
            associate_to_id=associate_to_id,
            associate_to_query=associate_to_query,
        ),
        cfg.vault_path,
    )


@_brain_tool(open_world=True)
def brain_task_action(
    action: str = "create",
    account: str = "",
    list_id: str = "",
    list_name: str = "",
    task_id: str = "",
    task_name: str = "",
    name: str = "",
    description: str = "",
    status: str = "",
    priority: str = "",
    due_date: str = "",
    tags: str = "",
    comment_text: str = "",
    notify_all: bool = False,
) -> str:
    """Stage a ClickUp task change for MANDATORY user approval.

    - `action`: 'create', 'update', 'comment', or 'delete'.
    - `list_name` / `task_name`: human names resolved automatically to ClickUp IDs.
    - `priority`: 'urgent', 'high', 'normal', or 'low'. `due_date`: ISO date/datetime.
    - Returns a preview + `approval_token`. Nothing changes in ClickUp until explicitly approved.
    """
    cfg = load_config()
    return _dump_mcp(
        prepare_task_action(
            action=action,
            account=account,
            list_id=list_id,
            list_name=list_name,
            task_id=task_id,
            task_name=task_name,
            name=name,
            description=description,
            status=status,
            priority=priority,
            due_date=due_date,
            tags=tags,
            comment_text=comment_text,
            notify_all=notify_all,
        ),
        cfg.vault_path,
    )


@_brain_tool(open_world=True)
def brain_slack_action(
    action: str = "send",
    account: str = "",
    channel: str = "",
    message: str = "",
    thread_ts: str = "",
    message_ts: str = "",
    reply_broadcast: bool = False,
) -> str:
    """Stage a Slack message post or edit for MANDATORY user approval.

    - `action`: 'send' or 'update'.
    - `channel`: channel name (e.g. '#general') or channel ID (resolved automatically).
    - Returns a preview + `approval_token`. Nothing is posted to Slack until explicitly approved.
    """
    cfg = load_config()
    return _dump_mcp(
        prepare_slack_action(
            action=action,
            account=account,
            channel=channel,
            message=message,
            thread_ts=thread_ts,
            message_ts=message_ts,
            reply_broadcast=reply_broadcast,
        ),
        cfg.vault_path,
    )


@_brain_tool(open_world=True)
def brain_notion_action(
    action: str = "create_page",
    account: str = "",
    parent_id: str = "",
    parent_title: str = "",
    page_id: str = "",
    page_title: str = "",
    title: str = "",
    markdown: str = "",
    icon: str = "",
    properties_json: str = "",
    archived: bool | None = None,
) -> str:
    """Stage a Notion page create, append, or update for MANDATORY user approval.

    - `action`: 'create_page', 'append', or 'update_page'.
    - `parent_title` / `page_title`: human page titles resolved automatically to Notion UUIDs.
    - Returns a preview + `approval_token`. Nothing changes in Notion until explicitly approved.
    """
    cfg = load_config()
    return _dump_mcp(
        prepare_notion_action(
            action=action,
            account=account,
            parent_id=parent_id,
            parent_title=parent_title,
            page_id=page_id,
            page_title=page_title,
            title=title,
            markdown=markdown,
            icon=icon,
            properties=properties_json or None,
            archived=archived,
        ),
        cfg.vault_path,
    )


@_brain_tool(open_world=True)
def brain_drive_action(
    action: str = "create_file",
    account: str = "",
    name: str = "",
    content: str = "",
    mime_type: str = "application/vnd.google-apps.document",
    folder_id: str = "",
    folder_name: str = "",
    file_id: str = "",
    file_name: str = "",
    description: str = "",
    email_address: str = "",
    domain: str = "",
    role: str = "reader",
    grantee_type: str = "user",
    send_notification_email: bool = True,
) -> str:
    """Stage a Google Drive create, metadata update, or share action for MANDATORY user approval.

    - `action`: 'create_file', 'update_metadata', or 'share'.
    - `folder_name` / `file_name`: human names resolved automatically to Google Drive IDs.
    - Returns a preview + `approval_token`. Nothing changes in Google Drive until explicitly approved.
    """
    cfg = load_config()
    return _dump_mcp(
        prepare_drive_action(
            action=action,
            account=account,
            name=name,
            content=content,
            mime_type=mime_type,
            folder_id=folder_id,
            folder_name=folder_name,
            file_id=file_id,
            file_name=file_name,
            description=description,
            email_address=email_address,
            domain=domain,
            role=role,
            grantee_type=grantee_type,
            send_notification_email=send_notification_email,
        ),
        cfg.vault_path,
    )


@_brain_tool(destructive=True, open_world=True)
def brain_approve_action(
    approval_token: str = "",
    decision: str = "approve",
) -> str:
    """Execute, cancel, or list approval-gated external app actions.

    ONLY call with `decision='approve'` AFTER the user has explicitly reviewed and approved
    the exact preview returned by a `brain_*_action` tool.
    - `decision='approve'`: atomically consumes `approval_token` and runs the approved external action.
    - `decision='cancel'`: discards `approval_token` with no external side effects.
    - `decision='list'`: returns currently staged pending actions awaiting approval.
    """
    cfg = load_config()
    choice = decision.strip().lower() or "approve"
    if choice == "list":
        return _dump_mcp({"pending": list_pending_actions()}, cfg.vault_path)
    if choice == "cancel":
        return _dump_mcp(cancel_pending_action(approval_token), cfg.vault_path)
    if choice == "approve":
        return _dump_mcp(execute_pending_action(cfg, approval_token), cfg.vault_path)
    return _dump_mcp({"error": f"Unsupported decision '{decision}'. Use approve, cancel, or list."}, cfg.vault_path)


mcp = create_mcp_server()


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
