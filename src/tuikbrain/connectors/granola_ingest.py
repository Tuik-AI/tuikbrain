from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from tuikbrain.config import BrainConfig
from tuikbrain.connectors.creds import (
    ensure_attendee_person_stubs,
    get_cursor,
    ingest_session,
    load_cred,
    mark_ingested,
    save_cred,
    set_cursor,
    should_skip_ingested,
    stable_content_fingerprint,
    write_vault_note,
)
from tuikbrain.connectors.mcp_oauth import (
    build_mcp_oauth_provider,
    discover_mcp_oauth,
    finish_mcp_oauth,
    has_mcp_oauth,
    start_mcp_oauth,
)
from tuikbrain.indexer import slugify

logger = logging.getLogger(__name__)

GRANOLA_API_BASE = "https://public-api.granola.ai/v1"
GRANOLA_MCP_URL = "https://mcp.granola.ai/mcp"
GRANOLA_PRM_URL = "https://mcp.granola.ai/.well-known/oauth-protected-resource"
GRANOLA_OAUTH_REDIRECT_PORT = 41998
GRANOLA_OAUTH_REDIRECT_URI = f"http://127.0.0.1:{GRANOLA_OAUTH_REDIRECT_PORT}/callback"


def has_granola_oauth() -> bool:
    return has_mcp_oauth("granola_mcp_oauth")


def _discover_granola_oauth() -> dict[str, Any]:
    return discover_mcp_oauth(GRANOLA_PRM_URL, GRANOLA_MCP_URL, http_client_cls=httpx.Client)


def start_granola_oauth(*, paste_mode: bool = True, listen_seconds: int = 120) -> dict[str, Any]:
    res = start_mcp_oauth(
        provider="granola",
        cred_name="granola_mcp_oauth",
        pending_cred_name="granola_mcp_pending",
        prm_url=GRANOLA_PRM_URL,
        mcp_url=GRANOLA_MCP_URL,
        redirect_port=GRANOLA_OAUTH_REDIRECT_PORT,
        paste_mode=paste_mode,
        listen_seconds=listen_seconds,
        api_key_hint="Or reply with a Granola Business/Enterprise API key instead.",
        discover_fn=lambda _prm, _mcp: _discover_granola_oauth(),
        load_cred_fn=load_cred,
        save_cred_fn=save_cred,
        http_client_cls=httpx.Client,
    )
    if res.get("status") == "pending_oauth":
        res["supports_api_key"] = True
    return res


def finish_granola_oauth(code_or_url: str) -> dict[str, Any]:
    return finish_mcp_oauth(
        provider="granola",
        cred_name="granola_mcp_oauth",
        pending_cred_name="granola_mcp_pending",
        code_or_url=code_or_url,
        load_cred_fn=load_cred,
        save_cred_fn=save_cred,
        http_client_cls=httpx.Client,
    )


async def _pull_granola_mcp_notes() -> list[dict[str, Any]]:
    saved = load_cred("granola_mcp_oauth") or {}
    active_redirect_uri = str(saved.get("registered_redirect_uri") or GRANOLA_OAUTH_REDIRECT_URI)
    auth = build_mcp_oauth_provider(
        cred_name="granola_mcp_oauth",
        mcp_url=GRANOLA_MCP_URL,
        redirect_port=GRANOLA_OAUTH_REDIRECT_PORT,
        redirect_uri_override=active_redirect_uri,
    )
    from mcp.shared._httpx_utils import create_mcp_http_client

    async with create_mcp_http_client(auth=auth) as http_client:
        async with streamable_http_client(GRANOLA_MCP_URL, http_client=http_client) as streams:
            read_stream, write_stream = streams[0], streams[1]
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                listed = await session.call_tool("list_meetings", {})
                raw_text = "\n".join(
                    getattr(c, "text", "") for c in listed.content if getattr(c, "type", "") == "text"
                )
                meetings: list[dict[str, Any]] = []
                try:
                    parsed = json.loads(raw_text)
                    if isinstance(parsed, list):
                        meetings = parsed
                    elif isinstance(parsed, dict):
                        meetings = parsed.get("meetings") or parsed.get("notes") or []
                except json.JSONDecodeError as exc:
                    logger.debug("Failed decoding Granola list_meetings payload: %s", exc)
                ids = [str(m.get("id")) for m in meetings if isinstance(m, dict) and m.get("id")]
                if not ids:
                    return meetings
                detailed = await session.call_tool("get_meetings", {"meeting_ids": ids[:25]})
                det_text = "\n".join(
                    getattr(c, "text", "") for c in detailed.content if getattr(c, "type", "") == "text"
                )
                try:
                    det_parsed = json.loads(det_text)
                    if isinstance(det_parsed, list):
                        return det_parsed
                    if isinstance(det_parsed, dict):
                        return det_parsed.get("meetings") or det_parsed.get("notes") or meetings
                except json.JSONDecodeError as exc:
                    logger.debug("Failed decoding Granola get_meetings payload: %s", exc)
                    return meetings
                return meetings


def ingest_granola_mcp(cfg: BrainConfig) -> dict[str, Any]:
    if not has_granola_oauth():
        return {"status": "skipped", "reason": "Granola MCP OAuth not connected", "written": 0}
    with ingest_session(cfg):
        try:
            notes = asyncio.run(_pull_granola_mcp_notes())
        except BaseException as exc:
            if "OAuthFlowError" in repr(exc) or "redirect handler" in str(exc).lower():
                raise RuntimeError("Granola sign-in expired — tap /connect granola to reconnect.") from exc
            raise
        written = 0
        for n in notes:
            if not isinstance(n, dict):
                continue
            nid = str(n.get("id") or "")
            title = str(n.get("title") or "Granola Meeting").strip()
            created_at = str(n.get("date") or n.get("created_at") or n.get("meeting_at") or "")
            attendees_raw = n.get("attendees") or []
            attendees = [
                str(a.get("name") or a.get("email")) if isinstance(a, dict) else str(a)
                for a in attendees_raw
                if a
            ]
            summary = str(n.get("summary") or n.get("notes_markdown") or n.get("summary_markdown") or n.get("private_notes") or "")
            if _render_granola_note(
                cfg,
                nid or slugify(title),
                title,
                created_at,
                attendees,
                summary,
                remote_updated_at=str(n.get("updated_at") or ""),
            ):
                written += 1
        set_cursor(cfg, "native:granola_mcp", {"count": written})
        return {"status": "ok", "source": "granola_mcp_oauth", "written": written}


def connect_granola(api_key: str) -> dict[str, Any]:
    key = api_key.strip()
    with httpx.Client(timeout=20.0) as client:
        r = client.get(
            f"{GRANOLA_API_BASE}/notes",
            headers={"Authorization": f"Bearer {key}"},
            params={"limit": 1},
        )
        r.raise_for_status()
    path = save_cred("granola", {"api_key": key})
    return {"status": "connected", "provider": "granola", "cred_file": str(path)}


def _get_granola_key() -> str | None:
    env_key = os.environ.get("GRANOLA_API_KEY", "").strip()
    if env_key:
        return env_key
    saved = load_cred("granola")
    return str(saved["api_key"]).strip() if saved and saved.get("api_key") else None


def _render_granola_note(
    cfg: BrainConfig,
    note_id: str,
    title: str,
    created_at: str,
    attendees: list[str],
    summary: str,
    transcript_text: str = "",
    *,
    remote_updated_at: str = "",
) -> bool:
    stem = slugify(f"{created_at[:10]}-{title[:48]}-{note_id[:10]}")
    fp = stable_content_fingerprint([title, created_at, attendees, summary, transcript_text])
    if note_id and should_skip_ingested(
        cfg,
        source="granola",
        external_id=note_id,
        remote_updated_at=remote_updated_at,
        content_fingerprint=fp,
        expected_rel_path=f"meetings/{stem}.md",
    ):
        return False
    fm = {
        "type": "meeting",
        "title": title,
        "source": "granola",
        "date": created_at,
        "attendees": attendees,
        "external_id": note_id,
    }
    parts = [
        f"# {title}",
        "",
        f"- **Date:** {created_at}",
        f"- **Attendees:** {', '.join(attendees)}",
    ]
    if summary:
        parts.extend(["", "## Summary", summary.strip()])
    if transcript_text:
        parts.extend(["", "## Transcript", transcript_text.strip()])
    written_path = write_vault_note(cfg.vault_path, "meetings", stem, fm, "\n".join(parts) + "\n", cfg=cfg)
    if note_id:
        mark_ingested(
            cfg,
            source="granola",
            external_id=note_id,
            page_slug=f"meetings/{stem}",
            remote_updated_at=remote_updated_at,
            content_fingerprint=fp,
        )
    if written_path is None:
        return False
    att_objs = [
        {"name": a if "@" not in a else "", "email": a if "@" in a else ""}
        for a in attendees
        if a
    ]
    ensure_attendee_person_stubs(cfg.vault_path, att_objs, source="granola", cfg=cfg)
    return True


def ingest_granola_api(cfg: BrainConfig, *, include_transcript: bool = False) -> dict[str, Any]:
    key = _get_granola_key()
    if not key:
        return {"status": "skipped", "reason": "Granola API key not configured", "written": 0}

    with ingest_session(cfg):
        _, last_sync = get_cursor(cfg, "native:granola")
        since = (last_sync or (datetime.now(UTC) - timedelta(days=30))).date().isoformat()
        headers = {"Authorization": f"Bearer {key}"}

        written = 0
        cursor: str | None = None
        with httpx.Client(timeout=30.0, headers=headers) as client:
            while True:
                params: dict[str, Any] = {"created_after": since}
                if cursor:
                    params["cursor"] = cursor
                r = client.get(f"{GRANOLA_API_BASE}/notes", params=params)
                r.raise_for_status()
                data = r.json()
                for n in data.get("notes") or []:
                    nid = str(n.get("id") or "")
                    title = str(n.get("title") or "Granola Meeting").strip()
                    created_at = str(n.get("created_at") or n.get("meeting_at") or "")
                    remote_upd = str(n.get("updated_at") or "")
                    stem = slugify(f"{created_at[:10]}-{title[:48]}-{nid[:10]}")
                    if nid and should_skip_ingested(
                        cfg,
                        source="granola",
                        external_id=nid,
                        remote_updated_at=remote_upd,
                        expected_rel_path=f"meetings/{stem}.md",
                    ):
                        continue
                    attendees = [
                        str(a.get("name") or a.get("email"))
                        for a in (n.get("attendees") or [])
                        if isinstance(a, dict) and (a.get("name") or a.get("email"))
                    ]
                    summary = str(n.get("summary_markdown") or n.get("summary_text") or "")
                    transcript_text = ""
                    if include_transcript and nid:
                        det = client.get(
                            f"{GRANOLA_API_BASE}/notes/{nid}",
                            params={"include": "transcript"},
                        )
                        if det.status_code == 200:
                            djson = det.json()
                            summary = summary or str(djson.get("summary_markdown") or djson.get("summary_text") or "")
                            utts = djson.get("transcript") or []
                            if isinstance(utts, list):
                                transcript_text = "\n".join(
                                    f"- **{u.get('speaker', {}).get('source', 'speaker')}**: {u.get('text', '')}"
                                    for u in utts
                                    if isinstance(u, dict) and u.get("text")
                                )
                    if _render_granola_note(
                        cfg,
                        nid,
                        title,
                        created_at,
                        attendees,
                        summary,
                        transcript_text,
                        remote_updated_at=remote_upd,
                    ):
                        written += 1
                if not data.get("hasMore") or not data.get("cursor"):
                    break
                cursor = data["cursor"]

        set_cursor(cfg, "native:granola", {"created_after": since, "count": written})
        return {"status": "ok", "written": written}


def ingest_granola_cache(cfg: BrainConfig, cache_path: Path | None = None) -> dict[str, Any]:
    """Import from Granola desktop cache (e.g. macOS ~/Library/Application Support/Granola/cache-v3.json)."""
    candidates = [cache_path] if cache_path else [
        Path.home() / "Library" / "Application Support" / "Granola" / "cache-v3.json",
        Path.home() / ".config" / "Granola" / "cache-v3.json",
    ]
    target = next((p for p in candidates if p and p.exists()), None)
    if not target:
        return {"status": "skipped", "reason": "No local Granola cache found", "written": 0}

    raw = json.loads(target.read_text(encoding="utf-8"))
    state = raw.get("cache")
    if isinstance(state, str):
        state = json.loads(state)
    docs = ((state or {}).get("state") or {}).get("documents") or {}
    written = 0
    with ingest_session(cfg):
        for doc_id, doc in docs.items():
            if not isinstance(doc, dict):
                continue
            title = str(doc.get("title") or "Granola Note").strip()
            created_at = str(doc.get("created_at") or "")
            summary = str(doc.get("notes_markdown") or doc.get("notes_plain") or "")
            attendees = [
                str(p.get("name") or p.get("email"))
                for p in (doc.get("people") or [])
                if isinstance(p, dict) and (p.get("name") or p.get("email"))
            ]
            if _render_granola_note(
                cfg,
                str(doc_id),
                title,
                created_at,
                attendees,
                summary,
                remote_updated_at=str(doc.get("updated_at") or ""),
            ):
                written += 1
    return {"status": "ok", "written": written, "source": str(target)}


def ingest_granola(cfg: BrainConfig) -> dict[str, Any]:
    api_res = ingest_granola_api(cfg)
    if api_res.get("status") == "ok":
        return api_res
    mcp_res = ingest_granola_mcp(cfg)
    if mcp_res.get("status") == "ok":
        return mcp_res
    cache_res = ingest_granola_cache(cfg)
    if cache_res.get("status") == "ok":
        return cache_res
    return api_res
