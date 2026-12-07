from __future__ import annotations

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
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
    finish_mcp_oauth,
    has_mcp_oauth,
    start_mcp_oauth,
)
from tuikbrain.indexer import slugify

FIREFLIES_GRAPHQL = "https://api.fireflies.ai/graphql"
FIREFLIES_MCP_URL = "https://api.fireflies.ai/mcp"
FIREFLIES_PRM_URL = "https://api.fireflies.ai/.well-known/oauth-protected-resource"
FIREFLIES_OAUTH_REDIRECT_PORT = 42000


def has_fireflies_oauth() -> bool:
    return has_mcp_oauth("fireflies_mcp_oauth")


def start_fireflies_oauth(*, paste_mode: bool = True, listen_seconds: int = 120) -> dict[str, Any]:
    res = start_mcp_oauth(
        provider="fireflies",
        cred_name="fireflies_mcp_oauth",
        pending_cred_name="fireflies_mcp_pending",
        prm_url=FIREFLIES_PRM_URL,
        mcp_url=FIREFLIES_MCP_URL,
        redirect_port=FIREFLIES_OAUTH_REDIRECT_PORT,
        paste_mode=paste_mode,
        listen_seconds=listen_seconds,
        api_key_hint="Or reply with your Fireflies API key instead.",
    )
    if res.get("status") == "pending_oauth":
        res["supports_api_key"] = True
    return res


def finish_fireflies_oauth(code_or_url: str) -> dict[str, Any]:
    return finish_mcp_oauth(
        provider="fireflies",
        cred_name="fireflies_mcp_oauth",
        pending_cred_name="fireflies_mcp_pending",
        code_or_url=code_or_url,
    )


def connect_fireflies(api_key: str) -> dict[str, Any]:
    key = api_key.strip()
    with httpx.Client(timeout=20.0) as client:
        r = client.post(
            FIREFLIES_GRAPHQL,
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
            json={"query": "{ user { name email } }"},
        )
        r.raise_for_status()
        body = r.json()
        if body.get("errors"):
            raise RuntimeError(f"Fireflies auth check failed: {body['errors']}")
        user = (body.get("data") or {}).get("user") or {}
    path = save_cred("fireflies", {"api_key": key, "user": user})
    return {"status": "connected", "provider": "fireflies", "user": user, "cred_file": str(path)}


def _get_fireflies_key() -> str | None:
    env_key = os.environ.get("FIREFLIES_API_KEY", "").strip()
    if env_key:
        return env_key
    saved = load_cred("fireflies")
    return str(saved["api_key"]).strip() if saved and saved.get("api_key") else None


async def _pull_fireflies_mcp_transcripts(limit: int = 20) -> list[dict[str, Any]]:
    auth = build_mcp_oauth_provider(
        cred_name="fireflies_mcp_oauth",
        mcp_url=FIREFLIES_MCP_URL,
        redirect_port=FIREFLIES_OAUTH_REDIRECT_PORT,
    )
    from mcp.shared._httpx_utils import create_mcp_http_client

    async with create_mcp_http_client(auth=auth) as http_client:
        async with streamable_http_client(FIREFLIES_MCP_URL, http_client=http_client) as streams:
            read_stream, write_stream = streams[0], streams[1]
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                tools_resp = await session.list_tools()
                tool_names = [t.name for t in tools_resp.tools]
                list_tool: str | None = next(
                    (n for n in ("fireflies_get_transcripts", "get_transcripts") if n in tool_names), None
                ) or next((n for n in tool_names if "transcripts" in n.lower()), None)
                get_tool: str | None = next(
                    (n for n in ("fireflies_get_transcript", "get_transcript") if n in tool_names), None
                ) or next(
                    (n for n in tool_names if n.lower().endswith("transcript") and "summary" not in n.lower()), None
                )
                if not list_tool:
                    return []

                listed = await session.call_tool(list_tool, {"limit": limit})
                raw_text = "\n".join(getattr(c, "text", "") for c in listed.content if getattr(c, "type", "") == "text")
                transcripts: list[dict[str, Any]] = []
                try:
                    parsed = json.loads(raw_text)
                    if isinstance(parsed, list):
                        transcripts = parsed
                    elif isinstance(parsed, dict):
                        transcripts = parsed.get("transcripts") or parsed.get("data") or []
                except Exception:
                    return []

                if not get_tool:
                    return transcripts[:limit]

                detailed: list[dict[str, Any]] = []
                for t in transcripts[:limit]:
                    if not isinstance(t, dict):
                        continue
                    tid = str(t.get("id") or "")
                    if tid:
                        try:
                            res = await session.call_tool(get_tool, {"id": tid})
                            dtext = "\n".join(getattr(c, "text", "") for c in res.content if getattr(c, "type", "") == "text")
                            dp = json.loads(dtext)
                            if isinstance(dp, dict):
                                detailed.append(dp.get("transcript") or dp)
                                continue
                        except Exception:
                            pass
                    detailed.append(t)
                return detailed


def _write_fireflies_transcripts(cfg: BrainConfig, transcripts: list[dict[str, Any]]) -> int:
    written = 0
    for t in transcripts:
        tid = str(t.get("id") or "")
        title = str(t.get("title") or "Meeting").strip()
        date_str = str(t.get("dateString") or t.get("date") or "")
        participants = list(t.get("participants") or [])
        summary = t.get("summary") or {}
        if isinstance(summary, str):
            overview = summary
            actions = ""
        else:
            overview = str(summary.get("overview") or summary.get("short_summary") or "").strip()
            actions = summary.get("action_items") or ""
        stem = slugify(f"{date_str[:10]}-{title[:48]}-{tid[:8] or written}")
        fp = stable_content_fingerprint([title, date_str, participants, overview, actions])
        if tid and should_skip_ingested(
            cfg,
            source="fireflies",
            external_id=tid,
            content_fingerprint=fp,
            expected_rel_path=f"meetings/{stem}.md",
        ):
            continue
        fm = {
            "type": "meeting",
            "title": title,
            "source": "fireflies",
            "date": date_str,
            "attendees": participants,
            "external_id": tid,
        }
        parts = [
            f"# {title}",
            "",
            f"- **Date:** {date_str}",
            f"- **Participants:** {', '.join(str(p) for p in participants)}",
        ]
        if overview:
            parts.extend(["", "## Summary", overview])
        if actions:
            parts.extend(["", "## Action Items", str(actions).strip()])
        written_path = write_vault_note(cfg.vault_path, "meetings", stem, fm, "\n".join(parts) + "\n", cfg=cfg)
        if tid:
            mark_ingested(
                cfg,
                source="fireflies",
                external_id=tid,
                page_slug=f"meetings/{stem}",
                content_fingerprint=fp,
            )
        if written_path is not None:
            att_objs = [
                {"name": str(p) if "@" not in str(p) else "", "email": str(p) if "@" in str(p) else ""}
                for p in participants
                if p
            ]
            ensure_attendee_person_stubs(cfg.vault_path, att_objs, source="fireflies", cfg=cfg)
            written += 1
    return written


def ingest_fireflies(cfg: BrainConfig, *, limit: int = 20) -> dict[str, Any]:
    with ingest_session(cfg):
        if has_fireflies_oauth():
            transcripts = asyncio.run(_pull_fireflies_mcp_transcripts(limit=limit))
            written = _write_fireflies_transcripts(cfg, transcripts)
            set_cursor(cfg, "native:fireflies", {"count": written, "mode": "oauth_mcp"})
            return {"status": "ok", "mode": "oauth_mcp", "written": written}

        key = _get_fireflies_key()
        if not key:
            return {"status": "skipped", "reason": "Fireflies not connected", "written": 0}

        _, last_sync = get_cursor(cfg, "native:fireflies")
        since = last_sync or (datetime.now(UTC) - timedelta(days=30))
        query = """
        query($fromDate: DateTime, $limit: Int) {
          transcripts(fromDate: $fromDate, limit: $limit) {
            id
            title
            dateString
            duration
            participants
            summary {
              overview
              action_items
              keywords
            }
          }
        }
        """
        with httpx.Client(timeout=30.0) as client:
            r = client.post(
                FIREFLIES_GRAPHQL,
                headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                json={"query": query, "variables": {"fromDate": since.isoformat(), "limit": limit}},
            )
            r.raise_for_status()
            payload = r.json()
            if payload.get("errors"):
                return {"status": "error", "error": str(payload["errors"]), "written": 0}

        transcripts = (payload.get("data") or {}).get("transcripts") or []
        written = _write_fireflies_transcripts(cfg, transcripts)
        set_cursor(cfg, "native:fireflies", {"since": since.isoformat(), "count": written})
        return {"status": "ok", "written": written}
