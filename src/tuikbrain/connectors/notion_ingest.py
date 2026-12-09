from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Any

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from tuikbrain.config import BrainConfig
from tuikbrain.connectors.creds import (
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

logger = logging.getLogger(__name__)

NOTION_API = "https://api.notion.com/v1"
NOTION_VERSION = "2022-06-28"
NOTION_MCP_URL = "https://mcp.notion.com/mcp"
NOTION_PRM_URL = "https://mcp.notion.com/.well-known/oauth-protected-resource"
NOTION_OAUTH_REDIRECT_PORT = 41999


def has_notion_oauth() -> bool:
    return has_mcp_oauth("notion_mcp_oauth")


def start_notion_oauth(*, paste_mode: bool = True, listen_seconds: int = 120) -> dict[str, Any]:
    res = start_mcp_oauth(
        provider="notion",
        cred_name="notion_mcp_oauth",
        pending_cred_name="notion_mcp_pending",
        prm_url=NOTION_PRM_URL,
        mcp_url=NOTION_MCP_URL,
        redirect_port=NOTION_OAUTH_REDIRECT_PORT,
        paste_mode=paste_mode,
        listen_seconds=listen_seconds,
        api_key_hint="Or reply with your Notion integration token instead.",
    )
    if res.get("status") == "pending_oauth":
        res["supports_api_key"] = True
    return res


def finish_notion_oauth(code_or_url: str) -> dict[str, Any]:
    return finish_mcp_oauth(
        provider="notion",
        cred_name="notion_mcp_oauth",
        pending_cred_name="notion_mcp_pending",
        code_or_url=code_or_url,
    )


def connect_notion(token: str) -> dict[str, Any]:
    tok = token.strip()
    headers = {
        "Authorization": f"Bearer {tok}",
        "Notion-Version": NOTION_VERSION,
    }
    with httpx.Client(timeout=20.0, headers=headers) as client:
        r = client.get(f"{NOTION_API}/users/me")
        r.raise_for_status()
        me = r.json()
    path = save_cred("notion", {"token": tok, "bot": me.get("name", "")})
    return {"status": "connected", "provider": "notion", "bot": me.get("name"), "cred_file": str(path)}


def _get_notion_token() -> str | None:
    env_tok = os.environ.get("NOTION_TOKEN", "").strip()
    if env_tok:
        return env_tok
    saved = load_cred("notion")
    return str(saved["token"]).strip() if saved and saved.get("token") else None


def _extract_rich_text(items: list[dict[str, Any]]) -> str:
    return "".join(str(rt.get("plain_text", "")) for rt in items if isinstance(rt, dict))


def _extract_page_title(page: dict[str, Any]) -> str:
    props = page.get("properties") or {}
    for prop in props.values():
        if isinstance(prop, dict) and prop.get("type") == "title":
            txt = _extract_rich_text(prop.get("title") or [])
            if txt:
                return txt
    return "Notion Page"


def _render_blocks(blocks: list[dict[str, Any]]) -> str:
    lines: list[str] = []
    for b in blocks:
        btype = b.get("type", "")
        data = b.get(btype) or {}
        text = _extract_rich_text(data.get("rich_text") or [])
        if btype == "heading_1":
            lines.append(f"# {text}")
        elif btype == "heading_2":
            lines.append(f"## {text}")
        elif btype == "heading_3":
            lines.append(f"### {text}")
        elif btype == "bulleted_list_item":
            lines.append(f"- {text}")
        elif btype == "numbered_list_item":
            lines.append(f"1. {text}")
        elif btype == "to_do":
            mark = "x" if data.get("checked") else " "
            lines.append(f"- [{mark}] {text}")
        elif btype == "code":
            lang = data.get("language", "")
            lines.append(f"```{lang}\n{text}\n```")
        elif text:
            lines.append(text)
    return "\n\n".join(lines).strip()


def _extract_mcp_text(result: Any) -> str:
    return "\n".join(
        getattr(c, "text", "")
        for c in result.content
        if getattr(c, "type", "") == "text"
    )


def _pick_notion_mcp_tools(tool_names: list[str]) -> tuple[str | None, str | None]:
    search_tool: str | None = next(
        (n for n in ("notion-search", "search") if n in tool_names),
        None,
    ) or next((n for n in tool_names if "search" in n.lower()), None)
    fetch_tool: str | None = next(
        (n for n in ("notion-fetch", "fetch") if n in tool_names),
        None,
    ) or next((n for n in tool_names if "fetch" in n.lower()), None)
    return search_tool, fetch_tool


def _parse_notion_search_results(raw_text: str) -> list[Any]:
    try:
        parsed = json.loads(raw_text)
    except Exception as exc:
        logger.debug("Failed decoding Notion MCP search payload: %s", exc)
        return []
    if isinstance(parsed, list):
        return parsed
    if isinstance(parsed, dict):
        items = parsed.get("results") or parsed.get("pages") or []
        return list(items) if isinstance(items, list) else []
    return []


async def _enrich_notion_page_from_fetch(
    session: ClientSession,
    fetch_tool: str,
    pid: str,
    title: str,
    url: str,
    content: str,
) -> tuple[str, str, str]:
    try:
        fetched = await session.call_tool(fetch_tool, {"id": pid})
        ftext = _extract_mcp_text(fetched)
    except Exception as exc:
        logger.debug("Failed fetching Notion MCP page %s: %s", pid, exc)
        return title, url, content
    try:
        fparsed = json.loads(ftext)
    except Exception as exc:
        logger.debug("Notion MCP fetch payload for %s is plain text: %s", pid, exc)
        return title, url, ftext or content
    if isinstance(fparsed, dict):
        return (
            str(fparsed.get("title") or title),
            str(fparsed.get("url") or url),
            str(fparsed.get("text") or fparsed.get("content") or ftext),
        )
    return title, url, ftext


async def _fetch_notion_mcp_page(
    session: ClientSession,
    fetch_tool: str | None,
    item: dict[str, Any],
) -> dict[str, Any]:
    pid = str(item.get("id") or item.get("url") or "")
    title = str(item.get("title") or "Notion Page")
    url = str(item.get("url") or "")
    content = str(item.get("text") or item.get("content") or "")
    if fetch_tool and pid:
        title, url, content = await _enrich_notion_page_from_fetch(
            session,
            fetch_tool,
            pid,
            title,
            url,
            content,
        )
    return {"id": pid, "title": title, "url": url, "content": content}


async def _pull_notion_mcp_pages(limit: int = 25) -> list[dict[str, Any]]:
    auth = build_mcp_oauth_provider(
        cred_name="notion_mcp_oauth",
        mcp_url=NOTION_MCP_URL,
        redirect_port=NOTION_OAUTH_REDIRECT_PORT,
    )
    from mcp.shared._httpx_utils import create_mcp_http_client

    async with (
        create_mcp_http_client(auth=auth) as http_client,
        streamable_http_client(NOTION_MCP_URL, http_client=http_client) as streams,
    ):
        read_stream, write_stream = streams[0], streams[1]
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            tools_resp = await session.list_tools()
            search_tool, fetch_tool = _pick_notion_mcp_tools([t.name for t in tools_resp.tools])
            if not search_tool:
                return []

            search_res = await session.call_tool(search_tool, {"query": ""})
            results = _parse_notion_search_results(_extract_mcp_text(search_res))
            pages: list[dict[str, Any]] = []
            for item in results[:limit]:
                if not isinstance(item, dict):
                    continue
                pages.append(await _fetch_notion_mcp_page(session, fetch_tool, item))
            return pages


def ingest_notion(cfg: BrainConfig, *, limit: int = 25) -> dict[str, Any]:
    with ingest_session(cfg):
        if has_notion_oauth():
            pages = asyncio.run(_pull_notion_mcp_pages(limit=limit))
            written = 0
            for p in pages:
                pid = str(p.get("id") or "")
                title = str(p.get("title") or "Notion Page")
                url = str(p.get("url") or "")
                md_body = str(p.get("content") or "").strip()
                stem = slugify(f"{title[:48]}-{pid[:8] or written}")
                fp = stable_content_fingerprint([title, url, md_body])
                if pid and should_skip_ingested(
                    cfg,
                    source="notion",
                    external_id=pid,
                    content_fingerprint=fp,
                    expected_rel_path=f"notes/notion/{stem}.md",
                ):
                    continue
                fm = {
                    "type": "note",
                    "title": title,
                    "source": "notion",
                    "external_id": pid,
                    "url": url,
                }
                body = f"# {title}\n\n- **URL:** {url}\n\n{md_body}\n" if url else f"# {title}\n\n{md_body}\n"
                written_path = write_vault_note(cfg.vault_path, "notes/notion", stem, fm, body, cfg=cfg)
                if pid:
                    mark_ingested(
                        cfg,
                        source="notion",
                        external_id=pid,
                        page_slug=f"notes/notion/{stem}",
                        content_fingerprint=fp,
                    )
                if written_path is not None:
                    written += 1
            set_cursor(cfg, "native:notion", {"count": written, "mode": "oauth_mcp"})
            return {"status": "ok", "mode": "oauth_mcp", "written": written}

        token = _get_notion_token()
        if not token:
            return {"status": "skipped", "reason": "Notion not connected", "written": 0}

        headers = {
            "Authorization": f"Bearer {token}",
            "Notion-Version": NOTION_VERSION,
            "Content-Type": "application/json",
        }
        written = 0
        with httpx.Client(timeout=30.0, headers=headers) as client:
            r = client.post(
                f"{NOTION_API}/search",
                json={
                    "filter": {"value": "page", "property": "object"},
                    "sort": {"direction": "descending", "timestamp": "last_edited_time"},
                    "page_size": limit,
                },
            )
            r.raise_for_status()
            pages = r.json().get("results") or []
            for p in pages:
                pid = str(p.get("id") or "")
                title = _extract_page_title(p)
                url = str(p.get("url") or "")
                edited = str(p.get("last_edited_time") or "")
                stem = slugify(f"{title[:48]}-{pid[:8]}")
                if pid and should_skip_ingested(
                    cfg,
                    source="notion",
                    external_id=pid,
                    remote_updated_at=edited,
                    expected_rel_path=f"notes/notion/{stem}.md",
                ):
                    continue
                blk = client.get(f"{NOTION_API}/blocks/{pid}/children", params={"page_size": 100})
                blk.raise_for_status()
                md_body = _render_blocks(blk.json().get("results") or [])
                fm = {
                    "type": "note",
                    "title": title,
                    "source": "notion",
                    "updated": edited,
                    "external_id": pid,
                    "url": url,
                }
                body = f"# {title}\n\n- **URL:** {url}\n\n{md_body}\n"
                written_path = write_vault_note(cfg.vault_path, "notes/notion", stem, fm, body, cfg=cfg)
                if pid:
                    mark_ingested(
                        cfg,
                        source="notion",
                        external_id=pid,
                        page_slug=f"notes/notion/{stem}",
                        remote_updated_at=edited,
                    )
                if written_path is not None:
                    written += 1

        set_cursor(cfg, "native:notion", {"count": written})
        return {"status": "ok", "written": written}
