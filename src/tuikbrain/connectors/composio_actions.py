"""Approval-gated external write actions across all writable Composio apps.

Supported apps:
- Email: Gmail, Outlook / Microsoft 365 (send, draft, reply, send_draft)
- Calendar: Google Calendar, Outlook Calendar (create, update, delete)
- CRM: HubSpot (contacts, companies, deals, notes, associations)
- Tasks: ClickUp (create, update, comment, delete)
- Chat: Slack (send, update)
- Docs & Wiki: Notion (create_page, append, update_page)
- Files & Docs: Google Drive (create_file, update_metadata, share)

Every ``prepare_*`` function is strictly read-only on external apps: it validates
inputs, resolves accounts/targets, stages a one-shot pending action, and returns
a structured preview with an ``approval_token``. External mutations happen ONLY
inside ``execute_pending_action`` after explicit user approval.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx

from tuikbrain.config import BrainConfig
from tuikbrain.connectors.action_store import (
    pop_pending_action,
    public_pending_view,
    queue_pending_action,
    record_executed_action_note,
)
from tuikbrain.connectors.composio_ingest import (
    _execute_composio_tool,
    _proxy_request,
    get_composio_api_key,
    list_all_composio_accounts,
)

logger = logging.getLogger(__name__)

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_SLACK_ID_RE = re.compile(r"^[CGDUW][A-Z0-9]{6,}$")
_UUID_HEX_RE = re.compile(r"^[0-9a-fA-F]{32}$")
_UUID_DASH_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

_CLICKUP_PRIORITIES = {
    "1": 1,
    "urgent": 1,
    "2": 2,
    "high": 2,
    "3": 3,
    "normal": 3,
    "medium": 3,
    "4": 4,
    "low": 4,
}

_HUBSPOT_OBJECT_TYPES = {
    "contact": "contacts",
    "contacts": "contacts",
    "company": "companies",
    "companies": "companies",
    "deal": "deals",
    "deals": "deals",
    "note": "notes",
    "notes": "notes",
    "ticket": "tickets",
    "tickets": "tickets",
}

_APP_DISPLAY = {
    "gmail": "Gmail",
    "googlecalendar": "Google Calendar",
    "outlook": "Outlook",
    "hubspot": "HubSpot",
    "clickup": "ClickUp",
    "slack": "Slack",
    "notion": "Notion",
    "googledrive": "Google Drive",
}


# ---------------------------------------------------------------------------
# Validation, parsing & account resolution helpers
# ---------------------------------------------------------------------------


def _require_composio_key() -> str:
    key = get_composio_api_key()
    if not key:
        raise RuntimeError("Composio is not connected yet. Connect an app first.")
    return key


def _parse_str_list(raw: str | list[str] | None) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if str(x).strip()]
    parts = re.split(r"[,;\n]+", str(raw))
    return [p.strip() for p in parts if p.strip()]


def _parse_json_obj(raw: dict[str, Any] | str | None) -> dict[str, Any]:
    if raw is None or raw == "":
        return {}
    if isinstance(raw, dict):
        return dict(raw)
    try:
        parsed = json.loads(str(raw))
    except ValueError as exc:
        raise ValueError("Expected a valid JSON object for properties.") from exc
    if not isinstance(parsed, dict):
        raise ValueError("Expected a JSON object for properties.")
    return parsed


def _validate_emails(addresses: list[str], field_name: str) -> list[str]:
    invalid = [addr for addr in addresses if not _EMAIL_RE.match(addr)]
    if invalid:
        raise ValueError(f"Invalid email address in {field_name}: {', '.join(invalid)}")
    return addresses


def _account_display(acc: dict[str, Any]) -> str:
    alias = str(acc.get("alias") or "").strip()
    email = str(acc.get("email") or "").strip()
    name = str(acc.get("account_name") or "").strip()
    if alias and email and alias.lower() != email.lower():
        return f"{alias} ({email})"
    return alias or email or name or str(acc.get("id") or "connected account")


def _account_summary_row(acc: dict[str, Any]) -> dict[str, Any]:
    tk = str(acc.get("toolkit") or "")
    return {
        "id": str(acc.get("id") or ""),
        "app": _APP_DISPLAY.get(tk, tk),
        "toolkit": tk,
        "label": _account_display(acc),
        "alias": acc.get("alias"),
        "email": acc.get("email"),
    }


def _match_account_hint(candidates: list[dict[str, Any]], hint: str) -> list[dict[str, Any]]:
    needle = hint.strip().lower()
    if not needle:
        return candidates
    for field in ("id", "email", "alias", "account_name", "toolkit"):
        exact = [a for a in candidates if str(a.get(field) or "").strip().lower() == needle]
        if exact:
            return exact
    return [
        a
        for a in candidates
        if needle in str(a.get("email") or "").lower()
        or needle in str(a.get("alias") or "").lower()
        or needle in str(a.get("account_name") or "").lower()
        or needle in str(a.get("toolkit") or "").lower()
    ]


def _resolve_action_account(
    toolkits: list[str],
    account_hint: str = "",
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Resolve one unique active connected account across candidate toolkits."""
    all_accts = list_all_composio_accounts()
    active: list[dict[str, Any]] = []
    for tk in toolkits:
        for item in all_accts.get(tk) or []:
            if item.get("active") or str(item.get("status") or "").upper() == "ACTIVE":
                active.append({**item, "toolkit": tk})

    if not active:
        names = " or ".join(_APP_DISPLAY.get(tk, tk) for tk in toolkits)
        return None, {
            "status": "not_connected",
            "error": f"No active {names} account is connected. Connect {names} first.",
        }

    if account_hint.strip():
        matched = _match_account_hint(active, account_hint)
        if len(matched) == 1:
            return matched[0], None
        if not matched:
            return None, {
                "status": "account_selection_required",
                "error": f"No connected account matched '{account_hint}'. Choose one of the connected accounts below.",
                "accounts": [_account_summary_row(a) for a in active],
            }
        return None, {
            "status": "account_selection_required",
            "error": f"Multiple accounts matched '{account_hint}'. Specify which account to use.",
            "accounts": [_account_summary_row(a) for a in matched],
        }

    if len(active) == 1:
        return active[0], None

    return None, {
        "status": "account_selection_required",
        "error": "Multiple connected accounts are available. Ask the user which account to use.",
        "accounts": [_account_summary_row(a) for a in active],
    }


def _parse_iso_to_unix_ms(raw: str | int | None) -> int | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, int):
        return raw if raw > 10**11 else raw * 1000
    text = str(raw).strip()
    if text.isdigit():
        num = int(text)
        return num if num > 10**11 else num * 1000
    norm = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(norm)
    except ValueError as exc:
        raise ValueError(
            f"Invalid date/time format '{raw}'. Use ISO 8601 (e.g. 2026-12-15 or 2026-12-15T14:00:00Z)."
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp() * 1000)


def _normalize_notion_uuid(raw: str) -> str | None:
    s = raw.strip()
    if _UUID_DASH_RE.match(s):
        return s.lower()
    if _UUID_HEX_RE.match(s):
        s = s.lower()
        return f"{s[:8]}-{s[8:12]}-{s[12:16]}-{s[16:20]}-{s[20:]}"
    return None


def _chunk_text(text: str, limit: int = 1900) -> list[str]:
    clean = text.strip()
    if not clean:
        return []
    chunks: list[str] = []
    while len(clean) > limit:
        cut = clean.rfind(" ", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(clean[:cut].strip())
        clean = clean[cut:].strip()
    if clean:
        chunks.append(clean)
    return chunks


def _markdown_to_notion_blocks(markdown_text: str) -> list[dict[str, Any]]:
    """Convert plain text or Markdown into Notion API block objects (chunked under 2000 chars)."""
    blocks: list[dict[str, Any]] = []
    for raw_line in markdown_text.splitlines():
        line = raw_line.rstrip()
        if not line.strip():
            continue
        block_type = "paragraph"
        content = line.strip()
        if content.startswith("### "):
            block_type, content = "heading_3", content[4:].strip()
        elif content.startswith("## "):
            block_type, content = "heading_2", content[3:].strip()
        elif content.startswith("# "):
            block_type, content = "heading_1", content[2:].strip()
        elif content.startswith(("- ", "* ")):
            block_type, content = "bulleted_list_item", content[2:].strip()
        for chunk in _chunk_text(content):
            blocks.append(
                {
                    "object": "block",
                    "type": block_type,
                    block_type: {"rich_text": [{"type": "text", "text": {"content": chunk}}]},
                }
            )
    return blocks


# ---------------------------------------------------------------------------
# Read-only target resolution helpers (so users can pass human names, not IDs)
# ---------------------------------------------------------------------------


def _pick_slack_channel(
    channels: list[Any],
    needle: str,
    original: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    valid = [c for c in channels if isinstance(c, dict)]
    exact = [c for c in valid if str(c.get("name") or "").lower() == needle]
    if len(exact) == 1:
        return str(exact[0].get("id") or ""), f"#{exact[0].get('name') or needle}", None
    partial = [c for c in valid if needle in str(c.get("name") or "").lower()]
    if len(partial) == 1:
        return str(partial[0].get("id") or ""), f"#{partial[0].get('name') or needle}", None
    sample = [f"#{c.get('name')} ({c.get('id')})" for c in (partial or valid)[:12] if c.get("name")]
    return None, "", {
        "status": "target_selection_required",
        "error": f"Could not uniquely match Slack channel '{original}'.",
        "channels": sample,
    }


def _resolve_slack_channel(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    channel: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    raw = channel.strip()
    if not raw:
        return None, "", {"status": "error", "error": "Provide a Slack channel name (e.g. #general) or channel ID."}
    if _SLACK_ID_RE.match(raw):
        return raw, raw, None
    needle = raw.lstrip("#").strip().lower()
    data = _execute_composio_tool(
        client,
        api_key=api_key,
        tool_slug="SLACK_LIST_ALL_CHANNELS",
        arguments={"types": "public_channel,private_channel", "exclude_archived": True, "limit": 200},
        account_id=account_id,
    )
    channels = data.get("channels") if isinstance(data, dict) else []
    return _pick_slack_channel(channels if isinstance(channels, list) else [], needle, channel)


def _resolve_hubspot_object(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    object_type: str,
    query: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    q = query.strip()
    if not q:
        msg = f"Provide an object_id or search query to locate the HubSpot {object_type[:-1]}."
        return None, "", {"status": "error", "error": msg}
    resp = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="hubspot",
        endpoint=f"/crm/v3/objects/{object_type}/search",
        method="POST",
        connected_account_id=account_id,
        body={"query": q, "limit": 10},
    )
    results = resp.get("results") if isinstance(resp, dict) else []
    if not isinstance(results, list) or not results:
        return None, "", {"status": "not_found", "error": f"No HubSpot {object_type[:-1]} matched '{q}'."}
    if len(results) == 1:
        item = results[0]
        props = item.get("properties") or {}
        label = (
            props.get("dealname")
            or props.get("name")
            or f"{props.get('firstname', '')} {props.get('lastname', '')}".strip()
            or props.get("email")
            or str(item.get("id"))
        )
        return str(item.get("id") or ""), str(label), None
    choices = []
    for item in results[:8]:
        props = item.get("properties") or {}
        choices.append(
            {
                "id": str(item.get("id") or ""),
                "name": props.get("dealname")
                or props.get("name")
                or f"{props.get('firstname', '')} {props.get('lastname', '')}".strip(),
                "email": props.get("email"),
                "stage": props.get("dealstage"),
            }
        )
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple HubSpot {object_type} matched '{q}'. Specify object_id.",
        "matches": choices,
    }


def _fetch_clickup_space_lists(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    space: dict[str, Any],
) -> list[dict[str, str]]:
    sid = str(space.get("id") or "")
    sname = str(space.get("name") or "")
    if not sid:
        return []
    found: list[dict[str, str]] = []
    fl_resp = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="clickup",
        endpoint=f"/space/{sid}/list",
        method="GET",
        connected_account_id=account_id,
        query_params={"archived": "false"},
    )
    for lst in (fl_resp.get("lists") if isinstance(fl_resp, dict) else None) or []:
        found.append({"id": str(lst.get("id") or ""), "name": str(lst.get("name") or ""), "space": sname})
    folders_resp = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="clickup",
        endpoint=f"/space/{sid}/folder",
        method="GET",
        connected_account_id=account_id,
        query_params={"archived": "false"},
    )
    for folder in (folders_resp.get("folders") if isinstance(folders_resp, dict) else None) or []:
        for lst in folder.get("lists") or []:
            found.append({"id": str(lst.get("id") or ""), "name": str(lst.get("name") or ""), "space": sname})
    return found


def _fetch_clickup_lists(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
) -> list[dict[str, str]]:
    teams_resp = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="clickup",
        endpoint="/team",
        method="GET",
        connected_account_id=account_id,
    )
    teams = teams_resp.get("teams") if isinstance(teams_resp, dict) else []
    found: list[dict[str, str]] = []
    for team in (teams or [])[:4]:
        tid = str(team.get("id") or "")
        if not tid:
            continue
        spaces_resp = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="clickup",
            endpoint=f"/team/{tid}/space",
            method="GET",
            connected_account_id=account_id,
            query_params={"archived": "false"},
        )
        for sp in (spaces_resp.get("spaces") if isinstance(spaces_resp, dict) else None) or []:
            found.extend(_fetch_clickup_space_lists(client, api_key=api_key, account_id=account_id, space=sp))
    return [item for item in found if item.get("id")]


def _resolve_clickup_list(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    list_id: str,
    list_name: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    if list_id.strip():
        return list_id.strip(), list_name.strip() or list_id.strip(), None
    lists = _fetch_clickup_lists(client, api_key=api_key, account_id=account_id)
    if not lists:
        return None, "", {"status": "not_found", "error": "No ClickUp lists found in your workspace."}
    needle = list_name.strip().lower()
    if needle:
        exact = [x for x in lists if x["name"].lower() == needle]
        if len(exact) == 1:
            return exact[0]["id"], f"{exact[0]['name']} ({exact[0]['space']})", None
        partial = [x for x in lists if needle in x["name"].lower()]
        if len(partial) == 1:
            return partial[0]["id"], f"{partial[0]['name']} ({partial[0]['space']})", None
        return None, "", {
            "status": "target_selection_required",
            "error": f"Could not uniquely match ClickUp list '{list_name}'. Choose one below.",
            "lists": (partial or lists)[:12],
        }
    if len(lists) == 1:
        return lists[0]["id"], f"{lists[0]['name']} ({lists[0]['space']})", None
    return None, "", {
        "status": "target_selection_required",
        "error": "Multiple ClickUp lists are available. Specify list_name or list_id.",
        "lists": lists[:12],
    }


def _search_clickup_tasks(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    needle: str,
) -> list[dict[str, str]]:
    teams_resp = _proxy_request(
        client, api_key=api_key, toolkit_slug="clickup", endpoint="/team", method="GET", connected_account_id=account_id
    )
    matches: list[dict[str, str]] = []
    for team in (teams_resp.get("teams") if isinstance(teams_resp, dict) else None) or []:
        tid = str(team.get("id") or "")
        if not tid:
            continue
        tresp = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="clickup",
            endpoint=f"/team/{tid}/task",
            method="GET",
            connected_account_id=account_id,
            query_params={"include_closed": "false"},
        )
        for task in (tresp.get("tasks") if isinstance(tresp, dict) else None) or []:
            tname = str(task.get("name") or "")
            if needle in tname.lower():
                tstatus = str((task.get("status") or {}).get("status") or "")
                matches.append({"id": str(task.get("id") or ""), "name": tname, "status": tstatus})
    return matches


def _resolve_clickup_task(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    task_id: str,
    task_name: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    if task_id.strip():
        return task_id.strip(), task_name.strip() or task_id.strip(), None
    needle = task_name.strip().lower()
    if not needle:
        return None, "", {"status": "error", "error": "Provide task_id or task_name."}
    matches = _search_clickup_tasks(client, api_key=api_key, account_id=account_id, needle=needle)
    exact = [m for m in matches if m["name"].lower() == needle]
    if len(exact) == 1:
        return exact[0]["id"], exact[0]["name"], None
    if len(matches) == 1:
        return matches[0]["id"], matches[0]["name"], None
    if not matches:
        return None, "", {"status": "not_found", "error": f"No open ClickUp task matched '{task_name}'."}
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple ClickUp tasks matched '{task_name}'. Specify task_id.",
        "matches": matches[:10],
    }


def _notion_title_from_item(item: dict[str, Any]) -> str:
    props = item.get("properties") or {}
    for prop in props.values():
        if isinstance(prop, dict) and prop.get("type") == "title":
            parts = [str(rt.get("plain_text") or "") for rt in (prop.get("title") or []) if isinstance(rt, dict)]
            joined = "".join(parts).strip()
            if joined:
                return joined
    return str(item.get("title") or item.get("id") or "Untitled")


def _pick_notion_page_match(
    results: list[Any],
    query: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    exact = [r for r in results if isinstance(r, dict) and _notion_title_from_item(r).lower() == query.lower()]
    chosen = exact[0] if len(exact) == 1 else (results[0] if len(results) == 1 else None)
    if isinstance(chosen, dict):
        raw_id = str(chosen.get("id") or "")
        return _normalize_notion_uuid(raw_id) or raw_id, _notion_title_from_item(chosen), None
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple Notion pages matched '{query}'. Specify page_id.",
        "matches": [{"id": str(r.get("id") or ""), "title": _notion_title_from_item(r)} for r in results[:8]],
    }


def _resolve_notion_page(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    page_id: str,
    page_title: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    if page_id.strip():
        norm = _normalize_notion_uuid(page_id)
        if norm:
            return norm, page_title.strip() or norm, None
        page_title = page_title.strip() or page_id.strip()
    query = page_title.strip()
    if not query:
        return None, "", {"status": "error", "error": "Provide a Notion page_id or page title."}
    data = _execute_composio_tool(
        client,
        api_key=api_key,
        tool_slug="NOTION_SEARCH_NOTION_PAGE",
        arguments={"query": query, "filter_value": "page", "page_size": 10},
        account_id=account_id,
    )
    results = data.get("results") if isinstance(data, dict) else []
    if not isinstance(results, list) or not results:
        return None, "", {"status": "not_found", "error": f"No Notion page matched '{query}'."}
    return _pick_notion_page_match(results, query)


def _pick_drive_item_match(
    files: list[Any],
    needle: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    exact = [f for f in files if isinstance(f, dict) and str(f.get("name") or "").lower() == needle.lower()]
    chosen = exact[0] if len(exact) == 1 else (files[0] if len(files) == 1 else None)
    if isinstance(chosen, dict):
        return str(chosen.get("id") or ""), str(chosen.get("name") or needle), None
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple Google Drive items matched '{needle}'. Specify file_id.",
        "matches": [{"id": str(f.get("id") or ""), "name": str(f.get("name") or "")} for f in files[:8]],
    }


def _resolve_drive_item(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    item_id: str,
    item_name: str,
    folder_only: bool = False,
) -> tuple[str | None, str, dict[str, Any] | None]:
    if item_id.strip():
        return item_id.strip(), item_name.strip() or item_id.strip(), None
    needle = item_name.strip()
    if not needle:
        kind = "folder" if folder_only else "file"
        return None, "", {"status": "error", "error": f"Provide a Google Drive {kind} ID or name."}
    safe_q = needle.replace("'", "\\'")
    q = f"name contains '{safe_q}' and trashed = false"
    if folder_only:
        q += " and mimeType = 'application/vnd.google-apps.folder'"
    data = _execute_composio_tool(
        client,
        api_key=api_key,
        tool_slug="GOOGLEDRIVE_FIND_FILE",
        arguments={"q": q, "pageSize": 10},
        account_id=account_id,
    )
    files = data.get("files") if isinstance(data, dict) else []
    if not isinstance(files, list) or not files:
        return None, "", {"status": "not_found", "error": f"No Google Drive item matched '{needle}'."}
    return _pick_drive_item_match(files, needle)


def _resolve_gcal_event(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    query: str,
    calendar_id: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    data = _execute_composio_tool(
        client,
        api_key=api_key,
        tool_slug="GOOGLECALENDAR_EVENTS_LIST",
        arguments={"calendarId": calendar_id or "primary", "query": query, "maxResults": 10, "singleEvents": True},
        account_id=account_id,
    )
    items = data.get("items") if isinstance(data, dict) else []
    if not isinstance(items, list) or not items:
        return None, "", {"status": "not_found", "error": f"No Google Calendar event matched '{query}'."}
    if len(items) == 1:
        return str(items[0].get("id") or ""), str(items[0].get("summary") or query), None
    matches = [
        {
            "id": str(ev.get("id") or ""),
            "title": str(ev.get("summary") or ""),
            "start": (ev.get("start") or {}).get("dateTime") or (ev.get("start") or {}).get("date"),
        }
        for ev in items[:8]
    ]
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple Google Calendar events matched '{query}'. Specify event_id.",
        "matches": matches,
    }


def _resolve_outlook_event(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    query: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    data = _execute_composio_tool(
        client,
        api_key=api_key,
        tool_slug="OUTLOOK_LIST_EVENTS",
        arguments={"top": 15},
        account_id=account_id,
    )
    raw_items = data.get("value") if isinstance(data, dict) else []
    items = [
        ev
        for ev in (raw_items or [])
        if isinstance(ev, dict) and query.lower() in str(ev.get("subject") or "").lower()
    ]
    if not items:
        return None, "", {"status": "not_found", "error": f"No Outlook calendar event matched '{query}'."}
    if len(items) == 1:
        return str(items[0].get("id") or ""), str(items[0].get("subject") or query), None
    matches = [
        {
            "id": str(ev.get("id") or ""),
            "title": str(ev.get("subject") or ""),
            "start": (ev.get("start") or {}).get("dateTime"),
        }
        for ev in items[:8]
    ]
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple Outlook calendar events matched '{query}'. Specify event_id.",
        "matches": matches,
    }


def _resolve_calendar_event(
    client: httpx.Client,
    *,
    api_key: str,
    provider: str,
    account_id: str,
    event_id: str,
    event_query: str,
    calendar_id: str = "primary",
) -> tuple[str | None, str, dict[str, Any] | None]:
    if event_id.strip():
        return event_id.strip(), event_query.strip() or event_id.strip(), None
    q = event_query.strip()
    if not q:
        return None, "", {"status": "error", "error": "Provide event_id or event_query to find the calendar event."}
    if provider == "googlecalendar":
        return _resolve_gcal_event(
            client, api_key=api_key, account_id=account_id, query=q, calendar_id=calendar_id
        )
    return _resolve_outlook_event(client, api_key=api_key, account_id=account_id, query=q)


def _resolve_gmail_target(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    query: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    data = _execute_composio_tool(
        client,
        api_key=api_key,
        tool_slug="GMAIL_FETCH_EMAILS",
        arguments={"query": query, "max_results": 5},
        account_id=account_id,
    )
    msgs = data.get("messages") if isinstance(data, dict) else []
    if not isinstance(msgs, list) or not msgs:
        return None, "", {"status": "not_found", "error": f"No Gmail thread matched '{query}'."}
    if len(msgs) == 1:
        tid = str(msgs[0].get("threadId") or msgs[0].get("thread_id") or "")
        return tid, str(msgs[0].get("subject") or query), None
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple Gmail threads matched '{query}'. Specify thread_id.",
        "matches": [
            {
                "thread_id": str(m.get("threadId") or m.get("thread_id") or ""),
                "subject": str(m.get("subject") or ""),
                "from": str(m.get("sender") or m.get("from") or ""),
            }
            for m in msgs[:5]
        ],
    }


def _resolve_outlook_email_target(
    client: httpx.Client,
    *,
    api_key: str,
    account_id: str,
    query: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    resp = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="outlook",
        endpoint="/me/messages",
        method="GET",
        connected_account_id=account_id,
        query_params={"$search": f'"{query}"', "$top": "5"},
    )
    msgs = resp.get("value") if isinstance(resp, dict) else []
    if not isinstance(msgs, list) or not msgs:
        return None, "", {"status": "not_found", "error": f"No Outlook email matched '{query}'."}
    if len(msgs) == 1:
        return str(msgs[0].get("id") or ""), str(msgs[0].get("subject") or query), None
    return None, "", {
        "status": "target_selection_required",
        "error": f"Multiple Outlook emails matched '{query}'. Specify message_id.",
        "matches": [{"message_id": str(m.get("id") or ""), "subject": str(m.get("subject") or "")} for m in msgs[:5]],
    }


def _resolve_email_target(
    client: httpx.Client,
    *,
    api_key: str,
    provider: str,
    account_id: str,
    target_id: str,
    query: str,
) -> tuple[str | None, str, dict[str, Any] | None]:
    if target_id.strip():
        return target_id.strip(), query.strip() or target_id.strip(), None
    q = query.strip()
    if not q:
        field = "thread_id" if provider == "gmail" else "message_id"
        return None, "", {"status": "error", "error": f"Provide {field} or a search query for the email to reply to."}
    if provider == "gmail":
        return _resolve_gmail_target(client, api_key=api_key, account_id=account_id, query=q)
    return _resolve_outlook_email_target(client, api_key=api_key, account_id=account_id, query=q)


# ---------------------------------------------------------------------------
# 1. Email (Gmail & Outlook)
# ---------------------------------------------------------------------------


def _apply_gmail_recipients(
    args: dict[str, Any],
    *,
    to_list: list[str],
    cc_list: list[str],
    bcc_list: list[str],
) -> None:
    if to_list:
        args["recipient_email"] = to_list[0]
    if len(to_list) > 1:
        args["extra_recipients"] = to_list[1:]
    if cc_list:
        args["cc"] = cc_list
    if bcc_list:
        args["bcc"] = bcc_list


def _build_gmail_step(
    *,
    action: str,
    to_list: list[str],
    cc_list: list[str],
    bcc_list: list[str],
    subject: str,
    body: str,
    is_html: bool,
    thread_id: str,
    draft_id: str,
) -> tuple[dict[str, Any], str]:
    if action == "send":
        if not to_list or not subject or not body:
            raise ValueError("Sending an email requires 'to', 'subject', and 'body'.")
        args: dict[str, Any] = {"subject": subject, "body": body, "is_html": is_html}
        _apply_gmail_recipients(args, to_list=to_list, cc_list=cc_list, bcc_list=bcc_list)
        return {"kind": "tool", "tool_slug": "GMAIL_SEND_EMAIL", "arguments": args}, "Send Email"

    if action == "draft":
        if not subject or not body:
            raise ValueError("Creating an email draft requires 'subject' and 'body'.")
        args = {"subject": subject, "body": body, "is_html": is_html}
        _apply_gmail_recipients(args, to_list=to_list, cc_list=cc_list, bcc_list=bcc_list)
        if thread_id:
            args["thread_id"] = thread_id
        return {"kind": "tool", "tool_slug": "GMAIL_CREATE_EMAIL_DRAFT", "arguments": args}, "Save Draft"

    if action == "reply":
        if not body:
            raise ValueError("Replying to an email requires 'body'.")
        args = {"thread_id": thread_id, "message_body": body, "is_html": is_html}
        _apply_gmail_recipients(args, to_list=to_list, cc_list=cc_list, bcc_list=bcc_list)
        return {"kind": "tool", "tool_slug": "GMAIL_REPLY_TO_THREAD", "arguments": args}, "Send Reply"

    if action == "send_draft":
        if not draft_id:
            raise ValueError("Sending a draft requires 'draft_id'.")
        return {"kind": "tool", "tool_slug": "GMAIL_SEND_DRAFT", "arguments": {"draft_id": draft_id}}, "Send Draft"

    raise ValueError(f"Unsupported email action '{action}'. Use send, draft, reply, or send_draft.")


def _build_outlook_mail_step(
    *,
    action: str,
    to_list: list[str],
    cc_list: list[str],
    bcc_list: list[str],
    subject: str,
    body: str,
    is_html: bool,
    message_id: str,
    draft_id: str,
) -> tuple[dict[str, Any], str]:
    if action == "send":
        if not to_list or not subject or not body:
            raise ValueError("Sending an email requires 'to', 'subject', and 'body'.")
        args: dict[str, Any] = {
            "to": ", ".join(to_list),
            "subject": subject,
            "body": body,
            "is_html": is_html,
            "save_to_sent_items": True,
        }
        if cc_list:
            args["cc_emails"] = cc_list
        if bcc_list:
            args["bcc_emails"] = bcc_list
        return {"kind": "tool", "tool_slug": "OUTLOOK_SEND_EMAIL", "arguments": args}, "Send Email"

    if action == "draft":
        if not subject or not body:
            raise ValueError("Creating an email draft requires 'subject' and 'body'.")
        args = {"subject": subject, "body": body, "is_html": is_html}
        if to_list:
            args["to_recipients"] = to_list
        if cc_list:
            args["cc_recipients"] = cc_list
        if bcc_list:
            args["bcc_recipients"] = bcc_list
        return {"kind": "tool", "tool_slug": "OUTLOOK_CREATE_DRAFT", "arguments": args}, "Save Draft"

    if action == "reply":
        if not body:
            raise ValueError("Replying to an email requires 'body'.")
        args = {"message_id": message_id, "comment": body, "is_html": is_html}
        if cc_list:
            args["cc_emails"] = cc_list
        if bcc_list:
            args["bcc_emails"] = bcc_list
        return {"kind": "tool", "tool_slug": "OUTLOOK_REPLY_EMAIL", "arguments": args}, "Send Reply"

    if action == "send_draft":
        mid = draft_id or message_id
        if not mid:
            raise ValueError("Sending an Outlook draft requires 'draft_id'.")
        return {"kind": "tool", "tool_slug": "OUTLOOK_SEND_DRAFT", "arguments": {"message_id": mid}}, "Send Draft"

    raise ValueError(f"Unsupported email action '{action}'. Use send, draft, reply, or send_draft.")


def _resolve_email_toolkits(provider: str) -> list[str]:
    prov = provider.strip().lower()
    if prov == "gmail":
        return ["gmail"]
    if prov in {"outlook", "microsoft365", "m365"}:
        return ["outlook"]
    return ["gmail", "outlook"]


def _build_email_preview(
    *,
    from_label: str,
    to_list: list[str],
    cc_list: list[str],
    bcc_list: list[str],
    subject: str,
    target_label: str,
    resolved_target: str,
    draft_id: str,
    body: str,
) -> dict[str, Any]:
    preview = {
        "From": from_label,
        "To": ", ".join(to_list) if to_list else None,
        "CC": ", ".join(cc_list) if cc_list else None,
        "BCC": ", ".join(bcc_list) if bcc_list else None,
        "Subject": subject or target_label or None,
        "Thread/Draft ID": resolved_target or draft_id or None,
        "Body": body[:1200] if body else None,
    }
    return {k: v for k, v in preview.items() if v is not None}


def prepare_email_action(
    *,
    action: str = "send",
    provider: str = "auto",
    account: str = "",
    to: str | list[str] = "",
    cc: str | list[str] = "",
    bcc: str | list[str] = "",
    subject: str = "",
    body: str = "",
    is_html: bool = False,
    thread_id: str = "",
    draft_id: str = "",
    query: str = "",
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Stage a Gmail or Outlook email write action for mandatory approval."""
    act = action.strip().lower()
    acc, err = _resolve_action_account(_resolve_email_toolkits(provider), account)
    if err or acc is None:
        return err or {"status": "error", "error": "Unable to resolve email account."}

    tk = str(acc["toolkit"])
    acc_id = str(acc["id"])
    to_list = _validate_emails(_parse_str_list(to), "to")
    cc_list = _validate_emails(_parse_str_list(cc), "cc")
    bcc_list = _validate_emails(_parse_str_list(bcc), "bcc")
    subj_clean = subject.strip()
    body_clean = body.strip()
    draft_clean = draft_id.strip()
    resolved_target = thread_id.strip()
    target_label = subj_clean

    if act == "reply" and not resolved_target:
        api_key = _require_composio_key()
        with httpx.Client(timeout=20.0) as client:
            tid, tlabel, terr = _resolve_email_target(
                client, api_key=api_key, provider=tk, account_id=acc_id, target_id="", query=query or subject
            )
        if terr or not tid:
            return terr or {"status": "error", "error": "Could not find email thread to reply to."}
        resolved_target, target_label = tid, tlabel

    if tk == "gmail":
        step, btn = _build_gmail_step(
            action=act,
            to_list=to_list,
            cc_list=cc_list,
            bcc_list=bcc_list,
            subject=subj_clean,
            body=body_clean,
            is_html=is_html,
            thread_id=resolved_target,
            draft_id=draft_clean,
        )
    else:
        step, btn = _build_outlook_mail_step(
            action=act,
            to_list=to_list,
            cc_list=cc_list,
            bcc_list=bcc_list,
            subject=subj_clean,
            body=body_clean,
            is_html=is_html,
            message_id=resolved_target,
            draft_id=draft_clean,
        )

    from_label = _account_display(acc)
    target_desc = ", ".join(to_list) or target_label or draft_id or "draft"
    preview = _build_email_preview(
        from_label=from_label,
        to_list=to_list,
        cc_list=cc_list,
        bcc_list=bcc_list,
        subject=subj_clean,
        target_label=target_label,
        resolved_target=resolved_target,
        draft_id=draft_clean,
        body=body_clean,
    )
    entry = queue_pending_action(
        app=tk,
        action=f"email_{act}",
        button_label=btn,
        summary=f"{btn} via {from_label} → {target_desc}",
        preview_fields=preview,
        account=acc,
        steps=[step],
        app_dir=app_dir,
    )
    return public_pending_view(entry)


# ---------------------------------------------------------------------------
# 2. Calendar (Google Calendar & Outlook Calendar)
# ---------------------------------------------------------------------------


def _set_truthy_fields(target: dict[str, Any], pairs: tuple[tuple[str, Any], ...]) -> None:
    for key, val in pairs:
        if val:
            target[key] = val


def _build_gcal_step(
    *,
    action: str,
    title: str,
    start_time: str,
    end_time: str,
    timezone: str,
    description: str,
    location: str,
    attendees: list[str],
    all_day: bool,
    calendar_id: str,
    send_updates: str,
    event_id: str,
) -> tuple[dict[str, Any], str]:
    cal_id = calendar_id.strip() or "primary"
    if action == "create":
        if not title or not start_time:
            raise ValueError("Creating a calendar event requires 'title' and 'start_time'.")
        args: dict[str, Any] = {"calendar_id": cal_id, "summary": title, "send_updates": send_updates or "all"}
        if all_day:
            args["start_date"] = start_time[:10]
            args["end_date"] = (end_time or start_time)[:10]
        else:
            args["start_datetime"] = start_time
            if end_time:
                args["end_datetime"] = end_time
        _set_truthy_fields(
            args,
            (("timezone", timezone), ("description", description), ("location", location), ("attendees", attendees)),
        )
        return {"kind": "tool", "tool_slug": "GOOGLECALENDAR_CREATE_EVENT", "arguments": args}, "Create Event"

    if action == "update":
        args = {"calendar_id": cal_id, "event_id": event_id}
        _set_truthy_fields(
            args,
            (
                ("summary", title),
                ("start_time", start_time),
                ("end_time", end_time),
                ("timezone", timezone),
                ("location", location),
                ("attendees", attendees),
            ),
        )
        return {"kind": "tool", "tool_slug": "GOOGLECALENDAR_PATCH_EVENT", "arguments": args}, "Update Event"

    if action == "delete":
        args = {"calendar_id": cal_id, "event_id": event_id, "send_updates": send_updates or "all"}
        return {"kind": "tool", "tool_slug": "GOOGLECALENDAR_DELETE_EVENT", "arguments": args}, "Delete Event"

    raise ValueError(f"Unsupported calendar action '{action}'. Use create, update, or delete.")


def _build_outlook_cal_step(
    *,
    action: str,
    title: str,
    start_time: str,
    end_time: str,
    timezone: str,
    description: str,
    location: str,
    attendees: list[str],
    all_day: bool,
    online_meeting: bool,
    calendar_id: str,
    event_id: str,
) -> tuple[dict[str, Any], str]:
    tz = timezone.strip() or "UTC"
    if action == "create":
        if not title or not start_time or not end_time:
            raise ValueError("Creating an Outlook event requires 'title', 'start_time', and 'end_time'.")
        args: dict[str, Any] = {
            "subject": title,
            "start_datetime": start_time,
            "end_datetime": end_time,
            "time_zone": tz,
            "is_all_day": all_day,
            "is_online_meeting": online_meeting,
        }
        if description:
            args["body"] = description
        if location:
            args["location"] = location
        if attendees:
            args["attendees_info"] = [{"email": addr} for addr in attendees]
        if calendar_id.strip():
            args["calendar_id"] = calendar_id.strip()
        return {"kind": "tool", "tool_slug": "OUTLOOK_CALENDAR_CREATE_EVENT", "arguments": args}, "Create Event"

    if action == "update":
        args = {"event_id": event_id}
        if title:
            args["subject"] = title
        if start_time:
            args["start_datetime"] = start_time
            args["time_zone"] = tz
        if end_time:
            args["end_datetime"] = end_time
            args["time_zone"] = tz
        if description:
            args["body"] = {"contentType": "Text", "content": description}
        if location:
            args["location"] = location
        if attendees:
            args["attendees"] = [{"emailAddress": {"address": addr}, "type": "required"} for addr in attendees]
        return {"kind": "tool", "tool_slug": "OUTLOOK_UPDATE_CALENDAR_EVENT", "arguments": args}, "Update Event"

    if action == "delete":
        step = {"kind": "tool", "tool_slug": "OUTLOOK_DELETE_CALENDAR_EVENT", "arguments": {"event_id": event_id}}
        return step, "Delete Event"

    raise ValueError(f"Unsupported calendar action '{action}'. Use create, update, or delete.")


def _resolve_calendar_toolkits(provider: str) -> list[str]:
    prov = provider.strip().lower()
    if prov in {"googlecalendar", "google", "gcal"}:
        return ["googlecalendar"]
    if prov in {"outlook", "microsoft365", "m365"}:
        return ["outlook"]
    return ["googlecalendar", "outlook"]


def _format_calendar_when(start_time: str, end_time: str, timezone: str, all_day: bool) -> str:
    if not start_time:
        return ""
    if all_day:
        s_day = start_time[:10]
        e_day = end_time[:10] if end_time else ""
        return f"{s_day} to {e_day}" if (e_day and e_day != s_day) else s_day
    start_disp = start_time.replace("T", " ")
    if len(start_disp) == 19 and start_disp.endswith(":00"):
        start_disp = start_disp[:16]
    end_disp = ""
    if end_time:
        e_norm = end_time.replace("T", " ")
        if len(e_norm) == 19 and e_norm.endswith(":00"):
            e_norm = e_norm[:16]
        if e_norm[:10] == start_disp[:10] and len(e_norm) >= 16:
            end_disp = e_norm[11:]
        else:
            end_disp = e_norm
    span = f"{start_disp}-{end_disp}" if end_disp else start_disp
    return f"{span} {timezone}".strip() if timezone else span


def _calendar_time_diagnostics(
    *,
    action: str,
    start_time: str,
    timezone: str,
    all_day: bool,
) -> tuple[str, str]:
    now_utc = datetime.now(UTC)
    now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    if action != "create" or not start_time:
        return now_iso, ""
    tz_obj: Any = UTC
    if timezone:
        with contextlib.suppress(ZoneInfoNotFoundError, ValueError):
            tz_obj = ZoneInfo(timezone)
    if all_day:
        try:
            start_day = datetime.strptime(start_time[:10], "%Y-%m-%d").date()
        except ValueError:
            return now_iso, ""
        today_local = now_utc.astimezone(tz_obj).date()
        if start_day < today_local:
            return now_iso, (
                f"Start date {start_time[:10]} is in the past (today is {today_local.isoformat()}). "
                "Verify the intended date before asking the user to approve, or restage with the right date."
            )
        return now_iso, ""
    try:
        parsed = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
    except ValueError:
        return now_iso, ""
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=tz_obj)
    if parsed.astimezone(UTC) < (now_utc - timedelta(minutes=5)):
        tz_note = f" {timezone}" if timezone else ""
        return now_iso, (
            f"Start time {start_time}{tz_note} is in the past (current UTC time is {now_iso}). "
            "Verify the intended date before asking the user to approve, or restage with the right date."
        )
    return now_iso, ""


def _build_calendar_preview(
    *,
    cal_label: str,
    title: str,
    event_label: str,
    start_time: str,
    end_time: str,
    timezone: str,
    location: str,
    attendee_list: list[str],
    description: str,
    resolved_event_id: str,
) -> dict[str, Any]:
    preview = {
        "Calendar": cal_label,
        "Title": title or event_label or None,
        "Start": start_time or None,
        "End": end_time or None,
        "Timezone": timezone or None,
        "Location": location or None,
        "Attendees": ", ".join(attendee_list) if attendee_list else None,
        "Description": description[:600] if description else None,
        "Event ID": resolved_event_id or None,
    }
    return {k: v for k, v in preview.items() if v is not None}


def prepare_calendar_action(
    *,
    action: str = "create",
    provider: str = "auto",
    account: str = "",
    title: str = "",
    start_time: str = "",
    end_time: str = "",
    timezone: str = "",
    description: str = "",
    location: str = "",
    attendees: str | list[str] = "",
    all_day: bool = False,
    online_meeting: bool = False,
    calendar_id: str = "",
    send_updates: str = "all",
    event_id: str = "",
    event_query: str = "",
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Stage a Google Calendar or Outlook Calendar write action for mandatory approval."""
    act = action.strip().lower()
    acc, err = _resolve_action_account(_resolve_calendar_toolkits(provider), account)
    if err or acc is None:
        return err or {"status": "error", "error": "Unable to resolve calendar account."}

    tk = str(acc["toolkit"])
    acc_id = str(acc["id"])
    attendee_list = _validate_emails(_parse_str_list(attendees), "attendees")
    title_clean = title.strip()
    start_clean = start_time.strip()
    end_clean = end_time.strip()
    tz_clean = timezone.strip()
    desc_clean = description.strip()
    loc_clean = location.strip()
    resolved_event_id = event_id.strip()
    event_label = title_clean or event_query.strip()

    if act in {"update", "delete"} and not resolved_event_id:
        api_key = _require_composio_key()
        with httpx.Client(timeout=20.0) as client:
            eid, elabel, eerr = _resolve_calendar_event(
                client,
                api_key=api_key,
                provider=tk,
                account_id=acc_id,
                event_id="",
                event_query=event_query or title,
                calendar_id=calendar_id or "primary",
            )
        if eerr or not eid:
            return eerr or {"status": "error", "error": "Could not locate calendar event."}
        resolved_event_id, event_label = eid, elabel

    if tk == "googlecalendar":
        step, btn = _build_gcal_step(
            action=act,
            title=title_clean,
            start_time=start_clean,
            end_time=end_clean,
            timezone=tz_clean,
            description=desc_clean,
            location=loc_clean,
            attendees=attendee_list,
            all_day=all_day,
            calendar_id=calendar_id,
            send_updates=send_updates,
            event_id=resolved_event_id,
        )
    else:
        step, btn = _build_outlook_cal_step(
            action=act,
            title=title_clean,
            start_time=start_clean,
            end_time=end_clean,
            timezone=tz_clean,
            description=desc_clean,
            location=loc_clean,
            attendees=attendee_list,
            all_day=all_day,
            online_meeting=online_meeting,
            calendar_id=calendar_id,
            event_id=resolved_event_id,
        )

    cal_label = _account_display(acc)
    preview = _build_calendar_preview(
        cal_label=cal_label,
        title=title_clean,
        event_label=event_label,
        start_time=start_clean,
        end_time=end_clean,
        timezone=tz_clean,
        location=loc_clean,
        attendee_list=attendee_list,
        description=desc_clean,
        resolved_event_id=resolved_event_id,
    )
    when_str = _format_calendar_when(start_clean, end_clean, tz_clean, all_day)
    when_suffix = f" ({when_str})" if when_str else ""
    entry = queue_pending_action(
        app=tk,
        action=f"calendar_{act}",
        button_label=btn,
        summary=f"{btn} on {cal_label}: {event_label or resolved_event_id}{when_suffix}",
        preview_fields=preview,
        account=acc,
        steps=[step],
        app_dir=app_dir,
    )
    view = public_pending_view(entry)
    now_iso, past_warn = _calendar_time_diagnostics(
        action=act,
        start_time=start_clean,
        timezone=tz_clean,
        all_day=all_day,
    )
    view["current_time_utc"] = now_iso
    if past_warn:
        view["warning"] = past_warn
    return view


# ---------------------------------------------------------------------------
# 3. CRM (HubSpot)
# ---------------------------------------------------------------------------


def _build_hubspot_props(
    *,
    obj_type: str,
    base_props: dict[str, Any],
    email: str,
    first_name: str,
    last_name: str,
    company: str,
    phone: str,
    title: str,
    stage: str,
    amount: str,
    note_body: str,
) -> dict[str, Any]:
    props = {str(k): v for k, v in base_props.items() if v is not None and v != ""}
    field_map: dict[str, tuple[tuple[str, str], ...]] = {
        "contacts": (
            ("email", email),
            ("firstname", first_name),
            ("lastname", last_name),
            ("company", company),
            ("phone", phone),
            ("jobtitle", title),
        ),
        "companies": (("name", company or title), ("phone", phone)),
        "deals": (("dealname", title), ("dealstage", stage), ("amount", amount)),
        "notes": (("hs_note_body", note_body),),
    }
    for k, v in field_map.get(obj_type, ()):
        if v and k not in props:
            props[k] = v
    if obj_type == "notes" and "hs_timestamp" not in props:
        props["hs_timestamp"] = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    return props


def _build_crm_create_plan(
    *,
    act: str,
    obj_type: str,
    btn: str,
    props: dict[str, Any],
    assoc_type: str,
    assoc_id: str,
    assoc_label: str,
    preview: dict[str, Any],
) -> tuple[list[dict[str, Any]], str, str]:
    if not props:
        raise ValueError(f"{act} requires at least one field/property.")
    steps: list[dict[str, Any]] = [
        {
            "kind": "tool",
            "tool_slug": "HUBSPOT_CREATE_CRM_OBJECT_WITH_PROPERTIES",
            "arguments": {"objectType": obj_type, "properties": props, "associations": []},
        }
    ]
    if assoc_type and assoc_id:
        steps.append(
            {
                "kind": "hubspot_associate_prev",
                "from_type": obj_type,
                "to_type": assoc_type,
                "to_id": assoc_id,
            }
        )
        preview["Link To"] = f"{assoc_type[:-1]} {assoc_label}"
    preview["Object"] = obj_type
    preview["Fields"] = json.dumps(props, ensure_ascii=False)[:800]
    label = str(
        props.get("dealname")
        or props.get("name")
        or props.get("email")
        or str(props.get("hs_note_body") or "")[:50]
        or obj_type
    )
    return steps, btn, f"{btn} in HubSpot: {label}"


def _build_crm_update_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    act: str,
    obj_type: str,
    btn: str,
    object_id: str,
    lookup_q: str,
    props: dict[str, Any],
    preview: dict[str, Any],
) -> tuple[list[dict[str, Any]] | None, str, str, dict[str, Any] | None]:
    oid = object_id.strip()
    olabel = oid
    if not oid:
        oid_found, olabel_found, oerr = _resolve_hubspot_object(
            client, api_key=api_key, account_id=acc_id, object_type=obj_type, query=lookup_q
        )
        if oerr or not oid_found:
            return None, btn, "", oerr or {"status": "error", "error": f"Could not locate HubSpot {obj_type[:-1]}."}
        oid, olabel = oid_found, olabel_found
    if not props:
        raise ValueError(f"{act} requires properties to update.")
    steps: list[dict[str, Any]] = [
        {
            "kind": "tool",
            "tool_slug": "HUBSPOT_PARTIALLY_UPDATE_CRM_OBJECT_BY_ID",
            "arguments": {"objectType": obj_type, "objectId": oid, "properties": props},
        }
    ]
    preview["Object"] = f"{obj_type[:-1]} {olabel} (ID {oid})"
    preview["Updates"] = json.dumps(props, ensure_ascii=False)[:800]
    return steps, btn, f"{btn} in HubSpot: {olabel}", None


def _resolve_crm_association(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    associate_to_type: str,
    associate_to_id: str,
    associate_to_query: str,
) -> tuple[str, str, str, dict[str, Any] | None]:
    assoc_type = _HUBSPOT_OBJECT_TYPES.get(associate_to_type.strip().lower(), "")
    assoc_id = associate_to_id.strip()
    assoc_label = assoc_id
    if assoc_type and not assoc_id and associate_to_query.strip():
        aid, alabel, aerr = _resolve_hubspot_object(
            client, api_key=api_key, account_id=acc_id, object_type=assoc_type, query=associate_to_query
        )
        if aerr or not aid:
            fallback_err = {"status": "error", "error": f"Could not find HubSpot {assoc_type[:-1]} to link."}
            return "", "", "", aerr or fallback_err
        assoc_id, assoc_label = aid, alabel
    return assoc_type, assoc_id, assoc_label, None


def _build_crm_associate_plan(
    *,
    base_props: dict[str, Any],
    title: str,
    object_id: str,
    assoc_type: str,
    assoc_id: str,
    assoc_label: str,
    preview: dict[str, Any],
) -> tuple[list[dict[str, Any]], str, str]:
    from_type = _HUBSPOT_OBJECT_TYPES.get(str(base_props.get("from_type") or title).strip().lower(), "")
    oid = object_id.strip()
    if not from_type or not assoc_type or not oid or not assoc_id:
        raise ValueError(
            "Associating records requires from_type, object_id, associate_to_type, and associate_to_id."
        )
    assoc_ep = f"/crm/v4/objects/{from_type}/{oid}/associations/default/{assoc_type}/{assoc_id}"
    steps: list[dict[str, Any]] = [{"kind": "proxy", "toolkit_slug": "hubspot", "method": "PUT", "endpoint": assoc_ep}]
    preview["Link"] = f"{from_type} {oid} ↔ {assoc_type} {assoc_label}"
    summary = f"Link HubSpot {from_type[:-1]} {oid} with {assoc_type[:-1]} {assoc_label}"
    return steps, "Link CRM", summary


def prepare_crm_action(
    *,
    action: str,
    account: str = "",
    object_id: str = "",
    query: str = "",
    properties: dict[str, Any] | str | None = None,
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
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Stage a HubSpot CRM write action for mandatory approval."""
    act = action.strip().lower()
    acc, err = _resolve_action_account(["hubspot"], account)
    if err or acc is None:
        return err or {"status": "error", "error": "Unable to resolve HubSpot account."}

    acc_id = str(acc["id"])
    api_key = _require_composio_key()
    base_props = _parse_json_obj(properties)
    create_map = {
        "create_contact": ("contacts", "Create Contact"),
        "create_company": ("companies", "Create Company"),
        "create_deal": ("deals", "Create Deal"),
        "create_note": ("notes", "Add CRM Note"),
    }
    update_map = {
        "update_contact": ("contacts", "Update Contact"),
        "update_company": ("companies", "Update Company"),
        "update_deal": ("deals", "Update Deal"),
    }
    preview: dict[str, Any] = {"Account": _account_display(acc)}

    with httpx.Client(timeout=20.0) as client:
        assoc_type, assoc_id, assoc_label, aerr = _resolve_crm_association(
            client,
            api_key=api_key,
            acc_id=acc_id,
            associate_to_type=associate_to_type,
            associate_to_id=associate_to_id,
            associate_to_query=associate_to_query,
        )
        if aerr:
            return aerr

        if act in create_map or act in update_map:
            obj_type, btn = create_map[act] if act in create_map else update_map[act]
            props = _build_hubspot_props(
                obj_type=obj_type,
                base_props=base_props,
                email=email.strip(),
                first_name=first_name.strip(),
                last_name=last_name.strip(),
                company=company.strip(),
                phone=phone.strip(),
                title=title.strip(),
                stage=stage.strip(),
                amount=amount.strip(),
                note_body=note_body.strip(),
            )
            if act in create_map:
                steps, btn, summary = _build_crm_create_plan(
                    act=act,
                    obj_type=obj_type,
                    btn=btn,
                    props=props,
                    assoc_type=assoc_type,
                    assoc_id=assoc_id,
                    assoc_label=assoc_label,
                    preview=preview,
                )
            else:
                lookup_q = query.strip() or email.strip() or title.strip() or company.strip()
                upd_steps, btn, summary, uerr = _build_crm_update_plan(
                    client,
                    api_key=api_key,
                    acc_id=acc_id,
                    act=act,
                    obj_type=obj_type,
                    btn=btn,
                    object_id=object_id,
                    lookup_q=lookup_q,
                    props=props,
                    preview=preview,
                )
                if uerr or upd_steps is None:
                    return uerr or {"status": "error", "error": "Could not build CRM update."}
                steps = upd_steps
        elif act == "associate":
            steps, btn, summary = _build_crm_associate_plan(
                base_props=base_props,
                title=title,
                object_id=object_id,
                assoc_type=assoc_type,
                assoc_id=assoc_id,
                assoc_label=assoc_label,
                preview=preview,
            )
        else:
            raise ValueError(
                f"Unsupported CRM action '{action}'. Use create_contact, update_contact, "
                "create_company, update_company, create_deal, update_deal, create_note, or associate."
            )

    entry = queue_pending_action(
        app="hubspot",
        action=f"crm_{act}",
        button_label=btn,
        summary=summary,
        preview_fields=preview,
        account=acc,
        steps=steps,
        app_dir=app_dir,
    )
    return public_pending_view(entry)


# ---------------------------------------------------------------------------
# 4. Tasks (ClickUp)
# ---------------------------------------------------------------------------


def _build_clickup_create_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc: dict[str, Any],
    list_id: str,
    list_name: str,
    task_title: str,
    description: str,
    status: str,
    priority: str | int,
    prio_val: int | None,
    due_date: str,
    due_ms: int | None,
    tag_list: list[str],
) -> tuple[dict[str, Any] | None, str, str, dict[str, Any], dict[str, Any] | None]:
    if not task_title:
        raise ValueError("Creating a ClickUp task requires 'name'.")
    lid, llabel, lerr = _resolve_clickup_list(
        client, api_key=api_key, account_id=str(acc["id"]), list_id=list_id, list_name=list_name
    )
    if lerr or not lid:
        return None, "", "", {}, lerr or {"status": "error", "error": "Could not resolve ClickUp list."}
    args: dict[str, Any] = {"list_id": lid, "name": task_title}
    if description:
        args["description"] = description
    if status:
        args["status"] = status
    if prio_val is not None:
        args["priority"] = prio_val
    if due_ms is not None:
        args["due_date"] = due_ms
    if tag_list:
        args["tags"] = tag_list
    preview: dict[str, Any] = {
        "Account": _account_display(acc),
        "List": llabel,
        "Task": task_title,
        "Status": status or None,
        "Priority": str(priority).strip() or None,
        "Due": due_date or None,
        "Description": description[:600] or None,
    }
    step = {"kind": "tool", "tool_slug": "CLICKUP_CREATE_TASK", "arguments": args}
    return step, "Create Task", f"Create ClickUp task '{task_title}' in {llabel}", preview, None


def _build_clickup_existing_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc: dict[str, Any],
    act: str,
    task_id: str,
    task_name: str,
    name: str,
    description: str,
    status: str,
    priority: str | int,
    prio_val: int | None,
    due_date: str,
    due_ms: int | None,
    comment_text: str,
    notify_all: bool,
) -> tuple[dict[str, Any] | None, str, str, dict[str, Any], dict[str, Any] | None]:
    tid, tlabel, terr = _resolve_clickup_task(
        client, api_key=api_key, account_id=str(acc["id"]), task_id=task_id, task_name=task_name or name
    )
    if terr or not tid:
        return None, "", "", {}, terr or {"status": "error", "error": "Could not resolve ClickUp task."}
    if act == "update":
        args: dict[str, Any] = {"task_id": tid}
        if name:
            args["name"] = name
        if description:
            args["description"] = description
        if status:
            args["status"] = status
        if prio_val is not None:
            args["priority"] = prio_val
        if due_ms is not None:
            args["due_date"] = due_ms
        if len(args) == 1:
            raise ValueError("Provide at least one field to update (name, status, priority, due_date, description).")
        preview: dict[str, Any] = {
            "Account": _account_display(acc),
            "Task": f"{tlabel} ({tid})",
            "New Name": name or None,
            "Status": status or None,
            "Priority": str(priority).strip() or None,
            "Due": due_date or None,
        }
        upd_step = {"kind": "tool", "tool_slug": "CLICKUP_UPDATE_TASK", "arguments": args}
        return upd_step, "Update Task", f"Update ClickUp task '{tlabel}'", preview, None
    if act == "comment":
        text = comment_text or description
        if not text:
            raise ValueError("Adding a ClickUp comment requires 'comment_text'.")
        step: dict[str, Any] = {
            "kind": "proxy",
            "toolkit_slug": "clickup",
            "method": "POST",
            "endpoint": f"/task/{tid}/comment",
            "body": {"comment_text": text, "notify_all": bool(notify_all)},
        }
        preview = {"Account": _account_display(acc), "Task": f"{tlabel} ({tid})", "Comment": text[:800]}
        return step, "Post Comment", f"Comment on ClickUp task '{tlabel}'", preview, None
    step = {"kind": "tool", "tool_slug": "CLICKUP_DELETE_TASK", "arguments": {"task_id": tid}}
    preview = {"Account": _account_display(acc), "Task": f"{tlabel} ({tid})"}
    return step, "Delete Task", f"Delete ClickUp task '{tlabel}'", preview, None


def prepare_task_action(
    *,
    action: str = "create",
    account: str = "",
    list_id: str = "",
    list_name: str = "",
    task_id: str = "",
    task_name: str = "",
    name: str = "",
    description: str = "",
    status: str = "",
    priority: str | int = "",
    due_date: str = "",
    tags: str | list[str] = "",
    comment_text: str = "",
    notify_all: bool = False,
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Stage a ClickUp task write action for mandatory approval."""
    act = action.strip().lower()
    acc, err = _resolve_action_account(["clickup"], account)
    if err or acc is None:
        return err or {"status": "error", "error": "Unable to resolve ClickUp account."}

    api_key = _require_composio_key()
    prio_val: int | None = None
    if str(priority).strip():
        prio_key = str(priority).strip().lower()
        if prio_key not in _CLICKUP_PRIORITIES:
            raise ValueError("ClickUp priority must be urgent (1), high (2), normal (3), or low (4).")
        prio_val = _CLICKUP_PRIORITIES[prio_key]
    due_ms = _parse_iso_to_unix_ms(due_date) if due_date.strip() else None

    with httpx.Client(timeout=20.0) as client:
        if act == "create":
            step, btn, summary, preview, plan_err = _build_clickup_create_plan(
                client,
                api_key=api_key,
                acc=acc,
                list_id=list_id,
                list_name=list_name,
                task_title=(name or task_name).strip(),
                description=description.strip(),
                status=status.strip(),
                priority=priority,
                prio_val=prio_val,
                due_date=due_date.strip(),
                due_ms=due_ms,
                tag_list=_parse_str_list(tags),
            )
        elif act in {"update", "comment", "delete"}:
            step, btn, summary, preview, plan_err = _build_clickup_existing_plan(
                client,
                api_key=api_key,
                acc=acc,
                act=act,
                task_id=task_id,
                task_name=task_name,
                name=name.strip(),
                description=description.strip(),
                status=status.strip(),
                priority=priority,
                prio_val=prio_val,
                due_date=due_date.strip(),
                due_ms=due_ms,
                comment_text=comment_text.strip(),
                notify_all=notify_all,
            )
        else:
            raise ValueError(f"Unsupported ClickUp action '{action}'. Use create, update, comment, or delete.")

    if plan_err or step is None:
        return plan_err or {"status": "error", "error": "Could not stage ClickUp task action."}
    entry = queue_pending_action(
        app="clickup",
        action=f"task_{act}",
        button_label=btn,
        summary=summary,
        preview_fields={k: v for k, v in preview.items() if v is not None},
        account=acc,
        steps=[step],
        app_dir=app_dir,
    )
    return public_pending_view(entry)


# ---------------------------------------------------------------------------
# 5. Chat (Slack)
# ---------------------------------------------------------------------------


def prepare_slack_action(
    *,
    action: str = "send",
    account: str = "",
    channel: str = "",
    message: str = "",
    thread_ts: str = "",
    message_ts: str = "",
    reply_broadcast: bool = False,
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Stage a Slack message send or edit for mandatory approval."""
    act = action.strip().lower()
    if not message.strip():
        raise ValueError("Slack action requires non-empty 'message'.")
    acc, err = _resolve_action_account(["slack"], account)
    if err or acc is None:
        return err or {"status": "error", "error": "Unable to resolve Slack workspace."}

    acc_id = str(acc["id"])
    api_key = _require_composio_key()
    with httpx.Client(timeout=20.0) as client:
        cid, clabel, cerr = _resolve_slack_channel(client, api_key=api_key, account_id=acc_id, channel=channel)
    if cerr or not cid:
        return cerr or {"status": "error", "error": "Could not resolve Slack channel."}

    if act == "send":
        args: dict[str, Any] = {"channel": cid, "markdown_text": message.strip()}
        if thread_ts.strip():
            args["thread_ts"] = thread_ts.strip()
            if reply_broadcast:
                args["reply_broadcast"] = True
        step = {"kind": "tool", "tool_slug": "SLACK_SEND_MESSAGE", "arguments": args}
        btn = "Send Slack"
        summary = f"Post to Slack {clabel} ({_account_display(acc)})"
    elif act == "update":
        ts = message_ts.strip() or thread_ts.strip()
        if not ts:
            raise ValueError("Updating a Slack message requires 'message_ts'.")
        args = {"channel": cid, "ts": ts, "markdown_text": message.strip()}
        step = {"kind": "tool", "tool_slug": "SLACK_UPDATES_A_SLACK_MESSAGE", "arguments": args}
        btn = "Edit Slack"
        summary = f"Edit Slack message in {clabel}"
    else:
        raise ValueError(f"Unsupported Slack action '{action}'. Use send or update.")

    preview = {
        "Workspace": _account_display(acc),
        "Channel": f"{clabel} ({cid})",
        "Thread": thread_ts.strip() or None,
        "Message": message.strip()[:1000],
    }
    entry = queue_pending_action(
        app="slack",
        action=f"slack_{act}",
        button_label=btn,
        summary=summary,
        preview_fields={k: v for k, v in preview.items() if v is not None},
        account=acc,
        steps=[step],
        app_dir=app_dir,
    )
    return public_pending_view(entry)


# ---------------------------------------------------------------------------
# 6. Wiki & Docs (Notion)
# ---------------------------------------------------------------------------


def _build_notion_create_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc: dict[str, Any],
    parent_id: str,
    parent_title: str,
    title: str,
    markdown: str,
    icon: str,
) -> tuple[dict[str, Any] | None, str, str, dict[str, Any], dict[str, Any] | None]:
    if not title:
        raise ValueError("Creating a Notion page requires 'title'.")
    pid, plabel, perr = _resolve_notion_page(
        client, api_key=api_key, account_id=str(acc["id"]), page_id=parent_id, page_title=parent_title
    )
    if perr or not pid:
        return None, "", "", {}, perr or {"status": "error", "error": "Could not resolve Notion parent page."}
    args: dict[str, Any] = {"parent_id": pid, "title": title}
    if markdown:
        args["markdown"] = markdown
    if icon:
        args["icon"] = icon
    preview: dict[str, Any] = {
        "Workspace": _account_display(acc),
        "Parent": plabel,
        "Title": title,
        "Content": markdown[:800] or None,
    }
    step = {"kind": "tool", "tool_slug": "NOTION_CREATE_NOTION_PAGE", "arguments": args}
    return step, "Create Page", f"Create Notion page '{title}' under {plabel}", preview, None


def _build_notion_modify_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc: dict[str, Any],
    act: str,
    page_id: str,
    page_title: str,
    title: str,
    markdown: str,
    icon: str,
    properties: dict[str, Any] | str | None,
    archived: bool | None,
) -> tuple[dict[str, Any] | None, str, str, dict[str, Any], dict[str, Any] | None]:
    lookup_title = page_title or (title if act == "append" else "")
    pid, plabel, perr = _resolve_notion_page(
        client, api_key=api_key, account_id=str(acc["id"]), page_id=page_id, page_title=lookup_title
    )
    if perr or not pid:
        return None, "", "", {}, perr or {"status": "error", "error": "Could not resolve Notion page."}
    if act == "append":
        if not markdown:
            raise ValueError("Appending to a Notion page requires 'markdown' content.")
        blocks = _markdown_to_notion_blocks(markdown)
        if not blocks:
            raise ValueError("No non-empty blocks found to append.")
        step: dict[str, Any] = {
            "kind": "tool",
            "tool_slug": "NOTION_APPEND_TEXT_BLOCKS",
            "arguments": {"block_id": pid, "children": blocks},
        }
        preview: dict[str, Any] = {
            "Workspace": _account_display(acc),
            "Page": plabel,
            "Blocks": len(blocks),
            "Content": markdown[:800],
        }
        return step, "Append Notion", f"Append content to Notion page '{plabel}'", preview, None
    props = _parse_json_obj(properties)
    if title and "title" not in props:
        props["title"] = {"title": [{"text": {"content": title}}]}
    args: dict[str, Any] = {"page_id": pid}
    if props:
        args["properties"] = props
    if icon:
        args["icon"] = icon
    if archived is not None:
        args["archived"] = bool(archived)
    if len(args) == 1:
        raise ValueError("Provide at least one field to update (title, properties, icon, archived).")
    preview = {
        "Workspace": _account_display(acc),
        "Page": plabel,
        "New Title": title or None,
        "Archived": archived,
    }
    upd_step = {"kind": "tool", "tool_slug": "NOTION_UPDATE_PAGE", "arguments": args}
    return upd_step, "Update Page", f"Update Notion page '{plabel}'", preview, None


def prepare_notion_action(
    *,
    action: str = "create_page",
    account: str = "",
    parent_id: str = "",
    parent_title: str = "",
    page_id: str = "",
    page_title: str = "",
    title: str = "",
    markdown: str = "",
    icon: str = "",
    properties: dict[str, Any] | str | None = None,
    archived: bool | None = None,
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Stage a Notion page create, append, or update for mandatory approval."""
    act = action.strip().lower()
    acc, err = _resolve_action_account(["notion"], account)
    if err or acc is None:
        return err or {"status": "error", "error": "Unable to resolve Notion workspace."}

    api_key = _require_composio_key()
    with httpx.Client(timeout=20.0) as client:
        if act == "create_page":
            step, btn, summary, preview, plan_err = _build_notion_create_plan(
                client,
                api_key=api_key,
                acc=acc,
                parent_id=parent_id,
                parent_title=parent_title,
                title=title.strip(),
                markdown=markdown.strip(),
                icon=icon.strip(),
            )
        elif act in {"append", "update_page"}:
            step, btn, summary, preview, plan_err = _build_notion_modify_plan(
                client,
                api_key=api_key,
                acc=acc,
                act=act,
                page_id=page_id,
                page_title=page_title,
                title=title.strip(),
                markdown=markdown.strip(),
                icon=icon.strip(),
                properties=properties,
                archived=archived,
            )
        else:
            raise ValueError(f"Unsupported Notion action '{action}'. Use create_page, append, or update_page.")

    if plan_err or step is None:
        return plan_err or {"status": "error", "error": "Could not stage Notion action."}
    entry = queue_pending_action(
        app="notion",
        action=f"notion_{act}",
        button_label=btn,
        summary=summary,
        preview_fields={k: v for k, v in preview.items() if v is not None},
        account=acc,
        steps=[step],
        app_dir=app_dir,
    )
    return public_pending_view(entry)


# ---------------------------------------------------------------------------
# 7. Files & Docs (Google Drive)
# ---------------------------------------------------------------------------


def _build_drive_create_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc: dict[str, Any],
    fname: str,
    content: str,
    mime_type: str,
    folder_id: str,
    folder_name: str,
) -> tuple[dict[str, Any] | None, str, str, dict[str, Any], dict[str, Any] | None]:
    if not fname or not content:
        raise ValueError("Creating a Google Drive file requires 'name' and 'content'.")
    args: dict[str, Any] = {
        "file_name": fname,
        "text_content": content,
        "mime_type": mime_type or "application/vnd.google-apps.document",
    }
    folder_label: str | None = None
    if folder_id.strip() or folder_name.strip():
        fid, flabel, ferr = _resolve_drive_item(
            client,
            api_key=api_key,
            account_id=str(acc["id"]),
            item_id=folder_id,
            item_name=folder_name,
            folder_only=True,
        )
        if ferr or not fid:
            return None, "", "", {}, ferr or {"status": "error", "error": "Could not resolve Google Drive folder."}
        args["parent_id"] = fid
        folder_label = flabel
    preview: dict[str, Any] = {
        "Account": _account_display(acc),
        "File": fname,
        "Folder": folder_label,
        "Type": args["mime_type"],
        "Content": content[:800],
    }
    step = {"kind": "tool", "tool_slug": "GOOGLEDRIVE_CREATE_FILE_FROM_TEXT", "arguments": args}
    return step, "Create Doc", f"Create Google Drive file '{fname}'", preview, None


def _build_drive_share_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc: dict[str, Any],
    file_id: str,
    file_name: str,
    email_address: str,
    domain: str,
    role: str,
    grantee_type: str,
    send_notification_email: bool,
) -> tuple[dict[str, Any] | None, str, str, dict[str, Any], dict[str, Any] | None]:
    fid, flabel, ferr = _resolve_drive_item(
        client, api_key=api_key, account_id=str(acc["id"]), item_id=file_id, item_name=file_name
    )
    if ferr or not fid:
        return None, "", "", {}, ferr or {"status": "error", "error": "Could not resolve Google Drive file."}
    gtype = grantee_type.strip().lower() or "user"
    grole = role.strip().lower() or "reader"
    if gtype not in {"user", "group", "domain", "anyone"}:
        raise ValueError("grantee_type must be user, group, domain, or anyone.")
    if grole not in {"reader", "commenter", "writer"}:
        raise ValueError("role must be reader, commenter, or writer.")
    args: dict[str, Any] = {
        "file_id": fid,
        "type": gtype,
        "role": grole,
        "send_notification_email": bool(send_notification_email),
    }
    if gtype in {"user", "group"}:
        valid = _validate_emails(_parse_str_list(email_address), "email_address")
        if not valid:
            raise ValueError("Sharing with a user or group requires 'email_address'.")
        args["email_address"] = valid[0]
    elif gtype == "domain":
        if not domain.strip():
            raise ValueError("Sharing with a domain requires 'domain'.")
        args["domain"] = domain.strip()
    target_who = args.get("email_address") or args.get("domain") or gtype
    preview: dict[str, Any] = {
        "Account": _account_display(acc),
        "File": f"{flabel} ({fid})",
        "Share With": target_who,
        "Role": grole,
    }
    step = {"kind": "tool", "tool_slug": "GOOGLEDRIVE_CREATE_PERMISSION", "arguments": args}
    return step, "Share File", f"Share '{flabel}' with {target_who} ({grole})", preview, None


def _build_drive_update_plan(
    client: httpx.Client,
    *,
    api_key: str,
    acc: dict[str, Any],
    file_id: str,
    file_name: str,
    name: str,
    description: str,
) -> tuple[dict[str, Any] | None, str, str, dict[str, Any], dict[str, Any] | None]:
    fid, flabel, ferr = _resolve_drive_item(
        client, api_key=api_key, account_id=str(acc["id"]), item_id=file_id, item_name=file_name
    )
    if ferr or not fid:
        return None, "", "", {}, ferr or {"status": "error", "error": "Could not resolve Google Drive file."}
    args: dict[str, Any] = {"fileId": fid}
    if name.strip():
        args["title"] = name.strip()
    if description.strip():
        args["description"] = description.strip()
    if len(args) == 1:
        raise ValueError("Provide 'name' or 'description' to update on Google Drive.")
    step = {"kind": "tool", "tool_slug": "GOOGLEDRIVE_UPDATE_FILE_METADATA_PATCH", "arguments": args}
    preview = {
        "Account": _account_display(acc),
        "File": f"{flabel} ({fid})",
        "New Name": name.strip() or None,
        "Description": description.strip() or None,
    }
    return step, "Update File", f"Update Google Drive file '{flabel}'", preview, None


def prepare_drive_action(
    *,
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
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Stage a Google Drive create, update, or share action for mandatory approval."""
    act = action.strip().lower()
    acc, err = _resolve_action_account(["googledrive"], account)
    if err or acc is None:
        return err or {"status": "error", "error": "Unable to resolve Google Drive account."}

    api_key = _require_composio_key()
    with httpx.Client(timeout=20.0) as client:
        if act == "create_file":
            step, btn, summary, preview, plan_err = _build_drive_create_plan(
                client,
                api_key=api_key,
                acc=acc,
                fname=(name or file_name).strip(),
                content=content.strip(),
                mime_type=mime_type.strip(),
                folder_id=folder_id,
                folder_name=folder_name,
            )
        elif act == "update_metadata":
            step, btn, summary, preview, plan_err = _build_drive_update_plan(
                client,
                api_key=api_key,
                acc=acc,
                file_id=file_id,
                file_name=file_name,
                name=name,
                description=description,
            )
        elif act == "share":
            step, btn, summary, preview, plan_err = _build_drive_share_plan(
                client,
                api_key=api_key,
                acc=acc,
                file_id=file_id,
                file_name=file_name or name,
                email_address=email_address,
                domain=domain,
                role=role,
                grantee_type=grantee_type,
                send_notification_email=send_notification_email,
            )
        else:
            raise ValueError(f"Unsupported Google Drive action '{action}'. Use create_file, update_metadata, or share.")

    if plan_err or step is None:
        return plan_err or {"status": "error", "error": "Could not stage Google Drive action."}
    entry = queue_pending_action(
        app="googledrive",
        action=f"drive_{act}",
        button_label=btn,
        summary=summary,
        preview_fields={k: v for k, v in preview.items() if v is not None},
        account=acc,
        steps=[step],
        app_dir=app_dir,
    )
    return public_pending_view(entry)


# ---------------------------------------------------------------------------
# Approved Execution Engine (atomic one-shot consumption)
# ---------------------------------------------------------------------------


def _iter_result_dicts(items: list[Any], *, max_depth: int = 3) -> list[dict[str, Any]]:
    flattened: list[dict[str, Any]] = []
    queue: list[tuple[Any, int]] = [(item, 0) for item in items]
    while queue:
        cur, depth = queue.pop(0)
        if not isinstance(cur, dict):
            continue
        flattened.append(cur)
        if depth >= max_depth:
            continue
        for nested_key in ("response_data", "data", "event", "result", "item"):
            nested = cur.get(nested_key)
            if isinstance(nested, dict):
                queue.append((nested, depth + 1))
    return flattened


def _extract_result_ref(results: list[Any]) -> tuple[str, str]:
    res_id = ""
    res_url = ""
    for item in _iter_result_dicts(results):
        if not res_id:
            for key in ("id", "event_id", "message_id", "thread_id", "ts", "page_id", "file_id"):
                val = item.get(key)
                if val:
                    res_id = str(val)
                    break
        if not res_url:
            for key in ("url", "htmlLink", "html_link", "webLink", "web_link", "webViewLink", "web_view_link", "permalink"):
                val = item.get(key)
                if val:
                    res_url = str(val)
                    break
    return res_id, res_url


def _friendly_exec_error(exc: Exception, app: str) -> str:
    msg = str(exc)
    low = msg.lower()
    app_name = _APP_DISPLAY.get(app, app.title())
    if any(tok in low for tok in ("insufficient", "scope", "403", "forbidden", "permission", "unauthorized", "401")):
        return (
            f"{app_name} declined this write action due to missing permissions or an expired sign-in. "
            f"Reconnect {app_name} via /connect and try again."
        )
    return msg


def _run_step(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    step: dict[str, Any],
    prev_result: Any,
) -> Any:
    kind = str(step.get("kind") or "tool")
    if kind == "tool":
        return _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug=str(step["tool_slug"]),
            arguments=dict(step.get("arguments") or {}),
            account_id=acc_id or None,
        )
    if kind == "proxy":
        return _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug=str(step["toolkit_slug"]),
            endpoint=str(step["endpoint"]),
            method=str(step.get("method") or "POST"),
            connected_account_id=acc_id or None,
            query_params=step.get("query_params"),
            body=step.get("body"),
        )
    if kind == "hubspot_associate_prev":
        prev_id = str(prev_result.get("id") or "") if isinstance(prev_result, dict) else ""
        if not prev_id:
            return {"skipped": "missing_created_object_id"}
        from_type = str(step["from_type"])
        to_type = str(step["to_type"])
        to_id = str(step["to_id"])
        return _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="hubspot",
            endpoint=f"/crm/v4/objects/{from_type}/{prev_id}/associations/default/{to_type}/{to_id}",
            method="PUT",
            connected_account_id=acc_id or None,
        )
    raise ValueError(f"Unknown execution step kind: {kind}")


def execute_pending_action(
    cfg: BrainConfig,
    approval_token: str,
    *,
    app_dir: Path | None = None,
) -> dict[str, Any]:
    """Atomically consume a one-shot approval token and execute the staged external action."""
    entry = pop_pending_action(approval_token, app_dir=app_dir)
    if entry is None:
        return {
            "status": "not_found",
            "approval_token": str(approval_token or "").strip(),
            "error": "Approval expired or already used. Prepare the action again to get a new confirmation.",
        }

    api_key = _require_composio_key()
    app = str(entry.get("app") or "")
    action = str(entry.get("action") or "")
    summary = str(entry.get("summary") or action)
    acc = entry.get("account") or {}
    acc_id = str(acc.get("id") or "")
    acc_label = str(acc.get("label") or acc_id)
    steps = entry.get("steps") or []

    results: list[Any] = []
    try:
        with httpx.Client(timeout=30.0) as client:
            prev: Any = None
            for step in steps:
                prev = _run_step(client, api_key=api_key, acc_id=acc_id, step=step, prev_result=prev)
                results.append(prev)
    except Exception as exc:
        logger.warning("Approved action %s (%s) failed: %s", entry["token"], action, exc)
        return {
            "status": "failed",
            "approval_token": entry["token"],
            "app": app,
            "action": action,
            "summary": summary,
            "error": _friendly_exec_error(exc, app),
        }

    res_id, res_url = _extract_result_ref(results)
    logged_slug: str | None = None
    with contextlib.suppress(Exception):
        logged_slug = record_executed_action_note(
            cfg.vault_path,
            app=app,
            action=action,
            summary=summary,
            account_label=acc_label,
            preview_fields=dict(entry.get("preview_fields") or {}),
            result_ref=res_url or res_id,
        )

    return {
        "status": "executed",
        "approval_token": entry["token"],
        "app": app,
        "action": action,
        "account": acc,
        "summary": summary,
        "result_id": res_id or None,
        "result_url": res_url or None,
        "logged_note": logged_slug,
    }
