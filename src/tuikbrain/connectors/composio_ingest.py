from __future__ import annotations

import contextlib
import html
import json
import logging
import os
import re
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import parseaddr
from pathlib import Path
from typing import Any

import httpx

from tuikbrain.billing import ProviderCreditsError, is_credits_error
from tuikbrain.config import BrainConfig, load_config, load_env
from tuikbrain.contact_filter import is_automated_email_message
from tuikbrain.connectors.creds import (
    ensure_attendee_person_stubs,
    get_cursor,
    ingest_session,
    is_suppressed_item,
    load_cred,
    mark_ingested,
    save_cred,
    set_cursor,
    should_skip_ingested,
    stable_content_fingerprint,
    write_vault_note,
)
from tuikbrain.connectors.google_ingest import (
    _decode_gmail_body,
    parse_google_calendar_events,
)
from tuikbrain.connectors.notion_ingest import _extract_page_title, _render_blocks
from tuikbrain.connectors.oauth_relay import _notify_telegram, spawn_composio_waiter
from tuikbrain.indexer import parse_markdown, serialize_markdown, slugify

logger = logging.getLogger(__name__)

_RETRYABLE_HTTP_STATUSES = frozenset({502, 503, 504})
_RETRYABLE_HTTPX_ERRORS = (
    httpx.RemoteProtocolError,
    httpx.ConnectError,
    httpx.ReadError,
    httpx.WriteError,
    httpx.ReadTimeout,
    httpx.ConnectTimeout,
    ConnectionResetError,
    OSError,
)

COMPOSIO_API_BASE = "https://backend.composio.dev/api/v3.1"
COMPOSIO_CONNECT_MCP_URL = "https://connect.composio.dev/mcp"
DEFAULT_COMPOSIO_USER_ID = "tuikbrain"

# Strict allowlist: only apps with verified Composio-managed auth AND real ingestion pipelines.
MANAGED_TOOLKITS: dict[str, dict[str, str]] = {
    "gmail": {"slug": "gmail", "label": "Gmail"},
    "googlecalendar": {"slug": "googlecalendar", "label": "Google Calendar"},
    "outlook": {"slug": "outlook", "label": "Outlook"},
    "notion": {"slug": "notion", "label": "Notion"},
    "googledrive": {"slug": "googledrive", "label": "Google Drive"},
    "slack": {"slug": "slack", "label": "Slack"},
    "hubspot": {"slug": "hubspot", "label": "HubSpot"},
    "clickup": {"slug": "clickup", "label": "ClickUp"},
    "granola_mcp": {"slug": "granola_mcp", "label": "Granola"},
    "fireflies": {"slug": "fireflies", "label": "Fireflies"},
}

# 0 = unlimited accounts per toolkit (supports multiple Google, Outlook, and Calendar accounts with no cap)
MAX_ACCOUNTS_PER_TOOLKIT = 0

_TOOLKIT_ALIASES: dict[str, str] = {
    "gmail": "gmail",
    "email": "gmail",
    "googlecalendar": "googlecalendar",
    "gcal": "googlecalendar",
    "calendar": "googlecalendar",
    "outlook": "outlook",
    "microsoft365": "outlook",
    "m365": "outlook",
    "office365": "outlook",
    "notion": "notion",
    "googledrive": "googledrive",
    "gdrive": "googledrive",
    "drive": "googledrive",
    "googledocs": "googledrive",
    "gdocs": "googledrive",
    "slack": "slack",
    "hubspot": "hubspot",
    "clickup": "clickup",
    "granola": "granola_mcp",
    "granolamcp": "granola_mcp",
    "granola_mcp": "granola_mcp",
    "fireflies": "fireflies",
    "firefliesai": "fireflies",
}


def get_composio_api_key() -> str | None:
    load_env()
    env_key = os.environ.get("COMPOSIO_API_KEY", "").strip()
    if env_key:
        return env_key
    saved = load_cred("composio")
    if saved and saved.get("api_key"):
        return str(saved["api_key"]).strip()
    return None


def is_consumer_key(api_key: str) -> bool:
    """Composio Connect consumer keys start with ck_ and authenticate against connect.composio.dev/mcp."""
    return api_key.strip().startswith("ck_")


def get_composio_user_id() -> str:
    load_env()
    env_uid = os.environ.get("COMPOSIO_USER_ID", "").strip()
    if env_uid:
        return env_uid
    saved = load_cred("composio")
    if saved and saved.get("user_id"):
        return str(saved["user_id"]).strip()
    return DEFAULT_COMPOSIO_USER_ID


def has_composio() -> bool:
    return bool(get_composio_api_key())


def _platform_headers(api_key: str) -> dict[str, str]:
    return {
        "x-api-key": api_key,
        "Content-Type": "application/json",
    }


def _mcp_headers(api_key: str) -> dict[str, str]:
    return {
        "x-consumer-api-key": api_key,
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }


def _parse_mcp_sse_json(text: str) -> dict[str, Any]:
    for line in text.splitlines():
        if line.startswith("data:"):
            parsed = json.loads(line[5:].strip())
            return dict(parsed) if isinstance(parsed, dict) else {"value": parsed}
    parsed = json.loads(text)
    return dict(parsed) if isinstance(parsed, dict) else {"value": parsed}


def _raise_for_composio(r: httpx.Response) -> None:
    status_code = getattr(r, "status_code", None)
    text = str(getattr(r, "text", "") or "")[:400]
    if is_credits_error(status_code, text):
        raise ProviderCreditsError("composio", detail=text[:300])
    r.raise_for_status()


def _request_with_retry(
    client: Any,
    method: str,
    url: str,
    *,
    retries: int = 3,
    backoff_s: float = 0.8,
    **kwargs: Any,
) -> httpx.Response:
    """Perform an HTTP request with bounded retry on transient resets/timeouts/5xx."""
    last_exc: Exception | None = None
    attempts = max(1, retries)
    for attempt in range(attempts):
        try:
            method_fn = getattr(client, method.lower(), None)
            resp: httpx.Response = (
                method_fn(url, **kwargs)
                if callable(method_fn)
                else client.request(method, url, **kwargs)
            )
            status_code = getattr(resp, "status_code", None)
            if status_code in _RETRYABLE_HTTP_STATUSES and attempt < attempts - 1:
                delay = backoff_s * (2**attempt)
                logger.warning(
                    "Composio transient HTTP %s on %s %s (attempt %d/%d), retrying in %.1fs",
                    resp.status_code,
                    method,
                    url,
                    attempt + 1,
                    attempts,
                    delay,
                )
                time.sleep(delay)
                continue
            return resp
        except _RETRYABLE_HTTPX_ERRORS as exc:
            last_exc = exc
            if attempt >= attempts - 1:
                raise
            delay = backoff_s * (2**attempt)
            logger.warning(
                "Composio transient transport error (%s) on %s %s (attempt %d/%d), retrying in %.1fs",
                type(exc).__name__,
                method,
                url,
                attempt + 1,
                attempts,
                delay,
            )
            time.sleep(delay)
    if last_exc is not None:
        raise last_exc
    raise RuntimeError("Request failed without response.")


def _mcp_call(
    client: httpx.Client,
    api_key: str,
    tool_name: str,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    r = _request_with_retry(
        client,
        "POST",
        COMPOSIO_CONNECT_MCP_URL,
        headers=_mcp_headers(api_key),
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        },
    )
    _raise_for_composio(r)
    envelope = _parse_mcp_sse_json(r.text)
    if envelope.get("error"):
        err_s = str(envelope["error"])
        if is_credits_error(None, err_s):
            raise ProviderCreditsError("composio", detail=err_s)
        raise RuntimeError(err_s)
    result = envelope.get("result") or {}
    if result.get("isError"):
        content = result.get("content") or []
        msg = content[0].get("text") if content and isinstance(content[0], dict) else str(result)
        if is_credits_error(None, str(msg)):
            raise ProviderCreditsError("composio", detail=str(msg))
        raise RuntimeError(str(msg))
    content = result.get("content") or []
    if content and isinstance(content[0], dict) and isinstance(content[0].get("text"), str):
        raw_text = content[0]["text"]
        try:
            parsed = json.loads(raw_text)
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            return {"raw_text": raw_text}
    return result if isinstance(result, dict) else {}


def _first_str(*values: Any, default: str = "") -> str:
    for val in values:
        if val:
            return str(val)
    return default


def _normalize_toolkit(name: str, cfg: BrainConfig | None = None) -> str:
    raw = re.sub(r"[^a-z0-9]", "", name.strip().lower())
    if raw in _TOOLKIT_ALIASES:
        return _TOOLKIT_ALIASES[raw]
    try:
        from tuikbrain.decision_router import resolve_provider_and_alias

        resolved = resolve_provider_and_alias(cfg or load_config(), name)
        cand = str(resolved.get("provider") or "").strip().lower()
        if cand in _TOOLKIT_ALIASES:
            return _TOOLKIT_ALIASES[cand]
    except Exception as exc:
        logger.debug("Decision router toolkit resolution skipped for %r: %s", name, exc)
    supported = ", ".join(MANAGED_TOOLKITS.keys())
    raise ValueError(f"Unsupported app '{name}'. Supported apps: {supported}.")


def connect_composio_key(api_key: str, *, user_id: str = DEFAULT_COMPOSIO_USER_ID) -> dict[str, Any]:
    key = api_key.strip()
    uid = (user_id or DEFAULT_COMPOSIO_USER_ID).strip()
    if not key:
        raise ValueError("API key cannot be empty.")
    with httpx.Client(timeout=20.0) as client:
        if is_consumer_key(key):
            r = client.post(
                COMPOSIO_CONNECT_MCP_URL,
                headers=_mcp_headers(key),
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "tuikbrain", "version": "0.2.4"},
                    },
                },
            )
            r.raise_for_status()
            mode = "connect_mcp"
        else:
            r = client.get(
                f"{COMPOSIO_API_BASE}/auth_configs",
                headers=_platform_headers(key),
                params={"limit": 1},
            )
            r.raise_for_status()
            mode = "platform_v3"
    path = save_cred("composio", {"api_key": key, "user_id": uid, "mode": mode})
    return {"status": "connected", "provider": "composio", "mode": mode, "user_id": uid, "cred_file": str(path)}


def _get_or_create_managed_auth_config(client: httpx.Client, api_key: str, toolkit_slug: str) -> str:
    r = client.get(
        f"{COMPOSIO_API_BASE}/auth_configs",
        headers=_platform_headers(api_key),
        params={"toolkit_slug": toolkit_slug, "is_composio_managed": "true"},
    )
    _raise_for_composio(r)
    items = r.json().get("items") or []
    for item in items:
        if not item.get("is_disabled") and item.get("id"):
            return str(item["id"])

    label = MANAGED_TOOLKITS.get(toolkit_slug, {}).get("label", toolkit_slug.title())
    cr = client.post(
        f"{COMPOSIO_API_BASE}/auth_configs",
        headers=_platform_headers(api_key),
        json={
            "toolkit": {"slug": toolkit_slug},
            "auth_config": {
                "type": "use_composio_managed_auth",
                "name": f"Tuik Brain {label}",
            },
        },
    )
    _raise_for_composio(cr)
    data = cr.json()
    ac = data.get("auth_config") or {}
    ac_id = ac.get("id") or data.get("id")
    if not ac_id:
        raise RuntimeError(f"Could not initialize sign-in configuration for {label}.")
    return str(ac_id)


def _pick_new_consumer_account_id(accounts: list[dict[str, Any]], existing_ids: set[str]) -> str | None:
    for acc in accounts:
        cand = str(acc.get("id") or "")
        if cand and cand not in existing_ids:
            return cand
    for acc in accounts:
        if str(acc.get("status") or "").upper() != "ACTIVE" and acc.get("id"):
            return str(acc["id"])
    if accounts and accounts[-1].get("id"):
        return str(accounts[-1]["id"])
    return None


def _start_composio_connect_consumer(
    client: httpx.Client,
    *,
    api_key: str,
    slug: str,
    label: str,
    clean_alias: str | None,
    existing_ids: set[str],
) -> tuple[Any, str | None, dict[str, Any]]:
    tk_item: dict[str, Any] = {"name": slug, "action": "add"}
    if clean_alias:
        tk_item["alias"] = clean_alias
    resp = _mcp_call(
        client,
        api_key,
        "COMPOSIO_MANAGE_CONNECTIONS",
        {"toolkits": [tk_item]},
    )
    if resp.get("successful") is False:
        raise RuntimeError(str(resp.get("error") or f"Could not start sign-in for {label}."))
    tk_res = ((resp.get("data") or {}).get("results") or {}).get(slug) or {}
    auth_url = tk_res.get("redirect_url")
    accounts = [a for a in (tk_res.get("accounts") or []) if isinstance(a, dict)]
    acc_id = _pick_new_consumer_account_id(accounts, existing_ids)
    return auth_url, acc_id, {}


def _start_composio_connect_platform(
    client: httpx.Client,
    *,
    api_key: str,
    slug: str,
    callback_url: str | None,
) -> tuple[Any, Any, dict[str, Any]]:
    user_id = get_composio_user_id()
    auth_config_id = _get_or_create_managed_auth_config(client, api_key, slug)
    payload: dict[str, Any] = {
        "auth_config_id": auth_config_id,
        "user_id": user_id,
    }
    if callback_url:
        payload["callback_url"] = callback_url
    r = client.post(
        f"{COMPOSIO_API_BASE}/connected_accounts/link",
        headers=_platform_headers(api_key),
        json=payload,
    )
    _raise_for_composio(r)
    res = r.json()
    return res.get("redirect_url"), res.get("connected_account_id"), {"expires_at": res.get("expires_at")}


def start_composio_connect(
    toolkit_name: str,
    *,
    alias: str | None = None,
    callback_url: str | None = None,
    max_accounts: int = MAX_ACCOUNTS_PER_TOOLKIT,
) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        raise RuntimeError(
            "One-click app sign-in isn't enabled on this assistant yet. "
            "Ask your admin to enable app sign-in, or connect Granola or Fireflies right now."
        )
    slug = _normalize_toolkit(toolkit_name)
    label = MANAGED_TOOLKITS[slug]["label"]
    clean_alias = (alias or "").strip() or None

    existing_accs = list_all_composio_accounts().get(slug) or []
    active_accs = [a for a in existing_accs if a.get("active")]
    if max_accounts > 0 and len(active_accs) >= max_accounts:
        return {
            "status": "limit_reached",
            "provider": slug,
            "label": label,
            "max_accounts": max_accounts,
            "accounts": active_accs,
            "message": (
                f"You already have {len(active_accs)} {label} accounts connected (maximum {max_accounts}). "
                "Disconnect one first before adding another."
            ),
        }
    existing_ids = {str(a.get("id") or "") for a in existing_accs if a.get("id")}

    with httpx.Client(timeout=25.0) as client:
        if is_consumer_key(api_key):
            auth_url, acc_id, extra = _start_composio_connect_consumer(
                client,
                api_key=api_key,
                slug=slug,
                label=label,
                clean_alias=clean_alias,
                existing_ids=existing_ids,
            )
        else:
            auth_url, acc_id, extra = _start_composio_connect_platform(
                client,
                api_key=api_key,
                slug=slug,
                callback_url=callback_url,
            )

    if auth_url:
        try:
            spawn_composio_waiter(slug, account_id=acc_id)
        except Exception as exc:
            logger.debug("Composio waiter spawn skipped for %s: %s", slug, exc)

    result: dict[str, Any] = {
        "status": "awaiting_user_authorization",
        "provider": slug,
        "label": label,
        "alias": clean_alias,
        "auth_url": auth_url,
        "connected_account_id": acc_id,
        **extra,
        "instructions": (
            f"Open the link to connect {label}. Once you approve access, "
            "you can close the tab — I'll ping you here as soon as it's connected."
        ),
    }
    return result


def _clean_display_text(val: Any, *, max_len: int = 120) -> str | None:
    if not isinstance(val, str):
        return None
    s = " ".join(val.split()).strip()
    return s[:max_len] if s else None


def _looks_like_email(val: Any) -> str | None:
    s = _clean_display_text(val, max_len=160)
    if s and "@" in s and " " not in s and "." in s.split("@", 1)[1]:
        return s.lower()
    return None


_IDENTITY_EMAIL_KEYS = (
    "email",
    "user_email",
    "owner_email",
    "emailAddress",
    "mail",
    "userPrincipalName",
    "summary",
)
_MAIL_ACCOUNT_NAME_KEYS = ("displayName", "display_name", "name", "workspace_name", "team_name")
_WORKSPACE_ACCOUNT_NAME_KEYS = ("workspace_name", "team_name", "team", "displayName", "display_name", "summary", "name")


def _collect_identity_candidates(raw: dict[str, Any]) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    ui = raw.get("user_info")
    if isinstance(ui, dict):
        candidates.append(ui)
        for sub_key in ("user", "owner", "profile"):
            sub = ui.get(sub_key)
            if isinstance(sub, dict):
                candidates.append(sub)
    for block_key in ("data", "metadata", "meta"):
        block = raw.get(block_key)
        if isinstance(block, dict):
            candidates.append(block)
    state = raw.get("state")
    if isinstance(state, dict) and isinstance(state.get("val"), dict):
        candidates.append(state["val"])
    return candidates


def _find_self_calendar_email(ui: Any) -> str | None:
    if not isinstance(ui, dict) or not isinstance(ui.get("items"), list):
        return None
    for ev in ui["items"]:
        if not isinstance(ev, dict):
            continue
        for role_key in ("organizer", "creator"):
            party = ev.get(role_key)
            if (
                isinstance(party, dict)
                and party.get("self") is True
                and (email := _looks_like_email(party.get("email")))
            ):
                return email
    return None


def _find_identity_email(candidates: list[dict[str, Any]], ui: Any) -> str | None:
    for src in candidates:
        for k in _IDENTITY_EMAIL_KEYS:
            if email := _looks_like_email(src.get(k)):
                return email
    return _find_self_calendar_email(ui)


def _find_identity_account_name(slug: str, candidates: list[dict[str, Any]], email: str | None) -> str | None:
    name_keys = _MAIL_ACCOUNT_NAME_KEYS if slug in {"gmail", "outlook"} else _WORKSPACE_ACCOUNT_NAME_KEYS
    email_low = email.lower() if email else None
    for src in candidates:
        for k in name_keys:
            cand = _clean_display_text(src.get(k))
            if not cand:
                continue
            cand_low = cand.lower()
            if (email_low and cand_low == email_low) or (slug == "notion" and cand_low == "composio"):
                continue
            return cand
    return None


def _extract_composio_account_identity(slug: str, raw: dict[str, Any]) -> tuple[str | None, str | None]:
    """Safely extract non-secret (email, display/workspace name) from a Composio account record."""
    if not isinstance(raw, dict):
        return None, None
    candidates = _collect_identity_candidates(raw)
    email = _find_identity_email(candidates, raw.get("user_info"))
    account_name = _find_identity_account_name(slug, candidates, email)
    return email, account_name


def _normalize_account_alias(alias: str) -> str:
    clean = " ".join((alias or "").split()).strip()
    if len(clean) > 48:
        clean = clean[:48].strip()
    return clean


def _list_consumer_composio_accounts(client: httpx.Client, api_key: str) -> dict[str, list[dict[str, Any]]]:
    resp = _mcp_call(
        client,
        api_key,
        "COMPOSIO_MANAGE_CONNECTIONS",
        {"toolkits": [{"name": s, "action": "list"} for s in MANAGED_TOOLKITS]},
    )
    results = (resp.get("data") or {}).get("results") or {}
    grouped: dict[str, list[dict[str, Any]]] = {}
    for slug, tk_res in results.items():
        slug_l = str(slug).lower()
        if slug_l not in MANAGED_TOOLKITS or not isinstance(tk_res, dict):
            continue
        for acc in tk_res.get("accounts") or []:
            if not isinstance(acc, dict):
                continue
            status = str(acc.get("status") or "").upper()
            email, account_name = _extract_composio_account_identity(slug_l, acc)
            grouped.setdefault(slug_l, []).append(
                {
                    "id": str(acc.get("id") or ""),
                    "toolkit": slug_l,
                    "alias": str(acc.get("alias") or "").strip() or None,
                    "email": email,
                    "account_name": account_name,
                    "status": status,
                    "active": status == "ACTIVE",
                    "status_reason": None,
                    "updated_at": None,
                }
            )
    return grouped


def _fetch_platform_composio_account_items(client: httpx.Client, api_key: str) -> list[dict[str, Any]]:
    user_id = get_composio_user_id()
    items: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(20):
        params: dict[str, Any] = {"user_ids": user_id, "limit": 100}
        if cursor:
            params["cursor"] = cursor
        r = _request_with_retry(
            client,
            "GET",
            f"{COMPOSIO_API_BASE}/connected_accounts",
            headers=_platform_headers(api_key),
            params=params,
        )
        _raise_for_composio(r)
        payload = r.json()
        page_items = payload.get("items") or []
        items.extend(page_items)
        cursor = payload.get("next_cursor") or payload.get("nextCursor")
        if not cursor or not page_items:
            break
    return items


def _group_platform_composio_accounts(items: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        tk = item.get("toolkit") or {}
        slug = str(tk.get("slug") or "").lower()
        if slug not in MANAGED_TOOLKITS:
            continue
        status = str(item.get("status") or "").upper()
        email, account_name = _extract_composio_account_identity(slug, item)
        grouped.setdefault(slug, []).append(
            {
                "id": str(item.get("id") or ""),
                "toolkit": slug,
                "alias": _first_str(item.get("alias"), item.get("name")).strip() or None,
                "email": email,
                "account_name": account_name,
                "status": status,
                "active": status == "ACTIVE" and not item.get("is_disabled"),
                "status_reason": item.get("status_reason"),
                "updated_at": item.get("updated_at"),
            }
        )
    return grouped


def list_all_composio_accounts() -> dict[str, list[dict[str, Any]]]:
    """Return all connected accounts grouped by whitelisted toolkit slug (supports multiple accounts per app)."""
    api_key = get_composio_api_key()
    if not api_key:
        return {}

    with httpx.Client(timeout=25.0) as client:
        if is_consumer_key(api_key):
            return _list_consumer_composio_accounts(client, api_key)
        items = _fetch_platform_composio_account_items(client, api_key)
    return _group_platform_composio_accounts(items)


def list_composio_accounts() -> dict[str, dict[str, Any]]:
    """Return latest connected account per whitelisted toolkit slug (prefers ACTIVE accounts), plus 'accounts' list."""
    grouped = list_all_composio_accounts()
    by_slug: dict[str, dict[str, Any]] = {}
    for slug, accs in grouped.items():
        best: dict[str, Any] | None = None
        for entry in accs:
            if best is None or (entry["active"] and not best["active"]):
                best = entry
        if best is not None:
            merged = dict(best)
            merged["accounts"] = accs
            merged["active_count"] = sum(1 for a in accs if a.get("active"))
            by_slug[slug] = merged
    return by_slug


def get_active_composio_accounts(toolkit_slug: str) -> list[dict[str, Any]]:
    all_accs = list_all_composio_accounts()
    return [a for a in (all_accs.get(toolkit_slug.lower()) or []) if a.get("active")]


def get_active_composio_account(toolkit_slug: str) -> dict[str, Any] | None:
    accs = get_active_composio_accounts(toolkit_slug)
    return accs[0] if accs else None


def rename_composio_account(toolkit_name: str, account_id: str, alias: str) -> dict[str, Any]:
    """Update the human-friendly label (alias) on an existing Composio connected account."""
    api_key = get_composio_api_key()
    if not api_key:
        raise RuntimeError("Composio is not configured.")
    slug = _normalize_toolkit(toolkit_name)
    acc_id = account_id.strip()
    if not acc_id:
        raise ValueError("account_id is required.")
    clean_alias = _normalize_account_alias(alias)
    if not clean_alias:
        raise ValueError("New label (alias) cannot be empty.")

    existing = next(
        (a for a in (list_all_composio_accounts().get(slug) or []) if str(a.get("id") or "") == acc_id),
        None,
    )
    email = existing.get("email") if existing else None
    account_name = existing.get("account_name") if existing else None

    with httpx.Client(timeout=20.0) as client:
        if is_consumer_key(api_key):
            resp = _mcp_call(
                client,
                api_key,
                "COMPOSIO_MANAGE_CONNECTIONS",
                {
                    "toolkits": [
                        {
                            "name": slug,
                            "action": "rename",
                            "account_id": acc_id,
                            "alias": clean_alias,
                        }
                    ]
                },
            )
            if resp.get("successful") is False:
                raise RuntimeError(str(resp.get("error") or "Failed to rename account label."))
            tk_res = ((resp.get("data") or {}).get("results") or {}).get(slug) or {}
            if isinstance(tk_res, dict) and tk_res.get("error"):
                raise RuntimeError(str(tk_res.get("error")))
            return {
                "status": "renamed",
                "provider": slug,
                "label": MANAGED_TOOLKITS[slug]["label"],
                "account_id": acc_id,
                "alias": clean_alias,
                "email": email,
                "account_name": account_name,
            }

        r = client.patch(
            f"{COMPOSIO_API_BASE}/connected_accounts/{acc_id}",
            headers=_platform_headers(api_key),
            json={"alias": clean_alias},
        )
        _raise_for_composio(r)
    return {
        "status": "renamed",
        "provider": slug,
        "label": MANAGED_TOOLKITS[slug]["label"],
        "account_id": acc_id,
        "alias": clean_alias,
        "email": email,
        "account_name": account_name,
    }


def remove_composio_account(toolkit_name: str, account_id: str) -> dict[str, Any]:
    """Disconnect a specific Composio connected account by ID."""
    api_key = get_composio_api_key()
    if not api_key:
        raise RuntimeError("Composio is not configured.")
    slug = _normalize_toolkit(toolkit_name)
    acc_id = account_id.strip()
    if not acc_id:
        raise ValueError("account_id is required.")
    with httpx.Client(timeout=20.0) as client:
        if is_consumer_key(api_key):
            resp = _mcp_call(
                client,
                api_key,
                "COMPOSIO_MANAGE_CONNECTIONS",
                {"toolkits": [{"name": slug, "action": "remove", "account_id": acc_id}]},
            )
            if resp.get("successful") is False:
                raise RuntimeError(str(resp.get("error") or "Failed to disconnect account."))
            return {"status": "disconnected", "provider": slug, "account_id": acc_id}
        r = client.delete(
            f"{COMPOSIO_API_BASE}/connected_accounts/{acc_id}",
            headers=_platform_headers(api_key),
        )
        _raise_for_composio(r)
    return {"status": "disconnected", "provider": slug, "account_id": acc_id}


def _execute_composio_tool(
    client: httpx.Client,
    *,
    api_key: str,
    tool_slug: str,
    arguments: dict[str, Any],
    account_id: str | None = None,
) -> dict[str, Any]:
    """Execute a Composio tool for a connected account (supports multi-account in ck_ and ak_ modes)."""
    if is_consumer_key(api_key):
        tool_call: dict[str, Any] = {
            "tool_slug": tool_slug,
            "arguments": arguments,
        }
        if account_id:
            tool_call["account"] = account_id
        wrapped = _mcp_call(
            client,
            api_key,
            "COMPOSIO_MULTI_EXECUTE_TOOL",
            {"tools": [tool_call], "sync_response_to_workbench": False},
        )
        if not isinstance(wrapped, dict):
            return {}
        if wrapped.get("successful") is False:
            raise RuntimeError(str(wrapped.get("error") or f"{tool_slug} failed"))
        results = ((wrapped.get("data") or {}).get("results") or [])
        if results and isinstance(results[0], dict):
            resp = results[0].get("response") or {}
            if resp.get("successful") is False:
                raise RuntimeError(str(resp.get("error") or f"{tool_slug} failed"))
            data = resp.get("data")
            return data if isinstance(data, dict) else {}
        return {}

    payload: dict[str, Any] = {
        "user_id": get_composio_user_id(),
        "arguments": arguments,
    }
    if account_id:
        payload["connected_account_id"] = account_id
    r = _request_with_retry(
        client,
        "POST",
        f"{COMPOSIO_API_BASE}/tools/execute/{tool_slug}",
        headers=_platform_headers(api_key),
        json=payload,
    )
    _raise_for_composio(r)
    wrapped = r.json()
    if isinstance(wrapped, dict):
        if wrapped.get("successful") is False:
            raise RuntimeError(str(wrapped.get("error") or f"{tool_slug} failed"))
        data = wrapped.get("data")
        return data if isinstance(data, dict) else wrapped
    return {}


def _build_proxy_parameters(
    query_params: dict[str, Any] | None,
    extra_headers: dict[str, str] | None,
) -> list[dict[str, str]]:
    params_list = [
        {"name": str(k), "value": str(v), "type": "query"}
        for k, v in (query_params or {}).items()
        if v is not None
    ]
    params_list.extend(
        {"name": str(k), "value": str(v), "type": "header"}
        for k, v in (extra_headers or {}).items()
    )
    return params_list


def _unwrap_consumer_proxy_response(wrapped: Any) -> Any:
    if not isinstance(wrapped, dict):
        return wrapped
    if wrapped.get("successful") is False:
        raise RuntimeError(str(wrapped.get("error") or "Upstream request failed"))
    if "data" not in wrapped:
        return wrapped
    inner = wrapped["data"]
    if isinstance(inner, dict):
        if "response_data" in inner:
            return inner["response_data"]
        if "data" in inner and isinstance(inner["data"], (dict, list, str)):
            return inner["data"]
    return inner


def _proxy_request(
    client: httpx.Client,
    *,
    api_key: str,
    toolkit_slug: str,
    endpoint: str,
    method: str = "GET",
    connected_account_id: str | None = None,
    query_params: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
    body: dict[str, Any] | None = None,
) -> Any:
    params_list = _build_proxy_parameters(query_params, extra_headers)

    if is_consumer_key(api_key):
        # Connect MCP COMPOSIO_PROXY_EXECUTE enforces additionalProperties=false and rejects
        # connected_account_id/account; multi-account callers should prefer _execute_composio_tool.
        args: dict[str, Any] = {
            "toolkit_slug": toolkit_slug,
            "endpoint": endpoint,
            "method": method.upper(),
        }
        if params_list:
            args["parameters"] = params_list
        if body is not None:
            args["body"] = body
        return _unwrap_consumer_proxy_response(_mcp_call(client, api_key, "COMPOSIO_PROXY_EXECUTE", args))

    payload: dict[str, Any] = {
        "connected_account_id": connected_account_id or "",
        "user_id": get_composio_user_id(),
        "endpoint": endpoint,
        "method": method.upper(),
    }
    if params_list:
        payload["parameters"] = params_list
    if body is not None:
        payload["body"] = body

    r = _request_with_retry(
        client,
        "POST",
        f"{COMPOSIO_API_BASE}/tools/execute/proxy",
        headers=_platform_headers(api_key),
        json=payload,
    )
    _raise_for_composio(r)
    wrapped = r.json()
    if isinstance(wrapped, dict):
        if wrapped.get("successful") is False:
            raise RuntimeError(str(wrapped.get("error") or "Upstream request failed"))
        if "data" in wrapped:
            return wrapped["data"]
    return wrapped


def _extract_sender_stub(from_header: str) -> list[dict[str, str]]:
    name, addr = parseaddr(from_header or "")
    addr = addr.strip().lower()
    name = name.strip().strip('"')
    if not addr:
        return []
    return [{"name": name, "email": addr}]


def _strip_html_basic(html_text: str) -> str:
    txt = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", html_text, flags=re.I | re.S)
    txt = re.sub(r"<br\s*/?>", "\n", txt, flags=re.I)
    txt = re.sub(r"</p>", "\n\n", txt, flags=re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = re.sub(r"[ \t]+", " ", txt)
    txt = re.sub(r"\n{3,}", "\n\n", txt)
    return txt.strip()


_DEFAULT_PROTECTED_SECTIONS = ("Assessment", "Private Notes", "Manual Notes", "Relationships")


def _protected_section_names(cfg: BrainConfig) -> list[str]:
    from tuikbrain.enrich import load_enrichment_config

    try:
        ecfg = load_enrichment_config(cfg)
        configured = [str(s).strip() for s in (ecfg.get("protected_sections") or []) if str(s).strip()]
    except Exception:
        configured = []
    seen_lower: set[str] = set()
    ordered: list[str] = []
    for name in [*configured, *_DEFAULT_PROTECTED_SECTIONS]:
        low = name.lower()
        if low not in seen_lower:
            seen_lower.add(low)
            ordered.append(name)
    return ordered


def _write_entity_note_preserving_protected(
    cfg: BrainConfig,
    rel_dir: str,
    stem: str,
    fm: dict[str, Any],
    body: str,
    *,
    reason: str = "connector_sync",
) -> Path | None:
    """Write/update a person or company note while preserving protected sections and snapshotting edits."""
    from tuikbrain.enrich import _split_protected_sections
    from tuikbrain.search import snapshot_page_version

    vault_root = cfg.vault_path.resolve()
    dest = (vault_root / rel_dir / f"{stem}.md").resolve()
    merged_fm: dict[str, Any] = dict(fm)
    final_body = body

    if dest.exists() and dest.is_relative_to(vault_root):
        try:
            old_raw = dest.read_text(encoding="utf-8", errors="replace")
        except OSError:
            old_raw = ""
        if old_raw:
            old_fm, old_body = parse_markdown(old_raw)
            merged_fm = dict(old_fm)
            for k, v in fm.items():
                if v not in (None, "", []) or k not in merged_fm:
                    merged_fm[k] = v
            protected_names = _protected_section_names(cfg)
            _, preserved = _split_protected_sections(old_body, protected_names)
            if preserved:
                _, already_in_new = _split_protected_sections(final_body, protected_names)
                extra_blocks = [
                    preserved[pname]
                    for pname in protected_names
                    if pname in preserved and pname not in already_in_new
                ]
                if extra_blocks:
                    final_body = final_body.rstrip() + "\n\n" + "\n\n".join(extra_blocks) + "\n"

            candidate_raw = serialize_markdown(merged_fm, final_body)
            if candidate_raw != old_raw and cfg.db_url:
                try:
                    snapshot_page_version(
                        cfg,
                        slug=f"{rel_dir}/{stem}",
                        title=str(old_fm.get("title") or fm.get("title") or stem),
                        page_type=str(old_fm.get("type") or fm.get("type") or "note"),
                        raw_markdown=old_raw,
                        reason=reason,
                    )
                except Exception as exc:
                    logger.debug("Pre-sync snapshot skipped for %s/%s: %s", rel_dir, stem, exc)

    return write_vault_note(cfg.vault_path, rel_dir, stem, merged_fm, final_body, cfg=cfg)


# ---------------------------------------------------------------------------
# 1. Gmail
# ---------------------------------------------------------------------------
def _fetch_composio_gmail_messages(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    query: str,
    cfg: BrainConfig | None = None,
) -> list[dict[str, Any]]:
    if is_consumer_key(api_key):
        data = _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug="GMAIL_FETCH_EMAILS",
            arguments={"query": query, "max_results": 25, "include_payload": True, "verbose": True},
            account_id=acc_id,
        )
        return [
            m
            for m in ((data.get("messages") if isinstance(data, dict) else None) or [])
            if isinstance(m, dict)
        ]

    data = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="gmail",
        connected_account_id=acc_id,
        endpoint="https://gmail.googleapis.com/gmail/v1/users/me/messages",
        method="GET",
        query_params={"q": query, "maxResults": 25},
    )
    if not isinstance(data, dict):
        return []
    messages_raw: list[dict[str, Any]] = []
    for m in data.get("messages") or []:
        mid = str(m.get("id") or "")
        if not mid:
            continue
        if cfg is not None and should_skip_ingested(cfg, source="gmail", external_id=mid):
            continue
        msg = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="gmail",
            connected_account_id=acc_id,
            endpoint=f"https://gmail.googleapis.com/gmail/v1/users/me/messages/{mid}",
            method="GET",
            query_params={"format": "full"},
        )
        if isinstance(msg, dict):
            messages_raw.append(msg)
    return messages_raw


def _maybe_fetch_full_gmail_message(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    mid: str,
    msg: dict[str, Any],
) -> dict[str, Any]:
    payload = msg.get("payload") or {}
    if payload or not is_consumer_key(api_key) or msg.get("subject") or msg.get("messageText"):
        return msg
    try:
        full = _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug="GMAIL_FETCH_MESSAGE_BY_MESSAGE_ID",
            arguments={"message_id": mid},
            account_id=acc_id,
        )
        if isinstance(full, dict) and full:
            return full
    except Exception as exc:
        logger.debug("Gmail message full-fetch failed for %s: %s", mid, exc)
    return msg


def _connected_self_emails() -> set[str]:
    """Return lowercase email addresses belonging to the user's connected accounts."""
    emails: set[str] = set()
    try:
        for accs in list_all_composio_accounts().values():
            for acc in accs:
                em = str(acc.get("email") or "").strip().lower()
                if em and "@" in em:
                    emails.add(em)
    except Exception:
        pass
    return emails


def _extract_gmail_message_fields(msg: dict[str, Any]) -> tuple[str, str, str, str, str, dict[str, str], list[str]]:
    payload = msg.get("payload") or {}
    hdrs = {
        str(h.get("name", "")).lower(): str(h.get("value", ""))
        for h in (payload.get("headers") or [])
        if isinstance(h, dict)
    }
    subject = _first_str(hdrs.get("subject"), msg.get("subject"), default="(No Subject)").strip()
    sender = _first_str(hdrs.get("from"), msg.get("sender")).strip()
    to = _first_str(hdrs.get("to"), msg.get("to")).strip()
    date_hdr = _first_str(hdrs.get("date"), msg.get("messageTimestamp")).strip()
    body = _first_str(_decode_gmail_body(payload), msg.get("messageText"), msg.get("snippet"))
    label_ids = [str(x) for x in (msg.get("labelIds") or msg.get("labels") or []) if x]
    return subject, sender, to, date_hdr, body, hdrs, label_ids


def _write_gmail_message_note(
    cfg: BrainConfig,
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    account_alias: str | None,
    msg: dict[str, Any],
    self_emails: set[str] | None = None,
) -> tuple[bool, int]:
    mid = _first_str(msg.get("id"), msg.get("messageId"))
    if not mid or should_skip_ingested(cfg, source="gmail", external_id=mid):
        return False, 0
    msg = _maybe_fetch_full_gmail_message(client, api_key=api_key, acc_id=acc_id, mid=mid, msg=msg)
    subject, sender, to, date_hdr, body, hdrs, label_ids = _extract_gmail_message_fields(msg)
    sender_stubs = _extract_sender_stub(sender)
    sender_name = str(sender_stubs[0].get("name") or "") if sender_stubs else ""
    sender_email = str(sender_stubs[0].get("email") or "") if sender_stubs else ""
    is_auto, auto_reason = is_automated_email_message(
        headers=hdrs,
        label_ids=label_ids,
        subject=subject,
        body=body,
        sender_name=sender_name,
        sender_email=sender_email,
        self_emails=self_emails,
        cfg=cfg,
    )
    stem = slugify(f"email-{subject[:48]}-{mid[:8]}")
    fm: dict[str, Any] = {
        "type": "note",
        "title": f"Email: {subject}",
        "source": "gmail",
        "account_id": acc_id,
        "from": sender,
        "to": to,
        "date": date_hdr,
        "external_id": mid,
    }
    if is_auto:
        fm["automated_email"] = True
        fm["automated_reason"] = auto_reason
    alias_clean = (account_alias or "").strip()
    if alias_clean:
        fm["account_alias"] = alias_clean
    acc_line = f"- **Account:** {alias_clean}\n" if alias_clean else ""
    md = f"# {subject}\n\n{acc_line}- **From:** {sender}\n- **To:** {to}\n- **Date:** {date_hdr}\n\n{body}\n"
    written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, md, cfg=cfg)
    mark_ingested(cfg, source="gmail", external_id=mid, page_slug=f"notes/{stem}")
    if written_path is None:
        return False, 0
    if is_auto:
        return True, 0
    stubs = ensure_attendee_person_stubs(
        cfg.vault_path,
        sender_stubs,
        source="gmail",
        self_emails=self_emails,
        cfg=cfg,
    )
    return True, stubs


def ingest_composio_gmail(
    cfg: BrainConfig,
    *,
    account_id: str | None = None,
    account_alias: str | None = None,
) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("gmail") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Gmail not connected", "written": 0}

    with ingest_session(cfg):
        cursor_key = f"composio:gmail:{acc_id}"
        _, last_sync = get_cursor(cfg, cursor_key)
        if last_sync is None:
            _, last_sync = get_cursor(cfg, "composio:gmail")
        days = 14 if last_sync is None else max(1, int((datetime.now(UTC) - last_sync).days) + 2)
        q = f"newer_than:{days}d -category:promotions -category:social"
        self_emails = _connected_self_emails()

        written = 0
        person_stubs = 0
        with httpx.Client(timeout=30.0) as client:
            for msg in _fetch_composio_gmail_messages(client, api_key=api_key, acc_id=acc_id, query=q, cfg=cfg):
                wrote, stubs = _write_gmail_message_note(
                    cfg,
                    client,
                    api_key=api_key,
                    acc_id=acc_id,
                    account_alias=account_alias,
                    msg=msg,
                    self_emails=self_emails,
                )
                if wrote:
                    person_stubs += stubs
                    written += 1

        set_cursor(cfg, cursor_key, {"count": written, "person_stubs": person_stubs})
        return {"status": "ok", "written": written, "person_stubs": person_stubs, "account_id": acc_id}


# ---------------------------------------------------------------------------
# 2. Google Calendar (+ Pre-Meeting Cheat Sheet window fetcher)
# ---------------------------------------------------------------------------
def _fetch_google_calendar_window_via_composio(
    *,
    api_key: str,
    account_id: str,
    start_utc: datetime,
    end_utc: datetime,
) -> list[dict[str, Any]]:
    with httpx.Client(timeout=25.0) as client:
        if is_consumer_key(api_key):
            data = _execute_composio_tool(
                client,
                api_key=api_key,
                tool_slug="GOOGLECALENDAR_EVENTS_LIST",
                arguments={
                    "calendarId": "primary",
                    "timeMin": start_utc.isoformat(),
                    "timeMax": end_utc.isoformat(),
                    "maxResults": 30,
                    "singleEvents": True,
                    "orderBy": "startTime",
                },
                account_id=account_id,
            )
        else:
            data = _proxy_request(
                client,
                api_key=api_key,
                toolkit_slug="googlecalendar",
                connected_account_id=account_id,
                endpoint="https://www.googleapis.com/calendar/v3/calendars/primary/events",
                method="GET",
                query_params={
                    "timeMin": start_utc.isoformat(),
                    "timeMax": end_utc.isoformat(),
                    "maxResults": 30,
                    "singleEvents": "true",
                    "orderBy": "startTime",
                },
            )
        if not isinstance(data, dict):
            return []
        return parse_google_calendar_events(data.get("items") or [])


def _parse_outlook_attendees(raw_attendees: Any) -> list[dict[str, str]]:
    att_objs: list[dict[str, str]] = []
    for a in raw_attendees or []:
        if str((a.get("status") or {}).get("response") or "").lower() == "declined":
            continue
        ea = a.get("emailAddress") or {}
        email = str(ea.get("address") or "").strip().lower()
        name = str(ea.get("name") or "").strip()
        if name or email:
            att_objs.append({"name": name or email, "email": email})
    return att_objs


def _parse_outlook_calendar_event(ev: dict[str, Any]) -> dict[str, Any] | None:
    if ev.get("isCancelled"):
        return None
    start_raw = str((ev.get("start") or {}).get("dateTime") or "")
    if not start_raw:
        return None
    try:
        sdt = datetime.fromisoformat(start_raw.replace("Z", "+00:00"))
        sdt = sdt.replace(tzinfo=UTC) if sdt.tzinfo is None else sdt.astimezone(UTC)
    except (ValueError, TypeError, OverflowError) as exc:
        logger.debug("Skipping Outlook event with unparseable start %r: %s", start_raw, exc)
        return None
    loc = (ev.get("location") or {}).get("displayName") or ev.get("onlineMeetingUrl") or ""
    return {
        "uid": str(ev.get("id") or ""),
        "summary": str(ev.get("subject") or "Calendar Event").strip(),
        "start_dt": sdt,
        "start_iso": sdt.isoformat(),
        "all_day": bool(ev.get("isAllDay")),
        "attendees": _parse_outlook_attendees(ev.get("attendees")),
        "description": str(ev.get("bodyPreview") or "").strip(),
        "location": str(loc).strip(),
        "updated": str(ev.get("lastModifiedDateTime") or "").strip(),
    }


def _fetch_outlook_calendar_window_via_composio(
    *,
    api_key: str,
    account_id: str,
    start_utc: datetime,
    end_utc: datetime,
) -> list[dict[str, Any]]:
    with httpx.Client(timeout=25.0) as client:
        if is_consumer_key(api_key):
            data = _execute_composio_tool(
                client,
                api_key=api_key,
                tool_slug="OUTLOOK_GET_CALENDAR_VIEW",
                arguments={
                    "start_datetime": start_utc.isoformat(),
                    "end_datetime": end_utc.isoformat(),
                    "top": 30,
                    "orderby": "start/dateTime asc",
                    "timezone": "UTC",
                    "select": [
                        "id",
                        "subject",
                        "start",
                        "end",
                        "isAllDay",
                        "isCancelled",
                        "attendees",
                        "bodyPreview",
                        "location",
                        "onlineMeetingUrl",
                    ],
                },
                account_id=account_id,
            )
        else:
            data = _proxy_request(
                client,
                api_key=api_key,
                toolkit_slug="outlook",
                connected_account_id=account_id,
                endpoint="https://graph.microsoft.com/v1.0/me/calendarView",
                method="GET",
                query_params={
                    "startDateTime": start_utc.isoformat(),
                    "endDateTime": end_utc.isoformat(),
                    "$top": 30,
                    "$orderby": "start/dateTime",
                    "$select": (
                        "id,subject,start,end,isAllDay,isCancelled,attendees,"
                        "bodyPreview,location,onlineMeetingUrl"
                    ),
                },
                extra_headers={"Prefer": 'outlook.timezone="UTC"'},
            )
        if not isinstance(data, dict):
            return []
        return [
            parsed
            for ev in (data.get("value") or [])
            if (parsed := _parse_outlook_calendar_event(ev)) is not None
        ]


def fetch_composio_calendar_window(
    *,
    start_utc: datetime,
    end_utc: datetime,
    account_id: str | None = None,
) -> list[dict[str, Any]]:
    """Fetch upcoming calendar events across all active Composio calendar accounts (Google Calendar + Outlook)."""
    api_key = get_composio_api_key()
    if not api_key:
        return []
    events: list[dict[str, Any]] = []
    if account_id:
        return _fetch_google_calendar_window_via_composio(
            api_key=api_key, account_id=account_id, start_utc=start_utc, end_utc=end_utc
        )
    all_accounts = list_all_composio_accounts()
    seen: set[tuple[str, str]] = set()

    def _extend_dedup(items: list[dict[str, Any]]) -> None:
        for ev in items:
            key = (str(ev.get("uid") or ev.get("summary") or ""), str(ev.get("start_iso") or ""))
            if key not in seen:
                seen.add(key)
                events.append(ev)

    for gcal in all_accounts.get("googlecalendar") or []:
        if gcal.get("active") and gcal.get("id"):
            try:
                _extend_dedup(
                    _fetch_google_calendar_window_via_composio(
                        api_key=api_key, account_id=gcal["id"], start_utc=start_utc, end_utc=end_utc
                    )
                )
            except Exception as exc:
                logger.warning("Google Calendar window fetch failed for %s: %s", gcal["id"], exc)
    for outlook in all_accounts.get("outlook") or []:
        if outlook.get("active") and outlook.get("id"):
            try:
                _extend_dedup(
                    _fetch_outlook_calendar_window_via_composio(
                        api_key=api_key, account_id=outlook["id"], start_utc=start_utc, end_utc=end_utc
                    )
                )
            except Exception as exc:
                logger.warning("Outlook Calendar window fetch failed for %s: %s", outlook["id"], exc)
    return events


def _write_one_calendar_event_note(
    cfg: BrainConfig,
    ev: dict[str, Any],
    *,
    source: str,
    ing_source: str,
    acc_id: str,
    alias_clean: str,
    acc_line: str,
    stem_prefix: str,
) -> tuple[bool, int]:
    ev_id = str(ev.get("uid") or "")
    summary = str(ev.get("summary") or "Calendar Event").strip()
    start = str(ev.get("start_iso") or "")
    atts: list[dict[str, str]] = ev.get("attendees") or []
    attendees = [a["name"] for a in atts if a.get("name")]
    attendee_emails = [a["email"] for a in atts if a.get("email")]
    desc = str(ev.get("description") or "").strip()
    id_tail = ev_id[-8:] if stem_prefix else ev_id[:8]
    stem = slugify(f"{stem_prefix}{start[:10]}-{summary[:44]}-{id_tail}")
    ev_ext = f"{ev_id}|{start}" if start else ev_id
    ev_fp = stable_content_fingerprint(
        [summary, start, attendee_emails, desc, ev.get("updated") or "", alias_clean]
    )
    if ev_ext and (
        should_skip_ingested(
            cfg,
            source=ing_source,
            external_id=ev_ext,
            content_fingerprint=ev_fp,
            expected_rel_path=f"meetings/{stem}.md",
        )
        or (
            ev_id
            and is_suppressed_item(
                cfg.vault_path,
                rel_slug=f"meetings/{stem}",
                source=source,
                external_id=ev_id,
                cfg=cfg,
            )
        )
    ):
        return False, 0
    fm: dict[str, Any] = {
        "type": "meeting",
        "title": summary,
        "source": source,
        "account_id": acc_id,
        "date": start,
        "attendees": attendees,
        "attendee_emails": attendee_emails,
        "external_id": ev_id,
    }
    if alias_clean:
        fm["account_alias"] = alias_clean
    body = (
        f"# {summary}\n\n"
        f"{acc_line}"
        f"- **When:** {start}\n"
        f"- **Attendees:** {', '.join(attendees)}\n\n"
        f"{desc}\n"
    )
    written_path = write_vault_note(cfg.vault_path, "meetings", stem, fm, body, cfg=cfg)
    if ev_ext:
        mark_ingested(
            cfg,
            source=ing_source,
            external_id=ev_ext,
            page_slug=f"meetings/{stem}",
            content_fingerprint=ev_fp,
        )
    if written_path is None:
        return False, 0
    stubs = ensure_attendee_person_stubs(
        cfg.vault_path, atts, source=source, self_emails=_connected_self_emails(), cfg=cfg
    )
    return True, stubs


def _write_calendar_event_notes(
    cfg: BrainConfig,
    events: list[dict[str, Any]],
    *,
    source: str,
    acc_id: str,
    account_alias: str | None,
    stem_prefix: str = "",
) -> tuple[int, int]:
    written = 0
    person_stubs = 0
    alias_clean = (account_alias or "").strip()
    acc_line = f"- **Calendar:** {alias_clean}\n" if alias_clean else ""
    ing_source = "outlook_cal" if source == "outlook" else source
    for ev in events:
        did_write, stubs = _write_one_calendar_event_note(
            cfg,
            ev,
            source=source,
            ing_source=ing_source,
            acc_id=acc_id,
            alias_clean=alias_clean,
            acc_line=acc_line,
            stem_prefix=stem_prefix,
        )
        if did_write:
            written += 1
            person_stubs += stubs
    return written, person_stubs


def ingest_composio_calendar(
    cfg: BrainConfig,
    *,
    account_id: str | None = None,
    account_alias: str | None = None,
) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("googlecalendar") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Google Calendar not connected", "written": 0}

    with ingest_session(cfg):
        cursor_key = f"composio:googlecalendar:{acc_id}"
        _, last_sync = get_cursor(cfg, cursor_key)
        if last_sync is None:
            _, last_sync = get_cursor(cfg, "composio:googlecalendar")
        now = datetime.now(UTC)
        since = last_sync or (now - timedelta(days=14))
        until = now + timedelta(days=14)
        events = _fetch_google_calendar_window_via_composio(
            api_key=api_key, account_id=acc_id, start_utc=since, end_utc=until
        )
        written, person_stubs = _write_calendar_event_notes(
            cfg, events, source="googlecalendar", acc_id=acc_id, account_alias=account_alias
        )
        set_cursor(cfg, cursor_key, {"since": since.isoformat(), "count": written, "person_stubs": person_stubs})
        return {"status": "ok", "written": written, "person_stubs": person_stubs, "account_id": acc_id}


# ---------------------------------------------------------------------------
# 3. Outlook / Microsoft 365 (Mail + Calendar + Contacts)
# ---------------------------------------------------------------------------
def _fetch_outlook_messages(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
) -> list[dict[str, Any]]:
    if is_consumer_key(api_key):
        mail_data = _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug="OUTLOOK_LIST_MESSAGES",
            arguments={
                "top": 25,
                "orderby": ["receivedDateTime desc"],
                "select": ["id", "subject", "from", "toRecipients", "receivedDateTime", "bodyPreview", "body"],
            },
            account_id=acc_id,
        )
    else:
        mail_data = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="outlook",
            connected_account_id=acc_id,
            endpoint="https://graph.microsoft.com/v1.0/me/messages",
            method="GET",
            query_params={
                "$top": 25,
                "$orderby": "receivedDateTime desc",
                "$select": "id,subject,from,toRecipients,receivedDateTime,bodyPreview,body",
            },
        )
    if not isinstance(mail_data, dict):
        return []
    return list(mail_data.get("value") or [])


def _extract_outlook_message_fields(msg: dict[str, Any]) -> tuple[str, str, str, list[str], str, str]:
    from_ea = (msg.get("from") or {}).get("emailAddress") or {}
    sender_name = str(from_ea.get("name") or "").strip()
    sender_email = str(from_ea.get("address") or "").strip().lower()
    sender_disp = f"{sender_name} <{sender_email}>" if sender_name and sender_email else sender_email or sender_name
    to_list = [
        str((r.get("emailAddress") or {}).get("address") or "")
        for r in (msg.get("toRecipients") or [])
        if isinstance(r, dict)
    ]
    received = str(msg.get("receivedDateTime") or "")
    body_obj = msg.get("body") or {}
    raw_body = _first_str(body_obj.get("content"), msg.get("bodyPreview"))
    is_html = str(body_obj.get("contentType") or "").lower() == "html"
    body_txt = _strip_html_basic(raw_body) if is_html else raw_body
    return sender_name, sender_email, sender_disp, to_list, received, body_txt


def _write_outlook_message_note(
    cfg: BrainConfig,
    *,
    acc_id: str,
    alias_clean: str,
    acc_line: str,
    msg: dict[str, Any],
) -> tuple[bool, int]:
    mid = str(msg.get("id") or "")
    if not mid:
        return False, 0
    subject = str(msg.get("subject") or "(No Subject)").strip()
    stem = slugify(f"outlook-{subject[:46]}-{mid[-8:]}")
    if should_skip_ingested(
        cfg,
        source="outlook_mail",
        external_id=mid,
        expected_rel_path=f"notes/{stem}.md",
    ) or is_suppressed_item(
        cfg.vault_path,
        rel_slug=f"notes/{stem}",
        source="outlook",
        external_id=mid,
        cfg=cfg,
    ):
        return False, 0
    sender_name, sender_email, sender_disp, to_list, received, body_txt = _extract_outlook_message_fields(msg)
    self_emails = _connected_self_emails()
    is_auto, auto_reason = is_automated_email_message(
        subject=subject,
        body=body_txt,
        sender_name=sender_name,
        sender_email=sender_email,
        self_emails=self_emails,
        cfg=cfg,
    )
    fm: dict[str, Any] = {
        "type": "note",
        "title": f"Email: {subject}",
        "source": "outlook",
        "account_id": acc_id,
        "from": sender_disp,
        "to": ", ".join(t for t in to_list if t),
        "date": received,
        "external_id": mid,
    }
    if is_auto:
        fm["automated_email"] = True
        fm["automated_reason"] = auto_reason
    if alias_clean:
        fm["account_alias"] = alias_clean
    md = f"# {subject}\n\n{acc_line}- **From:** {sender_disp}\n- **Date:** {received}\n\n{body_txt[:12000]}\n"
    written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, md, cfg=cfg)
    mark_ingested(cfg, source="outlook_mail", external_id=mid, page_slug=f"notes/{stem}")
    if written_path is None:
        return False, 0
    if is_auto or not sender_email:
        return True, 0
    stubs = ensure_attendee_person_stubs(
        cfg.vault_path,
        [{"name": sender_name, "email": sender_email}],
        source="outlook",
        self_emails=self_emails,
        cfg=cfg,
    )
    return True, stubs


def _sync_outlook_mail(
    cfg: BrainConfig,
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    account_alias: str | None,
) -> tuple[int, int]:
    mail_written = 0
    person_stubs = 0
    messages = _fetch_outlook_messages(client, api_key=api_key, acc_id=acc_id)
    alias_clean = (account_alias or "").strip()
    acc_line = f"- **Account:** {alias_clean}\n" if alias_clean else ""
    for msg in messages:
        wrote, stubs = _write_outlook_message_note(
            cfg, acc_id=acc_id, alias_clean=alias_clean, acc_line=acc_line, msg=msg
        )
        if wrote:
            person_stubs += stubs
            mail_written += 1
    return mail_written, person_stubs


def _fetch_outlook_contacts(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
) -> list[dict[str, Any]]:
    if is_consumer_key(api_key):
        cdata = _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug="OUTLOOK_LIST_CONTACTS",
            arguments={
                "top": 100,
                "select": ["id", "displayName", "emailAddresses", "companyName", "jobTitle", "mobilePhone"],
            },
            account_id=acc_id,
        )
    else:
        cdata = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="outlook",
            connected_account_id=acc_id,
            endpoint="https://graph.microsoft.com/v1.0/me/contacts",
            method="GET",
            query_params={"$top": 100, "$select": "id,displayName,emailAddresses,companyName,jobTitle,mobilePhone"},
        )
    if not isinstance(cdata, dict):
        return []
    return list(cdata.get("value") or [])


def _extract_outlook_contact_fields(contact: dict[str, Any]) -> tuple[str, str, str, str, str, str]:
    cid = str(contact.get("id") or "").strip()
    name = str(contact.get("displayName") or "").strip()
    emails = [
        str(e.get("address") or "").strip().lower()
        for e in (contact.get("emailAddresses") or [])
        if isinstance(e, dict)
    ]
    email = next((e for e in emails if e), "")
    company = str(contact.get("companyName") or "").strip()
    role = str(contact.get("jobTitle") or "").strip()
    phone = str(contact.get("mobilePhone") or "").strip()
    return cid, name, email, company, role, phone


def _write_outlook_contact_note(
    cfg: BrainConfig,
    *,
    acc_id: str,
    contact: dict[str, Any],
) -> bool:
    cid, name, email, company, role, phone = _extract_outlook_contact_fields(contact)
    if not name and not email:
        return False
    stem = slugify(name or email.split("@")[0])
    ext_key = cid or email
    fp = stable_content_fingerprint([name, email, company, role, phone])
    if ext_key and should_skip_ingested(
        cfg,
        source="outlook_contact",
        external_id=ext_key,
        content_fingerprint=fp,
        expected_rel_path=f"people/{stem}.md",
    ):
        return False
    fm: dict[str, Any] = {
        "type": "person",
        "title": name or email,
        "source": "outlook",
        "account_id": acc_id,
        "email": email,
        "company": company,
        "role": role,
        "phone": phone,
    }
    if cid:
        fm["external_id"] = cid
    lines = [f"# {name or email}", ""]
    if role or company:
        lines.append(f"- **Role:** {role}" + (f" at [[{company}]]" if company else ""))
    if email:
        lines.append(f"- **Email:** {email}")
    if phone:
        lines.append(f"- **Phone:** {phone}")
    written_path = _write_entity_note_preserving_protected(
        cfg,
        "people",
        stem,
        fm,
        "\n".join(lines) + "\n",
        reason="sync:outlook_contact",
    )
    if ext_key:
        mark_ingested(
            cfg,
            source="outlook_contact",
            external_id=ext_key,
            page_slug=f"people/{stem}",
            content_fingerprint=fp,
        )
    return written_path is not None


def _sync_outlook_contacts(
    cfg: BrainConfig,
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
) -> int:
    contacts = _fetch_outlook_contacts(client, api_key=api_key, acc_id=acc_id)
    return sum(1 for c in contacts if _write_outlook_contact_note(cfg, acc_id=acc_id, contact=c))


def ingest_composio_outlook(
    cfg: BrainConfig,
    *,
    account_id: str | None = None,
    account_alias: str | None = None,
) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("outlook") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Outlook not connected", "written": 0}

    with ingest_session(cfg):
        cursor_key = f"composio:outlook:{acc_id}"
        now = datetime.now(UTC)
        _, last_sync = get_cursor(cfg, cursor_key)
        if last_sync is None:
            _, last_sync = get_cursor(cfg, "composio:outlook")
        since = last_sync or (now - timedelta(days=14))
        until = now + timedelta(days=14)

        mail_written = 0
        mail_stubs = 0
        cal_written = 0
        cal_stubs = 0
        contacts_written = 0
        errors: list[str] = []
        succeeded_parts = 0

        with httpx.Client(timeout=30.0) as client:
            try:
                mail_written, mail_stubs = _sync_outlook_mail(
                    cfg, client, api_key=api_key, acc_id=acc_id, account_alias=account_alias
                )
                succeeded_parts += 1
            except ProviderCreditsError:
                raise
            except Exception as exc:
                logger.warning("Outlook mail sync failed for %s: %s", acc_id, exc)
                errors.append(f"mail: {exc}")

            try:
                events = _fetch_outlook_calendar_window_via_composio(
                    api_key=api_key, account_id=acc_id, start_utc=since, end_utc=until
                )
                cal_written, cal_stubs = _write_calendar_event_notes(
                    cfg, events, source="outlook", acc_id=acc_id, account_alias=account_alias, stem_prefix="outlook-"
                )
                succeeded_parts += 1
            except ProviderCreditsError:
                raise
            except Exception as exc:
                logger.warning("Outlook calendar sync failed for %s: %s", acc_id, exc)
                errors.append(f"calendar: {exc}")

            try:
                contacts_written = _sync_outlook_contacts(cfg, client, api_key=api_key, acc_id=acc_id)
                succeeded_parts += 1
            except ProviderCreditsError:
                raise
            except Exception as exc:
                logger.warning("Outlook contacts sync failed for %s: %s", acc_id, exc)
                errors.append(f"contacts: {exc}")

        person_stubs = mail_stubs + cal_stubs
        total = mail_written + cal_written + contacts_written
        if not errors:
            status = "ok"
        elif succeeded_parts == 0:
            status = "error"
        else:
            status = "partial_error"

        if status != "error":
            set_cursor(
                cfg,
                cursor_key,
                {
                    "mail": mail_written,
                    "calendar": cal_written,
                    "contacts": contacts_written,
                    "person_stubs": person_stubs,
                },
            )
        res: dict[str, Any] = {
            "status": status,
            "written": total,
            "mail": mail_written,
            "calendar": cal_written,
            "contacts": contacts_written,
            "person_stubs": person_stubs,
            "account_id": acc_id,
        }
        if errors:
            res["error"] = "; ".join(errors)
            res["errors"] = errors
        return res


# ---------------------------------------------------------------------------
# 4. Notion
# ---------------------------------------------------------------------------
def _fetch_notion_pages(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    limit: int,
) -> list[dict[str, Any]]:
    if is_consumer_key(api_key):
        data = _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug="NOTION_SEARCH_NOTION_PAGE",
            arguments={
                "filter_value": "page",
                "timestamp": "last_edited_time",
                "direction": "descending",
                "page_size": min(limit, 50),
            },
            account_id=acc_id,
        )
    else:
        data = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="notion",
            connected_account_id=acc_id,
            endpoint="https://api.notion.com/v1/search",
            method="POST",
            extra_headers={"Notion-Version": "2022-06-28"},
            body={
                "filter": {"property": "object", "value": "page"},
                "sort": {"direction": "descending", "timestamp": "last_edited_time"},
                "page_size": min(limit, 50),
            },
        )
    if not isinstance(data, dict):
        return []
    return [p for p in (data.get("results") or []) if isinstance(p, dict)]


def _fetch_notion_blocks(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    page_id: str,
) -> list[dict[str, Any]]:
    if is_consumer_key(api_key):
        blocks_data = _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug="NOTION_FETCH_BLOCK_CONTENTS",
            arguments={"block_id": page_id, "page_size": 100},
            account_id=acc_id,
        )
    else:
        blocks_data = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="notion",
            connected_account_id=acc_id,
            endpoint=f"https://api.notion.com/v1/blocks/{page_id}/children",
            method="GET",
            extra_headers={"Notion-Version": "2022-06-28"},
            query_params={"page_size": 100},
        )
    if not isinstance(blocks_data, dict):
        return []
    raw = blocks_data.get("results") or (blocks_data.get("block_child_data") or {}).get("results") or []
    return [b for b in raw if isinstance(b, dict)]


def ingest_composio_notion(cfg: BrainConfig, *, account_id: str | None = None, limit: int = 20) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("notion") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Notion not connected", "written": 0}

    with ingest_session(cfg):
        written = 0
        with httpx.Client(timeout=30.0) as client:
            for page in _fetch_notion_pages(client, api_key=api_key, acc_id=acc_id, limit=limit):
                pid = str(page.get("id") or "")
                if not pid:
                    continue
                title = _extract_page_title(page)
                edited = str(page.get("last_edited_time") or "")
                url = str(page.get("url") or "")
                stem = slugify(f"notion-{title[:50]}-{pid.replace('-', '')[:8]}")
                if should_skip_ingested(
                    cfg,
                    source="notion",
                    external_id=pid,
                    remote_updated_at=edited,
                    expected_rel_path=f"notes/{stem}.md",
                ):
                    continue
                blocks = _fetch_notion_blocks(client, api_key=api_key, acc_id=acc_id, page_id=pid)
                body_md = _render_blocks(blocks)
                fm = {
                    "type": "note",
                    "title": title,
                    "source": "notion",
                    "url": url,
                    "updated_at": edited,
                    "external_id": pid,
                }
                content = f"# {title}\n\n{body_md}\n"
                written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, content, cfg=cfg)
                mark_ingested(
                    cfg,
                    source="notion",
                    external_id=pid,
                    page_slug=f"notes/{stem}",
                    remote_updated_at=edited,
                )
                if written_path is not None:
                    written += 1

        set_cursor(cfg, "composio:notion", {"count": written})
        return {"status": "ok", "written": written}


# ---------------------------------------------------------------------------
# 5. Google Drive (Google Docs + Markdown/Plain-Text files)
# ---------------------------------------------------------------------------
def _export_googledrive_file_text(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    fid: str,
    mime: str,
) -> str:
    try:
        if mime == "application/vnd.google-apps.document":
            exported = _proxy_request(
                client,
                api_key=api_key,
                toolkit_slug="googledrive",
                connected_account_id=acc_id,
                endpoint=f"https://www.googleapis.com/drive/v3/files/{fid}/export",
                method="GET",
                query_params={"mimeType": "text/plain"},
            )
        else:
            exported = _proxy_request(
                client,
                api_key=api_key,
                toolkit_slug="googledrive",
                connected_account_id=acc_id,
                endpoint=f"https://www.googleapis.com/drive/v3/files/{fid}",
                method="GET",
                query_params={"alt": "media"},
            )
    except Exception as exc:
        logger.debug("Google Drive export skipped for %s: %s", fid, exc)
        return ""

    if isinstance(exported, dict):
        return str(exported.get("raw_text") or exported.get("content") or exported.get("body") or "").strip()
    return str(exported or "").strip()


def _ingest_one_googledrive_file(
    cfg: BrainConfig,
    client: httpx.Client,
    f: dict[str, Any],
    *,
    api_key: str,
    acc_id: str,
) -> bool:
    fid = str(f.get("id") or "")
    if not fid:
        return False
    name = str(f.get("name") or "Untitled Doc").strip()
    mime = str(f.get("mimeType") or "")
    modified = str(f.get("modifiedTime") or "")
    url = str(f.get("webViewLink") or "")
    stem = slugify(f"gdrive-{name[:48]}-{fid[:8]}")
    if should_skip_ingested(
        cfg,
        source="googledrive",
        external_id=fid,
        remote_updated_at=modified,
        expected_rel_path=f"notes/{stem}.md",
    ):
        return False

    body_txt = _export_googledrive_file_text(client, api_key=api_key, acc_id=acc_id, fid=fid, mime=mime)
    if not body_txt:
        return False
    fm = {
        "type": "note",
        "title": name,
        "source": "googledrive",
        "url": url,
        "updated_at": modified,
        "external_id": fid,
    }
    link_line = f"- **Link:** {url}\n" if url else ""
    md = f"# {name}\n\n{link_line}- **Modified:** {modified}\n\n{body_txt[:16000]}\n"
    written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, md, cfg=cfg)
    mark_ingested(
        cfg,
        source="googledrive",
        external_id=fid,
        page_slug=f"notes/{stem}",
        remote_updated_at=modified,
    )
    return written_path is not None


def ingest_composio_googledrive(cfg: BrainConfig, *, account_id: str | None = None, limit: int = 20) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("googledrive") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Google Drive not connected", "written": 0}

    with ingest_session(cfg):
        q = (
            "(mimeType='application/vnd.google-apps.document' "
            "or mimeType='text/markdown' or mimeType='text/plain') and trashed=false"
        )
        with httpx.Client(timeout=30.0) as client:
            data = _proxy_request(
                client,
                api_key=api_key,
                toolkit_slug="googledrive",
                connected_account_id=acc_id,
                endpoint="https://www.googleapis.com/drive/v3/files",
                method="GET",
                query_params={
                    "q": q,
                    "orderBy": "modifiedTime desc",
                    "pageSize": min(limit, 30),
                    "fields": "files(id,name,mimeType,modifiedTime,webViewLink,owners)",
                },
            )
            files = data.get("files") or [] if isinstance(data, dict) else []
            written = sum(
                1
                for f in files
                if _ingest_one_googledrive_file(cfg, client, f, api_key=api_key, acc_id=acc_id)
            )

        set_cursor(cfg, "composio:googledrive", {"count": written})
        return {"status": "ok", "written": written}


# ---------------------------------------------------------------------------
# 6. Slack (Channel digest notes — low-noise, human messages only, append/merge history)
# ---------------------------------------------------------------------------
_SLACK_AUTH_ERRORS = frozenset({"invalid_auth", "token_revoked", "account_inactive", "not_authed", "token_expired"})
_SLACK_MSG_LINE_RE = re.compile(r"^- \*\*(.+?)\*\* \((\d{4}-\d{2}-\d{2} \d{2}:\d{2})?\): (.*)$")


def _check_slack_ok(payload: Any, endpoint_name: str) -> None:
    if isinstance(payload, dict) and payload.get("ok") is False:
        err = str(payload.get("error") or "unknown_error").strip()
        raise RuntimeError(f"Slack {endpoint_name} failed: {err}")


def _merge_slack_channel_lines(
    dest: Path,
    cname: str,
    new_entries: list[tuple[str, str]],
    cfg: BrainConfig,
) -> list[str]:
    """Merge new (dt_str, formatted_line) messages into existing Slack channel history."""
    from tuikbrain.enrich import _split_protected_sections

    existing_entries: list[tuple[str, str]] = []
    preserved_blocks: list[str] = []
    if dest.exists():
        try:
            old_raw = dest.read_text(encoding="utf-8", errors="replace")
            _, old_body = parse_markdown(old_raw)
            protected_names = _protected_section_names(cfg)
            unprotected_old, preserved = _split_protected_sections(old_body, protected_names)
            preserved_blocks = [preserved[p] for p in protected_names if p in preserved]
            for raw_line in unprotected_old.splitlines():
                s = raw_line.strip()
                m = _SLACK_MSG_LINE_RE.match(s)
                if m:
                    existing_entries.append((m.group(2) or "", s))
        except OSError as exc:
            logger.debug("Could not read existing Slack channel note %s: %s", dest, exc)

    seen: set[str] = set()
    merged: list[tuple[str, int, str]] = []
    order_idx = 0
    for dt_str, line in [*existing_entries, *new_entries]:
        if line in seen:
            continue
        seen.add(line)
        merged.append((dt_str, order_idx, line))
        order_idx += 1

    merged.sort(key=lambda item: (item[0], item[1]))
    lines = [f"# Slack #{cname} (Recent Activity)", ""]
    lines.extend(item[2] for item in merged)
    for block in preserved_blocks:
        lines.extend(["", block])
    return lines


def _fetch_slack_users_map(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
) -> tuple[dict[str, str], str | None]:
    users_map: dict[str, str] = {}
    try:
        udata = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="slack",
            connected_account_id=acc_id,
            endpoint="https://slack.com/api/users.list",
            method="GET",
            query_params={"limit": 200},
        )
        if not isinstance(udata, dict):
            return users_map, None
        if udata.get("ok") is False:
            uerr = str(udata.get("error") or "unknown_error").strip()
            if uerr in _SLACK_AUTH_ERRORS:
                return {}, f"Slack users.list failed: {uerr}"
            logger.debug("Slack users.list returned error %s for %s", uerr, acc_id)
            return users_map, None
        for m in udata.get("members") or []:
            uid = str(m.get("id") or "")
            if not uid:
                continue
            prof = m.get("profile") or {}
            users_map[uid] = _first_str(
                prof.get("real_name"),
                prof.get("display_name"),
                m.get("name"),
                default=uid,
            )
    except ProviderCreditsError:
        raise
    except Exception as exc:
        logger.debug("Slack users.list skipped for %s: %s", acc_id, exc)
    return users_map, None


def _fetch_slack_member_channels(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    max_channels: int,
) -> list[dict[str, Any]]:
    cdata = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="slack",
        connected_account_id=acc_id,
        endpoint="https://slack.com/api/conversations.list",
        method="GET",
        query_params={
            "types": "public_channel,private_channel",
            "exclude_archived": "true",
            "limit": 50,
        },
    )
    _check_slack_ok(cdata, "conversations.list")
    raw_channels = cdata.get("channels") if isinstance(cdata, dict) else None
    return [ch for ch in (raw_channels or []) if isinstance(ch, dict) and ch.get("is_member")][:max_channels]


def _format_slack_messages(
    hdata: Any,
    users_map: dict[str, str],
) -> tuple[list[tuple[str, str]], float]:
    raw_msgs = hdata.get("messages") if isinstance(hdata, dict) else None
    msgs = [
        m
        for m in (raw_msgs or [])
        if isinstance(m, dict)
        and not m.get("bot_id")
        and not m.get("subtype")
        and str(m.get("text") or "").strip()
    ]
    new_entries: list[tuple[str, str]] = []
    max_ts = 0.0
    for m in reversed(msgs):
        user_id = str(m.get("user") or "")
        author = users_map.get(user_id, user_id or "Member")
        ts_raw = float(m.get("ts") or 0)
        max_ts = max(max_ts, ts_raw)
        dt_str = datetime.fromtimestamp(ts_raw, tz=UTC).strftime("%Y-%m-%d %H:%M") if ts_raw else ""
        text = str(m.get("text") or "").strip()
        new_entries.append((dt_str, f"- **{author}** ({dt_str}): {text}"))
    return new_entries, max_ts


def _sync_slack_channel(
    cfg: BrainConfig,
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    ch: dict[str, Any],
    users_map: dict[str, str],
    oldest_ts: str,
) -> tuple[bool, bool, str | None]:
    cid = str(ch.get("id") or "")
    if not cid:
        return False, False, None
    cname = str(ch.get("name") or cid).strip()
    stem = slugify(f"slack-{cname[:48]}-{cid[:8]}")
    if is_suppressed_item(
        cfg.vault_path,
        rel_slug=f"notes/{stem}",
        source="slack",
        external_id=cid,
        cfg=cfg,
    ):
        return False, False, None
    try:
        hdata = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="slack",
            connected_account_id=acc_id,
            endpoint="https://slack.com/api/conversations.history",
            method="GET",
            query_params={"channel": cid, "oldest": oldest_ts, "limit": 35},
        )
        _check_slack_ok(hdata, f"conversations.history(#{cname})")
    except ProviderCreditsError:
        raise
    except Exception as exc:
        logger.warning("Slack history fetch failed for #%s: %s", cname, exc)
        return True, False, f"#{cname}: {exc}"

    new_entries, max_ts = _format_slack_messages(hdata, users_map)
    if not new_entries:
        return True, False, None
    dest = (cfg.vault_path.resolve() / "notes" / f"{stem}.md").resolve()
    lines = _merge_slack_channel_lines(dest, cname, new_entries, cfg)
    latest_iso = datetime.fromtimestamp(max_ts, tz=UTC).isoformat() if max_ts else ""
    fp = stable_content_fingerprint(lines)
    if should_skip_ingested(
        cfg,
        source="slack",
        external_id=cid,
        content_fingerprint=fp,
        expected_rel_path=f"notes/{stem}.md",
    ):
        return True, False, None
    fm: dict[str, Any] = {
        "type": "note",
        "title": f"Slack: #{cname}",
        "source": "slack",
        "channel": cname,
        "external_id": cid,
    }
    if latest_iso:
        fm["updated_at"] = latest_iso
    written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, "\n".join(lines) + "\n", cfg=cfg)
    mark_ingested(
        cfg,
        source="slack",
        external_id=cid,
        page_slug=f"notes/{stem}",
        remote_updated_at=latest_iso,
        content_fingerprint=fp,
    )
    return True, written_path is not None, None


def ingest_composio_slack(cfg: BrainConfig, *, account_id: str | None = None, max_channels: int = 10) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("slack") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Slack not connected", "written": 0}

    with ingest_session(cfg):
        written = 0
        channel_errors: list[str] = []
        attempted_channels = 0
        oldest_ts = str(int((datetime.now(UTC) - timedelta(days=14)).timestamp()))
        with httpx.Client(timeout=30.0) as client:
            users_map, auth_err = _fetch_slack_users_map(client, api_key=api_key, acc_id=acc_id)
            if auth_err:
                return {"status": "error", "error": auth_err, "written": 0}

            try:
                channels = _fetch_slack_member_channels(
                    client, api_key=api_key, acc_id=acc_id, max_channels=max_channels
                )
            except ProviderCreditsError:
                raise
            except Exception as exc:
                return {"status": "error", "error": str(exc), "written": 0}

            for ch in channels:
                attempted, wrote, err = _sync_slack_channel(
                    cfg,
                    client,
                    api_key=api_key,
                    acc_id=acc_id,
                    ch=ch,
                    users_map=users_map,
                    oldest_ts=oldest_ts,
                )
                if attempted:
                    attempted_channels += 1
                if wrote:
                    written += 1
                if err:
                    channel_errors.append(err)

        if channel_errors:
            all_failed = attempted_channels > 0 and len(channel_errors) >= attempted_channels and written == 0
            status = "error" if all_failed else "partial_error"
            if status != "error":
                set_cursor(cfg, "composio:slack", {"channels_written": written})
            return {
                "status": status,
                "written": written,
                "error": "; ".join(channel_errors),
                "errors": channel_errors,
            }

        set_cursor(cfg, "composio:slack", {"channels_written": written})
        return {"status": "ok", "written": written}


# ---------------------------------------------------------------------------
# 7. HubSpot (Contacts -> people/, Companies -> companies/, Deals -> projects/)
# ---------------------------------------------------------------------------
def _hubspot_item_modified_key(item: dict[str, Any]) -> str:
    props = item.get("properties") or {}
    return str(props.get("hs_lastmodifieddate") or item.get("updatedAt") or "")


def _fetch_hubspot_paginated(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    object_type: str,
    properties: str,
    limit: int,
) -> list[dict[str, Any]]:
    cap = max(1, min(limit, 500))
    items: list[dict[str, Any]] = []
    after: str | None = None
    seen_cursors: set[str] = set()
    for _ in range(10):
        remaining = cap - len(items)
        if remaining <= 0:
            break
        qparams: dict[str, Any] = {
            "limit": min(remaining, 100),
            "properties": properties,
        }
        if after:
            qparams["after"] = after
        data = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="hubspot",
            connected_account_id=acc_id,
            endpoint=f"https://api.hubapi.com/crm/v3/objects/{object_type}",
            method="GET",
            query_params=qparams,
        )
        if not isinstance(data, dict):
            break
        batch = [x for x in (data.get("results") or []) if isinstance(x, dict)]
        items.extend(batch)
        nxt = ((data.get("paging") or {}).get("next") or {}).get("after")
        nxt_str = str(nxt or "").strip()
        if not nxt_str or nxt_str in seen_cursors or not batch:
            break
        seen_cursors.add(nxt_str)
        after = nxt_str
    items.sort(key=_hubspot_item_modified_key, reverse=True)
    return items[:cap]


def _render_hubspot_contact_markdown(
    name: str,
    *,
    role: str,
    company: str,
    email: str,
    phone: str,
    stage: str,
) -> str:
    lines = [f"# {name}", ""]
    if role or company:
        lines.append(f"- **Role:** {role}" + (f" at [[{company}]]" if company else ""))
    for label, val in (("Email", email), ("Phone", phone), ("CRM Stage", stage)):
        if val:
            lines.append(f"- **{label}:** {val}")
    return "\n".join(lines) + "\n"


def _sync_one_hubspot_contact(cfg: BrainConfig, item: dict[str, Any]) -> bool:
    props = item.get("properties") or {}
    cid = str(item.get("id") or "")
    first = str(props.get("firstname") or "").strip()
    last = str(props.get("lastname") or "").strip()
    email = str(props.get("email") or "").strip().lower()
    name = f"{first} {last}".strip() or email
    if not name:
        return False
    company = str(props.get("company") or "").strip()
    role = str(props.get("jobtitle") or "").strip()
    stage = str(props.get("lifecyclestage") or "").strip()
    phone = str(props.get("phone") or "").strip()
    updated = str(props.get("hs_lastmodifieddate") or item.get("updatedAt") or "")
    stem = slugify(name)
    ext_key = cid or email
    fp = stable_content_fingerprint([name, email, company, role, stage, phone])
    if (
        ext_key
        and should_skip_ingested(
            cfg,
            source="hubspot:contact",
            external_id=ext_key,
            remote_updated_at=updated,
            content_fingerprint=fp,
            expected_rel_path=f"people/{stem}.md",
        )
    ) or is_suppressed_item(
        cfg.vault_path,
        rel_slug=f"people/{stem}",
        emails={email} if email else None,
        source="hubspot",
        external_id=cid,
        cfg=cfg,
    ):
        return False
    fm = {
        "type": "person",
        "title": name,
        "source": "hubspot",
        "email": email,
        "company": company,
        "role": role,
        "stage": stage,
        "external_id": cid,
    }
    body = _render_hubspot_contact_markdown(
        name, role=role, company=company, email=email, phone=phone, stage=stage
    )
    written_path = _write_entity_note_preserving_protected(
        cfg, "people", stem, fm, body, reason="sync:hubspot_contact"
    )
    if ext_key:
        mark_ingested(
            cfg,
            source="hubspot:contact",
            external_id=ext_key,
            page_slug=f"people/{stem}",
            remote_updated_at=updated,
            content_fingerprint=fp,
        )
    return written_path is not None


def _sync_hubspot_contacts(
    cfg: BrainConfig, client: httpx.Client, *, api_key: str, acc_id: str, limit: int
) -> int:
    results = _fetch_hubspot_paginated(
        client,
        api_key=api_key,
        acc_id=acc_id,
        object_type="contacts",
        properties="firstname,lastname,email,company,jobtitle,phone,lifecyclestage,hs_lead_status,hs_lastmodifieddate",
        limit=limit,
    )
    return sum(1 for item in results if _sync_one_hubspot_contact(cfg, item))


def _sync_hubspot_companies(
    cfg: BrainConfig, client: httpx.Client, *, api_key: str, acc_id: str, limit: int
) -> int:
    companies_written = 0
    results = _fetch_hubspot_paginated(
        client,
        api_key=api_key,
        acc_id=acc_id,
        object_type="companies",
        properties="name,domain,industry,description,city,country,hs_lastmodifieddate",
        limit=limit,
    )
    for item in results:
        props = item.get("properties") or {}
        cid = str(item.get("id") or "")
        name = str(props.get("name") or "").strip()
        if not name:
            continue
        domain = str(props.get("domain") or "").strip()
        industry = str(props.get("industry") or "").strip()
        desc = str(props.get("description") or "").strip()
        updated = str(props.get("hs_lastmodifieddate") or item.get("updatedAt") or "")
        stem = slugify(name)
        ext_key = cid or stem
        fp = stable_content_fingerprint([name, domain, industry, desc])
        if (
            ext_key
            and should_skip_ingested(
                cfg,
                source="hubspot:company",
                external_id=ext_key,
                remote_updated_at=updated,
                content_fingerprint=fp,
                expected_rel_path=f"companies/{stem}.md",
            )
        ) or is_suppressed_item(
            cfg.vault_path,
            rel_slug=f"companies/{stem}",
            source="hubspot",
            external_id=cid,
            cfg=cfg,
        ):
            continue
        fm = {
            "type": "company",
            "title": name,
            "source": "hubspot",
            "domain": domain,
            "industry": industry,
            "external_id": cid,
        }
        lines = [f"# {name}", ""]
        if domain:
            lines.append(f"- **Website:** {domain}")
        if industry:
            lines.append(f"- **Industry:** {industry}")
        if desc:
            lines.extend(["", desc])
        written_path = _write_entity_note_preserving_protected(
            cfg,
            "companies",
            stem,
            fm,
            "\n".join(lines) + "\n",
            reason="sync:hubspot_company",
        )
        if ext_key:
            mark_ingested(
                cfg,
                source="hubspot:company",
                external_id=ext_key,
                page_slug=f"companies/{stem}",
                remote_updated_at=updated,
                content_fingerprint=fp,
            )
        if written_path is not None:
            companies_written += 1
    return companies_written


def _sync_one_hubspot_deal(cfg: BrainConfig, item: dict[str, Any]) -> bool:
    props = item.get("properties") or {}
    did = str(item.get("id") or "")
    dname = str(props.get("dealname") or "").strip()
    if not dname:
        return False
    amount = str(props.get("amount") or "").strip()
    stage = str(props.get("dealstage") or "").strip()
    closedate = str(props.get("closedate") or "").strip()
    desc = str(props.get("description") or "").strip()
    updated = str(props.get("hs_lastmodifieddate") or item.get("updatedAt") or "")
    stem = slugify(f"deal-{dname[:48]}-{did[:8]}")
    ext_key = did or stem
    fp = stable_content_fingerprint([dname, amount, stage, closedate, desc])
    if (
        ext_key
        and should_skip_ingested(
            cfg,
            source="hubspot:deal",
            external_id=ext_key,
            remote_updated_at=updated,
            content_fingerprint=fp,
            expected_rel_path=f"projects/{stem}.md",
        )
    ) or is_suppressed_item(
        cfg.vault_path,
        rel_slug=f"projects/{stem}",
        source="hubspot",
        external_id=did,
        cfg=cfg,
    ):
        return False
    fm = {
        "type": "project",
        "title": f"Deal: {dname}",
        "source": "hubspot",
        "stage": stage,
        "amount": amount,
        "close_date": closedate,
        "external_id": did,
    }
    lines = [f"# {dname}", ""]
    for label, val in (("Stage", stage), ("Amount", amount), ("Close Date", closedate[:10])):
        if val:
            lines.append(f"- **{label}:** {val}")
    if desc:
        lines.extend(["", desc])
    written_path = write_vault_note(cfg.vault_path, "projects", stem, fm, "\n".join(lines) + "\n", cfg=cfg)
    if ext_key:
        mark_ingested(
            cfg,
            source="hubspot:deal",
            external_id=ext_key,
            page_slug=f"projects/{stem}",
            remote_updated_at=updated,
            content_fingerprint=fp,
        )
    return written_path is not None


def _sync_hubspot_deals(
    cfg: BrainConfig, client: httpx.Client, *, api_key: str, acc_id: str, limit: int
) -> int:
    results = _fetch_hubspot_paginated(
        client,
        api_key=api_key,
        acc_id=acc_id,
        object_type="deals",
        properties="dealname,amount,dealstage,closedate,pipeline,description,hs_lastmodifieddate",
        limit=limit,
    )
    return sum(1 for item in results if _sync_one_hubspot_deal(cfg, item))


def ingest_composio_hubspot(cfg: BrainConfig, *, account_id: str | None = None, limit: int = 200) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("hubspot") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "HubSpot not connected", "written": 0}

    with ingest_session(cfg):
        contacts_written = 0
        companies_written = 0
        deals_written = 0
        errors: list[str] = []
        succeeded_parts = 0

        with httpx.Client(timeout=30.0) as client:
            for label, fn in (
                ("contacts", _sync_hubspot_contacts),
                ("companies", _sync_hubspot_companies),
                ("deals", _sync_hubspot_deals),
            ):
                try:
                    cnt = fn(cfg, client, api_key=api_key, acc_id=acc_id, limit=limit)
                    if label == "contacts":
                        contacts_written = cnt
                    elif label == "companies":
                        companies_written = cnt
                    else:
                        deals_written = cnt
                    succeeded_parts += 1
                except ProviderCreditsError:
                    raise
                except Exception as exc:
                    logger.warning("HubSpot %s sync failed for %s: %s", label, acc_id, exc)
                    errors.append(f"{label}: {exc}")

        total = contacts_written + companies_written + deals_written
        if not errors:
            status = "ok"
        elif succeeded_parts == 0:
            status = "error"
        else:
            status = "partial_error"

        if status != "error":
            set_cursor(
                cfg,
                "composio:hubspot",
                {"contacts": contacts_written, "companies": companies_written, "deals": deals_written},
            )
        res: dict[str, Any] = {
            "status": status,
            "written": total,
            "contacts": contacts_written,
            "companies": companies_written,
            "deals": deals_written,
        }
        if errors:
            res["error"] = "; ".join(errors)
            res["errors"] = errors
        return res


# ---------------------------------------------------------------------------
# 8. ClickUp (Active open tasks grouped by list -> projects/ + personal open_loops)
# ---------------------------------------------------------------------------
def _clickup_user_identities(client: httpx.Client, *, api_key: str, acc_id: str) -> tuple[set[str], set[str]]:
    """Return (user_ids, lower_emails_or_names) for the authenticated ClickUp user."""
    user_ids: set[str] = set()
    user_keys: set[str] = set()
    for env_key in ("TUIKBRAIN_OWNER_EMAIL", "TUIKBRAIN_OWNER_NAME", "OWNER_EMAIL"):
        val = os.environ.get(env_key, "").strip()
        if val:
            for part in val.split(","):
                if part.strip():
                    user_keys.add(part.strip().lower())
    try:
        udata = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="clickup",
            connected_account_id=acc_id,
            endpoint="https://api.clickup.com/api/v2/user",
            method="GET",
        )
        uobj = (udata.get("user") if isinstance(udata, dict) else None) or {}
        if isinstance(uobj, dict):
            if uobj.get("id") is not None:
                user_ids.add(str(uobj["id"]).strip())
            for k in ("email", "username"):
                v = str(uobj.get(k) or "").strip().lower()
                if v:
                    user_keys.add(v)
    except ProviderCreditsError:
        raise
    except Exception as exc:
        logger.debug("ClickUp current-user lookup skipped for %s: %s", acc_id, exc)
    return user_ids, user_keys


def _is_clickup_task_assigned_to_user(
    task: dict[str, Any],
    user_ids: set[str],
    user_keys: set[str],
) -> bool:
    assignees = [a for a in (task.get("assignees") or []) if isinstance(a, dict)]
    if not assignees or (not user_ids and not user_keys):
        return False
    for a in assignees:
        aid = str(a.get("id") or "").strip()
        if aid and aid in user_ids:
            return True
        for k in ("email", "username"):
            val = str(a.get(k) or "").strip().lower()
            if val and val in user_keys:
                return True
    return False


def _fetch_clickup_team_tasks(
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    team_id: str,
) -> tuple[dict[str, list[dict[str, Any]]], int]:
    tasks_data = _proxy_request(
        client,
        api_key=api_key,
        toolkit_slug="clickup",
        connected_account_id=acc_id,
        endpoint=f"https://api.clickup.com/api/v2/team/{team_id}/task",
        method="GET",
        query_params={
            "page": 0,
            "order_by": "updated",
            "reverse": "true",
            "include_closed": "false",
            "subtasks": "true",
        },
    )
    raw_tasks = tasks_data.get("tasks") if isinstance(tasks_data, dict) else None
    grouped: dict[str, list[dict[str, Any]]] = {}
    count = 0
    for task in raw_tasks or []:
        list_obj = task.get("list") or {}
        list_name = str(list_obj.get("name") or "Tasks").strip()
        grouped.setdefault(list_name, []).append(task)
        count += 1
    return grouped, count


def _format_clickup_task_line(
    task: dict[str, Any],
    user_ids: set[str],
    user_keys: set[str],
) -> tuple[str, int]:
    tname = str(task.get("name") or "Untitled Task").strip()
    status = str((task.get("status") or {}).get("status") or "").strip()
    upd_ms = 0
    if upd_raw := task.get("date_updated"):
        with contextlib.suppress(ValueError, TypeError):
            upd_ms = int(upd_raw)
    due_str = ""
    if due_ms := task.get("due_date"):
        with contextlib.suppress(ValueError, TypeError, OverflowError, OSError):
            due_date = datetime.fromtimestamp(int(due_ms) / 1000, tz=UTC).strftime("%Y-%m-%d")
            due_str = f" (due {due_date})"
    assignees = ", ".join(
        _first_str(a.get("username"), a.get("email"))
        for a in (task.get("assignees") or [])
        if isinstance(a, dict)
    )
    meta_bits = [b for b in (status, assignees) if b]
    suffix = f" — {' · '.join(meta_bits)}" if meta_bits else ""
    bullet = "- [ ] " if _is_clickup_task_assigned_to_user(task, user_ids, user_keys) else "- "
    return f"{bullet}{tname}{due_str}{suffix}", upd_ms


def _write_clickup_list_note(
    cfg: BrainConfig,
    *,
    team_id: str,
    team_name: str,
    list_name: str,
    tasks: list[dict[str, Any]],
    user_ids: set[str],
    user_keys: set[str],
) -> bool:
    stem = slugify(f"clickup-{team_name[:24]}-{list_name[:40]}")
    ext_key = f"{team_id}:{list_name}"
    lines = [f"# ClickUp: {list_name}", "", f"- **Workspace:** {team_name}", "", "## Open Tasks", ""]
    max_upd_ms = 0
    for task in tasks[:40]:
        line, upd_ms = _format_clickup_task_line(task, user_ids, user_keys)
        max_upd_ms = max(max_upd_ms, upd_ms)
        lines.append(line)
    fp = stable_content_fingerprint(lines)
    latest_iso = datetime.fromtimestamp(max_upd_ms / 1000, tz=UTC).isoformat() if max_upd_ms else ""
    if should_skip_ingested(
        cfg,
        source="clickup",
        external_id=ext_key,
        content_fingerprint=fp,
        expected_rel_path=f"projects/{stem}.md",
    ):
        return False
    fm: dict[str, Any] = {
        "type": "project",
        "title": f"ClickUp: {list_name}",
        "source": "clickup",
        "workspace": team_name,
        "external_id": ext_key,
    }
    if latest_iso:
        fm["updated_at"] = latest_iso
    body = "\n".join(lines) + "\n"
    written_path = write_vault_note(cfg.vault_path, "projects", stem, fm, body, cfg=cfg)
    mark_ingested(
        cfg,
        source="clickup",
        external_id=ext_key,
        page_slug=f"projects/{stem}",
        remote_updated_at=latest_iso,
        content_fingerprint=fp,
    )
    return written_path is not None


def ingest_composio_clickup(cfg: BrainConfig, *, account_id: str | None = None) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("clickup") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "ClickUp not connected", "written": 0}

    with ingest_session(cfg):
        written = 0
        tasks_total = 0
        team_errors: list[str] = []
        with httpx.Client(timeout=30.0) as client:
            user_ids, user_keys = _clickup_user_identities(client, api_key=api_key, acc_id=acc_id)
            tdata = _proxy_request(
                client,
                api_key=api_key,
                toolkit_slug="clickup",
                connected_account_id=acc_id,
                endpoint="https://api.clickup.com/api/v2/team",
                method="GET",
            )
            teams = ((tdata.get("teams") if isinstance(tdata, dict) else None) or [])[:3]
            for team in teams:
                team_id = str(team.get("id") or "")
                team_name = str(team.get("name") or "Workspace").strip()
                if not team_id:
                    continue
                try:
                    grouped, count = _fetch_clickup_team_tasks(
                        client, api_key=api_key, acc_id=acc_id, team_id=team_id
                    )
                except ProviderCreditsError:
                    raise
                except Exception as exc:
                    team_errors.append(f"{team_name}: {exc}")
                    continue
                tasks_total += count
                for list_name, tlist in grouped.items():
                    if _write_clickup_list_note(
                        cfg,
                        team_id=team_id,
                        team_name=team_name,
                        list_name=list_name,
                        tasks=tlist,
                        user_ids=user_ids,
                        user_keys=user_keys,
                    ):
                        written += 1

        if team_errors:
            status = "error" if (len(team_errors) >= len(teams) and written == 0) else "partial_error"
            if status != "error":
                set_cursor(cfg, "composio:clickup", {"lists_written": written, "tasks_total": tasks_total})
            return {
                "status": status,
                "written": written,
                "tasks": tasks_total,
                "error": "; ".join(team_errors),
                "errors": team_errors,
            }

        set_cursor(cfg, "composio:clickup", {"lists_written": written, "tasks_total": tasks_total})
        return {"status": "ok", "written": written, "tasks": tasks_total}


# ---------------------------------------------------------------------------
# 9. Granola (via Composio `granola_mcp` toolkit)
# ---------------------------------------------------------------------------
_GRANOLA_EMAIL_IN_PAREN_RE = re.compile(r"([a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,})")
_GRANOLA_XML_DTD_RE = re.compile(r"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_XML_ENTITY_RE = re.compile(r"&(?:amp|lt|gt|quot|apos|#\d+|#x[0-9a-fA-F]+);")
_XML_ATTR_RE = re.compile(r"""([a-zA-Z_][\w:.-]*)\s*=\s*(?:"([^"]*)"|'([^']*)')""")
_GRANOLA_MEETING_EL_RE = re.compile(
    r"<meeting(?=\s|/?\s*>)(?P<attrs>(?:[^<>\"'/]|/(?!\s*>)|\"[^\"]*\"|'[^']*')*?)"
    r"(?:/\s*>|>(?P<body>.*?)</meeting>)",
    re.DOTALL,
)
_GRANOLA_TRANSCRIPT_TAG_RE = re.compile(
    r"<transcript(?=\s|/?\s*>)(?P<attrs>(?:[^<>\"'/]|/(?!\s*>)|\"[^\"]*\"|'[^']*')*?)(?:/\s*>|>)",
    re.DOTALL,
)


def _unescape_xml_entities(text: str) -> str:
    return _XML_ENTITY_RE.sub(lambda m: html.unescape(m.group(0)), text)


def _parse_xml_attrs(attrs_text: str) -> dict[str, str]:
    attrs: dict[str, str] = {}
    for m in _XML_ATTR_RE.finditer(attrs_text):
        raw_val = m.group(2) if m.group(2) is not None else (m.group(3) or "")
        attrs[m.group(1)] = _unescape_xml_entities(raw_val)
    return attrs


def _extract_granola_xml_tag_text(body: str, tag: str) -> str:
    pattern = rf"<{tag}(?=\s|>)(?:[^<>\"'/]|/(?!\s*>)|\"[^\"]*\"|'[^']*')*>(.*?)</{tag}>"
    match = re.search(pattern, body, re.DOTALL)
    return _unescape_xml_entities(match.group(1)).strip() if match else ""


def _parse_granola_transcript_available(body: str) -> bool | None:
    tr_match = _GRANOLA_TRANSCRIPT_TAG_RE.search(body)
    if not tr_match:
        return None
    avail_attr = _parse_xml_attrs(tr_match.group("attrs")).get("available", "").strip().lower()
    if avail_attr == "false":
        return False
    if avail_attr == "true":
        return True
    return None


def _parse_granola_participants(raw_text: str) -> list[str]:
    out: list[str] = []
    for chunk in re.split(r"[\n,]+", raw_text or ""):
        part = chunk.strip()
        if not part:
            continue
        em = _GRANOLA_EMAIL_IN_PAREN_RE.search(part)
        val = em.group(1).lower() if em else re.sub(r"\s*\([^)]*\)", "", part).strip()
        if val and val not in out:
            out.append(val)
    return out


def _parse_granola_meetings_xml(raw_text: str) -> list[dict[str, Any]]:
    if not isinstance(raw_text, str) or "<meeting" not in raw_text:
        return []
    if _GRANOLA_XML_DTD_RE.search(raw_text):
        return []

    items: list[dict[str, Any]] = []
    for match in _GRANOLA_MEETING_EL_RE.finditer(raw_text):
        attrs = _parse_xml_attrs(match.group("attrs") or "")
        body = match.group("body") or ""
        mid = attrs.get("id", "").strip()
        title = attrs.get("title", "").strip()
        meeting_at = _first_str(attrs.get("meeting_at"), attrs.get("date"), attrs.get("created_at")).strip()
        created_at = _first_str(attrs.get("created_at"), meeting_at).strip()
        updated_at = attrs.get("updated_at", "").strip()
        attendees = _parse_granola_participants(_extract_granola_xml_tag_text(body, "known_participants"))
        summary_txt = _extract_granola_xml_tag_text(body, "summary")
        priv_txt = _extract_granola_xml_tag_text(body, "private_notes")
        if summary_txt and priv_txt:
            combined_summary = f"{summary_txt}\n\n### Private Notes\n{priv_txt}"
        else:
            combined_summary = summary_txt or priv_txt

        item: dict[str, Any] = {
            "id": mid,
            "title": title,
            "meeting_at": meeting_at,
            "date": meeting_at,
            "created_at": created_at,
            "updated_at": updated_at,
            "attendees": attendees,
            "summary": combined_summary,
        }
        tr_avail = _parse_granola_transcript_available(body)
        if tr_avail is not None:
            item["transcript_available"] = tr_avail
        items.append(item)
    return items


def _unwrap_composio_string_payload(text: str, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    stripped = text.strip()
    if stripped.startswith(("{", "[")):
        try:
            return _unwrap_composio_list_payload(json.loads(stripped), keys)
        except Exception as exc:
            logger.debug("Composio payload string JSON parse failed, trying Granola XML: %s", exc)
    return _parse_granola_meetings_xml(stripped)


def _unwrap_composio_content_blocks(data: dict[str, Any], keys: tuple[str, ...]) -> list[dict[str, Any]]:
    content = data.get("content")
    if isinstance(content, list):
        for part in content:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                nested = _unwrap_composio_list_payload(part["text"], keys)
                if nested:
                    return nested
    raw_text = data.get("raw_text")
    if isinstance(raw_text, str):
        return _unwrap_composio_list_payload(raw_text, keys)
    return []


def _unwrap_composio_list_payload(data: Any, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    """Extract a list of dicts from Composio REST, JSON, or Granola XML tool responses."""
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    if isinstance(data, str):
        return _unwrap_composio_string_payload(data, keys)
    if not isinstance(data, dict):
        return []
    for k in keys:
        val = data.get(k)
        if isinstance(val, list):
            return [x for x in val if isinstance(x, dict)]
        if isinstance(val, (str, dict)):
            nested = _unwrap_composio_list_payload(val, keys)
            if nested:
                return nested
    return _unwrap_composio_content_blocks(data, keys)


def _fetch_granola_meeting_details(
    client: httpx.Client, *, api_key: str, acc_id: str, ids: list[str]
) -> dict[str, dict[str, Any]]:
    detailed_by_id: dict[str, dict[str, Any]] = {}
    for idx in range(0, len(ids), 10):
        batch = ids[idx : idx + 10]
        if not batch:
            continue
        try:
            det_raw = _execute_composio_tool(
                client,
                api_key=api_key,
                tool_slug="GRANOLA_MCP_GET_MEETINGS",
                arguments={"meeting_ids": batch},
                account_id=acc_id,
            )
            for item in _unwrap_composio_list_payload(
                det_raw, ("meetings", "notes", "results", "items", "data")
            ):
                if mid := str(item.get("id") or ""):
                    detailed_by_id[mid] = item
        except Exception as exc:
            logger.debug("Granola meeting detail batch fetch skipped for %s: %s", acc_id, exc)
            continue
    return detailed_by_id


def _fetch_granola_transcript(
    client: httpx.Client, *, api_key: str, acc_id: str, mid: str
) -> str:
    try:
        tr_raw = _execute_composio_tool(
            client,
            api_key=api_key,
            tool_slug="GRANOLA_MCP_GET_MEETING_TRANSCRIPT",
            arguments={"meeting_id": mid},
            account_id=acc_id,
        )
        if isinstance(tr_raw, dict):
            return str(tr_raw.get("transcript") or tr_raw.get("text") or tr_raw.get("raw_text") or "")
    except Exception:
        # Free-tier Granola accounts return permission/plan errors on transcript calls.
        return ""
    return ""


def _granola_existing_note_incomplete(cfg: BrainConfig, mid: str, title: str, created_at: str) -> bool:
    """Return True if an already-saved Granola meeting note looks in-progress or missing a summary."""
    stem = slugify(f"{created_at[:10]}-{title[:48]}-{mid[:10]}")
    vault_root = cfg.vault_path.resolve()
    cand = (vault_root / "meetings" / f"{stem}.md").resolve()
    if not (cand.is_relative_to(vault_root) and cand.is_file()):
        # Also locate any meeting file matching this external_id suffix if title changed after recording
        meetings_dir = vault_root / "meetings"
        suffix = f"-{slugify(mid[:10])}.md" if mid else ""
        if suffix and meetings_dir.is_dir():
            matches = [p for p in meetings_dir.glob(f"*{suffix}") if p.is_file()]
            if matches:
                cand = matches[0]
            else:
                return False
        else:
            return False
    try:
        raw = cand.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    _, body = parse_markdown(raw)
    low = body.lower()
    if "still being recorded" in low or "no summary yet" in low:
        return True
    sum_match = re.search(r"(?im)^##\s+summary\s*$", body)
    if not sum_match:
        return True
    after_sum = body[sum_match.end() :]
    next_hdr = re.search(r"(?m)^##\s+", after_sum)
    summary_section = after_sum[: next_hdr.start()] if next_hdr else after_sum
    return not summary_section.strip()


def _select_pending_granola_meetings(
    cfg: BrainConfig,
    meetings: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    pending: list[dict[str, Any]] = []
    for base_m in meetings:
        mid = str(base_m.get("id") or "")
        base_title = str(base_m.get("title") or "Granola Meeting").strip()
        base_created = _first_str(base_m.get("date"), base_m.get("created_at"), base_m.get("meeting_at"))
        base_upd = str(base_m.get("updated_at") or "")
        if mid and is_suppressed_item(cfg.vault_path, source="granola", external_id=mid, cfg=cfg):
            continue
        incomplete = bool(mid and _granola_existing_note_incomplete(cfg, mid, base_title, base_created))
        if (
            mid
            and base_upd
            and not incomplete
            and should_skip_ingested(
                cfg,
                source="granola",
                external_id=mid,
                remote_updated_at=base_upd,
            )
        ):
            continue
        pending.append(base_m)
    return pending


def _extract_granola_attendees(raw_attendees: Any) -> list[str]:
    attendees: list[str] = []
    for a in raw_attendees or []:
        if not a:
            continue
        a_str = _first_str(a.get("name"), a.get("email")).strip() if isinstance(a, dict) else str(a).strip()
        if a_str:
            attendees.append(a_str)
    return attendees


def _sync_granola_meeting(
    cfg: BrainConfig,
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    base_m: dict[str, Any],
    detailed_by_id: dict[str, dict[str, Any]],
    render_fn: Callable[..., Any],
) -> bool:
    mid = str(base_m.get("id") or "")
    m = detailed_by_id.get(mid) or base_m
    title = str(m.get("title") or "Granola Meeting").strip()
    created_at = _first_str(m.get("date"), m.get("created_at"), m.get("meeting_at"))
    attendees = _extract_granola_attendees(m.get("attendees"))
    summary = _first_str(
        m.get("summary"),
        m.get("notes_markdown"),
        m.get("summary_markdown"),
        m.get("private_notes"),
    )
    transcript_text = str(m.get("transcript") or "")
    if not transcript_text and mid and m.get("transcript_available") is not False:
        transcript_text = _fetch_granola_transcript(client, api_key=api_key, acc_id=acc_id, mid=mid)
    remote_updated_at = _first_str(m.get("updated_at"), base_m.get("updated_at"))
    return bool(
        render_fn(
            cfg,
            mid or slugify(title),
            title,
            created_at,
            attendees,
            summary,
            transcript_text=transcript_text,
            remote_updated_at=remote_updated_at,
        )
    )


def ingest_composio_granola(
    cfg: BrainConfig,
    *,
    account_id: str | None = None,
    limit: int = 25,
) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("granola_mcp") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Granola not connected", "written": 0}

    from tuikbrain.connectors.granola_ingest import _render_granola_note

    with ingest_session(cfg):
        written = 0
        with httpx.Client(timeout=30.0) as client:
            listed = _execute_composio_tool(
                client,
                api_key=api_key,
                tool_slug="GRANOLA_MCP_LIST_MEETINGS",
                arguments={},
                account_id=acc_id,
            )
            meetings = _unwrap_composio_list_payload(
                listed,
                ("meetings", "notes", "results", "items", "data"),
            )[: max(1, min(limit, 50))]

            pending_meetings = _select_pending_granola_meetings(cfg, meetings)
            ids = [str(m.get("id") or "") for m in pending_meetings if m.get("id")]
            detailed_by_id = _fetch_granola_meeting_details(client, api_key=api_key, acc_id=acc_id, ids=ids)

            for base_m in pending_meetings:
                if _sync_granola_meeting(
                    cfg,
                    client,
                    api_key=api_key,
                    acc_id=acc_id,
                    base_m=base_m,
                    detailed_by_id=detailed_by_id,
                    render_fn=_render_granola_note,
                ):
                    written += 1

        set_cursor(cfg, "composio:granola_mcp", {"count": written})
        return {"status": "ok", "written": written}


# ---------------------------------------------------------------------------
# 10. Fireflies (via Composio `fireflies` toolkit)
# ---------------------------------------------------------------------------
def ingest_composio_fireflies(
    cfg: BrainConfig,
    *,
    account_id: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("fireflies") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Fireflies not connected", "written": 0}

    from tuikbrain.connectors.fireflies_ingest import _write_fireflies_transcripts

    with ingest_session(cfg):
        with httpx.Client(timeout=30.0) as client:
            listed = _execute_composio_tool(
                client,
                api_key=api_key,
                tool_slug="FIREFLIES_GET_TRANSCRIPTS",
                arguments={"limit": max(1, min(limit, 50))},
                account_id=acc_id,
            )
            items = _unwrap_composio_list_payload(
                listed,
                ("transcripts", "data", "results", "items"),
            )[: max(1, min(limit, 50))]

            detailed: list[dict[str, Any]] = []
            for item in items:
                tid = str(item.get("id") or "")
                if tid and should_skip_ingested(cfg, source="fireflies", external_id=tid):
                    continue
                merged = dict(item)
                if tid and not merged.get("summary"):
                    try:
                        det = _execute_composio_tool(
                            client,
                            api_key=api_key,
                            tool_slug="FIREFLIES_GET_TRANSCRIPT_BY_ID",
                            arguments={"id": tid},
                            account_id=acc_id,
                        )
                        if isinstance(det, dict):
                            cand = det.get("transcript") or det.get("data") or det
                            if isinstance(cand, dict) and cand.get("title"):
                                merged = cand
                    except Exception as exc:
                        logger.debug("Fireflies detail fetch failed for %s: %s", tid, exc)
                detailed.append(merged)

        written = _write_fireflies_transcripts(cfg, detailed)
        set_cursor(cfg, "composio:fireflies", {"count": written})
        return {"status": "ok", "written": written}


# ---------------------------------------------------------------------------
# Master dispatcher across all 10 whitelisted toolkits
# ---------------------------------------------------------------------------
_INGESTORS: tuple[tuple[str, Callable[..., dict[str, Any]]], ...] = (
    ("gmail", ingest_composio_gmail),
    ("googlecalendar", ingest_composio_calendar),
    ("outlook", ingest_composio_outlook),
    ("notion", ingest_composio_notion),
    ("googledrive", ingest_composio_googledrive),
    ("slack", ingest_composio_slack),
    ("hubspot", ingest_composio_hubspot),
    ("clickup", ingest_composio_clickup),
    ("granola_mcp", ingest_composio_granola),
    ("fireflies", ingest_composio_fireflies),
)


def ingest_composio(cfg: BrainConfig) -> dict[str, Any]:
    if not has_composio():
        return {"status": "skipped", "reason": "Composio not configured", "written": 0}
    try:
        all_accounts = list_all_composio_accounts()
    except Exception as exc:
        return {"status": "error", "error": str(exc), "written": 0}

    with ingest_session(cfg):
        results: dict[str, Any] = {}
        total_written = 0
        for slug, fn in _INGESTORS:
            active_accs = [a for a in (all_accounts.get(slug) or []) if a.get("active") and a.get("id")]
            if not active_accs:
                continue
            def _call_ingest(
                acc_entry: dict[str, Any],
                _slug: str = slug,
                _fn: Any = fn,
            ) -> dict[str, Any]:
                if _slug in {"gmail", "googlecalendar", "outlook"}:
                    raw_res = _fn(cfg, account_id=acc_entry["id"], account_alias=acc_entry.get("alias"))
                else:
                    raw_res = _fn(cfg, account_id=acc_entry["id"])
                return dict(raw_res) if isinstance(raw_res, dict) else {"status": "ok", "written": 0}

            if len(active_accs) == 1:
                acc = active_accs[0]
                try:
                    res = _call_ingest(acc)
                    results[slug] = res
                    total_written += int(res.get("written", 0))
                except Exception as exc:
                    results[slug] = {"status": "error", "error": str(exc), "written": 0}
            else:
                per_account: dict[str, Any] = {}
                slug_written = 0
                any_ok = False
                for acc in active_accs:
                    aid = acc["id"]
                    try:
                        res = _call_ingest(acc)
                        per_account[aid] = res
                        slug_written += int(res.get("written", 0))
                        if res.get("status") == "ok":
                            any_ok = True
                    except Exception as exc:
                        per_account[aid] = {"status": "error", "error": str(exc), "written": 0}
                results[slug] = {
                    "status": "ok" if any_ok else "error",
                    "written": slug_written,
                    "accounts": per_account,
                }
                total_written += slug_written

        return {"status": "ok", "written": total_written, "toolkits": results}


def _check_consumer_account_status(
    client: httpx.Client,
    api_key: str,
    slug: str,
    account_id: str | None,
) -> tuple[str, str]:
    resp = _mcp_call(
        client,
        api_key,
        "COMPOSIO_MANAGE_CONNECTIONS",
        {"toolkits": [{"name": slug, "action": "list"}]},
    )
    tk_res = ((resp.get("data") or {}).get("results") or {}).get(slug) or {}
    for acc in tk_res.get("accounts") or []:
        if not isinstance(acc, dict):
            continue
        aid = str(acc.get("id") or "")
        if account_id and aid and aid != account_id:
            continue
        return str(acc.get("status") or "").upper(), aid
    return "PENDING", account_id or ""


def _check_platform_account_status(
    client: httpx.Client,
    api_key: str,
    account_id: str,
) -> tuple[str, str] | None:
    r = client.get(
        f"{COMPOSIO_API_BASE}/connected_accounts/{account_id}",
        headers=_platform_headers(api_key),
    )
    if r.status_code != 200:
        return None
    item = r.json() or {}
    st = str(item.get("status") or "").upper()
    if st == "ACTIVE" and item.get("is_disabled"):
        st = "DISABLED"
    return st, str(item.get("id") or account_id)


def _check_composio_account_status(
    slug: str,
    *,
    account_id: str | None = None,
) -> tuple[str, str]:
    """Return (UPPER_STATUS, matched_account_id) for a Composio toolkit/account."""
    api_key = get_composio_api_key()
    if not api_key:
        return "NOT_CONFIGURED", ""

    with httpx.Client(timeout=20.0) as client:
        if is_consumer_key(api_key):
            return _check_consumer_account_status(client, api_key, slug, account_id)
        if account_id:
            checked = _check_platform_account_status(client, api_key, account_id)
            if checked is not None:
                return checked

    accounts = list_composio_accounts()
    acc = accounts.get(slug) or {}
    return str(acc.get("status") or "PENDING").upper(), str(acc.get("id") or account_id or "")


def _run_initial_composio_sync(slug: str, matched_id: str, ingestors: dict[str, Any]) -> tuple[int, str]:
    saved = 0
    try:
        cfg = load_config()
        fn = ingestors.get(slug)
        if fn is not None:
            sync_res = fn(cfg, account_id=matched_id or None)
            saved = int(sync_res.get("written") or 0)
        if saved > 0:
            from tuikbrain.indexer import sync_vault
            sync_vault(cfg, embed=True)
            return saved, f" Synced *{saved}* item(s) to your brain."
        return saved, " Your first sync is complete."
    except Exception:
        return saved, ""


def _describe_connected_composio_account(slug: str, matched_id: str) -> str:
    try:
        all_accs = list_all_composio_accounts().get(slug) or []
        matched = next((a for a in all_accs if str(a.get("id") or "") == matched_id), None)
        if not matched:
            return ""
        parts = [p for p in (matched.get("email"), matched.get("account_name")) if p]
        if not parts:
            return ""
        label_suffix = f" (label: {matched['alias']})" if matched.get("alias") else ""
        return f"\nAccount: {' — '.join(parts)}{label_suffix}"
    except Exception:
        return ""


def wait_for_composio_connection(
    toolkit_name: str,
    *,
    account_id: str | None = None,
    timeout_seconds: int = 600,
    poll_interval_seconds: float = 3.0,
) -> dict[str, Any]:
    """Poll Composio until an initiated OAuth link becomes ACTIVE, run initial sync, and notify Telegram."""
    slug = _normalize_toolkit(toolkit_name)
    label = MANAGED_TOOLKITS[slug]["label"]
    deadline = time.time() + timeout_seconds
    ingestors = dict(_INGESTORS)

    while True:
        try:
            status, matched_id = _check_composio_account_status(slug, account_id=account_id)
        except Exception:
            status, matched_id = "PENDING", account_id or ""

        if status == "ACTIVE":
            saved, sync_note = _run_initial_composio_sync(slug, matched_id, ingestors)
            account_desc = _describe_connected_composio_account(slug, matched_id)
            _notify_telegram(
                f"✅ *{label} is connected!*\n\n"
                f"Your account is linked and ready.{account_desc}{sync_note}"
            )
            return {"status": "connected", "provider": slug, "account_id": matched_id, "written": saved}

        if status in ("FAILED", "EXPIRED", "ERROR"):
            _notify_telegram(
                f"⚠️ Couldn't finish connecting *{label}* ({status.lower()}). Please try `/connect {slug}` again."
            )
            return {"status": "error", "provider": slug, "error": status}

        if time.time() >= deadline:
            break
        if poll_interval_seconds > 0:
            time.sleep(poll_interval_seconds)

    return {"status": "timeout", "provider": slug}
