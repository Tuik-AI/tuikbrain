from __future__ import annotations

import json
import logging
import os
import re
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import parseaddr
from typing import Any

import httpx

from tuikbrain.billing import ProviderCreditsError, is_credits_error
from tuikbrain.config import BrainConfig, load_config, load_env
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
from tuikbrain.indexer import slugify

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
    except Exception:
        pass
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
                        "clientInfo": {"name": "tuikbrain", "version": "0.2.0"},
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
            "One-click app sign-in isn't enabled on this assistant yet. Ask your admin to enable app sign-in, or connect Granola or Fireflies right now."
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
            "message": f"You already have {len(active_accs)} {label} accounts connected (maximum {max_accounts}). Disconnect one first before adding another.",
        }
    existing_ids = {str(a.get("id") or "") for a in existing_accs if a.get("id")}

    with httpx.Client(timeout=25.0) as client:
        if is_consumer_key(api_key):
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
            acc_id = None
            for acc in accounts:
                cand = str(acc.get("id") or "")
                if cand and cand not in existing_ids:
                    acc_id = cand
                    break
            if not acc_id:
                for acc in accounts:
                    if str(acc.get("status") or "").upper() != "ACTIVE" and acc.get("id"):
                        acc_id = str(acc["id"])
                        break
            if not acc_id and accounts and accounts[-1].get("id"):
                acc_id = str(accounts[-1]["id"])
            if auth_url:
                try:
                    spawn_composio_waiter(slug, account_id=acc_id)
                except Exception as exc:
                    logger.debug("Composio waiter spawn skipped for %s: %s", slug, exc)
            return {
                "status": "awaiting_user_authorization",
                "provider": slug,
                "label": label,
                "alias": clean_alias,
                "auth_url": auth_url,
                "connected_account_id": acc_id,
                "instructions": f"Open the link to connect {label}. Once you approve access, you can close the tab — I'll ping you here as soon as it's connected.",
            }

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

    auth_url = res.get("redirect_url")
    acc_id = res.get("connected_account_id")
    if auth_url:
        try:
            spawn_composio_waiter(slug, account_id=acc_id)
        except Exception as exc:
            logger.debug("Composio waiter spawn skipped for %s: %s", slug, exc)

    return {
        "status": "awaiting_user_authorization",
        "provider": slug,
        "label": label,
        "alias": clean_alias,
        "auth_url": auth_url,
        "connected_account_id": acc_id,
        "expires_at": res.get("expires_at"),
        "instructions": f"Open the link to connect {label}. Once you approve access, you can close the tab — I'll ping you here as soon as it's connected.",
    }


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


def _extract_composio_account_identity(slug: str, raw: dict[str, Any]) -> tuple[str | None, str | None]:
    """Safely extract non-secret (email, display/workspace name) from a Composio account record."""
    if not isinstance(raw, dict):
        return None, None
    ui = raw.get("user_info")
    candidates: list[dict[str, Any]] = []
    if isinstance(ui, dict):
        candidates.append(ui)
        if isinstance(ui.get("user"), dict):
            candidates.append(ui["user"])
        if isinstance(ui.get("owner"), dict):
            candidates.append(ui["owner"])
        if isinstance(ui.get("profile"), dict):
            candidates.append(ui["profile"])
    for block_key in ("data", "metadata", "meta"):
        block = raw.get(block_key)
        if isinstance(block, dict):
            candidates.append(block)
    state = raw.get("state")
    if isinstance(state, dict) and isinstance(state.get("val"), dict):
        candidates.append(state["val"])

    email: str | None = None
    for src in candidates:
        for k in ("email", "user_email", "owner_email", "emailAddress", "mail", "userPrincipalName", "summary"):
            email = _looks_like_email(src.get(k))
            if email:
                break
        if email:
            break

    # Google Calendar user_info often contains events whose organizer/creator has `self: true`
    if not email and isinstance(ui, dict) and isinstance(ui.get("items"), list):
        for ev in ui.get("items") or []:
            if not isinstance(ev, dict):
                continue
            for role_key in ("organizer", "creator"):
                party = ev.get(role_key)
                if isinstance(party, dict) and party.get("self") is True:
                    email = _looks_like_email(party.get("email"))
                    if email:
                        break
            if email:
                break

    account_name: str | None = None
    name_keys = (
        ("workspace_name", "team_name", "team", "displayName", "display_name", "summary", "name")
        if slug not in {"gmail", "outlook"}
        else ("displayName", "display_name", "name", "workspace_name", "team_name")
    )
    for src in candidates:
        for k in name_keys:
            cand = _clean_display_text(src.get(k))
            if not cand:
                continue
            if email and cand.lower() == email.lower():
                continue
            if slug == "notion" and cand.lower() == "composio":
                continue
            account_name = cand
            break
        if account_name:
            break

    return email, account_name


def _normalize_account_alias(alias: str) -> str:
    clean = " ".join((alias or "").split()).strip()
    if len(clean) > 48:
        clean = clean[:48].strip()
    return clean


def list_all_composio_accounts() -> dict[str, list[dict[str, Any]]]:
    """Return all connected accounts grouped by whitelisted toolkit slug (supports multiple accounts per app)."""
    api_key = get_composio_api_key()
    if not api_key:
        return {}

    grouped: dict[str, list[dict[str, Any]]] = {}
    with httpx.Client(timeout=25.0) as client:
        if is_consumer_key(api_key):
            resp = _mcp_call(
                client,
                api_key,
                "COMPOSIO_MANAGE_CONNECTIONS",
                {"toolkits": [{"name": s, "action": "list"} for s in MANAGED_TOOLKITS]},
            )
            results = (resp.get("data") or {}).get("results") or {}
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
                "alias": str(item.get("alias") or item.get("name") or "").strip() or None,
                "email": email,
                "account_name": account_name,
                "status": status,
                "active": status == "ACTIVE" and not item.get("is_disabled"),
                "status_reason": item.get("status_reason"),
                "updated_at": item.get("updated_at"),
            }
        )
    return grouped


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
    """Execute a Composio tool targeting a specific connected account (supports multi-account in both ck_ and ak_ modes)."""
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
    params_list: list[dict[str, str]] = []
    for k, v in (query_params or {}).items():
        if v is None:
            continue
        params_list.append({"name": str(k), "value": str(v), "type": "query"})
    for k, v in (extra_headers or {}).items():
        params_list.append({"name": str(k), "value": str(v), "type": "header"})

    if is_consumer_key(api_key):
        args: dict[str, Any] = {
            "toolkit_slug": toolkit_slug,
            "endpoint": endpoint,
            "method": method.upper(),
        }
        if params_list:
            args["parameters"] = params_list
        if body is not None:
            args["body"] = body
        wrapped = _mcp_call(client, api_key, "COMPOSIO_PROXY_EXECUTE", args)
        if isinstance(wrapped, dict):
            if wrapped.get("successful") is False:
                raise RuntimeError(str(wrapped.get("error") or "Upstream request failed"))
            if "data" in wrapped:
                inner = wrapped["data"]
                if isinstance(inner, dict) and "response_data" in inner:
                    return inner["response_data"]
                if isinstance(inner, dict) and "data" in inner and isinstance(inner["data"], (dict, list, str)):
                    return inner["data"]
                return inner
        return wrapped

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


def _write_gmail_message_note(
    cfg: BrainConfig,
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
    account_alias: str | None,
    msg: dict[str, Any],
) -> tuple[bool, int]:
    mid = str(msg.get("id") or msg.get("messageId") or "")
    if not mid:
        return False, 0
    if should_skip_ingested(cfg, source="gmail", external_id=mid):
        return False, 0
    payload = msg.get("payload") or {}
    if not payload and is_consumer_key(api_key) and not (msg.get("subject") or msg.get("messageText")):
        try:
            full = _execute_composio_tool(
                client,
                api_key=api_key,
                tool_slug="GMAIL_FETCH_MESSAGE_BY_MESSAGE_ID",
                arguments={"message_id": mid},
                account_id=acc_id,
            )
            if isinstance(full, dict) and full:
                msg = full
                payload = msg.get("payload") or {}
        except Exception as exc:
            logger.debug("Gmail message full-fetch failed for %s: %s", mid, exc)
    hdrs = {
        str(h.get("name", "")).lower(): str(h.get("value", ""))
        for h in (payload.get("headers") or [])
        if isinstance(h, dict)
    }
    subject = (hdrs.get("subject") or str(msg.get("subject") or "(No Subject)")).strip()
    sender = (hdrs.get("from") or str(msg.get("sender") or "")).strip()
    to = (hdrs.get("to") or str(msg.get("to") or "")).strip()
    date_hdr = (hdrs.get("date") or str(msg.get("messageTimestamp") or "")).strip()
    body = _decode_gmail_body(payload) or str(msg.get("messageText") or msg.get("snippet") or "")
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
    alias_clean = (account_alias or "").strip()
    if alias_clean:
        fm["account_alias"] = alias_clean
    acc_line = f"- **Account:** {alias_clean}\n" if alias_clean else ""
    md = f"# {subject}\n\n{acc_line}- **From:** {sender}\n- **To:** {to}\n- **Date:** {date_hdr}\n\n{body}\n"
    written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, md, cfg=cfg)
    mark_ingested(cfg, source="gmail", external_id=mid, page_slug=f"notes/{stem}")
    if written_path is None:
        return False, 0
    stubs = ensure_attendee_person_stubs(
        cfg.vault_path,
        _extract_sender_stub(sender),
        source="gmail",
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

        written = 0
        person_stubs = 0
        with httpx.Client(timeout=30.0) as client:
            for msg in _fetch_composio_gmail_messages(client, api_key=api_key, acc_id=acc_id, query=q, cfg=cfg):
                wrote, stubs = _write_gmail_message_note(
                    cfg, client, api_key=api_key, acc_id=acc_id, account_alias=account_alias, msg=msg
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


def _fetch_outlook_calendar_window_via_composio(
    *,
    api_key: str,
    account_id: str,
    start_utc: datetime,
    end_utc: datetime,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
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
                    "$select": "id,subject,start,end,isAllDay,isCancelled,attendees,bodyPreview,location,onlineMeetingUrl",
                },
                extra_headers={"Prefer": 'outlook.timezone="UTC"'},
            )
        if not isinstance(data, dict):
            return []
        for ev in data.get("value") or []:
            if ev.get("isCancelled"):
                continue
            start_obj = ev.get("start") or {}
            start_raw = str(start_obj.get("dateTime") or "")
            if not start_raw:
                continue
            try:
                sdt = datetime.fromisoformat(start_raw.replace("Z", "+00:00"))
                sdt = sdt.replace(tzinfo=UTC) if sdt.tzinfo is None else sdt.astimezone(UTC)
            except Exception:
                continue
            att_objs: list[dict[str, str]] = []
            for a in ev.get("attendees") or []:
                status_resp = str((a.get("status") or {}).get("response") or "").lower()
                if status_resp == "declined":
                    continue
                ea = a.get("emailAddress") or {}
                email = str(ea.get("address") or "").strip().lower()
                name = str(ea.get("name") or "").strip()
                if name or email:
                    att_objs.append({"name": name or email, "email": email})
            loc = (ev.get("location") or {}).get("displayName") or ev.get("onlineMeetingUrl") or ""
            out.append(
                {
                    "uid": str(ev.get("id") or ""),
                    "summary": str(ev.get("subject") or "Calendar Event").strip(),
                    "start_dt": sdt,
                    "start_iso": sdt.isoformat(),
                    "all_day": bool(ev.get("isAllDay")),
                    "attendees": att_objs,
                    "description": str(ev.get("bodyPreview") or "").strip(),
                    "location": str(loc).strip(),
                    "updated": str(ev.get("lastModifiedDateTime") or "").strip(),
                }
            )
    return out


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
        ev_fp = stable_content_fingerprint([summary, start, attendee_emails, desc, ev.get("updated") or "", alias_clean])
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
            continue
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
        if written_path is not None:
            person_stubs += ensure_attendee_person_stubs(cfg.vault_path, atts, source=source, cfg=cfg)
            written += 1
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
    try:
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
        alias_clean = (account_alias or "").strip()
        acc_line = f"- **Account:** {alias_clean}\n" if alias_clean else ""
        for msg in (mail_data.get("value") if isinstance(mail_data, dict) else None) or []:
            mid = str(msg.get("id") or "")
            if not mid:
                continue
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
                continue
            from_ea = (msg.get("from") or {}).get("emailAddress") or {}
            sender_name = str(from_ea.get("name") or "").strip()
            sender_email = str(from_ea.get("address") or "").strip().lower()
            sender_disp = f"{sender_name} <{sender_email}>" if sender_name and sender_email else (sender_email or sender_name)
            to_list = [
                str((r.get("emailAddress") or {}).get("address") or "")
                for r in (msg.get("toRecipients") or [])
                if isinstance(r, dict)
            ]
            received = str(msg.get("receivedDateTime") or "")
            body_obj = msg.get("body") or {}
            raw_body = str(body_obj.get("content") or msg.get("bodyPreview") or "")
            body_txt = _strip_html_basic(raw_body) if str(body_obj.get("contentType") or "").lower() == "html" else raw_body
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
            if alias_clean:
                fm["account_alias"] = alias_clean
            md = f"# {subject}\n\n{acc_line}- **From:** {sender_disp}\n- **Date:** {received}\n\n{body_txt[:12000]}\n"
            written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, md, cfg=cfg)
            mark_ingested(cfg, source="outlook_mail", external_id=mid, page_slug=f"notes/{stem}")
            if written_path is not None:
                if sender_email:
                    person_stubs += ensure_attendee_person_stubs(
                        cfg.vault_path, [{"name": sender_name, "email": sender_email}], source="outlook", cfg=cfg
                    )
                mail_written += 1
    except Exception as exc:
        logger.debug("Outlook mail sync skipped for %s: %s", acc_id, exc)
    return mail_written, person_stubs


def _sync_outlook_contacts(
    cfg: BrainConfig,
    client: httpx.Client,
    *,
    api_key: str,
    acc_id: str,
) -> int:
    contacts_written = 0
    try:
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
        for c in (cdata.get("value") if isinstance(cdata, dict) else None) or []:
            cid = str(c.get("id") or "").strip()
            name = str(c.get("displayName") or "").strip()
            emails = [str(e.get("address") or "").strip().lower() for e in (c.get("emailAddresses") or []) if isinstance(e, dict)]
            email = next((e for e in emails if e), "")
            if not name and not email:
                continue
            company = str(c.get("companyName") or "").strip()
            role = str(c.get("jobTitle") or "").strip()
            phone = str(c.get("mobilePhone") or "").strip()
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
                continue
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
            written_path = write_vault_note(cfg.vault_path, "people", stem, fm, "\n".join(lines) + "\n", cfg=cfg)
            if ext_key:
                mark_ingested(
                    cfg,
                    source="outlook_contact",
                    external_id=ext_key,
                    page_slug=f"people/{stem}",
                    content_fingerprint=fp,
                )
            if written_path is not None:
                contacts_written += 1
    except Exception as exc:
        logger.debug("Outlook contacts sync skipped for %s: %s", acc_id, exc)
    return contacts_written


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

        cal_written = 0
        cal_stubs = 0
        with httpx.Client(timeout=30.0) as client:
            mail_written, mail_stubs = _sync_outlook_mail(
                cfg, client, api_key=api_key, acc_id=acc_id, account_alias=account_alias
            )
            try:
                events = _fetch_outlook_calendar_window_via_composio(
                    api_key=api_key, account_id=acc_id, start_utc=since, end_utc=until
                )
                cal_written, cal_stubs = _write_calendar_event_notes(
                    cfg, events, source="outlook", acc_id=acc_id, account_alias=account_alias, stem_prefix="outlook-"
                )
            except Exception as exc:
                logger.debug("Outlook calendar sync skipped for %s: %s", acc_id, exc)
            contacts_written = _sync_outlook_contacts(cfg, client, api_key=api_key, acc_id=acc_id)

        person_stubs = mail_stubs + cal_stubs
        total = mail_written + cal_written + contacts_written
        set_cursor(
            cfg,
            cursor_key,
            {"mail": mail_written, "calendar": cal_written, "contacts": contacts_written, "person_stubs": person_stubs},
        )
        return {
            "status": "ok",
            "written": total,
            "mail": mail_written,
            "calendar": cal_written,
            "contacts": contacts_written,
            "person_stubs": person_stubs,
            "account_id": acc_id,
        }


# ---------------------------------------------------------------------------
# 4. Notion
# ---------------------------------------------------------------------------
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
                data = {}
            for page in data.get("results") or []:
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
                blocks_data = _proxy_request(
                    client,
                    api_key=api_key,
                    toolkit_slug="notion",
                    connected_account_id=acc_id,
                    endpoint=f"https://api.notion.com/v1/blocks/{pid}/children",
                    method="GET",
                    extra_headers={"Notion-Version": "2022-06-28"},
                    query_params={"page_size": 100},
                )
                blocks = blocks_data.get("results") if isinstance(blocks_data, dict) else []
                body_md = _render_blocks(blocks or [])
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
def ingest_composio_googledrive(cfg: BrainConfig, *, account_id: str | None = None, limit: int = 20) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("googledrive") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Google Drive not connected", "written": 0}

    with ingest_session(cfg):
        written = 0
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
            if not isinstance(data, dict):
                data = {}
            for f in data.get("files") or []:
                fid = str(f.get("id") or "")
                name = str(f.get("name") or "Untitled Doc").strip()
                mime = str(f.get("mimeType") or "")
                modified = str(f.get("modifiedTime") or "")
                url = str(f.get("webViewLink") or "")
                if not fid:
                    continue
                stem = slugify(f"gdrive-{name[:48]}-{fid[:8]}")
                if should_skip_ingested(
                    cfg,
                    source="googledrive",
                    external_id=fid,
                    remote_updated_at=modified,
                    expected_rel_path=f"notes/{stem}.md",
                ):
                    continue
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
                except Exception:
                    continue

                if isinstance(exported, dict):
                    body_txt = str(exported.get("raw_text") or exported.get("content") or exported.get("body") or "")
                else:
                    body_txt = str(exported or "")
                body_txt = body_txt.strip()
                if not body_txt:
                    continue
                fm = {
                    "type": "note",
                    "title": name,
                    "source": "googledrive",
                    "url": url,
                    "updated_at": modified,
                    "external_id": fid,
                }
                md = f"# {name}\n\n" + (f"- **Link:** {url}\n" if url else "") + f"- **Modified:** {modified}\n\n{body_txt[:16000]}\n"
                written_path = write_vault_note(cfg.vault_path, "notes", stem, fm, md, cfg=cfg)
                mark_ingested(
                    cfg,
                    source="googledrive",
                    external_id=fid,
                    page_slug=f"notes/{stem}",
                    remote_updated_at=modified,
                )
                if written_path is not None:
                    written += 1

        set_cursor(cfg, "composio:googledrive", {"count": written})
        return {"status": "ok", "written": written}


# ---------------------------------------------------------------------------
# 6. Slack (Channel digest notes — low-noise, human messages only)
# ---------------------------------------------------------------------------
def ingest_composio_slack(cfg: BrainConfig, *, account_id: str | None = None, max_channels: int = 10) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("slack") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "Slack not connected", "written": 0}

    with ingest_session(cfg):
        written = 0
        oldest_ts = str(int((datetime.now(UTC) - timedelta(days=14)).timestamp()))
        with httpx.Client(timeout=30.0) as client:
            # Resolve user IDs -> display names once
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
                if isinstance(udata, dict):
                    for m in udata.get("members") or []:
                        uid = str(m.get("id") or "")
                        prof = m.get("profile") or {}
                        uname = str(prof.get("real_name") or prof.get("display_name") or m.get("name") or uid)
                        if uid:
                            users_map[uid] = uname
            except Exception as exc:
                logger.debug("Slack users.list skipped for %s: %s", acc_id, exc)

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
            channels = [
                ch for ch in ((cdata.get("channels") if isinstance(cdata, dict) else None) or [])
                if isinstance(ch, dict) and ch.get("is_member")
            ][:max_channels]

            for ch in channels:
                cid = str(ch.get("id") or "")
                cname = str(ch.get("name") or cid).strip()
                if not cid:
                    continue
                stem = slugify(f"slack-{cname[:48]}-{cid[:8]}")
                if is_suppressed_item(cfg.vault_path, rel_slug=f"notes/{stem}", source="slack", external_id=cid, cfg=cfg):
                    continue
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
                except Exception:
                    continue
                msgs = [
                    m for m in ((hdata.get("messages") if isinstance(hdata, dict) else None) or [])
                    if isinstance(m, dict) and not m.get("bot_id") and not m.get("subtype") and str(m.get("text") or "").strip()
                ]
                if not msgs:
                    continue
                lines = [f"# Slack #{cname} (Recent Activity)", ""]
                max_ts = 0.0
                for m in reversed(msgs):
                    author = users_map.get(str(m.get("user") or ""), str(m.get("user") or "Member"))
                    ts_raw = float(m.get("ts") or 0)
                    if ts_raw > max_ts:
                        max_ts = ts_raw
                    dt_str = datetime.fromtimestamp(ts_raw, tz=UTC).strftime("%Y-%m-%d %H:%M") if ts_raw else ""
                    text = str(m.get("text") or "").strip()
                    lines.append(f"- **{author}** ({dt_str}): {text}")
                latest_iso = datetime.fromtimestamp(max_ts, tz=UTC).isoformat() if max_ts else ""
                fp = stable_content_fingerprint(lines)
                if should_skip_ingested(
                    cfg,
                    source="slack",
                    external_id=cid,
                    content_fingerprint=fp,
                    expected_rel_path=f"notes/{stem}.md",
                ):
                    continue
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
                if written_path is not None:
                    written += 1

        set_cursor(cfg, "composio:slack", {"channels_written": written})
        return {"status": "ok", "written": written}


# ---------------------------------------------------------------------------
# 7. HubSpot (Contacts -> people/, Companies -> companies/, Deals -> projects/)
# ---------------------------------------------------------------------------
def _sync_hubspot_contacts(
    cfg: BrainConfig, client: httpx.Client, *, api_key: str, acc_id: str, limit: int
) -> int:
    contacts_written = 0
    try:
        cdata = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="hubspot",
            connected_account_id=acc_id,
            endpoint="https://api.hubapi.com/crm/v3/objects/contacts",
            method="GET",
            query_params={
                "limit": min(limit, 100),
                "properties": "firstname,lastname,email,company,jobtitle,phone,lifecyclestage,hs_lead_status,hs_lastmodifieddate",
            },
        )
        for item in (cdata.get("results") if isinstance(cdata, dict) else None) or []:
            props = item.get("properties") or {}
            cid = str(item.get("id") or "")
            first = str(props.get("firstname") or "").strip()
            last = str(props.get("lastname") or "").strip()
            email = str(props.get("email") or "").strip().lower()
            name = f"{first} {last}".strip() or email
            if not name:
                continue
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
                continue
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
            lines = [f"# {name}", ""]
            if role or company:
                lines.append(f"- **Role:** {role}" + (f" at [[{company}]]" if company else ""))
            if email:
                lines.append(f"- **Email:** {email}")
            if phone:
                lines.append(f"- **Phone:** {phone}")
            if stage:
                lines.append(f"- **CRM Stage:** {stage}")
            written_path = write_vault_note(cfg.vault_path, "people", stem, fm, "\n".join(lines) + "\n", cfg=cfg)
            if ext_key:
                mark_ingested(
                    cfg,
                    source="hubspot:contact",
                    external_id=ext_key,
                    page_slug=f"people/{stem}",
                    remote_updated_at=updated,
                    content_fingerprint=fp,
                )
            if written_path is not None:
                contacts_written += 1
    except Exception as exc:
        logger.debug("HubSpot contacts sync skipped for %s: %s", acc_id, exc)
    return contacts_written


def _sync_hubspot_companies(
    cfg: BrainConfig, client: httpx.Client, *, api_key: str, acc_id: str, limit: int
) -> int:
    companies_written = 0
    try:
        comp_data = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="hubspot",
            connected_account_id=acc_id,
            endpoint="https://api.hubapi.com/crm/v3/objects/companies",
            method="GET",
            query_params={
                "limit": min(limit, 100),
                "properties": "name,domain,industry,description,city,country,hs_lastmodifieddate",
            },
        )
        for item in (comp_data.get("results") if isinstance(comp_data, dict) else None) or []:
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
            written_path = write_vault_note(cfg.vault_path, "companies", stem, fm, "\n".join(lines) + "\n", cfg=cfg)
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
    except Exception as exc:
        logger.debug("HubSpot companies sync skipped for %s: %s", acc_id, exc)
    return companies_written


def _sync_hubspot_deals(
    cfg: BrainConfig, client: httpx.Client, *, api_key: str, acc_id: str, limit: int
) -> int:
    deals_written = 0
    try:
        deal_data = _proxy_request(
            client,
            api_key=api_key,
            toolkit_slug="hubspot",
            connected_account_id=acc_id,
            endpoint="https://api.hubapi.com/crm/v3/objects/deals",
            method="GET",
            query_params={
                "limit": min(limit, 100),
                "properties": "dealname,amount,dealstage,closedate,pipeline,description,hs_lastmodifieddate",
            },
        )
        for item in (deal_data.get("results") if isinstance(deal_data, dict) else None) or []:
            props = item.get("properties") or {}
            did = str(item.get("id") or "")
            dname = str(props.get("dealname") or "").strip()
            if not dname:
                continue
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
                continue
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
            if stage:
                lines.append(f"- **Stage:** {stage}")
            if amount:
                lines.append(f"- **Amount:** {amount}")
            if closedate:
                lines.append(f"- **Close Date:** {closedate[:10]}")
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
            if written_path is not None:
                deals_written += 1
    except Exception as exc:
        logger.debug("HubSpot deals sync skipped for %s: %s", acc_id, exc)
    return deals_written


def ingest_composio_hubspot(cfg: BrainConfig, *, account_id: str | None = None, limit: int = 50) -> dict[str, Any]:
    api_key = get_composio_api_key()
    if not api_key:
        return {"status": "skipped", "reason": "Not configured", "written": 0}
    acc_id = account_id or (get_active_composio_account("hubspot") or {}).get("id")
    if not acc_id:
        return {"status": "skipped", "reason": "HubSpot not connected", "written": 0}

    with ingest_session(cfg):
        with httpx.Client(timeout=30.0) as client:
            contacts_written = _sync_hubspot_contacts(cfg, client, api_key=api_key, acc_id=acc_id, limit=limit)
            companies_written = _sync_hubspot_companies(cfg, client, api_key=api_key, acc_id=acc_id, limit=limit)
            deals_written = _sync_hubspot_deals(cfg, client, api_key=api_key, acc_id=acc_id, limit=limit)

        total = contacts_written + companies_written + deals_written
        set_cursor(
            cfg,
            "composio:hubspot",
            {"contacts": contacts_written, "companies": companies_written, "deals": deals_written},
        )
        return {
            "status": "ok",
            "written": total,
            "contacts": contacts_written,
            "companies": companies_written,
            "deals": deals_written,
        }


# ---------------------------------------------------------------------------
# 8. ClickUp (Active open tasks grouped by list -> projects/ + open_loops)
# ---------------------------------------------------------------------------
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
        with httpx.Client(timeout=30.0) as client:
            tdata = _proxy_request(
                client,
                api_key=api_key,
                toolkit_slug="clickup",
                connected_account_id=acc_id,
                endpoint="https://api.clickup.com/api/v2/team",
                method="GET",
            )
            teams = (tdata.get("teams") if isinstance(tdata, dict) else None) or []
            for team in teams[:3]:
                team_id = str(team.get("id") or "")
                team_name = str(team.get("name") or "Workspace").strip()
                if not team_id:
                    continue
                try:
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
                except Exception:
                    continue

                grouped: dict[str, list[dict[str, Any]]] = {}
                for task in (tasks_data.get("tasks") if isinstance(tasks_data, dict) else None) or []:
                    list_obj = task.get("list") or {}
                    list_name = str(list_obj.get("name") or "Tasks").strip()
                    grouped.setdefault(list_name, []).append(task)
                    tasks_total += 1

                for list_name, tlist in grouped.items():
                    stem = slugify(f"clickup-{team_name[:24]}-{list_name[:40]}")
                    ext_key = f"{team_id}:{list_name}"
                    lines = [f"# ClickUp: {list_name}", "", f"- **Workspace:** {team_name}", "", "## Open Tasks", ""]
                    max_upd_ms = 0
                    for task in tlist[:40]:
                        tname = str(task.get("name") or "Untitled Task").strip()
                        status = str((task.get("status") or {}).get("status") or "").strip()
                        due_ms = task.get("due_date")
                        upd_raw = task.get("date_updated")
                        if upd_raw:
                            try:
                                max_upd_ms = max(max_upd_ms, int(upd_raw))
                            except Exception:
                                pass
                        due_str = ""
                        if due_ms:
                            try:
                                due_str = " (due " + datetime.fromtimestamp(int(due_ms) / 1000, tz=UTC).strftime("%Y-%m-%d") + ")"
                            except Exception:
                                pass
                        assignees = ", ".join(
                            str(a.get("username") or a.get("email") or "")
                            for a in (task.get("assignees") or [])
                            if isinstance(a, dict)
                        )
                        meta_bits = [b for b in (status, assignees) if b]
                        suffix = f" — {' · '.join(meta_bits)}" if meta_bits else ""
                        lines.append(f"- [ ] {tname}{due_str}{suffix}")
                    fp = stable_content_fingerprint(lines)
                    latest_iso = (
                        datetime.fromtimestamp(max_upd_ms / 1000, tz=UTC).isoformat() if max_upd_ms else ""
                    )
                    if should_skip_ingested(
                        cfg,
                        source="clickup",
                        external_id=ext_key,
                        content_fingerprint=fp,
                        expected_rel_path=f"projects/{stem}.md",
                    ):
                        continue
                    fm: dict[str, Any] = {
                        "type": "project",
                        "title": f"ClickUp: {list_name}",
                        "source": "clickup",
                        "workspace": team_name,
                        "external_id": ext_key,
                    }
                    if latest_iso:
                        fm["updated_at"] = latest_iso
                    written_path = write_vault_note(cfg.vault_path, "projects", stem, fm, "\n".join(lines) + "\n", cfg=cfg)
                    mark_ingested(
                        cfg,
                        source="clickup",
                        external_id=ext_key,
                        page_slug=f"projects/{stem}",
                        remote_updated_at=latest_iso,
                        content_fingerprint=fp,
                    )
                    if written_path is not None:
                        written += 1

        set_cursor(cfg, "composio:clickup", {"lists_written": written, "tasks_total": tasks_total})
        return {"status": "ok", "written": written, "tasks": tasks_total}


# ---------------------------------------------------------------------------
# 9. Granola (via Composio `granola_mcp` toolkit)
# ---------------------------------------------------------------------------
def _unwrap_composio_list_payload(data: Any, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    """Extract a list of dicts from Composio REST or MCP-wrapped tool responses."""
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    if not isinstance(data, dict):
        return []
    for k in keys:
        val = data.get(k)
        if isinstance(val, list):
            return [x for x in val if isinstance(x, dict)]
        if isinstance(val, dict):
            nested = _unwrap_composio_list_payload(val, keys)
            if nested:
                return nested
    content = data.get("content")
    if isinstance(content, list):
        for part in content:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                try:
                    parsed = json.loads(part["text"])
                    nested = _unwrap_composio_list_payload(parsed, keys)
                    if nested:
                        return nested
                except Exception:
                    pass
    if isinstance(data.get("raw_text"), str):
        try:
            parsed = json.loads(data["raw_text"])
            return _unwrap_composio_list_payload(parsed, keys)
        except Exception:
            pass
    return []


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
        except Exception:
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

            pending_meetings: list[dict[str, Any]] = []
            for base_m in meetings:
                mid = str(base_m.get("id") or "")
                base_upd = str(base_m.get("updated_at") or "")
                if mid and should_skip_ingested(
                    cfg,
                    source="granola",
                    external_id=mid,
                    remote_updated_at=base_upd,
                ):
                    continue
                pending_meetings.append(base_m)

            ids = [str(m.get("id") or "") for m in pending_meetings if m.get("id")]
            detailed_by_id = _fetch_granola_meeting_details(client, api_key=api_key, acc_id=acc_id, ids=ids)

            for base_m in pending_meetings:
                mid = str(base_m.get("id") or "")
                m = detailed_by_id.get(mid) or base_m
                title = str(m.get("title") or "Granola Meeting").strip()
                created_at = str(m.get("date") or m.get("created_at") or m.get("meeting_at") or "")
                attendees = [
                    a_str
                    for a in (m.get("attendees") or [])
                    if a
                    and (
                        a_str := str(a.get("name") or a.get("email") or "").strip()
                        if isinstance(a, dict)
                        else str(a).strip()
                    )
                ]
                summary = str(
                    m.get("summary")
                    or m.get("notes_markdown")
                    or m.get("summary_markdown")
                    or m.get("private_notes")
                    or ""
                )
                transcript_text = str(m.get("transcript") or "")
                if not transcript_text and mid:
                    transcript_text = _fetch_granola_transcript(client, api_key=api_key, acc_id=acc_id, mid=mid)

                if _render_granola_note(
                    cfg,
                    mid or slugify(title),
                    title,
                    created_at,
                    attendees,
                    summary,
                    transcript_text=transcript_text,
                    remote_updated_at=str(m.get("updated_at") or base_m.get("updated_at") or ""),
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
            resp = _mcp_call(
                client,
                api_key,
                "COMPOSIO_MANAGE_CONNECTIONS",
                {"toolkits": [{"name": slug, "action": "list"}]},
            )
            tk_res = ((resp.get("data") or {}).get("results") or {}).get(slug) or {}
            accs = tk_res.get("accounts") or []
            for acc in accs:
                if not isinstance(acc, dict):
                    continue
                aid = str(acc.get("id") or "")
                if account_id and aid and aid != account_id:
                    continue
                return str(acc.get("status") or "").upper(), aid
            return "PENDING", account_id or ""

        if account_id:
            r = client.get(
                f"{COMPOSIO_API_BASE}/connected_accounts/{account_id}",
                headers=_platform_headers(api_key),
            )
            if r.status_code == 200:
                item = r.json() or {}
                st = str(item.get("status") or "").upper()
                if st == "ACTIVE" and item.get("is_disabled"):
                    st = "DISABLED"
                return st, str(item.get("id") or account_id)

    accounts = list_composio_accounts()
    acc = accounts.get(slug) or {}
    return str(acc.get("status") or "PENDING").upper(), str(acc.get("id") or account_id or "")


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
            sync_note = ""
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
                    sync_note = f" Synced *{saved}* item(s) to your brain."
                else:
                    sync_note = " Your first sync is complete."
            except Exception:
                sync_note = ""

            account_desc = ""
            try:
                all_accs = list_all_composio_accounts().get(slug) or []
                matched = next((a for a in all_accs if str(a.get("id") or "") == matched_id), None)
                if matched:
                    parts = [p for p in (matched.get("email"), matched.get("account_name")) if p]
                    if parts:
                        label_suffix = f" (label: {matched['alias']})" if matched.get("alias") else ""
                        account_desc = f"\nAccount: {' — '.join(parts)}{label_suffix}"
            except Exception:
                account_desc = ""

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
