from __future__ import annotations

import base64
import hashlib
import hmac
import html
import logging
import os
import re
import secrets
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

import httpx
from mcp.client.auth import OAuthClientProvider, TokenStorage
from mcp.shared.auth import OAuthClientInformationFull, OAuthClientMetadata, OAuthToken
from pydantic import AnyUrl

from tuikbrain.connectors.creds import load_cred, save_cred
from tuikbrain.connectors.oauth_relay import _resolve_agent_env_path

logger = logging.getLogger(__name__)

_URL_RE = re.compile(r"https?://[^\s<>\"']+")


def _load_relay_config() -> tuple[str, str]:
    """Read optional 1-tap OAuth relay URL and secret from env or profile .env."""
    relay_url = os.environ.get("TUIK_RELAY_URL", "").strip()
    relay_secret = (
        os.environ.get("TUIK_RELAY_OAUTH_SECRET", "").strip()
        or os.environ.get("TUIK_RELAY_SECRET", "").strip()
    )
    if not (relay_url and relay_secret):
        env_path = _resolve_agent_env_path()
        if env_path is not None and env_path.exists():
            try:
                parsed: dict[str, str] = {}
                for raw_line in env_path.read_text(encoding="utf-8").splitlines():
                    line = raw_line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    parsed[k.strip()] = v.strip().strip('"').strip("'")
                if not relay_url:
                    relay_url = parsed.get("TUIK_RELAY_URL", "").strip()
                if not relay_secret:
                    relay_secret = (
                        parsed.get("TUIK_RELAY_OAUTH_SECRET", "").strip()
                        or parsed.get("TUIK_RELAY_SECRET", "").strip()
                    )
            except OSError as exc:
                logger.debug("Failed reading relay config from %s: %s", env_path, exc)
    if not relay_url or not relay_secret:
        return "", ""
    clean_url = relay_url.rstrip("/")
    parsed_url = urlparse(clean_url)
    if parsed_url.scheme == "https" and parsed_url.netloc:
        return clean_url, relay_secret
    if parsed_url.scheme == "http" and parsed_url.hostname in {"127.0.0.1", "localhost", "::1"}:
        return clean_url, relay_secret
    logger.warning("Ignoring invalid TUIK_RELAY_URL (must use https://): %s", relay_url)
    return "", ""


def _register_relay_state(
    relay_url: str,
    relay_secret: str,
    *,
    state: str,
    provider: str,
    http_client_cls: Any = httpx.Client,
) -> str | None:
    """Register an OAuth state with the optional 1-tap relay; returns poll_secret on success or None."""
    try:
        with http_client_cls(timeout=15.0) as client:
            resp = client.post(
                f"{relay_url}/oauth/register",
                headers={"Authorization": f"Bearer {relay_secret}"},
                json={"state": state, "provider": provider},
            )
            resp.raise_for_status()
            body = resp.json() if hasattr(resp, "json") else {}
            if isinstance(body, dict) and body.get("poll_secret"):
                return str(body["poll_secret"]).strip()
            return relay_secret
    except Exception as exc:
        logger.warning("OAuth relay registration failed for %s; falling back to localhost flow: %s", provider, exc)
        return None


def poll_relay_oauth_callback(
    *,
    relay_url: str,
    state: str,
    poll_secret: str,
    provider: str,
    listen_seconds: int = 120,
    poll_interval_seconds: float = 2.0,
    http_client_cls: Any = httpx.Client,
) -> str | None:
    """Poll the 1-tap OAuth relay until the authorization code arrives or timeout elapses."""
    deadline = time.time() + max(0, listen_seconds)
    headers = {"Authorization": f"Bearer {poll_secret}"}
    with http_client_cls(timeout=15.0) as client:
        while True:
            resp = client.get(
                f"{relay_url}/oauth/poll",
                params={"state": state},
                headers=headers,
            )
            status_code = getattr(resp, "status_code", 200)
            if status_code == 200:
                data = resp.json() if hasattr(resp, "json") else {}
                if isinstance(data, dict):
                    err = str(data.get("error_description") or data.get("error") or "").strip()
                    if err:
                        raise RuntimeError(f"{provider.title()} sign-in did not complete: {err}")
                    code = str(data.get("code") or "").strip()
                    if code:
                        got_state = str(data.get("state") or state).strip()
                        if state and (not got_state or not hmac.compare_digest(got_state, state)):
                            raise ValueError(
                                "OAuth relay callback state did not match the active sign-in session."
                            )
                        return code
            elif status_code not in {202, 204, 404}:
                resp.raise_for_status()
            if time.time() >= deadline:
                return None
            if poll_interval_seconds > 0:
                time.sleep(poll_interval_seconds)


def pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def capture_local_oauth_callback(
    *,
    provider: str,
    redirect_port: int,
    auth_url: str,
    expected_state: str,
    listen_seconds: int = 120,
) -> str | None:
    """Listen briefly on localhost for an OAuth redirect, verify CSRF state, and return the code."""
    captured: dict[str, str] = {}
    safe_label = html.escape(provider.title())

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            qs = parse_qs(urlparse(self.path).query)
            captured["code"] = (qs.get("code") or [""])[0]
            captured["state"] = (qs.get("state") or [""])[0]
            captured["error"] = (qs.get("error_description") or qs.get("error") or [""])[0]
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Security-Policy", "default-src 'none'")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.end_headers()
            body = f"<h2>Tuik Brain {safe_label} OAuth complete. You can close this tab.</h2>"
            self.wfile.write(body.encode("utf-8"))

        def log_message(self, format: str, *args: Any) -> None:
            del format, args
            return

    server = HTTPServer(("127.0.0.1", redirect_port), Handler)
    server.timeout = 1.0
    print(f"Open this URL in your browser to connect {provider.title()}:\n\n{auth_url}\n")
    deadline = time.time() + listen_seconds
    try:
        while time.time() < deadline and not captured.get("code") and not captured.get("error"):
            server.handle_request()
    finally:
        server.server_close()

    if captured.get("error"):
        raise RuntimeError(f"{provider.title()} sign-in did not complete: {captured['error']}")
    code = captured.get("code") or ""
    if not code:
        return None
    got_state = captured.get("state") or ""
    if expected_state and (not got_state or not hmac.compare_digest(got_state, expected_state)):
        raise ValueError("OAuth callback state did not match the active sign-in session. Please try again.")
    return code


class FileTokenStorage(TokenStorage):
    def __init__(self, cred_name: str) -> None:
        self.cred_name = cred_name

    def _read(self) -> dict[str, Any]:
        return load_cred(self.cred_name) or {}

    def _write(self, data: dict[str, Any]) -> None:
        save_cred(self.cred_name, data)

    async def get_tokens(self) -> OAuthToken | None:
        raw = self._read().get("tokens")
        return OAuthToken.model_validate(raw) if raw else None

    async def set_tokens(self, tokens: OAuthToken) -> None:
        data = self._read()
        data["tokens"] = tokens.model_dump(mode="json")
        self._write(data)

    async def get_client_info(self) -> OAuthClientInformationFull | None:
        raw = self._read().get("client_info")
        return OAuthClientInformationFull.model_validate(raw) if raw else None

    async def set_client_info(self, client_info: OAuthClientInformationFull) -> None:
        data = self._read()
        data["client_info"] = client_info.model_dump(mode="json")
        self._write(data)


def has_mcp_oauth(cred_name: str) -> bool:
    saved = load_cred(cred_name) or {}
    tokens = saved.get("tokens") or {}
    return bool(tokens.get("access_token") or tokens.get("refresh_token"))


def discover_mcp_oauth(prm_url: str, default_resource: str, *, http_client_cls: Any = httpx.Client) -> dict[str, Any]:
    with http_client_cls(timeout=20.0) as client:
        prm = client.get(prm_url)
        prm.raise_for_status()
        prm_data = prm.json()
        auth_servers = prm_data.get("authorization_servers") or []
        if not auth_servers:
            raise RuntimeError(f"No authorization_servers in {prm_url}")
        issuer = str(auth_servers[0]).rstrip("/")
        meta_resp = client.get(f"{issuer}/.well-known/oauth-authorization-server")
        meta_resp.raise_for_status()
        meta = meta_resp.json()
        return {
            "resource": prm_data.get("resource") or default_resource,
            "issuer": issuer,
            "authorization_endpoint": meta["authorization_endpoint"],
            "token_endpoint": meta["token_endpoint"],
            "registration_endpoint": meta.get("registration_endpoint"),
        }


def _register_mcp_client(
    provider: str,
    cred_name: str,
    reg_ep: str | None,
    redirect_uri: str,
    *,
    load_cred_fn: Any = load_cred,
    save_cred_fn: Any = save_cred,
    http_client_cls: Any = httpx.Client,
) -> dict[str, Any]:
    existing = load_cred_fn(cred_name) or {}
    client_info = existing.get("client_info")
    if client_info and existing.get("registered_redirect_uri") == redirect_uri:
        return dict(client_info)
    if not reg_ep:
        raise RuntimeError(f"{provider} authorization server did not advertise a registration_endpoint.")
    with http_client_cls(timeout=20.0) as client:
        reg = client.post(
            reg_ep,
            json={
                "client_name": "Tuik Brain",
                "redirect_uris": [redirect_uri],
                "grant_types": ["authorization_code", "refresh_token"],
                "response_types": ["code"],
                "token_endpoint_auth_method": "none",
            },
        )
        reg.raise_for_status()
        client_info = reg.json()
    existing["client_info"] = client_info
    existing["registered_redirect_uri"] = redirect_uri
    save_cred_fn(cred_name, existing)
    return dict(client_info)


def start_mcp_oauth(
    *,
    provider: str,
    cred_name: str,
    pending_cred_name: str,
    prm_url: str,
    mcp_url: str,
    redirect_port: int,
    paste_mode: bool = True,
    listen_seconds: int = 120,
    api_key_hint: str = "",
    discover_fn: Any = None,
    load_cred_fn: Any = None,
    save_cred_fn: Any = None,
    http_client_cls: Any = None,
) -> dict[str, Any]:
    disc_impl = discover_fn or discover_mcp_oauth
    load_impl = load_cred_fn or load_cred
    save_impl = save_cred_fn or save_cred
    client_impl = http_client_cls or httpx.Client

    verifier, challenge = pkce_pair()
    state = secrets.token_urlsafe(16)

    redirect_uri = f"http://127.0.0.1:{redirect_port}/callback"
    relay_url, relay_secret = _load_relay_config()
    relay_poll_secret: str | None = None
    using_relay = False
    if relay_url and relay_secret:
        relay_poll_secret = _register_relay_state(
            relay_url,
            relay_secret,
            state=state,
            provider=provider,
            http_client_cls=client_impl,
        )
        if relay_poll_secret:
            redirect_uri = f"{relay_url}/oauth/callback"
            using_relay = True

    disc = disc_impl(prm_url, mcp_url)
    client_info = _register_mcp_client(
        provider,
        cred_name,
        disc.get("registration_endpoint"),
        redirect_uri,
        load_cred_fn=load_impl,
        save_cred_fn=save_impl,
        http_client_cls=client_impl,
    )

    params = {
        "response_type": "code",
        "client_id": client_info["client_id"],
        "redirect_uri": redirect_uri,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
        "state": state,
        "resource": disc["resource"],
    }
    auth_url = f"{disc['authorization_endpoint']}?{urlencode(params)}"
    pending_payload: dict[str, Any] = {
        "code_verifier": verifier,
        "state": state,
        "redirect_uri": redirect_uri,
        "token_endpoint": disc["token_endpoint"],
        "resource": disc["resource"],
        "client_id": client_info["client_id"],
    }
    if using_relay and relay_poll_secret:
        pending_payload["relay_url"] = relay_url
        pending_payload["relay_poll_secret"] = relay_poll_secret
    save_impl(pending_cred_name, pending_payload)

    if paste_mode:
        extra = f" {api_key_hint.strip()}" if api_key_hint.strip() else ""
        if using_relay:
            return {
                "status": "pending_oauth",
                "provider": f"{provider}_mcp",
                "auth_url": auth_url,
                "paste_mode": False,
                "relay_mode": True,
                "state": state,
                "next_step": (
                    f"Open the sign-in link in your browser and approve {provider.title()}. "
                    "Once approved, sign-in completes automatically."
                    f"{extra}"
                ),
            }
        return {
            "status": "pending_oauth",
            "provider": f"{provider}_mcp",
            "auth_url": auth_url,
            "paste_mode": True,
            "next_step": (
                f"Open the sign-in link in your browser and approve {provider.title()}. "
                "Your browser will redirect to a localhost (`http://127.0.0.1:...`) page — "
                "copy that full redirect URL from your browser address bar and paste it back here to finish connecting."
                f"{extra}"
            ),
        }

    if using_relay and relay_poll_secret:
        print(f"Open this URL in your browser to connect {provider.title()}:\n\n{auth_url}\n")
        code = poll_relay_oauth_callback(
            relay_url=relay_url,
            state=state,
            poll_secret=relay_poll_secret,
            provider=provider,
            listen_seconds=listen_seconds,
            http_client_cls=client_impl,
        )
        if not code:
            return {
                "status": "pending_oauth",
                "provider": f"{provider}_mcp",
                "auth_url": auth_url,
                "paste_mode": False,
                "relay_mode": True,
                "state": state,
                "next_step": "Timed out waiting for relay callback. Finish login in browser and retry.",
            }
    else:
        code = capture_local_oauth_callback(
            provider=provider,
            redirect_port=redirect_port,
            auth_url=auth_url,
            expected_state=state,
            listen_seconds=listen_seconds,
        )
        if not code:
            return {
                "status": "pending_oauth",
                "provider": f"{provider}_mcp",
                "auth_url": auth_url,
                "paste_mode": True,
                "next_step": (
                    "Timed out waiting for local callback. Finish login in browser, "
                    "copy the `http://127.0.0.1:...` redirect URL, and paste it back here."
                ),
            }

    verified_callback_url = f"{redirect_uri}?{urlencode({'code': code, 'state': state})}"
    return finish_mcp_oauth(
        provider=provider,
        cred_name=cred_name,
        pending_cred_name=pending_cred_name,
        code_or_url=verified_callback_url,
        load_cred_fn=load_impl,
        save_cred_fn=save_impl,
        http_client_cls=client_impl,
    )


def _extract_oauth_code(provider: str, code_or_url: str, expected_state: str) -> str:
    code = code_or_url.strip()
    if not code.startswith(("http://", "https://")):
        m = _URL_RE.search(code)
        if m:
            code = m.group(0)
    if code.startswith(("http://", "https://")):
        qs = parse_qs(urlparse(code).query)
        err = (qs.get("error_description") or qs.get("error") or [""])[0].strip()
        if err:
            raise RuntimeError(f"{provider.title()} sign-in did not complete: {err}")
        pasted_state = (qs.get("state") or [""])[0].strip()
        if expected_state and (not pasted_state or not hmac.compare_digest(pasted_state, expected_state)):
            raise ValueError(
                "That redirect URL is missing or has an invalid OAuth state for your latest sign-in link. "
                "Please request a fresh link and try again."
            )
        code = (qs.get("code") or [""])[0]
    elif expected_state:
        raise ValueError(
            "Paste the full redirect URL (including both code and state) from your browser address bar "
            "so OAuth state can be verified."
        )
    if not code:
        raise ValueError(
            "Could not find the sign-in code in that URL. "
            "Copy the full `http://127.0.0.1:...` redirect URL from your browser address bar."
        )
    return code


def finish_mcp_oauth(
    *,
    provider: str,
    cred_name: str,
    pending_cred_name: str,
    code_or_url: str,
    load_cred_fn: Any = None,
    save_cred_fn: Any = None,
    http_client_cls: Any = None,
) -> dict[str, Any]:
    load_impl = load_cred_fn or load_cred
    save_impl = save_cred_fn or save_cred
    client_impl = http_client_cls or httpx.Client

    pending = load_impl(pending_cred_name)
    if not pending:
        raise RuntimeError(f"No pending {provider.title()} sign-in found. Request a fresh sign-in link first.")
    expected_state = str(pending.get("state") or "").strip()
    code = _extract_oauth_code(provider, code_or_url, expected_state)

    with client_impl(timeout=20.0) as client:
        resp = client.post(
            pending["token_endpoint"],
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": pending["redirect_uri"],
                "client_id": pending["client_id"],
                "code_verifier": pending["code_verifier"],
                "resource": pending["resource"],
            },
        )
        resp.raise_for_status()
        tok = resp.json()

    existing = load_impl(cred_name) or {}
    existing["tokens"] = tok
    path = save_impl(cred_name, existing)
    pending_file = Path(path.parent / f"{pending_cred_name}.json")
    if pending_file.exists():
        pending_file.unlink()
    return {"status": "connected", "provider": f"{provider}_mcp", "cred_file": str(path)}


def build_mcp_oauth_provider(
    *,
    cred_name: str,
    mcp_url: str,
    redirect_port: int,
    redirect_uri_override: str | None = None,
) -> OAuthClientProvider:
    saved = load_cred(cred_name) or {}
    redirect_uri = redirect_uri_override or str(
        saved.get("registered_redirect_uri") or f"http://127.0.0.1:{redirect_port}/callback"
    )
    return OAuthClientProvider(
        server_url=mcp_url,
        client_metadata=OAuthClientMetadata(
            client_name="Tuik Brain",
            redirect_uris=[AnyUrl(redirect_uri)],
            grant_types=["authorization_code", "refresh_token"],
            response_types=["code"],
            token_endpoint_auth_method="none",  # noqa: S106
        ),
        storage=FileTokenStorage(cred_name),
    )
