from __future__ import annotations

import base64
import hashlib
import hmac
import html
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

_URL_RE = re.compile(r"https?://[^\s<>\"']+")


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
    redirect_uri = f"http://127.0.0.1:{redirect_port}/callback"
    disc_impl = discover_fn or discover_mcp_oauth
    load_impl = load_cred_fn or load_cred
    save_impl = save_cred_fn or save_cred
    client_impl = http_client_cls or httpx.Client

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

    verifier, challenge = pkce_pair()
    state = secrets.token_urlsafe(16)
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
    save_impl(pending_cred_name, pending_payload)

    if paste_mode:
        extra = f" {api_key_hint.strip()}" if api_key_hint.strip() else ""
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
            "next_step": "Timed out waiting for local callback. Finish login in browser, copy the `http://127.0.0.1:...` redirect URL, and paste it back here.",
        }

    return finish_mcp_oauth(
        provider=provider,
        cred_name=cred_name,
        pending_cred_name=pending_cred_name,
        code_or_url=code,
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
        if pasted_state and expected_state and not hmac.compare_digest(pasted_state, expected_state):
            raise ValueError("That redirect URL does not match your latest sign-in link. Please request a fresh link and try again.")
        code = (qs.get("code") or [""])[0]
    if not code:
        raise ValueError("Could not find the sign-in code in that URL. Copy the full `http://127.0.0.1:...` redirect URL from your browser address bar.")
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
    redirect_uri = redirect_uri_override or str(saved.get("registered_redirect_uri") or f"http://127.0.0.1:{redirect_port}/callback")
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
