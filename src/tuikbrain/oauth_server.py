from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import html
import json
import logging
import os
import queue
import re
import secrets
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from mcp.server.auth.handlers.revoke import RevocationHandler
from mcp.server.auth.handlers.token import TokenHandler
from mcp.server.auth.middleware.client_auth import AuthenticationError, ClientAuthenticator
from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizationParams,
    AuthorizeError,
    OAuthAuthorizationServerProvider,
    RefreshToken,
    TokenError,
    construct_redirect_uri,
)
from mcp.server.auth.settings import AuthSettings, ClientRegistrationOptions, RevocationOptions
from mcp.server.transport_security import (
    DEFAULT_MAX_REQUEST_BODY_SIZE,
    RequestBodyLimitMiddleware,
    TransportSecuritySettings,
)
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
from mcp.shared.inbound import MCP_PROTOCOL_VERSION_HEADER
from pydantic import AnyHttpUrl
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from starlette.routing import Route, request_response

from tuikbrain.config import APP_DIR, load_env
from tuikbrain.mcp_server import create_mcp_server

logger = logging.getLogger(__name__)

_CHARSET = "abcdefghjkmnpqrstuvwxyz23456789"
_PBKDF2_SCHEME = "pbkdf2_sha256"
_PBKDF2_ITERATIONS = 200_000
_ACCESS_TOKEN_TTL_SECONDS = 3600
_REFRESH_TOKEN_TTL_SECONDS = 30 * 86400
_AUTH_CODE_TTL_SECONDS = 300
_PENDING_TXN_TTL_SECONDS = 600
_MAX_CONSENT_ATTEMPTS = 5
_GLOBAL_FAIL_WINDOW_SECONDS = 900
_GLOBAL_MAX_FAILURES = 15
_IP_FAIL_WINDOW_SECONDS = _GLOBAL_FAIL_WINDOW_SECONDS
_IP_MAX_FAILURES = _GLOBAL_MAX_FAILURES
_MAX_TRACKED_CLIENT_IPS = 1024
_MAX_REGISTERED_CLIENTS = 100
_MAX_PENDING_TXNS = 200
_MAX_AUTH_CODES = 200
_CLIENT_SECRET_SHA256_SCHEME = "sha256"  # noqa: S105
_TRYCLOUDFLARE_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com")


def normalize_public_url(url: str) -> str:
    """Normalize a public server base URL (stripping trailing slashes or `/mcp`)."""
    raw = url.strip().rstrip("/")
    if raw.endswith("/mcp"):
        raw = raw[:-4].rstrip("/")
    parsed = urlparse(raw)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Invalid public URL: {url!r}")
    if parsed.scheme == "http" and parsed.hostname not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError("Public non-localhost URLs must use https://")
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/")


def _token_digest(raw_value: str) -> str:
    return hashlib.sha256(raw_value.encode("utf-8")).hexdigest()


def _hash_client_secret(raw_secret: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.sha256(salt + raw_secret.encode("utf-8")).hexdigest()
    return f"{_CLIENT_SECRET_SHA256_SCHEME}${salt.hex()}${digest}"


def _verify_client_secret_hash(candidate: str, encoded_hash: str) -> bool:
    if not candidate or not encoded_hash:
        return False
    parts = encoded_hash.split("$")
    if len(parts) == 3 and parts[0] == _CLIENT_SECRET_SHA256_SCHEME:
        try:
            salt = bytes.fromhex(parts[1])
            expected = bytes.fromhex(parts[2])
        except ValueError:
            return False
        actual = hashlib.sha256(salt + candidate.encode("utf-8")).digest()
        return hmac.compare_digest(actual, expected)
    if len(parts) == 2 and parts[0] == _CLIENT_SECRET_SHA256_SCHEME:
        actual_hex = _token_digest(candidate)
        return hmac.compare_digest(actual_hex.encode("ascii"), parts[1].encode("ascii"))
    if len(parts) == 3 and parts[0] == _PBKDF2_SCHEME:
        return _verify_passphrase_hash(candidate, encoded_hash)
    return False


def _hash_passphrase(passphrase: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", passphrase.encode("utf-8"), salt, _PBKDF2_ITERATIONS)
    return f"{_PBKDF2_SCHEME}${salt.hex()}${dk.hex()}"


def _verify_passphrase_hash(candidate: str, encoded_hash: str) -> bool:
    parts = encoded_hash.split("$")
    if len(parts) != 3 or parts[0] != _PBKDF2_SCHEME:
        return False
    try:
        salt = bytes.fromhex(parts[1])
        expected = bytes.fromhex(parts[2])
    except ValueError:
        return False
    actual = hashlib.pbkdf2_hmac("sha256", candidate.encode("utf-8"), salt, _PBKDF2_ITERATIONS)
    return hmac.compare_digest(actual, expected)


def _generate_passphrase() -> str:
    groups = ["".join(secrets.choice(_CHARSET) for _ in range(4)) for _ in range(4)]
    return "-".join(groups)


class OAuthStore:
    """File-backed persistence for OAuth clients, hashed tokens, and passphrase hash."""

    def __init__(self, path: Path | None = None) -> None:
        self.path = path or (APP_DIR / "oauth_server.json")
        self._lock = threading.RLock()
        self._data: dict[str, Any] = {
            "passphrase_hash": "",
            "clients": {},
            "access_tokens": {},
            "refresh_tokens": {},
        }
        self._load()

    def _load(self) -> None:
        with self._lock:
            if not self.path.exists():
                return
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
            except Exception as exc:
                logger.warning("Failed to load %s, starting fresh: %s", self.path, exc)
                return
            if not isinstance(raw, dict):
                return
            self._data["passphrase_hash"] = str(raw.get("passphrase_hash") or "")
            self._data["clients"] = dict(raw.get("clients") or {})
            self._data["access_tokens"] = dict(raw.get("access_tokens") or {})
            self._data["refresh_tokens"] = dict(raw.get("refresh_tokens") or {})
            if self._prune_expired_locked():
                self._save_locked()

    def _prune_expired_locked(self) -> bool:
        now = time.time()
        changed = False
        for bucket in ("access_tokens", "refresh_tokens"):
            items = self._data[bucket]
            stale = [
                k
                for k, v in list(items.items())
                if not isinstance(v, dict)
                or (v.get("expires_at") is not None and float(v["expires_at"]) <= now)
            ]
            for k in stale:
                del items[k]
                changed = True
        return changed

    def _save_locked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._prune_expired_locked()
        tmp_path = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        payload = json.dumps(self._data, indent=2, sort_keys=True)
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
        os.replace(tmp_path, self.path)
        os.chmod(self.path, 0o600)

    def ensure_passphrase(self, *, env_passphrase: str | None = None, reset: bool = False) -> str | None:
        """Return newly generated passphrase if created/reset; otherwise None."""
        if env_passphrase and not reset:
            return None
        with self._lock:
            existing = str(self._data.get("passphrase_hash") or "")
            if existing and not reset:
                return None
            generated = env_passphrase if env_passphrase else _generate_passphrase()
            self._data["passphrase_hash"] = _hash_passphrase(generated)
            self._save_locked()
            return generated

    def verify_passphrase(self, candidate: str, *, env_passphrase: str | None = None) -> bool:
        if not candidate:
            return False
        if env_passphrase:
            return hmac.compare_digest(candidate.encode("utf-8"), env_passphrase.encode("utf-8"))
        with self._lock:
            encoded = str(self._data.get("passphrase_hash") or "")
        if not encoded:
            return False
        return _verify_passphrase_hash(candidate, encoded)

    def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        with self._lock:
            raw = self._data["clients"].get(client_id)
        if not isinstance(raw, dict):
            return None
        clean = {k: v for k, v in raw.items() if k != "client_secret_hash"}
        try:
            return OAuthClientInformationFull.model_validate(clean)
        except Exception as exc:
            logger.debug("Invalid stored client %s: %s", client_id, exc)
            return None

    def has_client_secret(self, client_id: str) -> bool:
        with self._lock:
            raw = self._data["clients"].get(client_id)
        if not isinstance(raw, dict):
            return False
        return bool(raw.get("client_secret_hash") or raw.get("client_secret"))

    def verify_client_secret(self, client_id: str, candidate: str) -> bool:
        if not candidate:
            return False
        with self._lock:
            raw = self._data["clients"].get(client_id)
        if not isinstance(raw, dict):
            return False
        stored_hash = str(raw.get("client_secret_hash") or "")
        if stored_hash:
            return _verify_client_secret_hash(candidate, stored_hash)
        legacy_secret = str(raw.get("client_secret") or "")
        if legacy_secret:
            return hmac.compare_digest(candidate.encode("utf-8"), legacy_secret.encode("utf-8"))
        return False

    def save_client(self, client: OAuthClientInformationFull) -> None:
        if not client.client_id:
            raise ValueError("Client must have a client_id")
        with self._lock:
            clients = self._data["clients"]
            if client.client_id not in clients and len(clients) >= _MAX_REGISTERED_CLIENTS:
                # Evict oldest dynamically registered clients that have no active tokens.
                active_ids = {
                    str(v.get("client_id"))
                    for bucket in ("access_tokens", "refresh_tokens")
                    for v in self._data[bucket].values()
                    if isinstance(v, dict)
                }
                evictable = sorted(
                    (
                        (int(v.get("client_id_issued_at") or 0), cid)
                        for cid, v in clients.items()
                        if cid not in active_ids and isinstance(v, dict)
                    ),
                    key=lambda item: item[0],
                )
                while len(clients) >= _MAX_REGISTERED_CLIENTS and evictable:
                    _, old_cid = evictable.pop(0)
                    clients.pop(old_cid, None)
                if len(clients) >= _MAX_REGISTERED_CLIENTS:
                    raise ValueError("Maximum number of registered OAuth clients reached.")
            serialized = client.model_dump(mode="json")
            raw_secret = serialized.pop("client_secret", None)
            if raw_secret:
                serialized["client_secret_hash"] = _hash_client_secret(str(raw_secret))
            clients[client.client_id] = serialized
            self._save_locked()

    def ensure_static_client(
        self,
        *,
        client_name: str = "Tuik Brain Client",
        redirect_uris: list[str] | None = None,
    ) -> tuple[str, str]:
        """Create and persist a static OAuth client credential pair."""
        uris = redirect_uris or [
            "https://chatgpt.com/connector_platform_oauth_redirect",
            "https://claude.ai/api/mcp/auth_callback",
        ]
        client_id = f"tb_{secrets.token_urlsafe(16)}"
        client_secret = secrets.token_urlsafe(32)
        info = OAuthClientInformationFull(
            client_id=client_id,
            client_secret=client_secret,
            client_id_issued_at=int(time.time()),
            redirect_uris=[AnyHttpUrl(u) for u in uris],
            token_endpoint_auth_method="client_secret_post",  # noqa: S106
            grant_types=["authorization_code", "refresh_token"],
            response_types=["code"],
            scope="brain",
            client_name=client_name,
        )
        self.save_client(info)
        return client_id, client_secret

    def store_access_token(self, raw_token: str, token_obj: AccessToken) -> None:
        digest = _token_digest(raw_token)
        with self._lock:
            self._data["access_tokens"][digest] = {
                "client_id": token_obj.client_id,
                "scopes": list(token_obj.scopes),
                "expires_at": token_obj.expires_at,
                "resource": token_obj.resource,
                "subject": token_obj.subject,
            }
            self._save_locked()

    def load_access_token(self, raw_token: str, *, issuer_url: str) -> AccessToken | None:
        digest = _token_digest(raw_token)
        with self._lock:
            rec = self._data["access_tokens"].get(digest)
            if not isinstance(rec, dict):
                return None
            exp = rec.get("expires_at")
            if exp is not None and int(exp) <= int(time.time()):
                self._data["access_tokens"].pop(digest, None)
                self._save_locked()
                return None
            return AccessToken(
                token=raw_token,
                client_id=str(rec["client_id"]),
                scopes=list(rec.get("scopes") or []),
                expires_at=int(exp) if exp is not None else None,
                resource=rec.get("resource"),
                subject=rec.get("subject"),
                claims={"iss": issuer_url},
            )

    def store_refresh_token(self, raw_token: str, token_obj: RefreshToken, *, resource: str | None) -> None:
        digest = _token_digest(raw_token)
        with self._lock:
            self._data["refresh_tokens"][digest] = {
                "client_id": token_obj.client_id,
                "scopes": list(token_obj.scopes),
                "expires_at": token_obj.expires_at,
                "resource": resource,
            }
            self._save_locked()

    def load_refresh_token(self, raw_token: str) -> tuple[RefreshToken, str | None] | None:
        digest = _token_digest(raw_token)
        with self._lock:
            rec = self._data["refresh_tokens"].get(digest)
            if not isinstance(rec, dict):
                return None
            exp = rec.get("expires_at")
            if exp is not None and int(exp) <= int(time.time()):
                self._data["refresh_tokens"].pop(digest, None)
                self._save_locked()
                return None
            rt = RefreshToken(
                token=raw_token,
                client_id=str(rec["client_id"]),
                scopes=list(rec.get("scopes") or []),
                expires_at=int(exp) if exp is not None else None,
            )
            return rt, rec.get("resource")

    def consume_refresh_token(
        self,
        raw_token: str,
        *,
        client_id: str | None = None,
    ) -> tuple[RefreshToken, str | None] | None:
        """Atomically look up and revoke a refresh token under a single lock acquisition."""
        digest = _token_digest(raw_token)
        with self._lock:
            rec = self._data["refresh_tokens"].get(digest)
            if not isinstance(rec, dict):
                return None
            if client_id is not None and str(rec.get("client_id") or "") != client_id:
                return None
            self._data["refresh_tokens"].pop(digest, None)
            self._save_locked()
            exp = rec.get("expires_at")
            if exp is not None and int(exp) <= int(time.time()):
                return None
            rt = RefreshToken(
                token=raw_token,
                client_id=str(rec["client_id"]),
                scopes=list(rec.get("scopes") or []),
                expires_at=int(exp) if exp is not None else None,
            )
            return rt, rec.get("resource")

    def revoke_raw_token(self, raw_token: str) -> None:
        digest = _token_digest(raw_token)
        with self._lock:
            removed = False
            if digest in self._data["access_tokens"]:
                del self._data["access_tokens"][digest]
                removed = True
            if digest in self._data["refresh_tokens"]:
                del self._data["refresh_tokens"][digest]
                removed = True
            if removed:
                self._save_locked()


@dataclass
class _PendingConsent:
    txn_id: str
    client_id: str
    client_name: str
    params: AuthorizationParams
    resource: str
    expires_at: float
    csrf_token: str = field(default_factory=lambda: secrets.token_urlsafe(24))
    attempts: int = 0


def _render_consent_html(
    *,
    txn_id: str,
    csrf_token: str,
    client_name: str,
    scopes: list[str],
    error_message: str = "",
) -> str:
    safe_client = html.escape(client_name or "AI Assistant")
    safe_txn = html.escape(txn_id)
    safe_csrf = html.escape(csrf_token)
    safe_scopes = html.escape(", ".join(scopes) if scopes else "brain")
    error_banner = (
        f'<div class="error" role="alert">{html.escape(error_message)}</div>'
        if error_message
        else ""
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Connect to Tuik Brain</title>
<style>
  :root {{ color-scheme: light; }}
  body {{
    margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: #F4EFE6; color: #1B2127; min-height: 100vh;
    display: flex; align-items: center; justify-content: center; padding: 20px;
  }}
  .card {{
    width: 100%; max-width: 420px; background: #FFFDF9;
    border: 2px solid #1B2127; border-radius: 14px;
    box-shadow: 6px 6px 0 #1B2127; padding: 28px;
  }}
  .badge {{
    display: inline-block; font-size: 11px; font-weight: 700; letter-spacing: .06em;
    text-transform: uppercase; background: #1B2127; color: #FFFDF9;
    padding: 4px 10px; border-radius: 999px; margin-bottom: 14px;
  }}
  h1 {{ margin: 0 0 8px; font-size: 22px; line-height: 1.25; }}
  p {{ margin: 0 0 18px; font-size: 14px; line-height: 1.5; color: #4A5562; }}
  .box {{
    background: #F4EFE6; border: 1px solid #D3CBBF; border-radius: 10px;
    padding: 12px 14px; font-size: 13px; margin-bottom: 18px;
  }}
  .box strong {{ color: #1B2127; }}
  label {{ display: block; font-size: 13px; font-weight: 600; margin-bottom: 6px; }}
  input[type="password"] {{
    width: 100%; box-sizing: border-box; padding: 11px 12px;
    border: 2px solid #1B2127; border-radius: 10px; font-size: 15px;
    background: #FFFFFF; color: #1B2127; margin-bottom: 16px;
  }}
  .actions {{ display: flex; gap: 10px; }}
  button {{
    flex: 1; padding: 11px 14px; font-size: 14px; font-weight: 700;
    border-radius: 10px; border: 2px solid #1B2127; cursor: pointer;
  }}
  .btn-primary {{ background: #E44C3B; color: #FFFDF9; }}
  .btn-secondary {{ background: #FFFDF9; color: #1B2127; }}
  .error {{
    background: #FDE8E5; border: 1.5px solid #C63B2C; color: #8F1D11;
    border-radius: 8px; padding: 10px 12px; font-size: 13px; margin-bottom: 14px;
  }}
</style>
</head>
<body>
  <main class="card">
    <span class="badge">Tuik Brain</span>
    <h1>Authorize {safe_client}</h1>
    <p>Enter your Tuik Brain access passphrase to let <strong>{safe_client}</strong>
      read and save items in your private brain.</p>
    <div class="box">
      <strong>Permissions:</strong> {safe_scopes}
    </div>
    {error_banner}
    <form method="post" action="/oauth/consent">
      <input type="hidden" name="txn" value="{safe_txn}" />
      <input type="hidden" name="csrf_token" value="{safe_csrf}" />
      <label for="passphrase">Access Passphrase</label>
      <input id="passphrase" name="password" type="password" autocomplete="current-password"
        placeholder="e.g. abcd-efgh-ijkl-mnop" autofocus />
      <div class="actions">
        <button class="btn-secondary" type="submit" name="decision" value="deny">Deny</button>
        <button class="btn-primary" type="submit" name="decision" value="approve">Approve Access</button>
      </div>
    </form>
  </main>
</body>
</html>"""


class BrainOAuthProvider(OAuthAuthorizationServerProvider[AuthorizationCode, RefreshToken, AccessToken]):
    """OAuth 2.1 + PKCE + DCR provider backing Tuik Brain HTTP MCP."""

    def __init__(
        self,
        *,
        issuer_url: str,
        store: OAuthStore,
        env_passphrase: str | None = None,
    ) -> None:
        self.issuer_url = normalize_public_url(issuer_url)
        self.resource_server_url = f"{self.issuer_url}/mcp"
        self.is_https = self.issuer_url.startswith("https://")
        self.store = store
        self.env_passphrase = env_passphrase
        self._lock = threading.RLock()
        self._pending: dict[str, _PendingConsent] = {}
        self._auth_codes: dict[str, tuple[AuthorizationCode, str]] = {}
        self._failed_attempts_by_ip: dict[str, list[float]] = {}

    def _prune_memory(self) -> None:
        now = time.time()
        with self._lock:
            stale_txns = [k for k, v in self._pending.items() if v.expires_at <= now]
            for k in stale_txns:
                del self._pending[k]
            stale_codes = [k for k, (c, _) in self._auth_codes.items() if c.expires_at <= now]
            for k in stale_codes:
                del self._auth_codes[k]
            cutoff = now - _IP_FAIL_WINDOW_SECONDS
            empty_ips: list[str] = []
            for ip, attempts in self._failed_attempts_by_ip.items():
                fresh = [ts for ts in attempts if ts > cutoff]
                if fresh:
                    self._failed_attempts_by_ip[ip] = fresh
                else:
                    empty_ips.append(ip)
            for ip in empty_ips:
                del self._failed_attempts_by_ip[ip]

    @staticmethod
    def _client_ip(request: Request) -> str:
        peer = (request.client.host if request.client else "") or "unknown"
        if peer in {"127.0.0.1", "::1"}:
            cf_ip = (request.headers.get("cf-connecting-ip") or "").strip()
            if cf_ip:
                return cf_ip
            xff = (request.headers.get("x-forwarded-for") or "").strip()
            if xff:
                parts = [p.strip() for p in xff.split(",") if p.strip()]
                if parts:
                    return parts[0]
        return peer

    def _is_ip_rate_limited(self, client_ip: str) -> bool:
        now = time.time()
        cutoff = now - _IP_FAIL_WINDOW_SECONDS
        with self._lock:
            attempts = [ts for ts in self._failed_attempts_by_ip.get(client_ip, []) if ts > cutoff]
            if attempts:
                self._failed_attempts_by_ip[client_ip] = attempts
            else:
                self._failed_attempts_by_ip.pop(client_ip, None)
            return len(attempts) >= _IP_MAX_FAILURES

    def _record_ip_failure(self, client_ip: str) -> None:
        now = time.time()
        cutoff = now - _IP_FAIL_WINDOW_SECONDS
        with self._lock:
            attempts = [ts for ts in self._failed_attempts_by_ip.get(client_ip, []) if ts > cutoff]
            attempts.append(now)
            if (
                client_ip not in self._failed_attempts_by_ip
                and len(self._failed_attempts_by_ip) >= _MAX_TRACKED_CLIENT_IPS
            ):
                oldest_ip = min(
                    self._failed_attempts_by_ip,
                    key=lambda ip: self._failed_attempts_by_ip[ip][-1] if self._failed_attempts_by_ip[ip] else 0.0,
                )
                self._failed_attempts_by_ip.pop(oldest_ip, None)
            self._failed_attempts_by_ip[client_ip] = attempts

    def _clear_ip_failures(self, client_ip: str) -> None:
        with self._lock:
            self._failed_attempts_by_ip.pop(client_ip, None)

    def _normalize_resource(self, requested: str | None) -> str:
        if not requested or not requested.strip():
            return self.resource_server_url
        cand = requested.strip().rstrip("/")
        parsed = urlparse(cand)
        issuer_parsed = urlparse(self.issuer_url)
        if (
            parsed.scheme.lower() != issuer_parsed.scheme.lower()
            or parsed.netloc.lower() != issuer_parsed.netloc.lower()
        ):
            raise AuthorizeError(error="invalid_target", error_description="Unknown resource server")
        if parsed.path in {"", "/mcp"}:
            return self.resource_server_url
        raise AuthorizeError(error="invalid_target", error_description="Unknown resource path")

    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        return self.store.get_client(client_id)

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        self.store.save_client(client_info)

    async def authorize(self, client: OAuthClientInformationFull, params: AuthorizationParams) -> str:
        self._prune_memory()
        if not client.client_id:
            raise AuthorizeError(error="unauthorized_client", error_description="Missing client_id")
        resource = self._normalize_resource(params.resource)
        txn_id = secrets.token_urlsafe(24)
        consent = _PendingConsent(
            txn_id=txn_id,
            client_id=client.client_id,
            client_name=client.client_name or "AI Assistant",
            params=params,
            resource=resource,
            expires_at=time.time() + _PENDING_TXN_TTL_SECONDS,
        )
        with self._lock:
            if len(self._pending) >= _MAX_PENDING_TXNS:
                oldest_key = min(self._pending, key=lambda k: self._pending[k].expires_at)
                self._pending.pop(oldest_key, None)
            self._pending[txn_id] = consent
        return f"{self.issuer_url}/oauth/consent?txn={txn_id}"

    async def load_authorization_code(
        self,
        client: OAuthClientInformationFull,
        authorization_code: str,
    ) -> AuthorizationCode | None:
        self._prune_memory()
        with self._lock:
            entry = self._auth_codes.get(authorization_code)
        if entry is None:
            return None
        code_obj, _subject = entry
        if code_obj.client_id != client.client_id or code_obj.expires_at <= time.time():
            return None
        return code_obj

    async def exchange_authorization_code(
        self,
        client: OAuthClientInformationFull,
        authorization_code: AuthorizationCode,
    ) -> OAuthToken:
        with self._lock:
            entry = self._auth_codes.pop(authorization_code.code, None)
        if entry is None:
            raise ValueError("Authorization code already used or expired")
        code_obj, subject = entry
        client_id = client.client_id or code_obj.client_id
        scopes = list(code_obj.scopes)
        resource = code_obj.resource or self.resource_server_url
        return self._mint_token_pair(
            client_id=client_id,
            scopes=scopes,
            resource=resource,
            subject=subject,
        )

    def _mint_token_pair(
        self,
        *,
        client_id: str,
        scopes: list[str],
        resource: str,
        subject: str,
    ) -> OAuthToken:
        now = int(time.time())
        raw_access = secrets.token_urlsafe(32)
        raw_refresh = secrets.token_urlsafe(32)
        access_obj = AccessToken(
            token=raw_access,
            client_id=client_id,
            scopes=scopes,
            expires_at=now + _ACCESS_TOKEN_TTL_SECONDS,
            resource=resource,
            subject=subject,
            claims={"iss": self.issuer_url},
        )
        refresh_obj = RefreshToken(
            token=raw_refresh,
            client_id=client_id,
            scopes=scopes,
            expires_at=now + _REFRESH_TOKEN_TTL_SECONDS,
        )
        self.store.store_access_token(raw_access, access_obj)
        self.store.store_refresh_token(raw_refresh, refresh_obj, resource=resource)
        return OAuthToken(
            access_token=raw_access,
            token_type="Bearer",  # noqa: S106
            expires_in=_ACCESS_TOKEN_TTL_SECONDS,
            scope=" ".join(scopes) if scopes else None,
            refresh_token=raw_refresh,
        )

    async def load_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: str,
    ) -> RefreshToken | None:
        loaded = self.store.load_refresh_token(refresh_token)
        if loaded is None:
            return None
        rt, _resource = loaded
        if rt.client_id != client.client_id:
            return None
        return rt

    async def exchange_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: RefreshToken,
        scopes: list[str],
    ) -> OAuthToken:
        effective_client_id = client.client_id or refresh_token.client_id
        consumed = self.store.consume_refresh_token(refresh_token.token, client_id=effective_client_id)
        if consumed is None:
            raise TokenError(error="invalid_grant", error_description="Refresh token already used or expired")
        _rt, stored_resource = consumed
        resource = stored_resource or self.resource_server_url
        effective_scopes = list(scopes) if scopes else list(refresh_token.scopes)
        return self._mint_token_pair(
            client_id=effective_client_id,
            scopes=effective_scopes,
            resource=resource,
            subject="owner",
        )

    async def load_access_token(self, token: str) -> AccessToken | None:
        return self.store.load_access_token(token, issuer_url=self.issuer_url)

    async def revoke_token(self, token: AccessToken | RefreshToken) -> None:
        self.store.revoke_raw_token(token.token)

    def _get_pending(self, txn_id: str) -> _PendingConsent | None:
        self._prune_memory()
        with self._lock:
            return self._pending.get(txn_id)

    def _pop_pending(self, txn_id: str) -> _PendingConsent | None:
        with self._lock:
            return self._pending.pop(txn_id, None)

    def _consent_response(
        self,
        pending: _PendingConsent,
        *,
        error_message: str = "",
        status_code: int = 200,
    ) -> HTMLResponse:
        body = _render_consent_html(
            txn_id=pending.txn_id,
            csrf_token=pending.csrf_token,
            client_name=pending.client_name,
            scopes=list(pending.params.scopes or []),
            error_message=error_message,
        )
        resp = HTMLResponse(body, status_code=status_code)
        resp.headers["X-Frame-Options"] = "DENY"
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["Referrer-Policy"] = "no-referrer"
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["Content-Security-Policy"] = (
            "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; "
            "frame-ancestors 'none'; base-uri 'none'"
        )
        resp.set_cookie(
            "tuik_oauth_csrf",
            pending.csrf_token,
            max_age=_PENDING_TXN_TTL_SECONDS,
            httponly=True,
            samesite="lax",
            secure=self.is_https,
        )
        return resp

    def _handle_consent_get(self, request: Request) -> Response:
        txn_id = str(request.query_params.get("txn") or "").strip()
        pending = self._get_pending(txn_id)
        if pending is None:
            return HTMLResponse(
                "<h3>Authorization session expired. Please retry connecting from your AI client.</h3>",
                status_code=400,
            )
        return self._consent_response(pending)

    def _handle_failed_passphrase(self, txn_id: str, pending: _PendingConsent) -> Response:
        with self._lock:
            pending.attempts += 1
            attempts = pending.attempts
            if attempts >= _MAX_CONSENT_ATTEMPTS:
                self._pending.pop(txn_id, None)
            else:
                pending.csrf_token = secrets.token_urlsafe(24)
        if attempts >= _MAX_CONSENT_ATTEMPTS:
            redirect_to = construct_redirect_uri(
                str(pending.params.redirect_uri),
                error="access_denied",
                error_description="Too many failed passphrase attempts",
                state=pending.params.state,
            )
            return RedirectResponse(redirect_to, status_code=302)
        return self._consent_response(
            pending,
            error_message="Incorrect passphrase. Please try again.",
            status_code=401,
        )

    async def _handle_consent_post(self, request: Request) -> Response:
        form = await request.form()
        txn_id = str(form.get("txn") or "").strip()
        csrf_form = str(form.get("csrf_token") or "").strip()
        csrf_cookie = str(request.cookies.get("tuik_oauth_csrf") or "").strip()
        decision = str(form.get("decision") or "approve").strip().lower()
        password = str(form.get("password") or "")

        pending = self._get_pending(txn_id)
        if pending is None:
            return HTMLResponse(
                "<h3>Authorization session expired. Please retry connecting from your AI client.</h3>",
                status_code=400,
            )

        csrf_ok = (
            bool(csrf_form)
            and bool(csrf_cookie)
            and hmac.compare_digest(csrf_form, pending.csrf_token)
            and hmac.compare_digest(csrf_cookie, pending.csrf_token)
        )
        if not csrf_ok:
            return HTMLResponse("<h3>Invalid or expired form session. Refresh and try again.</h3>", status_code=403)

        if decision == "deny":
            self._pop_pending(txn_id)
            redirect_to = construct_redirect_uri(
                str(pending.params.redirect_uri),
                error="access_denied",
                error_description="User denied access",
                state=pending.params.state,
            )
            return RedirectResponse(redirect_to, status_code=302)

        client_ip = self._client_ip(request)
        if self._is_ip_rate_limited(client_ip):
            return HTMLResponse(
                "<h3>Too many failed passphrase attempts. Wait a few minutes and try again.</h3>",
                status_code=429,
                headers={"Retry-After": str(_IP_FAIL_WINDOW_SECONDS), "Cache-Control": "no-store"},
            )

        if not self.store.verify_passphrase(password, env_passphrase=self.env_passphrase):
            self._record_ip_failure(client_ip)
            return self._handle_failed_passphrase(txn_id, pending)

        self._clear_ip_failures(client_ip)
        approved = self._pop_pending(txn_id)
        if approved is None:
            return HTMLResponse("<h3>Authorization session expired.</h3>", status_code=400)

        code = secrets.token_urlsafe(32)
        auth_code = AuthorizationCode(
            code=code,
            scopes=list(approved.params.scopes or []),
            expires_at=time.time() + _AUTH_CODE_TTL_SECONDS,
            client_id=approved.client_id,
            code_challenge=approved.params.code_challenge,
            redirect_uri=approved.params.redirect_uri,
            redirect_uri_provided_explicitly=approved.params.redirect_uri_provided_explicitly,
            resource=approved.resource,
        )
        with self._lock:
            if len(self._auth_codes) >= _MAX_AUTH_CODES:
                oldest_code = min(self._auth_codes, key=lambda k: self._auth_codes[k][0].expires_at)
                self._auth_codes.pop(oldest_code, None)
            self._auth_codes[code] = (auth_code, "owner")

        redirect_to = construct_redirect_uri(
            str(approved.params.redirect_uri),
            code=code,
            state=approved.params.state,
        )
        return RedirectResponse(redirect_to, status_code=302)

    async def handle_consent(self, request: Request) -> Response:
        if request.method == "GET":
            return self._handle_consent_get(request)
        return await self._handle_consent_post(request)


class _HashedClientAuthenticator(ClientAuthenticator):
    """ClientAuthenticator verifying OAuth client_secret against hashed values at rest."""

    def __init__(self, provider: BrainOAuthProvider) -> None:
        super().__init__(provider)
        self._brain_provider = provider

    async def authenticate_request(self, request: Request) -> OAuthClientInformationFull:
        form_data = await request.form()
        client_id = form_data.get("client_id")
        if not client_id:
            raise AuthenticationError("Missing client_id")
        cid = str(client_id)

        client = await self._brain_provider.get_client(cid)
        if not client:
            raise AuthenticationError("Invalid client_id")

        request_client_secret: str | None = None
        auth_header = request.headers.get("Authorization", "")

        if client.token_endpoint_auth_method == "client_secret_basic":  # noqa: S105
            if not auth_header.startswith("Basic "):
                raise AuthenticationError("Missing or invalid Basic authentication in Authorization header")
            try:
                decoded = base64.b64decode(auth_header[6:]).decode("utf-8")
                if ":" not in decoded:
                    raise ValueError("Invalid Basic auth format")
                basic_client_id, request_client_secret = decoded.split(":", 1)
                basic_client_id = unquote(basic_client_id)
                request_client_secret = unquote(request_client_secret)
                if basic_client_id != cid:
                    raise AuthenticationError("Client ID mismatch in Basic auth")
            except (ValueError, UnicodeDecodeError, binascii.Error) as exc:
                raise AuthenticationError("Invalid Basic authentication header") from exc
        elif client.token_endpoint_auth_method == "client_secret_post":  # noqa: S105
            raw_form_data = form_data.get("client_secret")
            if isinstance(raw_form_data, str):
                request_client_secret = str(raw_form_data)
        elif client.token_endpoint_auth_method == "none":  # noqa: S105
            request_client_secret = None
        else:
            raise AuthenticationError(f"Unsupported auth method: {client.token_endpoint_auth_method}")

        has_secret = self._brain_provider.store.has_client_secret(cid)
        if client.token_endpoint_auth_method != "none" and not has_secret:  # noqa: S105
            raise AuthenticationError("Client is registered for secret-based authentication but has no stored secret")

        if has_secret:
            if not request_client_secret:
                raise AuthenticationError("Client secret is required")
            if not self._brain_provider.store.verify_client_secret(cid, request_client_secret):
                raise AuthenticationError("Invalid client_secret")
            if client.client_secret_expires_at and client.client_secret_expires_at < int(time.time()):
                raise AuthenticationError("Client secret has expired")

        return client


def _wrap_auth_endpoint(handler_fn: Any) -> Any:
    limited = RequestBodyLimitMiddleware(request_response(handler_fn), DEFAULT_MAX_REQUEST_BODY_SIZE)
    return CORSMiddleware(
        app=limited,
        allow_origins="*",
        allow_methods=["POST", "OPTIONS"],
        allow_headers=[MCP_PROTOCOL_VERSION_HEADER],
    )


def build_http_app(
    *,
    public_url: str,
    host: str = "127.0.0.1",
    store: OAuthStore | None = None,
    env_passphrase: str | None = None,
    require_auth: bool = True,
) -> tuple[Any, BrainOAuthProvider | None]:
    """Build the Starlette ASGI app serving `/mcp` with OAuth 2.1 + PKCE + DCR."""
    base_url = normalize_public_url(public_url)
    parsed = urlparse(base_url)
    public_netloc = parsed.netloc
    allowed_hosts = list(
        dict.fromkeys([public_netloc, "127.0.0.1:*", "localhost:*", "[::1]:*"])
    )
    allowed_origins = list(
        dict.fromkeys(
            [
                f"{parsed.scheme}://{public_netloc}",
                "https://chatgpt.com",
                "https://claude.ai",
                "http://127.0.0.1:*",
                "http://localhost:*",
            ]
        )
    )
    transport_security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed_hosts,
        allowed_origins=allowed_origins,
    )

    provider: BrainOAuthProvider | None = None
    auth_settings: AuthSettings | None = None
    if require_auth:
        oauth_store = store or OAuthStore()
        provider = BrainOAuthProvider(
            issuer_url=base_url,
            store=oauth_store,
            env_passphrase=env_passphrase,
        )
        auth_settings = AuthSettings(
            issuer_url=AnyHttpUrl(base_url),
            resource_server_url=AnyHttpUrl(f"{base_url}/mcp"),
            validate_token_resource=True,
            client_registration_options=ClientRegistrationOptions(
                enabled=True,
                default_scopes=["brain"],
                valid_scopes=None,
            ),
            revocation_options=RevocationOptions(enabled=True),
        )

    server = create_mcp_server(
        auth=auth_settings,
        auth_server_provider=provider,
    )

    @server.custom_route("/health", methods=["GET"])
    async def _health(_request: Request) -> Response:
        return JSONResponse({"ok": True, "service": "tuikbrain"})

    @server.custom_route("/", methods=["GET"])
    async def _index(_request: Request) -> Response:
        return JSONResponse(
            {
                "service": "tuikbrain",
                "mcp_endpoint": f"{base_url}/mcp",
                "oauth_protected_resource": f"{base_url}/.well-known/oauth-protected-resource/mcp",
            }
        )

    if provider is not None:

        @server.custom_route("/oauth/consent", methods=["GET", "POST"])
        async def _consent(request: Request) -> Response:
            return await provider.handle_consent(request)

    app = server.streamable_http_app(
        streamable_http_path="/mcp",
        stateless_http=True,
        json_response=True,
        transport_security=transport_security,
        host=host,
    )
    if provider is not None:
        hashed_auth = _HashedClientAuthenticator(provider)
        token_handler = TokenHandler(provider, hashed_auth)
        revoke_handler = RevocationHandler(provider, hashed_auth)
        for idx, route in enumerate(list(app.routes)):
            if isinstance(route, Route) and route.path == "/token":
                app.routes[idx] = Route(
                    "/token",
                    endpoint=_wrap_auth_endpoint(token_handler.handle),
                    methods=["POST", "OPTIONS"],
                )
            elif isinstance(route, Route) and route.path == "/revoke":
                app.routes[idx] = Route(
                    "/revoke",
                    endpoint=_wrap_auth_endpoint(revoke_handler.handle),
                    methods=["POST", "OPTIONS"],
                )
    return app, provider


def start_cloudflared_tunnel(local_port: int, *, timeout_s: float = 25.0) -> tuple[subprocess.Popen[str], str]:
    """Launch a temporary Cloudflare Quick Tunnel pointing at `http://127.0.0.1:<local_port>`."""
    bin_path = shutil.which("cloudflared")
    if not bin_path:
        raise RuntimeError(
            "cloudflared is not installed. Install it from "
            "https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/ "
            "or pass --public-url behind Caddy/Nginx/Tailscale Funnel."
        )
    proc = subprocess.Popen(  # noqa: S603
        [bin_path, "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{local_port}"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    url_queue: queue.Queue[str] = queue.Queue()
    recent_lines: list[str] = []

    def _drain() -> None:
        if proc.stdout is None:
            return
        for line in proc.stdout:
            recent_lines.append(line.rstrip())
            if len(recent_lines) > 30:
                recent_lines.pop(0)
            match = _TRYCLOUDFLARE_RE.search(line)
            if match:
                url_queue.put(match.group(0))

    threading.Thread(target=_drain, daemon=True).start()
    try:
        public_url = url_queue.get(timeout=timeout_s)
    except queue.Empty as exc:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        tail = "\n".join(recent_lines[-8:])
        raise RuntimeError(f"Timed out waiting for cloudflared URL.\n{tail}") from exc
    return proc, public_url


def _should_reveal_secrets(show_secret: bool) -> bool:
    if show_secret:
        return True
    try:
        return bool(sys.stdout.isatty())
    except Exception:
        return False


def _print_server_banner(
    *,
    resolved_public: str,
    no_auth: bool,
    generated_passphrase: str | None,
    env_passphrase: str | None,
    store_path: Path,
    static_creds: tuple[str, str] | None,
    tunnel: bool,
    show_secret: bool = False,
) -> None:
    mcp_url = f"{resolved_public}/mcp"
    reveal = _should_reveal_secrets(show_secret)
    print("\n=== Tuik Brain MCP Server Ready ===", flush=True)
    print(f"Server URL (paste into ChatGPT / Claude / Cursor): {mcp_url}", flush=True)
    if no_auth:
        print("Authentication: DISABLED (local loopback only)", flush=True)
    else:
        print("Authentication: OAuth 2.1 (PKCE + Dynamic Client Registration)", flush=True)
        if generated_passphrase:
            if reveal:
                print(f"Access Passphrase (save this): {generated_passphrase}", flush=True)
            else:
                print(
                    f"Access Passphrase: [hidden in non-interactive output; saved hashed in {store_path}. "
                    "Re-run interactively or with --reset-password --show-secret to view]",
                    flush=True,
                )
        elif env_passphrase:
            print("Access Passphrase: using TUIKBRAIN_MCP_PASSWORD from environment", flush=True)
        else:
            print(
                f"Access Passphrase: using saved hash in {store_path} "
                "(run 'tuikbrain serve --reset-password' to generate a new one)",
                flush=True,
            )
        if static_creds:
            cid, csec = static_creds
            print(f"Static OAuth Client ID:     {cid}", flush=True)
            if reveal:
                print(f"Static OAuth Client Secret: {csec}", flush=True)
            else:
                print(
                    "Static OAuth Client Secret: [hidden in non-interactive output; "
                    "pass --show-secret or run interactively to display]",
                    flush=True,
                )
    if tunnel:
        print("Note: --tunnel creates a temporary URL for testing. Use --public-url for permanent hosting.", flush=True)
    print("===================================\n", flush=True)


def run_http_server(
    *,
    host: str = "127.0.0.1",
    port: int = 8788,
    public_url: str | None = None,
    tunnel: bool = False,
    reset_password: bool = False,
    static_client: bool = False,
    redirect_uris: list[str] | None = None,
    no_auth: bool = False,
    show_secret: bool = False,
) -> None:
    """Run the Tuik Brain Streamable HTTP MCP server with built-in OAuth 2.1."""
    import uvicorn

    if no_auth and (tunnel or public_url or host not in {"127.0.0.1", "localhost", "::1"}):
        raise ValueError("--no-auth is only permitted on local loopback without --tunnel or --public-url.")

    if not tunnel and not public_url and host not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError("Pass --public-url https://your-host or --tunnel when binding outside localhost.")

    load_env()
    env_passphrase = os.environ.get("TUIKBRAIN_MCP_PASSWORD", "").strip() or None
    store = OAuthStore()
    generated_passphrase = (
        None
        if no_auth
        else store.ensure_passphrase(env_passphrase=env_passphrase, reset=reset_password)
    )
    static_creds = (
        store.ensure_static_client(redirect_uris=redirect_uris)
        if (static_client and not no_auth)
        else None
    )

    tunnel_proc: subprocess.Popen[str] | None = None
    try:
        resolved_public = public_url
        if tunnel:
            print(f"Starting Cloudflare Quick Tunnel to http://127.0.0.1:{port} ...", flush=True)
            tunnel_proc, resolved_public = start_cloudflared_tunnel(port)
        elif not resolved_public:
            resolved_public = f"http://{host}:{port}"

        resolved_public = normalize_public_url(resolved_public)
        app, _provider = build_http_app(
            public_url=resolved_public,
            host=host,
            store=store,
            env_passphrase=env_passphrase,
            require_auth=not no_auth,
        )
        _print_server_banner(
            resolved_public=resolved_public,
            no_auth=no_auth,
            generated_passphrase=generated_passphrase,
            env_passphrase=env_passphrase,
            store_path=store.path,
            static_creds=static_creds,
            tunnel=tunnel,
            show_secret=show_secret,
        )
        uvicorn.run(
            app,
            host=host,
            port=port,
            proxy_headers=True,
            forwarded_allow_ips="127.0.0.1",
            log_level="info",
        )
    finally:
        if tunnel_proc is not None and tunnel_proc.poll() is None:
            tunnel_proc.terminate()
            try:
                tunnel_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                tunnel_proc.kill()
