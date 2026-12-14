from __future__ import annotations

import logging
import re

from tuikbrain.billing import ProviderCreditsError, credits_error_payload

logger = logging.getLogger(__name__)

_TECH_JARGON_RE = re.compile(
    r"(?:"
    r"traceback \(most recent call last\)"
    r"|\[errno\s+\d+\]"
    r"|connection reset by peer"
    r"|remoteprotocolerror"
    r"|readtimeout|connecttimeout|connecterror|httpstatuserror"
    r"|psycopg|pgvector|sqlalchemy|uvicorn|fastmcp|httpx|pydantic"
    r"|/(?:root|home/[^/\s]+|usr/local|var|etc|tmp)/"
    r"|\b(?:typeerror|keyerror|attributeerror|indexerror|runtimeerror|operationalerror|jsondecodeerror)\b"
    r"|\bhttp\s+[45]\d\d\b"
    r"|\bstatus\s*code\s*[45]\d\d\b"
    r")",
    re.IGNORECASE,
)

_NETWORK_HINTS = (
    "errno 104",
    "connection reset",
    "remoteprotocolerror",
    "connecterror",
    "readerror",
    "writeerror",
    "broken pipe",
    "timed out",
    "timeout",
    "temporarily unavailable",
    "name or service not known",
    "dns",
    "ssl",
    "eof occurred",
)

_AUTH_HINTS = (
    "401",
    "403",
    "unauthorized",
    "forbidden",
    "invalid_grant",
    "token expired",
    "sign-in expired",
    "sign in expired",
    "revoked",
    "authentication failed",
    "not authenticated",
    "expired",
)

_RATE_LIMIT_HINTS = (
    "429",
    "rate limit",
    "too many requests",
    "quota exceeded",
)

_DB_HINTS = (
    "psycopg",
    "postgresql",
    "postgres",
    "pgvector",
    "operationalerror",
    "connection refused",
    "could not connect to server",
)

_UPSTREAM_5XX_HINTS = (
    "500",
    "502",
    "503",
    "504",
    "bad gateway",
    "service unavailable",
    "internal server error",
    "gateway timeout",
)


_FRIENDLY_ERROR_RULES: tuple[tuple[tuple[str, ...], str], ...] = (
    (
        _AUTH_HINTS,
        "your app sign-in looks expired or disconnected. Tap /connect to sign in again.",
    ),
    (
        _RATE_LIMIT_HINTS,
        "the connected service is briefly busy. Please try again in a minute.",
    ),
    (
        _NETWORK_HINTS,
        "the connection briefly dropped. Please try again in a few seconds.",
    ),
    (
        _DB_HINTS,
        "your brain storage is momentarily busy. Please try again in a moment.",
    ),
    (
        _UPSTREAM_5XX_HINTS,
        "one of the connected services is temporarily unavailable. Please try again shortly.",
    ),
)


def is_technical_error_text(text: str) -> bool:
    """Return True if text contains raw technical error strings unsuitable for non-technical users."""
    return bool(_TECH_JARGON_RE.search(text or ""))


def _is_clean_user_message(exc_or_text: BaseException | str, raw: str) -> bool:
    """Return True when a ValueError or string is already safe plain-English user copy."""
    return (
        bool(raw)
        and len(raw) <= 220
        and isinstance(exc_or_text, (ValueError, str))
        and "\n" not in raw
        and not is_technical_error_text(raw)
    )


def friendly_error_message(
    exc_or_text: BaseException | str,
    *,
    context: str = "",
) -> str:
    """Translate an exception or raw error text into warm, plain-English non-technical guidance."""
    if isinstance(exc_or_text, ProviderCreditsError):
        payload = credits_error_payload(exc_or_text)
        return str(payload.get("user_message") or "A connected service is out of credits.")

    raw = str(exc_or_text or "").strip()
    low = raw.lower()
    prefix = f"Couldn't {context} right now — " if context else ""

    for hints, guidance in _FRIENDLY_ERROR_RULES:
        if any(hint in low for hint in hints):
            return f"{prefix}{guidance}"

    if _is_clean_user_message(exc_or_text, raw):
        return raw

    if context:
        return f"Couldn't {context} right now. Please try again in a moment."
    return "Something went wrong on my end just now. Please try again in a moment."


def friendly_sync_issue_detailed(
    raw_error: str,
    *,
    cfg: object | None = None,
    provider_name: str = "",
) -> dict[str, object]:
    """Classify an automatic sync error into plain-English summary + reconnect/transient flags."""
    low = (raw_error or "").lower()
    if any(hint in low for hint in _AUTH_HINTS):
        return {"summary": "sign-in expired", "needs_reconnect": True, "transient": False}
    if any(hint in low for hint in _NETWORK_HINTS):
        return {
            "summary": "temporary connection hiccup on the last sync — will retry automatically",
            "needs_reconnect": False,
            "transient": True,
        }
    if any(hint in low for hint in _RATE_LIMIT_HINTS):
        return {
            "summary": "briefly rate-limited on the last sync — will retry automatically",
            "needs_reconnect": False,
            "transient": True,
        }
    if cfg is not None and (raw_error or "").strip():
        try:
            from tuikbrain.decision_router import classify_sync_issue

            routed = classify_sync_issue(cfg, raw_error, provider_name=provider_name)  # type: ignore[arg-type]
            if isinstance(routed, dict) and routed.get("summary"):
                return {
                    "summary": str(routed["summary"]),
                    "needs_reconnect": bool(routed.get("needs_reconnect")),
                    "transient": bool(routed.get("transient")),
                }
        except Exception as exc:
            logger.debug("LLM sync-issue classifier failed, using generic message: %s", exc)
    return {
        "summary": "automatic sync hit a snag on the last run",
        "needs_reconnect": False,
        "transient": False,
    }
