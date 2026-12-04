from __future__ import annotations

import re
from typing import Any

OPENROUTER_TOPUP_URL = "https://openrouter.ai/settings/credits"
TREG_TOPUP_URL = "https://treg.to"
COMPOSIO_TOPUP_URL = "https://app.composio.dev/settings/billing"

PROVIDER_TOPUP_URLS: dict[str, str] = {
    "openrouter": OPENROUTER_TOPUP_URL,
    "treg": TREG_TOPUP_URL,
    "composio": COMPOSIO_TOPUP_URL,
}

_CREDIT_PATTERNS = re.compile(
    r"(?:"
    r"insufficient\s+credits?"
    r"|more\s+credits?"
    r"|requires\s+more\s+credits"
    r"|out\s+of\s+credits?"
    r"|no\s+credits?"
    r"|credit\s+balance"
    r"|insufficient\s+balance"
    r"|insufficient\s+funds"
    r"|payment\s+required"
    r"|quota\s+exceeded"
    r"|billing\s+limit"
    r"|plan\s+limit\s+reached"
    r"|usage\s+limit\s+reached"
    r"|402\b"
    r")",
    flags=re.IGNORECASE,
)


class ProviderCreditsError(RuntimeError):
    """Raised when a client-owned third-party API (OpenRouter, treg.to, or Composio) is out of credits."""

    def __init__(self, provider: str, detail: str = "") -> None:
        self.provider = provider.strip().lower()
        self.topup_url = PROVIDER_TOPUP_URLS.get(self.provider, OPENROUTER_TOPUP_URL)
        self.user_message = credits_message(self.provider)
        self.detail = detail
        super().__init__(self.user_message)


def credits_message(provider: str) -> str:
    p = provider.strip().lower()
    if p == "openrouter":
        return (
            "💳 *Out of OpenRouter credits*\n\n"
            "Your assistant can't run AI actions right now because your OpenRouter balance is empty.\n"
            f"[Top up credits on OpenRouter]({OPENROUTER_TOPUP_URL})\n\n"
            "Once you add credits, message me again and everything will resume right away."
        )
    if p == "treg":
        return (
            "💳 *Out of treg.to credits*\n\n"
            "Contact and company enrichment paused because your treg.to balance is empty.\n"
            f"[Top up credits on treg.to]({TREG_TOPUP_URL})\n\n"
            "Once you top up, ask me to enrich the contact again."
        )
    if p == "composio":
        return (
            "💳 *Out of Composio credits*\n\n"
            "Connected app sync and sign-ins paused because your Composio plan or credit balance reached its limit.\n"
            f"[Top up or manage billing on Composio]({COMPOSIO_TOPUP_URL})\n\n"
            "Once updated, tap /sync to resume."
        )
    return (
        "💳 *Account credits needed*\n\n"
        f"Please [top up credits on OpenRouter]({OPENROUTER_TOPUP_URL}) and try again."
    )


def is_credits_error(status_code: int | None, text: str = "") -> bool:
    if status_code == 402:
        return True
    if status_code is not None and status_code < 400:
        # HTTP 2xx/3xx responses (e.g. embedding float arrays containing 0.402 or email snippets)
        # must never match raw text regexes unless the JSON envelope explicitly carries an "error".
        stripped = (text or "").lstrip()
        if not stripped.startswith("{"):
            return False
        try:
            import json as _json

            parsed = _json.loads(text)
            if not isinstance(parsed, dict) or not parsed.get("error"):
                return False
            err_text = _json.dumps(parsed["error"], default=str)
            return bool(_CREDIT_PATTERNS.search(err_text))
        except Exception:
            return False
    if text and _CREDIT_PATTERNS.search(text):
        return True
    return False


def credits_error_payload(exc: ProviderCreditsError) -> dict[str, Any]:
    return {
        "ok": False,
        "error": "credits_exhausted",
        "provider": exc.provider,
        "topup_url": exc.topup_url,
        "user_message": exc.user_message,
    }
