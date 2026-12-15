from __future__ import annotations

import json
import logging
import os
import re
from typing import Any

import httpx
from pydantic import BaseModel, Field

from tuikbrain.config import BrainConfig

logger = logging.getLogger(__name__)

DECISION_MODEL = "~google/gemini-decision-latest"
FALLBACK_LLM_MODEL = "deepseek/deepseek-v4.1-flash-1214"
_ORIG_HTTPX_CLIENT = httpx.Client


class ProviderAliasDecision(BaseModel):
    provider: str = Field(default="", description="Canonical provider key from supported_providers, or empty string.")
    alias: str = Field(default="", description="Optional short account alias like 'work' or 'personal'.")


class SyncIssueDecision(BaseModel):
    needs_reconnect: bool = Field(default=False, description="True if OAuth/token expired, revoked, or unauthorized.")
    transient: bool = Field(default=False, description="True if temporary network timeout, rate limit, or 5xx glitch.")
    credits_exhausted: bool = Field(default=False, description="True only if billing/credits/quota ran out.")
    summary: str = Field(default="", description="3-12 plain-English words with zero technical jargon.")


SUPPORTED_PROVIDERS: dict[str, str] = {
    "gmail": "Gmail (Google email and contacts via 1-click sign-in)",
    "googlecalendar": "Google Calendar (meetings, calendar events, and pre-meeting prep)",
    "google": "Google combined onboarding (Gmail + Google Calendar together)",
    "outlook": "Outlook / Microsoft 365 / Office 365 (email, calendar, and contacts)",
    "googledrive": "Google Drive / Google Docs (Drive files, Docs, and memos)",
    "notion": "Notion (pages, docs, and workspace notes — 1-click sign-in)",
    "slack": "Slack (channels and team messages — 1-click sign-in)",
    "hubspot": "HubSpot (CRM contacts, companies, and deals — 1-click sign-in)",
    "clickup": "ClickUp (tasks, lists, and projects — 1-click sign-in)",
    "granola": "Granola (meeting notes — 1-click sign-in)",
    "fireflies": "Fireflies / Fireflies.ai (meeting transcripts — 1-click sign-in)",
}

_EXACT_PROVIDER_MAP: dict[str, str] = {
    "gmail": "gmail",
    "googlecalendar": "googlecalendar",
    "gcal": "googlecalendar",
    "calendar": "googlecalendar",
    "google": "google",
    "outlook": "outlook",
    "microsoft365": "outlook",
    "m365": "outlook",
    "office365": "outlook",
    "googledrive": "googledrive",
    "gdrive": "googledrive",
    "drive": "googledrive",
    "googledocs": "googledrive",
    "gdocs": "googledrive",
    "notion": "notion",
    "slack": "slack",
    "hubspot": "hubspot",
    "clickup": "clickup",
    "granola": "granola",
    "fireflies": "fireflies",
}

_SYNC_ISSUE_SUMMARIES: dict[str, str] = {
    "sign_in_expired": "sign-in expired — reconnect to resume syncing",
    "permission_revoked": "app permission was revoked — reconnect to restore access",
    "credits_exhausted": "app integration credits ran out — top up to resume syncing",
    "rate_limited": "temporary rate limit — will retry automatically on the next sync",
    "temporary_outage": "temporary connection hiccup on the last sync",
    "unknown_error": "sync ran into an unexpected hiccup — try again shortly",
}

_SENSITIVE_TEXT_RE = re.compile(
    r"(?:sk-or-v1-[A-Za-z0-9_-]{12,}|sk-[A-Za-z0-9_-]{16,}|Bearer\s+[A-Za-z0-9._~+/=-]{16,}|/(?:root|home/[^/\s]+|usr/local|etc)/[^\s\"']*)"
)


def _strip_json_fences(raw: str) -> str:
    txt = (raw or "").strip()
    if txt.startswith("```"):
        txt = re.sub(r"^```(?:json)?\s*|\s*```$", "", txt, flags=re.DOTALL).strip()
    return txt


def _decisions_enabled() -> bool:
    raw = (os.environ.get("TUIK_DECISION_API_ENABLED") or "1").strip().lower()
    return raw not in {"0", "false", "no", "off"}


def _call_decision_api(
    cfg: BrainConfig,
    *,
    state: dict[str, Any] | str,
    questions: dict[str, dict[str, Any]],
    timeout_s: float = 4.0,
) -> dict[str, Any] | None:
    """Invoke OpenRouter's fast ``POST /api/v1/decisions`` endpoint (~130 ms, 0 output tokens)."""
    if not cfg.openrouter_api_key or not questions or not _decisions_enabled():
        return None
    url = f"{cfg.openrouter_base_url.rstrip('/')}/decisions"
    state_str = state if isinstance(state, str) else json.dumps(state, ensure_ascii=False)
    model_id = (os.environ.get("TUIK_DECISION_API_MODEL") or DECISION_MODEL).strip()
    body = {
        "model": model_id,
        "state": state_str,
        "questions": questions,
    }
    headers = {
        "Authorization": f"Bearer {cfg.openrouter_api_key}",
        "Content-Type": "application/json",
        "HTTP-Referer": "https://tuikbrain.local",
        "X-OpenRouter-Title": "Tuik Brain Decision Router",
    }
    try:
        with httpx.Client(timeout=timeout_s) as client:
            resp = client.post(url, headers=headers, json=body)
            resp.raise_for_status()
            data = resp.json()
        answers = data.get("answers") if isinstance(data, dict) else None
        return answers if isinstance(answers, dict) else None
    except Exception as exc:
        logger.debug("Decisions API call failed (%s), falling back to chat LLM: %s", model_id, exc)
        return None


def _noul_yes(answers: dict[str, Any], key: str, *, threshold: float = 0.5) -> bool:
    entry = answers.get(key)
    val = entry.get("noul") if isinstance(entry, dict) else None
    return isinstance(val, (int, float)) and float(val) >= threshold


def _choice_val(answers: dict[str, Any], key: str, *, default: str = "") -> str:
    entry = answers.get(key)
    val = str(entry.get("choice") or "").strip() if isinstance(entry, dict) else ""
    return val or default


def _call_haiku_json(
    cfg: BrainConfig,
    *,
    system_prompt: str,
    user_payload: dict[str, Any],
    schema: type[BaseModel] | None = None,
    max_tokens: int = 220,
    timeout_s: float = 8.0,
) -> dict[str, Any] | None:
    """Invoke fallback structured JSON LLM (`deepseek/deepseek-v4.1-flash-1214`) over OpenRouter."""
    del schema
    if not cfg.openrouter_api_key:
        return None
    url = f"{cfg.openrouter_base_url.rstrip('/')}/chat/completions"
    body = {
        "model": FALLBACK_LLM_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
        ],
        "response_format": {"type": "json_object"},
        "reasoning": {"effort": "none"},
        "temperature": 0.0,
        "max_tokens": max_tokens,
    }
    headers = {
        "Authorization": f"Bearer {cfg.openrouter_api_key}",
        "Content-Type": "application/json",
        "HTTP-Referer": "https://tuikbrain.local",
        "X-OpenRouter-Title": "Tuik Brain Decision Router",
    }
    try:
        with httpx.Client(timeout=timeout_s) as client:
            resp = client.post(url, headers=headers, json=body)
            resp.raise_for_status()
            data = resp.json()
        raw = str((((data.get("choices") or [{}])[0].get("message") or {}).get("content")) or "")
        parsed = json.loads(_strip_json_fences(raw))
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None


def resolve_provider_and_alias(cfg: BrainConfig, raw_input: str) -> dict[str, str]:
    """Resolve a canonical app slug + optional account alias using exact match, Decision Model, then DeepSeek fallback.

    Returns ``{"provider": "<canonical or ''>", "alias": "<optional alias>"}``.
    """
    raw = (raw_input or "").strip()
    if not raw:
        return {"provider": "", "alias": ""}

    compact = re.sub(r"[^a-z0-9]", "", raw.lower())
    if compact in _EXACT_PROVIDER_MAP:
        return {"provider": _EXACT_PROVIDER_MAP[compact], "alias": ""}

    answers = _call_decision_api(
        cfg,
        state={"input": raw[:200], "supported_providers": SUPPORTED_PROVIDERS},
        questions={
            "provider": {
                "type": "choice",
                "instructions": "Map input to ONE canonical provider key from supported_providers, or 'none' if none fit.",
                "criteria": {
                    "none": "No supported provider fits.",
                    **SUPPORTED_PROVIDERS,
                },
            },
            "has_alias": {
                "type": "noul",
                "instructions": "True ONLY if input explicitly includes a custom account alias/label like 'work', 'personal', or 'acme' in addition to the app name.",
            },
        },
    )
    if answers is not None:
        prov_choice = _choice_val(answers, "provider", default="none").lower()
        prov_choice = _EXACT_PROVIDER_MAP.get(re.sub(r"[^a-z0-9]", "", prov_choice), prov_choice)
        if not _noul_yes(answers, "has_alias", threshold=0.55):
            return {"provider": prov_choice if prov_choice in SUPPORTED_PROVIDERS else "", "alias": ""}

    system_prompt = (
        "You route app-connection requests for Tuik Brain.\n"
        "Map the user's input to ONE canonical provider from the verified catalog, plus an optional short "
        "account alias (such as 'work', 'personal', 'acme') ONLY if the input specifies one.\n"
        'Return strict JSON: {"provider": string, "alias": string}.\n'
        "Rules:\n"
        '- `provider` MUST be one of the exact keys in `supported_providers`, or "" if none fit.\n'
        "- For phrases like 'google docs', 'gdrive', 'drive files' -> 'googledrive'.\n"
        "- For 'gcal', 'google cal', 'my calendar' -> 'googlecalendar'.\n"
        "- For 'email', 'google mail', 'work gmail' -> 'gmail' (and alias='work' when specified).\n"
        "- For 'o365', 'office 365', 'microsoft 365', 'ms365', 'outlook mail' -> 'outlook'.\n"
        "- For 'fireflies.ai' -> 'fireflies'; 'granola notes' -> 'granola'.\n"
        "- Never invent providers outside `supported_providers`."
    )
    decision = _call_haiku_json(
        cfg,
        system_prompt=system_prompt,
        user_payload={
            "input": raw[:200],
            "supported_providers": SUPPORTED_PROVIDERS,
        },
        schema=ProviderAliasDecision,
        max_tokens=140,
    )
    if isinstance(decision, dict):
        prov = str(decision.get("provider") or "").strip().lower()
        prov = _EXACT_PROVIDER_MAP.get(re.sub(r"[^a-z0-9]", "", prov), prov)
        alias = re.sub(r"[^a-zA-Z0-9._ -]", "", " ".join(str(decision.get("alias") or "").split()))[:48].strip()
        if prov in SUPPORTED_PROVIDERS:
            return {"provider": prov, "alias": alias}

    return {"provider": "", "alias": ""}


def classify_sync_issue(
    cfg: BrainConfig | None,
    raw_error: str,
    *,
    provider_name: str = "",
) -> dict[str, Any] | None:
    """Classify an unfamiliar sync/connector error using Gemini Decision 2 (with DeepSeek fallback).

    Returns ``{"needs_reconnect": bool, "transient": bool, "credits_exhausted": bool, "summary": str}``
    or ``None`` when unavailable.
    """
    if cfg is None or not cfg.openrouter_api_key or not (raw_error or "").strip():
        return None
    scrubbed_err = _SENSITIVE_TEXT_RE.sub("[redacted]", str(raw_error))[:600]

    answers = _call_decision_api(
        cfg,
        state={"provider": provider_name[:60], "error": scrubbed_err},
        questions={
            "needs_reconnect": {
                "type": "noul",
                "instructions": "True when OAuth tokens/credentials expired, were revoked, are invalid/unauthorized, or permissions changed.",
            },
            "transient": {
                "type": "noul",
                "instructions": "True when it is a temporary network outage, timeout, rate limit, or 5xx upstream glitch.",
            },
            "credits_exhausted": {
                "type": "noul",
                "instructions": "True ONLY if billing, credits, or plan quota ran out.",
            },
            "cause": {
                "type": "choice",
                "instructions": "Pick the plain-English cause that best describes this sync error.",
                "criteria": {
                    "sign_in_expired": "OAuth/refresh token expired, inactive, or requires re-authentication.",
                    "permission_revoked": "Access or scope permissions were revoked or denied.",
                    "credits_exhausted": "Account credits, billing balance, or plan quota exhausted.",
                    "rate_limited": "API rate limit / 429 throttling.",
                    "temporary_outage": "Temporary timeout, network glitch, or upstream 5xx error.",
                    "unknown_error": "Other unexpected error.",
                },
            },
        },
    )
    if answers is not None:
        cause = _choice_val(answers, "cause", default="unknown_error")
        return {
            "needs_reconnect": _noul_yes(answers, "needs_reconnect", threshold=0.55),
            "transient": _noul_yes(answers, "transient", threshold=0.55),
            "credits_exhausted": _noul_yes(answers, "credits_exhausted", threshold=0.55),
            "summary": _SYNC_ISSUE_SUMMARIES.get(cause, _SYNC_ISSUE_SUMMARIES["unknown_error"]),
        }

    system_prompt = (
        "Classify a third-party app sync error for a non-technical second-brain user.\n"
        "Return strict JSON: "
        '{"needs_reconnect": bool, "transient": bool, "credits_exhausted": bool, "summary": string}.\n'
        "Rules:\n"
        "- `needs_reconnect` is true when OAuth tokens/credentials expired, "
        "were revoked, are invalid/unauthorized, or permissions changed.\n"
        "- `transient` is true when it is a temporary network outage, timeout, rate limit, or 5xx upstream glitch.\n"
        "- `credits_exhausted` is true only if billing/credits/plan quota ran out.\n"
        "- `summary` must be 3-12 plain-English words with zero technical jargon, HTTP codes, stack traces, or paths "
        "(e.g., 'sign-in expired', 'temporary connection hiccup on the last sync')."
    )
    decision = _call_haiku_json(
        cfg,
        system_prompt=system_prompt,
        user_payload={"provider": provider_name[:60], "error": scrubbed_err},
        schema=SyncIssueDecision,
        max_tokens=160,
    )
    if not isinstance(decision, dict):
        return None
    summary = _SENSITIVE_TEXT_RE.sub("", str(decision.get("summary") or "")).strip()[:160]
    return {
        "needs_reconnect": bool(decision.get("needs_reconnect")),
        "transient": bool(decision.get("transient")),
        "credits_exhausted": bool(decision.get("credits_exhausted")),
        "summary": summary,
    }
