from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import yaml

from tuikbrain.ai import OpenRouterClient
from tuikbrain.billing import TREG_TOPUP_URL, credits_message, is_credits_error
from tuikbrain.config import BrainConfig
from tuikbrain.contact_filter import (
    build_email_snippet,
    classify_contacts_batch,
    extract_registrable_company,
    extract_registrable_domain,
    is_stale_company_label,
)
from tuikbrain.db import ensure_timeline_table, get_conn
from tuikbrain.indexer import parse_markdown, serialize_markdown, slugify, sync_single_file
from tuikbrain.search import _safe_vault_path, snapshot_page_version

logger = logging.getLogger(__name__)

TREG_BASE_URL = "https://treg.to/call"

_FREE_EMAIL_DOMAINS = {
    "gmail.com",
    "googlemail.com",
    "yahoo.com",
    "hotmail.com",
    "outlook.com",
    "live.com",
    "icloud.com",
    "me.com",
    "proton.me",
    "protonmail.com",
    "aol.com",
}
_LINKEDIN_PERSON_RE = re.compile(
    r"https?://(?:[a-z]{2,3}\.)?linkedin\.com/in/([A-Za-z0-9\-_%]+)", re.IGNORECASE
)
_LINKEDIN_COMPANY_RE = re.compile(
    r"https?://(?:[a-z]{2,3}\.)?linkedin\.com/company/([A-Za-z0-9\-_%]+)", re.IGNORECASE
)
_X_PROFILE_RE = re.compile(
    r"https?://(?:www\.)?(?:x|twitter)\.com/([A-Za-z0-9_]{2,30})(?:/|\b)", re.IGNORECASE
)
_X_RESERVED = {"home", "explore", "search", "intent", "share", "i", "hashtag", "settings", "compose"}
_COMPANY_SUFFIX_RE = re.compile(
    r"\b(inc|llc|ltd|corp|corporation|co|gmbh|lda|sa|ai|io|hq)\b\.?", re.IGNORECASE
)


def load_enrichment_config(cfg: BrainConfig) -> dict[str, Any]:
    if not cfg.enrichment_path.exists():
        return {
            "cooldown_days": 7,
            "max_cost_per_call_usd": 0.25,
            "max_enrich_per_maintain": 5,
            "sections": {},
            "protected_sections": ["Assessment", "Private Notes", "Manual Notes", "Relationships"],
            "providers": {},
        }
    return yaml.safe_load(cfg.enrichment_path.read_text(encoding="utf-8")) or {}


def _extract_linkedin_handle(url_or_handle: str, entity_type: str) -> str:
    val = (url_or_handle or "").strip()
    if not val:
        return ""
    if "linkedin.com" not in val.lower():
        return val.strip("/")
    pat = _LINKEDIN_COMPANY_RE if entity_type == "company" else _LINKEDIN_PERSON_RE
    m = pat.search(val)
    if m:
        return m.group(1).strip("/").lower()
    return ""


_IDENTITY_SCALAR_KEYS = (
    "email",
    "personal_email",
    "phone",
    "linkedin_url",
    "linkedin_handle",
    "domain",
    "website",
    "company",
    "role",
)


def _normalize_phone_value(raw_phone: str) -> str:
    digits = re.sub(r"\D+", "", raw_phone)
    if not digits:
        return ""
    return f"+{digits}" if raw_phone.lstrip().startswith("+") else digits


def _extract_x_handle_from_fm(fm: dict[str, Any]) -> str:
    x_val = fm.get("x_handle") or fm.get("twitter") or fm.get("username")
    if not (x_val and str(x_val).strip()):
        return ""
    cleaned_x = str(x_val).strip().lstrip("@").split("/")[-1]
    return cleaned_x if cleaned_x and cleaned_x.lower() not in _X_RESERVED else ""


def _infer_company_domain(fields: dict[str, Any]) -> str:
    comp_dom = str(fields.get("domain") or fields.get("website") or "").strip().lower()
    if comp_dom:
        return extract_registrable_domain(comp_dom)
    email_str = str(fields.get("email") or "")
    if "@" in email_str:
        edom = extract_registrable_domain(email_str)
        if edom and edom not in _FREE_EMAIL_DOMAINS:
            return edom
    return ""


def _clean_identity_fields(fm: dict[str, Any], title: str, entity_type: str) -> dict[str, Any]:
    fields: dict[str, Any] = {}
    for k in _IDENTITY_SCALAR_KEYS:
        v = fm.get(k)
        s = str(v).strip() if v else ""
        if s and s.upper() != "N/A":
            fields[k] = s

    if fields.get("phone"):
        norm_phone = _normalize_phone_value(fields["phone"])
        if norm_phone:
            fields["phone"] = norm_phone
        else:
            fields.pop("phone", None)

    if fields.get("linkedin_url") and not fields.get("linkedin_handle"):
        lh = _extract_linkedin_handle(fields["linkedin_url"], entity_type)
        if lh:
            fields["linkedin_handle"] = lh

    if cleaned_x := _extract_x_handle_from_fm(fm):
        fields["username"] = cleaned_x
        fields["x_handle"] = cleaned_x

    if comp_dom := _infer_company_domain(fields):
        fields["company_domain"] = comp_dom

    name_key = {"person": ("full_name", "full_name"), "company": ("name", "name")}.get(entity_type)
    if name_key:
        fm_key, out_key = name_key
        resolved_name = str(fm.get(fm_key) or title or "").strip()
        if resolved_name:
            fields[out_key] = resolved_name
    return fields


def _norm_stem(text: str) -> str:
    s = _COMPANY_SUFFIX_RE.sub("", (text or "").lower())
    return " ".join(re.sub(r"[^a-z0-9]+", " ", s).split())


def _direct_identity_anchor(identities: dict[str, Any]) -> tuple[bool, str] | None:
    if identities.get("linkedin_url") or identities.get("linkedin_handle"):
        return True, "linkedin"
    if identities.get("x_handle") or identities.get("username"):
        return True, "x_handle"
    if identities.get("domain") or identities.get("website"):
        return True, "domain"
    if identities.get("phone") and len(re.sub(r"\D+", "", str(identities["phone"]))) >= 7:
        return True, "phone"
    return None


def _person_disambiguating_anchor(
    title: str,
    identities: dict[str, Any],
    fm: dict[str, Any],
    edges: list[dict[str, Any]],
    mentions: list[dict[str, Any]],
) -> tuple[bool, str]:
    email = str(identities.get("email") or "").strip().lower()
    if email and "@" in email:
        edom = email.split("@", 1)[1]
        if edom and edom not in _FREE_EMAIL_DOMAINS:
            return True, "corporate_email"
    if identities.get("company"):
        return True, "name_and_company"
    if any(e.get("relation") == "works_at" for e in edges):
        return True, "name_and_company_edge"
    if email and (identities.get("role") or fm.get("role") or mentions):
        return True, "email_with_context"
    return (
        False,
        f"Skipped external lookup for '{title}' to avoid matching the wrong person. "
        "add a company name, work email, or LinkedIn/X link to enrich.",
    )


def _company_disambiguating_anchor(
    title: str,
    identities: dict[str, Any],
    fm: dict[str, Any],
    edges: list[dict[str, Any]],
    mentions: list[dict[str, Any]],
) -> tuple[bool, str]:
    if identities.get("company") or fm.get("location") or fm.get("industry") or edges or mentions:
        return True, "company_with_context"
    words = [w for w in re.split(r"\s+", title.strip()) if len(w) >= 2]
    if len(words) >= 2:
        return True, "distinctive_company_name"
    return (
        False,
        f"Skipped external lookup for '{title}' to avoid matching the wrong company. "
        "add a website domain or LinkedIn URL to enrich.",
    )


def _has_disambiguating_anchor(
    page_type: str,
    title: str,
    identities: dict[str, Any],
    fm: dict[str, Any],
    edges: list[dict[str, Any]],
    mentions: list[dict[str, Any]],
) -> tuple[bool, str]:
    """Ensure external lookup has enough context to avoid matching the wrong person/company."""
    direct = _direct_identity_anchor(identities)
    if direct is not None:
        return direct
    if page_type == "person":
        return _person_disambiguating_anchor(title, identities, fm, edges, mentions)
    return _company_disambiguating_anchor(title, identities, fm, edges, mentions)


def _flatten_strings(obj: Any) -> str:
    if obj is None:
        return ""
    if isinstance(obj, dict):
        return " ".join(_flatten_strings(v) for v in obj.values())
    if isinstance(obj, list):
        return " ".join(_flatten_strings(v) for v in obj)
    return str(obj)


def _extract_returned_name(payload: dict[str, Any], inner: dict[str, Any]) -> str:
    for src in (payload, inner):
        if isinstance(src, dict):
            for k in ("full_name", "name", "display_name"):
                val = src.get(k)
                if isinstance(val, str) and val.strip():
                    return val.strip()
    return ""


def _extract_treg_inner(payload: dict[str, Any]) -> dict[str, Any]:
    out = payload.get("output")
    if isinstance(out, dict):
        return out
    data = payload.get("data")
    if isinstance(data, dict):
        return data
    return payload


def _check_treg_person_company_anchor(
    flat: str,
    identities: dict[str, Any],
) -> tuple[bool, str]:
    has_strong_person_anchor = any(
        identities.get(k) for k in ("email", "linkedin_url", "x_handle", "phone")
    )
    if identities.get("company") and not has_strong_person_anchor:
        co_stem = _norm_stem(str(identities["company"]))
        if co_stem and co_stem not in _norm_stem(flat):
            return False, f"candidate did not reference company '{identities['company']}'"
    return True, "ok"


def _check_treg_company_domain(
    payload: dict[str, Any],
    inner: dict[str, Any],
    identities: dict[str, Any],
) -> tuple[bool, str]:
    known_dom = str(identities.get("company_domain") or identities.get("domain") or "").lower().removeprefix("www.")
    if known_dom and not identities.get("linkedin_url"):
        ret_dom = str(
            inner.get("domain") or inner.get("website") or payload.get("domain") or payload.get("website") or ""
        ).lower()
        if ret_dom and known_dom not in ret_dom:
            return False, f"returned domain '{ret_dom}' did not match '{known_dom}'"
    return True, "ok"


def _check_treg_anchor_consistency(
    payload: dict[str, Any],
    inner: dict[str, Any],
    flat: str,
    title: str,
    identities: dict[str, Any],
    page_type: str,
) -> tuple[bool, str]:
    returned_name = _extract_returned_name(payload, inner)
    title_tokens = [t.lower() for t in re.findall(r"[A-Za-z0-9]{2,}", title)]
    if returned_name and title_tokens and not any(tok in returned_name.lower() for tok in title_tokens):
        return False, f"returned name '{returned_name}' did not match '{title}'"
    if page_type == "person":
        return _check_treg_person_company_anchor(flat, identities)
    if page_type == "company":
        return _check_treg_company_domain(payload, inner, identities)
    return True, "ok"


def _verify_treg_match(
    payload: Any,
    title: str,
    identities: dict[str, Any],
    page_type: str,
) -> tuple[bool, str]:
    """Reject obvious false-positive matches returned by external providers."""
    if not isinstance(payload, dict) or not payload:
        return False, "empty response"

    inner = _extract_treg_inner(payload)
    if isinstance(inner.get("people"), list) and not inner.get("people"):
        return False, "empty people search result"
    if (
        isinstance(payload.get("output"), dict)
        and payload.get("_treg")
        and not any(v not in (None, "", [], {}) for v in inner.values())
    ):
        return False, "empty treg miss"

    flat = _flatten_strings(payload).lower()
    if not flat.strip():
        return False, "empty payload text"

    return _check_treg_anchor_consistency(payload, inner, flat, title, identities, page_type)


_GITHUB_PROFILE_RE = re.compile(r"https?://(?:www\.)?github\.com/([A-Za-z0-9\-]{1,39})(?:[/?#\s\"']|$)", re.IGNORECASE)
_GITHUB_RESERVED = {
    "features",
    "enterprise",
    "topics",
    "collections",
    "trending",
    "events",
    "sponsors",
    "login",
    "signup",
    "pricing",
    "about",
    "orgs",
    "apps",
    "marketplace",
}


def _treg_candidate_dicts(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        return []
    candidates: list[dict[str, Any]] = [payload]
    for key in ("output", "data", "person"):
        sub = payload.get(key)
        if isinstance(sub, dict):
            candidates.append(sub)
    output = payload.get("output")
    if isinstance(output, dict) and isinstance(output.get("people"), list) and len(output["people"]) == 1:
        first_person = output["people"][0]
        if isinstance(first_person, dict):
            candidates.append(first_person)
    return candidates


def _extract_phone_from_obj(obj: dict[str, Any]) -> str:
    for pk in ("phone", "mobile", "direct_phone", "phone_number"):
        pv = obj.get(pk)
        if isinstance(pv, str) and len(re.sub(r"\D+", "", pv)) >= 7:
            return pv.strip()
    plist = obj.get("phone_numbers") or obj.get("phones")
    if isinstance(plist, list) and plist:
        first_p = plist[0]
        if isinstance(first_p, dict):
            first_p = first_p.get("number") or first_p.get("phone")
        if isinstance(first_p, str) and len(re.sub(r"\D+", "", first_p)) >= 7:
            return first_p.strip()
    return ""


def _extract_emails_from_obj(obj: dict[str, Any], found: dict[str, str]) -> None:
    if not found.get("personal_email"):
        for ek in ("personal_email", "personalEmail"):
            ev = obj.get(ek)
            if isinstance(ev, str) and "@" in ev:
                found["personal_email"] = ev.strip()
                break
        if not found.get("personal_email"):
            pel = obj.get("personal_emails")
            if isinstance(pel, list) and pel and isinstance(pel[0], str) and "@" in pel[0]:
                found["personal_email"] = pel[0].strip()

    if not found.get("email"):
        for wk in ("work_email", "email"):
            wv = obj.get(wk)
            if isinstance(wv, str) and "@" in wv:
                dom = wv.split("@", 1)[1].strip().lower()
                if dom in _FREE_EMAIL_DOMAINS and not found.get("personal_email") and wk == "email":
                    found["personal_email"] = wv.strip()
                else:
                    found["email"] = wv.strip()
                break


def _extract_social_handles_from_text(text: str, page_type: str) -> dict[str, str]:
    found: dict[str, str] = {}
    li_pat = _LINKEDIN_COMPANY_RE if page_type == "company" else _LINKEDIN_PERSON_RE
    if m_li := li_pat.search(text):
        handle = m_li.group(1).strip("/")
        kind = "company" if page_type == "company" else "in"
        found["linkedin_url"] = f"https://www.linkedin.com/{kind}/{handle}"
        found["linkedin_handle"] = handle.lower()
    if page_type == "person":
        for m_x in _X_PROFILE_RE.finditer(text):
            if m_x.group(1).lower() not in _X_RESERVED:
                found["x_handle"] = m_x.group(1)
                break
    return found


def _extract_verified_handles_from_treg(
    payload: Any,
    page_type: str,
) -> dict[str, str]:
    flat = _flatten_strings(payload)
    found = _extract_social_handles_from_text(flat, page_type)
    if page_type != "person":
        return found

    for m_gh in _GITHUB_PROFILE_RE.finditer(flat):
        if m_gh.group(1).lower() not in _GITHUB_RESERVED:
            found["github_url"] = f"https://github.com/{m_gh.group(1)}"
            break

    for obj in _treg_candidate_dicts(payload):
        if not found.get("phone") and (phone := _extract_phone_from_obj(obj)):
            found["phone"] = phone
        _extract_emails_from_obj(obj, found)
    return found


def _collect_web_research_anchors(identities: dict[str, Any]) -> list[str]:
    anchors: list[str] = []
    if identities.get("company"):
        anchors.append(_norm_stem(str(identities["company"])))
    if identities.get("domain"):
        anchors.append(str(identities["domain"]).lower().removeprefix("www."))
    for key in ("website", "linkedin_handle", "x_handle"):
        if identities.get(key):
            anchors.append(str(identities[key]).lower())
    email = str(identities.get("email") or "").lower()
    if "@" in email:
        edom = email.split("@", 1)[1]
        if edom not in _FREE_EMAIL_DOMAINS:
            anchors.append(edom.split(".")[0])
    return [a for a in anchors if len(a) >= 3]


def _verify_and_extract_web_research(
    web_res: dict[str, Any] | None,
    title: str,
    identities: dict[str, Any],
    page_type: str,
) -> tuple[bool, dict[str, str], str]:
    """Validate web research against known anchors and extract verified LinkedIn/X URLs."""
    if not web_res:
        return False, {}, "no web response"
    summary = str(web_res.get("summary") or "").strip()
    if not summary or "NO_CONFIRMED_MATCH" in summary.upper():
        return False, {}, "no confirmed web match"

    citations = web_res.get("citations") or []
    combined = summary + "\n" + " ".join(
        f"{c.get('title', '')} {c.get('url', '')}" for c in citations if isinstance(c, dict)
    )
    combined_low = combined.lower()

    title_tokens = [t.lower() for t in re.findall(r"[A-Za-z0-9]{2,}", title)]
    if title_tokens and not any(tok in combined_low for tok in title_tokens):
        return False, {}, f"web results did not mention '{title}'"

    anchors = _collect_web_research_anchors(identities)
    if anchors:
        norm_comb = _norm_stem(combined)
        if not any((a in combined_low or a in norm_comb) for a in anchors):
            return False, {}, "web results did not match entity anchors (prevented false positive)"

    discovered = _extract_social_handles_from_text(combined, page_type)
    return True, discovered, "ok"


def _call_treg(
    token: str,
    endpoint: str,
    body: dict[str, Any],
    max_cost_usd: float,
    *,
    method: str = "POST",
) -> tuple[dict[str, Any] | None, float, str | None]:
    headers = {
        "X-Treg-Token": token,
        "X-Treg-Route-Max-Cost": str(max_cost_usd),
    }
    verb = (method or "POST").strip().upper()
    if verb != "GET":
        headers["Content-Type"] = "application/json"
    try:
        with httpx.Client(timeout=45.0) as client:
            if verb == "GET":
                resp = client.get(f"{TREG_BASE_URL}/{endpoint}", headers=headers, params=body)
            else:
                resp = client.post(f"{TREG_BASE_URL}/{endpoint}", headers=headers, json=body)
            cost_micro = resp.headers.get("X-Treg-Cost-Micro")
            cost_usd = float(cost_micro) / 1_000_000.0 if cost_micro else 0.0
            if resp.status_code >= 400:
                if is_credits_error(resp.status_code, resp.text[:300]):
                    return None, cost_usd, f"CREDITS_EXHAUSTED: {credits_message('treg')}"
                return None, cost_usd, f"HTTP {resp.status_code}: {resp.text[:300]}"
            return resp.json(), cost_usd, None
    except Exception as exc:
        return None, 0.0, str(exc)


def _enabled_opt_ins(
    *,
    include_phone: bool = False,
    include_personal_email: bool = False,
    deep: bool = False,
) -> set[str]:
    flags: set[str] = set()
    if include_phone or deep:
        flags.add("include_phone")
    if include_personal_email or deep:
        flags.add("include_personal_email")
    if deep:
        flags.add("people_search")
    if deep or include_phone or include_personal_email:
        flags.add("resolve_identity")
    return flags


def _should_run_treg_spec(
    spec: dict[str, Any],
    identities: dict[str, Any],
    enabled_opt_ins: set[str],
) -> bool:
    opt_in = str(spec.get("opt_in_flag") or "").strip()
    if opt_in and opt_in not in enabled_opt_ins:
        return False
    when_missing = spec.get("when_missing_any") or []
    if when_missing and not any(not identities.get(k) for k in when_missing):
        return False
    req_any = spec.get("requires_any") or []
    return not req_any or any(k in identities for k in req_any)


_TREG_ENDPOINT_FIELDS: dict[str, tuple[str, ...]] = {
    "treg.people.enrich": ("email", "linkedin_url", "linkedin_handle", "domain", "company", "full_name"),
    "treg.companies.enrich": ("domain", "website", "linkedin_url", "name"),
    "treg.people.search": ("full_name", "company_domain", "title"),
    "treg.people.phone.find": ("linkedin_url", "linkedin_handle", "email", "domain", "full_name"),
    "treg.people.email.find": ("linkedin_url", "linkedin_handle", "email", "domain", "full_name"),
    "treg.people.email.find.personal": ("linkedin_url", "linkedin_handle", "email"),
}


def _build_treg_request_body(spec: dict[str, Any], identities: dict[str, Any]) -> dict[str, Any]:
    endpoint = str(spec.get("endpoint") or "")
    req_body: dict[str, Any] = {
        k: identities[k] for k in (spec.get("requires_any") or []) if k in identities
    }
    for k in _TREG_ENDPOINT_FIELDS.get(endpoint, ()):
        if k in identities:
            req_body[k] = identities[k]

    if endpoint == "treg.people.search":
        if not req_body.get("company_domain") and identities.get("company") and identities.get("full_name"):
            req_body["q"] = f"{identities['full_name']} {identities['company']}"
    elif endpoint in ("treg.people.phone.find", "treg.people.email.find"):
        if not req_body.get("domain") and identities.get("company_domain"):
            req_body["domain"] = identities["company_domain"]
    elif endpoint == "treg.people.identity.resolve" and identities.get("email"):
        req_body = {"email": identities["email"]}

    if spec.get("extra_body"):
        req_body.update(spec["extra_body"])
    return req_body


def _split_protected_sections(
    body: str, protected_names: list[str]
) -> tuple[str, dict[str, str]]:
    """Extract ## <ProtectedName> blocks verbatim so enrichment never overwrites human notes."""
    if not body.strip():
        return "", {}
    protected_lower = {name.strip().lower(): name.strip() for name in protected_names}
    lines = body.splitlines()
    kept_protected: dict[str, list[str]] = {}
    other_lines: list[str] = []
    current_protected: str | None = None

    for line in lines:
        m = re.match(r"^##\s+(.+?)\s*$", line)
        if m:
            heading = m.group(1).strip()
            if heading.lower() in protected_lower:
                current_protected = protected_lower[heading.lower()]
                kept_protected[current_protected] = [f"## {current_protected}"]
                continue
            else:
                current_protected = None
        if current_protected is not None:
            kept_protected[current_protected].append(line)
        else:
            other_lines.append(line)

    preserved = {k: "\n".join(v).strip() for k, v in kept_protected.items()}
    return "\n".join(other_lines).strip(), preserved


_PRIMARY_TREG_ENDPOINTS = frozenset(
    {"treg.people.enrich", "treg.companies.enrich", "treg.people.identity.resolve", "treg.people.search"}
)


def _apply_discovered_handles(
    discovered: dict[str, str],
    identities: dict[str, Any],
    fm: dict[str, Any] | None,
    *,
    allowed_fm_keys: tuple[str, ...],
) -> None:
    for dk, dv in discovered.items():
        if not dv or identities.get(dk):
            continue
        identities[dk] = dv
        if dk == "x_handle":
            identities["username"] = dv
        if fm is not None and dk in allowed_fm_keys:
            fm[dk] = dv


def _build_research_hints(identities: dict[str, Any], fm: dict[str, Any] | None = None) -> list[str]:
    hints: list[str] = []
    for k in ("company", "role", "domain", "website", "linkedin_url", "x_handle", "email"):
        v = (fm.get(k) if fm else None) or identities.get(k)
        if not (v and str(v).strip()):
            continue
        if k == "email" and "@" in str(v):
            edom = str(v).split("@", 1)[1]
            if edom.lower() not in _FREE_EMAIL_DOMAINS:
                hints.append(f"work email domain {edom}")
        else:
            hints.append(f"{k}: {v}")
    return hints


def _run_treg_spec_list(
    specs: list[dict[str, Any]],
    *,
    cfg: BrainConfig,
    title: str,
    page_type: str,
    identities: dict[str, Any],
    fm: dict[str, Any] | None,
    enabled_opt_ins: set[str],
    max_cost: float,
    treg_results: list[dict[str, Any]],
    sources: list[str],
    warnings: list[str],
    on_raw_record: Callable[[str, dict[str, Any], float], None] | None = None,
) -> float:
    spent = 0.0
    for spec in specs:
        if not _should_run_treg_spec(spec, identities, enabled_opt_ins):
            continue
        endpoint = str(spec.get("endpoint") or "")
        req_body = _build_treg_request_body(spec, identities)
        if not req_body:
            continue
        spec_max_cost = min(max_cost, float(spec.get("max_cost_usd", max_cost)))
        method = str(spec.get("method") or "POST").upper()
        if method != "POST":
            payload, cost, err = _call_treg(cfg.treg_token, endpoint, req_body, spec_max_cost, method=method)
        else:
            payload, cost, err = _call_treg(cfg.treg_token, endpoint, req_body, spec_max_cost)
        spent += cost
        if err:
            warnings.append(f"{endpoint}: {err}")
            continue
        if payload is None:
            continue
        ok, reason = _verify_treg_match(payload, title, identities, page_type)
        if not ok:
            warnings.append(f"{endpoint}: rejected candidate ({reason})")
            continue
        treg_results.append({"endpoint": endpoint, "cost_usd": cost, "data": payload})
        if "treg.to" not in sources:
            sources.append("treg.to")
        discovered = _extract_verified_handles_from_treg(payload, page_type)
        _apply_discovered_handles(
            discovered,
            identities,
            fm,
            allowed_fm_keys=("linkedin_url", "x_handle", "phone", "personal_email", "email", "github_url"),
        )
        if on_raw_record is not None:
            on_raw_record(endpoint, payload, cost)
    return spent


def _run_web_research_fallback(
    ai: OpenRouterClient,
    *,
    title: str,
    page_type: str,
    identities: dict[str, Any],
    fm: dict[str, Any] | None,
    query: str,
    max_tokens: int,
    sources: list[str],
    warnings: list[str],
    reject_prefix: str,
    unavailable_prefix: str,
    on_raw_record: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any] | None:
    try:
        raw_web = ai.web_research(query, max_results=5, max_tokens=max_tokens)
        ok_web, web_handles, web_reason = _verify_and_extract_web_research(
            raw_web, title, identities, page_type
        )
        if ok_web and raw_web:
            sources.append("web_research")
            _apply_discovered_handles(
                web_handles,
                identities,
                fm,
                allowed_fm_keys=("linkedin_url", "x_handle"),
            )
            if on_raw_record is not None:
                on_raw_record(raw_web)
            return raw_web
        warnings.append(f"{reject_prefix} ({web_reason}).")
    except Exception as exc:
        warnings.append(f"{unavailable_prefix}: {exc}")
    return None


def _run_anchored_provider_waterfall(
    *,
    cfg: BrainConfig,
    ai: OpenRouterClient,
    provider_specs: list[dict[str, Any]],
    title: str,
    page_type: str,
    identities: dict[str, Any],
    fm: dict[str, Any] | None,
    enabled_opt_ins: set[str],
    max_cost: float,
    web_prompt_suffix: str,
    web_max_tokens: int,
    web_reject_prefix: str,
    web_unavailable_prefix: str,
    no_treg_warning: str | None = None,
    on_treg_record: Callable[[str, dict[str, Any], float], None] | None = None,
    on_web_record: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None, list[str], list[str], float]:
    treg_results: list[dict[str, Any]] = []
    sources: list[str] = []
    warnings: list[str] = []
    total_cost = 0.0

    primary_specs = [s for s in provider_specs if s.get("endpoint") in _PRIMARY_TREG_ENDPOINTS]
    secondary_specs = [s for s in provider_specs if s.get("endpoint") not in _PRIMARY_TREG_ENDPOINTS]

    if cfg.treg_token:
        total_cost += _run_treg_spec_list(
            primary_specs,
            cfg=cfg, title=title, page_type=page_type, identities=identities, fm=fm,
            enabled_opt_ins=enabled_opt_ins, max_cost=max_cost,
            treg_results=treg_results, sources=sources, warnings=warnings,
            on_raw_record=on_treg_record,
        )

    web_research_data: dict[str, Any] | None = None
    missing_social = page_type == "person" and not (
        identities.get("linkedin_url") or identities.get("linkedin_handle") or identities.get("x_handle")
    )
    if cfg.openrouter_api_key and (not treg_results or missing_social):
        hints = _build_research_hints(identities, fm)
        hint_str = f" ({'; '.join(hints)})" if hints else ""
        web_query = f"Find the {page_type} '{title}'{hint_str}. {web_prompt_suffix}"
        web_research_data = _run_web_research_fallback(
            ai,
            title=title, page_type=page_type, identities=identities, fm=fm,
            query=web_query, max_tokens=web_max_tokens,
            sources=sources, warnings=warnings,
            reject_prefix=web_reject_prefix, unavailable_prefix=web_unavailable_prefix,
            on_raw_record=on_web_record,
        )
    elif no_treg_warning and not treg_results and not cfg.treg_token:
        warnings.append(no_treg_warning)

    if cfg.treg_token:
        total_cost += _run_treg_spec_list(
            secondary_specs,
            cfg=cfg, title=title, page_type=page_type, identities=identities, fm=fm,
            enabled_opt_ins=enabled_opt_ins, max_cost=max_cost,
            treg_results=treg_results, sources=sources, warnings=warnings,
            on_raw_record=on_treg_record,
        )

    return treg_results, web_research_data, sources, warnings, total_cost


def _load_or_init_entity_page(
    cfg: BrainConfig,
    slug_or_name: str,
    *,
    domain: str | None,
    email: str | None,
    company: str | None,
) -> tuple[str, str, str, Path, dict[str, Any], str, str, datetime | None]:
    with get_conn(cfg) as conn:
        row = conn.execute(
            """
            SELECT slug, title, page_type, source_path, content, frontmatter, last_enriched_at
            FROM pages
            WHERE deleted_at IS NULL
              AND (slug = %s OR LOWER(title) = LOWER(%s) OR slug = %s OR slug = %s)
            LIMIT 1
            """,
            (
                slug_or_name,
                slug_or_name,
                f"people/{slugify(slug_or_name)}",
                f"companies/{slugify(slug_or_name)}",
            ),
        ).fetchone()

    if row:
        slug = row["slug"]
        title = row["title"]
        page_type = row["page_type"]
        rel_path = row["source_path"] or f"{slug}.md"
        file_path = _safe_vault_path(cfg.vault_path, rel_path)
        if file_path.exists():
            old_raw = file_path.read_text(encoding="utf-8")
            fm, body = parse_markdown(old_raw)
        else:
            fm = dict(row["frontmatter"] or {})
            body = row["content"] or ""
            old_raw = serialize_markdown(fm, body)
        return slug, title, page_type, file_path, fm, body, old_raw, row["last_enriched_at"]

    page_type = "company" if (domain and not email and not company) else "person"
    folder = "companies" if page_type == "company" else "people"
    slug = f"{folder}/{slugify(slug_or_name)}"
    title = slug_or_name.strip()
    file_path = _safe_vault_path(cfg.vault_path, f"{slug}.md")
    file_path.parent.mkdir(parents=True, exist_ok=True)
    return slug, title, page_type, file_path, {"type": page_type, "title": title}, "", "", None


def _record_raw_enrichment_row(
    cfg: BrainConfig, slug: str, provider: str, endpoint: str, payload: dict[str, Any], cost: float
) -> None:
    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw_records (entity_slug, provider, endpoint, payload, cost_usd)
                VALUES (%s, %s, %s, %s::jsonb, %s)
                """,
                (slug, provider, endpoint, json.dumps(payload, default=str), cost),
            )
        conn.commit()


def _load_entity_brain_context(
    cfg: BrainConfig,
    slug: str,
    title: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    with get_conn(cfg) as conn:
        ensure_timeline_table(conn)
        mentions = conn.execute(
            """
            SELECT slug, title, page_type, LEFT(content, 500) AS snippet
            FROM pages
            WHERE deleted_at IS NULL AND slug != %s
              AND (content ILIKE '%%' || %s || '%%' OR frontmatter::text ILIKE '%%' || %s || '%%')
            ORDER BY updated_at DESC
            LIMIT 8
            """,
            (slug, title, slug),
        ).fetchall()
        edges = conn.execute(
            "SELECT source_slug, target_slug, relation FROM edges WHERE source_slug = %s OR target_slug = %s",
            (slug, slug),
        ).fetchall()
        timeline_rows = conn.execute(
            """
            SELECT fact_date, category, summary, source_slug
            FROM timeline_facts
            WHERE entity_slug = %s
            ORDER BY fact_date DESC, id DESC
            LIMIT 15
            """,
            (slug,),
        ).fetchall()
    return [dict(m) for m in mentions], [dict(e) for e in edges], [dict(t) for t in timeline_rows]


def _infer_company_from_edges(slug: str, edges: list[dict[str, Any]]) -> str:
    for edge in edges:
        if edge.get("source_slug") == slug and edge.get("relation") == "works_at":
            return str(edge.get("target_slug") or "").split("/")[-1].replace("-", " ").title()
    return ""


def _synthesize_enrichment_markdown(
    ai: OpenRouterClient,
    ecfg: dict[str, Any],
    page_type: str,
    prompt_payload: dict[str, Any],
) -> str:
    sections_cfg = (ecfg.get("sections") or {}).get(page_type) or [
        {"name": "Summary", "guidance": "Concise synthesis of who/what this entity is."},
        {"name": "Key Signals", "guidance": "Notable facts, activity, and relationships."},
    ]
    section_instructions = "\n".join(
        f"- ## {s['name']}: {s.get('guidance', '')}" for s in sections_cfg
    )
    return ai.chat(
        [
            {
                "role": "system",
                "content": (
                    "You are the contact & company enrichment synthesizer for Tuik Brain. "
                    "Produce clean Markdown using ONLY the requested `## <Section>` headings in exact order. "
                    "Cite slugs like [meetings/2026-11-10-sync] where helpful. "
                    "Never invent facts not supported by the data; mark missing areas briefly as unknown. "
                    "Do NOT include a top `# Title` heading and do NOT generate protected sections like Assessment."
                ),
            },
            {
                "role": "user",
                "content": (
                    f"Required sections:\n{section_instructions}\n\n"
                    f"Data:\n{json.dumps(prompt_payload, indent=2, default=str)[:18000]}"
                ),
            },
        ],
        role="enrich",
        temperature=0.2,
        max_tokens=4000,
        reasoning_effort="low",
    )


def _persist_enriched_entity(
    cfg: BrainConfig,
    *,
    slug: str,
    title: str,
    page_type: str,
    file_path: Path,
    fm: dict[str, Any],
    old_raw: str,
    synthesized: str,
    protected_names: list[str],
    preserved_protected: dict[str, str],
) -> None:
    if old_raw.strip():
        snapshot_page_version(
            cfg, slug=slug, title=title, page_type=page_type, raw_markdown=old_raw, reason="pre-enrich"
        )

    fm["type"] = page_type
    fm["title"] = title
    fm["last_enriched_at"] = datetime.now(UTC).isoformat()

    parts = [f"# {title}", "", synthesized.strip()]
    for pname in protected_names:
        if pname in preserved_protected:
            parts.extend(["", preserved_protected[pname]])

    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_text(serialize_markdown(fm, "\n".join(parts) + "\n"), encoding="utf-8")

    sync_single_file(cfg, file_path, embed=True, force=True)
    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE pages SET last_enriched_at = NOW() WHERE slug = %s", (slug,))
        conn.commit()


def _credits_exhausted_fields(warnings: list[str]) -> dict[str, Any]:
    if not any("CREDITS_EXHAUSTED:" in str(w) for w in warnings):
        return {}
    return {
        "treg_credits_exhausted": True,
        "treg_topup_url": TREG_TOPUP_URL,
        "credits_notice": credits_message("treg"),
    }


def enrich_entity(
    cfg: BrainConfig,
    slug_or_name: str,
    *,
    email: str | None = None,
    phone: str | None = None,
    linkedin_url: str | None = None,
    x_handle: str | None = None,
    domain: str | None = None,
    company: str | None = None,
    include_phone: bool = False,
    include_personal_email: bool = False,
    deep: bool = False,
    force: bool = False,
) -> dict[str, Any]:
    ecfg = load_enrichment_config(cfg)
    cooldown_days = int(ecfg.get("cooldown_days", 7))
    max_cost = float(ecfg.get("max_cost_per_call_usd", 0.25))

    slug, title, page_type, file_path, fm, body, old_raw, last_enriched = _load_or_init_entity_page(
        cfg, slug_or_name, domain=domain, email=email, company=company
    )
    if not force and last_enriched is not None:
        age_days = (datetime.now(UTC) - last_enriched).total_seconds() / 86400.0
        if age_days < cooldown_days:
            return {
                "slug": slug,
                "status": "skipped_cooldown",
                "age_days": round(age_days, 2),
                "cooldown_days": cooldown_days,
            }

    overrides = {
        "email": email,
        "phone": phone,
        "linkedin_url": linkedin_url,
        "x_handle": x_handle.lstrip("@") if x_handle else None,
        "domain": domain,
        "company": company,
    }
    fm.update({k: v for k, v in overrides.items() if v})

    mentions, edges, timeline_rows = _load_entity_brain_context(cfg, slug, title)
    if page_type == "person" and not fm.get("company") and (co_name := _infer_company_from_edges(slug, edges)):
        fm["company"] = co_name

    identities = _clean_identity_fields(fm, title, page_type)
    provider_specs = (ecfg.get("providers") or {}).get(page_type) or []
    ai = OpenRouterClient(cfg)
    anchor_ok, anchor_reason = _has_disambiguating_anchor(
        page_type, title, identities, fm, edges, mentions
    )
    enabled_opt_ins = _enabled_opt_ins(
        include_phone=include_phone,
        include_personal_email=include_personal_email,
        deep=deep,
    )

    treg_results: list[dict[str, Any]] = []
    web_research_data: dict[str, Any] | None = None
    enrichment_sources: list[str] = ["brain_context"]
    warnings: list[str] = []
    total_cost = 0.0

    if not anchor_ok:
        warnings.append(anchor_reason)
    else:
        treg_results, web_research_data, extra_sources, warnings, total_cost = _run_anchored_provider_waterfall(
            cfg=cfg, ai=ai, provider_specs=provider_specs,
            title=title, page_type=page_type, identities=identities, fm=fm,
            enabled_opt_ins=enabled_opt_ins, max_cost=max_cost,
            web_prompt_suffix=(
                "Verify the result matches ALL provided anchors (especially company/domain). "
                "If multiple people/companies share this name and you cannot confirm the match, "
                "reply ONLY with NO_CONFIRMED_MATCH. "
                "Otherwise provide official LinkedIn profile URL, X/Twitter profile URL if public, "
                "current role/company, what they are building, public posts/theses, "
                "notable launches or deals, and career trajectory."
            ),
            web_max_tokens=2000,
            web_reject_prefix="Web research skipped/rejected",
            web_unavailable_prefix="Web research unavailable",
            no_treg_warning="External enrichment unavailable; synthesizing from existing brain context only.",
            on_treg_record=lambda ep, payload, cost: _record_raw_enrichment_row(
                cfg, slug, "treg.to", ep, payload, cost
            ),
            on_web_record=lambda raw_web: _record_raw_enrichment_row(
                cfg, slug, "web_research", "openrouter.web", raw_web, 0.0
            ),
        )
        enrichment_sources.extend(extra_sources)

    protected_names = list(ecfg.get("protected_sections") or ["Assessment", "Private Notes"])
    existing_unprotected, preserved_protected = _split_protected_sections(body, protected_names)

    prompt_payload = {
        "entity": {"slug": slug, "title": title, "type": page_type, "frontmatter": fm},
        "treg_enrichment": treg_results,
        "web_research": web_research_data,
        "timeline_facts": timeline_rows,
        "brain_mentions": mentions,
        "graph_edges": edges,
        "existing_notes": existing_unprotected[:3000],
    }
    synthesized = _synthesize_enrichment_markdown(ai, ecfg, page_type, prompt_payload)
    _persist_enriched_entity(
        cfg,
        slug=slug,
        title=title,
        page_type=page_type,
        file_path=file_path,
        fm=fm,
        old_raw=old_raw,
        synthesized=synthesized,
        protected_names=protected_names,
        preserved_protected=preserved_protected,
    )

    return {
        "slug": slug,
        "status": "enriched",
        "model": cfg.models.enrich,
        "sources": enrichment_sources,
        "treg_calls": len(treg_results),
        "web_research_used": bool(web_research_data and web_research_data.get("summary")),
        "web_citations": len((web_research_data or {}).get("citations") or []),
        "treg_cost_usd": round(total_cost, 6),
        "warnings": warnings,
        "path": str(file_path),
        **_credits_exhausted_fields(warnings),
    }


def _classify_enrichment_readiness(
    ptype: str,
    identities: dict[str, Any],
    *,
    anchor_ok: bool,
    anchor_kind: str,
) -> tuple[str, str]:
    if ptype == "person":
        if identities.get("linkedin_url") or identities.get("x_handle"):
            return (
                "ready_social_posts",
                "Has LinkedIn/X handle: ready to pull recent posts, bio, and full background right now.",
            )
        if anchor_ok:
            via = "work email" if anchor_kind == "corporate_email" else "name + company"
            return (
                "ready_waterfall",
                f"Can use {via} to find their LinkedIn/X profile first, then pull recent posts and background.",
            )
        return (
            "needs_hint",
            "Missing a company, work email, or LinkedIn link. "
            "Share one hint first so I don't match the wrong person.",
        )

    if identities.get("linkedin_url") or identities.get("domain") or identities.get("website"):
        return (
            "ready_waterfall",
            "Has website/LinkedIn: ready to pull company profile, positioning, and recent news.",
        )
    if anchor_ok:
        return (
            "ready_waterfall",
            "Can look up official website and LinkedIn company page from name + context.",
        )
    return "needs_hint", "Add their website domain or LinkedIn URL so I match the exact company."


_EMAIL_ADDR_IN_HDR_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")


def _collect_self_emails_for_filter(conn: Any) -> set[str]:
    """Collect the user's own email addresses from connected accounts (and high-frequency inbound 'to' headers)."""
    own: set[str] = set()
    try:
        from tuikbrain.connectors.composio_ingest import list_all_composio_accounts

        for accs in list_all_composio_accounts().values():
            for acc in accs:
                em = str(acc.get("email") or "").strip().lower()
                if em and "@" in em:
                    own.add(em)
    except Exception:
        pass
    try:
        to_rows = conn.execute(
            """
            SELECT frontmatter->>'to' AS to_hdr, COUNT(*) AS cnt
            FROM pages
            WHERE deleted_at IS NULL
              AND frontmatter->>'source' IN ('gmail', 'outlook')
              AND frontmatter->>'to' IS NOT NULL
            GROUP BY 1
            HAVING COUNT(*) >= 5
            ORDER BY cnt DESC
            LIMIT 10
            """
        ).fetchall()
        for r in to_rows:
            for addr in _EMAIL_ADDR_IN_HDR_RE.findall(str(r.get("to_hdr") or "")):
                own.add(addr.lower())
    except Exception:
        pass
    return own


def _load_contact_context_map(
    conn: Any, emails: set[str]
) -> tuple[set[str], dict[str, list[dict[str, str]]], set[str]]:
    """Collect real message & meeting context for a batch of contact emails.

    Returns ``(human_engaged, context_by_email, automated_only)``:
    - ``human_engaged``: emails that appear in meetings / calendar / CRM notes
    - ``context_by_email``: up to 2 recent email excerpts ``{type, source, subject, head, tail}``
    - ``automated_only``: emails whose ONLY ingested email notes were already flagged ``automated_email=True``
    """
    if not emails:
        return set(), {}, set()
    human_engaged: set[str] = set()
    context_by_email: dict[str, list[dict[str, str]]] = {}
    auto_flags: dict[str, list[bool]] = {}
    try:
        mrows = conn.execute(
            """
            SELECT title, page_type, frontmatter, content
            FROM pages
            WHERE deleted_at IS NULL
              AND (
                page_type = 'meeting'
                OR frontmatter->>'source' IN ('gmail', 'outlook', 'granola', 'fireflies', 'googlecalendar')
              )
            ORDER BY updated_at DESC
            LIMIT 400
            """
        ).fetchall()
        for r in mrows:
            fm = r.get("frontmatter") or {}
            ptype = str(r.get("page_type") or "")
            src = str(fm.get("source") or "").lower()
            content = str(r.get("content") or "")
            if ptype == "meeting" or src in {"granola", "fireflies", "googlecalendar"}:
                low_blob = f"{json.dumps(fm, default=str)} {content[:3000]}".lower()
                for em in emails:
                    if em in low_blob:
                        human_engaged.add(em)
                continue
            from_hdr = str(fm.get("from") or fm.get("sender") or "").lower()
            if not from_hdr:
                continue
            matched = [em for em in emails if em in from_hdr]
            if not matched:
                continue
            is_auto = bool(fm.get("automated_email"))
            subj = str(r.get("title") or fm.get("title") or "")[:140]
            head, tail = build_email_snippet(content)
            ctx_entry = {
                "type": "email",
                "source": src or "gmail",
                "subject": subj,
                "head": head,
                "tail": tail,
            }
            for em in matched:
                auto_flags.setdefault(em, []).append(is_auto)
                bucket = context_by_email.setdefault(em, [])
                if len(bucket) < 2:
                    bucket.append(ctx_entry)
    except Exception:
        return set(), {}, set()

    automated_only = {
        em
        for em, flags in auto_flags.items()
        if flags and all(flags) and em not in human_engaged
    }
    return human_engaged, context_by_email, automated_only


def _fix_stale_subdomain_company(fm: dict[str, Any], email: str) -> None:
    """Repair legacy person stubs where company was mistakenly inferred from a mail subdomain or webmail host."""
    comp = str(fm.get("company") or "").strip()
    if comp and email and is_stale_company_label(comp, email):
        better = extract_registrable_company(email)
        if better:
            fm["company"] = better
        else:
            fm.pop("company", None)


def _classify_contact_rows(
    cfg: BrainConfig,
    rows: list[dict[str, Any]],
    *,
    self_emails: set[str],
    human_engaged: set[str],
    context_by_email: dict[str, list[dict[str, str]]],
    automated_only: set[str],
) -> dict[str, tuple[bool, str, str]]:
    """Run batched context-aware contact classification over a list of page rows."""
    verdicts: dict[str, tuple[bool, str, str]] = {}
    batch_items: list[dict[str, Any]] = []

    for row in rows:
        slug = str(row["slug"])
        fm = dict(row.get("frontmatter") or {})
        ptype = str(row.get("page_type") or "person")
        title = str(row.get("title") or "")
        email = str(fm.get("email") or "").strip().lower()
        src = str(fm.get("source") or "").strip().lower()
        has_eng = bool(email and email in human_engaged)

        if ptype == "person" and email and email in automated_only and src in {"gmail", "outlook", ""}:
            verdicts[slug] = (True, "automated_or_bot", "only seen in automated/promotional emails")
            continue

        ctx = list(context_by_email.get(email) or [])
        if not ctx and row.get("content"):
            head, tail = build_email_snippet(str(row.get("content") or ""), head_chars=280, tail_chars=160)
            if head:
                ctx.append({"type": ptype, "source": src or "vault", "head": head, "tail": tail})

        batch_items.append(
            {
                "key": slug,
                "name": title,
                "email": email,
                "company": str(fm.get("company") or ""),
                "page_type": ptype,
                "source": src,
                "frontmatter": fm,
                "has_human_engagement": has_eng,
                "recent_context": ctx,
            }
        )

    if batch_items:
        verdicts.update(classify_contacts_batch(cfg, batch_items, self_emails=self_emails))
    return verdicts


def classify_page_rows_with_context(
    cfg: BrainConfig,
    rows: list[dict[str, Any]],
) -> dict[str, tuple[bool, str, str]]:
    """Classify arbitrary person/company page rows using live DB email/meeting context and shared cache."""
    if not rows:
        return {}
    with get_conn(cfg) as conn:
        self_emails = _collect_self_emails_for_filter(conn)
        emails = {
            str((r.get("frontmatter") or {}).get("email") or "").strip().lower()
            for r in rows
            if (r.get("frontmatter") or {}).get("email")
        }
        human_engaged, context_by_email, automated_only = _load_contact_context_map(conn, emails)
    return _classify_contact_rows(
        cfg,
        rows,
        self_emails=self_emails,
        human_engaged=human_engaged,
        context_by_email=context_by_email,
        automated_only=automated_only,
    )


def find_noisy_contacts(cfg: BrainConfig, *, limit: int = 200) -> list[dict[str, Any]]:
    """Return existing person/company pages classified as newsletters, sponsors, ads, automated senders, or self."""
    with get_conn(cfg) as conn:
        rows = conn.execute(
            """
            SELECT slug, title, page_type, frontmatter, LEFT(content, 500) AS content, updated_at
            FROM pages
            WHERE deleted_at IS NULL
              AND page_type IN ('person', 'company')
            ORDER BY updated_at DESC
            LIMIT %s
            """,
            (max(1, min(int(limit), 500)),),
        ).fetchall()
        self_emails = _collect_self_emails_for_filter(conn)
        emails = {
            str((r.get("frontmatter") or {}).get("email") or "").strip().lower()
            for r in rows
            if (r.get("frontmatter") or {}).get("email")
        }
        human_engaged, context_by_email, automated_only = _load_contact_context_map(conn, emails)

    verdicts = _classify_contact_rows(
        cfg,
        rows,
        self_emails=self_emails,
        human_engaged=human_engaged,
        context_by_email=context_by_email,
        automated_only=automated_only,
    )
    noisy: list[dict[str, Any]] = []
    for row in rows:
        slug = str(row["slug"])
        is_noise, cat, reason = verdicts.get(slug, (False, "human", ""))
        if is_noise:
            fm = row.get("frontmatter") or {}
            noisy.append(
                {
                    "slug": slug,
                    "title": str(row["title"]),
                    "email": str(fm.get("email") or ""),
                    "category": cat,
                    "reason": reason,
                }
            )
    return noisy


def _build_enrichment_candidate(
    row: dict[str, Any],
    works_at_map: dict[str, str],
) -> dict[str, Any] | None:
    slug = str(row["slug"])
    title = str(row["title"])
    ptype = str(row["page_type"])
    fm = dict(row.get("frontmatter") or {})
    if ptype == "person":
        _fix_stale_subdomain_company(fm, str(fm.get("email") or ""))
    if ptype == "person" and not fm.get("company") and slug in works_at_map:
        fm["company"] = works_at_map[slug]

    identities = _clean_identity_fields(fm, title, ptype)
    content_len = len(str(row.get("content") or "").strip())
    never_enriched = row.get("last_enriched_at") is None
    expected_fields = (
        ("company", "role", "linkedin_url", "x_handle", "email")
        if ptype == "person"
        else ("domain", "linkedin_url", "website")
    )
    missing = [fld for fld in expected_fields if not identities.get(fld)]

    # Skip contacts that are already recently enriched AND have rich profiles + social links
    if not never_enriched and not missing and content_len >= 400:
        return None

    anchor_ok, anchor_kind = _has_disambiguating_anchor(ptype, title, identities, fm, [], [])
    known_info = {
        k: identities[k]
        for k in ("email", "company", "role", "domain", "website", "linkedin_url", "x_handle")
        if identities.get(k)
    }
    readiness, strategy = _classify_enrichment_readiness(
        ptype, identities, anchor_ok=anchor_ok, anchor_kind=anchor_kind
    )
    return {
        "slug": slug,
        "title": title,
        "category": ptype,
        "never_enriched": never_enriched,
        "known_info": known_info,
        "missing_fields": missing,
        "readiness": readiness,
        "recommended_strategy": strategy,
    }


def suggest_enrichment_candidates(
    cfg: BrainConfig,
    *,
    limit: int = 10,
    page_type: str | None = None,
) -> dict[str, Any]:
    """Identify real people and companies missing profile info or social links, filtering out newsletters/sponsors/spam."""
    ecfg = load_enrichment_config(cfg)
    cooldown_days = int(ecfg.get("cooldown_days", 7))
    eff_limit = max(1, min(int(limit), 50))
    types = [page_type] if page_type in ("person", "company") else ["person", "company"]

    with get_conn(cfg) as conn:
        rows = conn.execute(
            """
            SELECT slug, title, page_type, frontmatter, content, last_enriched_at, updated_at
            FROM pages
            WHERE deleted_at IS NULL
              AND page_type = ANY(%s)
            ORDER BY (last_enriched_at IS NULL) DESC, updated_at DESC
            LIMIT 250
            """,
            (types,),
        ).fetchall()

        edge_rows = conn.execute(
            "SELECT source_slug, target_slug, relation FROM edges WHERE relation = 'works_at'"
        ).fetchall()
        self_emails = _collect_self_emails_for_filter(conn)
        emails = {
            str((r.get("frontmatter") or {}).get("email") or "").strip().lower()
            for r in rows
            if (r.get("frontmatter") or {}).get("email")
        }
        human_engaged, context_by_email, automated_only = _load_contact_context_map(conn, emails)

    _free_comp_names = {"gmail", "googlemail", "yahoo", "hotmail", "outlook", "live", "icloud", "me", "proton", "protonmail", "aol"}
    works_at_map = {
        str(er["source_slug"]): comp_title
        for er in edge_rows
        if (comp_title := str(er["target_slug"]).split("/")[-1].replace("-", " ").title())
        and comp_title.lower() not in _free_comp_names
    }

    verdicts = _classify_contact_rows(
        cfg,
        rows,
        self_emails=self_emails,
        human_engaged=human_engaged,
        context_by_email=context_by_email,
        automated_only=automated_only,
    )

    candidates: list[dict[str, Any]] = []
    filtered_noise_count = 0
    for row in rows:
        is_noise, _cat, _reason = verdicts.get(str(row["slug"]), (False, "human", ""))
        if is_noise:
            filtered_noise_count += 1
            continue
        candidate = _build_enrichment_candidate(row, works_at_map)
        if candidate is None:
            continue
        candidates.append(candidate)
        if len(candidates) >= eff_limit:
            break

    return {
        "count": len(candidates),
        "filtered_noise_count": filtered_noise_count,
        "cooldown_days": cooldown_days,
        "candidates": candidates,
    }


def format_enrichment_candidates_markdown(data: dict[str, Any]) -> str:
    """Format enrichment candidates (or honest empty state) in clean, airy plain English for Telegram."""
    candidates = data.get("candidates") or []
    filtered_n = int(data.get("filtered_noise_count") or 0)
    if not candidates:
        extra = (
            f"\n\nI also skipped **{filtered_n}** automated, newsletter, or sponsor senders automatically."
            if filtered_n > 0
            else ""
        )
        return (
            "🔎 **Contacts & Companies Worth Enriching**\n\n"
            "I checked your Tuik Brain: there are no new contacts or companies needing enrichment right now."
            f"{extra}\n\n"
            "Whenever you want me to look up someone (even if they aren't saved in your brain yet), "
            'just ask (for example: "Find the LinkedIn of Garry Tan at Y Combinator").'
        )

    ready = [c for c in candidates if c.get("readiness") != "needs_hint"]
    need_hint = [c for c in candidates if c.get("readiness") == "needs_hint"]

    lines = [f"🔎 **Contacts & Companies Worth Enriching ({len(candidates)})**"]
    if filtered_n > 0:
        lines.append(f"\nAutomatically filtered out **{filtered_n}** newsletters, sponsors, and automated senders.")

    if ready:
        lines.append("\n**Ready to enrich right away:**")
        for c in ready:
            known = c.get("known_info") or {}
            known_bits = [f"{k.replace('_', ' ')}: {v}" for k, v in list(known.items())[:2]]
            missing_bits = ", ".join(m.replace("_", " ") for m in (c.get("missing_fields") or [])[:4])
            meta = f" ({', '.join(known_bits)})" if known_bits else ""
            block = [f"\n• **{c['title']}**{meta}"]
            if missing_bits:
                block.append(f"  **Missing:** {missing_bits}")
            block.append(f"  **Next step:** {c['recommended_strategy']}")
            lines.extend(block)

    if need_hint:
        lines.append("\n**Need a quick hint first:**")
        for c in need_hint:
            missing_bits = ", ".join(m.replace("_", " ") for m in (c.get("missing_fields") or [])[:4])
            block = [f"\n• **{c['title']}**"]
            if missing_bits:
                block.append(f"  **Missing:** {missing_bits}")
            block.append(f"  **Next step:** {c['recommended_strategy']}")
            lines.extend(block)

    lines.append(
        "\nReply with a name to enrich them, or share a company or LinkedIn link for anyone needing a hint."
    )
    return "\n".join(lines)


def _build_lookup_frontmatter(
    page_type: str,
    title: str,
    raw_fields: dict[str, str | None],
) -> dict[str, Any]:
    fm: dict[str, Any] = {"type": page_type, "title": title}
    for key, raw_val in raw_fields.items():
        val = raw_val.strip() if raw_val else ""
        if key == "x_handle":
            val = val.lstrip("@")
        if val:
            fm[key] = val
    return fm


def _run_unanchored_web_lookup(
    ai: OpenRouterClient,
    *,
    title: str,
    page_type: str,
    identities: dict[str, Any],
    sources: list[str],
    warnings: list[str],
) -> dict[str, Any] | None:
    q = (
        f"Find the top public LinkedIn profile candidates for the {page_type} '{title}'. "
        "If there is one unmistakable well-known match, provide their LinkedIn URL, role, and company. "
        "If multiple people share this name, list the top 2-3 distinct candidates "
        "(Name — Role at Company — LinkedIn URL) so the user can confirm which one they meant."
    )
    try:
        raw_web = ai.web_research(q, max_results=5, max_tokens=1200)
        if raw_web and raw_web.get("summary"):
            sources.append("web_candidates")
            _, web_handles, _ = _verify_and_extract_web_research(raw_web, title, identities, page_type)
            li_urls = _LINKEDIN_PERSON_RE.findall(str(raw_web.get("summary") or ""))
            if len({u.lower() for u in li_urls}) == 1 and web_handles.get("linkedin_url"):
                identities["linkedin_url"] = web_handles["linkedin_url"]
                identities["linkedin_handle"] = web_handles["linkedin_handle"]
            return raw_web
    except Exception as exc:
        warnings.append(f"Web lookup unavailable: {exc}")
    return None


def lookup_contact(
    cfg: BrainConfig,
    name: str,
    *,
    company: str | None = None,
    email: str | None = None,
    phone: str | None = None,
    linkedin_url: str | None = None,
    x_handle: str | None = None,
    domain: str | None = None,
    role: str | None = None,
    include_phone: bool = False,
    include_personal_email: bool = False,
    deep: bool = False,
    category: str = "person",
) -> dict[str, Any]:
    """Look up a person or company profile/LinkedIn/X on demand without saving to the Second Brain."""
    ecfg = load_enrichment_config(cfg)
    max_cost = float(ecfg.get("max_cost_per_call_usd", 0.25))
    is_company = category == "company" or bool(domain and not email and not company and category != "person")
    page_type = "company" if is_company else "person"
    title = name.strip()

    fm = _build_lookup_frontmatter(
        page_type,
        title,
        {
            "email": email,
            "phone": phone,
            "linkedin_url": linkedin_url,
            "x_handle": x_handle,
            "domain": domain,
            "company": company,
            "role": role,
        },
    )
    identities = _clean_identity_fields(fm, title, page_type)
    provider_specs = (ecfg.get("providers") or {}).get(page_type) or []
    anchor_ok, anchor_kind = _has_disambiguating_anchor(page_type, title, identities, fm, [], [])
    enabled_opt_ins = _enabled_opt_ins(
        include_phone=include_phone,
        include_personal_email=include_personal_email,
        deep=deep,
    )

    ai = OpenRouterClient(cfg)
    treg_results: list[dict[str, Any]] = []
    web_research_data: dict[str, Any] | None = None
    sources: list[str] = []
    warnings: list[str] = []
    total_cost = 0.0

    if anchor_ok:
        treg_results, web_research_data, sources, warnings, total_cost = _run_anchored_provider_waterfall(
            cfg=cfg, ai=ai, provider_specs=provider_specs,
            title=title, page_type=page_type, identities=identities, fm=None,
            enabled_opt_ins=enabled_opt_ins, max_cost=max_cost,
            web_prompt_suffix=(
                "Verify results match ALL provided anchors (especially company/domain). "
                "If multiple people/companies share this name and you cannot confirm the match, "
                "reply ONLY with NO_CONFIRMED_MATCH. "
                "Otherwise include official LinkedIn URL, X/Twitter URL if public, "
                "current role & company, and recent focus."
            ),
            web_max_tokens=1500,
            web_reject_prefix="Web lookup skipped/rejected",
            web_unavailable_prefix="Web lookup unavailable",
        )
    elif cfg.openrouter_api_key:
        web_research_data = _run_unanchored_web_lookup(
            ai, title=title, page_type=page_type, identities=identities, sources=sources, warnings=warnings
        )
    else:
        warnings.append("Add a company name, work email, or OpenRouter key to look up unanchored names.")

    return {
        "name": title,
        "category": page_type,
        "saved_to_brain": False,
        "anchored": anchor_ok,
        "anchor_kind": anchor_kind if anchor_ok else None,
        "linkedin_url": identities.get("linkedin_url"),
        "x_handle": identities.get("x_handle"),
        "github_url": identities.get("github_url"),
        "email": identities.get("email"),
        "personal_email": identities.get("personal_email"),
        "phone": identities.get("phone"),
        "company": identities.get("company"),
        "role": identities.get("role"),
        "domain": identities.get("domain") or identities.get("website"),
        "sources": sources,
        "treg_results": [{"endpoint": r["endpoint"], "data": r["data"]} for r in treg_results],
        "web_summary": (web_research_data or {}).get("summary"),
        "web_citations": (web_research_data or {}).get("citations") or [],
        "treg_cost_usd": round(total_cost, 6),
        "warnings": warnings,
        **_credits_exhausted_fields(warnings),
    }


def enrich_stale(cfg: BrainConfig, *, limit: int | None = None) -> list[dict[str, Any]]:
    ecfg = load_enrichment_config(cfg)
    cooldown_days = int(ecfg.get("cooldown_days", 7))
    max_items = limit or int(ecfg.get("max_enrich_per_maintain", 5))

    with get_conn(cfg) as conn:
        rows = conn.execute(
            """
            SELECT slug, title, page_type, frontmatter, LEFT(content, 500) AS content
            FROM pages
            WHERE deleted_at IS NULL
              AND page_type IN ('person', 'company')
              AND (
                last_enriched_at IS NULL
                OR last_enriched_at < NOW() - (%s || ' days')::interval
              )
            ORDER BY last_enriched_at NULLS FIRST, updated_at DESC
            LIMIT %s
            """,
            (cooldown_days, max(max_items * 6, 40)),
        ).fetchall()
        self_emails = _collect_self_emails_for_filter(conn)
        emails = {
            str((r.get("frontmatter") or {}).get("email") or "").strip().lower()
            for r in rows
            if (r.get("frontmatter") or {}).get("email")
        }
        human_engaged, context_by_email, automated_only = _load_contact_context_map(conn, emails)

    verdicts = _classify_contact_rows(
        cfg,
        rows,
        self_emails=self_emails,
        human_engaged=human_engaged,
        context_by_email=context_by_email,
        automated_only=automated_only,
    )
    results: list[dict[str, Any]] = []
    for row in rows:
        is_noise, _cat, _reason = verdicts.get(str(row["slug"]), (False, "human", ""))
        if is_noise:
            continue
        try:
            results.append(enrich_entity(cfg, row["slug"]))
        except Exception as exc:
            results.append({"slug": row["slug"], "status": "error", "error": str(exc)})
        if len(results) >= max_items:
            break
    return results
