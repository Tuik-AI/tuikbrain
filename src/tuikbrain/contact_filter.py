"""Context-aware contact hygiene powered by OpenRouter's Decision Model (+ DeepSeek JSON fallback).

Distinguishes real human contacts from newsletters, sponsors, cold sales pitches,
automated notifications, bots, and generic brand inboxes using sender + message context
rather than brittle regex or hardcoded vendor domain lists.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from tuikbrain.config import APP_DIR, BrainConfig
from tuikbrain.decision_router import _call_decision_api, _call_haiku_json

logger = logging.getLogger(__name__)

_CACHE_VERSION = "v2"
_CACHE_MAX_ENTRIES = 2500
_BATCH_SIZE = 10
_MAX_BATCH_WORKERS = 4
_CACHE_LOCK = threading.Lock()

# Consumer webmail domains used ONLY by extract_registrable_company() so we never
# infer "Gmail" or "Outlook" as someone's employer. Never used to filter out humans.
_FREE_EMAIL_DOMAINS = frozenset(
    {
        "gmail.com",
        "googlemail.com",
        "yahoo.com",
        "yahoo.co.uk",
        "yahoo.fr",
        "hotmail.com",
        "hotmail.co.uk",
        "outlook.com",
        "outlook.pt",
        "live.com",
        "icloud.com",
        "me.com",
        "mac.com",
        "proton.me",
        "protonmail.com",
        "aol.com",
        "hey.com",
        "fastmail.com",
        "gmx.com",
        "zoho.com",
    }
)

# Common two-part public suffixes for clean registrable-domain extraction.
_TWO_PART_TLDS = frozenset(
    {
        "co.uk",
        "org.uk",
        "ac.uk",
        "gov.uk",
        "com.au",
        "net.au",
        "org.au",
        "com.br",
        "org.br",
        "com.pt",
        "co.jp",
        "co.nz",
        "co.za",
        "com.mx",
        "com.es",
        "co.in",
        "com.sg",
        "com.tr",
        "com.ar",
        "com.co",
        "co.il",
        "co.kr",
    }
)

# RFC / email-protocol automated headers (objective protocol metadata, not keyword heuristics).
_PROTOCOL_AUTO_HEADERS = frozenset(
    {
        "list-unsubscribe",
        "list-unsubscribe-post",
        "list-id",
        "feedback-id",
    }
)

# Gmail system category labels indicating non-personal mail.
_PROMO_GMAIL_LABELS = frozenset(
    {"CATEGORY_PROMOTIONS", "CATEGORY_SOCIAL", "CATEGORY_FORUMS", "SPAM", "TRASH"}
)

# Strict RFC system/daemon addresses that are never a human contact.
_RFC_SYSTEM_LOCALS = frozenset(
    {
        "noreply",
        "no-reply",
        "no_reply",
        "donotreply",
        "do-not-reply",
        "do_not_reply",
        "mailer-daemon",
        "postmaster",
        "calendar-notification",
    }
)

# Sources where contacts come directly from human meetings, CRM records, or explicit user input.
_HUMAN_TRUSTED_SOURCES = frozenset(
    {"hubspot", "granola", "fireflies", "googlecalendar", "calendar", "voice", "chat", "vault", "manual"}
)

_PERSON_CRITERIA: dict[str, str] = {
    "human_contact": (
        "A real individual human contact (founder, client, colleague, investor, partner, friend, advisor, "
        "meeting attendee, calendar RSVP guest, or genuine 1:1 personal/business correspondent) worth keeping "
        "and researching in a personal CRM."
    ),
    "newsletter_or_digest": (
        "A newsletter, Substack/Beehiiv/Quora digest, recurring editorial subscription, product/changelog blast, "
        "or automated founder welcome/onboarding drip email (e.g. generic welcome sequence or unsubscribe/opt-in footer)."
    ),
    "sponsor_or_marketing": (
        "A sponsor, advertiser, cold sales/outbound prospecting pitch, paid-mention/guest-post/link pitch, "
        "promotional offer, marketing campaign, or affiliate/partner/bounty program blast."
    ),
    "automated_or_bot": (
        "An automated system notification, login/auth code, receipt or invoice, calendar system mailer, "
        "e-sign or app relay ('Someone via Docusign', 'Someone via Notion'), meeting recorder bot "
        "('Fred from Fireflies.ai', Otter, Fathom), or SaaS/portal alert."
    ),
    "generic_brand_inbox": (
        "A company, brand, or team inbox (e.g. 'Acme Team', 'Support', 'Billing', hello@, info@, welcome@, hi@) "
        "rather than a specific individual human."
    ),
}

_COMPANY_CRITERIA: dict[str, str] = {
    "human_contact": (
        "A real business, organization, client, partner, or startup entity worth keeping in a founder's CRM."
    ),
    "automated_or_bot": (
        "An email-relay artifact, mail subdomain placeholder (like 'Mail' or 'Updates'), spam domain, "
        "or automated notification platform rather than a real business relationship."
    ),
}

_VALID_NOISE_CATEGORIES = frozenset(
    {"newsletter_or_digest", "sponsor_or_marketing", "automated_or_bot", "generic_brand_inbox"}
)

_HEADER_LINE_RE = re.compile(r"^(?:#\s+.*|-\s+\*\*(?:Account|From|To|Date|Subject|Cc|Source):\*\*.*)$")


def normalize_email(email: str) -> str:
    return (email or "").strip().lower()


def _canonical_self_key(email: str) -> str:
    """Normalize Gmail dot-insensitivity and +aliases when matching the user's own accounts."""
    e = normalize_email(email)
    if "@" not in e:
        return e
    local, dom = e.split("@", 1)
    local = local.split("+", 1)[0]
    if dom in {"gmail.com", "googlemail.com"}:
        local = local.replace(".", "")
        dom = "gmail.com"
    return f"{local}@{dom}"


def split_domain_parts(domain_or_email: str) -> tuple[list[str], str, str]:
    """Return (subdomains, brand_label, registrable_domain) from an email or domain."""
    raw = (domain_or_email or "").strip().lower()
    if "@" in raw:
        raw = raw.split("@", 1)[1]
    raw = re.sub(r"^https?://", "", raw).split("/", 1)[0].split(":", 1)[0].strip(".")
    if not raw or "." not in raw:
        return [], raw, raw

    labels = [p for p in raw.split(".") if p]
    if len(labels) <= 2:
        return [], labels[0], ".".join(labels)

    tail2 = ".".join(labels[-2:])
    if tail2 in _TWO_PART_TLDS and len(labels) >= 3:
        return labels[:-3], labels[-3], ".".join(labels[-3:])
    return labels[:-2], labels[-2], ".".join(labels[-2:])


def extract_registrable_domain(domain_or_email: str) -> str:
    """Return the clean registrable domain (stripping mail/updates/www subdomains)."""
    _, _, reg = split_domain_parts(domain_or_email)
    return reg


def extract_registrable_company(email: str) -> str | None:
    """Infer a clean company name from a corporate email, skipping webmail providers and subdomains."""
    e = normalize_email(email)
    if "@" not in e:
        return None
    _, brand, reg = split_domain_parts(e)
    if not reg or reg in _FREE_EMAIL_DOMAINS:
        return None
    clean_brand = re.sub(r"[-_]+", " ", brand).strip()
    if len(clean_brand) < 2:
        return None
    return clean_brand.title()


def is_stale_company_label(company: str, email: str) -> bool:
    """Return True if a stored company string is just a subdomain of email or a consumer webmail provider."""
    comp = (company or "").strip().lower()
    if not comp or not email or "@" not in email:
        return False
    subs, _, reg = split_domain_parts(email)
    if comp in {s.lower() for s in subs}:
        return True
    if reg in _FREE_EMAIL_DOMAINS:
        free_brand = reg.split(".", 1)[0]
        if comp in {free_brand, reg}:
            return True
    return False


def build_email_snippet(body: str, *, head_chars: int = 420, tail_chars: int = 280) -> tuple[str, str]:
    """Strip vault note metadata lines and return compact (head, tail) prose excerpts for context."""
    raw_lines = (body or "").splitlines()
    prose_lines: list[str] = []
    started = False
    for line in raw_lines:
        stripped = line.strip()
        if not started:
            if not stripped or _HEADER_LINE_RE.match(stripped):
                continue
            started = True
        prose_lines.append(line)
    cleaned = re.sub(r"\n{3,}", "\n\n", "\n".join(prose_lines)).strip()
    if not cleaned:
        return "", ""
    head = cleaned[:head_chars].strip()
    if len(cleaned) <= head_chars + 40:
        return head, ""
    tail = cleaned[-tail_chars:].strip()
    return head, tail


def _cache_path() -> Path:
    custom = (os.environ.get("TUIKBRAIN_CONTACT_CACHE_PATH") or "").strip()
    if custom:
        return Path(custom).expanduser()
    return APP_DIR / "contact_filter_cache.json"


def _load_cache() -> dict[str, dict[str, Any]]:
    path = _cache_path()
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def _save_cache(entries: dict[str, dict[str, Any]]) -> None:
    path = _cache_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        if len(entries) > _CACHE_MAX_ENTRIES:
            ordered = sorted(
                entries.items(),
                key=lambda kv: float((kv[1] or {}).get("ts") or 0.0),
                reverse=True,
            )[:_CACHE_MAX_ENTRIES]
            entries = dict(ordered)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(entries, ensure_ascii=False), encoding="utf-8")
        with contextlib.suppress(OSError):
            tmp.chmod(0o600)
        tmp.replace(path)
    except Exception as exc:
        logger.debug("Skipping contact filter cache write: %s", exc)


def _fingerprint_contact(payload: dict[str, Any]) -> str:
    blob = json.dumps({"v": _CACHE_VERSION, **payload}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:24]


def _check_deterministic_truths(
    *,
    name: str,
    email: str,
    page_type: str,
    source: str,
    frontmatter: dict[str, Any] | None,
    self_emails: set[str] | None,
    has_human_engagement: bool,
) -> tuple[bool, str, str] | None:
    """Resolve objective non-heuristic truths before invoking the Decision Model.

    Returns ``(is_noise, category, reason)`` if deterministically resolved, else ``None``.
    """
    fm = frontmatter or {}
    status_flag = str(fm.get("contact_status") or fm.get("contact_kind") or "").strip().lower()
    if status_flag in {"verified", "manual", "human", "human_contact", "keep"}:
        return False, "human", "explicitly verified"
    if status_flag in {"noise", "newsletter", "sponsor", "spam", "automated", "ignore"}:
        return True, status_flag, f"marked {status_flag}"

    e = normalize_email(email or str(fm.get("email") or ""))
    src = (source or str(fm.get("source") or "")).strip().lower()

    # 1. Self-account identity
    if e and self_emails:
        own_canon = {_canonical_self_key(x) for x in self_emails if x}
        if _canonical_self_key(e) in own_canon:
            return True, "self", "user's own connected email account"

    # 2. Strict RFC system/daemon addresses (never a human person)
    if e and "@" in e:
        local_part, dom = e.split("@", 1)
        local_base = local_part.split("+", 1)[0]
        if local_base in _RFC_SYSTEM_LOCALS or dom == "calendar.google.com":
            return True, "automated_or_bot", f"system/no-reply address ({e})"

    # 3. Trusted human sources (meetings, CRM, voice memos, direct user saves)
    if has_human_engagement or src in _HUMAN_TRUSTED_SOURCES:
        return False, "human", f"trusted human source ({src or 'engagement'})"

    # 4. Company pages are real organizations unless explicitly flagged or lacking corporate identity
    if page_type == "company":
        if not e and not name.strip():
            return True, "automated_or_bot", "empty company record"

    return None


def _compact_context_for_model(item: dict[str, Any]) -> dict[str, Any]:
    ctx_list = item.get("recent_context") or []
    compact_ctx: list[dict[str, str]] = []
    for c in ctx_list[:2]:
        if not isinstance(c, dict):
            continue
        entry: dict[str, str] = {}
        for k, cap in (("type", 24), ("source", 24), ("subject", 140), ("head", 420), ("tail", 280), ("snippet", 360)):
            val = str(c.get(k) or "").strip()
            if val:
                entry[k] = val[:cap]
        if entry:
            compact_ctx.append(entry)
    return {
        "name": str(item.get("name") or "").strip()[:120],
        "email": normalize_email(str(item.get("email") or ""))[:160],
        "company": str(item.get("company") or "").strip()[:100],
        "page_type": str(item.get("page_type") or "person").strip().lower(),
        "source": str(item.get("source") or "").strip().lower()[:40],
        "recent_context": compact_ctx,
    }


def _interpret_decision_answer(ans: Any, *, page_type: str) -> tuple[bool, str, str] | None:
    if not isinstance(ans, dict):
        return None
    choice = str(ans.get("choice") or "").strip().lower()
    if not choice:
        return None
    probs = ans.get("probabilities") if isinstance(ans.get("probabilities"), dict) else {}
    p_human = probs.get("human_contact")
    p_human_f = float(p_human) if isinstance(p_human, (int, float)) else (1.0 if choice == "human_contact" else 0.0)

    if choice == "human_contact" and p_human_f >= 0.45:
        return False, "human", f"decision model: human_contact ({p_human_f:.2f})"

    if choice == "human_contact" and p_human_f < 0.45:
        non_human = {k: float(v) for k, v in probs.items() if k != "human_contact" and isinstance(v, (int, float))}
        if non_human:
            choice = max(non_human, key=non_human.get)

    if page_type == "company" and choice == "generic_brand_inbox":
        return False, "human", "company entity"

    if choice in _VALID_NOISE_CATEGORIES:
        conf = float(ans.get("confidence") or (1.0 - p_human_f))
        return True, choice, f"decision model: {choice} ({conf:.2f})"

    return False, "human", "decision model: human_contact"


def _classify_chunk_via_decision_api(
    cfg: BrainConfig,
    chunk: list[tuple[str, dict[str, Any]]],
) -> dict[str, tuple[bool, str, str]]:
    """Classify up to ~10 contacts in ONE batched OpenRouter Decision API call (~250 ms)."""
    state_contacts: list[dict[str, Any]] = []
    questions: dict[str, dict[str, Any]] = {}
    id_to_meta: dict[str, tuple[str, str]] = {}

    for idx, (item_key, payload) in enumerate(chunk):
        qid = f"c{idx}"
        ptype = payload["page_type"]
        id_to_meta[qid] = (item_key, ptype)
        state_contacts.append({"id": qid, **payload})
        criteria = _COMPANY_CRITERIA if ptype == "company" else _PERSON_CRITERIA
        questions[qid] = {
            "type": "choice",
            "instructions": (
                f"Classify contact '{qid}' ({payload['name']} <{payload['email']}>, "
                f"type={ptype}, source={payload['source']}) using its sender info and recent_context."
            ),
            "criteria": criteria,
        }

    answers = _call_decision_api(
        cfg,
        state={"contacts": state_contacts},
        questions=questions,
        timeout_s=10.0,
    )
    if not isinstance(answers, dict):
        return {}

    resolved: dict[str, tuple[bool, str, str]] = {}
    for qid, (item_key, ptype) in id_to_meta.items():
        verdict = _interpret_decision_answer(answers.get(qid), page_type=ptype)
        if verdict is not None:
            resolved[item_key] = verdict
    return resolved


def _classify_chunk_via_fallback_llm(
    cfg: BrainConfig,
    chunk: list[tuple[str, dict[str, Any]]],
) -> dict[str, tuple[bool, str, str]]:
    """Fallback batched JSON classifier on DeepSeek when the Decision API is unavailable."""
    contacts_payload = [{"id": f"c{idx}", **payload} for idx, (_, payload) in enumerate(chunk)]
    id_to_meta = {f"c{idx}": (item_key, payload["page_type"]) for idx, (item_key, payload) in enumerate(chunk)}

    system_prompt = (
        "You classify contacts for a founder's personal CRM / Second Brain based on sender details and message context.\n"
        "For each contact id, choose ONE category:\n"
        "- human_contact: real individual human (client, colleague, investor, partner, friend, meeting/calendar RSVP guest, genuine 1:1 correspondent).\n"
        "- newsletter_or_digest: newsletter, digest, editorial publication, product changelog, or automated welcome/onboarding sequence.\n"
        "- sponsor_or_marketing: sponsor, advertiser, cold sales/outbound pitch, paid-mention pitch, promo, or partner/bounty blast.\n"
        "- automated_or_bot: automated notification, receipt, auth code, e-sign/app relay ('via Docusign', 'via Notion'), or meeting recorder bot ('Fred from Fireflies.ai').\n"
        "- generic_brand_inbox: generic company/brand/team inbox ('Acme Team', hello@, support@, welcome@) rather than a specific human.\n"
        'Return strict JSON: {"results": {"c0": {"category": "...", "reason": "short 3-8 word reason"}, ...}}.'
    )
    parsed = _call_haiku_json(
        cfg,
        system_prompt=system_prompt,
        user_payload={"contacts": contacts_payload},
        max_tokens=max(260, 70 * len(chunk)),
        timeout_s=12.0,
    )
    raw_results = parsed.get("results") if isinstance(parsed, dict) else None
    if not isinstance(raw_results, dict):
        return {}

    resolved: dict[str, tuple[bool, str, str]] = {}
    for qid, (item_key, ptype) in id_to_meta.items():
        entry = raw_results.get(qid)
        if not isinstance(entry, dict):
            continue
        cat = str(entry.get("category") or "").strip().lower()
        reason = str(entry.get("reason") or cat).strip()[:120]
        if ptype == "company" and cat == "generic_brand_inbox":
            resolved[item_key] = (False, "human", "company entity")
        elif cat in _VALID_NOISE_CATEGORIES:
            resolved[item_key] = (True, cat, f"llm: {reason}")
        else:
            resolved[item_key] = (False, "human", f"llm: {reason or 'human_contact'}")
    return resolved


def classify_contacts_batch(
    cfg: BrainConfig | None,
    items: list[dict[str, Any]],
    *,
    self_emails: set[str] | None = None,
    use_cache: bool = True,
) -> dict[str, tuple[bool, str, str]]:
    """Classify a batch of contacts using deterministic truths, persistent cache, and batched Decision Model.

    Each item should contain ``key`` (unique identifier), plus optional ``name``, ``email``,
    ``company``, ``page_type``, ``source``, ``frontmatter``, ``has_human_engagement``, and
    ``recent_context`` (list of message context dicts).
    Returns ``{key: (is_noise, category, reason)}``.
    """
    results: dict[str, tuple[bool, str, str]] = {}
    if not items:
        return results

    cache = _load_cache() if use_cache else {}
    pending: list[tuple[str, str, dict[str, Any]]] = []  # (item_key, fingerprint, compact_payload)

    for idx, item in enumerate(items):
        key = str(item.get("key") or f"item_{idx}")
        fm = item.get("frontmatter") if isinstance(item.get("frontmatter"), dict) else {}
        name = str(item.get("name") or fm.get("title") or "").strip()
        email = normalize_email(str(item.get("email") or fm.get("email") or ""))
        ptype = str(item.get("page_type") or "person").strip().lower()
        src = str(item.get("source") or fm.get("source") or "").strip().lower()
        has_eng = bool(item.get("has_human_engagement"))

        truth = _check_deterministic_truths(
            name=name,
            email=email,
            page_type=ptype,
            source=src,
            frontmatter=fm,
            self_emails=self_emails,
            has_human_engagement=has_eng,
        )
        if truth is not None:
            results[key] = truth
            continue

        compact = _compact_context_for_model(
            {
                "name": name,
                "email": email,
                "company": item.get("company") or fm.get("company") or "",
                "page_type": ptype,
                "source": src,
                "recent_context": item.get("recent_context") or [],
            }
        )
        fp = _fingerprint_contact(compact)
        cached = cache.get(fp) if use_cache else None
        if isinstance(cached, dict) and "is_noise" in cached:
            results[key] = (
                bool(cached["is_noise"]),
                str(cached.get("category") or "human"),
                str(cached.get("reason") or "cached"),
            )
            continue

        pending.append((key, fp, compact))

    if not pending:
        return results

    if cfg is None or not getattr(cfg, "openrouter_api_key", ""):
        for key, _fp, _payload in pending:
            results[key] = (False, "human", "offline/no API key")
        return results

    chunks: list[list[tuple[str, str, dict[str, Any]]]] = [
        pending[i : i + _BATCH_SIZE] for i in range(0, len(pending), _BATCH_SIZE)
    ]

    def _run_chunk(
        chunk_entries: list[tuple[str, str, dict[str, Any]]],
    ) -> dict[str, tuple[str, tuple[bool, str, str]]]:
        model_input = [(k, p) for k, _fp, p in chunk_entries]
        fp_by_key = {k: fp for k, fp, _p in chunk_entries}
        verdicts = _classify_chunk_via_decision_api(cfg, model_input)
        missing = [(k, p) for k, p in model_input if k not in verdicts]
        if missing:
            verdicts.update(_classify_chunk_via_fallback_llm(cfg, missing))
        out: dict[str, tuple[str, tuple[bool, str, str]]] = {}
        for k, _p in model_input:
            if k in verdicts:
                out[k] = (fp_by_key[k], verdicts[k])
        return out

    cache_dirty = False
    now_ts = time.time()
    if len(chunks) == 1:
        chunk_outputs = [_run_chunk(chunks[0])]
    else:
        with ThreadPoolExecutor(max_workers=min(_MAX_BATCH_WORKERS, len(chunks))) as pool:
            chunk_outputs = list(pool.map(_run_chunk, chunks))

    for out_map in chunk_outputs:
        for key, (fp, verdict) in out_map.items():
            results[key] = verdict
            if use_cache:
                cache[fp] = {
                    "is_noise": verdict[0],
                    "category": verdict[1],
                    "reason": verdict[2],
                    "ts": now_ts,
                }
                cache_dirty = True

    for key, _fp, _payload in pending:
        if key not in results:
            results[key] = (False, "human", "classifier unavailable")

    if use_cache and cache_dirty:
        with _CACHE_LOCK:
            merged = _load_cache()
            merged.update(cache)
            _save_cache(merged)

    return results


def classify_contact_noise(
    *,
    name: str = "",
    email: str = "",
    company: str = "",
    page_type: str = "person",
    source: str = "",
    frontmatter: dict[str, Any] | None = None,
    self_emails: set[str] | None = None,
    has_human_engagement: bool = False,
    recent_context: list[dict[str, str]] | None = None,
    cfg: BrainConfig | None = None,
    use_cache: bool = True,
) -> tuple[bool, str, str]:
    """Classify a single contact using deterministic truths + cached context-aware Decision Model."""
    verdicts = classify_contacts_batch(
        cfg,
        [
            {
                "key": "single",
                "name": name,
                "email": email,
                "company": company,
                "page_type": page_type,
                "source": source,
                "frontmatter": frontmatter or {},
                "has_human_engagement": has_human_engagement,
                "recent_context": recent_context or [],
            }
        ],
        self_emails=self_emails,
        use_cache=use_cache,
    )
    return verdicts.get("single", (False, "human", "default"))


def is_automated_email_message(
    *,
    headers: dict[str, str] | None = None,
    label_ids: list[str] | set[str] | None = None,
    subject: str = "",
    body: str = "",
    sender_name: str = "",
    sender_email: str = "",
    self_emails: set[str] | None = None,
    cfg: BrainConfig | None = None,
    use_cache: bool = True,
) -> tuple[bool, str]:
    """Return (True, reason) if an incoming email is automated, promotional, newsletter, sponsor, cold pitch, or self."""
    norm_hdrs = {str(k).lower(): str(v).strip() for k, v in (headers or {}).items() if k and v is not None}

    # 1. Objective RFC protocol headers (zero API cost)
    for h in _PROTOCOL_AUTO_HEADERS:
        if norm_hdrs.get(h):
            return True, f"protocol header {h}"

    prec = norm_hdrs.get("precedence", "").lower()
    if prec in {"bulk", "list", "junk", "auto_reply"}:
        return True, f"precedence={prec}"

    auto_sub = norm_hdrs.get("auto-submitted", "").lower()
    if auto_sub and auto_sub != "no":
        return True, f"auto-submitted={auto_sub}"

    # 2. Gmail system category labels (zero API cost)
    labels = {str(x).upper() for x in (label_ids or ())}
    if labels & _PROMO_GMAIL_LABELS:
        return True, f"gmail_label={sorted(labels & _PROMO_GMAIL_LABELS)[0]}"

    # 3. Context-aware Decision Model (+ DeepSeek fallback) using sender + message head/tail
    head, tail = build_email_snippet(body)
    ctx_entry = {
        "type": "email",
        "source": "gmail",
        "subject": (subject or "").strip()[:140],
        "head": head,
        "tail": tail,
    }
    is_noise, cat, reason = classify_contact_noise(
        name=sender_name,
        email=sender_email,
        source="gmail",
        self_emails=self_emails,
        recent_context=[ctx_entry],
        cfg=cfg,
        use_cache=use_cache,
    )
    if is_noise:
        return True, f"{cat}: {reason}"
    return False, ""
