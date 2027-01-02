"""Smart contact hygiene: distinguish real human contacts from newsletters, sponsors, ads, spam, and automated senders."""

from __future__ import annotations

import re
from typing import Any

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

# Subdomains almost exclusively used by automated, transactional, marketing, or newsletter mailers
_NOISY_MAIL_SUBDOMAINS = frozenset(
    {
        "mail",
        "email",
        "e",
        "em",
        "m",
        "t",
        "mg",
        "send",
        "mailer",
        "newsletter",
        "newsletters",
        "news",
        "updates",
        "update",
        "notifications",
        "notification",
        "notify",
        "marketing",
        "promo",
        "promotions",
        "campaigns",
        "campaign",
        "comms",
        "digest",
        "bounce",
        "bounces",
        "alerts",
        "alert",
        "team",
        "info",
        "noreply",
        "no-reply",
        "automated",
        "outbound",
        "post",
        "msg",
        "messages",
        "links",
        "click",
        "track",
        "trk",
        "service",
        "services",
        "billing",
        "support",
        "reply",
        "hello",
    }
)

# Additional prefixes to strip when inferring a clean brand/company name (not necessarily spam by themselves)
_STRIP_FOR_COMPANY_SUBDOMAINS = _NOISY_MAIL_SUBDOMAINS | frozenset(
    {"www", "app", "go", "try", "get", "my", "partners", "partner", "hq", "mx", "smtp"}
)

# Root domains that represent newsletter platforms, bulk ESPs, e-sign/alert relays, or automated SaaS digests
_BULK_OR_RELAY_ROOT_DOMAINS = frozenset(
    {
        "substack.com",
        "beehiiv.com",
        "convertkit.com",
        "ck.page",
        "kit.com",
        "mailchimp.com",
        "list-manage.com",
        "mcsv.net",
        "rsgsv.net",
        "sendgrid.net",
        "mailgun.org",
        "mailerlite.com",
        "klaviyo.com",
        "hubspotemail.net",
        "hs-send.com",
        "brevo.com",
        "sendinblue.com",
        "constantcontact.com",
        "campaignmonitor.com",
        "customer.io",
        "intercom-mail.com",
        "dripemail2.com",
        "ghost.io",
        "medium.com",
        "quora.com",
        "docusign.net",
        "docusign.com",
        "hellosign.com",
        "pandadoc.com",
        "facebookmail.com",
        "usepylon.com",
        "calendly.com",
        "lu.ma",
        "eventbrite.com",
        "calendar.google.com",
        "amazonses.com",
        "sparkpostmail.com",
        "postmarkapp.com",
        "mandrillapp.com",
        "resend.dev",
        "fireflies.ai",
        "otter.ai",
        "fathom.video",
        "read.ai",
        "avoma.com",
        "grain.com",
        "tldv.io",
        "meetgeek.ai",
    }
)

# Generic / role / automated / marketing / sponsor local-parts (exact match after stripping +tag)
_NOISY_LOCAL_EXACT = frozenset(
    {
        "noreply",
        "no-reply",
        "no_reply",
        "donotreply",
        "do-not-reply",
        "do_not_reply",
        "mailer-daemon",
        "postmaster",
        "bounce",
        "bounces",
        "newsletter",
        "newsletters",
        "news",
        "digest",
        "daily",
        "weekly",
        "updates",
        "update",
        "notifications",
        "notification",
        "notify",
        "alert",
        "alerts",
        "marketing",
        "promo",
        "promotions",
        "offers",
        "deals",
        "sponsor",
        "sponsors",
        "sponsorship",
        "sponsorships",
        "ads",
        "advertising",
        "advertiser",
        "billing",
        "invoice",
        "invoices",
        "receipts",
        "receipt",
        "payments",
        "payment",
        "auth",
        "verify",
        "verification",
        "security",
        "account",
        "accounts",
        "support",
        "help",
        "helpdesk",
        "service",
        "customerservice",
        "customer-support",
        "info",
        "hello",
        "hi",
        "hey",
        "welcome",
        "onboarding",
        "team",
        "community",
        "events",
        "press",
        "media",
        "editorial",
        "editors",
        "bounties",
        "rewards",
        "feedback",
        "survey",
        "subscriptions",
        "subscribe",
        "unsubscribe",
        "calendar-notification",
        "robot",
        "bot",
        "automated",
        "auto",
        "system",
        "admin",
        "webmaster",
        "contact",
        "concierge",
        "growth",
        "partnerships",
        "affiliates",
        "affiliate",
        "dse",
        "dse_na",
        "dse_na2",
        "dse_na3",
        "dse_na4",
        "dse_eu1",
        "reply",
        "mailer",
        "notetaker",
        "assistant",
        "fred",
    }
)

_NOISY_LOCAL_SUBSTRINGS = (
    "noreply",
    "no-reply",
    "no_reply",
    "donotreply",
    "do-not-reply",
    "mailer-daemon",
    "notification",
    "personalized-digest",
    "weekly-digest",
    "daily-digest",
    "newsletter",
    "unsubscribe",
    "+guest-posts",
    "+newsletter",
    "+promo",
    "+updates",
    "+digest",
    "+sponsor",
)

_NOISY_TITLE_SUFFIXES = (
    " team",
    " support",
    " billing",
    " notifications",
    " notification",
    " updates",
    " digest",
    " newsletter",
    " bot",
    " alerts",
    " hq",
    " mail",
    " news",
    " community",
    " security",
    " service",
    " concierge",
    " daily",
    " weekly",
)

_NOISY_TITLE_PREFIXES = (
    "sélection ",
    "seleção ",
    "selection ",
    "digest ",
    "newsletter ",
    "daily brief",
    "weekly digest",
    "weekly roundup",
    "sponsored ",
)

_TITLE_VIA_RE = re.compile(r"\bvia\s+[A-Z][A-Za-z0-9.\- ]{1,40}$")
_TITLE_FROM_AT_RE = re.compile(r"\b(?:from|at)\s+[A-Z][A-Za-z0-9.\- ]{1,40}$")

_CALENDAR_RSVP_RE = re.compile(
    r"^(?:Email:\s*)?(?:Accepted|Declined|Tentative|Updated invitation|Invitation|Canceled event):\s*",
    re.IGNORECASE,
)

# Unambiguous newsletter / marketing / sponsor footer or header markers
_UNAMBIGUOUS_BROADCAST_BODY_RE = re.compile(
    r"(?:"
    r"unsubscribe\s+from\s+this|"
    r"manage\s+(?:your\s+)?(?:email\s+)?preferences|"
    r"update\s+(?:your\s+)?(?:email\s+)?preferences|"
    r"manage\s+(?:your\s+)?subscriptions?|"
    r"view\s+(?:this\s+email\s+)?in\s+(?:your\s+)?browser|"
    r"you(?:'re|\s+are)\s+receiving\s+this\s+(?:email|message)\s+because(?!\s+you\s+are\s+an\s+attendee)|"
    r"opt\s*out\s+of\s+future\s+emails|"
    r"why\s+did\s+i\s+get\s+this|"
    r"sent\s+via\s+substack|"
    r"powered\s+by\s+(?:beehiiv|convertkit|mailchimp|kit|substack|klaviyo|hubspot)|"
    r"this\s+(?:issue|edition|newsletter)\s+is\s+brought\s+to\s+you\s+by|"
    r"today'?s\s+sponsor|"
    r"presented\s+by\s+our\s+sponsor|"
    r"advertise\s+with\s+us|"
    r"no\s+longer\s+wish\s+to\s+receive|"
    r"click\s+here\s+to\s+unsubscribe|"
    r"view\s+program\s+in\s+dub"
    r")",
    re.IGNORECASE,
)

_SECONDARY_BROADCAST_BODY_RES = (
    re.compile(r"\bunsubscribe\b", re.IGNORECASE),
    re.compile(r"\bsponsored\s+by\b|\bour\s+sponsor\b|\bsponsor\s+spotlight\b", re.IGNORECASE),
    re.compile(r"\bnewsletter\b|\bweekly\s+digest\b|\bdaily\s+digest\b", re.IGNORECASE),
    re.compile(r"\bspecial\s+offer\b|\blimited[\s-]time\s+offer\b|\bclaim\s+your\s+discount\b|\b\d{1,2}%\s*off\b", re.IGNORECASE),
    re.compile(r"\bopt[\s-]out\b|\bemail\s+preferences\b", re.IGNORECASE),
    re.compile(r"\bpromotional\b|\badvertisement\b|\bpartner\s+offer\b", re.IGNORECASE),
)

_AUTOMATED_HEADERS = frozenset(
    {
        "list-unsubscribe",
        "list-unsubscribe-post",
        "list-id",
        "x-campaign",
        "x-campaign-id",
        "x-mc-user",
        "x-mailchimp-id",
        "x-mailgun-sid",
        "x-sg-eid",
        "x-beehiiv-id",
        "x-substack-id",
        "x-hubspot-mid",
        "x-marketo-id",
        "x-klaviyo-message-id",
        "feedback-id",
    }
)

_PROMO_GMAIL_LABELS = frozenset(
    {"CATEGORY_PROMOTIONS", "CATEGORY_SOCIAL", "CATEGORY_FORUMS", "SPAM", "TRASH"}
)

_HUMAN_TRUSTED_SOURCES = frozenset(
    {"hubspot", "granola", "fireflies", "googlecalendar", "calendar", "voice", "chat", "vault", "manual"}
)


def normalize_email(email: str) -> str:
    return (email or "").strip().lower()


def _canonical_self_key(email: str) -> str:
    """Normalize Gmail dot-insensitivity and +aliases when matching self accounts."""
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
        registrable = ".".join(labels[-3:])
        brand = labels[-3]
        subs = labels[:-3]
        return subs, brand, registrable

    registrable = ".".join(labels[-2:])
    brand = labels[-2]
    subs = labels[:-2]
    return subs, brand, registrable


def extract_registrable_domain(domain_or_email: str) -> str:
    """Return the clean registrable domain (stripping mail/updates/www subdomains)."""
    _, _, reg = split_domain_parts(domain_or_email)
    return reg


def extract_registrable_company(email: str) -> str | None:
    """Infer a real company name from a corporate email, stripping mail/newsletter/partners subdomains."""
    e = normalize_email(email)
    if "@" not in e:
        return None
    subs, brand, reg = split_domain_parts(e)
    if not reg or reg in _FREE_EMAIL_DOMAINS or reg in _BULK_OR_RELAY_ROOT_DOMAINS:
        return None
    if any(s in _NOISY_LOCAL_SUBSTRINGS for s in (reg, e)):
        return None
    # Pick brand label cleanly (ignoring mail/updates/partners subdomains)
    clean_brand = re.sub(r"[-_]+", " ", brand).strip()
    if len(clean_brand) < 2:
        return None
    return clean_brand.title()


def is_broadcast_body_or_subject(subject: str = "", body: str = "") -> tuple[bool, str]:
    """Detect newsletter, sponsor, ad, or bulk subscription copy inside an email."""
    if _CALENDAR_RSVP_RE.search(subject or "") or "because you are an attendee on the event" in (body or "").lower():
        return False, ""
    text = f"{subject}\n{body[:6000]}"
    if not text.strip():
        return False, ""
    if _UNAMBIGUOUS_BROADCAST_BODY_RE.search(text):
        return True, "newsletter/marketing footer or sponsorship copy"
    hits = sum(1 for rx in _SECONDARY_BROADCAST_BODY_RES if rx.search(text))
    if hits >= 2:
        return True, "multiple marketing/newsletter/sponsor signals"
    return False, ""


def is_automated_email_message(
    *,
    headers: dict[str, str] | None = None,
    label_ids: list[str] | set[str] | None = None,
    subject: str = "",
    body: str = "",
    sender_name: str = "",
    sender_email: str = "",
    self_emails: set[str] | None = None,
) -> tuple[bool, str]:
    """Return (True, reason) if an email is automated, promotional, newsletter, sponsor, or self-sent."""
    norm_hdrs = {str(k).lower(): str(v).strip() for k, v in (headers or {}).items() if k and v is not None}

    for h in _AUTOMATED_HEADERS:
        if norm_hdrs.get(h):
            return True, f"automated header {h}"

    prec = norm_hdrs.get("precedence", "").lower()
    if prec in {"bulk", "list", "junk", "auto_reply"}:
        return True, f"precedence={prec}"

    auto_sub = norm_hdrs.get("auto-submitted", "").lower()
    if auto_sub and auto_sub != "no":
        return True, f"auto-submitted={auto_sub}"

    labels = {str(x).upper() for x in (label_ids or ())}
    if labels & _PROMO_GMAIL_LABELS:
        return True, f"gmail_label={sorted(labels & _PROMO_GMAIL_LABELS)[0]}"

    noisy_sender, cat, reason = classify_contact_noise(
        name=sender_name,
        email=sender_email,
        source="gmail",
        self_emails=self_emails,
    )
    if noisy_sender:
        return True, f"{cat}: {reason}"

    is_broadcast, b_reason = is_broadcast_body_or_subject(subject=subject, body=body)
    if is_broadcast:
        return True, b_reason

    if "CATEGORY_UPDATES" in labels and re.search(r"\bunsubscribe\b|\breceipt\b|\binvoice\b|\bverification\s+code\b", f"{subject}\n{body[:2000]}", re.I):
        return True, "gmail CATEGORY_UPDATES transactional/automated email"

    return False, ""


def _norm_alnum(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (text or "").lower())


def _is_brand_only_person_title(title: str, email: str, company: str = "") -> bool:
    """Detect person stubs whose title is just the company/brand name (e.g. 'Zernio', 'Composio', 'Ranked AI')."""
    t_clean = (title or "").strip()
    if not t_clean:
        return False
    t_norm = _norm_alnum(t_clean)
    if not t_norm:
        return False
    _, brand, reg = split_domain_parts(email)
    brand_norm = _norm_alnum(brand)
    if brand_norm and len(brand_norm) >= 3:
        # Exact match or brand + short suffix like "Ranked AI" vs "ranked.ai"
        reg_norm = _norm_alnum(reg)
        if t_norm in {brand_norm, reg_norm}:
            return True
    if company and _norm_alnum(company) == t_norm and len(t_clean.split()) <= 2:
        # Only treat as brand-only when company also matches the domain brand (not a human surname)
        if brand_norm and brand_norm in t_norm:
            return True
    return False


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
) -> tuple[bool, str, str]:
    """Classify whether a contact/person entry is non-human noise (newsletter, sponsor, spam, automated, or self).

    Returns (is_noise, category, reason).
    """
    fm = frontmatter or {}
    status_flag = str(fm.get("contact_status") or fm.get("contact_kind") or "").strip().lower()
    if status_flag in {"verified", "manual", "human", "keep"}:
        return False, "human", "explicitly verified"
    if status_flag in {"noise", "newsletter", "sponsor", "spam", "automated", "ignore"}:
        return True, status_flag, f"marked {status_flag}"

    e = normalize_email(email or str(fm.get("email") or ""))
    title = (name or str(fm.get("title") or "")).strip()
    title_low = title.lower()
    src = (source or str(fm.get("source") or "")).strip().lower()

    # 1. Self-account check (always filter out the user's own connected emails)
    if e and self_emails:
        own_canon = {_canonical_self_key(x) for x in self_emails if x}
        if _canonical_self_key(e) in own_canon:
            return True, "self", "user's own connected email account"

    # 2. Strict automated addresses (filter even across calendar/other sources)
    local_part = ""
    local_base = ""
    subs: list[str] = []
    reg_dom = ""
    if e and "@" in e:
        local_part, _ = e.split("@", 1)
        local_base = local_part.split("+", 1)[0]
        subs, _, reg_dom = split_domain_parts(e)
        if any(s in e for s in ("noreply", "no-reply", "no_reply", "donotreply", "do-not-reply", "mailer-daemon", "calendar-notification", "calendar.google.com")):
            return True, "automated_notification", f"automated sender address ({e})"
        if reg_dom in {"fireflies.ai", "otter.ai", "fathom.video", "read.ai", "avoma.com", "grain.com", "tldv.io", "meetgeek.ai"} and local_base in {"fred", "notetaker", "assistant", "bot", "meetings", "notes", "noreply"}:
            return True, "automated_notification", f"meeting notetaker bot ({e})"

    # Trusted human sources (meetings, CRM, voice memos, direct user chat saves) are preserved
    # unless explicitly automated above or marked noise.
    if has_human_engagement or src in _HUMAN_TRUSTED_SOURCES:
        return False, "human", f"trusted source ({src or 'engagement'})"

    # Company pages are only filtered for bulk ESP/relay domains or self
    if page_type == "company":
        if reg_dom in _BULK_OR_RELAY_ROOT_DOMAINS:
            return True, "relay_service", f"bulk/relay domain ({reg_dom})"
        if _norm_alnum(title) in _NOISY_MAIL_SUBDOMAINS:
            return True, "automated_notification", f"mail-subdomain artifact ({title})"
        return False, "human", "company entity"

    # 3. Email-based noise detection for person pages
    if e and "@" in e:
        if reg_dom in _BULK_OR_RELAY_ROOT_DOMAINS:
            return True, "newsletter", f"bulk/newsletter/relay domain ({reg_dom})"
        if local_base in _NOISY_LOCAL_EXACT and not (local_base == "fred" and reg_dom not in {"fireflies.ai"}):
            cat = "marketing_sponsor" if local_base in {"marketing", "promo", "promotions", "offers", "deals", "sponsor", "sponsors", "sponsorship", "ads", "advertising", "bounties", "affiliates", "affiliate", "growth"} else (
                "newsletter" if local_base in {"newsletter", "newsletters", "news", "digest", "daily", "weekly", "updates", "update", "editorial", "editors", "subscriptions", "subscribe"} else "generic_team_inbox"
            )
            return True, cat, f"role/automated mailbox ({local_base}@)"
        if any(sub in local_part for sub in _NOISY_LOCAL_SUBSTRINGS):
            return True, "newsletter", f"automated/digest local-part ({local_part})"
        noisy_sub = next((s for s in subs if s in _NOISY_MAIL_SUBDOMAINS), None)
        if noisy_sub:
            cat = "newsletter" if noisy_sub in {"newsletter", "newsletters", "news", "updates", "update", "digest"} else (
                "marketing_sponsor" if noisy_sub in {"marketing", "promo", "promotions", "campaigns"} else "automated_notification"
            )
            return True, cat, f"broadcast/transactional subdomain ({noisy_sub}.{reg_dom})"

    # 4. Display-name / title noise detection for person pages
    if title_low:
        if _TITLE_VIA_RE.search(title):
            return True, "relay_service", f"relay sender title ({title})"
        if any(title_low.endswith(suf) for suf in _NOISY_TITLE_SUFFIXES):
            return True, "generic_team_inbox", f"team/automated display name ({title})"
        if any(title_low.startswith(pref) for pref in _NOISY_TITLE_PREFIXES):
            return True, "newsletter", f"digest/newsletter title ({title})"
        if title_low in {"google calendar", "calendar", "docusign", "stripe", "paypal", "github", "linkedin", "upwork", "meta"}:
            return True, "automated_notification", f"platform notification sender ({title})"
        if e and _TITLE_FROM_AT_RE.search(title):
            # "Adi from AgentMail", "Tom at treg", "Michael ... from AI Supremacy"
            # Treat as newsletter/product outreach when email uses bulk/partners subdomain or newsletter platform
            if any(s in (_NOISY_MAIL_SUBDOMAINS | {"partners", "partner"}) for s in subs) or reg_dom in _BULK_OR_RELAY_ROOT_DOMAINS:
                return True, "newsletter", f"product/newsletter sender format ({title})"
        if e and _is_brand_only_person_title(title, e, company):
            return True, "generic_team_inbox", f"brand-only sender name ({title}), not an individual contact"

    return False, "human", "appears to be a real contact"
