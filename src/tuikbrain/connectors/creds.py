from __future__ import annotations

import json
import logging
import os
import re
from datetime import datetime
from pathlib import Path
from typing import Any

from tuikbrain.config import APP_DIR, BrainConfig
from tuikbrain.db import get_conn
from tuikbrain.indexer import serialize_markdown, slugify

logger = logging.getLogger(__name__)

CREDS_DIR = APP_DIR / "credentials"
_SAFE_CRED_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def cred_path(name: str) -> Path:
    clean = str(name or "").strip()
    if not clean or "/" in clean or "\\" in clean or ".." in clean or not _SAFE_CRED_NAME_RE.match(clean):
        raise ValueError(f"Invalid credential name: {name!r}")
    return CREDS_DIR / f"{clean}.json"


def save_cred(name: str, data: dict[str, Any]) -> Path:
    CREDS_DIR.mkdir(parents=True, exist_ok=True)
    CREDS_DIR.chmod(0o700)
    path = cred_path(name)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    payload = json.dumps(data, indent=2)
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    tmp_path.replace(path)
    path.chmod(0o600)
    return path


def load_cred(name: str) -> dict[str, Any] | None:
    path = cred_path(name)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError) as exc:
        logger.debug("Failed reading credential %s: %s", name, exc)
        return None


def get_cursor(cfg: BrainConfig, source_name: str) -> tuple[dict[str, Any], datetime | None]:
    with get_conn(cfg) as conn:
        row = conn.execute(
            "SELECT cursor_data, last_synced_at FROM sync_cursors WHERE source_name = %s",
            (source_name,),
        ).fetchone()
        if not row:
            return {}, None
        return dict(row["cursor_data"] or {}), row["last_synced_at"]


def set_cursor(cfg: BrainConfig, source_name: str, cursor_data: dict[str, Any]) -> None:
    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO sync_cursors (source_name, cursor_data, last_synced_at)
                VALUES (%s, %s::jsonb, NOW())
                ON CONFLICT (source_name) DO UPDATE SET
                    cursor_data = EXCLUDED.cursor_data,
                    last_synced_at = NOW()
                """,
                (source_name, json.dumps(cursor_data, default=str)),
            )
        conn.commit()


_TOKEN_PREFIX_RE = re.compile(
    r"\b(?:"
    r"sk-(?:proj-|or-v1-|live-|test-)?[A-Za-z0-9_-]{16,}"
    r"|gh[pousr]_[A-Za-z0-9]{20,}"
    r"|github_pat_[A-Za-z0-9_]{20,}"
    r"|xox[baprs]-[A-Za-z0-9-]{10,}"
    r"|AKIA[0-9A-Z]{16}"
    r"|AIza[0-9A-Za-z_-]{30,}"
    r"|ntn_[A-Za-z0-9]{20,}"
    r"|secret_[A-Za-z0-9]{20,}"
    r")\b"
)

_BEARER_SECRET_RE = re.compile(r"(\bBearer\s+)[A-Za-z0-9._~+/=-]{20,}\b")

_DB_URI_SECRET_RE = re.compile(
    r"((?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|rediss|amqp|amqps)://[^:\s/]+:)([^@\s]+)(@)"
)

_KV_SECRET_RE = re.compile(
    r"(?im)^([ \t>*-]*(?:\*{1,2}|_{1,2})?"
    r"(?:[^\n:=]{0,45}\b)?"
    r"(?:password|passwd|pswrd|passphrase|secret\s+key|"
    r"(?:openai|anthropic|openrouter|stripe|github|gitlab|slack|notion|composio|fireflies|granola|treg|supabase|aws|gcp|azure|postgres|database|db|smtp|ftp|ssh|api|secret|access|refresh|auth|client|private)"
    r"[\s_-]*(?:key|token|secret|password|passwd|pwd))"
    r"(?:[ \t][^\n:=]{0,25})?"
    r"(?:\*{1,2}|_{1,2})?"
    r"\s*[:=]\s*)(?!\[REDACTED\])(\S[^\r\n]*?)\s*$"
)


def redact_secrets_in_text(text: str) -> str:
    """Redact obvious API tokens, DB credentials, and credential key-value lines before saving synced external content."""
    if not text:
        return text

    def _mask_kv(m: re.Match[str]) -> str:
        prefix, val = m.group(1), m.group(2).strip()
        if not val or val in {"null", "none", "None", "N/A", "n/a", "<redacted>", "[REDACTED]"}:
            return m.group(0)
        if val.startswith(("http://", "https://", "[[")):
            return m.group(0)
        return f"{prefix}[REDACTED]"

    out = _KV_SECRET_RE.sub(_mask_kv, text)
    out = _DB_URI_SECRET_RE.sub(r"\1[REDACTED]\3", out)
    out = _BEARER_SECRET_RE.sub(r"\1[REDACTED]", out)
    out = _TOKEN_PREFIX_RE.sub("[REDACTED]", out)
    return out


def write_vault_note(
    vault_path: Path,
    rel_dir: str,
    slug_stem: str,
    frontmatter: dict[str, Any],
    body: str,
) -> Path:
    vault_root = vault_path.resolve()
    dest = (vault_root / rel_dir / f"{slug_stem}.md").resolve()
    if not dest.is_relative_to(vault_root):
        raise ValueError(f"Refusing to write outside vault: {dest}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    safe_body = redact_secrets_in_text(body)
    safe_fm: dict[str, Any] = {}
    for k, v in frontmatter.items():
        if isinstance(v, str) and k not in {"url", "source_url", "updated_at", "created_at", "external_id", "source"}:
            safe_fm[k] = redact_secrets_in_text(v)
        else:
            safe_fm[k] = v
    rendered = serialize_markdown(safe_fm, safe_body)
    if dest.exists():
        try:
            if dest.read_text(encoding="utf-8") == rendered:
                return dest
        except OSError:
            pass
    dest.write_text(rendered, encoding="utf-8")
    return dest


_FREE_EMAIL_DOMAINS = {
    "gmail.com",
    "googlemail.com",
    "yahoo.com",
    "outlook.com",
    "hotmail.com",
    "icloud.com",
    "me.com",
    "proton.me",
    "protonmail.com",
    "aol.com",
    "live.com",
    "hey.com",
}

_SKIP_EMAIL_SUBSTRINGS = (
    "calendar.google.com",
    "noreply",
    "no-reply",
    "donotreply",
    "notifications@",
    "mailer-daemon",
)


def infer_company_from_email(email: str) -> str | None:
    if "@" not in email:
        return None
    domain = email.split("@", 1)[1].strip().lower()
    if not domain or domain in _FREE_EMAIL_DOMAINS or any(s in domain for s in _SKIP_EMAIL_SUBSTRINGS):
        return None
    root = domain.split(".")[0]
    root = re.sub(r"[-_]+", " ", root).strip()
    return root.title() if len(root) >= 2 else None


def ensure_attendee_person_stubs(
    vault_path: Path,
    attendees: list[dict[str, str]],
    *,
    source: str = "calendar",
    self_emails: set[str] | None = None,
) -> int:
    """Create non-destructive person notes in people/ for external meeting attendees."""
    own = {e.lower().strip() for e in (self_emails or set()) if e}
    created = 0
    for att in attendees:
        email = str(att.get("email") or "").strip().lower()
        name = str(att.get("name") or "").strip()
        if email and (email in own or any(skip in email for skip in _SKIP_EMAIL_SUBSTRINGS)):
            continue
        if not name and email:
            local = email.split("@", 1)[0]
            name = re.sub(r"[._+-]+", " ", local).strip().title()
        if not name or len(name) < 2:
            continue
        stem = slugify(name)
        if not stem:
            continue
        dest = (vault_path / "people" / f"{stem}.md").resolve()
        if dest.exists():
            continue
        company = str(att.get("company") or "").strip() or (infer_company_from_email(email) if email else None)
        fm: dict[str, Any] = {
            "type": "person",
            "title": name,
            "source": source,
        }
        if email:
            fm["email"] = email
            fm["emails"] = [email]
        if company:
            fm["company"] = company
        lines = [f"# {name}", ""]
        if company:
            lines.append(f"- **Company:** [[{company}]]")
        if email:
            lines.append(f"- **Email:** {email}")
        write_vault_note(vault_path, "people", stem, fm, "\n".join(lines) + "\n")
        created += 1
    return created
