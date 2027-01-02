from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from tuikbrain.config import APP_DIR, BrainConfig
from tuikbrain.db import ensure_ingest_state_tables, get_conn
from tuikbrain.indexer import parse_markdown, serialize_markdown, slugify

logger = logging.getLogger(__name__)

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_EMAIL_LINE_RE = re.compile(r"(?im)^[ \t>*-]*(?:\*\*)?e-?mail(?:\*\*)?\s*[:=]\s*(.+)$")
_ACTIVE_INGEST_STATE: ContextVar[_IngestSessionState | None] = ContextVar(
    "_tuikbrain_active_ingest_state", default=None
)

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
    """Redact obvious API tokens, DB credentials, and key-value secrets before saving external content."""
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


@dataclass
class _IngestSessionState:
    cfg: BrainConfig | None
    vault_root: Path
    suppressed_slugs: set[str] = field(default_factory=set)
    suppressed_emails: set[str] = field(default_factory=set)
    suppressed_ext_ids: set[str] = field(default_factory=set)
    active_person_emails: set[str] = field(default_factory=set)
    ingested: dict[tuple[str, str], tuple[str, str, str]] = field(default_factory=dict)
    local_cache_dirty: bool = False


def extract_person_emails(
    frontmatter: dict[str, Any] | None,
    content: str = "",
    *,
    page_type: str = "",
    slug: str = "",
) -> set[str]:
    emails: set[str] = set()
    fm = frontmatter or {}
    for key in ("email", "emails"):
        raw = fm.get(key)
        if isinstance(raw, str):
            for match in _EMAIL_RE.findall(raw):
                emails.add(match.strip().lower())
        elif isinstance(raw, (list, tuple, set)):
            for item in raw:
                if isinstance(item, str):
                    for match in _EMAIL_RE.findall(item):
                        emails.add(match.strip().lower())
    is_person = (
        str(page_type or fm.get("type") or "").strip().lower() == "person"
        or slug.strip().lower().startswith("people/")
    )
    if is_person and not emails and content:
        for line_match in _EMAIL_LINE_RE.finditer(content):
            for match in _EMAIL_RE.findall(line_match.group(1)):
                emails.add(match.strip().lower())
    return emails


def _suppressed_ext_keys(source: str, external_id: str) -> set[str]:
    ext = str(external_id or "").strip().lower()
    if not ext:
        return set()
    src = str(source or "").strip().lower()
    keys = {ext}
    if src:
        keys.add(f"{src}:{ext}")
        for sep in (":", "_"):
            if sep in src:
                keys.add(f"{src.split(sep, 1)[0]}:{ext}")
    return keys


def _collect_trash_suppressions(vault_root: Path) -> tuple[set[str], set[str], set[str]]:
    slugs: set[str] = set()
    emails: set[str] = set()
    ext_ids: set[str] = set()
    trash_dir = vault_root / ".trash"
    if not trash_dir.exists():
        return slugs, emails, ext_ids
    for md_path in trash_dir.rglob("*.md"):
        if not md_path.is_file():
            continue
        try:
            rel = md_path.relative_to(trash_dir).as_posix()
        except ValueError:
            continue
        rel_slug = (rel[:-3] if rel.lower().endswith(".md") else rel).lower()
        slugs.add(rel_slug)
        try:
            fm, body = parse_markdown(md_path.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.debug("Skipping unreadable trashed note %s: %s", md_path, exc)
            continue
        src = str(fm.get("source") or "").strip().lower()
        ext = str(fm.get("external_id") or fm.get("source_uid") or "").strip().lower()
        if ext:
            ext_ids.update(_suppressed_ext_keys(src, ext))
        if rel_slug.startswith("people/") or str(fm.get("type") or "").strip().lower() == "person":
            emails.update(extract_person_emails(fm, body, page_type="person", slug=rel_slug))
    return slugs, emails, ext_ids


def _collect_active_vault_emails(vault_root: Path) -> set[str]:
    emails: set[str] = set()
    people_dir = vault_root / "people"
    if not people_dir.exists():
        return emails
    for md_path in people_dir.glob("*.md"):
        if not md_path.is_file():
            continue
        try:
            fm, body = parse_markdown(md_path.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.debug("Skipping unreadable person note %s: %s", md_path, exc)
            continue
        emails.update(extract_person_emails(fm, body, page_type="person", slug=f"people/{md_path.stem}"))
    return emails


def _local_state_path(vault_root: Path) -> Path:
    return vault_root / ".tuikbrain-ingest-state.json"


def _load_local_ingest_map(vault_root: Path) -> dict[tuple[str, str], tuple[str, str, str]]:
    path = _local_state_path(vault_root)
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    out: dict[tuple[str, str], tuple[str, str, str]] = {}
    for k, v in (raw.get("ingested") or {}).items():
        if "|" in k and isinstance(v, dict):
            src, ext = k.split("|", 1)
            out[(src, ext)] = (
                str(v.get("page_slug") or ""),
                str(v.get("remote_updated_at") or ""),
                str(v.get("content_fingerprint") or ""),
            )
    return out


def _save_local_ingest_map(
    vault_root: Path,
    ingested: dict[tuple[str, str], tuple[str, str, str]],
) -> None:
    payload = {
        "ingested": {
            f"{src}|{ext}": {
                "page_slug": slug,
                "remote_updated_at": updated,
                "content_fingerprint": fp,
            }
            for (src, ext), (slug, updated, fp) in ingested.items()
        }
    }
    _local_state_path(vault_root).write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")


def _resolve_db_cfg(vault_root: Path, cfg: BrainConfig | None = None) -> BrainConfig | None:
    if cfg is not None:
        return cfg if cfg.db_url else None
    active = _ACTIVE_INGEST_STATE.get()
    if active is not None and active.vault_root == vault_root:
        return active.cfg if (active.cfg and active.cfg.db_url) else None
    try:
        from tuikbrain.config import load_config

        loaded = load_config()
        if loaded.db_url and loaded.vault_path.resolve() == vault_root:
            return loaded
    except Exception as exc:
        logger.debug("Could not auto-load DB config for %s: %s", vault_root, exc)
    return None


def _load_suppressed_rows(
    conn: Any,
    slugs: set[str],
    emails: set[str],
    ext_ids: set[str],
) -> None:
    buckets = {"slug": slugs, "email": emails, "external_id": ext_ids}
    for row in conn.execute("SELECT kind, value FROM suppressed_items").fetchall():
        kind = str(row["kind"] or "").strip().lower()
        val = str(row["value"] or "").strip().lower()
        if val and kind in buckets:
            buckets[kind].add(val)


def _load_deleted_page_suppressions(
    conn: Any,
    slugs: set[str],
    emails: set[str],
    ext_ids: set[str],
) -> None:
    for row in conn.execute(
        "SELECT slug, page_type, source_origin, frontmatter, content FROM pages WHERE deleted_at IS NOT NULL"
    ).fetchall():
        rslug = str(row["slug"] or "").strip().lower()
        if rslug:
            slugs.add(rslug)
        fm = row.get("frontmatter") or {}
        src = str(fm.get("source") or row.get("source_origin") or "").strip().lower()
        ext = str(fm.get("external_id") or fm.get("source_uid") or "").strip().lower()
        if ext:
            ext_ids.update(_suppressed_ext_keys(src, ext))
        if str(row.get("page_type") or "").lower() == "person" or rslug.startswith("people/"):
            emails.update(
                extract_person_emails(
                    fm,
                    str(row.get("content") or ""),
                    page_type="person",
                    slug=rslug,
                )
            )


def _load_db_state(
    cfg: BrainConfig,
) -> tuple[set[str], set[str], set[str], dict[tuple[str, str], tuple[str, str, str]]]:
    slugs: set[str] = set()
    emails: set[str] = set()
    ext_ids: set[str] = set()
    ingested: dict[tuple[str, str], tuple[str, str, str]] = {}
    with get_conn(cfg) as conn:
        ensure_ingest_state_tables(conn)
        _load_suppressed_rows(conn, slugs, emails, ext_ids)
        _load_deleted_page_suppressions(conn, slugs, emails, ext_ids)
        for row in conn.execute(
            "SELECT source, external_id, page_slug, remote_updated_at, content_fingerprint FROM ingested_items"
        ).fetchall():
            ingested[(str(row["source"]), str(row["external_id"]))] = (
                str(row["page_slug"] or ""),
                str(row["remote_updated_at"] or ""),
                str(row["content_fingerprint"] or ""),
            )
    return slugs, emails, ext_ids, ingested


def _build_session_state(vault_root: Path, cfg: BrainConfig | None) -> _IngestSessionState:
    t_slugs, t_emails, t_exts = _collect_trash_suppressions(vault_root)
    active_emails = _collect_active_vault_emails(vault_root)
    db_cfg = _resolve_db_cfg(vault_root, cfg)
    if db_cfg is not None:
        d_slugs, d_emails, d_exts, ingested = _load_db_state(db_cfg)
        t_slugs |= d_slugs
        t_emails |= d_emails
        t_exts |= d_exts
    else:
        ingested = _load_local_ingest_map(vault_root)
    return _IngestSessionState(
        cfg=db_cfg or cfg,
        vault_root=vault_root,
        suppressed_slugs=t_slugs,
        suppressed_emails=t_emails,
        suppressed_ext_ids=t_exts,
        active_person_emails=active_emails,
        ingested=ingested,
    )


@contextmanager
def ingest_session(cfg: BrainConfig | None = None, *, vault_path: Path | None = None) -> Iterator[_IngestSessionState]:
    """Share suppression tombstones and ingested-item state across an ingestion pass."""
    target_vault = (cfg.vault_path if cfg is not None else vault_path)
    if target_vault is None:
        raise ValueError("ingest_session requires cfg or vault_path")
    vault_root = target_vault.resolve()
    existing = _ACTIVE_INGEST_STATE.get()
    if existing is not None and existing.vault_root == vault_root:
        yield existing
        return
    state = _build_session_state(vault_root, cfg)
    token = _ACTIVE_INGEST_STATE.set(state)
    try:
        yield state
    finally:
        if state.local_cache_dirty and not (state.cfg and state.cfg.db_url):
            with suppress(OSError):
                _save_local_ingest_map(vault_root, state.ingested)
        _ACTIVE_INGEST_STATE.reset(token)


def _get_or_load_state(vault_root: Path, cfg: BrainConfig | None = None) -> _IngestSessionState:
    active = _ACTIVE_INGEST_STATE.get()
    if active is not None and active.vault_root == vault_root:
        return active
    return _build_session_state(vault_root, cfg)


def is_suppressed_item(
    vault_path: Path,
    *,
    rel_slug: str = "",
    emails: set[str] | None = None,
    source: str = "",
    external_id: str = "",
    cfg: BrainConfig | None = None,
) -> bool:
    vault_root = vault_path.resolve()
    norm_slug = rel_slug.strip().lower()
    if norm_slug.endswith(".md"):
        norm_slug = norm_slug[:-3]
    if norm_slug and (vault_root / ".trash" / f"{norm_slug}.md").exists():
        return True
    state = _get_or_load_state(vault_root, cfg)
    if norm_slug and norm_slug in state.suppressed_slugs:
        return True
    if emails and any(em.strip().lower() in state.suppressed_emails for em in emails if em):
        return True
    if external_id:
        for candidate in _suppressed_ext_keys(source, external_id):
            if candidate in state.suppressed_ext_ids:
                return True
    return False


def record_suppression(
    cfg: BrainConfig,
    *,
    slug: str,
    page_type: str = "",
    frontmatter: dict[str, Any] | None = None,
    content: str = "",
    reason: str = "archived",
) -> None:
    norm_slug = slug.strip().lower()
    if norm_slug.endswith(".md"):
        norm_slug = norm_slug[:-3]
    fm = frontmatter or {}
    rows: list[tuple[str, str]] = []
    if norm_slug:
        rows.append(("slug", norm_slug))
    src = str(fm.get("source") or "").strip().lower()
    ext = str(fm.get("external_id") or fm.get("source_uid") or "").strip().lower()
    if ext:
        ext_val = f"{src}:{ext}" if src else ext
        rows.append(("external_id", ext_val))
    emails = extract_person_emails(fm, content, page_type=page_type, slug=norm_slug)
    for em in emails:
        rows.append(("email", em))

    if cfg.db_url and rows:
        with get_conn(cfg) as conn:
            ensure_ingest_state_tables(conn)
            for kind, val in rows:
                conn.execute(
                    """
                    INSERT INTO suppressed_items (kind, value, page_slug, reason)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (kind, value) DO UPDATE SET
                        page_slug = EXCLUDED.page_slug,
                        reason = EXCLUDED.reason,
                        created_at = NOW()
                    """,
                    (kind, val, norm_slug, reason),
                )
            conn.commit()

    active = _ACTIVE_INGEST_STATE.get()
    if active is not None and active.vault_root == cfg.vault_path.resolve():
        if norm_slug:
            active.suppressed_slugs.add(norm_slug)
        if ext:
            active.suppressed_ext_ids.update(_suppressed_ext_keys(src, ext))
        active.suppressed_emails.update(emails)


def clear_suppression(
    cfg: BrainConfig,
    *,
    slug: str,
    frontmatter: dict[str, Any] | None = None,
    content: str = "",
    page_type: str = "",
) -> None:
    norm_slug = slug.strip().lower()
    if norm_slug.endswith(".md"):
        norm_slug = norm_slug[:-3]
    fm = frontmatter or {}
    src = str(fm.get("source") or "").strip().lower()
    ext = str(fm.get("external_id") or fm.get("source_uid") or "").strip().lower()
    emails = extract_person_emails(fm, content, page_type=page_type, slug=norm_slug)

    if cfg.db_url:
        with get_conn(cfg) as conn:
            ensure_ingest_state_tables(conn)
            if norm_slug:
                conn.execute(
                    "DELETE FROM suppressed_items WHERE page_slug = %s OR (kind = 'slug' AND value = %s)",
                    (norm_slug, norm_slug),
                )
            if ext:
                for cand in _suppressed_ext_keys(src, ext):
                    conn.execute("DELETE FROM suppressed_items WHERE kind = 'external_id' AND value = %s", (cand,))
            for em in emails:
                conn.execute("DELETE FROM suppressed_items WHERE kind = 'email' AND value = %s", (em,))
            conn.commit()

    active = _ACTIVE_INGEST_STATE.get()
    if active is not None and active.vault_root == cfg.vault_path.resolve():
        active.suppressed_slugs.discard(norm_slug)
        if ext:
            for cand in _suppressed_ext_keys(src, ext):
                active.suppressed_ext_ids.discard(cand)
        for em in emails:
            active.suppressed_emails.discard(em)


def _resolve_rel_slug(slug_hint: str, expected_rel_path: str | None) -> str:
    rel_slug = slug_hint.strip().lower()
    if rel_slug or not expected_rel_path:
        return rel_slug
    norm_rel = expected_rel_path.strip().replace("\\", "/")
    return (norm_rel[:-3] if norm_rel.lower().endswith(".md") else norm_rel).lower()


def _ingested_record_matches(
    vault_root: Path,
    state: _IngestSessionState,
    rec: tuple[str, str, str],
    *,
    remote_updated_at: str,
    content_fingerprint: str,
    expected_rel_path: str | None,
) -> bool:
    saved_slug, saved_updated, saved_fp = rec
    if saved_slug and saved_slug.lower() in state.suppressed_slugs:
        return True
    if remote_updated_at and saved_updated != str(remote_updated_at):
        return False
    if content_fingerprint and saved_fp != str(content_fingerprint):
        return False
    check_rel = expected_rel_path or (f"{saved_slug}.md" if saved_slug else None)
    if check_rel:
        check_path = (vault_root / check_rel).resolve()
        if not check_path.is_relative_to(vault_root) or not check_path.exists():
            return False
    return True


def should_skip_ingested(
    cfg: BrainConfig,
    *,
    source: str,
    external_id: str,
    remote_updated_at: str = "",
    content_fingerprint: str = "",
    expected_rel_path: str | None = None,
    slug_hint: str = "",
) -> bool:
    src = str(source or "").strip().lower()
    ext = str(external_id or "").strip()
    if not src or not ext:
        return False
    vault_root = cfg.vault_path.resolve()
    rel_slug = _resolve_rel_slug(slug_hint, expected_rel_path)
    if is_suppressed_item(
        vault_root,
        rel_slug=rel_slug,
        source=src,
        external_id=ext,
        cfg=cfg,
    ):
        return True
    state = _get_or_load_state(vault_root, cfg)
    rec = state.ingested.get((src, ext))
    if rec is None:
        return False
    return _ingested_record_matches(
        vault_root,
        state,
        rec,
        remote_updated_at=remote_updated_at,
        content_fingerprint=content_fingerprint,
        expected_rel_path=expected_rel_path,
    )


def mark_ingested(
    cfg: BrainConfig,
    *,
    source: str,
    external_id: str,
    page_slug: str = "",
    remote_updated_at: str = "",
    content_fingerprint: str = "",
) -> None:
    src = str(source or "").strip().lower()
    ext = str(external_id or "").strip()
    if not src or not ext:
        return
    norm_slug = page_slug.strip().lower()
    if norm_slug.endswith(".md"):
        norm_slug = norm_slug[:-3]
    upd = str(remote_updated_at or "")
    fp = str(content_fingerprint or "")
    vault_root = cfg.vault_path.resolve()

    if cfg.db_url:
        with get_conn(cfg) as conn:
            ensure_ingest_state_tables(conn)
            conn.execute(
                """
                INSERT INTO ingested_items (
                    source, external_id, page_slug, remote_updated_at, content_fingerprint, last_seen_at
                )
                VALUES (%s, %s, %s, %s, %s, NOW())
                ON CONFLICT (source, external_id) DO UPDATE SET
                    page_slug = CASE
                        WHEN EXCLUDED.page_slug <> '' THEN EXCLUDED.page_slug
                        ELSE ingested_items.page_slug
                    END,
                    remote_updated_at = EXCLUDED.remote_updated_at,
                    content_fingerprint = EXCLUDED.content_fingerprint,
                    last_seen_at = NOW()
                """,
                (src, ext, norm_slug, upd, fp),
            )
            conn.commit()

    active = _ACTIVE_INGEST_STATE.get()
    if active is not None and active.vault_root == vault_root:
        active.ingested[(src, ext)] = (norm_slug, upd, fp)
        if not cfg.db_url:
            active.local_cache_dirty = True
    elif not cfg.db_url:
        ingested = _load_local_ingest_map(vault_root)
        ingested[(src, ext)] = (norm_slug, upd, fp)
        _save_local_ingest_map(vault_root, ingested)


def stable_content_fingerprint(payload: Any) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def write_vault_note(
    vault_path: Path,
    rel_dir: str,
    slug_stem: str,
    frontmatter: dict[str, Any],
    body: str,
    *,
    cfg: BrainConfig | None = None,
) -> Path | None:
    vault_root = vault_path.resolve()
    dest = (vault_root / rel_dir / f"{slug_stem}.md").resolve()
    if not dest.is_relative_to(vault_root):
        raise ValueError(f"Refusing to write outside vault: {dest}")
    rel_posix = dest.relative_to(vault_root).as_posix()
    rel_slug = (rel_posix[:-3] if rel_posix.lower().endswith(".md") else rel_posix).lower()
    src = str(frontmatter.get("source") or "").strip().lower()
    ext_id = str(frontmatter.get("external_id") or frontmatter.get("source_uid") or "").strip()
    person_emails = (
        extract_person_emails(
            frontmatter,
            body,
            page_type=str(frontmatter.get("type") or ""),
            slug=rel_slug,
        )
        if (str(frontmatter.get("type") or "").strip().lower() == "person" or rel_slug.startswith("people/"))
        else set()
    )
    if is_suppressed_item(
        vault_root,
        rel_slug=rel_slug,
        emails=person_emails,
        source=src,
        external_id=ext_id,
        cfg=cfg,
    ):
        return None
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
    if person_emails:
        active = _ACTIVE_INGEST_STATE.get()
        if active is not None and active.vault_root == vault_root:
            active.active_person_emails.update(person_emails)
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


from tuikbrain.contact_filter import classify_contact_noise, extract_registrable_company


def infer_company_from_email(email: str) -> str | None:
    return extract_registrable_company(email)


def _resolve_attendee_stub_target(
    att: dict[str, str],
    *,
    vault_root: Path,
    own: set[str],
    state: _IngestSessionState,
    known_emails: set[str],
    source: str = "calendar",
    cfg: BrainConfig | None = None,
) -> tuple[str, str, str] | None:
    email = str(att.get("email") or "").strip().lower()
    name = str(att.get("name") or "").strip()
    if email and (email in own or any(skip in email for skip in _SKIP_EMAIL_SUBSTRINGS)):
        return None
    if email and (email in state.suppressed_emails or email in known_emails):
        return None
    # Gmail/Outlook callers already ran full-body context classification in is_automated_email_message;
    # still run deterministic + cached contact_filter check for all other sources (or direct calls).
    is_noise, _cat, _reason = classify_contact_noise(
        name=name,
        email=email,
        company=str(att.get("company") or ""),
        page_type="person",
        source=source,
        self_emails=own,
        cfg=cfg,
    )
    if is_noise:
        return None
    if not name and email:
        local = email.split("@", 1)[0]
        name = re.sub(r"[._+-]+", " ", local).strip().title()
    if not name or len(name) < 2:
        return None
    stem = slugify(name)
    if not stem:
        return None
    rel_slug = f"people/{stem}".lower()
    if rel_slug in state.suppressed_slugs or (vault_root / ".trash" / f"{rel_slug}.md").exists():
        return None
    return name, email, stem


def _build_attendee_person_note(
    name: str,
    email: str,
    company: str | None,
    source: str,
) -> tuple[dict[str, Any], str]:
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
    return fm, "\n".join(lines) + "\n"


def ensure_attendee_person_stubs(
    vault_path: Path,
    attendees: list[dict[str, str]],
    *,
    source: str = "calendar",
    self_emails: set[str] | None = None,
    cfg: BrainConfig | None = None,
) -> int:
    """Create non-destructive person notes in people/ for external meeting attendees."""
    vault_root = vault_path.resolve()
    own = {e.lower().strip() for e in (self_emails or set()) if e}
    state = _get_or_load_state(vault_root, cfg)
    known_emails = set(state.active_person_emails)
    created = 0
    for att in attendees:
        resolved = _resolve_attendee_stub_target(
            att,
            vault_root=vault_root,
            own=own,
            state=state,
            known_emails=known_emails,
            source=source,
            cfg=cfg,
        )
        if resolved is None:
            continue
        name, email, stem = resolved
        dest = (vault_root / "people" / f"{stem}.md").resolve()
        if dest.exists():
            if email:
                known_emails.add(email)
            continue
        company = str(att.get("company") or "").strip() or (infer_company_from_email(email) if email else None)
        fm, body = _build_attendee_person_note(name, email, company, source)
        written = write_vault_note(vault_path, "people", stem, fm, body, cfg=cfg)
        if written is not None:
            created += 1
            if email:
                known_emails.add(email)
                state.active_person_emails.add(email)
    return created
