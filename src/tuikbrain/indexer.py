from __future__ import annotations

import hashlib
import json
import logging
import mimetypes
import os
import re
from dataclasses import dataclass
from email.utils import parseaddr
from pathlib import Path
from typing import Any

import yaml

from tuikbrain.ai import OpenRouterClient
from tuikbrain.billing import ProviderCreditsError
from tuikbrain.config import BrainConfig
from tuikbrain.db import get_conn
from tuikbrain.schema import SchemaPack, load_schema

logger = logging.getLogger(__name__)

_EMBED_BATCH_SIZE = 32
IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
WIKILINK_RE = re.compile(r"\[\[([^\[\]|]+)(?:\|[^\[\]]+)?\]\]")
MDLINK_RE = re.compile(r"(?<!!)\[[^\]]+\]\(([^)#]+\.md)\)")
MDIMAGE_RE = re.compile(r"!\[([^\]]*)\]\(([^)]+)\)")
FRONTMATTER_RE = re.compile(r"\A---\r?\n(.*?)\r?\n---\r?\n?", re.DOTALL)
CHECKBOX_RE = re.compile(r"^\s*[-*]\s+\[([ xX])\]\s+(.+?)\s*$")
BULLET_RE = re.compile(r"^\s*(?:[-*]|\d+\.)\s+(.+?)\s*$")
ACTION_HEADING_RE = re.compile(
    r"^#{2,3}\s+(action items|follow-?ups|next steps|open threads|todos?|tasks)\b",
    re.IGNORECASE,
)


def slugify(text: str) -> str:
    """Slugify a single filename stem (replaces `/` and other separators with `-`)."""
    s = text.strip().lower()
    s = re.sub(r"[^a-z0-9_\-]+", "-", s)
    s = re.sub(r"-{2,}", "-", s).strip("-")
    return s or "untitled"


def slugify_path(path_text: str) -> str:
    """Slugify a slash-separated relative vault path while preserving intentional directory separators."""
    parts = [slugify(part) for part in path_text.split("/") if part.strip()]
    return "/".join(parts) or "untitled"


def _file_stat(path: Path) -> tuple[int, int]:
    st = path.stat()
    return st.st_mtime_ns, st.st_size


def parse_markdown(raw: str) -> tuple[dict[str, Any], str]:
    match = FRONTMATTER_RE.match(raw)
    if not match:
        return {}, raw
    fm_text = match.group(1)
    body = raw[match.end() :]
    try:
        parsed = yaml.safe_load(fm_text) or {}
        if not isinstance(parsed, dict):
            parsed = {}
    except Exception:
        parsed = {}
    return parsed, body


def serialize_markdown(frontmatter: dict[str, Any], body: str) -> str:
    if not frontmatter:
        return body.lstrip("\n")
    fm_str = yaml.safe_dump(frontmatter, sort_keys=False, allow_unicode=True).strip()
    clean_body = body.lstrip("\n")
    return f"---\n{fm_str}\n---\n\n{clean_body}"


def extract_title(fm: dict[str, Any], body: str, fallback_stem: str) -> str:
    if fm.get("title"):
        return str(fm["title"]).strip()
    if fm.get("name"):
        return str(fm["name"]).strip()
    for line in body.splitlines():
        s = line.strip()
        if s.startswith("# "):
            return s[2:].strip()
    return fallback_stem.replace("-", " ").replace("_", " ").strip().title()


def chunk_markdown(body: str, max_chars: int = 1800, overlap: int = 200) -> list[str]:
    text = body.strip()
    if not text:
        return []
    sections = re.split(r"(?m)^(?=#{1,3}\s+)", text)
    chunks: list[str] = []
    for sec in sections:
        sec = sec.strip()
        if not sec:
            continue
        if len(sec) <= max_chars:
            chunks.append(sec)
            continue
        start = 0
        while start < len(sec):
            end = min(len(sec), start + max_chars)
            if end < len(sec):
                nl = sec.rfind("\n\n", start + max_chars // 2, end)
                if nl > start:
                    end = nl
            piece = sec[start:end].strip()
            if piece:
                chunks.append(piece)
            if end >= len(sec):
                break
            start = max(end - overlap, start + 1)
    return chunks


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(65536), b""):
            h.update(block)
    return h.hexdigest()


@dataclass
class SyncStats:
    scanned_md: int = 0
    scanned_images: int = 0
    indexed_pages: int = 0
    skipped_unchanged: int = 0
    embedded_chunks: int = 0
    embedded_images: int = 0
    edges_written: int = 0
    loops_synced: int = 0
    deleted_pages: int = 0
    errors: list[str] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.errors is None:
            self.errors = []


def _resolve_target_slug(
    target_ref: str,
    schema: SchemaPack,
    title_to_slug: dict[str, str],
    default_folder: str | None = None,
) -> str:
    ref = target_ref.strip()
    if ref.endswith(".md"):
        ref = ref[:-3]
    if "/" in ref:
        return slugify_path(ref)
    key = ref.lower()
    if key in title_to_slug:
        return title_to_slug[key]
    if default_folder:
        return f"{default_folder.strip('/')}/{slugify(ref)}"
    return slugify(ref)


def _extract_edges_for_page(
    slug: str,
    fm: dict[str, Any],
    body: str,
    page_type: str,
    schema: SchemaPack,
    title_to_slug: dict[str, str],
) -> list[tuple[str, str, str, str]]:
    edges: list[tuple[str, str, str, str]] = []
    tdef = schema.types.get(page_type)

    # 1. Frontmatter typed relations
    if tdef:
        for fm_key, relation in tdef.frontmatter_links.items():
            val = fm.get(fm_key)
            if not val:
                continue
            items = val if isinstance(val, list) else [val]
            default_dir = None
            if relation in ("works_at", "with_company"):
                default_dir = schema.folder_for("company")
            elif relation in ("attended_by", "founded_by", "owned_by", "authored_by"):
                default_dir = schema.folder_for("person")
            elif relation in ("works_on", "about_project", "belongs_to"):
                default_dir = schema.folder_for("project")
            for item in items:
                s_item = str(item).strip()
                if not s_item:
                    continue
                target_slug = _resolve_target_slug(
                    s_item, schema, title_to_slug, default_folder=default_dir
                )
                if target_slug != slug:
                    edges.append((slug, target_slug, relation, f"frontmatter:{fm_key}"))

    # 2. [[wikilinks]]
    for m in WIKILINK_RE.finditer(body):
        raw_target = m.group(1).strip()
        target_slug = _resolve_target_slug(raw_target, schema, title_to_slug)
        if target_slug != slug:
            edges.append((slug, target_slug, "mentions", f"wikilink:{raw_target}"))

    # 3. [text](other.md)
    for m in MDLINK_RE.finditer(body):
        rel = m.group(1).strip()
        if rel.startswith(("http://", "https://")):
            continue
        target_slug = _resolve_target_slug(rel, schema, title_to_slug)
        if target_slug != slug:
            edges.append((slug, target_slug, "mentions", f"mdlink:{rel}"))

    return edges


_PLACEHOLDER_LOOP_RE = re.compile(
    r"^(?:"
    r"none|n/?a|tbd|nil|nothing|-"
    r"|no\s+(?:pending|open|specific|immediate|new)?\s*"
    r"(?:follow[- ]?ups?|action\s+items?|next\s+steps?|tasks?|todos?|items?)"
    r"|nothing\s+(?:pending|to\s+follow\s+up(?:\s+on)?|open)"
    r"|all\s+caught\s+up"
    r"|none\s+(?:at\s+this\s+time|identified|noted|mentioned|yet|found)"
    r")[\s.!?:;—"
    "\u2013"
    r"-]*$",
    re.IGNORECASE,
)

_NON_ASSIGNEE_TAGS = frozenset(
    {
        "urgent", "high", "medium", "low", "optional", "fyi", "tbd", "wip",
        "blocked", "note", "notes", "update", "draft", "follow-up", "followup",
        "action", "todo", "due", "deadline", "next", "next step", "status",
        "priority", "owner", "waiting", "reminder", "email", "call", "meeting",
        "summary", "decision", "risk", "question", "blocker", "link", "ref",
        "re", "fwd", "from", "to", "subject", "date", "when", "where", "why",
        "how", "who", "what", "agenda", "goal", "result", "impact", "issue",
        "bug", "fix", "task", "step", "p0", "p1", "p2", "p3", "asap", "context",
    }
)

_ASSIGNEE_WORD = r"[A-Z][A-Za-zÀ-ÿ'" "\u2019" r".-]+"
_ASSIGNEE_GROUP = rf"({_ASSIGNEE_WORD}(?:\s+{_ASSIGNEE_WORD}){{0,2}})"
_ASSIGNEE_SEP = r"[:\-" "\u2013" r"—]?"
_PAREN_ASSIGNEE_RE = re.compile(rf"^\({_ASSIGNEE_GROUP}\)\s*{_ASSIGNEE_SEP}\s*(.+)$")
_BRACKET_ASSIGNEE_RE = re.compile(rf"^\[{_ASSIGNEE_GROUP}\]\s*{_ASSIGNEE_SEP}\s*(.+)$")
_COLON_ASSIGNEE_RE = re.compile(rf"^(?:\*\*)?{_ASSIGNEE_GROUP}(?:\*\*)?\s*:\s+(.+)$")
_EMAIL_IN_STR_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_POSSESSIVE_RE = re.compile(r"['" "\u2019" r"]s\b")


def _collect_frontmatter_owner_hints(fm: dict[str, Any]) -> set[str]:
    hints: set[str] = set()
    for fm_key in ("owner_email", "self_email", "account_email", "owner_name"):
        fm_val = fm.get(fm_key)
        if isinstance(fm_val, str) and fm_val.strip():
            hints.add(fm_val.strip().lower())
        elif isinstance(fm_val, list):
            for item in fm_val:
                s = str(item or "").strip().lower()
                if s:
                    hints.add(s)
    # In received emails, `to` is commonly the vault owner when a single address is listed
    src = str(fm.get("source") or "").strip().lower()
    if src in {"gmail", "outlook"} and isinstance(fm.get("to"), str):
        to_emails = [m.lower() for m in _EMAIL_IN_STR_RE.findall(fm["to"])]
        if len(to_emails) == 1:
            hints.add(to_emails[0])
    return hints


def _expand_parsed_owner_hints(hints: set[str]) -> set[str]:
    # Only match full email or exact name to avoid false positives,
    # adding explicit parsed display names from any "Name <email>" hint.
    expanded: set[str] = set(hints)
    for h in list(hints):
        disp, addr = parseaddr(h)
        if disp.strip():
            expanded.add(disp.strip().lower())
        if addr.strip():
            expanded.add(addr.strip().lower())
    return expanded


def _collect_owner_hints(fm: dict[str, Any], extra_hints: set[str] | None = None) -> set[str]:
    hints: set[str] = {raw.strip().lower() for raw in (extra_hints or set()) if raw and raw.strip()}
    for env_key in ("TUIKBRAIN_OWNER_EMAIL", "TUIKBRAIN_OWNER_NAME", "OWNER_EMAIL", "USER_EMAIL"):
        val = os.environ.get(env_key, "").strip()
        if val:
            hints.update(p for part in val.split(",") if (p := part.strip().lower()))
    hints.update(_collect_frontmatter_owner_hints(fm))
    return _expand_parsed_owner_hints(hints)


def _is_self_identity(val: str, self_hints: set[str]) -> bool:
    s = (val or "").strip()
    if not s:
        return True
    low = s.lower()
    if low in {"me", "myself", "self"} or "(note creator)" in low or "(self)" in low or "(me)" in low:
        return True
    if low in self_hints:
        return True
    disp, addr = parseaddr(s)
    if addr and addr.strip().lower() in self_hints:
        return True
    if disp and disp.strip().lower() in self_hints:
        return True
    return any(em.lower() in self_hints for em in _EMAIL_IN_STR_RE.findall(s))


def _is_placeholder_loop(text: str) -> bool:
    cleaned = re.sub(r"[*_`~]", "", (text or "").strip())
    return len(cleaned) < 4 or bool(_PLACEHOLDER_LOOP_RE.match(cleaned))


def _parse_explicit_assignee(text: str) -> str | None:
    stripped = text.strip()
    for pat in (_PAREN_ASSIGNEE_RE, _BRACKET_ASSIGNEE_RE, _COLON_ASSIGNEE_RE):
        m = pat.match(stripped)
        if m:
            candidate = m.group(1).strip()
            rest = m.group(2).strip()
            if rest and candidate.lower() not in _NON_ASSIGNEE_TAGS:
                return candidate
    return None


def extract_open_loops_from_markdown(
    slug: str,
    fm: dict[str, Any],
    body: str,
    page_type: str,
    *,
    owner_hints: set[str] | None = None,
) -> list[dict[str, str]]:
    """Extract follow-ups / checkboxes from Markdown notes so open loops stay up to date."""
    if page_type == "media":
        return []

    self_hints = _collect_owner_hints(fm, owner_hints)

    default_cp = ""
    for k in ("company", "with_company", "from", "attendees", "attendee_emails"):
        val = fm.get(k)
        if isinstance(val, list):
            for item in val:
                cand = str(item or "").strip()
                if cand and not _is_self_identity(cand, self_hints):
                    default_cp = cand
                    break
            if default_cp:
                break
        elif isinstance(val, str) and val.strip():
            cand = val.strip()
            if not _is_self_identity(cand, self_hints):
                default_cp = cand
                break

    loops: dict[str, dict[str, str]] = {}
    in_action_section = False

    def infer_owner_and_cp(text: str) -> tuple[str, str]:
        assignee = _parse_explicit_assignee(text)
        if assignee:
            if _is_self_identity(assignee, self_hints):
                return "me", default_cp[:120]
            return "them", assignee[:120]
        low = text.lower()
        if low.startswith(("waiting on ", "waiting for ", "blocked on ")) or "waiting on " in low:
            return "them", default_cp[:120]
        return "me", default_cp[:120]

    def extract_due(text: str) -> str:
        m = re.search(r"\b(20\d{2}-\d{2}-\d{2})\b", text)
        return m.group(1) if m else ""

    for line in body.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            in_action_section = bool(ACTION_HEADING_RE.match(stripped))
            continue

        cb = CHECKBOX_RE.match(line)
        if cb:
            mark, item_text = cb.group(1).lower(), cb.group(2).strip()
            if not _is_placeholder_loop(item_text):
                status = "done" if mark == "x" else "open"
                owner, cp = infer_owner_and_cp(item_text)
                loops[item_text] = {
                    "title": item_text[:300],
                    "owner": owner,
                    "counterparty": cp,
                    "status": status,
                    "due_date": extract_due(item_text),
                    "source_slug": slug,
                    "evidence": stripped[:240],
                }
            continue

        if in_action_section:
            bm = BULLET_RE.match(line)
            if bm:
                item_text = bm.group(1).strip()
                if not _is_placeholder_loop(item_text):
                    owner, cp = infer_owner_and_cp(item_text)
                    loops.setdefault(
                        item_text,
                        {
                            "title": item_text[:300],
                            "owner": owner,
                            "counterparty": cp,
                            "status": "open",
                            "due_date": extract_due(item_text),
                            "source_slug": slug,
                            "evidence": stripped[:240],
                        },
                    )

    return list(loops.values())


_LOOP_STOPWORDS = {
    "a", "an", "the", "to", "for", "with", "of", "on", "in", "at", "before", "after", "by", "next", "and"
}


def normalize_loop_title(title: str) -> str:
    cleaned = _POSSESSIVE_RE.sub("", (title or "").lower())
    cleaned = re.sub(r"[^a-z0-9\s]", " ", cleaned)
    tokens = [tok for tok in cleaned.split() if tok not in {"a", "an", "the"}]
    return " ".join(tokens)


def loop_content_tokens(title: str) -> set[str]:
    cleaned = _POSSESSIVE_RE.sub("", (title or "").lower())
    cleaned = re.sub(r"[^a-z0-9\s]", " ", cleaned)
    return {tok for tok in cleaned.split() if len(tok) > 1 and tok not in _LOOP_STOPWORDS}


def loops_match_fuzzy(a: str, b: str) -> bool:
    na = normalize_loop_title(a)
    nb = normalize_loop_title(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    ta = loop_content_tokens(a)
    tb = loop_content_tokens(b)
    if len(ta) >= 3 and len(tb) >= 3:
        union = ta | tb
        if union and (len(ta & tb) / len(union)) >= 0.72:
            return True
    return False


def _sync_loops_for_page(cur: Any, slug: str, loops: list[dict[str, str]]) -> int:
    count = 0
    existing_followups: list[dict[str, Any]] = []
    if slug != "notes/follow-ups" and any(lp["status"] != "done" for lp in loops):
        cur.execute(
            "SELECT id, title, counterparty, due_date FROM open_loops "
            "WHERE source_slug = 'notes/follow-ups' AND status = 'open'"
        )
        existing_followups = [dict(r) for r in cur.fetchall()]
    for lp in loops:
        if lp["status"] == "done":
            cur.execute(
                """
                INSERT INTO open_loops (
                    title, owner, counterparty, status, due_date,
                    source_slug, evidence, closed_at, updated_at
                )
                VALUES (%s, %s, %s, 'done', %s, %s, %s, NOW(), NOW())
                ON CONFLICT (source_slug, title) DO UPDATE SET
                    status = CASE WHEN open_loops.status = 'dismiss' THEN 'dismiss' ELSE 'done' END,
                    closed_at = COALESCE(open_loops.closed_at, NOW()),
                    updated_at = NOW()
                """,
                (
                    lp["title"],
                    lp["owner"],
                    lp["counterparty"],
                    lp["due_date"],
                    slug,
                    lp["evidence"],
                ),
            )
        else:
            cp = lp["counterparty"]
            due = lp["due_date"]
            for dup in list(existing_followups):
                if loops_match_fuzzy(str(dup["title"]), lp["title"]):
                    if not cp and dup.get("counterparty"):
                        cp = str(dup["counterparty"])
                    if not due and dup.get("due_date"):
                        due = str(dup["due_date"])
                    cur.execute("DELETE FROM open_loops WHERE id = %s", (dup["id"],))
                    existing_followups.remove(dup)
            cur.execute(
                """
                INSERT INTO open_loops (title, owner, counterparty, status, due_date, source_slug, evidence, updated_at)
                VALUES (%s, %s, %s, 'open', %s, %s, %s, NOW())
                ON CONFLICT (source_slug, title) DO UPDATE SET
                    counterparty = CASE
                        WHEN EXCLUDED.counterparty != '' THEN EXCLUDED.counterparty
                        ELSE open_loops.counterparty
                    END,
                    due_date = CASE WHEN EXCLUDED.due_date != '' THEN EXCLUDED.due_date ELSE open_loops.due_date END,
                    evidence = EXCLUDED.evidence,
                    updated_at = NOW()
                """,
                (
                    lp["title"],
                    lp["owner"],
                    cp,
                    due,
                    slug,
                    lp["evidence"],
                ),
            )
        count += 1
    open_titles_lower = [
        str(lp.get("title") or "").strip().lower()
        for lp in loops
        if str(lp.get("title") or "").strip() and lp.get("status") != "done"
    ]
    if open_titles_lower:
        cur.execute(
            """
            DELETE FROM open_loops
            WHERE source_slug = %s
              AND status = 'open'
              AND LOWER(TRIM(title)) != ALL(%s)
            """,
            (slug, open_titles_lower),
        )
    else:
        cur.execute(
            "DELETE FROM open_loops WHERE source_slug = %s AND status = 'open'",
            (slug,),
        )
    return count


def _collect_embedded_images(
    path: Path,
    body: str,
    vault_root: Path,
    slug: str,
    *,
    warn_outside: bool = True,
) -> list[tuple[str, Path]]:
    embedded_imgs: list[tuple[str, Path]] = []
    for alt, img_ref in MDIMAGE_RE.findall(body):
        ref_clean = img_ref.strip().strip("<>").split()[0] if img_ref.strip() else ""
        if not ref_clean or ref_clean.startswith(("http://", "https://", "data:")):
            continue
        try:
            img_path = (path.parent / ref_clean).resolve()
        except OSError:
            continue
        if not img_path.is_relative_to(vault_root):
            if warn_outside:
                logger.warning("Skipping embedded image outside vault root in %s: %s", slug, ref_clean)
            continue
        if img_path.is_file() and img_path.suffix.lower() in IMAGE_EXTENSIONS:
            embedded_imgs.append((alt.strip(), img_path))
    return embedded_imgs


def _upsert_markdown_page_row(
    cur: Any,
    slug: str,
    title: str,
    page_type: str,
    rel: str,
    fm: dict[str, Any],
    body: str,
    combined_hash: str,
    mtime_ns: int,
    fsize: int,
) -> tuple[Any, dict[str, Any]]:
    source_origin = str(fm.get("source") or fm.get("origin") or "vault")
    cur.execute(
        """
        INSERT INTO pages (
            slug, title, page_type, source_path, source_origin, content,
            frontmatter, content_hash, file_mtime_ns, file_size, deleted_at, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, NULL, NOW())
        ON CONFLICT (slug) DO UPDATE SET
            title = EXCLUDED.title,
            page_type = EXCLUDED.page_type,
            source_path = EXCLUDED.source_path,
            source_origin = EXCLUDED.source_origin,
            content = EXCLUDED.content,
            frontmatter = EXCLUDED.frontmatter,
            content_hash = EXCLUDED.content_hash,
            file_mtime_ns = EXCLUDED.file_mtime_ns,
            file_size = EXCLUDED.file_size,
            deleted_at = NULL,
            created_at = CASE WHEN pages.deleted_at IS NOT NULL THEN NOW() ELSE pages.created_at END,
            updated_at = NOW()
        RETURNING id
        """,
        (
            slug,
            title,
            page_type,
            rel,
            source_origin,
            body,
            json.dumps(fm, default=str),
            combined_hash,
            mtime_ns,
            fsize,
        ),
    )
    page_id = cur.fetchone()["id"]
    prev_vecs = {
        r["content_hash"]: r["embedding"]
        for r in cur.execute(
            "SELECT content_hash, embedding FROM chunks WHERE page_id = %s AND embedding IS NOT NULL",
            (page_id,),
        ).fetchall()
    }
    cur.execute("DELETE FROM chunks WHERE page_id = %s", (page_id,))
    return page_id, prev_vecs


def _compute_text_chunk_vectors(
    ai: OpenRouterClient | None,
    slug: str,
    text_chunks: list[str],
    chunk_hashes: list[str],
    prev_vecs: dict[str, Any],
    stats: SyncStats,
) -> list[Any]:
    vectors: list[Any] = [prev_vecs.get(ch) for ch in chunk_hashes]
    missing_idx = [i for i, v in enumerate(vectors) if v is None]
    if not (ai and missing_idx):
        return vectors
    for batch_start in range(0, len(missing_idx), _EMBED_BATCH_SIZE):
        batch_indices = missing_idx[batch_start : batch_start + _EMBED_BATCH_SIZE]
        batch_texts = [text_chunks[i] for i in batch_indices]
        try:
            new_vecs = ai.embed_texts(batch_texts)
            if len(new_vecs) != len(batch_indices):
                raise ValueError(
                    f"embedding count mismatch for {slug}: expected {len(batch_indices)}, got {len(new_vecs)}"
                )
            for pos, vec_val in zip(batch_indices, new_vecs, strict=True):
                vectors[pos] = vec_val
        except ProviderCreditsError:
            raise
        except Exception as exc:
            stats.errors.append(f"embed text {slug}: {exc}")
    return vectors


def _insert_text_chunks(
    cur: Any,
    cfg: BrainConfig,
    ai: OpenRouterClient | None,
    page_id: Any,
    slug: str,
    title: str,
    body: str,
    prev_vecs: dict[str, Any],
    stats: SyncStats,
) -> None:
    text_chunks = chunk_markdown(body) or [title]
    chunk_hashes = [sha256_text(ct) for ct in text_chunks]
    vectors = _compute_text_chunk_vectors(ai, slug, text_chunks, chunk_hashes, prev_vecs, stats)
    for idx, (chunk_text, chash_chunk) in enumerate(zip(text_chunks, chunk_hashes, strict=True)):
        vec = vectors[idx] if idx < len(vectors) else None
        cur.execute(
            """
            INSERT INTO chunks (
                page_id, chunk_index, modality, chunk_text,
                embedding, embedding_model, content_hash
            )
            VALUES (%s, %s, 'text', %s, %s, %s, %s)
            """,
            (
                page_id,
                idx,
                chunk_text,
                vec,
                cfg.models.embedding,
                chash_chunk,
            ),
        )
        if vec is not None:
            stats.embedded_chunks += 1


def _insert_embedded_image_chunks(
    cur: Any,
    cfg: BrainConfig,
    ai: OpenRouterClient | None,
    page_id: Any,
    title: str,
    embedded_imgs: list[tuple[str, Path]],
    prev_vecs: dict[str, Any],
    stats: SyncStats,
) -> None:
    for img_idx, (alt, img_path) in enumerate(embedded_imgs):
        ihash = sha256_file(img_path)
        img_vec = prev_vecs.get(ihash)
        caption = alt or f"Image {img_path.name} in {title}"
        if ai and img_vec is None:
            if not alt and cfg.vision_auto_caption:
                try:
                    desc = ai.describe_image(img_path)
                    if desc and desc.strip():
                        caption = f"{img_path.name} in {title}: {desc.strip()}"
                except Exception as exc:
                    logger.debug("Auto-caption skipped for %s: %s", img_path.name, exc)
            try:
                img_vec = ai.embed_image(img_path, caption=caption)
            except Exception as exc:
                stats.errors.append(f"embed image {img_path.name}: {exc}")
        cur.execute(
            """
            INSERT INTO chunks (
                page_id, chunk_index, modality, chunk_text,
                media_path, embedding, embedding_model, content_hash
            )
            VALUES (%s, %s, 'image', %s, %s, %s, %s, %s)
            """,
            (
                page_id,
                1000 + img_idx,
                caption,
                str(img_path),
                img_vec,
                cfg.models.embedding,
                ihash,
            ),
        )
        if img_vec is not None:
            stats.embedded_images += 1


def _sync_edges_for_page(
    cur: Any,
    slug: str,
    fm: dict[str, Any],
    body: str,
    page_type: str,
    schema: SchemaPack,
    title_to_slug: dict[str, str],
    stats: SyncStats,
) -> None:
    cur.execute(
        "DELETE FROM edges WHERE source_slug = %s AND origin IN ('auto', 'frontmatter')",
        (slug,),
    )
    edges = _extract_edges_for_page(slug, fm, body, page_type, schema, title_to_slug)
    for src, dst, rel_name, ev in edges:
        origin = "frontmatter" if ev.startswith("frontmatter:") else "auto"
        cur.execute(
            """
            INSERT INTO edges (source_slug, target_slug, relation, evidence, origin)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (source_slug, target_slug, relation) DO UPDATE SET
                evidence = EXCLUDED.evidence,
                origin = EXCLUDED.origin
            """,
            (src, dst, rel_name, ev, origin),
        )
        stats.edges_written += 1


def _index_markdown_page(
    conn: Any,
    cfg: BrainConfig,
    schema: SchemaPack,
    ai: OpenRouterClient | None,
    path: Path,
    rel: str,
    slug: str,
    title: str,
    fm: dict[str, Any],
    body: str,
    raw: str,
    mtime_ns: int,
    fsize: int,
    page_type: str,
    title_to_slug: dict[str, str],
    prev_row: dict[str, Any] | None,
    *,
    force: bool,
    stats: SyncStats,
) -> None:
    chash = sha256_text(raw)
    embedded_imgs = _collect_embedded_images(path, body, cfg.vault_path.resolve(), slug)
    combined_hash = sha256_text(
        chash + "|" + "|".join(sha256_file(p) for _, p in embedded_imgs)
    )
    needs_embedding_retry = ai is not None and bool(prev_row and prev_row.get("has_null_embedding"))
    if (
        not force
        and not needs_embedding_retry
        and prev_row
        and prev_row["deleted_at"] is None
        and prev_row["content_hash"] == combined_hash
    ):
        if prev_row.get("file_mtime_ns") != mtime_ns or prev_row.get("file_size") != fsize:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE pages SET file_mtime_ns = %s, file_size = %s WHERE id = %s",
                    (mtime_ns, fsize, prev_row["id"]),
                )
            conn.commit()
        stats.skipped_unchanged += 1
        return

    with conn.cursor() as cur:
        page_id, prev_vecs = _upsert_markdown_page_row(
            cur, slug, title, page_type, rel, fm, body, combined_hash, mtime_ns, fsize
        )
        _insert_text_chunks(cur, cfg, ai, page_id, slug, title, body, prev_vecs, stats)
        _insert_embedded_image_chunks(cur, cfg, ai, page_id, title, embedded_imgs, prev_vecs, stats)
        _sync_edges_for_page(cur, slug, fm, body, page_type, schema, title_to_slug, stats)
        loops = extract_open_loops_from_markdown(slug, fm, body, page_type)
        stats.loops_synced += _sync_loops_for_page(cur, slug, loops)

    conn.commit()
    stats.indexed_pages += 1


def _is_unchanged_file_stat(
    prev_row: dict[str, Any] | None,
    *,
    mtime_ns: int,
    fsize: int,
    force: bool,
    needs_embedding_retry: bool,
) -> bool:
    return bool(
        not force
        and not needs_embedding_retry
        and prev_row is not None
        and prev_row["deleted_at"] is None
        and prev_row.get("file_mtime_ns") == mtime_ns
        and prev_row.get("file_size") == fsize
    )


def _describe_and_embed_image(
    cfg: BrainConfig,
    ai: OpenRouterClient | None,
    img_path: Path,
    rel: str,
    stats: SyncStats,
) -> tuple[str, list[float] | None]:
    caption = f"Image asset: {img_path.name} ({rel})"
    if ai and cfg.vision_auto_caption:
        try:
            desc = ai.describe_image(img_path)
            if desc and desc.strip():
                caption = f"{img_path.name}: {desc.strip()}"
        except Exception as exc:
            stats.errors.append(f"caption image {rel}: {exc}")

    img_vec = None
    if ai:
        try:
            img_vec = ai.embed_image(img_path, caption=caption)
        except Exception as exc:
            stats.errors.append(f"embed standalone image {rel}: {exc}")
    return caption, img_vec


def _index_standalone_image(
    conn: Any,
    cfg: BrainConfig,
    ai: OpenRouterClient | None,
    img_path: Path,
    rel: str,
    slug: str,
    mtime_ns: int,
    fsize: int,
    prev_row: dict[str, Any] | None,
    *,
    force: bool,
    stats: SyncStats,
) -> None:
    needs_embedding_retry = ai is not None and bool(prev_row and prev_row.get("has_null_embedding"))
    if _is_unchanged_file_stat(
        prev_row,
        mtime_ns=mtime_ns,
        fsize=fsize,
        force=force,
        needs_embedding_retry=needs_embedding_retry,
    ):
        stats.skipped_unchanged += 1
        return

    fhash = sha256_file(img_path)
    if (
        not force
        and not needs_embedding_retry
        and prev_row
        and prev_row["deleted_at"] is None
        and prev_row["content_hash"] == fhash
    ):
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE pages SET file_mtime_ns = %s, file_size = %s WHERE id = %s",
                (mtime_ns, fsize, prev_row["id"]),
            )
        conn.commit()
        stats.skipped_unchanged += 1
        return

    caption, img_vec = _describe_and_embed_image(cfg, ai, img_path, rel, stats)
    mime = mimetypes.guess_type(str(img_path))[0] or "image/png"
    title = img_path.stem.replace("-", " ").replace("_", " ").strip().title()

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pages (
                slug, title, page_type, source_path, source_origin, content,
                media_path, media_mime, frontmatter, content_hash,
                file_mtime_ns, file_size, deleted_at, updated_at
            )
            VALUES (%s, %s, 'media', %s, 'vault', %s, %s, %s, %s::jsonb, %s, %s, %s, NULL, NOW())
            ON CONFLICT (slug) DO UPDATE SET
                title = EXCLUDED.title,
                page_type = 'media',
                source_path = EXCLUDED.source_path,
                content = EXCLUDED.content,
                media_path = EXCLUDED.media_path,
                media_mime = EXCLUDED.media_mime,
                content_hash = EXCLUDED.content_hash,
                file_mtime_ns = EXCLUDED.file_mtime_ns,
                file_size = EXCLUDED.file_size,
                deleted_at = NULL,
                created_at = CASE WHEN pages.deleted_at IS NOT NULL THEN NOW() ELSE pages.created_at END,
                updated_at = NOW()
            RETURNING id
            """,
            (
                slug,
                title,
                rel,
                caption,
                str(img_path.resolve()),
                mime,
                json.dumps({"media_path": rel, "mime": mime}),
                fhash,
                mtime_ns,
                fsize,
            ),
        )
        page_id = cur.fetchone()["id"]
        if img_vec is None:
            prev_c = cur.execute(
                "SELECT embedding FROM chunks "
                "WHERE page_id = %s AND content_hash = %s AND embedding IS NOT NULL LIMIT 1",
                (page_id, fhash),
            ).fetchone()
            if prev_c:
                img_vec = prev_c["embedding"]
        cur.execute("DELETE FROM chunks WHERE page_id = %s", (page_id,))
        cur.execute(
            """
            INSERT INTO chunks (
                page_id, chunk_index, modality, chunk_text,
                media_path, embedding, embedding_model, content_hash
            )
            VALUES (%s, 0, 'image', %s, %s, %s, %s, %s)
            """,
            (
                page_id,
                caption,
                str(img_path.resolve()),
                img_vec,
                cfg.models.embedding,
                fhash,
            ),
        )
        if img_vec is not None:
            stats.embedded_images += 1
    conn.commit()
    stats.indexed_pages += 1


def sync_single_file(
    cfg: BrainConfig,
    file_path: Path,
    *,
    embed: bool = True,
    force: bool = True,
) -> SyncStats:
    """Fast path: index and embed a single vault file without walking the entire vault."""
    stats = SyncStats()
    vault = cfg.vault_path.resolve()
    target = file_path.resolve()
    if not target.exists():
        return stats
    try:
        rel = target.relative_to(vault).as_posix()
    except ValueError:
        return sync_vault(cfg, embed=embed, force=False)

    if any(part.startswith(".") for part in target.relative_to(vault).parts):
        return stats

    schema = load_schema(cfg.schema_path)
    ai = OpenRouterClient(cfg) if embed and cfg.openrouter_api_key else None
    ext = target.suffix.lower()
    mtime_ns, fsize = _file_stat(target)

    with get_conn(cfg) as conn:
        if ext == ".md":
            stats.scanned_md = 1
            slug = rel[:-3]
            raw = target.read_text(encoding="utf-8", errors="replace")
            fm, body = parse_markdown(raw)
            raw_type = fm.get("type")
            page_type = schema.resolve_type(str(raw_type)) if raw_type else None
            if not page_type:
                page_type = schema.infer_type_from_path(rel)
            title = extract_title(fm, body, target.stem)

            rows = conn.execute(
                "SELECT slug, title FROM pages WHERE deleted_at IS NULL"
            ).fetchall()
            title_to_slug = {r["title"].lower(): r["slug"] for r in rows}
            title_to_slug[title.lower()] = slug
            title_to_slug[target.stem.lower()] = slug

            prev_row = conn.execute(
                """
                SELECT p.id, p.slug, p.content_hash, p.file_mtime_ns, p.file_size, p.deleted_at,
                       EXISTS (
                           SELECT 1 FROM chunks c WHERE c.page_id = p.id AND c.embedding IS NULL
                       ) AS has_null_embedding
                FROM pages p WHERE p.slug = %s
                """,
                (slug,),
            ).fetchone()
            _index_markdown_page(
                conn,
                cfg,
                schema,
                ai,
                target,
                rel,
                slug,
                title,
                fm,
                body,
                raw,
                mtime_ns,
                fsize,
                page_type,
                title_to_slug,
                prev_row,
                force=force,
                stats=stats,
            )
            for _, img_p in _collect_embedded_images(target, body, vault, slug, warn_outside=False):
                img_rel = img_p.relative_to(vault).as_posix()
                img_slug = f"media/{img_rel}" if not img_rel.startswith("media/") else img_rel
                i_mtime, i_size = _file_stat(img_p)
                prev_img = conn.execute(
                    """
                    SELECT p.id, p.slug, p.content_hash, p.file_mtime_ns, p.file_size, p.deleted_at,
                           EXISTS (
                               SELECT 1 FROM chunks c WHERE c.page_id = p.id AND c.embedding IS NULL
                           ) AS has_null_embedding
                    FROM pages p WHERE p.slug = %s
                    """,
                    (img_slug,),
                ).fetchone()
                _index_standalone_image(
                    conn,
                    cfg,
                    ai,
                    img_p,
                    img_rel,
                    img_slug,
                    i_mtime,
                    i_size,
                    prev_img,
                    force=False,
                    stats=stats,
                )
        elif ext in IMAGE_EXTENSIONS:
            stats.scanned_images = 1
            slug = f"media/{rel}" if not rel.startswith("media/") else rel
            prev_row = conn.execute(
                """
                SELECT p.id, p.slug, p.content_hash, p.file_mtime_ns, p.file_size, p.deleted_at,
                       EXISTS (
                           SELECT 1 FROM chunks c WHERE c.page_id = p.id AND c.embedding IS NULL
                       ) AS has_null_embedding
                FROM pages p WHERE p.slug = %s
                """,
                (slug,),
            ).fetchone()
            _index_standalone_image(
                conn,
                cfg,
                ai,
                target,
                rel,
                slug,
                mtime_ns,
                fsize,
                prev_row,
                force=force,
                stats=stats,
            )

    return stats


def _scan_vault_files(vault: Path) -> tuple[list[Path], list[Path]]:
    md_files: list[Path] = []
    image_files: list[Path] = []
    for p in sorted(vault.rglob("*")):
        if not p.is_file():
            continue
        if any(part.startswith(".") for part in p.relative_to(vault).parts):
            continue
        ext = p.suffix.lower()
        if ext == ".md":
            md_files.append(p)
        elif ext in IMAGE_EXTENSIONS:
            image_files.append(p)
    return md_files, image_files


def _prepare_dirty_markdown_files(
    vault: Path,
    schema: SchemaPack,
    md_files: list[Path],
    existing_by_slug: dict[str, dict[str, Any]],
    title_to_slug: dict[str, str],
    active_slugs: set[str],
    *,
    ai: OpenRouterClient | None,
    force: bool,
    stats: SyncStats,
) -> list[tuple[Path, str, str, str, dict[str, Any], str, str, int, int, str]]:
    dirty_mds: list[tuple[Path, str, str, str, dict[str, Any], str, str, int, int, str]] = []
    for path in md_files:
        rel = path.relative_to(vault).as_posix()
        slug = rel[:-3]
        active_slugs.add(slug)
        mtime_ns, fsize = _file_stat(path)
        prev = existing_by_slug.get(slug)
        needs_embedding_retry = ai is not None and bool(prev and prev.get("has_null_embedding"))
        if _is_unchanged_file_stat(
            prev,
            mtime_ns=mtime_ns,
            fsize=fsize,
            force=force,
            needs_embedding_retry=needs_embedding_retry,
        ):
            stats.skipped_unchanged += 1
            continue

        raw = path.read_text(encoding="utf-8", errors="replace")
        fm, body = parse_markdown(raw)
        raw_type = fm.get("type")
        page_type = (schema.resolve_type(str(raw_type)) if raw_type else None) or schema.infer_type_from_path(rel)
        title = extract_title(fm, body, path.stem)
        title_to_slug[title.lower()] = slug
        title_to_slug[path.stem.lower()] = slug
        dirty_mds.append((path, rel, slug, title, fm, body, raw, mtime_ns, fsize, page_type))
    return dirty_mds


def _soft_delete_missing_pages(
    conn: Any,
    existing_rows: list[dict[str, Any]],
    active_slugs: set[str],
    stats: SyncStats,
) -> None:
    for row in existing_rows:
        if row["deleted_at"] is None and row["slug"] not in active_slugs:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE pages SET deleted_at = NOW() WHERE id = %s", (row["id"],)
                )
            conn.commit()
            stats.deleted_pages += 1


def sync_vault(
    cfg: BrainConfig,
    *,
    embed: bool = True,
    force: bool = False,
) -> SyncStats:
    stats = SyncStats()
    vault = cfg.vault_path
    if not vault.exists():
        vault.mkdir(parents=True, exist_ok=True)
    schema = load_schema(cfg.schema_path)
    ai = OpenRouterClient(cfg) if embed and cfg.openrouter_api_key else None

    md_files, image_files = _scan_vault_files(vault)
    stats.scanned_md = len(md_files)
    stats.scanned_images = len(image_files)
    active_slugs: set[str] = set()

    with get_conn(cfg) as conn:
        existing_rows = conn.execute(
            """
            SELECT p.id, p.slug, p.title, p.content_hash, p.file_mtime_ns, p.file_size, p.deleted_at,
                   EXISTS (SELECT 1 FROM chunks c WHERE c.page_id = p.id AND c.embedding IS NULL) AS has_null_embedding
            FROM pages p
            """
        ).fetchall()
        existing_by_slug = {row["slug"]: row for row in existing_rows}

        title_to_slug: dict[str, str] = {}
        for row in existing_rows:
            if row["deleted_at"] is None:
                title_to_slug[row["title"].lower()] = row["slug"]
                title_to_slug[row["slug"].split("/")[-1].lower()] = row["slug"]

        dirty_mds = _prepare_dirty_markdown_files(
            vault,
            schema,
            md_files,
            existing_by_slug,
            title_to_slug,
            active_slugs,
            ai=ai,
            force=force,
            stats=stats,
        )

        for path, rel, slug, title, fm, body, raw, mtime_ns, fsize, page_type in dirty_mds:
            _index_markdown_page(
                conn,
                cfg,
                schema,
                ai,
                path,
                rel,
                slug,
                title,
                fm,
                body,
                raw,
                mtime_ns,
                fsize,
                page_type,
                title_to_slug,
                existing_by_slug.get(slug),
                force=force,
                stats=stats,
            )

        for img_path in image_files:
            rel = img_path.relative_to(vault).as_posix()
            slug = f"media/{rel}" if not rel.startswith("media/") else rel
            active_slugs.add(slug)
            mtime_ns, fsize = _file_stat(img_path)
            _index_standalone_image(
                conn,
                cfg,
                ai,
                img_path,
                rel,
                slug,
                mtime_ns,
                fsize,
                existing_by_slug.get(slug),
                force=force,
                stats=stats,
            )

        _soft_delete_missing_pages(conn, existing_rows, active_slugs, stats)

    return stats
