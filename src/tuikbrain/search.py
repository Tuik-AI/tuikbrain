from __future__ import annotations

import contextlib
import json
import logging
import re
import shutil
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from psycopg import sql as psql

from tuikbrain.ai import (
    _ALLOWED_IMAGE_EXTS,
    _MAX_LOCAL_IMAGE_BYTES,
    OpenRouterClient,
    validate_local_media_path,
)
from tuikbrain.billing import ProviderCreditsError
from tuikbrain.config import BrainConfig
from tuikbrain.connectors.creds import (
    clear_suppression,
    record_suppression as _record_suppression,
)
from tuikbrain.db import get_conn
from tuikbrain.indexer import (
    extract_title,
    loops_match_fuzzy,
    parse_markdown,
    serialize_markdown,
    sha256_text,
    slugify,
    sync_single_file,
)
from tuikbrain.schema import load_schema

logger = logging.getLogger(__name__)

_MD_IMAGE_RE = re.compile(r"!\[[^\]]*\]\(([^)]+)\)")


def _escape_like(text: str) -> str:
    """Escape LIKE/ILIKE wildcard characters (\\, %, _) for literal substring matching."""
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _safe_vault_path(vault_path: Path, rel_path: str | Path) -> Path:
    """Resolve a path inside vault_path and reject traversal or symlink escapes."""
    rel_str = str(rel_path).strip()
    if not rel_str or "\x00" in rel_str:
        raise ValueError("Invalid vault path.")
    raw = Path(rel_str)
    if raw.is_absolute() or ".." in raw.parts:
        raise ValueError(f"Refusing to access path outside vault: {rel_path}")
    vault_root = vault_path.resolve()
    dest = (vault_root / raw).resolve()
    if not dest.is_relative_to(vault_root):
        raise ValueError(f"Refusing to access path outside vault: {rel_path}")
    return dest


def _resolve_media_path(
    cfg: BrainConfig,
    content: str | None,
    source_path: str | None,
    media_path: str | None,
) -> str | None:
    vault_root = cfg.vault_path.resolve()
    if media_path:
        mp = Path(media_path).expanduser()
        mp = (vault_root / mp).resolve() if not mp.is_absolute() else mp.resolve()
        if mp.exists() and mp.is_file() and mp.is_relative_to(vault_root):
            return str(mp)

    if not content:
        return None
    base_dir = (vault_root / source_path).parent if source_path else vault_root
    for raw_target in _MD_IMAGE_RE.findall(content):
        target = raw_target.strip().strip("<>").split()[0] if raw_target.strip() else ""
        if not target or target.startswith(("http://", "https://", "data:")):
            continue
        for candidate in ((base_dir / target).resolve(), (vault_root / target.lstrip("/")).resolve()):
            if candidate.exists() and candidate.is_file() and candidate.is_relative_to(vault_root):
                return str(candidate)
    return None


@dataclass
class SearchHit:
    slug: str
    title: str
    page_type: str
    score: float
    snippet: str
    modality: str = "text"
    media_path: str | None = None
    source_path: str | None = None
    graph_context: list[str] = field(default_factory=list)
    account_alias: str = ""
    disambiguation: str = ""


def _extract_disambiguation(frontmatter: Any, page_type: str) -> tuple[str, str]:
    """Return (account_alias, short human disambiguation label) from page frontmatter."""
    if not isinstance(frontmatter, dict):
        return "", ""
    alias = str(frontmatter.get("account_alias") or "").strip()
    parts: list[str] = []
    if alias:
        parts.append(alias)
    if page_type == "person":
        role = str(frontmatter.get("role") or frontmatter.get("title_role") or "").strip()
        company = str(frontmatter.get("company") or frontmatter.get("organization") or "").strip()
        email = str(frontmatter.get("email") or "").strip()
        if role and company:
            parts.append(f"{role} at {company}")
        elif company:
            parts.append(company)
        elif role:
            parts.append(role)
        elif email:
            parts.append(email)
    elif page_type == "company":
        domain = str(frontmatter.get("domain") or frontmatter.get("website") or "").strip()
        if domain:
            parts.append(domain.removeprefix("https://").removeprefix("http://").removeprefix("www.").rstrip("/"))
    return alias, " · ".join(parts)


def _attach_hit_disambiguation(cfg: BrainConfig, hits: list[SearchHit]) -> list[SearchHit]:
    """Populate account_alias & disambiguation on the final SearchHit list in one batch query."""
    slugs = [h.slug for h in hits if h.slug]
    if not slugs:
        return hits
    try:
        with get_conn(cfg) as conn:
            rows = conn.execute(
                "SELECT slug, frontmatter FROM pages WHERE slug = ANY(%s)",
                (slugs,),
            ).fetchall()
        fm_map = {str(r["slug"]): r.get("frontmatter") for r in rows}
    except Exception:
        return hits
    for h in hits:
        alias, label = _extract_disambiguation(fm_map.get(h.slug), h.page_type)
        h.account_alias = alias
        h.disambiguation = label
    return hits


@dataclass
class SearchResponse:
    query: str
    image: str | None
    reranked: bool
    hits: list[SearchHit]
    exact: bool = False
    total_matches: int = 0
    complete: bool = True


def _extract_literal_snippet(content: str, needle: str, window: int = 700) -> str:
    if not content:
        return ""
    if not needle:
        return content[:window]
    idx = content.lower().find(needle.lower())
    if idx < 0:
        return content[:window]
    start = max(0, idx - window // 3)
    end = min(len(content), start + window)
    snippet = content[start:end].strip()
    if start > 0:
        snippet = "..." + snippet
    if end < len(content):
        snippet = snippet + "..."
    return snippet


def resolve_page_row(
    cfg: BrainConfig,
    slug_or_title: str,
    *,
    include_deleted: bool = False,
) -> dict[str, Any] | None:
    """Resolve exact slug, folder-less suffix slug, or case-insensitive title."""
    ref = slug_or_title.strip()
    if not ref:
        return None
    clean = ref.removesuffix(".md").strip("/")
    deleted_clause = psql.SQL("") if include_deleted else psql.SQL("deleted_at IS NULL AND ")

    with get_conn(cfg) as conn:
        row = conn.execute(
            psql.SQL(
                """
                SELECT id, slug, title, page_type, source_path, source_origin, content,
                       media_path, media_mime, frontmatter, last_enriched_at, deleted_at, updated_at
                FROM pages
                WHERE {deleted}(slug = %s OR slug = %s)
                LIMIT 1
                """
            ).format(deleted=deleted_clause),
            (ref, clean),
        ).fetchone()
        if row:
            return dict(row)

        slug_guess = slugify(clean)
        row = conn.execute(
            psql.SQL(
                """
                SELECT id, slug, title, page_type, source_path, source_origin, content,
                       media_path, media_mime, frontmatter, last_enriched_at, deleted_at, updated_at
                FROM pages
                WHERE {deleted}(
                    LOWER(title) = LOWER(%s)
                    OR slug LIKE '%%/' || %s ESCAPE '\\'
                    OR slug LIKE '%%/' || %s ESCAPE '\\'
                )
                ORDER BY (LOWER(title) = LOWER(%s)) DESC, updated_at DESC
                LIMIT 1
                """
            ).format(deleted=deleted_clause),
            (clean, _escape_like(clean.lower()), _escape_like(slug_guess), clean),
        ).fetchone()
        return dict(row) if row else None


def snapshot_page_version(
    cfg: BrainConfig,
    *,
    slug: str,
    title: str,
    page_type: str,
    raw_markdown: str,
    reason: str = "edit",
) -> int | None:
    """Save an immutable snapshot of a page before modifying or deleting it."""
    chash = sha256_text(raw_markdown)
    with get_conn(cfg) as conn:
        latest = conn.execute(
            "SELECT id, content_hash FROM page_versions WHERE page_slug = %s ORDER BY id DESC LIMIT 1",
            (slug,),
        ).fetchone()
        if latest and latest["content_hash"] == chash:
            return int(latest["id"])
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO page_versions (page_slug, title, page_type, raw_markdown, content_hash, reason)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (slug, title, page_type, raw_markdown, chash, reason),
            )
            vid_row = cur.fetchone()
            if vid_row is None:
                raise RuntimeError("Failed to snapshot page version")
            vid = int(vid_row["id"])
        conn.commit()
        return vid


def _make_candidate(
    cfg: BrainConfig,
    candidates: dict[str, dict[str, Any]],
    row: dict[str, Any],
) -> dict[str, Any]:
    slug = row["slug"]
    if slug not in candidates:
        candidates[slug] = {
            "slug": slug,
            "title": row["title"],
            "page_type": row["page_type"],
            "snippet": (row.get("snippet") or row.get("content") or "")[:700],
            "modality": row.get("modality", "text"),
            "media_path": _resolve_media_path(
                cfg,
                row.get("content") or row.get("snippet"),
                row.get("source_path"),
                row.get("media_path"),
            ),
            "source_path": row.get("source_path"),
            "rrf": 0.0,
            "graph_context": [],
        }
    return candidates[slug]


def _search_exact(
    cfg: BrainConfig,
    *,
    query: str | None,
    resolved_type: str | None,
    modality: str | None,
    limit: int,
) -> SearchResponse:
    if not query or not query.strip():
        raise ValueError("Exact search requires a non-empty text query.")
    q_exact = query.strip()
    eff_limit = max(1, min(limit if limit != 8 else 50, 200))
    filters = [
        "p.deleted_at IS NULL",
        (
            "(p.title ILIKE %s ESCAPE '\\' OR p.slug ILIKE %s ESCAPE '\\' "
            "OR p.content ILIKE %s ESCAPE '\\' OR p.frontmatter::text ILIKE %s ESCAPE '\\')"
        ),
    ]
    like_pat = f"%{_escape_like(q_exact)}%"
    params: list[Any] = [like_pat, like_pat, like_pat, like_pat]
    if resolved_type:
        filters.append("p.page_type = %s")
        params.append(resolved_type)
    if modality:
        filters.append(
            "EXISTS (SELECT 1 FROM chunks c WHERE c.page_id = p.id AND c.modality = %s)"
        )
        params.append(modality)
    where_sql = psql.SQL(" AND ").join(psql.SQL(f) for f in filters)

    with get_conn(cfg) as conn:
        cnt_row = conn.execute(
            psql.SQL("SELECT COUNT(*) AS cnt FROM pages p WHERE {where}").format(where=where_sql),
            params,
        ).fetchone()
        total_matches = int((cnt_row or {}).get("cnt", 0))
        rows = conn.execute(
            psql.SQL(
                """
                SELECT p.slug, p.title, p.page_type, p.source_path, p.media_path, p.content,
                       CASE WHEN p.media_path IS NOT NULL THEN 'image' ELSE 'text' END AS modality,
                       (
                           CASE WHEN LOWER(p.title) = LOWER(%s) THEN 3.0 ELSE 0.0 END
                           + CASE WHEN p.title ILIKE %s ESCAPE '\\' THEN 2.0 ELSE 0.0 END
                           + CASE WHEN p.slug ILIKE %s ESCAPE '\\' THEN 1.5 ELSE 0.0 END
                           + CASE WHEN p.content ILIKE %s ESCAPE '\\' THEN 1.0 ELSE 0.0 END
                       ) AS exact_score
                FROM pages p
                WHERE {where}
                ORDER BY exact_score DESC, p.updated_at DESC
                LIMIT %s
                """
            ).format(where=where_sql),
            [q_exact, like_pat, like_pat, like_pat, *params, eff_limit],
        ).fetchall()

    hits = [
        SearchHit(
            slug=r["slug"],
            title=r["title"],
            page_type=r["page_type"],
            score=round(float(r["exact_score"]), 4),
            snippet=_extract_literal_snippet(r["content"] or "", q_exact),
            modality=r["modality"],
            media_path=_resolve_media_path(cfg, r["content"], r["source_path"], r["media_path"]),
            source_path=r["source_path"],
            graph_context=[],
        )
        for r in rows
    ]
    return SearchResponse(
        query=q_exact,
        image=None,
        reranked=False,
        hits=hits,
        exact=True,
        total_matches=total_matches,
        complete=total_matches <= len(hits),
    )


def _search_vector_arm(
    conn: Any,
    cfg: BrainConfig,
    schema: Any,
    ai: OpenRouterClient | None,
    *,
    query: str | None,
    image: str | None,
    resolved_type: str | None,
    modality: str | None,
    limit: int,
    rrf_k: int,
    candidates: dict[str, dict[str, Any]],
    q_vec: list[float] | None = None,
) -> None:
    if q_vec is None:
        if ai is None:
            return
        q_vec = ai.embed_query(text=query, image=image)

    chunk_filters = ["c.embedding IS NOT NULL"]
    params: list[Any] = [q_vec]
    if modality:
        chunk_filters.append("c.modality = %s")
        params.append(modality)
    top_k_chunks = max(limit * 16, 128)
    params.extend([q_vec, top_k_chunks])

    page_filters = ["p.deleted_at IS NULL"]
    if resolved_type:
        page_filters.append("p.page_type = %s")
        params.append(resolved_type)
    params.append(max(limit * 4, 24))

    chunk_where_sql = psql.SQL(" AND ").join(psql.SQL(f) for f in chunk_filters)
    page_where_sql = psql.SQL(" AND ").join(psql.SQL(f) for f in page_filters)
    vec_sql = psql.SQL(
        """
        WITH top_chunks AS (
            SELECT c.page_id, c.modality, c.media_path, c.chunk_text,
                   (c.embedding <=> %s::vector) AS dist
            FROM chunks c
            WHERE {chunk_where}
            ORDER BY c.embedding <=> %s::vector
            LIMIT %s
        )
        SELECT slug, title, page_type, source_path, media_path, modality, snippet, content, dist
        FROM (
            SELECT DISTINCT ON (p.id)
                p.slug, p.title, p.page_type, p.source_path,
                COALESCE(tc.media_path, p.media_path) AS media_path,
                tc.modality,
                tc.chunk_text AS snippet,
                p.content,
                tc.dist
            FROM top_chunks tc
            JOIN pages p ON p.id = tc.page_id
            WHERE {page_where}
            ORDER BY p.id, tc.dist ASC
        ) sub
        ORDER BY dist ASC
        LIMIT %s
        """
    ).format(chunk_where=chunk_where_sql, page_where=page_where_sql)
    vec_rows = conn.execute(vec_sql, params).fetchall()
    has_text = bool(query and query.strip())
    for rank, row in enumerate(vec_rows):
        cand = _make_candidate(cfg, candidates, row)
        boost = schema.get_boost(row["page_type"])
        if has_text:
            cand["rrf"] += boost * (1.0 / (rrf_k + rank + 1))
        else:
            sim = max(0.0, 1.0 - float(row["dist"]))
            modality_bonus = 1.15 if row["modality"] == "image" else 1.0
            cand["rrf"] += sim * modality_bonus * (0.9 + 0.1 * boost)


def _search_keyword_arm(
    conn: Any,
    cfg: BrainConfig,
    schema: Any,
    *,
    q_clean: str,
    resolved_type: str | None,
    modality: str | None,
    limit: int,
    rrf_k: int,
    candidates: dict[str, dict[str, Any]],
) -> None:
    like_pat = f"%{_escape_like(q_clean)}%"
    filters = ["p.deleted_at IS NULL"]
    params: list[Any] = [q_clean, q_clean, q_clean, q_clean, q_clean, like_pat]
    if resolved_type:
        filters.append("p.page_type = %s")
        params.append(resolved_type)
    if modality:
        filters.append(
            "EXISTS (SELECT 1 FROM chunks c WHERE c.page_id = p.id AND c.modality = %s)"
        )
        params.append(modality)
    where_sql = psql.SQL(" AND ").join(psql.SQL(f) for f in filters)
    params.extend([q_clean, q_clean, q_clean, like_pat, like_pat, q_clean, like_pat, max(limit * 4, 24)])
    kw_sql = psql.SQL(
        """
        SELECT
            p.slug, p.title, p.page_type, p.source_path, p.media_path,
            CASE WHEN p.media_path IS NOT NULL THEN 'image' ELSE 'text' END AS modality,
            p.content,
            (
                GREATEST(
                    ts_rank_cd(p.search_tsv, websearch_to_tsquery('english', %s)),
                    ts_rank_cd(p.search_tsv, websearch_to_tsquery('simple', %s))
                ) * 2.0
                + similarity(p.title, %s)
                + CASE WHEN LOWER(p.title) = LOWER(%s) THEN 3.0 ELSE 0.0 END
                + CASE WHEN LOWER(p.slug) = LOWER(%s) THEN 3.0 ELSE 0.0 END
                + CASE WHEN p.content ILIKE %s ESCAPE '\\' THEN 0.4 ELSE 0.0 END
            ) AS kw_score
        FROM pages p
        WHERE {where}
          AND (
            p.search_tsv @@ websearch_to_tsquery('english', %s)
            OR p.search_tsv @@ websearch_to_tsquery('simple', %s)
            OR to_tsvector('simple', coalesce(p.title, '') || ' ' || coalesce(p.content, ''))
               @@ websearch_to_tsquery('simple', %s)
            OR p.title ILIKE %s ESCAPE '\\'
            OR p.slug ILIKE %s ESCAPE '\\'
            OR similarity(p.title, %s) > 0.25
            OR p.content ILIKE %s ESCAPE '\\'
          )
        ORDER BY kw_score DESC
        LIMIT %s
        """
    ).format(where=where_sql)
    for rank, row in enumerate(conn.execute(kw_sql, params).fetchall()):
        row_copy = dict(row)
        row_copy["snippet"] = _extract_literal_snippet(row["content"] or "", q_clean)
        cand = _make_candidate(cfg, candidates, row_copy)
        boost = schema.get_boost(row["page_type"])
        is_exact = row["title"].lower() == q_clean.lower() or row["slug"].lower() == q_clean.lower()
        exact_bonus = 0.05 if is_exact else 0.0
        cand["rrf"] += boost * (1.0 / (rrf_k + rank + 1)) + exact_bonus


def _expand_graph_neighbors(
    conn: Any,
    cfg: BrainConfig,
    *,
    resolved_type: str | None,
    rrf_k: int,
    candidates: dict[str, dict[str, Any]],
) -> None:
    seed_slugs = [
        slug
        for slug, _ in sorted(candidates.items(), key=lambda kv: kv[1]["rrf"], reverse=True)[:5]
    ]
    if not seed_slugs:
        return
    edge_rows = conn.execute(
        """
        SELECT e.source_slug, e.target_slug, e.relation
        FROM edges e
        WHERE e.source_slug = ANY(%s) OR e.target_slug = ANY(%s)
        LIMIT 40
        """,
        (seed_slugs, seed_slugs),
    ).fetchall()
    neighbor_slugs: set[str] = set()
    for er in edge_rows:
        s_slug, t_slug, rel = er["source_slug"], er["target_slug"], er["relation"]
        if s_slug in candidates:
            candidates[s_slug]["graph_context"].append(f"--[{rel}]--> {t_slug}")
        if t_slug in candidates:
            candidates[t_slug]["graph_context"].append(f"<--[{rel}]-- {s_slug}")
        neighbor_slugs.add(s_slug)
        neighbor_slugs.add(t_slug)

    missing_neighbors = [s for s in neighbor_slugs if s not in candidates]
    if not missing_neighbors:
        return
    n_rows = conn.execute(
        """
        SELECT slug, title, page_type, source_path, media_path,
               CASE WHEN media_path IS NOT NULL THEN 'image' ELSE 'text' END AS modality,
               LEFT(content, 500) AS snippet
        FROM pages
        WHERE deleted_at IS NULL AND slug = ANY(%s)
        LIMIT 10
        """,
        (missing_neighbors,),
    ).fetchall()
    for row in n_rows:
        if resolved_type and row["page_type"] != resolved_type:
            continue
        cand = _make_candidate(cfg, candidates, row)
        cand["rrf"] += 0.25 * (1.0 / (rrf_k + 10))


def _hit_from_candidate(c: dict[str, Any], score: float) -> SearchHit:
    return SearchHit(
        slug=c["slug"],
        title=c["title"],
        page_type=c["page_type"],
        score=round(score, 4),
        snippet=c["snippet"],
        modality=c["modality"],
        media_path=c["media_path"],
        source_path=c["source_path"],
        graph_context=c["graph_context"][:5],
    )


def _embed_search_query(
    ai: OpenRouterClient | None,
    *,
    query: str | None,
    image: str | None,
    has_text_query: bool,
) -> list[float] | None:
    if not ai:
        return None
    try:
        return ai.embed_query(text=query, image=image)
    except ProviderCreditsError:
        raise
    except Exception as exc:
        if not has_text_query:
            raise
        logger.warning("Query embedding failed; falling back to keyword search: %s", exc)
        return None


def _rerank_search_candidates(
    cfg: BrainConfig,
    ai: OpenRouterClient | None,
    *,
    query: str | None,
    image: str | None,
    ordered: list[dict[str, Any]],
    limit: int,
) -> tuple[SearchResponse | None, bool]:
    if not (ai and query and query.strip() and len(ordered) > 1):
        return None, False
    top_pool = ordered[: min(25, len(ordered))]
    docs = [f"[{c['page_type']}] {c['title']} ({c['slug']})\n{c['snippet']}" for c in top_pool]
    ranked_idx, reranked_ok = ai.rerank(query, docs, top_n=limit)
    if not (reranked_ok and ranked_idx):
        return None, reranked_ok

    reranked_hits: list[SearchHit] = []
    seen: set[int] = set()
    for idx, rscore in ranked_idx:
        if idx in seen or idx >= len(top_pool):
            continue
        seen.add(idx)
        reranked_hits.append(_hit_from_candidate(top_pool[idx], rscore))
    return (
        SearchResponse(
            query=query or "",
            image=image,
            reranked=True,
            hits=_attach_hit_disambiguation(cfg, reranked_hits[:limit]),
            total_matches=len(ordered),
            complete=len(ordered) <= limit,
        ),
        True,
    )


def search(
    cfg: BrainConfig,
    *,
    query: str | None = None,
    image: str | None = None,
    page_type: str | None = None,
    modality: str | None = None,
    exact: bool = False,
    limit: int = 8,
) -> SearchResponse:
    if not query and not image:
        raise ValueError("Provide a text query, an image path/URL, or both.")

    schema = load_schema(cfg.schema_path)
    resolved_type = schema.resolve_type(page_type) if page_type else None
    if exact:
        return _search_exact(cfg, query=query, resolved_type=resolved_type, modality=modality, limit=limit)

    ai = OpenRouterClient(cfg) if cfg.openrouter_api_key else None
    candidates: dict[str, dict[str, Any]] = {}
    rrf_k = 60
    q_clean = query.strip() if query else ""
    q_vec = _embed_search_query(ai, query=query, image=image, has_text_query=bool(q_clean))

    with get_conn(cfg) as conn:
        if q_vec is not None:
            _search_vector_arm(
                conn, cfg, schema, ai,
                query=query, image=image, resolved_type=resolved_type,
                modality=modality, limit=limit, rrf_k=rrf_k, candidates=candidates,
                q_vec=q_vec,
            )
        if q_clean:
            _search_keyword_arm(
                conn, cfg, schema,
                q_clean=q_clean, resolved_type=resolved_type,
                modality=modality, limit=limit, rrf_k=rrf_k, candidates=candidates,
            )
        _expand_graph_neighbors(
            conn, cfg, resolved_type=resolved_type, rrf_k=rrf_k, candidates=candidates,
        )

    ordered = sorted(candidates.values(), key=lambda c: c["rrf"], reverse=True)
    reranked_resp, reranked_ok = _rerank_search_candidates(
        cfg, ai, query=query, image=image, ordered=ordered, limit=limit
    )
    if reranked_resp is not None:
        return reranked_resp

    hits = [_hit_from_candidate(c, c["rrf"]) for c in ordered[:limit]]
    return SearchResponse(
        query=query or "",
        image=image,
        reranked=reranked_ok,
        hits=_attach_hit_disambiguation(cfg, hits),
        total_matches=len(ordered),
        complete=len(ordered) <= limit,
    )


def think(
    cfg: BrainConfig,
    question: str,
    *,
    image: str | None = None,
    fast: bool = False,
    limit: int = 8,
) -> dict[str, Any]:
    res = search(cfg, query=question, image=image, limit=limit)
    evidence_blocks: list[str] = []
    for i, h in enumerate(res.hits, 1):
        g_line = f"\nGraph: {', '.join(h.graph_context)}" if h.graph_context else ""
        m_line = f"\nImage: {h.media_path}" if h.media_path else ""
        d_tag = f", label: {h.disambiguation}" if h.disambiguation else ""
        evidence_blocks.append(
            f"[{i}] {h.title} (slug: {h.slug}, type: {h.page_type}{d_tag}, score: {h.score})"
            f"{m_line}{g_line}\n{h.snippet}"
        )

    evidence_text = "\n\n---\n\n".join(evidence_blocks) if evidence_blocks else "No matching notes found."
    ai = OpenRouterClient(cfg)
    messages = [
        {
            "role": "system",
            "content": (
                "You are the synthesis engine of Tuik Brain, a personal knowledge graph. "
                "Answer ONLY using the retrieved brain evidence below. Cite note titles clearly. "
                "Explicitly note any contradictions, stale facts, or gaps in what the brain knows."
            ),
        },
        {
            "role": "user",
            "content": f"Question: {question}\n\nRetrieved Evidence:\n\n{evidence_text}",
        },
    ]
    role: Literal["query", "enrich"] = "query" if fast else "enrich"
    answer = ai.chat(
        messages,
        role=role,
        temperature=0.2,
        max_tokens=4000,
        reasoning_effort=None if fast else "low",
    )
    return {
        "question": question,
        "model": cfg.models.query if fast else cfg.models.enrich,
        "reranked": res.reranked,
        "sources": [
            {"slug": h.slug, "title": h.title, "type": h.page_type, "score": h.score}
            for h in res.hits
        ],
        "answer": answer,
    }


def get_page(cfg: BrainConfig, slug: str) -> dict[str, Any] | None:
    row = resolve_page_row(cfg, slug, include_deleted=False)
    if not row:
        return None
    with get_conn(cfg) as conn:
        edges = conn.execute(
            """
            SELECT source_slug, target_slug, relation, evidence
            FROM edges
            WHERE source_slug = %s OR target_slug = %s
            """,
            (row["slug"], row["slug"]),
        ).fetchall()
    row.pop("id", None)
    row["media_path"] = _resolve_media_path(
        cfg, row.get("content"), row.get("source_path"), row.get("media_path")
    )
    row["edges"] = [dict(e) for e in edges]
    return row


def remember(
    cfg: BrainConfig,
    content: str,
    *,
    title: str | None = None,
    page_type: str = "note",
    slug: str | None = None,
    frontmatter: dict[str, Any] | None = None,
    image_path: str | None = None,
    embed: bool = True,
) -> dict[str, Any]:
    schema = load_schema(cfg.schema_path)
    resolved_type = schema.resolve_type(page_type) or "note"
    folder = schema.folder_for(resolved_type)

    fm = dict(frontmatter or {})
    fm["type"] = resolved_type
    if title:
        fm["title"] = title
    else:
        title = content.strip().splitlines()[0][:60].strip("# ").strip() or "Quick Note"
        fm["title"] = title

    rel_slug = slug.removesuffix(".md").strip("/") if slug else f"{folder}/{slugify(title)}"

    dest = _safe_vault_path(cfg.vault_path, f"{rel_slug}.md")
    dest.parent.mkdir(parents=True, exist_ok=True)

    body = content.strip()
    saved_media_path: str | None = None
    if image_path:
        raw_img = Path(image_path).expanduser()
        src_img = _safe_vault_path(cfg.vault_path, raw_img) if not raw_img.is_absolute() else raw_img.resolve()
        if src_img.exists():
            src_img = validate_local_media_path(
                src_img,
                allowed_extensions=_ALLOWED_IMAGE_EXTS,
                max_bytes=_MAX_LOCAL_IMAGE_BYTES,
                kind="image",
            )
            media_dir = _safe_vault_path(cfg.vault_path, schema.folder_for("media"))
            media_dir.mkdir(parents=True, exist_ok=True)
            dst_img = _safe_vault_path(cfg.vault_path, Path(schema.folder_for("media")) / src_img.name)
            if dst_img != src_img:
                shutil.copy2(src_img, dst_img)
            saved_media_path = str(dst_img.resolve())
            rel_img = Path("..") / schema.folder_for("media") / src_img.name
            body = f"{body}\n\n![{title}]({rel_img.as_posix()})\n"

    version_id: int | None = None
    if dest.exists():
        existing_raw = dest.read_text(encoding="utf-8")
        old_fm, old_body = parse_markdown(existing_raw)
        version_id = snapshot_page_version(
            cfg,
            slug=rel_slug,
            title=extract_title(old_fm, old_body, dest.stem),
            page_type=str(old_fm.get("type") or resolved_type),
            raw_markdown=existing_raw,
            reason="remember-append",
        )
        old_fm.update(fm)
        fm = old_fm
        body = f"{old_body.rstrip()}\n\n{body}".strip()

    dest.write_text(
        serialize_markdown(fm, f"# {title}\n\n{body}\n" if not body.startswith("#") else body + "\n"),
        encoding="utf-8",
    )
    trash_ghost = _safe_vault_path(cfg.vault_path, Path(".trash") / f"{rel_slug}.md")
    if trash_ghost.exists():
        with contextlib.suppress(OSError):
            trash_ghost.unlink()
    clear_suppression(cfg, slug=rel_slug, frontmatter=fm, content=body, page_type=resolved_type)
    stats = sync_single_file(cfg, dest, embed=embed, force=True)
    return {
        "slug": rel_slug,
        "title": title,
        "path": str(dest),
        "media_path": saved_media_path,
        "type": resolved_type,
        "previous_version_id": version_id,
        "indexed_pages": stats.indexed_pages,
        "embedded_chunks": stats.embedded_chunks,
        "embedded_images": stats.embedded_images,
        "loops_synced": stats.loops_synced,
    }


def _resolve_vault_md_path(cfg: BrainConfig, row: dict[str, Any]) -> Path:
    rel_path = row.get("source_path") or f"{row['slug']}.md"
    return _safe_vault_path(cfg.vault_path, rel_path)


def edit_page(
    cfg: BrainConfig,
    slug: str,
    old_text: str,
    new_text: str,
    *,
    replace_all: bool = False,
    reason: str = "edit",
    embed: bool = True,
) -> dict[str, Any]:
    if not old_text:
        raise ValueError("old_text must be non-empty.")
    row = resolve_page_row(cfg, slug, include_deleted=False)
    if not row:
        raise FileNotFoundError(f"Note not found: {slug}")
    if row["page_type"] == "media" and not str(row.get("source_path") or "").endswith(".md"):
        raise ValueError(f"Cannot text-edit standalone image asset: {row['slug']}")

    dest = _resolve_vault_md_path(cfg, row)
    if dest.exists():
        raw = dest.read_text(encoding="utf-8")
    else:
        fm = dict(row.get("frontmatter") or {})
        raw = serialize_markdown(fm, row.get("content") or "")

    count = raw.count(old_text)
    if count == 0:
        raise ValueError(
            f"Text to replace was not found in '{row['title']}'. Read the note first to verify exact wording."
        )
    if count > 1 and not replace_all:
        raise ValueError(
            f"Text matched {count} places in '{row['title']}'. "
            "Include a little more surrounding text or set replace_all=True."
        )

    version_id = snapshot_page_version(
        cfg,
        slug=row["slug"],
        title=row["title"],
        page_type=row["page_type"],
        raw_markdown=raw,
        reason=reason,
    )
    updated = raw.replace(old_text, new_text) if replace_all else raw.replace(old_text, new_text, 1)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(updated, encoding="utf-8")
    stats = sync_single_file(cfg, dest, embed=embed, force=True)
    return {
        "slug": row["slug"],
        "title": row["title"],
        "path": str(dest),
        "replacements": count if replace_all else 1,
        "previous_version_id": version_id,
        "indexed_pages": stats.indexed_pages,
        "loops_synced": stats.loops_synced,
    }


def append_page(
    cfg: BrainConfig,
    slug: str,
    text: str,
    *,
    section: str = "",
    timestamp: bool = False,
    reason: str = "append",
    embed: bool = True,
) -> dict[str, Any]:
    if not text.strip():
        raise ValueError("text must be non-empty.")
    row = resolve_page_row(cfg, slug, include_deleted=False)
    if not row:
        raise FileNotFoundError(f"Note not found: {slug}")
    if row["page_type"] == "media" and not str(row.get("source_path") or "").endswith(".md"):
        raise ValueError(f"Cannot append text to standalone image asset: {row['slug']}")

    dest = _resolve_vault_md_path(cfg, row)
    if dest.exists():
        raw = dest.read_text(encoding="utf-8")
    else:
        fm = dict(row.get("frontmatter") or {})
        raw = serialize_markdown(fm, row.get("content") or "")

    version_id = snapshot_page_version(
        cfg,
        slug=row["slug"],
        title=row["title"],
        page_type=row["page_type"],
        raw_markdown=raw,
        reason=reason,
    )

    addition = text.strip()
    if timestamp:
        ts = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
        addition = f"[{ts}] {addition}"

    fm, body = parse_markdown(raw)
    sec_name = section.strip().lstrip("#").strip()
    if sec_name:
        lines = body.splitlines()
        target_idx = -1
        for i, line in enumerate(lines):
            if line.strip().lower() == f"## {sec_name.lower()}":
                target_idx = i
                break
        if target_idx >= 0:
            insert_at = len(lines)
            for j in range(target_idx + 1, len(lines)):
                if lines[j].startswith("## "):
                    insert_at = j
                    break
            while insert_at > target_idx + 1 and not lines[insert_at - 1].strip():
                insert_at -= 1
            new_lines = [*lines[:insert_at], addition, "", *lines[insert_at:]]
            new_body = "\n".join(new_lines).rstrip() + "\n"
        else:
            new_body = f"{body.rstrip()}\n\n## {sec_name}\n\n{addition}\n"
    else:
        new_body = f"{body.rstrip()}\n\n{addition}\n"

    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(serialize_markdown(fm, new_body), encoding="utf-8")
    stats = sync_single_file(cfg, dest, embed=embed, force=True)
    return {
        "slug": row["slug"],
        "title": row["title"],
        "path": str(dest),
        "section": sec_name or None,
        "previous_version_id": version_id,
        "indexed_pages": stats.indexed_pages,
        "loops_synced": stats.loops_synced,
    }


def forget_page(
    cfg: BrainConfig,
    slug: str,
    *,
    reason: str = "archived",
    record_suppression: bool = True,
) -> dict[str, Any]:
    row = resolve_page_row(cfg, slug, include_deleted=False)
    if not row:
        raise FileNotFoundError(f"Note not found: {slug}")

    rel_path = row.get("source_path") or f"{row['slug']}.md"
    src = _safe_vault_path(cfg.vault_path, rel_path)
    trash_path = _safe_vault_path(cfg.vault_path, Path(".trash") / rel_path)

    version_id: int | None = None
    merged_fm: dict[str, Any] = dict(row.get("frontmatter") or {})
    file_body = row.get("content") or ""
    if src.exists() and src.suffix.lower() == ".md":
        raw = src.read_text(encoding="utf-8", errors="replace")
        try:
            parsed_fm, parsed_body = parse_markdown(raw)
            merged_fm.update(parsed_fm)
            file_body = parsed_body or file_body
        except Exception as exc:
            logger.debug("Ignoring markdown parse error while forgetting %s: %s", row["slug"], exc)
        version_id = snapshot_page_version(
            cfg,
            slug=row["slug"],
            title=row["title"],
            page_type=row["page_type"],
            raw_markdown=raw,
            reason=f"forget:{reason}",
        )
    elif row.get("content"):
        raw = serialize_markdown(dict(row.get("frontmatter") or {}), row.get("content") or "")
        version_id = snapshot_page_version(
            cfg,
            slug=row["slug"],
            title=row["title"],
            page_type=row["page_type"],
            raw_markdown=raw,
            reason=f"forget:{reason}",
        )

    if src.exists():
        trash_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(src), str(trash_path))

    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE pages SET deleted_at = NOW() WHERE slug = %s", (row["slug"],))
            cur.execute(
                """
                UPDATE open_loops
                SET status = 'dismiss', closed_at = COALESCE(closed_at, NOW()), updated_at = NOW()
                WHERE source_slug = %s AND status = 'open'
                """,
                (row["slug"],),
            )
        conn.commit()

    if record_suppression:
        _record_suppression(
            cfg,
            slug=row["slug"],
            page_type=str(row.get("page_type") or ""),
            frontmatter=merged_fm,
            content=file_body,
            reason=reason,
        )

    return {
        "slug": row["slug"],
        "title": row["title"],
        "status": "forgotten",
        "trash_path": str(trash_path) if trash_path.exists() else None,
        "version_id": version_id,
        "restorable": True,
        "suppressed_reingest": bool(record_suppression),
    }


def restore_page(cfg: BrainConfig, slug: str, *, embed: bool = True) -> dict[str, Any]:
    row = resolve_page_row(cfg, slug, include_deleted=True)
    if not row:
        raise FileNotFoundError(f"No note (active or archived) matches: {slug}")

    rel_path = row.get("source_path") or f"{row['slug']}.md"
    dest = _safe_vault_path(cfg.vault_path, rel_path)
    trash_path = _safe_vault_path(cfg.vault_path, Path(".trash") / rel_path)
    restored_from = "active"

    if trash_path.exists():
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(trash_path), str(dest))
        restored_from = "archive"
    elif not dest.exists():
        with get_conn(cfg) as conn:
            ver = conn.execute(
                "SELECT raw_markdown FROM page_versions WHERE page_slug = %s ORDER BY id DESC LIMIT 1",
                (row["slug"],),
            ).fetchone()
        if not ver:
            raise FileNotFoundError(f"Cannot restore {row['slug']}: backup not found.")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(ver["raw_markdown"], encoding="utf-8")
        restored_from = "version_history"

    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE pages SET deleted_at = NULL, updated_at = NOW() WHERE slug = %s", (row["slug"],))
            cur.execute(
                """
                DELETE FROM page_versions
                WHERE page_slug = %s
                  AND (reason LIKE 'forget:%%' OR reason = 'undo_create')
                """,
                (row["slug"],),
            )
        conn.commit()

    restored_fm = dict(row.get("frontmatter") or {})
    restored_body = row.get("content") or ""
    if dest.exists():
        try:
            pfm, pbody = parse_markdown(dest.read_text(encoding="utf-8", errors="replace"))
            restored_fm.update(pfm)
            restored_body = pbody or restored_body
        except Exception as exc:
            logger.debug("Ignoring markdown parse error while restoring %s: %s", row["slug"], exc)
    clear_suppression(
        cfg,
        slug=row["slug"],
        frontmatter=restored_fm,
        content=restored_body,
        page_type=str(row.get("page_type") or ""),
    )

    stats = sync_single_file(cfg, dest, embed=embed, force=True)
    return {
        "slug": row["slug"],
        "title": row["title"],
        "status": "restored",
        "restored_from": restored_from,
        "path": str(dest),
        "indexed_pages": stats.indexed_pages,
    }


def clean_vault(cfg: BrainConfig, *, reason: str = "clean_brain") -> dict[str, Any]:
    """Safely archive all active notes and open follow-ups to .trash (reversible via restore)."""
    with get_conn(cfg) as conn:
        rows = conn.execute(
            "SELECT slug, title FROM pages WHERE deleted_at IS NULL ORDER BY slug"
        ).fetchall()

    archived_titles: list[str] = []
    archived_slugs: list[str] = []
    for row in rows:
        slug = str(row["slug"])
        forget_page(cfg, slug, reason=reason, record_suppression=False)
        archived_slugs.append(slug)
        if len(archived_titles) < 10:
            archived_titles.append(str(row["title"] or slug))

    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE open_loops
                SET status = 'dismiss', closed_at = COALESCE(closed_at, NOW()), updated_at = NOW()
                WHERE status = 'open'
                """
            )
            dismissed_loops = int(cur.rowcount or 0)
        conn.commit()

    if not archived_slugs and dismissed_loops == 0:
        return {
            "status": "already_clean",
            "archived_count": 0,
            "dismissed_loops": 0,
            "titles": [],
            "restorable": True,
        }

    return {
        "status": "cleaned",
        "archived_count": len(archived_slugs),
        "dismissed_loops": dismissed_loops,
        "titles": archived_titles,
        "restorable": True,
    }


def page_history(
    cfg: BrainConfig,
    slug: str,
    *,
    action: str = "list",
    version_id: int = 0,
    limit: int = 15,
    embed: bool = True,
) -> dict[str, Any]:
    row = resolve_page_row(cfg, slug, include_deleted=True)
    resolved_slug = row["slug"] if row else slug.removesuffix(".md").strip("/")
    act = action.strip().lower()

    with get_conn(cfg) as conn:
        if act == "list":
            rows = conn.execute(
                """
                SELECT id, page_slug, title, page_type, reason,
                       LENGTH(raw_markdown) AS chars, created_at
                FROM page_versions
                WHERE page_slug = %s
                ORDER BY id DESC
                LIMIT %s
                """,
                (resolved_slug, max(1, min(limit, 50))),
            ).fetchall()
            return {"slug": resolved_slug, "versions": [dict(r) for r in rows]}

        if not version_id:
            raise ValueError("version_id is required for action='view' or 'revert'.")

        ver = conn.execute(
            """
            SELECT id, page_slug, title, page_type, raw_markdown, reason, created_at
            FROM page_versions
            WHERE id = %s AND page_slug = %s
            """,
            (version_id, resolved_slug),
        ).fetchone()
        if not ver:
            raise FileNotFoundError(f"Version {version_id} not found for {resolved_slug}")

        if act == "view":
            return dict(ver)

        if act == "revert":
            rel_path = (row.get("source_path") if row else None) or f"{resolved_slug}.md"
            dest = _safe_vault_path(cfg.vault_path, rel_path)
            if dest.exists():
                cur_raw = dest.read_text(encoding="utf-8", errors="replace")
                snapshot_page_version(
                    cfg,
                    slug=resolved_slug,
                    title=row["title"] if row else ver["title"],
                    page_type=row["page_type"] if row else ver["page_type"],
                    raw_markdown=cur_raw,
                    reason=f"pre-revert-to-{version_id}",
                )
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(ver["raw_markdown"], encoding="utf-8")
            trash_ghost = _safe_vault_path(cfg.vault_path, Path(".trash") / rel_path)
            if trash_ghost.exists():
                with contextlib.suppress(OSError):
                    trash_ghost.unlink()
            try:
                rev_fm, rev_body = parse_markdown(ver["raw_markdown"])
            except Exception:
                rev_fm, rev_body = {}, ""
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE pages SET deleted_at = NULL WHERE slug = %s",
                    (resolved_slug,),
                )
                cur.execute(
                    "DELETE FROM page_versions WHERE id = %s",
                    (ver["id"],),
                )
            conn.commit()
            clear_suppression(
                cfg,
                slug=resolved_slug,
                frontmatter=rev_fm,
                content=rev_body,
                page_type=str((row["page_type"] if row else ver["page_type"]) or ""),
            )
            stats = sync_single_file(cfg, dest, embed=embed, force=True)
            return {
                "slug": resolved_slug,
                "status": "reverted",
                "reverted_to_version": version_id,
                "path": str(dest),
                "indexed_pages": stats.indexed_pages,
            }

    raise ValueError(f"Unknown history action '{action}'. Use: list, view, revert.")


def add_link(
    cfg: BrainConfig,
    source_slug: str,
    target_slug: str,
    relation: str = "related_to",
    evidence: str = "manual",
) -> dict[str, Any]:
    """Create a typed relationship between two items and persist it to the source Markdown note on disk."""
    src_row = resolve_page_row(cfg, source_slug, include_deleted=False)
    dst_row = resolve_page_row(cfg, target_slug, include_deleted=False)
    s_slug = src_row["slug"] if src_row else source_slug.removesuffix(".md").strip("/")
    t_slug = dst_row["slug"] if dst_row else target_slug.removesuffix(".md").strip("/")
    t_label = dst_row["title"] if dst_row else t_slug
    persisted_to_vault = False

    if src_row and src_row["page_type"] != "media":
        dest = _resolve_vault_md_path(cfg, src_row)
        if dest.exists():
            raw = dest.read_text(encoding="utf-8")
            fm, body = parse_markdown(raw)
            schema = load_schema(cfg.schema_path)
            tdef = schema.types.get(src_row["page_type"])
            matched_fm_key = None
            if tdef:
                for fm_k, rel_name in tdef.frontmatter_links.items():
                    if rel_name == relation:
                        matched_fm_key = fm_k
                        break
            changed = False
            if matched_fm_key:
                cur_val = fm.get(matched_fm_key)
                if not cur_val:
                    fm[matched_fm_key] = t_label
                    changed = True
                elif isinstance(cur_val, list):
                    if t_label not in cur_val and t_slug not in cur_val:
                        fm[matched_fm_key] = [*cur_val, t_label]
                        changed = True
                elif str(cur_val).strip().lower() not in {t_label.lower(), t_slug.lower()}:
                    fm[matched_fm_key] = [str(cur_val), t_label]
                    changed = True
            else:
                link_line = f"- **{relation}:** [[{t_slug}]]"
                if f"[[{t_slug}]]" not in body and f"[[{t_label}]]" not in body:
                    if "## Connections" in body:
                        body = body.replace("## Connections", f"## Connections\n{link_line}", 1)
                    else:
                        body = f"{body.rstrip()}\n\n## Connections\n\n{link_line}\n"
                    changed = True

            if changed:
                snapshot_page_version(
                    cfg,
                    slug=s_slug,
                    title=src_row["title"],
                    page_type=src_row["page_type"],
                    raw_markdown=raw,
                    reason=f"link:{relation}",
                )
                dest.write_text(serialize_markdown(fm, body), encoding="utf-8")
                sync_single_file(cfg, dest, embed=False, force=True)
                persisted_to_vault = True

    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO edges (source_slug, target_slug, relation, evidence, origin)
                VALUES (%s, %s, %s, %s, 'manual')
                ON CONFLICT (source_slug, target_slug, relation) DO UPDATE SET
                    evidence = EXCLUDED.evidence,
                    origin = 'manual'
                """,
                (s_slug, t_slug, relation, evidence),
            )
        conn.commit()
    return {
        "source": s_slug,
        "target": t_slug,
        "relation": relation,
        "saved_in_note": persisted_to_vault,
    }


def get_graph(
    cfg: BrainConfig,
    slug: str,
    *,
    direction: str = "both",
    depth: int = 2,
    relation: str = "",
    limit: int = 40,
) -> dict[str, Any]:
    """Inspect backlinks, outgoing links, and multi-hop graph neighborhood for any entity."""
    row = resolve_page_row(cfg, slug, include_deleted=False)
    root_slug = row["slug"] if row else slug.removesuffix(".md").strip("/")
    max_depth = max(1, min(depth, 3))
    max_limit = max(1, min(limit, 100))
    rel_filter = relation.strip()
    dir_mode = direction.strip().lower()
    if dir_mode not in {"both", "in", "out"}:
        dir_mode = "both"

    with get_conn(cfg) as conn:
        page_rows = conn.execute(
            "SELECT slug, title, page_type FROM pages WHERE deleted_at IS NULL"
        ).fetchall()
        meta = {r["slug"]: {"title": r["title"], "type": r["page_type"]} for r in page_rows}

        def fetch_edges(s: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
            out_list: list[dict[str, Any]] = []
            in_list: list[dict[str, Any]] = []
            if dir_mode in {"both", "out"}:
                sql = "SELECT source_slug, target_slug, relation, evidence, origin FROM edges WHERE source_slug = %s"
                args: list[Any] = [s]
                if rel_filter:
                    sql += " AND relation = %s"
                    args.append(rel_filter)
                sql += " LIMIT %s"
                args.append(max_limit)
                for e in conn.execute(sql, args).fetchall():
                    t_meta = meta.get(e["target_slug"], {})
                    out_list.append(
                        {
                            "slug": e["target_slug"],
                            "title": t_meta.get("title"),
                            "type": t_meta.get("type"),
                            "relation": e["relation"],
                            "evidence": e["evidence"],
                        }
                    )
            if dir_mode in {"both", "in"}:
                sql = "SELECT source_slug, target_slug, relation, evidence, origin FROM edges WHERE target_slug = %s"
                args = [s]
                if rel_filter:
                    sql += " AND relation = %s"
                    args.append(rel_filter)
                sql += " LIMIT %s"
                args.append(max_limit)
                for e in conn.execute(sql, args).fetchall():
                    s_meta = meta.get(e["source_slug"], {})
                    in_list.append(
                        {
                            "slug": e["source_slug"],
                            "title": s_meta.get("title"),
                            "type": s_meta.get("type"),
                            "relation": e["relation"],
                            "evidence": e["evidence"],
                        }
                    )
            return out_list, in_list

        direct_out, direct_in = fetch_edges(root_slug)
        neighborhood: list[dict[str, Any]] = []
        if max_depth > 1:
            visited: set[str] = {root_slug}
            queue: deque[tuple[str, int, list[str]]] = deque()
            for item in direct_out:
                if item["slug"] not in visited:
                    visited.add(item["slug"])
                    queue.append((item["slug"], 1, [root_slug, f"--[{item['relation']}]--> {item['slug']}"]))
            for item in direct_in:
                if item["slug"] not in visited:
                    visited.add(item["slug"])
                    queue.append((item["slug"], 1, [root_slug, f"<--[{item['relation']}]-- {item['slug']}"]))

            while queue and len(neighborhood) < max_limit:
                cur_slug, hop, path = queue.popleft()
                if hop >= 2:
                    m = meta.get(cur_slug, {})
                    neighborhood.append(
                        {
                            "slug": cur_slug,
                            "title": m.get("title"),
                            "type": m.get("type"),
                            "hops": hop,
                            "path": path,
                        }
                    )
                if hop < max_depth:
                    n_out, n_in = fetch_edges(cur_slug)
                    for nxt in n_out:
                        if nxt["slug"] not in visited:
                            visited.add(nxt["slug"])
                            queue.append(
                                (nxt["slug"], hop + 1, [*path, f"--[{nxt['relation']}]--> {nxt['slug']}"])
                            )
                    for nxt in n_in:
                        if nxt["slug"] not in visited:
                            visited.add(nxt["slug"])
                            queue.append(
                                (nxt["slug"], hop + 1, [*path, f"<--[{nxt['relation']}]-- {nxt['slug']}"])
                            )

    return {
        "root": {
            "slug": root_slug,
            "title": row["title"] if row else meta.get(root_slug, {}).get("title"),
            "type": row["page_type"] if row else meta.get(root_slug, {}).get("type"),
            "exists": bool(row),
        },
        "outgoing": direct_out,
        "backlinks": direct_in,
        "multi_hop": neighborhood,
    }


def _resolve_loop_vault_target(cfg: BrainConfig, source_slug: str) -> tuple[str, Path]:
    target_slug = source_slug.strip() or "notes/follow-ups"
    row = resolve_page_row(cfg, target_slug, include_deleted=False)
    if row:
        return str(row["slug"]), _resolve_vault_md_path(cfg, row)
    resolved_slug = target_slug.removesuffix(".md").strip("/")
    if "/" not in resolved_slug:
        resolved_slug = f"notes/{slugify(resolved_slug)}"
    return resolved_slug, _safe_vault_path(cfg.vault_path, f"{resolved_slug}.md")


def _sync_loop_checkbox_in_vault(
    cfg: BrainConfig,
    source_slug: str,
    loop_title: str,
    *,
    checked: bool | None = None,
    ensure_present: bool = False,
    remove: bool = False,
) -> str:
    """Keep vault Markdown checkboxes in sync with open_loops changes."""
    resolved_slug, dest = _resolve_loop_vault_target(cfg, source_slug)

    if not dest.exists():
        if not ensure_present or remove:
            return resolved_slug
        dest.parent.mkdir(parents=True, exist_ok=True)
        mark = "x" if checked else " "
        fm = {"type": "note", "title": "Follow-Ups & Commitments"}
        body = f"# Follow-Ups & Commitments\n\n## Action Items\n\n- [{mark}] {loop_title}\n"
        dest.write_text(serialize_markdown(fm, body), encoding="utf-8")
        sync_single_file(cfg, dest, embed=False, force=True)
        return resolved_slug

    raw = dest.read_text(encoding="utf-8")
    fm, body = parse_markdown(raw)
    lines = body.splitlines()
    changed = False
    mark_char = "x" if checked else " "
    target_lower = loop_title.strip().lower()

    for i, line in enumerate(lines):
        m = re.match(r"^(\s*[-*]\s+\[)[ xX](\]\s+)(.+?)\s*$", line)
        if m and m.group(3).strip().lower() == target_lower:
            changed = True
            if remove:
                lines.pop(i)
            elif checked is not None:
                lines[i] = f"{m.group(1)}{mark_char}{m.group(2)}{m.group(3).strip()}"
            break

    if not changed and ensure_present and not remove:
        newline = f"- [{mark_char}] {loop_title.strip()}"
        sec_idx = next(
            (i for i, ln in enumerate(lines) if ln.strip().lower() in {"## action items", "## follow-ups"}),
            -1,
        )
        if sec_idx >= 0:
            lines.insert(sec_idx + 1, newline)
        else:
            lines.extend(["", "## Action Items", "", newline])
        changed = True

    if changed:
        new_raw = serialize_markdown(fm, "\n".join(lines).rstrip() + "\n")
        if new_raw != raw:
            dest.write_text(new_raw, encoding="utf-8")
            sync_single_file(cfg, dest, embed=False, force=True)

    return resolved_slug


def _list_loops(
    cfg: BrainConfig,
    *,
    status: str,
    owner: str,
    counterparty: str,
    source_slug: str,
    limit: int,
) -> dict[str, Any]:
    with get_conn(cfg) as conn:
        filters: list[str] = [
            "NOT EXISTS (SELECT 1 FROM pages p WHERE p.slug = open_loops.source_slug AND p.deleted_at IS NOT NULL)"
        ]
        params: list[Any] = []
        st = status.strip().lower()
        if st and st != "all":
            filters.append("status = %s")
            params.append(st)
        if owner.strip():
            filters.append("LOWER(owner) = LOWER(%s)")
            params.append(owner.strip())
        if counterparty.strip():
            filters.append("counterparty ILIKE %s ESCAPE '\\'")
            params.append(f"%{_escape_like(counterparty.strip())}%")
        if source_slug.strip():
            filters.append("source_slug = %s")
            params.append(source_slug.strip())
        where_clause = (
            psql.SQL("WHERE ") + psql.SQL(" AND ").join(psql.SQL(f) for f in filters)
            if filters
            else psql.SQL("")
        )
        rows = conn.execute(
            psql.SQL(
                """
                SELECT id, title, owner, counterparty, status, due_date,
                       source_slug, evidence, created_at, updated_at, closed_at
                FROM open_loops
                {where}
                ORDER BY
                    CASE WHEN due_date != '' THEN 0 ELSE 1 END,
                    due_date ASC,
                    updated_at DESC
                LIMIT %s
                """
            ).format(where=where_clause),
            [*params, max(1, min(limit, 100))],
        ).fetchall()
        return {"count": len(rows), "loops": [dict(r) for r in rows]}


def _fill_existing_loop_metadata(
    conn: Any, existing: dict[str, Any], counterparty: str, due_date: str
) -> dict[str, Any]:
    new_cp = counterparty.strip()
    new_due = due_date.strip()
    if (new_cp and not existing.get("counterparty")) or (new_due and not existing.get("due_date")):
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE open_loops
                SET counterparty = CASE WHEN counterparty = '' AND %s != '' THEN %s ELSE counterparty END,
                    due_date = CASE WHEN due_date = '' AND %s != '' THEN %s ELSE due_date END,
                    updated_at = NOW()
                WHERE id = %s
                RETURNING id, title, owner, counterparty, status, due_date, source_slug
                """,
                (new_cp, new_cp, new_due, new_due, existing["id"]),
            )
            updated = dict(cur.fetchone())
        conn.commit()
        return updated
    return dict(existing)


def _serialize_ts(ts: Any) -> Any:
    return ts.isoformat() if isinstance(ts, datetime) else ts


def _add_loop(
    cfg: BrainConfig,
    *,
    owner: str,
    counterparty: str,
    title: str,
    due_date: str,
    source_slug: str,
) -> dict[str, Any]:
    clean_title = title.strip()
    if not clean_title:
        raise ValueError("title is required to add an open follow-up.")
    with get_conn(cfg) as conn:
        open_rows = conn.execute(
            """
            SELECT id, title, owner, counterparty, status, due_date, source_slug
            FROM open_loops
            WHERE status = 'open'
              AND NOT EXISTS (SELECT 1 FROM pages p WHERE p.slug = open_loops.source_slug AND p.deleted_at IS NOT NULL)
            ORDER BY updated_at DESC
            """
        ).fetchall()
        existing = next((r for r in open_rows if loops_match_fuzzy(str(r["title"]), clean_title)), None)
        if existing:
            return {
                "status": "already_open",
                "loop": _fill_existing_loop_metadata(conn, dict(existing), counterparty, due_date),
            }

    # Check pre-existing open_loops row BEFORE _sync_loop_checkbox_in_vault runs sync_single_file,
    # otherwise sync_single_file inserts the newly written checkbox first and makes prev_existed always True.
    candidate_src, _ = _resolve_loop_vault_target(cfg, source_slug)
    with get_conn(cfg) as conn:
        prev_row = conn.execute(
            "SELECT id, status, closed_at FROM open_loops WHERE source_slug = %s AND LOWER(title) = LOWER(%s)",
            (candidate_src, clean_title),
        ).fetchone()

    resolved_src = _sync_loop_checkbox_in_vault(
        cfg,
        source_slug,
        clean_title,
        checked=False,
        ensure_present=True,
    )
    if resolved_src != candidate_src:
        with get_conn(cfg) as conn:
            alt_prev = conn.execute(
                "SELECT id, status, closed_at FROM open_loops WHERE source_slug = %s AND LOWER(title) = LOWER(%s)",
                (resolved_src, clean_title),
            ).fetchone()
            if alt_prev is not None:
                prev_row = alt_prev

    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO open_loops (title, owner, counterparty, status, due_date, source_slug, evidence, updated_at)
                VALUES (%s, %s, %s, 'open', %s, %s, 'vault-checkbox', NOW())
                ON CONFLICT (source_slug, title) DO UPDATE SET
                    owner = EXCLUDED.owner,
                    counterparty = CASE
                        WHEN EXCLUDED.counterparty != '' THEN EXCLUDED.counterparty
                        ELSE open_loops.counterparty
                    END,
                    due_date = CASE WHEN EXCLUDED.due_date != '' THEN EXCLUDED.due_date ELSE open_loops.due_date END,
                    status = 'open',
                    closed_at = NULL,
                    updated_at = NOW()
                RETURNING id, title, owner, counterparty, status, due_date, source_slug
                """,
                (
                    clean_title,
                    owner.strip() or "me",
                    counterparty.strip(),
                    due_date.strip(),
                    resolved_src,
                ),
            )
            inserted_row = cur.fetchone()
            if inserted_row is None:
                raise RuntimeError("Failed to upsert open loop")
            row = dict(inserted_row)
        conn.commit()
    _record_loop_undo(
        cfg,
        {
            "action": "loop_add",
            "items": [
                {
                    "id": row["id"],
                    "title": row["title"],
                    "source_slug": row.get("source_slug") or "",
                    "prev_existed": prev_row is not None,
                    "prev_status": (prev_row["status"] if prev_row else None),
                    "prev_closed_at": _serialize_ts(prev_row.get("closed_at")) if prev_row else None,
                }
            ],
        },
    )
    return {"status": "added", "loop": row}


def _find_target_loops(conn: Any, *, loop_id: int, title: str, new_status: str) -> list[dict[str, Any]]:
    if loop_id:
        row = conn.execute(
            "SELECT id, title, source_slug, status, closed_at FROM open_loops WHERE id = %s", (loop_id,)
        ).fetchone()
        return [dict(row)] if row else []
    q_title = title.strip()
    if not q_title:
        return []
    target_rows: list[dict[str, Any]] = []
    if new_status in {"done", "dismiss"}:
        open_candidates = conn.execute(
            "SELECT id, title, source_slug, status, closed_at "
            "FROM open_loops WHERE status = 'open' ORDER BY updated_at DESC"
        ).fetchall()
        target_rows = [
            dict(r)
            for r in open_candidates
            if q_title.lower() in str(r["title"]).lower() or loops_match_fuzzy(str(r["title"]), q_title)
        ]
    if target_rows:
        return target_rows
    row = conn.execute(
        """
        SELECT id, title, source_slug, status, closed_at FROM open_loops
        WHERE title ILIKE %s ESCAPE '\\'
        ORDER BY (status = 'open') DESC, updated_at DESC
        LIMIT 1
        """,
        (f"%{_escape_like(q_title)}%",),
    ).fetchone()
    return [dict(row)] if row else []


def _find_bulk_target_loops(
    conn: Any,
    *,
    older_than_days: int = 0,
    loop_ids: list[int] | None = None,
    owner: str = "",
    counterparty: str = "",
    source_slug: str = "",
) -> list[dict[str, Any]]:
    clauses = [
        "ol.status = 'open'",
        "NOT EXISTS (SELECT 1 FROM pages p WHERE p.slug = ol.source_slug AND p.deleted_at IS NOT NULL)",
    ]
    params: list[Any] = []
    clean_ids = [int(x) for x in (loop_ids or []) if isinstance(x, (int, str)) and str(x).strip().isdigit() and int(x) > 0]
    if clean_ids:
        clauses.append("ol.id = ANY(%s)")
        params.append(clean_ids)
    if older_than_days > 0:
        clauses.append("ol.created_at <= NOW() - (%s * INTERVAL '1 day')")
        params.append(int(older_than_days))
    if owner.strip():
        clauses.append("LOWER(ol.owner) = LOWER(%s)")
        params.append(owner.strip())
    if counterparty.strip():
        clauses.append("ol.counterparty ILIKE %s ESCAPE '\\'")
        params.append(f"%{_escape_like(counterparty.strip())}%")
    if source_slug.strip():
        clauses.append("ol.source_slug = %s")
        params.append(source_slug.strip())
    sql = (
        "SELECT ol.id, ol.title, ol.source_slug, ol.status, ol.closed_at "
        f"FROM open_loops ol WHERE {' AND '.join(clauses)} ORDER BY ol.updated_at DESC"
    )
    rows = conn.execute(sql, tuple(params)).fetchall()
    return [dict(r) for r in rows]


def _transition_loops(
    cfg: BrainConfig,
    *,
    act: str,
    loop_id: int,
    title: str,
    scope: str = "",
    older_than_days: int = 0,
    loop_ids: list[int] | None = None,
    owner: str = "",
    counterparty: str = "",
    source_slug: str = "",
) -> dict[str, Any]:
    norm_scope = scope.strip().lower()
    is_bulk = act in {"dismiss_all", "done_all"} or norm_scope in {"all", "stale"} or older_than_days > 0 or bool(loop_ids)
    base_act = "dismiss" if act == "dismiss_all" else ("done" if act == "done_all" else act)
    new_status = "open" if base_act == "reopen" else base_act
    eff_days = int(older_than_days) if int(older_than_days or 0) > 0 else (30 if norm_scope == "stale" else 0)

    with get_conn(cfg) as conn:
        if is_bulk:
            target_rows = _find_bulk_target_loops(
                conn,
                older_than_days=eff_days,
                loop_ids=loop_ids,
                owner=owner,
                counterparty=counterparty,
                source_slug=source_slug,
            )
            if not target_rows:
                return {
                    "status": new_status,
                    "updated_count": 0,
                    "bulk": True,
                    "message": "No matching open follow-ups found.",
                }
        else:
            target_rows = _find_target_loops(conn, loop_id=loop_id, title=title, new_status=new_status)
            if not target_rows:
                raise FileNotFoundError("Matching follow-up not found. Pass loop_id or a matching title.")

    for trow in target_rows:
        if trow.get("source_slug"):
            _sync_loop_checkbox_in_vault(
                cfg,
                str(trow["source_slug"]),
                str(trow["title"]),
                checked=(new_status in {"done", "dismiss"}),
                ensure_present=False,
            )

    updated_rows: list[dict[str, Any]] = []
    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            for trow in target_rows:
                if new_status == "open":
                    cur.execute(
                        "UPDATE open_loops SET status = 'open', closed_at = NULL, updated_at = NOW() "
                        "WHERE id = %s RETURNING *",
                        (trow["id"],),
                    )
                else:
                    cur.execute(
                        "UPDATE open_loops SET status = %s, closed_at = NOW(), updated_at = NOW() "
                        "WHERE id = %s RETURNING *",
                        (new_status, trow["id"]),
                    )
                updated_row = cur.fetchone()
                if updated_row is not None:
                    updated_rows.append(dict(updated_row))
        conn.commit()
    _record_loop_undo(
        cfg,
        {
            "action": f"loop_{base_act}",
            "items": [
                {
                    "id": trow["id"],
                    "title": trow["title"],
                    "source_slug": trow.get("source_slug") or "",
                    "prev_status": trow.get("status") or "open",
                    "prev_closed_at": _serialize_ts(trow.get("closed_at")),
                }
                for trow in target_rows
            ],
        },
    )
    out: dict[str, Any] = {
        "status": new_status,
        "updated_count": len(updated_rows),
        "bulk": is_bulk,
    }
    if updated_rows:
        out["loop"] = updated_rows[0]
    return out


def manage_loops(
    cfg: BrainConfig,
    *,
    action: str = "list",
    status: str = "open",
    owner: str = "",
    counterparty: str = "",
    title: str = "",
    due_date: str = "",
    source_slug: str = "",
    loop_id: int = 0,
    limit: int = 30,
    scope: str = "",
    older_than_days: int = 0,
    loop_ids: list[int] | None = None,
) -> dict[str, Any]:
    act = action.strip().lower()
    if act == "list":
        return _list_loops(
            cfg,
            status=status,
            owner=owner,
            counterparty=counterparty,
            source_slug=source_slug,
            limit=limit,
        )
    if act == "add":
        return _add_loop(
            cfg,
            owner=owner,
            counterparty=counterparty,
            title=title,
            due_date=due_date,
            source_slug=source_slug,
        )
    if act in {"done", "dismiss", "reopen", "dismiss_all", "done_all"}:
        return _transition_loops(
            cfg,
            act=act,
            loop_id=loop_id,
            title=title,
            scope=scope,
            older_than_days=older_than_days,
            loop_ids=loop_ids,
            owner=owner,
            counterparty=counterparty,
            source_slug=source_slug,
        )
    raise ValueError(
        f"Unknown loops action '{action}'. Use: list, add, done, dismiss, reopen, dismiss_all, done_all."
    )


_LOOP_UNDO_CURSOR = "last_loop_undo"


def _as_utc(ts: Any) -> datetime | None:
    if not isinstance(ts, datetime):
        return None
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)


def _record_loop_undo(cfg: BrainConfig, payload: dict[str, Any]) -> None:
    try:
        with get_conn(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT cursor_data FROM sync_cursors WHERE source_name = %s",
                    (_LOOP_UNDO_CURSOR,),
                )
                row = cur.fetchone()
                stack: list[dict[str, Any]] = []
                if row and isinstance(row.get("cursor_data"), dict):
                    existing = dict(row["cursor_data"])
                    if isinstance(existing.get("stack"), list):
                        stack = [dict(x) for x in existing["stack"] if isinstance(x, dict)]
                    elif existing.get("items"):
                        stack = [existing]
                entry = dict(payload)
                entry.setdefault("recorded_at", datetime.now(UTC).isoformat())
                stack.append(entry)
                stack = stack[-20:]
                cur.execute(
                    """
                    INSERT INTO sync_cursors (source_name, cursor_data, last_synced_at)
                    VALUES (%s, %s::jsonb, NOW())
                    ON CONFLICT (source_name) DO UPDATE SET
                        cursor_data = EXCLUDED.cursor_data,
                        last_synced_at = NOW()
                    """,
                    (_LOOP_UNDO_CURSOR, json.dumps({"stack": stack}, default=str)),
                )
            conn.commit()
    except Exception as exc:
        logger.debug("Loop undo cursor write failed: %s", exc)


def _get_last_loop_undo(cfg: BrainConfig) -> tuple[dict[str, Any], datetime] | None:
    try:
        with get_conn(cfg) as conn:
            row = conn.execute(
                "SELECT cursor_data, last_synced_at FROM sync_cursors WHERE source_name = %s",
                (_LOOP_UNDO_CURSOR,),
            ).fetchone()
            if not row or not row.get("cursor_data"):
                return None
            data = dict(row["cursor_data"])
            ts = _as_utc(row.get("last_synced_at"))
            if isinstance(data.get("stack"), list) and data["stack"]:
                top = dict(data["stack"][-1])
                if not top.get("items"):
                    return None
                rec = top.get("recorded_at")
                if isinstance(rec, str):
                    try:
                        parsed = datetime.fromisoformat(rec)
                        ts = _as_utc(parsed) or ts
                    except ValueError:
                        pass
                if ts is None:
                    return None
                return top, ts
            if not data.get("items"):
                return None
            if ts is None:
                return None
            return data, ts
    except Exception:
        return None


def _clear_loop_undo(cfg: BrainConfig) -> None:
    try:
        with get_conn(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT cursor_data FROM sync_cursors WHERE source_name = %s",
                    (_LOOP_UNDO_CURSOR,),
                )
                row = cur.fetchone()
                stack: list[dict[str, Any]] = []
                if row and isinstance(row.get("cursor_data"), dict):
                    existing = dict(row["cursor_data"])
                    if isinstance(existing.get("stack"), list):
                        stack = [dict(x) for x in existing["stack"] if isinstance(x, dict)]
                if len(stack) > 1:
                    stack.pop()
                    cur.execute(
                        """
                        UPDATE sync_cursors
                        SET cursor_data = %s::jsonb, last_synced_at = NOW()
                        WHERE source_name = %s
                        """,
                        (json.dumps({"stack": stack}, default=str), _LOOP_UNDO_CURSOR),
                    )
                else:
                    cur.execute("DELETE FROM sync_cursors WHERE source_name = %s", (_LOOP_UNDO_CURSOR,))
            conn.commit()
    except Exception as exc:
        logger.debug("Loop undo cursor clear failed: %s", exc)


def _revert_single_loop_item_db(cur: Any, act: str, item: dict[str, Any]) -> None:
    lid = item.get("id")
    if act == "loop_add" and not item.get("prev_existed"):
        cur.execute("DELETE FROM open_loops WHERE id = %s", (lid,))
        return
    prev_status = str(item.get("prev_status") or "open")
    prev_closed_at = item.get("prev_closed_at")
    cur.execute(
        """
        UPDATE open_loops
        SET status = %s,
            closed_at = CASE WHEN %s = 'open' THEN NULL ELSE COALESCE(%s::timestamptz, closed_at) END,
            updated_at = NOW()
        WHERE id = %s
        """,
        (prev_status, prev_status, prev_closed_at, lid),
    )


def _revert_single_loop_item_vault(cfg: BrainConfig, act: str, item: dict[str, Any]) -> None:
    src_slug = str(item.get("source_slug") or "")
    ltitle = str(item.get("title") or "")
    if not (src_slug and ltitle):
        return
    if act == "loop_add" and not item.get("prev_existed"):
        _sync_loop_checkbox_in_vault(cfg, src_slug, ltitle, ensure_present=False, remove=True)
        return
    prev_status = str(item.get("prev_status") or "open")
    _sync_loop_checkbox_in_vault(
        cfg,
        src_slug,
        ltitle,
        checked=(prev_status in {"done", "dismiss"}),
        ensure_present=False,
    )


def _undo_loop_entry(cfg: BrainConfig, loop_data: dict[str, Any]) -> dict[str, Any]:
    act = str(loop_data.get("action") or "loop_update")
    items = list(loop_data.get("items") or [])
    with get_conn(cfg) as conn:
        with conn.cursor() as cur:
            for item in items:
                _revert_single_loop_item_db(cur, act, item)
        conn.commit()
    for item in items:
        _revert_single_loop_item_vault(cfg, act, item)
    _clear_loop_undo(cfg)
    first_title = str((items[0] or {}).get("title") or "follow-up") if items else "follow-up"
    if len(items) > 1:
        if act == "loop_add":
            summary = f"Removed {len(items)} newly added follow-ups."
        elif str(items[0].get("prev_status") or "open") == "open":
            summary = f"Reopened {len(items)} follow-ups."
        else:
            summary = f"Restored {len(items)} follow-ups."
    elif act == "loop_add":
        summary = f"Removed newly added follow-up *{first_title}*."
    elif items and str(items[0].get("prev_status") or "open") == "open":
        summary = f"Reopened follow-up *{first_title}*."
    else:
        prev_st = str((items[0] or {}).get("prev_status") or "closed")
        summary = f"Restored follow-up *{first_title}* to {prev_st}."
    return {
        "status": "undone",
        "action_undone": act,
        "title": first_title,
        "updated_count": len(items),
        "summary": summary,
    }


def undo_last_change(cfg: BrainConfig, *, embed: bool = True) -> dict[str, Any]:
    """One-word undo: revert the most recent save, edit, append, archive, or follow-up update across the brain."""
    with get_conn(cfg) as conn:
        last_ver = conn.execute(
            """
            SELECT id, page_slug, title, page_type, reason, created_at
            FROM page_versions pv
            WHERE pv.created_at >= NOW() - INTERVAL '24 hours'
              AND pv.reason NOT LIKE 'pre-revert-to-%%'
              AND NOT (
                  (pv.reason LIKE 'forget:%%' OR pv.reason = 'undo_create')
                  AND EXISTS (
                      SELECT 1 FROM pages p
                      WHERE p.slug = pv.page_slug AND p.deleted_at IS NULL
                  )
              )
            ORDER BY pv.created_at DESC, pv.id DESC
            LIMIT 1
            """
        ).fetchone()
        last_saved = conn.execute(
            """
            SELECT slug, title, page_type, created_at
            FROM pages
            WHERE deleted_at IS NULL
              AND source_origin IN ('chat', 'vault', 'voice')
              AND created_at >= NOW() - INTERVAL '24 hours'
            ORDER BY created_at DESC
            LIMIT 1
            """
        ).fetchone()

    ver_ts = _as_utc(last_ver["created_at"]) if last_ver else None
    saved_ts = _as_utc(last_saved["created_at"]) if last_saved else None
    latest_note_ts = max((t for t in (ver_ts, saved_ts) if t is not None), default=None)

    loop_undo = _get_last_loop_undo(cfg)
    if loop_undo is not None:
        loop_data, loop_ts = loop_undo
        if latest_note_ts is None or loop_ts >= latest_note_ts:
            return _undo_loop_entry(cfg, loop_data)

    # Prefer a brand-new save if it happened strictly after the latest version snapshot
    if last_saved and (ver_ts is None or (saved_ts is not None and saved_ts > ver_ts)):
        slug = str(last_saved["slug"])
        title = str(last_saved["title"] or slug)
        forget_page(cfg, slug, reason="undo_create")
        return {
            "status": "undone",
            "action_undone": "save",
            "slug": slug,
            "title": title,
            "summary": f"Removed *{title}* (archived safely — run /undo again if you want it back).",
        }

    if not last_ver:
        return {
            "status": "nothing_to_undo",
            "summary": "There aren't any recent saves, edits, archives, or follow-up updates to undo.",
        }

    ver_id = int(last_ver["id"])
    slug = str(last_ver["page_slug"])
    title = str(last_ver["title"] or slug)
    reason = str(last_ver.get("reason") or "")

    # If the latest snapshot was an archive/forget (or undo of a create), restore the page
    if reason.startswith("forget:") or reason == "undo_create":
        restore_page(cfg, slug, embed=embed)
        return {
            "status": "undone",
            "action_undone": "archive",
            "slug": slug,
            "title": title,
            "version_id": ver_id,
            "summary": f"Restored *{title}* back to your brain.",
        }

    # Otherwise revert the note back to the pre-edit snapshot
    page_history(cfg, slug, action="revert", version_id=ver_id, embed=embed)
    return {
        "status": "undone",
        "action_undone": "edit",
        "slug": slug,
        "title": title,
        "version_id": ver_id,
        "summary": f"Undid the last edit to *{title}*.",
    }
