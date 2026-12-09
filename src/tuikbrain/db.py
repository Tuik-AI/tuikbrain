from __future__ import annotations

import atexit
import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
from pgvector.psycopg import register_vector
from psycopg.rows import dict_row

from tuikbrain.config import BrainConfig

logger = logging.getLogger(__name__)

SCHEMA_SQL = """
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS pages (
    id SERIAL PRIMARY KEY,
    slug TEXT UNIQUE NOT NULL,
    title TEXT NOT NULL,
    page_type TEXT NOT NULL DEFAULT 'note',
    source_path TEXT,
    source_origin TEXT NOT NULL DEFAULT 'vault',
    content TEXT NOT NULL DEFAULT '',
    media_path TEXT,
    media_mime TEXT,
    frontmatter JSONB NOT NULL DEFAULT '{{}}'::jsonb,
    content_hash TEXT NOT NULL,
    file_mtime_ns BIGINT,
    file_size BIGINT,
    search_tsv TSVECTOR,
    last_enriched_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE pages ADD COLUMN IF NOT EXISTS file_mtime_ns BIGINT;
ALTER TABLE pages ADD COLUMN IF NOT EXISTS file_size BIGINT;

CREATE OR REPLACE FUNCTION tuikbrain_pages_tsv_trigger() RETURNS trigger AS $$
BEGIN
  NEW.search_tsv :=
    setweight(to_tsvector('english', coalesce(NEW.title, '')), 'A') ||
    setweight(to_tsvector('english', replace(coalesce(NEW.slug, ''), '/', ' ')), 'B') ||
    setweight(to_tsvector('english', coalesce(NEW.content, '')), 'C') ||
    setweight(to_tsvector('english', coalesce(NEW.frontmatter::text, '')), 'D') ||
    setweight(to_tsvector('simple', coalesce(NEW.title, '')), 'A') ||
    setweight(to_tsvector('simple', replace(coalesce(NEW.slug, ''), '/', ' ')), 'B') ||
    setweight(to_tsvector('simple', coalesce(NEW.content, '')), 'C') ||
    setweight(to_tsvector('simple', coalesce(NEW.frontmatter::text, '')), 'D');
  RETURN NEW;
END
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_pages_tsv_update ON pages;
CREATE TRIGGER trg_pages_tsv_update
BEFORE INSERT OR UPDATE OF title, slug, content, frontmatter
ON pages FOR EACH ROW EXECUTE FUNCTION tuikbrain_pages_tsv_trigger();

CREATE TABLE IF NOT EXISTS chunks (
    id SERIAL PRIMARY KEY,
    page_id INTEGER NOT NULL REFERENCES pages(id) ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL,
    modality TEXT NOT NULL DEFAULT 'text',
    chunk_text TEXT NOT NULL DEFAULT '',
    media_path TEXT,
    embedding vector({dims}),
    embedding_model TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(page_id, chunk_index, modality)
);

CREATE TABLE IF NOT EXISTS edges (
    id SERIAL PRIMARY KEY,
    source_slug TEXT NOT NULL,
    target_slug TEXT NOT NULL,
    relation TEXT NOT NULL DEFAULT 'related_to',
    evidence TEXT NOT NULL DEFAULT '',
    origin TEXT NOT NULL DEFAULT 'auto',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(source_slug, target_slug, relation)
);

CREATE TABLE IF NOT EXISTS page_versions (
    id SERIAL PRIMARY KEY,
    page_slug TEXT NOT NULL,
    title TEXT NOT NULL,
    page_type TEXT NOT NULL DEFAULT 'note',
    raw_markdown TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT 'edit',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS open_loops (
    id SERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT 'me',
    counterparty TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open',
    due_date TEXT NOT NULL DEFAULT '',
    source_slug TEXT NOT NULL DEFAULT '',
    evidence TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at TIMESTAMPTZ,
    UNIQUE(source_slug, title)
);

CREATE TABLE IF NOT EXISTS raw_records (
    id SERIAL PRIMARY KEY,
    entity_slug TEXT NOT NULL,
    provider TEXT NOT NULL,
    endpoint TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sync_cursors (
    source_name TEXT PRIMARY KEY,
    cursor_data JSONB NOT NULL DEFAULT '{{}}'::jsonb,
    last_synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS timeline_facts (
    id SERIAL PRIMARY KEY,
    entity_slug TEXT NOT NULL,
    fact_date TEXT NOT NULL DEFAULT '',
    category TEXT NOT NULL DEFAULT 'event',
    summary TEXT NOT NULL,
    source_slug TEXT NOT NULL DEFAULT '',
    confidence DOUBLE PRECISION NOT NULL DEFAULT 0.85,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(entity_slug, fact_date, summary)
);

CREATE TABLE IF NOT EXISTS suppressed_items (
    id SERIAL PRIMARY KEY,
    kind TEXT NOT NULL,
    value TEXT NOT NULL,
    page_slug TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT 'archived',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(kind, value)
);

CREATE TABLE IF NOT EXISTS ingested_items (
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    page_slug TEXT NOT NULL DEFAULT '',
    remote_updated_at TEXT NOT NULL DEFAULT '',
    content_fingerprint TEXT NOT NULL DEFAULT '',
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, external_id)
);

CREATE INDEX IF NOT EXISTS idx_pages_type ON pages(page_type) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_pages_tsv ON pages USING gin(search_tsv);
CREATE INDEX IF NOT EXISTS idx_pages_title_trgm ON pages USING gin(title gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_pages_content_trgm ON pages USING gin(content gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_chunks_page_id ON chunks(page_id);
CREATE INDEX IF NOT EXISTS idx_chunks_modality ON chunks(modality);
CREATE INDEX IF NOT EXISTS idx_chunks_embedding_hnsw
    ON chunks USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
CREATE INDEX IF NOT EXISTS idx_edges_source ON edges(source_slug);
CREATE INDEX IF NOT EXISTS idx_edges_target ON edges(target_slug);
CREATE INDEX IF NOT EXISTS idx_page_versions_slug ON page_versions(page_slug, id DESC);
CREATE INDEX IF NOT EXISTS idx_open_loops_status ON open_loops(status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_raw_records_slug ON raw_records(entity_slug, fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_timeline_facts_entity ON timeline_facts(entity_slug, fact_date DESC);
CREATE INDEX IF NOT EXISTS idx_suppressed_items_page_slug ON suppressed_items(page_slug);
"""

TIMELINE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS timeline_facts (
    id SERIAL PRIMARY KEY,
    entity_slug TEXT NOT NULL,
    fact_date TEXT NOT NULL DEFAULT '',
    category TEXT NOT NULL DEFAULT 'event',
    summary TEXT NOT NULL,
    source_slug TEXT NOT NULL DEFAULT '',
    confidence DOUBLE PRECISION NOT NULL DEFAULT 0.85,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(entity_slug, fact_date, summary)
);
CREATE INDEX IF NOT EXISTS idx_timeline_facts_entity ON timeline_facts(entity_slug, fact_date DESC);
"""

INGEST_STATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS suppressed_items (
    id SERIAL PRIMARY KEY,
    kind TEXT NOT NULL,
    value TEXT NOT NULL,
    page_slug TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT 'archived',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(kind, value)
);
CREATE INDEX IF NOT EXISTS idx_suppressed_items_page_slug ON suppressed_items(page_slug);

CREATE TABLE IF NOT EXISTS ingested_items (
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    page_slug TEXT NOT NULL DEFAULT '',
    remote_updated_at TEXT NOT NULL DEFAULT '',
    content_fingerprint TEXT NOT NULL DEFAULT '',
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, external_id)
);
"""


def ensure_timeline_table(conn: psycopg.Connection[Any]) -> None:
    """Create timeline_facts lazily on pre-existing vaults."""
    with conn.cursor() as cur:
        cur.execute(TIMELINE_TABLE_SQL)
    conn.commit()


def ensure_ingest_state_tables(conn: psycopg.Connection[Any]) -> None:
    """Create suppressed_items and ingested_items lazily on pre-existing vaults."""
    with conn.cursor() as cur:
        cur.execute(INGEST_STATE_TABLES_SQL)
    conn.commit()

_POOL_LOCK = threading.Lock()
_IDLE_CONNS: dict[tuple[str, bool], list[tuple[psycopg.Connection[dict[str, Any]], float]]] = {}
_MAX_IDLE_PER_KEY = 4
_MAX_CONN_LIFESPAN_S = 300.0


def _open_fresh_conn(db_url: str, register_vec: bool) -> psycopg.Connection[dict[str, Any]]:
    conn = psycopg.connect(db_url, row_factory=dict_row, connect_timeout=5)
    if register_vec:
        try:
            register_vector(conn)
        except Exception:
            conn.rollback()
    return conn


def _safe_close(conn: psycopg.Connection[dict[str, Any]]) -> None:
    try:
        conn.close()
    except Exception as exc:
        logger.debug("Ignoring error closing DB connection: %s", exc)


def _checkout_conn(db_url: str, register_vec: bool) -> tuple[psycopg.Connection[dict[str, Any]], float]:
    key = (db_url, register_vec)
    now = time.monotonic()
    while True:
        with _POOL_LOCK:
            bucket = _IDLE_CONNS.get(key)
            if not bucket:
                break
            conn, opened_at = bucket.pop()
        if conn.closed or conn.broken or (now - opened_at) > _MAX_CONN_LIFESPAN_S:
            _safe_close(conn)
            continue
        if (now - opened_at) > 60.0:
            try:
                conn.execute("SELECT 1")
                conn.rollback()
            except Exception as exc:
                logger.debug("Discarding stale pooled DB connection: %s", exc)
                _safe_close(conn)
                continue
        return conn, opened_at
    return _open_fresh_conn(db_url, register_vec), now


def _checkin_conn(db_url: str, register_vec: bool, conn: psycopg.Connection[dict[str, Any]], opened_at: float) -> None:
    if conn.closed or conn.broken or (time.monotonic() - opened_at) > _MAX_CONN_LIFESPAN_S:
        _safe_close(conn)
        return
    try:
        if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
            conn.rollback()
    except Exception as exc:
        logger.debug("Discarding DB connection after rollback failure: %s", exc)
        _safe_close(conn)
        return
    key = (db_url, register_vec)
    with _POOL_LOCK:
        bucket = _IDLE_CONNS.setdefault(key, [])
        if len(bucket) < _MAX_IDLE_PER_KEY:
            bucket.append((conn, opened_at))
            return
    _safe_close(conn)


def close_all_connections() -> None:
    with _POOL_LOCK:
        for bucket in _IDLE_CONNS.values():
            for conn, _ in bucket:
                _safe_close(conn)
        _IDLE_CONNS.clear()


atexit.register(close_all_connections)


@contextmanager
def get_conn(cfg: BrainConfig, register_vec: bool = True) -> Iterator[psycopg.Connection[dict[str, Any]]]:
    conn, opened_at = _checkout_conn(cfg.db_url, register_vec)
    try:
        yield conn
    except Exception:
        try:
            conn.rollback()
        except Exception as rb_exc:
            logger.debug("Ignoring rollback error during exception handling: %s", rb_exc)
        raise
    finally:
        _checkin_conn(cfg.db_url, register_vec, conn, opened_at)


def init_db(cfg: BrainConfig) -> None:
    dims = int(cfg.models.embedding_dims)
    if dims < 1 or dims > 16000:
        raise ValueError(f"Invalid embedding_dims: {dims} (must be between 1 and 16000)")
    sql = SCHEMA_SQL.format(dims=dims)
    with get_conn(cfg, register_vec=False) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    close_all_connections()
