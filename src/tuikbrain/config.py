from __future__ import annotations

import contextlib
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

APP_DIR = Path(
    os.environ.get("TUIKBRAIN_HOME")
    or (Path.home() / ".tuikbrain")
).expanduser()
HERMES_ENV = Path.home() / ".hermes" / ".env"
PACKAGE_ROOT = Path(__file__).resolve().parents[2]
_BUNDLED_TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"
TEMPLATES_DIR = _BUNDLED_TEMPLATES_DIR if _BUNDLED_TEMPLATES_DIR.is_dir() else (PACKAGE_ROOT / "templates")

_HERMES_ENV_ALLOWED_KEYS = {
    "OPENROUTER_API_KEY",
    "OPENROUTER_BASE_URL",
    "TREG_TOKEN",
    "COMPOSIO_API_KEY",
}


def load_dotenv_file(
    path: Path,
    override: bool = False,
    *,
    allowed_keys: set[str] | None = None,
    allowed_prefixes: tuple[str, ...] = (),
) -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        if allowed_keys is not None and key not in allowed_keys and not key.startswith(allowed_prefixes):
            continue
        val = val.strip()
        if (val.startswith('"') and val.endswith('"')) or (
            val.startswith("'") and val.endswith("'")
        ):
            val = val[1:-1]
        if override or key not in os.environ:
            os.environ[key] = val


def load_env() -> None:
    # App-specific .env takes priority over Hermes shared .env, while shell env wins over both.
    load_dotenv_file(APP_DIR / ".env", override=False)
    if not os.environ.get("TUIKBRAIN_HOME"):
        load_dotenv_file(
            HERMES_ENV,
            override=False,
            allowed_keys=_HERMES_ENV_ALLOWED_KEYS,
            allowed_prefixes=("TUIKBRAIN_",),
        )


@dataclass
class ModelsConfig:
    embedding: str = "google/gemini-embedding-2"
    embedding_dims: int = 1536
    query: str = "deepseek/deepseek-v4.1-flash-1017"
    query_fallback: str = "anthropic/claude-haiku-5.5"
    vision: str = "google/gemini-4-hydrogen"
    enrich: str = "google/gemini-4-hydrogen"
    rerank: str = "cohere/rerank-v3.5"
    stt: str = "fish-audio/transcribe-1-pro"


@dataclass
class BrainConfig:
    vault_path: Path = field(default_factory=lambda: Path.home() / "brain")
    db_url: str = ""
    schema_path: Path = field(default_factory=lambda: APP_DIR / "schema.yaml")
    enrichment_path: Path = field(default_factory=lambda: APP_DIR / "enrichment.yaml")
    openrouter_api_key: str = ""
    openrouter_base_url: str = "https://openrouter.ai/api/v1"
    treg_token: str = ""
    vision_auto_caption: bool = True
    models: ModelsConfig = field(default_factory=ModelsConfig)

    @property
    def config_file(self) -> Path:
        return APP_DIR / "config.yaml"


def load_config() -> BrainConfig:
    load_env()
    cfg = BrainConfig()

    cfg_file = APP_DIR / "config.yaml"
    raw: dict[str, Any] = {}
    if cfg_file.exists():
        loaded = yaml.safe_load(cfg_file.read_text(encoding="utf-8")) or {}
        if isinstance(loaded, dict):
            raw = loaded

    vault_str = (
        os.environ.get("TUIKBRAIN_VAULT")
        or raw.get("vault_path")
    )
    if vault_str:
        cfg.vault_path = Path(str(vault_str)).expanduser().resolve()
    else:
        cfg.vault_path = (Path.home() / "brain").resolve()

    cfg.db_url = (
        os.environ.get("TUIKBRAIN_DB_URL")
        or raw.get("db_url")
        or "postgresql://postgres@127.0.0.1:5432/tuikbrain"
    )

    if raw.get("schema_path"):
        cfg.schema_path = Path(str(raw["schema_path"])).expanduser()
    elif not cfg.schema_path.exists() and (TEMPLATES_DIR / "schema.yaml").exists():
        cfg.schema_path = TEMPLATES_DIR / "schema.yaml"

    if raw.get("enrichment_path"):
        cfg.enrichment_path = Path(str(raw["enrichment_path"])).expanduser()
    elif not cfg.enrichment_path.exists() and (TEMPLATES_DIR / "enrichment.yaml").exists():
        cfg.enrichment_path = TEMPLATES_DIR / "enrichment.yaml"

    cfg.openrouter_api_key = os.environ.get("OPENROUTER_API_KEY", "")
    cfg.openrouter_base_url = (
        os.environ.get("OPENROUTER_BASE_URL")
        or raw.get("openrouter_base_url")
        or "https://openrouter.ai/api/v1"
    ).rstrip("/")
    cfg.treg_token = os.environ.get("TREG_TOKEN", "")

    if "vision_auto_caption" in raw:
        cfg.vision_auto_caption = bool(raw["vision_auto_caption"])

    m = raw.get("models") or {}
    if isinstance(m, dict):
        enrich_model = str(m.get("enrich", cfg.models.enrich))
        raw_qfb = m.get("query_fallback", cfg.models.query_fallback)
        query_fallback = "" if raw_qfb is None else str(raw_qfb).strip()
        cfg.models = ModelsConfig(
            embedding=str(m.get("embedding", cfg.models.embedding)),
            embedding_dims=int(m.get("embedding_dims", cfg.models.embedding_dims)),
            query=str(m.get("query", cfg.models.query)),
            query_fallback=query_fallback,
            vision=str(m.get("vision", enrich_model)),
            enrich=enrich_model,
            rerank=str(m.get("rerank", cfg.models.rerank)),
            stt=str(m.get("stt", cfg.models.stt)),
        )

    return cfg


def save_config(cfg: BrainConfig) -> Path:
    APP_DIR.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        APP_DIR.chmod(0o700)
    data = {
        "vault_path": str(cfg.vault_path),
        "schema_path": str(cfg.schema_path),
        "enrichment_path": str(cfg.enrichment_path),
        "openrouter_base_url": cfg.openrouter_base_url,
        "vision_auto_caption": cfg.vision_auto_caption,
        "models": {
            "embedding": cfg.models.embedding,
            "embedding_dims": cfg.models.embedding_dims,
            "query": cfg.models.query,
            "query_fallback": cfg.models.query_fallback,
            "vision": cfg.models.vision,
            "enrich": cfg.models.enrich,
            "rerank": cfg.models.rerank,
            "stt": cfg.models.stt,
        },
    }
    cfg.config_file.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return cfg.config_file
