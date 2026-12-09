"""Background completion helper for Composio OAuth sign-ins."""

from __future__ import annotations

import logging
import os
from pathlib import Path
import subprocess
import sys

import httpx

from tuikbrain.config import APP_DIR

logger = logging.getLogger(__name__)


def _resolve_agent_env_path() -> Path | None:
    explicit = os.environ.get("TUIK_AGENT_ENV_PATH", "").strip()
    if explicit:
        return Path(explicit).expanduser()
    hermes_home = os.environ.get("HERMES_HOME", "").strip()
    if hermes_home:
        cand = Path(hermes_home).expanduser() / ".env"
        if cand.exists():
            return cand
    if os.environ.get("TUIKBRAIN_HOME") and (APP_DIR.parent / ".env").exists():
        return APP_DIR.parent / ".env"
    if (APP_DIR / ".env").exists():
        return APP_DIR / ".env"
    return None


def spawn_composio_waiter(provider: str, account_id: str | None = None) -> None:
    """Launch a detached background waiter that polls Composio OAuth completion and runs initial sync."""
    if os.environ.get("PYTEST_CURRENT_TEST") or os.environ.get("TUIK_DISABLE_CONNECT_WAITER"):
        return
    clean_env = {
        k: v
        for k, v in os.environ.items()
        if k not in {"PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV"}
    }
    clean_provider = str(provider or "").strip()
    if not clean_provider or clean_provider.startswith("-") or "\x00" in clean_provider:
        raise ValueError(f"Invalid OAuth provider name: {provider!r}")
    cmd = [sys.executable, "-m", "tuikbrain.cli", "connect", clean_provider, "--wait-composio"]
    if account_id:
        clean_account = str(account_id).strip()
        if clean_account.startswith("-") or "\x00" in clean_account:
            raise ValueError(f"Invalid OAuth account_id: {account_id!r}")
        cmd.extend(["--account-id", clean_account])
    subprocess.Popen(  # noqa: S603
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        env=clean_env,
    )


def _load_agent_telegram_target() -> tuple[str, str]:
    env_tok = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    env_chat = os.environ.get("TELEGRAM_HOME_CHANNEL", "").strip()
    if env_tok and env_chat:
        return env_tok, env_chat
    env_path = _resolve_agent_env_path()
    if env_path is None or not env_path.exists():
        return "", ""
    data: dict[str, str] = {}
    for line in env_path.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        data[k.strip()] = v.strip().strip('"').strip("'")
    return data.get("TELEGRAM_BOT_TOKEN", ""), data.get("TELEGRAM_HOME_CHANNEL", "")


def _notify_telegram(text: str) -> None:
    bot_tok, chat_id = _load_agent_telegram_target()
    if not bot_tok or not chat_id:
        return
    try:
        with httpx.Client(timeout=10.0) as client:
            client.post(
                f"https://api.telegram.org/bot{bot_tok}/sendMessage",
                json={
                    "chat_id": chat_id,
                    "text": text,
                    "parse_mode": "Markdown",
                    "disable_web_page_preview": True,
                },
            )
    except httpx.HTTPError as exc:
        logger.warning("Failed sending Telegram OAuth notification: %s", exc)
