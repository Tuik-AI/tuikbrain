"""Atomic one-shot pending-action approval store for external write actions.

Every external write across Gmail, Outlook, Google Calendar, HubSpot, ClickUp,
Slack, Notion, and Google Drive is staged here first with a human-readable
preview and a cryptographically random one-shot token. Nothing executes until
the token is explicitly approved and atomically consumed.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import secrets
import tempfile
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import tuikbrain.config as _config_mod

PENDING_ACTION_TTL_S = 600.0
MAX_PENDING_ACTIONS = 32
DEDUP_WINDOW_S = 90.0


def pending_actions_path(app_dir: Path | None = None) -> Path:
    base = app_dir if app_dir is not None else _config_mod.APP_DIR
    return Path(base).expanduser() / "pending_actions.json"


@contextlib.contextmanager
def _store_lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        path.parent.chmod(0o700)
    lock_path = path.with_name(f".{path.name}.lock")
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _prune_items(items: list[dict[str, Any]], now: float) -> list[dict[str, Any]]:
    kept: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        tok = str(item.get("token") or "").strip()
        exp = float(item.get("expires_at") or 0.0)
        if tok and exp > now:
            kept.append(item)
    return kept[-MAX_PENDING_ACTIONS:]


def _read_items(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if not isinstance(raw, dict) or not isinstance(raw.get("items"), list):
        return []
    return _prune_items(raw["items"], time.time())


def _write_items(path: Path, items: list[dict[str, Any]]) -> None:
    tmp_path: Path | None = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".pending_actions.", suffix=".tmp", dir=str(path.parent))
        tmp_path = Path(tmp_name)
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"items": items}, indent=2, ensure_ascii=False))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except OSError:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                tmp_path.unlink()
        raise


def _fingerprint(app: str, action: str, account_id: str, steps: list[dict[str, Any]]) -> str:
    return json.dumps(
        {"app": app, "action": action, "account_id": account_id, "steps": steps},
        sort_keys=True,
        ensure_ascii=False,
    )


def queue_pending_action(
    *,
    app: str,
    action: str,
    button_label: str,
    summary: str,
    preview_fields: dict[str, Any],
    account: dict[str, Any],
    steps: list[dict[str, Any]],
    app_dir: Path | None = None,
    ttl_s: float = PENDING_ACTION_TTL_S,
) -> dict[str, Any]:
    """Stage an external write action for explicit user approval (never executes)."""
    path = pending_actions_path(app_dir)
    acc_id = str(account.get("id") or "")
    fp = _fingerprint(app, action, acc_id, steps)
    with _store_lock(path):
        now = time.time()
        items = _read_items(path)
        for existing in reversed(items):
            if (
                existing.get("fingerprint") == fp
                and (now - float(existing.get("created_at") or 0.0)) <= DEDUP_WINDOW_S
            ):
                existing["expires_at"] = now + ttl_s
                existing["attached"] = False
                _write_items(path, items)
                return dict(existing)

        entry: dict[str, Any] = {
            "token": f"act_{secrets.token_hex(6)}",
            "app": app,
            "action": action,
            "button_label": button_label.strip()[:26] or "Action",
            "summary": summary.strip()[:240],
            "preview_fields": preview_fields,
            "account": {
                "id": acc_id,
                "toolkit": str(account.get("toolkit") or app),
                "label": str(account.get("alias") or account.get("account_name") or account.get("email") or acc_id),
                "email": account.get("email"),
            },
            "steps": steps,
            "fingerprint": fp,
            "created_at": now,
            "expires_at": now + ttl_s,
            "attached": False,
        }
        items.append(entry)
        _write_items(path, _prune_items(items, now))
        return dict(entry)


def list_pending_actions(*, app_dir: Path | None = None) -> list[dict[str, Any]]:
    """Return all active (non-expired) pending actions without exposing internal execution steps."""
    path = pending_actions_path(app_dir)
    with _store_lock(path):
        now = time.time()
        items = _read_items(path)
        return [public_pending_view(it, now=now) for it in items]


def consume_unattached_pending_actions(
    *,
    app_dir: Path | None = None,
    max_age_s: float = 240.0,
) -> list[dict[str, Any]]:
    """Mark freshly staged pending actions as attached to an outgoing approval prompt."""
    path = pending_actions_path(app_dir)
    with _store_lock(path):
        now = time.time()
        items = _read_items(path)
        fresh: list[dict[str, Any]] = []
        changed = False
        for item in items:
            if item.get("attached") or (now - float(item.get("created_at") or 0.0)) > max_age_s:
                continue
            item["attached"] = True
            fresh.append(dict(item))
            changed = True
        if changed:
            _write_items(path, items)
        return fresh[-3:]


def pop_pending_action(token: str, *, app_dir: Path | None = None) -> dict[str, Any] | None:
    """Atomically remove and return one non-expired pending action by token (one-shot)."""
    tok = str(token or "").strip()
    if not tok:
        return None
    path = pending_actions_path(app_dir)
    with _store_lock(path):
        now = time.time()
        items = _read_items(path)
        matched: dict[str, Any] | None = None
        remaining: list[dict[str, Any]] = []
        for item in items:
            if matched is None and str(item.get("token") or "") == tok and float(item.get("expires_at") or 0.0) > now:
                matched = dict(item)
                continue
            remaining.append(item)
        if matched is not None:
            _write_items(path, remaining)
        return matched


def cancel_pending_action(token: str, *, app_dir: Path | None = None) -> dict[str, Any]:
    """Cancel a pending action without touching any external app."""
    entry = pop_pending_action(token, app_dir=app_dir)
    if entry is None:
        return {
            "status": "not_found",
            "approval_token": str(token or "").strip(),
            "message": "That pending action was already processed or expired.",
        }
    return {
        "status": "cancelled",
        "approval_token": entry["token"],
        "app": entry.get("app"),
        "action": entry.get("action"),
        "summary": entry.get("summary"),
        "message": f"Cancelled: {entry.get('summary') or entry.get('action')}.",
    }


def public_pending_view(entry: dict[str, Any], *, now: float | None = None) -> dict[str, Any]:
    """Build the clean user/LLM-facing approval preview payload."""
    cur = time.time() if now is None else now
    remaining = max(0, int(float(entry.get("expires_at") or 0.0) - cur))
    return {
        "status": "approval_required",
        "approval_token": entry["token"],
        "expires_in_seconds": remaining,
        "app": entry.get("app"),
        "action": entry.get("action"),
        "button_label": entry.get("button_label"),
        "account": entry.get("account"),
        "preview": {
            "summary": entry.get("summary"),
            "fields": entry.get("preview_fields") or {},
        },
        "next_step": (
            "Present this exact preview to the user and wait for explicit approval. "
            "Do NOT claim the action was completed yet."
        ),
    }


def record_executed_action_note(
    vault_path: Path,
    *,
    app: str,
    action: str,
    summary: str,
    account_label: str,
    preview_fields: dict[str, Any],
    result_ref: str = "",
) -> str | None:
    """Append a concise, secret-redacted record of an approved external action to today's vault note."""
    from tuikbrain.connectors.creds import redact_secrets_in_text

    day = datetime.now(UTC).strftime("%Y-%m-%d")
    ts = datetime.now(UTC).strftime("%H:%M UTC")
    notes_dir = vault_path.resolve() / "notes"
    note_path = notes_dir / f"{day}-external-actions.md"
    if not note_path.resolve().is_relative_to(vault_path.resolve()):
        return None
    notes_dir.mkdir(parents=True, exist_ok=True)
    safe_summary = redact_secrets_in_text(summary)
    lines = [
        f"\n### {ts} — {safe_summary}",
        f"- **App:** {app} (`{action}`) via {redact_secrets_in_text(account_label)}",
    ]
    for k, v in preview_fields.items():
        if v is None or v == "" or v == []:
            continue
        rendered = ", ".join(str(x) for x in v) if isinstance(v, list) else str(v)
        lines.append(f"- **{k}:** {redact_secrets_in_text(rendered)[:300]}")
    if result_ref:
        lines.append(f"- **Reference:** {redact_secrets_in_text(result_ref)[:240]}")
    entry_block = "\n".join(lines) + "\n"

    if not note_path.exists():
        header = (
            "---\n"
            f'title: "External Actions Log ({day})"\n'
            "type: note\n"
            "source: tuikbrain_actions\n"
            f'created_at: "{day}"\n'
            "tags:\n"
            "  - actions\n"
            "---\n\n"
            f"# External Actions Log ({day})\n"
        )
        note_path.write_text(header + entry_block, encoding="utf-8")
    else:
        with note_path.open("a", encoding="utf-8") as fh:
            fh.write(entry_block)
    return f"notes/{day}-external-actions"
