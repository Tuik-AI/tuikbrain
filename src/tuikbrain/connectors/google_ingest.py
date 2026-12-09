from __future__ import annotations

import base64
import hmac
import html
import json
import logging
import os
import re
import secrets
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

import httpx

from tuikbrain.config import BrainConfig, load_env
from tuikbrain.connectors.creds import (
    ensure_attendee_person_stubs,
    get_cursor,
    ingest_session,
    is_suppressed_item,
    load_cred,
    mark_ingested,
    save_cred,
    set_cursor,
    should_skip_ingested,
    stable_content_fingerprint,
    write_vault_note,
)
from tuikbrain.connectors.mcp_oauth import capture_local_oauth_callback
from tuikbrain.indexer import slugify

logger = logging.getLogger(__name__)

GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"  # noqa: S105
GOOGLE_SCOPES = [
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/calendar.readonly",
    "https://www.googleapis.com/auth/contacts.readonly",
    "https://www.googleapis.com/auth/contacts.other.readonly",
]
DEFAULT_REDIRECT_PORT = 41997
DEFAULT_REDIRECT_URI = f"http://127.0.0.1:{DEFAULT_REDIRECT_PORT}/callback"
_URL_RE = re.compile(r"https?://[^\s<>\"']+")


def _load_client_config(client_json_path: str | None = None) -> tuple[str, str]:
    if client_json_path:
        raw = json.loads(Path(client_json_path).expanduser().read_text(encoding="utf-8"))
        block = raw.get("installed") or raw.get("web") or raw
        cid = str(block.get("client_id") or "").strip()
        csec = str(block.get("client_secret") or "").strip()
        if not cid or not csec:
            raise ValueError("Invalid Google OAuth client JSON: missing client_id/client_secret.")
        return cid, csec

    load_env()
    cid = os.environ.get("GOOGLE_CLIENT_ID", "").strip()
    csec = os.environ.get("GOOGLE_CLIENT_SECRET", "").strip()
    if cid and csec:
        return cid, csec

    saved = load_cred("google")
    if saved and saved.get("client_id") and saved.get("client_secret"):
        return str(saved["client_id"]), str(saved["client_secret"])

    raise RuntimeError(
        "Google sign-in requires a registered Google OAuth app on this server first. "
        "Granola, Notion, and Fireflies work immediately in 1 click without any setup."
    )


def start_google_auth(
    *,
    client_json_path: str | None = None,
    paste_mode: bool = False,
    listen_seconds: int = 120,
) -> dict[str, Any]:
    client_id, client_secret = _load_client_config(client_json_path)
    state = secrets.token_urlsafe(16)
    params = {
        "client_id": client_id,
        "redirect_uri": DEFAULT_REDIRECT_URI,
        "response_type": "code",
        "scope": " ".join(GOOGLE_SCOPES),
        "access_type": "offline",
        "prompt": "consent",
        "state": state,
    }
    auth_url = f"{GOOGLE_AUTH_URL}?{urlencode(params)}"

    if paste_mode:
        save_cred(
            "google_pending",
            {
                "client_id": client_id,
                "client_secret": client_secret,
                "state": state,
                "redirect_uri": DEFAULT_REDIRECT_URI,
            },
        )
        return {
            "status": "pending_paste",
            "auth_url": auth_url,
            "next_step": (
                "Open auth_url in a browser, approve, then run: "
                "tuikbrain connect google --code '<full-redirect-url>'"
            ),
        }

    # Try local loopback callback listener
    code = capture_local_oauth_callback(
        provider="google",
        redirect_port=DEFAULT_REDIRECT_PORT,
        auth_url=auth_url,
        expected_state=state,
        listen_seconds=listen_seconds,
    )
    if not code:
        save_cred(
            "google_pending",
            {
                "client_id": client_id,
                "client_secret": client_secret,
                "state": state,
                "redirect_uri": DEFAULT_REDIRECT_URI,
            },
        )
        return {
            "status": "pending_paste",
            "auth_url": auth_url,
            "next_step": (
                "Timed out waiting for local callback. Finish in browser and run: "
                "tuikbrain connect google --code '<full-redirect-url>'"
            ),
        }

    return exchange_google_code(
        code,
        client_id=client_id,
        client_secret=client_secret,
        redirect_uri=DEFAULT_REDIRECT_URI,
    )


def finish_google_paste(code_or_url: str) -> dict[str, Any]:
    pending = load_cred("google_pending") or load_cred("google")
    if not pending:
        raise RuntimeError("No pending Google OAuth flow found. Run `tuikbrain connect google --paste` first.")
    expected_state = str(pending.get("state") or "").strip()
    raw = code_or_url.strip()
    if not raw.startswith(("http://", "https://")):
        m = _URL_RE.search(raw)
        if m:
            raw = m.group(0)
    if raw.startswith(("http://", "https://")):
        qs = parse_qs(urlparse(raw).query)
        err = (qs.get("error_description") or qs.get("error") or [""])[0].strip()
        if err:
            raise RuntimeError(f"Google sign-in did not complete: {err}")
        pasted_state = (qs.get("state") or [""])[0].strip()
        if expected_state and (not pasted_state or not hmac.compare_digest(pasted_state, expected_state)):
            raise ValueError(
                "OAuth callback state is missing or does not match the active Google sign-in session. "
                "Please request a fresh link and try again."
            )
        code = (qs.get("code") or [""])[0]
    else:
        if expected_state:
            raise ValueError(
                "Paste the full redirect URL (including both code and state) from your browser address bar "
                "so OAuth state can be verified."
            )
        code = raw
    if not code:
        raise ValueError("Could not extract authorization code from input.")
    return exchange_google_code(
        code,
        client_id=str(pending["client_id"]),
        client_secret=str(pending["client_secret"]),
        redirect_uri=str(pending.get("redirect_uri", DEFAULT_REDIRECT_URI)),
    )


def exchange_google_code(
    code: str,
    *,
    client_id: str,
    client_secret: str,
    redirect_uri: str,
) -> dict[str, Any]:
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            GOOGLE_TOKEN_URL,
            data={
                "code": code,
                "client_id": client_id,
                "client_secret": client_secret,
                "redirect_uri": redirect_uri,
                "grant_type": "authorization_code",
            },
        )
        resp.raise_for_status()
        tok = resp.json()

    cred = {
        "client_id": client_id,
        "client_secret": client_secret,
        "access_token": tok["access_token"],
        "refresh_token": tok.get("refresh_token", ""),
        "expires_at": int(time.time()) + int(tok.get("expires_in", 3600)) - 60,
        "scope": tok.get("scope", ""),
    }
    path = save_cred("google", cred)
    pending = Path(path.parent / "google_pending.json")
    if pending.exists():
        pending.unlink()
    return {"status": "connected", "provider": "google", "scopes": cred["scope"], "cred_file": str(path)}


def _get_google_token() -> str | None:
    cred = load_cred("google")
    if not cred or (not cred.get("refresh_token") and not cred.get("access_token")):
        return None
    if int(cred.get("expires_at", 0)) > int(time.time()) and cred.get("access_token"):
        return str(cred["access_token"])
    if not cred.get("refresh_token"):
        return None
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            GOOGLE_TOKEN_URL,
            data={
                "client_id": cred["client_id"],
                "client_secret": cred["client_secret"],
                "refresh_token": cred["refresh_token"],
                "grant_type": "refresh_token",
            },
        )
        resp.raise_for_status()
        tok = resp.json()
    cred["access_token"] = tok["access_token"]
    cred["expires_at"] = int(time.time()) + int(tok.get("expires_in", 3600)) - 60
    save_cred("google", cred)
    return str(cred["access_token"])


def _decode_gmail_body(payload: dict[str, Any]) -> str:
    def walk(part: dict[str, Any]) -> list[str]:
        texts: list[str] = []
        mime = part.get("mimeType", "")
        body_data = (part.get("body") or {}).get("data")
        if body_data and mime in ("text/plain", "text/html"):
            raw = base64.urlsafe_b64decode(body_data + "==").decode("utf-8", errors="replace")
            if mime == "text/html":
                raw = re.sub(r"<[^>]+>", " ", html.unescape(raw))
                raw = re.sub(r"\s+", " ", raw).strip()
            texts.append(raw)
        for sub in part.get("parts") or []:
            texts.extend(walk(sub))
        return texts

    chunks = walk(payload)
    return "\n\n".join(chunks[:2]).strip()


def _ingest_gmail(cfg: BrainConfig, headers: dict[str, str]) -> int:
    _, last_sync = get_cursor(cfg, "native:gmail")
    q = f"after:{int(last_sync.timestamp())}" if last_sync else "newer_than:14d"
    written = 0
    with httpx.Client(timeout=30.0, headers=headers) as client:
        r = client.get(
            "https://gmail.googleapis.com/gmail/v1/users/me/messages",
            params={"q": q, "maxResults": 25},
        )
        r.raise_for_status()
        msgs = r.json().get("messages") or []
        for m in msgs:
            mid = m["id"]
            if should_skip_ingested(cfg, source="gmail", external_id=mid):
                continue
            detail = client.get(
                f"https://gmail.googleapis.com/gmail/v1/users/me/messages/{mid}",
                params={"format": "full"},
            )
            detail.raise_for_status()
            d = detail.json()
            hdrs = {
                h["name"].lower(): h["value"]
                for h in (d.get("payload") or {}).get("headers") or []
            }
            subject = hdrs.get("subject") or "Email"
            sender = hdrs.get("from") or ""
            date_str = hdrs.get("date") or ""
            body_text = _decode_gmail_body(d.get("payload") or {}) or d.get("snippet", "")
            stem = slugify(f"{subject[:48]}-{mid[:8]}")
            fm = {
                "type": "note",
                "title": subject,
                "source": "gmail",
                "sender": sender,
                "date": date_str,
                "external_id": mid,
            }
            body = f"# {subject}\n\n- **From:** {sender}\n- **Date:** {date_str}\n\n{body_text}\n"
            written_path = write_vault_note(cfg.vault_path, "notes/gmail", stem, fm, body, cfg=cfg)
            mark_ingested(cfg, source="gmail", external_id=mid, page_slug=f"notes/gmail/{stem}")
            if written_path is not None:
                written += 1
    set_cursor(cfg, "native:gmail", {"query": q, "count": written})
    return written


def _extract_google_attendees(ev: dict[str, Any]) -> tuple[list[dict[str, str]], set[str]]:
    att_objs: list[dict[str, str]] = []
    self_emails: set[str] = set()
    for a in ev.get("attendees") or []:
        if not isinstance(a, dict):
            continue
        email = str(a.get("email") or "").strip().lower()
        name = str(a.get("displayName") or "").strip()
        if a.get("self"):
            if email:
                self_emails.add(email)
            continue
        if a.get("resource") or "resource.calendar.google.com" in email:
            continue
        if str(a.get("responseStatus") or "").lower() == "declined":
            continue
        if name or email:
            att_objs.append({"name": name or email, "email": email})
    return att_objs, self_emails


def parse_google_calendar_events(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for ev in items:
        if not isinstance(ev, dict) or str(ev.get("status") or "").lower() == "cancelled":
            continue
        start_raw = (ev.get("start") or {}).get("dateTime") or (ev.get("start") or {}).get("date") or ""
        if not start_raw:
            continue
        try:
            if "T" in start_raw:
                sdt = datetime.fromisoformat(start_raw.replace("Z", "+00:00")).astimezone(UTC)
                all_day = False
            else:
                sdt = datetime.fromisoformat(start_raw).replace(tzinfo=UTC)
                all_day = True
        except ValueError as exc:
            logger.debug("Skipping Google Calendar event with unparseable start %r: %s", start_raw, exc)
            continue
        att_objs, _ = _extract_google_attendees(ev)
        out.append(
            {
                "uid": str(ev.get("id") or ""),
                "summary": str(ev.get("summary") or "Calendar Event").strip(),
                "start_dt": sdt,
                "start_iso": start_raw,
                "all_day": all_day,
                "attendees": att_objs,
                "description": str(ev.get("description") or "").strip(),
                "location": str(ev.get("location") or ev.get("hangoutLink") or "").strip(),
                "updated": str(ev.get("updated") or "").strip(),
            }
        )
    return out


def fetch_google_events_window(
    *,
    start_utc: datetime,
    end_utc: datetime,
) -> list[dict[str, Any]]:
    token = _get_google_token()
    if not token:
        return []
    headers = {"Authorization": f"Bearer {token}"}
    with httpx.Client(timeout=25.0, headers=headers) as client:
        r = client.get(
            "https://www.googleapis.com/calendar/v3/calendars/primary/events",
            params={
                "timeMin": start_utc.isoformat(),
                "timeMax": end_utc.isoformat(),
                "maxResults": 30,
                "singleEvents": True,
                "orderBy": "startTime",
            },
        )
        r.raise_for_status()
        return parse_google_calendar_events(r.json().get("items") or [])


def _ingest_calendar(cfg: BrainConfig, headers: dict[str, str]) -> int:
    _, last_sync = get_cursor(cfg, "native:googlecalendar")
    now = datetime.now(UTC)
    since = (last_sync or (now - timedelta(days=14))).isoformat()
    until = (now + timedelta(days=14)).isoformat()
    written = 0
    with httpx.Client(timeout=30.0, headers=headers) as client:
        r = client.get(
            "https://www.googleapis.com/calendar/v3/calendars/primary/events",
            params={
                "timeMin": since,
                "timeMax": until,
                "maxResults": 50,
                "singleEvents": True,
                "orderBy": "startTime",
            },
        )
        r.raise_for_status()
        for ev in r.json().get("items") or []:
            if str(ev.get("status") or "").lower() == "cancelled":
                continue
            ev_id = str(ev.get("id") or "")
            summary = str(ev.get("summary") or "Calendar Event").strip()
            start = (ev.get("start") or {}).get("dateTime") or (ev.get("start") or {}).get("date") or ""
            att_objs, self_emails = _extract_google_attendees(ev)
            attendees = [a["name"] for a in att_objs if a.get("name")]
            attendee_emails = [a["email"] for a in att_objs if a.get("email")]
            desc = str(ev.get("description") or "").strip()
            stem = slugify(f"{str(start)[:10]}-{summary[:48]}-{ev_id[:8]}")
            ev_ext = f"{ev_id}|{start}" if start else ev_id
            ev_fp = stable_content_fingerprint([summary, start, attendee_emails, desc, ev.get("updated") or ""])
            if should_skip_ingested(
                cfg,
                source="googlecalendar",
                external_id=ev_ext,
                content_fingerprint=ev_fp,
                expected_rel_path=f"meetings/{stem}.md",
            ) or is_suppressed_item(
                cfg.vault_path,
                rel_slug=f"meetings/{stem}",
                source="googlecalendar",
                external_id=ev_id,
                cfg=cfg,
            ):
                continue
            fm = {
                "type": "meeting",
                "title": summary,
                "source": "googlecalendar",
                "date": start,
                "attendees": attendees,
                "attendee_emails": attendee_emails,
                "external_id": ev_id,
            }
            body = (
                f"# {summary}\n\n"
                f"- **When:** {start}\n"
                f"- **Attendees:** {', '.join(str(a) for a in attendees)}\n\n"
                f"{desc}\n"
            )
            written_path = write_vault_note(cfg.vault_path, "meetings", stem, fm, body, cfg=cfg)
            mark_ingested(
                cfg,
                source="googlecalendar",
                external_id=ev_ext,
                page_slug=f"meetings/{stem}",
                content_fingerprint=ev_fp,
            )
            if written_path is not None:
                ensure_attendee_person_stubs(
                    cfg.vault_path,
                    att_objs,
                    source="googlecalendar",
                    self_emails=self_emails,
                    cfg=cfg,
                )
                written += 1
    set_cursor(cfg, "native:googlecalendar", {"since": since, "count": written})
    return written


def _extract_google_person_fields(
    person: dict[str, Any],
) -> tuple[Any, list[str], list[str], Any, Any] | None:
    names = person.get("names") or []
    emails = [
        str(e.get("value")).strip().lower()
        for e in (person.get("emailAddresses") or [])
        if e.get("value")
    ]
    phones = [
        str(p.get("value")).strip()
        for p in (person.get("phoneNumbers") or [])
        if p.get("value")
    ]
    orgs = person.get("organizations") or []
    if not names and not emails and not phones:
        return None
    display = (
        (names[0].get("displayName") if names else None)
        or (emails[0] if emails else phones[0])
    )
    company = orgs[0].get("name") if orgs else None
    role = orgs[0].get("title") if orgs else None
    return display, emails, phones, company, role


def _build_google_person_note(
    display: Any,
    source_tag: str,
    emails: list[str],
    phones: list[str],
    company: Any,
    role: Any,
) -> tuple[dict[str, Any], str]:
    fm: dict[str, Any] = {
        "type": "person",
        "title": display,
        "source": source_tag,
    }
    if emails:
        fm["email"] = emails[0]
        fm["emails"] = emails
    if phones:
        fm["phones"] = phones
    if company:
        fm["company"] = company
    if role:
        fm["role"] = role
    lines = [f"# {display}", ""]
    if role or company:
        lines.append(f"- **Role:** {role or ''} {f'at {company}' if company else ''}".strip())
    if emails:
        lines.append(f"- **Email:** {', '.join(emails)}")
    if phones:
        lines.append(f"- **Phone:** {', '.join(phones)}")
    return fm, "\n".join(lines) + "\n"


def _save_google_person_list(
    vault_path: Path,
    people_list: list[dict[str, Any]],
    source_tag: str,
    *,
    cfg: BrainConfig | None = None,
) -> int:
    written = 0
    for person in people_list:
        parsed = _extract_google_person_fields(person)
        if parsed is None:
            continue
        display, emails, phones, company, role = parsed
        stem = slugify(str(display))
        if not stem:
            continue
        dest = (vault_path / "people" / f"{stem}.md").resolve()
        # Never overwrite an already enriched/manual profile; only create stub if missing
        if dest.exists():
            continue
        fm, body = _build_google_person_note(display, source_tag, emails, phones, company, role)
        written_path = write_vault_note(vault_path, "people", stem, fm, body, cfg=cfg)
        if written_path is not None:
            written += 1
    return written


def _ingest_contacts(cfg: BrainConfig, headers: dict[str, str]) -> int:
    cursor, _ = get_cursor(cfg, "native:googlecontacts")
    params: dict[str, Any] = {
        "personFields": "names,emailAddresses,phoneNumbers,organizations,urls",
        "pageSize": 200,
    }
    if cursor.get("syncToken"):
        params["syncToken"] = cursor["syncToken"]

    written = 0
    next_sync_token = cursor.get("syncToken")
    with httpx.Client(timeout=30.0, headers=headers) as client:
        r = client.get("https://people.googleapis.com/v1/people/me/connections", params=params)
        if r.status_code == 410:
            params.pop("syncToken", None)
            r = client.get("https://people.googleapis.com/v1/people/me/connections", params=params)
        r.raise_for_status()
        data = r.json()
        next_sync_token = data.get("nextSyncToken") or next_sync_token
        written += _save_google_person_list(
            cfg.vault_path,
            data.get("connections") or [],
            "googlecontacts",
            cfg=cfg,
        )

        # Also pull Google "Other Contacts" (auto-captured Gmail/Calendar contacts) when permitted
        other_resp = client.get(
            "https://people.googleapis.com/v1/otherContacts",
            params={"readMask": "names,emailAddresses,phoneNumbers", "pageSize": 200},
        )
        if other_resp.status_code == 200:
            written += _save_google_person_list(
                cfg.vault_path,
                other_resp.json().get("otherContacts") or [],
                "googlecontacts_other",
                cfg=cfg,
            )

    set_cursor(cfg, "native:googlecontacts", {"syncToken": next_sync_token, "count": written})
    return written


def ingest_google(cfg: BrainConfig) -> dict[str, Any]:
    token = _get_google_token()
    if not token:
        return {"status": "skipped", "reason": "Google not connected", "written": {}}
    headers = {"Authorization": f"Bearer {token}"}
    out: dict[str, Any] = {"status": "ok", "written": {}, "errors": []}
    with ingest_session(cfg):
        for name, fn in (
            ("gmail", _ingest_gmail),
            ("googlecalendar", _ingest_calendar),
            ("googlecontacts", _ingest_contacts),
        ):
            try:
                out["written"][name] = fn(cfg, headers)
            except Exception as exc:
                out["errors"].append(f"{name}: {exc}")
    return out
