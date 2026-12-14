from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tuikbrain.ai import OpenRouterClient, parse_json_object, validate_local_media_path
from tuikbrain.config import BrainConfig
from tuikbrain.dream import extract_deterministic_links
from tuikbrain.indexer import slugify
from tuikbrain.schema import load_schema
from tuikbrain.search import remember

logger = logging.getLogger(__name__)

_ALLOWED_AUDIO_EXTS = {
    ".ogg", ".oga", ".mp3", ".wav", ".m4a", ".mp4",
    ".webm", ".flac", ".aac", ".opus", ".mpeg", ".mpga",
}
_MAX_AUDIO_BYTES = 50 * 1024 * 1024


def _parse_json_dict(raw_text: str) -> dict[str, Any]:
    return parse_json_object(raw_text)


def _resolve_voice_transcript(
    cfg: BrainConfig,
    *,
    audio_path: str | Path | None,
    transcript: str,
    language: str,
) -> tuple[str, str | None, OpenRouterClient | None]:
    text = (transcript or "").strip()
    audio_src: str | None = None
    ai = OpenRouterClient(cfg) if cfg.openrouter_api_key else None
    if audio_path:
        p = validate_local_media_path(
            Path(str(audio_path)),
            allowed_extensions=_ALLOWED_AUDIO_EXTS,
            max_bytes=_MAX_AUDIO_BYTES,
            kind="audio",
        )
        audio_src = p.name
        if not text:
            if ai is None:
                raise RuntimeError("Speech-to-text is unavailable right now.")
            text = ai.transcribe_audio(p, language=language or None)
    if not text:
        raise ValueError("No spoken words were found in the voice memo.")
    return text, audio_src, ai


def _structure_voice_transcript(
    ai: OpenRouterClient | None,
    text: str,
    allowed_cats: list[str],
) -> dict[str, Any]:
    if ai is None:
        return {}
    try:
        raw_struct = ai.chat(
            [
                {
                    "role": "system",
                    "content": (
                        "Turn a spoken voice memo transcript into clean JSON for a personal second brain. "
                        f"Allowed `category` values: {allowed_cats}. "
                        "Default to 'note' (or 'meeting' if it's a call recap, 'idea' if brainstorming). "
                        "Return STRICT JSON with keys: "
                        "`title` (4-8 words, crisp), "
                        "`category`, "
                        "`summary` (1-2 sentences), "
                        "`takeaways` (list of short bullet strings), "
                        "`action_items` (list of clear task strings — empty list if none), "
                        "`tags` (list of 1-4 short lowercase tags)."
                    ),
                },
                {"role": "user", "content": text[:8000]},
            ],
            role="query",
            temperature=0.1,
            max_tokens=900,
            reasoning_effort="minimal",
        )
        return _parse_json_dict(raw_struct)
    except Exception as exc:
        logger.debug("Voice transcript structuring failed, falling back to plain note: %s", exc)
        return {}


def _render_voice_markdown(
    *,
    final_title: str,
    summary: str,
    takeaways: list[str],
    action_items: list[str],
    stamp: str,
    text: str,
) -> str:
    sections: list[str] = [f"# {final_title}", ""]
    if summary:
        sections.extend(["## Summary", summary, ""])
    if takeaways:
        sections.append("## Key Takeaways")
        sections.extend(f"- {item}" for item in takeaways)
        sections.append("")
    if action_items:
        sections.append("## Action Items")
        sections.extend(f"- [ ] {item}" for item in action_items)
        sections.append("")
    sections.extend(["## Transcript", f"_Recorded {stamp}_", "", text])
    return "\n".join(sections)


def _clean_str_list(raw: Any) -> list[str]:
    return [s for item in (raw or []) if (s := str(item).strip())]


def _extract_voice_metadata(
    schema: Any,
    structured: dict[str, Any],
    *,
    title: str,
    category: str,
    now: datetime,
) -> tuple[str, str, str, list[str], list[str], list[str]]:
    chosen_cat = schema.resolve_type(category or str(structured.get("category") or "note")) or "note"
    if chosen_cat == "media":
        chosen_cat = "note"
    final_title = (
        title.strip()
        or str(structured.get("title") or "").strip()
        or f"Voice Memo — {now.strftime('%Y-%m-%d %H:%M')}"
    )
    summary = str(structured.get("summary") or "").strip()
    takeaways = _clean_str_list(structured.get("takeaways"))
    action_items = _clean_str_list(structured.get("action_items"))
    tags = _clean_str_list(structured.get("tags"))
    if all(t.lower() != "voice" for t in tags):
        tags.append("voice")
    return chosen_cat, final_title, summary, takeaways, action_items, tags


def capture_voice_note(
    cfg: BrainConfig,
    *,
    audio_path: str | Path | None = None,
    transcript: str = "",
    title: str = "",
    category: str = "",
    language: str = "",
) -> dict[str, Any]:
    """Transcribe (if audio_path provided) and structure a voice memo into Tuik Brain.

    Extracts a crisp title, summary, key takeaways, action-item checkboxes (synced to open_loops),
    and links any known people/companies/projects automatically.
    """
    text, audio_src, ai = _resolve_voice_transcript(
        cfg, audio_path=audio_path, transcript=transcript, language=language
    )
    schema = load_schema(cfg.schema_path)
    allowed_cats = [k for k in schema.types if k != "media"]
    structured = _structure_voice_transcript(ai, text, allowed_cats)

    now = datetime.now(UTC)
    chosen_cat, final_title, summary, takeaways, action_items, tags = _extract_voice_metadata(
        schema, structured, title=title, category=category, now=now
    )

    content = _render_voice_markdown(
        final_title=final_title,
        summary=summary,
        takeaways=takeaways,
        action_items=action_items,
        stamp=now.strftime("%Y-%m-%d %H:%M UTC"),
        text=text,
    )
    slug_hint = f"{schema.folder_for(chosen_cat)}/{now.strftime('%Y-%m-%d-%H%M')}-{slugify(final_title)[:48]}"
    extra_fm: dict[str, Any] = {
        "source": "voice",
        "origin": "voice",
        "recorded_at": now.isoformat(),
        "tags": tags,
    }
    if audio_src:
        extra_fm["audio_file"] = audio_src

    saved = remember(
        cfg,
        title=final_title,
        content=content,
        page_type=chosen_cat,
        slug=slug_hint,
        frontmatter=extra_fm,
        embed=True,
    )

    try:
        links_added = extract_deterministic_links(cfg, days=1, limit=5).get("edges_added", 0)
    except Exception as exc:
        logger.debug("Deterministic linking after voice note skipped: %s", exc)
        links_added = 0

    return {
        "status": "saved",
        "slug": saved["slug"],
        "title": final_title,
        "category": chosen_cat,
        "summary": summary or text[:200],
        "takeaways_count": len(takeaways),
        "action_items": action_items,
        "action_items_synced": bool(action_items),
        "note": (
            "Action items have already been saved and synced to open follow-ups."
            if action_items
            else ""
        ),
        "links_added": links_added,
        "transcript": text,
    }
