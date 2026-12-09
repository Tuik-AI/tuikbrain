from __future__ import annotations

import atexit
import base64
import io
import ipaddress
import json
import logging
import mimetypes
import re
import socket
import threading
import time
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urljoin, urlparse

import httpx
from PIL import Image

from tuikbrain.billing import ProviderCreditsError, is_credits_error
from tuikbrain.config import APP_DIR, BrainConfig

logger = logging.getLogger(__name__)

_ALLOWED_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp", ".tiff", ".tif", ".heic"}
_MAX_LOCAL_IMAGE_BYTES = 25 * 1024 * 1024
_MAX_REMOTE_IMAGE_BYTES = 15 * 1024 * 1024
_MAX_REMOTE_REDIRECTS = 3
_CGNAT_NET = ipaddress.ip_network("100.64.0.0/10")
_FALLBACK_STATUS_CODES = frozenset({404, 429, 500, 502, 503, 504})


def _is_truncated_empty_completion(body: dict[str, Any]) -> bool:
    """Return True when a reasoning model exhausted max_tokens before emitting text or citations."""
    choices = body.get("choices") or []
    if not choices or not isinstance(choices[0], dict):
        return False
    choice = choices[0]
    msg = choice.get("message") or {}
    content = str(msg.get("content") or "").strip()
    annotations = msg.get("annotations") or []
    return choice.get("finish_reason") == "length" and not content and not annotations


def _is_denied_local_path(resolved: Path) -> bool:
    """Block reading secrets/config from sensitive host directories or dotfiles."""
    name_lower = resolved.name.lower()
    if name_lower.startswith(".env") or name_lower in {"oauth_server.json", "id_rsa", "id_ed25519", "shadow", "passwd"}:
        return True
    home = Path.home().resolve()
    blocked_roots = [
        APP_DIR.resolve(),
        home / ".ssh",
        home / ".aws",
        home / ".gnupg",
        Path("/etc"),
        Path("/proc"),
        Path("/sys"),
    ]
    for root in blocked_roots:
        try:
            if resolved == root or resolved.is_relative_to(root):
                return True
        except ValueError:
            continue
    return False


def validate_local_media_path(
    path: Path,
    *,
    allowed_extensions: set[str],
    max_bytes: int,
    kind: str = "media",
) -> Path:
    """Resolve and validate a local media path against extension allowlist, sensitive dirs, and size cap."""
    resolved = path.expanduser().resolve()
    if _is_denied_local_path(resolved):
        raise ValueError(f"Refusing to access {kind} file in a restricted location: {path.name}")
    if not resolved.is_file():
        raise FileNotFoundError(f"{kind.capitalize()} file not found: {path}")
    if resolved.suffix.lower() not in allowed_extensions:
        raise ValueError(f"Unsupported {kind} file type '{resolved.suffix or '(none)'}'.")
    size = resolved.stat().st_size
    if size > max_bytes:
        raise ValueError(f"{kind.capitalize()} file exceeds size limit ({size} bytes > {max_bytes} bytes).")
    return resolved


def _is_unsafe_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    ):
        return True
    return isinstance(ip, ipaddress.IPv4Address) and ip in _CGNAT_NET


def _validate_remote_image_url(url: str) -> None:
    """Block SSRF against loopback, RFC1918, cloud metadata (169.254.169.254), and CGNAT/Tailscale."""
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Remote image URL must use http:// or https:// with a valid host.")
    host = parsed.hostname.strip().lower()
    if host in {"localhost", "localhost.localdomain"} or host.endswith(".local") or host.endswith(".internal"):
        raise ValueError(f"Refusing to fetch internal host: {host}")
    try:
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise ValueError(f"Could not resolve image host '{host}': {exc}") from exc
    if not infos:
        raise ValueError(f"No IP addresses resolved for host '{host}'.")
    for info in infos:
        sockaddr = info[4]
        ip_str = str(sockaddr[0]).split("%", 1)[0]
        ip = ipaddress.ip_address(ip_str)
        if _is_unsafe_ip(ip):
            raise ValueError(f"Refusing to fetch image from private or restricted IP address ({host}).")


def _download_remote_image(url: str) -> tuple[bytes, str]:
    """Safely download a remote image with SSRF checks on every redirect hop and a hard size cap."""
    current_url = url
    with httpx.Client(timeout=20.0, follow_redirects=False) as dl:
        for _ in range(_MAX_REMOTE_REDIRECTS + 1):
            _validate_remote_image_url(current_url)
            with dl.stream("GET", current_url) as resp:
                if resp.status_code in {301, 302, 303, 307, 308}:
                    loc = resp.headers.get("location")
                    if not loc:
                        raise ValueError("Redirect response missing Location header.")
                    current_url = urljoin(current_url, loc)
                    continue
                resp.raise_for_status()
                ctype = resp.headers.get("content-type", "").split(";")[0].strip().lower() or "image/jpeg"
                chunks: list[bytes] = []
                total = 0
                for chunk in resp.iter_bytes(chunk_size=65536):
                    total += len(chunk)
                    if total > _MAX_REMOTE_IMAGE_BYTES:
                        raise ValueError("Remote image exceeds maximum allowed size (15 MB).")
                    chunks.append(chunk)
                return b"".join(chunks), ctype
    raise ValueError("Too many redirects while fetching remote image.")


def parse_json_object(raw_text: str) -> dict[str, Any]:
    """Parse a JSON object from raw LLM output, stripping Markdown fences if present."""
    text = (raw_text or "").strip()
    if not text:
        return {}
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.DOTALL).strip()
    try:
        parsed = json.loads(text)
        return parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", text, flags=re.DOTALL)
        if match:
            try:
                parsed = json.loads(match.group(0))
                return parsed if isinstance(parsed, dict) else {}
            except json.JSONDecodeError:
                return {}
    return {}

ChatRole = Literal["query", "vision", "enrich"]

_CLIENT_LOCK = threading.Lock()
_HTTP_CLIENTS: dict[str, httpx.Client] = {}


def _get_http_client(base_url: str) -> httpx.Client:
    """Return a pooled, keep-alive httpx.Client per base_url to avoid repeated TLS handshakes."""
    key = base_url.rstrip("/")
    with _CLIENT_LOCK:
        client = _HTTP_CLIENTS.get(key)
        if client is None or client.is_closed:
            client = httpx.Client(
                timeout=httpx.Timeout(120.0, connect=10.0),
                limits=httpx.Limits(
                    max_keepalive_connections=10,
                    max_connections=20,
                    keepalive_expiry=60.0,
                ),
            )
            _HTTP_CLIENTS[key] = client
        return client


def _close_all_clients() -> None:
    with _CLIENT_LOCK:
        for client in _HTTP_CLIENTS.values():
            try:
                client.close()
            except Exception as exc:
                logger.debug("Ignoring error closing HTTP client: %s", exc)
        _HTTP_CLIENTS.clear()


atexit.register(_close_all_clients)


def _encode_pil_bytes(raw: bytes, hint_mime: str = "image/png", max_edge: int = 1600) -> tuple[str, str]:
    _ = hint_mime
    try:
        with Image.open(io.BytesIO(raw)) as img:
            w, h = img.size
            if max(w, h) > max_edge:
                img.thumbnail((max_edge, max_edge), Image.Resampling.LANCZOS)
            orig_fmt = (img.format or "").upper()
            if orig_fmt == "PNG":
                fmt, mime = "PNG", "image/png"
            elif orig_fmt == "WEBP":
                fmt, mime = "WEBP", "image/webp"
            else:
                out_img: Image.Image = img.convert("RGB") if img.mode in ("RGBA", "P", "LA") else img
                fmt, mime = "JPEG", "image/jpeg"
                buf = io.BytesIO()
                out_img.save(buf, format=fmt, quality=88)
                b64 = base64.b64encode(buf.getvalue()).decode("ascii")
                return f"data:{mime};base64,{b64}", mime
            buf = io.BytesIO()
            img.save(buf, format=fmt, quality=88)
            b64 = base64.b64encode(buf.getvalue()).decode("ascii")
            return f"data:{mime};base64,{b64}", mime
    except Exception as exc:
        raise ValueError("Input is not a valid supported image.") from exc


def encode_image_data_url(image_path: Path, max_edge: int = 1600) -> tuple[str, str]:
    """Read an image, downscale safely if huge, and return (data_url, mime_type)."""
    safe_path = validate_local_media_path(
        image_path,
        allowed_extensions=_ALLOWED_IMAGE_EXTS,
        max_bytes=_MAX_LOCAL_IMAGE_BYTES,
        kind="image",
    )
    raw = safe_path.read_bytes()
    mime = mimetypes.guess_type(str(safe_path))[0] or "image/png"
    return _encode_pil_bytes(raw, hint_mime=mime, max_edge=max_edge)


def resolve_image_data_url(
    image: str | Path,
    *,
    vault_path: Path | None = None,
    max_edge: int = 1600,
) -> str:
    """Resolve data: URI, http(s) URL, absolute path, or vault-relative path to a clean data: URL."""
    img_str = str(image).strip()
    if img_str.startswith("data:"):
        if not img_str.lower().startswith("data:image/"):
            raise ValueError("Only image data: URLs are supported.")
        return img_str
    if img_str.startswith(("http://", "https://")):
        raw, ctype = _download_remote_image(img_str)
        data_url, _ = _encode_pil_bytes(raw, hint_mime=ctype, max_edge=max_edge)
        return data_url

    p = Path(img_str).expanduser()
    if not p.is_absolute() and vault_path is not None:
        vault_root = vault_path.resolve()
        cand = (vault_root / p).resolve()
        if cand.is_relative_to(vault_root) and cand.exists():
            p = cand
        else:
            media_cand = (vault_root / "media" / p.name).resolve()
            if media_cand.is_relative_to(vault_root) and media_cand.exists():
                p = media_cand
    data_url, _ = encode_image_data_url(p, max_edge=max_edge)
    return data_url


class OpenRouterClient:
    def __init__(self, cfg: BrainConfig) -> None:
        self.cfg = cfg
        self.base_url = cfg.openrouter_base_url.rstrip("/")

    def _headers(self) -> dict[str, str]:
        if not self.cfg.openrouter_api_key:
            raise RuntimeError(
                "OPENROUTER_API_KEY is not set. Add it to ~/.tuikbrain/.env."
            )
        return {
            "Authorization": f"Bearer {self.cfg.openrouter_api_key}",
            "Content-Type": "application/json",
            "HTTP-Referer": "https://tuikbrain.local",
            "X-OpenRouter-Title": "Tuik Brain",
        }

    def _post_with_retry(
        self,
        path: str,
        *,
        headers: dict[str, str],
        json_body: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        files: Any = None,
        timeout: float = 60.0,
        max_attempts: int = 3,
    ) -> httpx.Response:
        client = _get_http_client(self.base_url)
        url = f"{self.base_url}{path}"
        last_exc: Exception | None = None
        for attempt in range(max_attempts):
            try:
                kwargs: dict[str, Any] = {"headers": headers, "timeout": timeout}
                if json_body is not None:
                    kwargs["json"] = json_body
                if data is not None:
                    kwargs["data"] = data
                if files is not None:
                    kwargs["files"] = files
                resp = client.post(url, **kwargs)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt + 1 < max_attempts and files is None:
                    time.sleep(0.8 * (2**attempt))
                    continue
                raise

            if resp.status_code >= 400 and is_credits_error(resp.status_code, resp.text[:400]):
                raise ProviderCreditsError("openrouter", detail=resp.text[:300])
            if (
                resp.status_code < 400
                and resp.text[:400].lstrip().startswith("{")
                and '"error"' in resp.text[:400]
                and is_credits_error(resp.status_code, resp.text)
            ):
                raise ProviderCreditsError("openrouter", detail=resp.text[:300])

            if resp.status_code in {429, 502, 503, 504} and attempt + 1 < max_attempts and files is None:
                time.sleep(0.8 * (2**attempt))
                continue

            return resp

        if last_exc is not None:
            raise last_exc
        raise RuntimeError("OpenRouter request failed after retries.")

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        payload = {
            "model": self.cfg.models.embedding,
            "input": texts,
            "dimensions": self.cfg.models.embedding_dims,
            "encoding_format": "float",
        }
        resp = self._post_with_retry(
            "/embeddings", headers=self._headers(), json_body=payload, timeout=60.0
        )
        resp.raise_for_status()
        data = resp.json()["data"]
        data.sort(key=lambda item: item.get("index", 0))
        return [item["embedding"] for item in data]

    def embed_image(self, image: str | Path, caption: str | None = None) -> list[float]:
        try:
            return self.embed_query(text=caption, image=image)
        except ProviderCreditsError:
            raise
        except Exception:
            # Fallback: if multimodal embedding rejects an exotic image encoding, embed its vision caption.
            fallback_text = caption
            if not fallback_text:
                fallback_text = self.describe_image(image)
            return self.embed_texts([fallback_text])[0]

    def embed_query(
        self, text: str | None = None, image: str | Path | None = None
    ) -> list[float]:
        if not text and not image:
            raise ValueError("Provide at least text or image for embedding.")
        if image is None and text is not None:
            return self.embed_texts([text])[0]

        content_parts: list[dict[str, Any]] = []
        if text and text.strip():
            content_parts.append({"type": "text", "text": text.strip()})

        if image is not None:
            url = resolve_image_data_url(image, vault_path=self.cfg.vault_path)
            content_parts.append({"type": "image_url", "image_url": {"url": url}})

        payload = {
            "model": self.cfg.models.embedding,
            "input": [{"content": content_parts}],
            "dimensions": self.cfg.models.embedding_dims,
            "encoding_format": "float",
        }
        resp = self._post_with_retry(
            "/embeddings", headers=self._headers(), json_body=payload, timeout=60.0
        )
        resp.raise_for_status()
        data = resp.json()["data"]
        return [float(x) for x in data[0]["embedding"]]

    def rerank(
        self, query: str, documents: list[str], top_n: int = 10
    ) -> tuple[list[tuple[int, float]], bool]:
        """Return list of (original_index, relevance_score) plus reranked_ok flag."""
        if not documents:
            return [], True
        payload = {
            "model": self.cfg.models.rerank,
            "query": query,
            "documents": documents,
            "top_n": min(top_n, len(documents)),
        }
        try:
            resp = self._post_with_retry(
                "/rerank", headers=self._headers(), json_body=payload, timeout=30.0, max_attempts=2
            )
            resp.raise_for_status()
            results = resp.json().get("results") or []
            ranked = [
                (int(r["index"]), float(r.get("relevance_score", 0.0)))
                for r in results
                if "index" in r
            ]
            if ranked:
                return ranked, True
        except ProviderCreditsError:
            raise
        except Exception as exc:
            logger.debug("OpenRouter rerank fallback due to error: %s", exc)
        return [(i, 0.0) for i in range(min(top_n, len(documents)))], False

    def _post_chat_payload(
        self,
        payload: dict[str, Any],
        *,
        timeout: float,
    ) -> httpx.Response:
        req_payload = dict(payload)
        resp = self._post_with_retry(
            "/chat/completions",
            headers=self._headers(),
            json_body=req_payload,
            timeout=timeout,
        )
        if resp.status_code == 400 and "reasoning" in req_payload:
            req_payload.pop("reasoning", None)
            resp = self._post_with_retry(
                "/chat/completions",
                headers=self._headers(),
                json_body=req_payload,
                timeout=timeout,
            )
        return resp

    def _chat_completion_with_fallback(
        self,
        payload: dict[str, Any],
        *,
        fallback_model: str = "",
        timeout: float = 120.0,
    ) -> dict[str, Any]:
        primary_model = str(payload.get("model") or "")
        can_fallback = bool(fallback_model and fallback_model != primary_model)
        fallback_reason: str | None = None
        resp: httpx.Response | None = None

        try:
            resp = self._post_chat_payload(payload, timeout=timeout)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            if not can_fallback:
                raise
            fallback_reason = type(exc).__name__

        if resp is not None:
            if resp.status_code in _FALLBACK_STATUS_CODES and can_fallback:
                fallback_reason = f"HTTP {resp.status_code}"
            else:
                resp.raise_for_status()
                body: dict[str, Any] = resp.json()
                if can_fallback and _is_truncated_empty_completion(body):
                    fallback_reason = "empty length-truncated output"
                else:
                    return body

        logger.warning(
            "OpenRouter model %s failed (%s); falling back to %s",
            primary_model,
            fallback_reason,
            fallback_model,
        )
        fb_payload = {**payload, "model": fallback_model}
        fb_resp = self._post_chat_payload(fb_payload, timeout=timeout)
        fb_resp.raise_for_status()
        result: dict[str, Any] = fb_resp.json()
        return result

    def chat(
        self,
        messages: list[dict[str, Any]],
        role: ChatRole = "query",
        temperature: float = 0.2,
        max_tokens: int = 4000,
        reasoning_effort: str | None = None,
    ) -> str:
        fallback_model = ""
        if role == "enrich":
            model = self.cfg.models.enrich
        elif role == "vision":
            model = self.cfg.models.vision
        else:
            model = self.cfg.models.query
            fallback_model = self.cfg.models.query_fallback
        payload: dict[str, Any] = {
            "model": model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        if reasoning_effort:
            payload["reasoning"] = {"effort": reasoning_effort}
        body = self._chat_completion_with_fallback(
            payload,
            fallback_model=fallback_model,
            timeout=120.0,
        )
        return str(body["choices"][0]["message"]["content"] or "")

    def describe_image(self, image_path: str | Path) -> str:
        """Generate a concise searchable caption + OCR summary using the vision-capable model."""
        data_url = resolve_image_data_url(
            image_path, vault_path=self.cfg.vault_path, max_edge=1280
        )
        messages = [
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": (
                            "Describe this image concisely for personal knowledge search. "
                            "Include visible text/labels, key subjects, UI/diagram elements, "
                            "and context in 2-4 sentences."
                        ),
                    },
                    {"type": "image_url", "image_url": {"url": data_url}},
                ],
            }
        ]
        return self.chat(
            messages,
            role="vision",
            temperature=0.1,
            max_tokens=1500,
            reasoning_effort="minimal",
        )

    def web_research(
        self,
        query: str,
        *,
        max_results: int = 5,
        max_tokens: int = 2000,
    ) -> dict[str, Any]:
        """Run grounded web research via OpenRouter's web plugin (no extra API key required)."""
        payload: dict[str, Any] = {
            "model": self.cfg.models.query,
            "plugins": [{"id": "web", "max_results": max_results}],
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "Research the requested person or company accurately from web results. "
                        "Return factual bullet points covering role, company, what they are building, "
                        "notable achievements/deals, public theses/motivations, career trajectory, and links. "
                        "Cite sources inline. Never invent facts not found in the search results."
                    ),
                },
                {"role": "user", "content": query},
            ],
            "temperature": 0.1,
            "max_tokens": max(max_tokens, 2000),
            "reasoning": {"effort": "low"},
        }
        body = self._chat_completion_with_fallback(
            payload,
            fallback_model=self.cfg.models.query_fallback,
            timeout=60.0,
        )
        msg = (body.get("choices") or [{}])[0].get("message") or {}
        annotations = msg.get("annotations") or []
        citations: list[dict[str, str]] = []
        for ann in annotations:
            if isinstance(ann, dict) and ann.get("type") == "url_citation":
                uc = ann.get("url_citation") or {}
                if uc.get("url"):
                    citations.append({"url": str(uc["url"]), "title": str(uc.get("title") or "")})
        summary = str(msg.get("content") or "").strip()
        if not summary and citations:
            summary = "\n".join(
                f"- {c['title']}: {c['url']}" if c.get("title") else f"- {c['url']}"
                for c in citations
            )
        return {
            "summary": summary,
            "citations": citations,
        }

    def transcribe_audio(
        self,
        audio_path: str | Path,
        *,
        model: str | None = None,
        language: str | None = None,
    ) -> str:
        """Transcribe a voice memo or audio recording via OpenRouter /audio/transcriptions."""
        p = Path(audio_path).expanduser().resolve()
        if not p.is_file():
            raise FileNotFoundError(f"Audio file not found: {audio_path}")
        mime = mimetypes.guess_type(p.name)[0] or (
            "audio/ogg" if p.suffix.lower() in {".ogg", ".oga", ".opus"} else "audio/mpeg"
        )
        headers = {
            "Authorization": self._headers()["Authorization"],
            "HTTP-Referer": "https://tuikbrain.local",
            "X-OpenRouter-Title": "Tuik Brain",
        }
        model_id = model or self.cfg.models.stt
        data: dict[str, Any] = {"model": model_id}
        if language:
            data["language"] = language
        with p.open("rb") as fh:
            resp = self._post_with_retry(
                "/audio/transcriptions",
                headers=headers,
                data=data,
                files={"file": (p.name, fh, mime)},
                timeout=120.0,
                max_attempts=1,
            )
        resp.raise_for_status()
        body = resp.json()
        return str(body.get("text") or body.get("transcript") or "").strip()
