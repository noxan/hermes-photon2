"""Photon 2.0 iMessage adapter (text, plus inbound voice messages and attachments): Socket.IO event stream in, REST sendMessage out.

Env (profile-scoped): PHOTON2_PROJECT_ID, PHOTON2_API_KEY, PHOTON2_ALLOWED_USERS (E.164 and/or emails),
PHOTON2_HOME_CHANNEL (+ _NAME), PHOTON2_RECIPIENT (optional agent handle), PHOTON2_API_HOST.
Never logs keys, message text, handles or names.
"""

import asyncio
import json
import logging
import random
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import quote, urlsplit

try:
    import aiohttp
    import socketio
    DEPS_AVAILABLE = True
except ImportError:
    aiohttp = socketio = None  # type: ignore[assignment]
    DEPS_AVAILABLE = False

from gateway.config import Platform, PlatformConfig
from gateway.platforms._shared import get_scoped_secret, seed_extra_from_env, send_error
from gateway.platforms.base import BasePlatformAdapter, SendResult
from gateway.platforms.event import MessageEvent, MessageType, clean_attachment_filename
from gateway.platforms.media_cache import cache_media_bytes
from gateway.platforms.helpers import MessageDeduplicator, strip_markdown
from gateway.platforms.send_targets import parse_nonempty
from hermes_constants import get_hermes_home
from utils import atomic_json_write

logger = logging.getLogger(__name__)

API_VERSION = "2026-07-01"
DEFAULT_HOST = "https://api.photon.codes"
MAX_MESSAGE_LENGTH = 4000
QUEUE_MAX = 128
SUBSCRIBE_TIMEOUT = 10
BACKOFF_MAX = 60
RETRY_AFTER_CAP = 300
TYPING_REFRESH = 10  # Hermes asks every 2 s; the bubble lasts longer than that
VOICE_MAX_BYTES = 25 * 1024 * 1024
MEDIA_MAX_BYTES = 100 * 1024 * 1024  # all downloads of one inbound message together
MAX_ATTACHMENTS = 10
FETCH_ATTEMPTS = 4
FETCH_RETRY_DELAY = 5  # what ATTACHMENT_NOT_READY asks for in Retry-After
DISPATCH_ATTEMPTS = 3
SEND_ATTEMPTS = 3
SEND_RETRY_DELAY = 1
SEND_RETRY_AFTER_CAP = 30  # longest Retry-After slept inside a send


class _Fatal(Exception):
    """Unrecoverable (bad API version, protocol error): stop instead of retrying."""


class _Refused(Exception):
    """Subscribe not acknowledged: reconnect, no sooner than ``wait`` seconds."""

    def __init__(self, message: str, wait: float = 0.0):
        super().__init__(message)
        self.wait = wait


def _tag(value) -> str:
    """Bounded, printable form of a server-provided code or reason, for logs."""
    return "".join(c for c in _str(value)[:100] if c.isprintable())


def normalize_handle(raw: str) -> str:
    """Email (lowercased) or phone number (digits, optional +). "" for anything else, which must never match."""
    raw = raw.strip() if isinstance(raw, str) else ""
    if re.fullmatch(r"[^@\s]+@[^@\s]+", raw):
        return raw.lower()
    digits = re.sub(r"[ ().-]", "", raw)
    return digits if re.fullmatch(r"\+?[0-9]{7,15}", digits) else ""


def parse_allowlist(raw: str) -> Dict[str, str]:
    """normalized handle -> the entry as written (what the gateway's own allowlist compares against)."""
    out: Dict[str, str] = {}
    ignored = 0
    for part in (raw or "").split(","):
        part = part.strip()
        if part:
            handle = normalize_handle(part)
            if handle:
                out[handle] = part
            else:
                ignored += 1
    if ignored:
        logger.warning("photon2: ignored %d allowlist entries that are not an email or phone number", ignored)
    return out


def _obj(x) -> dict:
    return x if isinstance(x, dict) else {}


def _str(x) -> str:
    return x if isinstance(x, str) else ""


def screen_event(event: dict, *, project_id: str, allowlist: Dict[str, str], recipient: str = "") -> Optional[tuple]:
    """Static allowlist gate. Returns (message, canonical_sender, text, [(attachment_id, is_voice)]) or None.

    Text or attachments (or both, from a group message) are set. Nothing else may reach the model.
    """
    if not isinstance(event, dict) or event.get("type") != "message.received":
        return None
    data = _obj(event.get("data"))
    msg = _obj(data.get("object"))
    if data.get("projectId") != project_id or msg.get("projectId", project_id) != project_id:
        return None
    sent_by, received_by, space = _obj(msg.get("sentBy")), _obj(msg.get("receivedBy")), _obj(msg.get("space"))
    if not all(_str(x.get("id")) for x in (msg, space, received_by)) or not space["id"].strip("."):
        return None  # a space id of only dots would rewrite the /read URL path
    if msg.get("platform") != "imessage" or msg.get("status") != "received":
        return None
    if not all(x.get("platform") == "imessage" for x in (sent_by, received_by, space)):
        return None
    if sent_by.get("kind") != "human" or received_by.get("kind") != "agent":
        return None
    if not sent_by.get("id") or sent_by.get("id") == received_by.get("id"):
        return None
    if space.get("kind") != "direct":
        return None
    if recipient:
        wanted = normalize_handle(recipient)
        if not wanted or normalize_handle(received_by.get("handle", "")) != wanted:
            return None
    handle = normalize_handle(sent_by.get("handle", ""))
    canonical = allowlist.get(handle) if handle else None
    if canonical is None:
        return None
    content = _obj(msg.get("content"))
    parts = content.get("parts") if content.get("type") == "group" else [content]
    texts, attachments, extra = [], [], 0
    for part in map(_obj, parts if isinstance(parts, list) else []):
        kind = part.get("type")
        if kind == "text" and _str(part.get("text")).strip():
            texts.append(part["text"])
        elif kind in ("attachment", "voice") and re.fullmatch(r"\w+", _str(part.get("attachmentId")), re.ASCII):
            if len(attachments) < MAX_ATTACHMENTS:
                # iMessage may also deliver a recording as an attachment carrying voice metadata.
                attachments.append((part["attachmentId"], kind == "voice" or "voice" in _obj(part.get("metadata"))))
            else:
                extra += 1
    if not (texts or attachments):
        return None
    if extra:
        texts.append(f"[{extra} more attachments were not downloaded.]")
    return msg, canonical, "\n".join(texts), attachments


def to_plain(text: str) -> str:
    """Markdown -> plain text. iMessage auto-links bare URLs only, so links keep their target."""
    text = re.sub(r"\(\[[^\]]+\]\((https?://[^)\s]+)\)\)", r"\1", text)  # "([site](url))" citations -> url
    return strip_markdown(text, keep_link_targets=True)


def _creds() -> tuple:
    return (get_scoped_secret("PHOTON2_PROJECT_ID", "").strip(), get_scoped_secret("PHOTON2_API_KEY", "").strip())


def _host(extra: Optional[dict] = None) -> str:
    return ((extra or {}).get("api_host") or get_scoped_secret("PHOTON2_API_HOST", "") or DEFAULT_HOST).rstrip("/")


def _secure_host(host: str) -> bool:
    """The API key goes with every request: https only, plain http just for a local server."""
    try:
        url = urlsplit(host)
        name = url.hostname
    except ValueError:
        return False
    return bool(name) and (url.scheme == "https" or (url.scheme == "http" and name in ("localhost", "127.0.0.1", "::1")))


def _state_path() -> Path:
    return get_hermes_home() / "photon2-state.json"


class _State:
    """Cursor + reply routes (handle/space -> space id + agent user id), one file per profile."""

    def __init__(self, path: Path, project_id: str):
        self.path, self.project_id = path, project_id
        self.cursor, self.routes = 0, {}
        try:
            d = json.loads(path.read_text())
            if not isinstance(d, dict):
                raise ValueError("not an object")
            if d.get("projectId") == project_id:
                cursor, routes = d.get("cursor", 0), d.get("routes", {})
                if type(cursor) is not int or cursor < 0 or not isinstance(routes, dict):
                    raise ValueError("bad cursor or routes")
                self.cursor = cursor
                self.routes = {k: v for k, v in routes.items()
                               if k and isinstance(v, dict) and _str(v.get("space")) and _str(v.get("agent"))}
        except FileNotFoundError:
            pass
        except (OSError, ValueError, RecursionError) as e:
            logger.warning("photon2 state unreadable (%s): starting fresh", type(e).__name__)

    def save(self) -> None:
        try:  # a full disk must not kill the worker or the ack callback; the in-memory cursor still advances
            atomic_json_write(self.path, {"projectId": self.project_id, "cursor": self.cursor, "routes": self.routes},
                              indent=None, mode=0o600)
        except OSError as e:
            logger.warning("photon2 state save failed: %s", type(e).__name__)

    def route(self, target: str) -> Optional[dict]:
        handle = normalize_handle(target)
        return (self.routes.get(target) if target else None) or (self.routes.get(handle) if handle else None)


async def _problem_code(resp) -> str:
    try:
        body = await resp.json(content_type=None)
        code = _str(_obj(body.get("error", body)).get("code"))
    except Exception:
        return ""
    return code if re.fullmatch(r"[A-Z_]{1,64}", code) else ""


async def _post_message(session, host, project_id, key, route, text, *, reply_to=None) -> SendResult:
    """One message. Retries reuse the Idempotency-Key and body, so a send that did land is not repeated."""
    body: Dict[str, Any] = {
        "spaceId": route["space"], "senderId": route["agent"],
        "content": {"type": "text", "format": "plain", "text": text},
    }
    if reply_to:
        body["parentMessageId"] = reply_to
    headers = {"Authorization": f"Bearer {key}", "Idempotency-Key": f"send:{uuid.uuid4().hex}"}
    failed = SendResult(success=False, error="not connected")
    for attempt in range(SEND_ATTEMPTS):
        if attempt:
            await asyncio.sleep(delay)
        if getattr(session, "closed", False):  # disconnected meanwhile
            break
        delay = SEND_RETRY_DELAY * 2 ** attempt
        try:
            async with session.post(f"{host}/v1/projects/{project_id}/messages", json=body, headers=headers,
                                    allow_redirects=False, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status < 300:
                    try:
                        return SendResult(success=True, message_id=(await resp.json()).get("id"))
                    except Exception:
                        return SendResult(success=True)
                code = await _problem_code(resp)
                logger.warning("photon2 send failed: HTTP %d %s", resp.status, code)
                failed = SendResult(success=False, error=f"HTTP {resp.status} {code}".rstrip())
                if not (resp.status in (408, 429) or resp.status >= 500
                        or (resp.status == 409 and code == "IDEMPOTENCY_REQUEST_IN_PROGRESS")):
                    break
                after = resp.headers.get("Retry-After", "")
                if re.fullmatch(r"[0-9]{1,9}", after):
                    if int(after) > SEND_RETRY_AFTER_CAP:
                        if resp.status == 429:  # nothing was accepted: the gateway may send it later
                            failed.retryable, failed.retry_after = True, float(after)
                        break
                    delay = int(after)
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            logger.warning("photon2 send failed: %s", type(e).__name__)
            failed = SendResult(success=False, error=type(e).__name__)
    return failed


async def _send_text(session, host, project_id, key, route, text, *, reply_to=None) -> SendResult:
    """Plain text, split to the API's limit and sent in order."""
    if not text.strip():
        return SendResult(success=False, error="empty message")
    ids: list = []
    for i, chunk in enumerate(BasePlatformAdapter.truncate_message(text, MAX_MESSAGE_LENGTH)):
        res = await _post_message(session, host, project_id, key, route, chunk, reply_to=None if i else reply_to)
        if not res.success:
            if i:  # the head is visible: it must not be sent again
                res.retryable, res.retry_after, res.raw_response = False, None, {"partial_overflow": True}
            return res
        ids.append(res.message_id)
    return SendResult(success=True, message_id=ids[-1], continuation_message_ids=tuple(x for x in ids[:-1] if x))


async def _signal(session, url, key, **kw) -> None:
    """Best-effort typing / read signal: a failure never affects the conversation."""
    if session is None or session.closed:
        return
    try:
        async with session.post(url, headers={"Authorization": f"Bearer {key}"}, allow_redirects=False,
                                timeout=aiohttp.ClientTimeout(total=10), **kw) as resp:
            if resp.status >= 300:
                logger.warning("photon2 %s signal: HTTP %d", "read" if url.endswith("/read") else "typing", resp.status)
    except Exception as e:  # includes RuntimeError from a session closed meanwhile
        logger.debug("photon2 signal: %s", type(e).__name__)


def _attachment_name(resp) -> str:
    """The sender's filename from Content-Disposition, reduced to a short basename; "" when there is none."""
    disposition = resp.content_disposition
    name = clean_attachment_filename(disposition.filename if disposition else None)
    return name.encode("utf-8", "ignore")[-180:].decode("utf-8", "ignore")  # the cache adds a prefix; 255 B limit


def _cache_attachment(data: bytes, mime: str, voice: bool, name: str) -> tuple:
    """(path, mime) in Hermes' media caches."""
    overrides = {"audio/x-caf": ".caf", "image/heic": ".heic", "image/heif": ".heic"}
    if voice:  # an audio/* type is what routes the file into speech-to-text
        mime = mime if mime.startswith("audio/") else "audio/mp4"
        return cache_media_bytes(data, mime, kind_hint="audio", ext_overrides=overrides), mime
    try:
        return cache_media_bytes(data, mime, filename_hint=name, ext_overrides=overrides), mime
    except ValueError:
        if not mime.startswith("image/"):
            raise
        # Not an image the host accepts (TIFF, an error page, ...): keep it as a file, not as vision input.
        path = cache_media_bytes(data, mime, filename_hint=name, kind_hint="document", ext_overrides=overrides)
        return path, "application/octet-stream"


async def _fetch(session, host, project_id, key, attachment_id, voice, budget: list) -> Optional[tuple]:
    """Download one attachment into Hermes' media cache. Returns (path, mime), or None once it is given up on.

    ``budget`` holds the bytes the whole message may still take; concurrent downloads share it.
    """
    url = f"{host}/v1/projects/{project_id}/attachments/{attachment_id}/content"
    what = "voice" if voice else "attachment"
    for attempt in range(FETCH_ATTEMPTS):
        if attempt:
            await asyncio.sleep(FETCH_RETRY_DELAY)
        size, kept = 0, False
        try:
            async with session.get(url, headers={"Authorization": f"Bearer {key}"},
                                   timeout=aiohttp.ClientTimeout(total=60 if voice else 300)) as resp:
                if resp.status == 200:
                    data = bytearray()
                    async for chunk in resp.content.iter_chunked(65536):
                        data += chunk
                        size += len(chunk)
                        budget[0] -= len(chunk)
                        if budget[0] < 0 or (voice and size > VOICE_MAX_BYTES):
                            logger.warning("photon2 %s download: too large", what)
                            return None
                    result = await asyncio.to_thread(
                        _cache_attachment, bytes(data), resp.content_type, voice, _attachment_name(resp))
                    kept = True
                    return result
                logger.warning("photon2 %s download: HTTP %d", what, resp.status)
                if resp.status not in (408, 409, 429) and resp.status < 500:  # 409 = not ready yet
                    return None
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError) as e:
            logger.warning("photon2 %s download: %s", what, type(e).__name__)
        finally:
            if not kept:
                budget[0] += size
    return None


def check_requirements() -> bool:
    return DEPS_AVAILABLE and all(_creds())


def validate_config(config) -> bool:
    return all(_creds())


def is_connected(config) -> bool:
    return all(_creds())


class Photon2Adapter(BasePlatformAdapter):
    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH
    splits_long_messages = True
    SUPPORTS_MESSAGE_EDITING = False  # no edit API: streaming must not leave partial messages behind

    def __init__(self, config: PlatformConfig, sio_factory=None):
        super().__init__(config=config, platform=Platform("photon2"))
        self._project_id, self._key = _creds()
        self._host = _host(config.extra)
        self._allow = parse_allowlist(get_scoped_secret("PHOTON2_ALLOWED_USERS", ""))
        self._recipient = get_scoped_secret("PHOTON2_RECIPIENT", "").strip()
        self._sio_factory = sio_factory or (lambda: socketio.AsyncClient(reconnection=False))
        self._state = _State(_state_path(), self._project_id)
        self._dedup = MessageDeduplicator(max_size=4000, ttl_seconds=48 * 3600)
        self._failures: Dict[int, int] = {}  # seq -> failed dispatch attempts
        self._typing: Dict[str, float] = {}  # chat -> when typing was last sent
        self._read_tasks: set = set()
        self._session = None
        self._task: Optional[asyncio.Task] = None
        self._fatal_task: Optional[asyncio.Task] = None
        self._acked = False  # the current stream session is subscribed

    @property
    def send_path_degraded(self) -> bool:  # publishes "retrying", not "connected", until a subscribe is acked
        return not self._acked

    # -- lifecycle ----------------------------------------------------------

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if not (DEPS_AVAILABLE and self._project_id and self._key):
            logger.warning("[%s] python-socketio/aiohttp or credentials missing", self.name)
            return False
        if not _secure_host(self._host):
            self._set_fatal_error("photon2_insecure_host", "PHOTON2_API_HOST must be https (http only on loopback)",
                                  retryable=False)
            return False
        if not self._allow:
            logger.warning("[%s] PHOTON2_ALLOWED_USERS has no usable entry: every message will be dropped", self.name)
        if self._recipient and not normalize_handle(self._recipient):
            logger.warning("[%s] PHOTON2_RECIPIENT is not an email or phone number: every message will be dropped", self.name)
        if not self._acquire_platform_lock("photon2", self._project_id, "Photon 2.0 project"):
            return False  # another gateway already consumes this project's stream
        try:
            self._session = aiohttp.ClientSession()
            self._mark_connected()
            self._task = asyncio.create_task(self._run())
            self._wire_plugin_handlers(None)
        except BaseException:
            await self.disconnect()
            raise
        return True

    async def disconnect(self) -> None:
        self._running = False
        self._mark_disconnected()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        for task in list(self._read_tasks):
            task.cancel()
        await asyncio.gather(*self._read_tasks, return_exceptions=True)
        if self._session:
            await self._session.close()
            self._session = None
        self._release_platform_lock()

    # -- inbound ------------------------------------------------------------

    async def _run(self) -> None:
        backoff = 1.0
        while self._running:
            wait = 0.0
            try:
                if await self._stream_session():
                    backoff = 1.0
            except asyncio.CancelledError:
                raise
            except _Fatal as e:
                logger.error("[%s] stopping: %s", self.name, e)
                self._set_fatal_error("photon2_fatal", str(e), retryable=False)
                # Detached: the gateway's handler calls disconnect(), which cancels this task.
                self._fatal_task = asyncio.create_task(self._notify_fatal_error())
                return
            except _Refused as e:
                logger.warning("[%s] %s", self.name, e)
                wait = e.wait
            except Exception as e:
                logger.warning("[%s] stream error: %s", self.name, type(e).__name__)
            await asyncio.sleep(max(wait, backoff * (0.5 + random.random())))
            backoff = min(backoff * 2, BACKOFF_MAX)

    async def _stream_session(self) -> bool:
        """One connection: subscribe on connect, process deliveries serially. True if the subscribe was acked."""
        sio = self._sio_factory()
        gone, answered, acked = asyncio.Event(), asyncio.Event(), asyncio.Event()
        queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAX)
        failed: list = []
        overflow = False
        last_queued = self._state.cursor

        def end(*_):
            gone.set()
            answered.set()

        def on_ack(result=None, *_):
            if not isinstance(result, dict) or result.get("ok") is not True:
                err = _obj(_obj(result).get("error"))
                code, wait = err.get("code"), err.get("retryAfterMs")
                if err.get("retryable") is False or code in ("protocol_violation", "unauthorized"):
                    failed.append(_Fatal(f"subscribe refused ({_tag(err.get('reason')) or _tag(code)})"))
                else:
                    wait = min(wait, RETRY_AFTER_CAP * 1000) / 1000 if type(wait) in (int, float) and wait > 0 else 0.0
                    failed.append(_Refused(f"subscribe failed ({_tag(code)})", wait))
                end()
                return
            if result.get("apiVersion") != API_VERSION:
                failed.append(_Fatal("server acknowledged a different apiVersion"))
                end()
                return
            start = result.get("startSeq")
            if self._state.cursor == 0 and type(start) is int and start > 0:
                self._state.cursor = start
                self._state.save()
            acked.set()
            answered.set()
            self._acked = True
            if self._running:  # never revive a disconnected adapter
                self._mark_connected()

        async def on_connect():
            await sio.emit("subscribe", {"startSeq": self._state.cursor, "apiVersion": API_VERSION}, callback=on_ack)

        def on_delivery(event=None, meta=None, *_):
            nonlocal last_queued, overflow
            seq = _obj(meta).get("seq")
            if overflow or type(seq) is not int or seq <= last_queued:
                return
            try:
                queue.put_nowait((event, seq))
                last_queued = seq
            except asyncio.QueueFull:  # take nothing more (no gaps): drain, then reconnect and replay
                overflow = True

        sio.on("connect", on_connect)
        sio.on("disconnect", end)
        sio.on("delivery", on_delivery)
        sio.on("delivery_error", lambda err=None, *_: logger.warning(
            "[%s] delivery_error %s", self.name, _tag(_obj(err).get("code"))))
        sio.on("connect_error", end)

        async def worker():
            while True:
                if overflow and queue.empty():
                    return
                event, seq = await queue.get()
                if seq <= self._state.cursor:
                    continue
                try:
                    await self._handle(event)
                except Exception as e:
                    self._failures[seq] = failed = self._failures.get(seq, 0) + 1
                    if failed < DISPATCH_ATTEMPTS:  # stop before later deliveries; resume from the saved cursor
                        logger.error("[%s] event handling failed: %s", self.name, type(e).__name__)
                        return
                    logger.error("[%s] event handling failed %d times, skipping seq %d: %s",
                                 self.name, failed, seq, type(e).__name__)
                self._failures.pop(seq, None)
                self._state.cursor = seq
                self._state.save()

        def worker_done(task):  # however the worker stops, the session must not stay up idle
            if not task.cancelled() and task.exception():
                logger.error("[%s] worker died: %s", self.name, type(task.exception()).__name__)
            end()

        worker_task = asyncio.create_task(worker())
        worker_task.add_done_callback(worker_done)
        try:
            await sio.connect(
                self._host, socketio_path=f"/v1/projects/{self._project_id}/events/ws",
                transports=["websocket"], headers={"Authorization": f"Bearer {self._key}"},
                wait_timeout=SUBSCRIBE_TIMEOUT)
            try:
                await asyncio.wait_for(answered.wait(), SUBSCRIBE_TIMEOUT)
            except asyncio.TimeoutError:
                raise _Refused("no subscribe ack") from None
            await gone.wait()
        finally:
            self._acked = False
            if acked.is_set() and self._running:
                self._mark_degraded()
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)
            try:
                await sio.disconnect()
            except Exception:
                pass
        if failed:
            raise failed[0]
        return acked.is_set()

    async def _handle(self, event: dict) -> None:
        try:
            hit = screen_event(event, project_id=self._project_id, allowlist=self._allow, recipient=self._recipient)
        except Exception as e:  # malformed input must never block the stream
            logger.warning("[%s] event screening failed: %s", self.name, type(e).__name__)
            return
        if hit is None:
            logger.debug("[%s] event %s dropped by allowlist/filter", self.name, _str(_obj(event).get("id"))[:64])
            return
        msg, sender, text, attachments = hit
        msg_id = msg["id"]
        if self._dedup.contains(msg_id):
            return
        task = asyncio.create_task(_signal(  # "Read" as soon as Hermes has it, without delaying the turn
            self._session, f"{self._host}/v1/projects/{self._project_id}/spaces/{quote(msg['space']['id'], safe='')}/read", self._key,
            params={"actorId": msg["receivedBy"]["id"]}))
        self._read_tasks.add(task)
        task.add_done_callback(self._read_tasks.discard)
        # Before the dedup mark: a disconnect mid-download must leave the event replayable.
        budget = [MEDIA_MAX_BYTES]
        fetched = await asyncio.gather(*(
            _fetch(self._session, self._host, self._project_id, self._key, attachment_id, voice, budget)
            for attachment_id, voice in attachments))
        media, notes = [], []
        for result, (_, voice) in zip(fetched, attachments):
            if result:
                path, mime = result
                media.append((path, mime, MessageType.VOICE if voice else {
                    "image": MessageType.PHOTO, "video": MessageType.VIDEO, "audio": MessageType.AUDIO,
                }.get(mime.partition("/")[0], MessageType.DOCUMENT)))
            elif voice:
                notes.append("[The user sent a voice message, but it could not be downloaded. Ask them to resend it or type it.]")
            else:
                notes.append("[The user sent an attachment, but it could not be downloaded. Ask them to resend it.]")
        text = "\n".join(x for x in (text, *notes) if x)
        # The host's convention is the first file's kind. Voice wins: under DOCUMENT it would never be transcribed.
        kinds = [kind for _, _, kind in media]
        message_type = MessageType.VOICE if MessageType.VOICE in kinds else (kinds or [MessageType.TEXT])[0]
        space, agent = msg["space"]["id"], msg["receivedBy"]["id"]
        route = {"space": space, "agent": agent}
        self._state.routes[space] = route
        self._state.routes[normalize_handle(sender)] = route
        source = self.build_source(chat_id=space, chat_type="dm", user_id=sender, message_id=msg_id)
        try:
            ts = datetime.fromisoformat(msg["createdAt"].replace("Z", "+00:00"))
        except (KeyError, ValueError, AttributeError):
            ts = datetime.now(tz=timezone.utc)
        inbound = MessageEvent(
            text=text, message_type=message_type, source=source, message_id=msg_id,
            media_urls=[path for path, _, _ in media], media_types=[mime for _, mime, _ in media],
            raw_message=None, timestamp=ts)
        if self._dedup.is_duplicate(msg_id):  # claim
            return
        try:
            await self.handle_message(inbound)
        except BaseException:  # a failed or cancelled handoff must stay replayable
            self._dedup.discard(msg_id)
            raise

    # -- outbound -----------------------------------------------------------

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: Optional[dict] = None) -> SendResult:
        route = self._state.route(chat_id)
        if route is None:
            return SendResult(success=False, error="no route: the recipient must text the line first")
        if self._session is None or self._session.closed:
            return SendResult(success=False, error="not connected")
        return await _send_text(self._session, self._host, self._project_id, self._key, route,
                                self.format_message(content), reply_to=reply_to)

    def _send_retry_is_final(self, result: SendResult) -> bool:
        # _post_message already retried under one key: a resend or plain-text fallback would be a new message.
        return not result.retryable

    async def _set_typing(self, chat_id: str, active: bool) -> None:
        route = self._state.route(chat_id)
        if route and self._session:
            await _signal(self._session, f"{self._host}/v1/projects/{self._project_id}/messages", self._key, json={
                "spaceId": route["space"], "senderId": route["agent"], "content": {"type": "typing", "active": active}})

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        now = time.monotonic()
        if now - self._typing.get(chat_id, -TYPING_REFRESH) >= TYPING_REFRESH:
            self._typing[chat_id] = now
            await self._set_typing(chat_id, True)

    async def stop_typing(self, chat_id: str) -> None:
        if self._typing.pop(chat_id, None) is not None:
            await self._set_typing(chat_id, False)

    def format_message(self, content: str) -> str:
        return to_plain(content)

    async def get_chat_info(self, chat_id: str) -> dict:
        return {"name": chat_id, "type": "dm"}


# -- registration -------------------------------------------------------------


def _env_enablement() -> Optional[dict]:
    if not all(_creds()):
        return None
    return seed_extra_from_env((("PHOTON2_API_HOST", "api_host", lambda v: v.rstrip("/")),),
                               home_env="PHOTON2_HOME_CHANNEL")


async def _standalone_send(pconfig, chat_id, message, *, thread_id=None, media_files=None, force_document=False) -> dict:
    project_id, key = _creds()
    if not (DEPS_AVAILABLE and project_id and key):
        return send_error("photon2 standalone send: not configured")
    route = _State(_state_path(), project_id).route(chat_id)
    if route is None:
        return send_error("photon2 standalone send: no route, the recipient must text the line first")
    host = _host(getattr(pconfig, "extra", None))
    if not _secure_host(host):
        return send_error("photon2 standalone send: PHOTON2_API_HOST must be https (http only on loopback)")
    async with aiohttp.ClientSession() as session:
        res = await _send_text(session, host, project_id, key, route, to_plain(message))
    if not res.success:
        return send_error(f"photon2 send failed: {res.error}")
    return {"success": True, "platform": "photon2", "chat_id": chat_id, "message_id": res.message_id}


def register(ctx) -> None:
    ctx.register_platform(
        name="photon2", label="iMessage (Photon 2.0)",
        adapter_factory=lambda cfg: Photon2Adapter(cfg),
        dashboard_description="Chat with Hermes over iMessage through a Photon 2.0 project (text, voice messages, attachments).",
        check_fn=check_requirements, validate_config=validate_config, is_connected=is_connected,
        required_env=["PHOTON2_PROJECT_ID", "PHOTON2_API_KEY", "PHOTON2_ALLOWED_USERS"],
        install_hint="python-socketio[asyncio_client] and aiohttp (already in Hermes' full environment)",
        env_enablement_fn=_env_enablement,
        cron_deliver_env_var="PHOTON2_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        target_ref_syntax_fn=parse_nonempty,
        allowed_users_env="PHOTON2_ALLOWED_USERS",
        allowlist_suppresses_pairing=True,  # strangers get silence, not a pairing code
        max_message_length=MAX_MESSAGE_LENGTH, emoji="💬",
        pii_safe=True,  # phone numbers / emails: redact session descriptions before they reach the LLM
        platform_hint=(
            "You are chatting over iMessage. Plain text only, no markdown. Keep replies short and conversational."
        ))
