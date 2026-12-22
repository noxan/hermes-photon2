"""Photon 2.0 iMessage adapter (text, plus inbound voice messages): Socket.IO event stream in, REST sendMessage out.

Env (profile-scoped): PHOTON2_PROJECT_ID, PHOTON2_API_KEY, PHOTON2_ALLOWED_USERS (E.164 and/or emails),
PHOTON2_HOME_CHANNEL (+ _NAME), PHOTON2_RECIPIENT (optional agent handle), PHOTON2_API_HOST.
Never logs keys, message text, handles or names.
"""

import asyncio
import json
import logging
import os
import random
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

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
from gateway.platforms.event import MessageEvent, MessageType
from gateway.platforms.media_cache import cache_media_bytes
from gateway.platforms.helpers import MessageDeduplicator, strip_markdown
from gateway.platforms.send_targets import parse_nonempty
from hermes_constants import get_hermes_home

logger = logging.getLogger(__name__)

API_VERSION = "2026-07-01"
DEFAULT_HOST = "https://api.photon.codes"
MAX_MESSAGE_LENGTH = 4000
QUEUE_MAX = 128
SUBSCRIBE_TIMEOUT = 10
BACKOFF_MAX = 60
TYPING_REFRESH = 10  # Hermes asks every 2 s; the bubble lasts longer than that
VOICE_MAX_BYTES = 25 * 1024 * 1024
VOICE_ATTEMPTS = 4
VOICE_RETRY_DELAY = 5  # what ATTACHMENT_NOT_READY asks for in Retry-After


class _Fatal(Exception):
    """Unrecoverable (bad API version, protocol error): stop instead of retrying."""


def normalize_handle(raw: str) -> str:
    """Emails compare case-insensitively; phone numbers keep only a leading + and digits."""
    raw = (raw or "").strip()
    if "@" in raw:
        return raw.lower()
    return ("+" if raw.startswith("+") else "") + re.sub(r"\D", "", raw)


def parse_allowlist(raw: str) -> Dict[str, str]:
    """normalized handle -> the entry as written (what the gateway's own allowlist compares against)."""
    out: Dict[str, str] = {}
    for part in (raw or "").split(","):
        part = part.strip()
        if part:
            out[normalize_handle(part)] = part
    return out


def screen_event(event: dict, *, project_id: str, allowlist: Dict[str, str], recipient: str = "") -> Optional[tuple]:
    """Static allowlist gate. Returns (message, canonical_sender, text, voice_attachment_id) or None.

    Exactly one of text / voice_attachment_id is set. Nothing else may reach the model.
    """
    if not isinstance(event, dict) or event.get("type") != "message.received":
        return None
    data = event.get("data") or {}
    msg = data.get("object") or {}
    if data.get("projectId") != project_id or msg.get("projectId", project_id) != project_id:
        return None
    sent_by, received_by, space = msg.get("sentBy") or {}, msg.get("receivedBy") or {}, msg.get("space") or {}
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
    if recipient and normalize_handle(received_by.get("handle", "")) != normalize_handle(recipient):
        return None
    canonical = allowlist.get(normalize_handle(sent_by.get("handle", "")))
    if canonical is None:
        return None
    content = msg.get("content") or {}
    if content.get("type") == "text" and (content.get("text") or "").strip():
        return msg, canonical, content["text"], None
    # iMessage may also deliver a recording as an attachment carrying voice metadata.
    is_voice = content.get("type") == "voice" or (
        content.get("type") == "attachment" and "voice" in (content.get("metadata") or {}))
    if is_voice and re.fullmatch(r"\w+", content.get("attachmentId") or ""):
        return msg, canonical, "", content["attachmentId"]
    return None


def to_plain(text: str) -> str:
    """Markdown -> plain text. iMessage auto-links bare URLs only, so links keep their target."""
    text = re.sub(r"\(\[[^\]]+\]\((https?://[^)\s]+)\)\)", r"\1", text)  # "([site](url))" citations -> url
    return strip_markdown(text, keep_link_targets=True)


def _creds() -> tuple:
    return (get_scoped_secret("PHOTON2_PROJECT_ID", "").strip(), get_scoped_secret("PHOTON2_API_KEY", "").strip())


def _host(extra: Optional[dict] = None) -> str:
    return ((extra or {}).get("api_host") or get_scoped_secret("PHOTON2_API_HOST", "") or DEFAULT_HOST).rstrip("/")


def _state_path() -> Path:
    return get_hermes_home() / "photon2-state.json"


class _State:
    """Cursor + reply routes (handle/space -> space id + agent user id), one file per profile."""

    def __init__(self, path: Path, project_id: str):
        self.path, self.project_id = path, project_id
        self.cursor, self.routes = 0, {}
        try:
            d = json.loads(path.read_text())
            if d.get("projectId") == project_id:
                self.cursor, self.routes = int(d.get("cursor", 0)), dict(d.get("routes", {}))
        except (OSError, ValueError, TypeError):
            pass

    def save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"projectId": self.project_id, "cursor": self.cursor, "routes": self.routes}))
        os.chmod(tmp, 0o600)
        tmp.replace(self.path)

    def route(self, target: str) -> Optional[dict]:
        return self.routes.get(target) or self.routes.get(normalize_handle(target))


async def _post_message(session, host, project_id, key, route, text, *, reply_to=None, idem=None) -> SendResult:
    body: Dict[str, Any] = {
        "spaceId": route["space"], "senderId": route["agent"],
        "content": {"type": "text", "format": "plain", "text": text},
    }
    if reply_to:
        body["parentMessageId"] = reply_to
    headers = {"Authorization": f"Bearer {key}", "Idempotency-Key": idem or f"send:{uuid.uuid4().hex}"}
    try:
        async with session.post(f"{host}/v1/projects/{project_id}/messages", json=body, headers=headers,
                                timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status < 300:
                try:
                    return SendResult(success=True, message_id=(await resp.json()).get("id"))
                except Exception:
                    return SendResult(success=True)
            logger.warning("photon2 send failed: HTTP %d", resp.status)
            return SendResult(success=False, error=f"HTTP {resp.status}", retryable=resp.status in (408, 429) or resp.status >= 500)
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
        return SendResult(success=False, error=type(e).__name__, retryable=True)


async def _signal(session, url, key, **kw) -> None:
    """Best-effort typing / read signal: a failure never affects the conversation."""
    try:
        async with session.post(url, headers={"Authorization": f"Bearer {key}"},
                                timeout=aiohttp.ClientTimeout(total=10), **kw) as resp:
            if resp.status >= 300:
                logger.warning("photon2 %s signal: HTTP %d", "read" if url.endswith("/read") else "typing", resp.status)
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
        logger.debug("photon2 signal: %s", type(e).__name__)


async def _fetch_voice(session, host, project_id, key, attachment_id) -> Optional[tuple]:
    """Download a voice message into Hermes' audio cache. Returns (path, mime), or None once it is given up on."""
    url = f"{host}/v1/projects/{project_id}/attachments/{attachment_id}/content"
    for attempt in range(VOICE_ATTEMPTS):
        if attempt:
            await asyncio.sleep(VOICE_RETRY_DELAY)
        try:
            async with session.get(url, headers={"Authorization": f"Bearer {key}"},
                                   timeout=aiohttp.ClientTimeout(total=60)) as resp:
                if resp.status == 200:
                    data = bytearray()
                    async for chunk in resp.content.iter_chunked(65536):
                        data += chunk
                        if len(data) > VOICE_MAX_BYTES:
                            logger.warning("photon2 voice download: too large")
                            return None
                    # An audio/* type is what routes the file into speech-to-text.
                    mime = resp.content_type if resp.content_type.startswith("audio/") else "audio/mp4"
                    path = await asyncio.to_thread(cache_media_bytes, bytes(data), mime, kind_hint="audio",
                                                   ext_overrides={"audio/x-caf": ".caf"})
                    return path, mime
                logger.warning("photon2 voice download: HTTP %d", resp.status)
                if resp.status not in (408, 409, 429) and resp.status < 500:  # 409 = not ready yet
                    return None
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError) as e:
            logger.warning("photon2 voice download: %s", type(e).__name__)
    return None


def check_requirements() -> bool:
    return DEPS_AVAILABLE and all(_creds())


def validate_config(config) -> bool:
    return all(_creds())


def is_connected(config) -> bool:
    return all(_creds())


class Photon2Adapter(BasePlatformAdapter):
    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH

    def __init__(self, config: PlatformConfig, sio_factory=None):
        super().__init__(config=config, platform=Platform("photon2"))
        self._project_id, self._key = _creds()
        self._host = _host(config.extra)
        self._allow = parse_allowlist(get_scoped_secret("PHOTON2_ALLOWED_USERS", ""))
        self._recipient = get_scoped_secret("PHOTON2_RECIPIENT", "").strip()
        self._sio_factory = sio_factory or (lambda: socketio.AsyncClient(reconnection=False))
        self._state = _State(_state_path(), self._project_id)
        self._dedup = MessageDeduplicator(max_size=4000, ttl_seconds=48 * 3600)
        self._replied: set = set()
        self._typing: Dict[str, float] = {}  # chat -> when typing was last sent
        self._read_tasks: set = set()
        self._session = None
        self._task: Optional[asyncio.Task] = None

    # -- lifecycle ----------------------------------------------------------

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if not (DEPS_AVAILABLE and self._project_id and self._key):
            logger.warning("[%s] python-socketio/aiohttp or credentials missing", self.name)
            return False
        if not self._allow:
            logger.warning("[%s] PHOTON2_ALLOWED_USERS is empty: every message will be dropped", self.name)
        self._session = aiohttp.ClientSession()
        self._task = asyncio.create_task(self._run())
        self._mark_connected()
        self._wire_plugin_handlers(None)
        return True

    async def disconnect(self) -> None:
        self._running = False
        self._mark_disconnected()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._session:
            await self._session.close()
            self._session = None

    # -- inbound ------------------------------------------------------------

    async def _run(self) -> None:
        backoff = 1.0
        while self._running:
            try:
                await self._stream_session()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except _Fatal as e:
                logger.error("[%s] stopping: %s", self.name, e)
                self._set_fatal_error("photon2_fatal", str(e), retryable=False)
                return
            except Exception as e:
                logger.warning("[%s] stream error: %s", self.name, type(e).__name__)
            await asyncio.sleep(backoff * (0.5 + random.random()))
            backoff = min(backoff * 2, BACKOFF_MAX)

    async def _stream_session(self) -> None:
        """One connection: subscribe on connect, process deliveries serially, return when it ends."""
        sio = self._sio_factory()
        gone, acked = asyncio.Event(), asyncio.Event()
        queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAX)
        fatal: list = []
        last_queued = self._state.cursor

        def on_ack(result):
            if not isinstance(result, dict) or not result.get("ok"):
                code = ((result or {}).get("error") or {}).get("code") if isinstance(result, dict) else None
                if code == "protocol_violation":
                    fatal.append(f"subscribe refused ({(result['error'].get('reason') or code)})")
                gone.set()
                return
            if result.get("apiVersion") != API_VERSION:
                fatal.append("server acknowledged a different apiVersion")
                gone.set()
                return
            start = result.get("startSeq") or 0
            if self._state.cursor == 0 and start > 0:
                self._state.cursor = start
                self._state.save()
            acked.set()

        async def on_connect():
            await sio.emit("subscribe", {"startSeq": self._state.cursor, "apiVersion": API_VERSION}, callback=on_ack)

        def on_delivery(event, meta=None):
            nonlocal last_queued
            seq = (meta or {}).get("seq")
            if not isinstance(seq, int) or seq <= last_queued:
                return
            try:
                queue.put_nowait((event, seq))
                last_queued = seq
            except asyncio.QueueFull:
                gone.set()  # reconnect, replay from the saved cursor

        sio.on("connect", on_connect)
        sio.on("disconnect", lambda *a: gone.set())
        sio.on("delivery", on_delivery)
        sio.on("delivery_error", lambda err=None: logger.warning("[%s] delivery_error %s", self.name, (err or {}).get("code")))
        sio.on("connect_error", lambda *a: gone.set())

        async def worker():
            while True:
                event, seq = await queue.get()
                if seq <= self._state.cursor:
                    continue
                try:
                    await self._handle(event)
                except Exception as e:  # stop before later deliveries; resume from the saved cursor
                    logger.error("[%s] event handling failed: %s", self.name, type(e).__name__)
                    gone.set()
                    return
                self._state.cursor = seq
                self._state.save()

        worker_task = asyncio.create_task(worker())
        try:
            await sio.connect(
                self._host, socketio_path=f"/v1/projects/{self._project_id}/events/ws",
                transports=["websocket"], headers={"Authorization": f"Bearer {self._key}"})
            try:
                await asyncio.wait_for(acked.wait(), SUBSCRIBE_TIMEOUT)
            except asyncio.TimeoutError:
                pass
            await gone.wait()
        finally:
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)
            try:
                await sio.disconnect()
            except Exception:
                pass
        if fatal:
            raise _Fatal(fatal[0])

    async def _handle(self, event: dict) -> None:
        hit = screen_event(event, project_id=self._project_id, allowlist=self._allow, recipient=self._recipient)
        if hit is None:
            logger.debug("[%s] event %s dropped by allowlist/filter", self.name, (event or {}).get("id"))
            return
        msg, sender, text, voice_id = hit
        msg_id = msg["id"]
        task = asyncio.create_task(_signal(  # "Read" as soon as Hermes has it, without delaying the turn
            self._session, f"{self._host}/v1/projects/{self._project_id}/spaces/{msg['space']['id']}/read", self._key,
            params={"actorId": msg["receivedBy"]["id"]}))
        self._read_tasks.add(task)
        task.add_done_callback(self._read_tasks.discard)
        # Before the dedup mark: a disconnect mid-download must leave the event replayable.
        voice = await _fetch_voice(self._session, self._host, self._project_id, self._key, voice_id) if voice_id else None
        if voice_id and voice is None:
            text = "[The user sent a voice message, but it could not be downloaded. Ask them to resend it or type it.]"
        if self._dedup.is_duplicate(msg_id):
            return
        space, agent = msg["space"]["id"], msg["receivedBy"]["id"]
        route = {"space": space, "agent": agent}
        self._state.routes[space] = route
        self._state.routes[normalize_handle(sender)] = route
        source = self.build_source(chat_id=space, chat_type="dm", user_id=sender, message_id=msg_id)
        try:
            ts = datetime.fromisoformat(msg["createdAt"].replace("Z", "+00:00"))
        except (KeyError, ValueError, AttributeError):
            ts = datetime.now(tz=timezone.utc)
        await self.handle_message(MessageEvent(
            text=text, message_type=MessageType.VOICE if voice else MessageType.TEXT, source=source, message_id=msg_id,
            media_urls=[voice[0]] if voice else [], media_types=[voice[1]] if voice else [],
            raw_message=None, timestamp=ts))

    # -- outbound -----------------------------------------------------------

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: Optional[dict] = None) -> SendResult:
        route = self._state.route(chat_id)
        if route is None:
            return SendResult(success=False, error="no route: the recipient must text the line first")
        idem = None
        if reply_to and reply_to not in self._replied:  # one reply:<id> key per inbound; later sends are new
            self._replied.add(reply_to)
            idem = f"reply:{reply_to}"
        return await _post_message(self._session, self._host, self._project_id, self._key, route, self.format_message(content),
                                   reply_to=reply_to, idem=idem)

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
    async with aiohttp.ClientSession() as session:
        res = await _post_message(session, _host(getattr(pconfig, "extra", None)), project_id, key, route,
                                 to_plain(message))
    if not res.success:
        return send_error(f"photon2 send failed: {res.error}")
    return {"success": True, "platform": "photon2", "chat_id": chat_id, "message_id": res.message_id}


def register(ctx) -> None:
    ctx.register_platform(
        name="photon2", label="iMessage (Photon 2.0)",
        adapter_factory=lambda cfg: Photon2Adapter(cfg),
        dashboard_description="Chat with Hermes over iMessage through a Photon 2.0 project (text, inbound voice messages).",
        check_fn=check_requirements, validate_config=validate_config, is_connected=is_connected,
        required_env=["PHOTON2_PROJECT_ID", "PHOTON2_API_KEY", "PHOTON2_ALLOWED_USERS"],
        install_hint="python-socketio[asyncio_client] and aiohttp (already in Hermes' full environment)",
        env_enablement_fn=_env_enablement,
        cron_deliver_env_var="PHOTON2_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        target_ref_syntax_fn=parse_nonempty,
        allowed_users_env="PHOTON2_ALLOWED_USERS",
        max_message_length=MAX_MESSAGE_LENGTH, emoji="💬",
        pii_safe=False,
        platform_hint=(
            "You are chatting over iMessage. Plain text only, no markdown. Keep replies short and conversational."
        ))
