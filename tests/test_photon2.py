"""Event filtering, cursor/route persistence and reply building against a fake stream and a fake HTTP API.

Run inside a Hermes checkout's environment:  PYTHONPATH=<repo>:<hermes> python -m pytest tests -q
"""
import asyncio
import sys
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from gateway.config import PlatformConfig  # noqa: E402
from photon2 import adapter as mod  # noqa: E402

PROJECT = "pho_prj_test"
AGENT = {"id": "pho_usr_agent", "platform": "imessage", "kind": "agent", "handle": "+15550000000"}
PHONE, EMAIL = "+15551234567", "Me@Example.com"  # EMAIL as written in the allowlist; senders vary the case


def event(msg_id="pho_msg_1", handle=PHONE, kind="human", space_kind="direct", content=None, project=PROJECT, receiver=AGENT):
    sender = {"id": "pho_usr_" + handle, "platform": "imessage", "kind": kind, "handle": handle}
    return {"id": "evt_" + msg_id, "type": "message.received", "apiVersion": mod.API_VERSION, "data": {
        "projectId": project,
        "object": {"id": msg_id, "projectId": project, "platform": "imessage", "status": "received",
                   "createdAt": "2026-12-22T10:00:00Z",
                   "space": {"id": "pho_spc_" + handle, "platform": "imessage", "kind": space_kind},
                   "sentBy": sender, "receivedBy": receiver,
                   "content": content or {"type": "text", "format": "plain", "text": "hi"}}}}


@pytest.fixture(autouse=True)
def _platform():
    from gateway.config import Platform
    Platform._add_pseudo_member("photon2")  # what the plugin registry does once register() has run


ALLOW = mod.parse_allowlist(f"{PHONE}, {EMAIL}")


@pytest.mark.parametrize("ev,ok", [
    (event(), True),
    (event(handle="me@example.COM"), True),                    # email, different case
    (event(handle="+15559999999"), False),                     # unknown sender
    (event(kind="agent"), False),                              # not a human
    (event(space_kind="group"), False),                        # not a direct space
    (event(project="pho_prj_other"), False),                   # other project
    (event(content={"type": "attachment", "attachmentId": "a"}), False),
    (event(content={"type": "voice", "attachmentId": "pho_att_1"}), True),
    (event(content={"type": "attachment", "attachmentId": "pho_att_1", "metadata": {"voice": {}}}), True),
    (event(content={"type": "voice", "attachmentId": "../messages"}), False),
    (event(handle="+15559999999", content={"type": "voice", "attachmentId": "pho_att_1"}), False),
    (event(receiver={**AGENT, "kind": "human"}), False),
    ({**event(), "type": "message.read"}, False),
])
def test_screen(ev, ok):
    assert (mod.screen_event(ev, project_id=PROJECT, allowlist=ALLOW) is not None) is ok


def test_recipient_filter():
    assert mod.screen_event(event(), project_id=PROJECT, allowlist=ALLOW, recipient="+19990000000") is None
    assert mod.screen_event(event(), project_id=PROJECT, allowlist=ALLOW, recipient=AGENT["handle"])


class FakeSio:
    """Delivers a scripted stream right after the subscribe ack, then disconnects."""
    script: list = []
    subscribed: list = []

    def __init__(self):
        self.h = {}

    def on(self, name, fn):
        self.h[name] = fn

    async def connect(self, url, **kw):
        assert kw["transports"] == ["websocket"] and kw["headers"]["Authorization"] == "Bearer pho_sk_x"
        assert kw["socketio_path"] == f"/v1/projects/{PROJECT}/events/ws"
        await self.h["connect"]()

    async def emit(self, name, data, callback=None):
        FakeSio.subscribed.append((name, data))
        callback({"ok": True, "apiVersion": data["apiVersion"], "startSeq": 0})
        for seq, ev in FakeSio.script:
            self.h["delivery"](ev, {"seq": seq})
        asyncio.get_running_loop().call_later(0.2, lambda: self.h["disconnect"]())

    async def disconnect(self):
        pass


def test_stream_and_reply(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("PHOTON2_PROJECT_ID", PROJECT)
    monkeypatch.setenv("PHOTON2_API_KEY", "pho_sk_x")
    monkeypatch.setenv("PHOTON2_ALLOWED_USERS", f"{PHONE},{EMAIL}")
    sent = []

    async def post(request):
        sent.append((request.headers, await request.json()))
        return web.json_response({"id": "pho_msg_out"}, status=202)

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        async with TestServer(app) as server:
            monkeypatch.setenv("PHOTON2_API_HOST", str(server.make_url("")))
            FakeSio.script = [
                (5, event("m1", handle="me@example.com")),
                (6, event("m2", handle="+15559999999")),  # stranger: must never reach the model
            ]
            ad = mod.Photon2Adapter(PlatformConfig(enabled=True), sio_factory=FakeSio)
            got = []

            async def capture(ev):
                got.append(ev)
            ad.handle_message = capture
            ad._running = True
            ad._session = mod.aiohttp.ClientSession()
            await ad._stream_session()

            assert FakeSio.subscribed[0] == ("subscribe", {"startSeq": 0, "apiVersion": mod.API_VERSION})
            assert [(e.message_id, e.source.user_id, e.text) for e in got] == [("m1", EMAIL, "hi")]
            assert ad._state.cursor == 6  # saved after the stranger's event too (skipped, not replayed)

            # reply to the inbound space, then a handle-addressed (home channel) send, then a second reply
            r1 = await ad.send("pho_spc_me@example.com", "ok", reply_to="m1")
            r2 = await ad.send(EMAIL.upper(), "**Yes** ([x.com](https://x.com/a)), [docs](https://y.z/b)", reply_to="m1")
            assert r1.success and r1.message_id == "pho_msg_out" and r2.success
            await ad._session.close()

            h1, b1 = sent[0]
            assert h1["Authorization"] == "Bearer pho_sk_x" and h1["Idempotency-Key"] == "reply:m1"
            assert b1 == {"spaceId": "pho_spc_me@example.com", "senderId": "pho_usr_agent", "parentMessageId": "m1",
                          "content": {"type": "text", "format": "plain", "text": "ok"}}
            assert sent[1][1]["content"]["text"] == "Yes https://x.com/a, docs\nhttps://y.z/b"
            assert sent[1][0]["Idempotency-Key"].startswith("send:")

            # cursor + routes survive a restart; resubscribe resumes from the saved cursor
            assert mod._State(mod._state_path(), PROJECT).cursor == 6
            FakeSio.script, FakeSio.subscribed = [], []
            ad2 = mod.Photon2Adapter(PlatformConfig(enabled=True), sio_factory=FakeSio)
            ad2.handle_message = capture
            await ad2._stream_session()
            assert FakeSio.subscribed[0][1]["startSeq"] == 6

    asyncio.run(run())


def test_typing_and_read(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("PHOTON2_PROJECT_ID", PROJECT)
    monkeypatch.setenv("PHOTON2_API_KEY", "pho_sk_x")
    monkeypatch.setenv("PHOTON2_ALLOWED_USERS", PHONE)
    calls = []

    async def read(request):
        calls.append(("read", request.match_info["id"], request.query["actorId"]))
        return web.Response(status=500)  # must not affect the turn

    async def post(request):
        body = await request.json()
        calls.append((body["spaceId"], body["senderId"], body["content"]))
        return web.json_response({}, status=202)

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/spaces/{{id}}/read", read)
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        async with TestServer(app) as server:
            monkeypatch.setenv("PHOTON2_API_HOST", str(server.make_url("")))
            ad = mod.Photon2Adapter(PlatformConfig(enabled=True), sio_factory=FakeSio)
            got = []

            async def capture(ev):
                got.append(ev)
            ad.handle_message = capture
            space = "pho_spc_" + PHONE
            async with mod.aiohttp.ClientSession() as ad._session:
                await ad._handle(event("s1", handle="+15559999999"))  # stranger: no receipt
                await ad._handle(event("t1"))
                await asyncio.gather(*ad._read_tasks)
                await ad.send_typing(space)
                await ad.send_typing(space)  # within the refresh window
                await ad.stop_typing(space)
                await ad.stop_typing(space)  # already stopped
            assert len(got) == 1
            assert calls == [("read", space, "pho_usr_agent"),
                             (space, "pho_usr_agent", {"type": "typing", "active": True}),
                             (space, "pho_usr_agent", {"type": "typing", "active": False})]

    asyncio.run(run())


def test_voice(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("PHOTON2_PROJECT_ID", PROJECT)
    monkeypatch.setenv("PHOTON2_API_KEY", "pho_sk_x")
    monkeypatch.setenv("PHOTON2_ALLOWED_USERS", PHONE)
    monkeypatch.setattr(mod, "VOICE_RETRY_DELAY", 0)
    audio, calls = b"\x00\x00\x00\x18ftypM4A " + b"\x00" * 64, []

    async def content(request):
        assert request.headers["Authorization"] == "Bearer pho_sk_x"
        calls.append(request.match_info["id"])
        if request.match_info["id"] == "gone":
            return web.Response(status=404)
        if len(calls) == 1:
            return web.Response(status=409)  # not ready yet
        return web.Response(body=audio, content_type="application/octet-stream")

    async def run():
        app = web.Application()
        app.router.add_get(f"/v1/projects/{PROJECT}/attachments/{{id}}/content", content)
        async with TestServer(app) as server:
            monkeypatch.setenv("PHOTON2_API_HOST", str(server.make_url("")))
            ad = mod.Photon2Adapter(PlatformConfig(enabled=True), sio_factory=FakeSio)
            got = []

            async def capture(ev):
                got.append(ev)
            ad.handle_message = capture
            async with mod.aiohttp.ClientSession() as ad._session:
                await ad._handle(event("v1", content={"type": "voice", "attachmentId": "ok"}))
                await ad._handle(event("v2", content={"type": "voice", "attachmentId": "gone"}))
            assert calls == ["ok", "ok", "gone"]  # 409 retried, 404 not
            ok, failed = got
            assert ok.message_type == mod.MessageType.VOICE and ok.media_types == ["audio/mp4"]
            assert Path(ok.media_urls[0]).read_bytes() == audio
            assert failed.message_type == mod.MessageType.TEXT and "could not be downloaded" in failed.text

    asyncio.run(run())


def test_unrouted_send_fails(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("PHOTON2_PROJECT_ID", PROJECT)
    monkeypatch.setenv("PHOTON2_API_KEY", "pho_sk_x")
    ad = mod.Photon2Adapter(PlatformConfig(enabled=True), sio_factory=FakeSio)
    res = asyncio.run(ad.send("+15551234567", "x"))
    assert not res.success
