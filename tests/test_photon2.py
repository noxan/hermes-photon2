"""Event filtering, cursor/route persistence and reply building against a fake stream and a fake HTTP API.

Run inside a Hermes checkout's environment:  PYTHONPATH=<repo>:<hermes> python -m pytest tests -q
"""
import asyncio
import json
import os
import re
import sys
import time
import wave
from pathlib import Path
from types import SimpleNamespace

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
    (event(content={"type": "attachment", "attachmentId": "a"}), True),
    (event(content={"type": "attachment", "attachmentId": "é"}), False),                 # ascii ids only
    (event(content={"type": "group", "parts": [{"type": "attachment", "attachmentId": "../x"}, 5]}), False),
    (event(content={"type": "group", "parts": "x"}), False),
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


@pytest.mark.parametrize("entry", ["*", "me", "sam.example.com", "+12"])
def test_non_handle_entry_admits_nobody(entry):
    allow = mod.parse_allowlist(f"{entry}, {PHONE}")
    assert list(allow.values()) == [PHONE]
    for handle in (None, "", "unknown", "stranger", 5):
        assert mod.screen_event(event() | {"data": {"projectId": PROJECT, "object": {
            **event()["data"]["object"], "sentBy": {**event()["data"]["object"]["sentBy"], "handle": handle}}}},
            project_id=PROJECT, allowlist=allow) is None
    assert mod.normalize_handle("+1 (555) 123-4567") == PHONE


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
            ad = mod.Photon2Adapter(_config(), sio_factory=FakeSio)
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
            r1 = await ad.send("pho_spc_me@example.com", "ok", reply_to="pho_msg_1")
            r2 = await ad.send(EMAIL.upper(), "**Yes** ([x.com](https://x.com/a)), [docs](https://y.z/b)", reply_to="pho_msg_1")
            assert r1.success and r1.message_id == "pho_msg_out" and r2.success
            await ad._session.close()

            h1, b1 = sent[0]
            assert h1["Authorization"] == "Bearer pho_sk_x" and h1["Idempotency-Key"].startswith("send:")
            assert b1 == {"spaceId": "pho_spc_me@example.com", "senderId": "pho_usr_agent", "parentMessageId": "pho_msg_1",
                          "content": {"type": "text", "format": "markdown", "text": "ok"}}
            assert sent[1][1]["content"]["text"] == "**Yes** https://x.com/a, docs\nhttps://y.z/b"
            assert sent[1][0]["Idempotency-Key"] != h1["Idempotency-Key"]  # one key per logical message

            # cursor + routes survive a restart; resubscribe resumes from the saved cursor
            assert mod._State(mod._state_path(), PROJECT).cursor == 6
            FakeSio.script, FakeSio.subscribed = [], []
            ad2 = mod.Photon2Adapter(_config(), sio_factory=FakeSio)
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
            ad = mod.Photon2Adapter(_config(), sio_factory=FakeSio)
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
    monkeypatch.setattr(mod, "FETCH_RETRY_DELAY", 0)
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
            ad = mod.Photon2Adapter(_config(), sio_factory=FakeSio)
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


def _adapter(tmp_path, monkeypatch, **env):
    env = {"HERMES_HOME": str(tmp_path), "PHOTON2_PROJECT_ID": PROJECT, "PHOTON2_API_KEY": "pho_sk_x",
           "PHOTON2_ALLOWED_USERS": PHONE, **env}
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return mod.Photon2Adapter(_config(), sio_factory=FakeSio)


def _config(window=0):
    """Merging off unless a test is about it: its quiet window would outlast FakeSio's streams."""
    return PlatformConfig(enabled=True, extra={"merge_window": window})


def test_malformed_and_failed_events(tmp_path, monkeypatch):
    def with_object(**over):
        ev = event()
        ev["data"]["object"].update(over)
        return ev
    bad = [["x"], "x", None, {"type": "message.received", "data": [1]}, with_object(id=None), with_object(space="s"),
           with_object(space={"platform": "imessage", "kind": "direct"}), with_object(sentBy="x"),
           with_object(receivedBy={"platform": "imessage", "kind": "agent"}),
           with_object(content={"type": "text", "text": 5}), with_object(content={"type": "voice", "attachmentId": 5}),
           with_object(content={"type": "attachment", "metadata": 5})]
    assert [mod.screen_event(e, project_id=PROJECT, allowlist=ALLOW) for e in bad] == [None] * len(bad)
    ad = _adapter(tmp_path, monkeypatch)
    calls = []

    async def handle(ev):
        calls.append(ev.message_id)
        if ev.message_id == "poison":
            raise RuntimeError("boom")

    async def run():
        ad.handle_message = handle
        FakeSio.script = [(1, ["x"]), (2, event("poison")), (3, event("next"))]
        for _ in range(3):
            await ad._stream_session()

    asyncio.run(run())
    # a failed handoff is released from dedup, retried, and skipped after 3 attempts
    assert calls == ["poison", "poison", "poison", "next"] and ad._state.cursor == 3


@pytest.mark.parametrize("host", ["http://api.photon.codes", "ftp://localhost", "http://localhost@evil.test", "https://"])
def test_insecure_host_refused(tmp_path, monkeypatch, host):
    ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=host)
    mod._State(mod._state_path(), PROJECT).save()
    ad._state.routes = {PHONE: {"space": "s", "agent": "a"}}
    ad._state.save()

    async def run():
        assert await ad.connect() is False
        assert ad.has_fatal_error and not ad.fatal_error_retryable
        assert "https" in (await mod._standalone_send(PlatformConfig(), PHONE, "x"))["error"]

    asyncio.run(run())


def test_state_file(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    head = f'{{"projectId": "{PROJECT}", '
    for bad in ("null", "[]", "{", head + '"cursor": -1}', head + '"cursor": true}', head + '"cursor": "5"}',
                head + '"routes": null}'):
        path.write_text(bad)
        state = mod._State(path, PROJECT)
        assert (state.cursor, state.routes) == (0, {})
    path.write_text(head + '"cursor": 5, "routes": {"a": "x"}}')
    assert (mod._State(path, PROJECT).cursor, mod._State(path, PROJECT).routes) == (5, {})

    old = os.umask(0)
    try:
        state.save()
    finally:
        os.umask(old)
    assert path.stat().st_mode & 0o777 == 0o600 and [p.name for p in tmp_path.iterdir()] == ["state.json"]

    def full(*a, **k):
        raise OSError(28, "no space")
    monkeypatch.setattr(mod, "atomic_json_write", full)
    state.cursor = 9
    state.save()
    assert state.cursor == 9


class AckSio(FakeSio):
    """Answers subscribe with a fixed ack (None: never answers)."""
    ack = None

    async def emit(self, name, data, callback=None):
        if AckSio.ack is not None:
            callback(AckSio.ack)


def test_subscribe_failures(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "SUBSCRIBE_TIMEOUT", 0.05)
    ad = _adapter(tmp_path, monkeypatch)
    ad._sio_factory = AckSio

    async def attempt(ack):
        AckSio.ack = ack
        try:
            return await asyncio.wait_for(ad._stream_session(), 2)
        except (mod._Fatal, mod._Refused) as e:
            return e

    def refused(**error):
        return {"ok": False, "error": error}

    async def run():
        assert isinstance(await attempt(None), mod._Refused)  # silence is not success
        for ack in (refused(code="unauthorized"), refused(code="x", retryable=False), refused(code="protocol_violation")):
            assert isinstance(await attempt(ack), mod._Fatal)
        busy = await attempt(refused(code="capacity", retryable=True, retryAfterMs=60000))
        assert isinstance(busy, mod._Refused) and busy.wait == 60
        assert (await attempt(refused(retryAfterMs=10**9))).wait == 300
        assert isinstance(await attempt("nope"), mod._Refused)

    asyncio.run(run())


def test_overflow_drains_without_gaps(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "QUEUE_MAX", 2)
    ad = _adapter(tmp_path, monkeypatch)
    got = []

    async def run():
        class Burst(FakeSio):
            async def emit(self, name, data, callback=None):
                callback({"ok": True, "apiVersion": data["apiVersion"]})
                for seq in (1, 2, 3):
                    self.h["delivery"](event(f"m{seq}"), {"seq": seq})  # 3 overflows
                await asyncio.sleep(0)
                self.h["delivery"](event("m4"), {"seq": 4})  # room again, but taking it would skip 3
                self.h["delivery"](event("m9"), {"seq": True})

        async def handle(ev):
            await asyncio.sleep(0.01)
            got.append(ev.message_id)

        ad._sio_factory, ad.handle_message = Burst, handle
        assert await asyncio.wait_for(ad._stream_session(), 2)  # ends by itself once drained

    asyncio.run(run())
    assert got == ["m1", "m2"] and ad._state.cursor == 2


def test_status_fatal_and_lock(tmp_path, monkeypatch):
    ad = _adapter(tmp_path, monkeypatch)
    ad._sio_factory = AckSio
    AckSio.ack = {"ok": False, "error": {"code": "unauthorized"}}
    states, locks, notified = [], [], []
    monkeypatch.setattr(ad, "_write_runtime_status_safe", lambda context, **kw: states.append(kw.get("platform_state")))
    monkeypatch.setattr(ad, "_acquire_platform_lock", lambda scope, identity, desc: locks.append(identity) or True)
    monkeypatch.setattr(ad, "_release_platform_lock", lambda: locks.append("released"))

    async def handler(adapter):
        await adapter.disconnect()  # what the gateway does; it cancels the stream task
        await asyncio.sleep(0)
        notified.append(adapter.fatal_error_code)

    async def run():
        ad._fatal_error_handler = handler
        assert await ad.connect()
        assert ad.send_path_degraded
        for _ in range(100):
            if notified:
                break
            await asyncio.sleep(0.01)

    asyncio.run(run())
    assert notified == ["photon2_fatal"] and locks == [PROJECT, "released"]
    assert "connected" not in states and "retrying" in states

    held = _adapter(tmp_path, monkeypatch)
    monkeypatch.setattr(held, "_acquire_platform_lock", lambda *a: False)

    async def refused():
        assert await held.connect() is False and held._task is None

    asyncio.run(refused())


def test_send_retries_and_splits(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "SEND_RETRY_DELAY", 0)
    script, sent = [], []  # responses to hand out before accepting; (key, body) of every request

    async def post(request):
        sent.append((request.headers["Idempotency-Key"], await request.json()))
        status, code, after = script.pop(0) if script else (202, "", None)
        return web.json_response({"id": f"m{len(sent)}"} if status == 202 else {"code": code}, status=status,
                                 headers={"Retry-After": after} if after else {})

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            assert not (await ad.send("s", "x")).success  # no session: a result, not an exception

            async def attempt(text, *responses):
                script[:], sent[:] = responses, []
                return await ad._send_with_retry(chat_id="s", content=text, reply_to="pho_msg_in")

            async with mod.aiohttp.ClientSession() as ad._session:
                res = await attempt("hi", (502, "", None), (409, "IDEMPOTENCY_REQUEST_IN_PROGRESS", "0"))
                assert res.success and len(sent) == 3 and sent[0] == sent[1] == sent[2]

                res = await attempt("hi", (422, "BAD_THING", None))
                assert not res.success and not res.retryable and "BAD_THING" in res.error and len(sent) == 1

                res = await attempt("hi", *[(500, "", None)] * 3)
                assert not res.success and not res.retryable and len(sent) == 3  # no resend, no plain fallback

                script[:], sent[:] = [(429, "RATE_LIMITED", "120")], []
                res = await ad.send("s", "hi")
                assert res.retryable and res.retry_after == 120 and len(sent) == 1
                assert res.error == "flood_control:120"

                long = "word " * 2000
                res = await attempt(long)
                assert res.success and len(sent) > 1 and res.message_id == f"m{len(sent)}"
                assert res.continuation_message_ids == tuple(f"m{n}" for n in range(1, len(sent)))
                assert all(len(b["content"]["text"]) <= 4000 for _, b in sent) and len({k for k, _ in sent}) == len(sent)
                assert [("parentMessageId" in b) for _, b in sent] == [True] + [False] * (len(sent) - 1)

                res = await attempt(long, (202, "", None), (400, "NOPE", None))
                assert not res.success and not res.retryable and res.raw_response == {"partial_overflow": True}
                assert len(sent) == 2  # the head is never resent

                res = await attempt("  \n ")
                assert not res.success and sent == []

    asyncio.run(run())


def test_registration():
    seen = {}

    class Ctx:
        def register_platform(self, **kwargs):
            seen.update(kwargs)

    mod.register(Ctx())
    assert seen["display_tier"] == "low"
    assert seen["pii_safe"] and seen["allowlist_suppresses_pairing"] and seen["standalone_send"].media_via_adapter
    assert mod.Photon2Adapter.SUPPORTS_MESSAGE_EDITING is False


def test_signals_are_contained(tmp_path, monkeypatch):
    paths = []

    async def read(request):
        paths.append(request.match_info["id"])
        raise web.HTTPTemporaryRedirect("/elsewhere")

    async def elsewhere(request):
        paths.append("followed")
        return web.Response()

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/spaces/{{id}}/read", read)
        app.router.add_post("/elsewhere", elsewhere)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))

            async def ignore(ev):
                pass
            ad.handle_message = ignore
            ev = event("o1")
            ev["data"]["object"]["space"]["id"] = "a/b?c#d"
            async with mod.aiohttp.ClientSession() as session:
                ad._session = session
                await ad._handle(ev)
                await asyncio.gather(*ad._read_tasks)
                await ad._handle(ev)  # duplicate: no second receipt
                assert not ad._read_tasks
            assert paths == ["a/b?c#d"]  # one path segment, redirect not followed
            for closed in (session, None):
                await mod._signal(closed, "http://127.0.0.1/read", "k")

            async with mod.aiohttp.ClientSession() as ad._session:
                pending = asyncio.create_task(asyncio.sleep(60))
                ad._read_tasks.add(pending)
                await ad.disconnect()
                assert pending.cancelled()

    asyncio.run(run())
    ev = event()
    ev["data"]["object"]["space"]["id"] = ".."
    assert mod.screen_event(ev, project_id=PROJECT, allowlist=ALLOW) is None


def test_unrouted_send_fails(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("PHOTON2_PROJECT_ID", PROJECT)
    monkeypatch.setenv("PHOTON2_API_KEY", "pho_sk_x")
    ad = mod.Photon2Adapter(_config(), sio_factory=FakeSio)
    res = asyncio.run(ad.send("+15551234567", "x"))
    assert not res.success


def test_attachments(tmp_path, monkeypatch):
    png, calls = b"\x89PNG\r\n\x1a\n" + b"0" * 32, []
    monkeypatch.setattr(mod, "MEDIA_MAX_BYTES", 1000)
    files = {  # id -> (body, content type, Content-Disposition)
        "img": (png, "image/png", ""),
        "doc": (b"%PDF", "application/pdf", 'attachment; filename="../../.ssh/authorized_keys"'),
        "bad": (b"II*\x00", "image/tiff", 'attachment; filename="a.tiff"'),
        "big": (b"x" * 2000, "application/zip", ""),
    }

    async def content(request):
        calls.append(request.match_info["id"])
        if request.match_info["id"] not in files:
            return web.Response(status=404)
        body, mime, disposition = files[request.match_info["id"]]
        return web.Response(body=body, content_type=mime,
                            headers={"Content-Disposition": disposition} if disposition else {})

    def group(msg_id, *parts, **kw):
        return event(msg_id, content={"type": "group", "parts": [
            {"type": "text", "text": p[1:]} if p.startswith("=") else {"type": "attachment", "attachmentId": p}
            for p in parts]}, **kw)

    async def run():
        app = web.Application()
        app.router.add_get(f"/v1/projects/{PROJECT}/attachments/{{id}}/content", content)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            got = []

            async def capture(ev):
                got.append(ev)
            ad.handle_message = capture
            async with mod.aiohttp.ClientSession() as ad._session:
                await ad._handle(group("g0", "=hello", "img", handle="+15559999999"))
                assert calls == [] and not got  # a stranger's files are never requested
                await ad._handle(group("g1", "=look", "img", "gone", "doc", "=at these"))
                await ad._handle(group("g2", "big", "bad"))
                await ad._handle(group("g3", *["img"] * 12))
            mixed, capped, many = got
            assert mixed.text.startswith("look\nat these\n[The user sent an attachment, but it could not")
            assert mixed.message_type == mod.MessageType.PHOTO and mixed.media_types == ["image/png", "application/pdf"]
            assert [Path(p).read_bytes() for p in mixed.media_urls] == [png, b"%PDF"]
            cached = Path(mixed.media_urls[1])
            assert cached.name.endswith("_authorized_keys") and tmp_path / "cache" in cached.parents
            assert capped.message_type == mod.MessageType.DOCUMENT and capped.media_types == ["application/octet-stream"]
            assert "could not be downloaded" in capped.text and Path(capped.media_urls[0]).read_bytes() == b"II*\x00"
            assert len(many.media_urls) == 10 and many.text == "[2 more attachments were not downloaded.]"

    asyncio.run(run())


def _media_api(sent, script):
    """Fake upload + send routes. ``script`` holds (status, code) answers handed out before accepting."""
    def route(kind):
        async def handle(request):
            sent.append((kind, request.headers, await request.read()))
            if script and script[0][0] == kind:
                status, code = script.pop(0)[1:]
                return web.json_response({"code": code}, status=status, headers={"Retry-After": "0"})
            if kind == "upload":
                return web.json_response({"id": f"pho_att_{len(sent)}"}, status=201)
            return web.json_response({"id": f"m{len(sent)}"}, status=202)
        return handle
    app = web.Application()
    app.router.add_post(f"/v1/projects/{PROJECT}/attachments", route("upload"))
    app.router.add_post(f"/v1/projects/{PROJECT}/messages", route("send"))
    return app


def test_send_media(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "UPLOAD_MAX_BYTES", 100)
    monkeypatch.setattr(mod.shutil, "which", lambda name: None)
    sent, script = [], []
    png = tmp_path / "doc_0_a.png"
    png.write_bytes(b"\x89PNG-bytes")

    async def fetch_image(url, ext=".jpg"):  # the real one resolves the host and refuses made-up names
        if "blocked" in url:
            raise ValueError("blocked")
        return str(png)
    import gateway.platforms.base as base
    monkeypatch.setattr(base, "cache_image_from_url", fetch_image)
    for name, body in (("big.bin", b"x" * 101), ("empty.bin", b""), ("v.m4a", b"aac"), ("v.mp3", b"mp3")):
        (tmp_path / name).write_bytes(body)
    os.mkfifo(tmp_path / "pipe")

    async def run():
        async with TestServer(_media_api(sent, script)) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                script[:] = [("upload", 409, "ATTACHMENT_UPLOAD_NOT_READY"), ("send", 409, "ATTACHMENT_NOT_READY")]
                res = await ad.send_document("s", str(png), caption="look", file_name="../é.png", reply_to="pho_msg_in")
                assert res.success and [k for k, _, _ in sent] == ["upload", "upload", "send", "send", "send"]
                (_, h1, b1), (_, h2, b2) = sent[0], sent[1]
                assert b1 == b2 and h1["Idempotency-Key"] == h2["Idempotency-Key"]
                assert h1["Idempotency-Key"].startswith("upload:") and h1["Authorization"] == "Bearer pho_sk_x"
                boundary = h1["Content-Type"].removeprefix("multipart/related; boundary=")
                assert re.fullmatch("[0-9a-f]{32}", boundary) and "Transfer-Encoding" not in h1
                assert h1["Content-Length"] == str(len(b1))
                assert b1 == (f'--{boundary}\r\nContent-Type: application/json\r\n\r\n'
                              f'{{"contentType": "image/png", "sizeBytes": 10, "filename": "\\u00e9.png"}}\r\n'
                              f'--{boundary}\r\nContent-Type: image/png\r\n\r\n').encode() + (
                    png.read_bytes() + f"\r\n--{boundary}--\r\n".encode())
                attachment, caption = json.loads(sent[2][2]), json.loads(sent[4][2])
                assert attachment["content"] == {"type": "attachment", "attachmentId": "pho_att_2"}
                assert attachment["parentMessageId"] == "pho_msg_in"
                assert caption["content"]["text"] == "look" and "parentMessageId" not in caption

                sent.clear()
                assert (await ad.send_voice("s", str(tmp_path / "v.m4a"), reply_to="pho_msg_in")).success
                voice = json.loads(sent[1][2])
                assert voice["content"]["type"] == "voice" and "parentMessageId" not in voice
                sent.clear()  # no ffmpeg: an mp3 goes as an ordinary file
                assert (await ad.send_voice("s", str(tmp_path / "v.mp3"))).success
                assert json.loads(sent[1][2])["content"]["type"] == "attachment" and b"audio/mpeg" in sent[0][2]

                sent.clear()
                for bad in ("big.bin", "empty.bin", "missing", "pipe", "."):
                    res = await ad.send_image_file("s", str(tmp_path / bad))
                    assert not res.success and str(tmp_path) not in res.error
                assert not sent and not (await ad.send_video("unknown", str(png))).success

                script[:] = [("send", 400, "NOPE")]  # the file is refused: no caption alone
                assert not (await ad.send_image("s", "https://x.test/a.png", caption="c")).success
                assert [k for k, _, _ in sent] == ["upload", "send"]
                sent.clear()
                assert (await ad.send_image("s", "https://blocked.test/a.png", caption="c")).success
                assert [k for k, _, _ in sent] == ["send"] and b"https://blocked.test/a.png" in sent[0][2]

            sent.clear()
            cfg = PlatformConfig()
            cfg.extra["api_host"] = str(server.make_url(""))
            ad._state.save()
            out = await mod._standalone_send(cfg, "s", "", media_files=[(str(png), False)])
            assert out["success"] and [k for k, _, _ in sent] == ["upload", "send"]
            sent.clear()
            out = await mod._standalone_send(cfg, "s", "hi", media_files=[(str(tmp_path / "missing"), False),
                                                                          (str(tmp_path / "v.m4a"), True)])
            assert "1 of 2 files failed" in out["error"] and "text was delivered" in out["error"]
            assert [k for k, _, _ in sent] == ["send", "upload", "send"]
            assert json.loads(sent[2][2])["content"]["type"] == "voice"

    asyncio.run(run())


@pytest.mark.skipif(not mod.shutil.which("ffmpeg"), reason="ffmpeg not installed")
def test_transcode(tmp_path):
    wav = tmp_path / "a.wav"
    with wave.open(str(wav), "wb") as w:
        w.setparams((1, 2, 8000, 0, "NONE", ""))
        w.writeframes(bytes(1600))

    async def run():
        out = await mod._to_m4a(str(wav))
        assert out.endswith(".m4a") and b"ftyp" in Path(out).read_bytes()[:16]
        os.unlink(out)
        wav.write_bytes(b"not audio")
        assert await mod._to_m4a(str(wav)) is None

    asyncio.run(run())


@pytest.mark.parametrize("text,markdown,plain", [
    ("**b** _i_ ~~s~~\n- [docs](https://a.io/x)", "**b** _i_ ~~s~~\n- docs\nhttps://a.io/x", None),
    ("see ([a.io](https://a.io/p_q))", "see https://a.io/p_q", "see https://a.io/p_q"),
    ("[https://a.io](https://a.io) [w](https://w.org/A_(b))", "https://a.io w\nhttps://w.org/A_(b)", None),
    ("**[site](https://a.io/_next_/*x*/y)**", "**site\nhttps://a.io/_next_/*x*/y**", None),
    ("hi [Bo](mention:+15551234567), [m](mailto:a@b.co)", "hi Bo, m", "hi Bo, m"),
    ("`[x](https://a.io)` and ```\n[y](mention:z)\n```", "`[x](https://a.io)` and ```\n[y](mention:z)\n```", None),
    ("[`ls` docs](https://a.io)", "`ls` docs\nhttps://a.io", "ls docs\nhttps://a.io"),
])
def test_links(text, markdown, plain):
    assert mod.to_markdown(text) == markdown
    if plain:
        assert mod.to_plain(text) == plain


def test_urls_survive_and_rejected_markdown(tmp_path, monkeypatch):
    for url in ("https://a.io/_next_/x", "https://a.io/*x*", "https://a.io/a_b_", "https://a.io/~me/~you"):
        assert url.rstrip("_") in mod.to_plain(f"**go** {url}")
        assert mod._needs_plain(f"go {url}")
    assert not mod._needs_plain("**https://a.io/x** __https://a.io__ `https://a.io/_x_`")
    assert mod._needs_plain("[a [b [c]]](mention:+15551234567)")
    sent, script = [], []

    async def run():
        async with TestServer(_media_api(sent, script)) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                for code in ("INVALID_CONTENT", "UNSUPPORTED_CONTENT", "VALIDATION_FAILED"):
                    sent.clear()
                    script[:] = [("send", 422, code)] * 2  # the quote may be at fault: markdown once without it
                    assert (await ad.send("s", "**hi**", reply_to="pho_msg_in")).success
                    bodies = [json.loads(b) for _, _, b in sent]
                    assert [(b["content"]["format"], b["content"]["text"]) for b in bodies] == [
                        ("markdown", "**hi**"), ("markdown", "**hi**"), ("plain", "hi")]
                    assert len({h["Idempotency-Key"] for _, h, _ in sent}) == 3
                    assert [b.get("parentMessageId") for b in bodies] == ["pho_msg_in", None, "pho_msg_in"]
                sent.clear()
                script[:] = [("send", 422, "INVALID_CONTENT")] * 2
                assert not (await ad.send("s", "**hi**")).success and len(sent) == 2  # plain is tried once
                sent.clear()
                assert (await ad.send("s", "**see** https://a.io/_x_")).success
                assert json.loads(sent[0][2])["content"] == {
                    "type": "text", "format": "plain", "text": "see https://a.io/_x"  + "_"}

    asyncio.run(run())


def _tap(msg_id, reaction="👍", kind="emoji", parent="pho_msg_ours", **kw):
    ev = event(msg_id, content={"type": "reaction", "kind": kind, "reaction": reaction}, **kw)
    ev["data"]["object"]["parentMessageId"] = parent
    return ev


@pytest.mark.parametrize("reaction,kind,emoji", [
    ("👍🏽", "emoji", "👍"), ("❓\ufe0f", "emoji", "❓"), ("thumbs_down", "native", "👎"), ("Like", "native", "👍"),
    ("questionMark", "native", "❓"), ("❤️", "emoji", None), ("love", "native", None), ("like", "emoji", None),
    ("👍", "image", None),
])
def test_screen_tapback(reaction, kind, emoji):
    hit = mod.screen_event(_tap("r", reaction, kind), project_id=PROJECT, allowlist=ALLOW)
    assert (hit and hit[2]) == emoji
    for bad in (_tap("r", parent="../x"), _tap("r", parent=None),
                event(content={"type": "group", "parts": [{"type": "reaction", "reaction": "👍"}]})):
        assert mod.screen_event(bad, project_id=PROJECT, allowlist=ALLOW) is None


def test_tapback(tmp_path, monkeypatch):
    calls, got = [], []
    space = "pho_spc_" + PHONE

    async def get(request):
        parent = request.match_info["id"]
        calls.append(parent)
        if parent in ("gone", "broken"):
            raise web.HTTPNotFound() if parent == "gone" else web.HTTPServiceUnavailable()
        return web.json_response({
            "id": parent, "space": {"id": "pho_spc_other" if parent == "elsewhere" else space},
            "sentBy": {"id": "pho_usr_x" if parent == "theirs" else AGENT["id"]},
            "content": {"type": "text", "format": "plain", "text": "Ship it?" + "x" * mod.QUOTE_MAX}})

    async def capture(ev):
        got.append(ev)

    async def run():
        app = web.Application()
        app.router.add_get(f"/v1/projects/{PROJECT}/messages/{{id}}", get)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad.handle_message = capture
            async with mod.aiohttp.ClientSession() as ad._session:
                await ad._handle(_tap("r0", handle="+15559999999"))  # stranger: no request at all
                await ad._handle(_tap("r1", "❤️"))
                assert calls == []
                for n, parent in enumerate(("gone", "theirs", "elsewhere", "ours", "broken")):
                    await ad._handle(_tap(f"t{n}", parent=parent))
                await ad._handle(_tap("t3", parent="ours"))  # duplicate
            assert not ad._read_tasks

    monkeypatch.setattr(mod, "SEND_RETRY_DELAY", 0)
    asyncio.run(run())
    assert calls == ["gone", "theirs", "elsewhere", "ours", "broken", "broken"]
    ours, unknown = got
    assert not ours.allow_gateway_control and not unknown.allow_gateway_control
    assert ours.text == "[Tapback: 👍 on your message]" and ours.message_type == mod.MessageType.TEXT
    assert (ours.reply_to_message_id, ours.reply_to_is_own_message, ours.reply_anchor_override) == ("ours", True, "")
    assert ours.reply_to_text.startswith("Ship it?") and len(ours.reply_to_text) == mod.QUOTE_MAX
    assert unknown.text == "[Tapback: 👍 on an unknown message]" and not unknown.reply_to_text


def test_foreign_parent_is_left_out(tmp_path, monkeypatch):
    sent = []

    async def run():
        async with TestServer(_media_api(sent, [])) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                for foreign in ("automation:1", "pho_msg_", "pho_msg_é", "pho_msg_1\n", "xpho_msg_1"):
                    sent.clear()
                    assert (await ad.send("s", "**hi**", reply_to=foreign)).success
                    assert [json.loads(b) for _, _, b in sent] == [{
                        "spaceId": "s", "senderId": "a",
                        "content": {"type": "text", "format": "markdown", "text": "**hi**"}}]

    asyncio.run(run())


def test_reaction_needs_a_parent(tmp_path, monkeypatch):
    sent = []
    reaction = {"type": "reaction", "kind": "emoji", "reaction": "👍"}

    async def run():
        async with TestServer(_media_api(sent, [])) as server:
            host, route = str(server.make_url("")).rstrip("/"), {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as session:
                for parent in (None, "", "automation:1"):
                    res = await mod._post_message(session, host, PROJECT, "pho_sk_x", route, reaction, reply_to=parent)
                    assert not res.success and res.error == "there is no message to react to"
        assert sent == []

    asyncio.run(run())


@pytest.mark.parametrize("status,code", [(422, "VALIDATION_FAILED"), (404, "PARENT_MESSAGE_NOT_FOUND"), (404, "")])
def test_refused_parent_is_dropped(tmp_path, monkeypatch, status, code):
    sent, script = [], []
    doc = tmp_path / "a.txt"
    doc.write_text("x")

    async def run():
        async with TestServer(_media_api(sent, script)) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                script[:] = [("send", status, code)]
                assert (await ad.send("s", "**hi**", reply_to="pho_msg_gone")).success
                first, second = [json.loads(b) for _, _, b in sent]
                assert first.pop("parentMessageId") == "pho_msg_gone" and first == second  # markdown kept
                assert sent[0][1]["Idempotency-Key"] != sent[1][1]["Idempotency-Key"]

                sent.clear()
                script[:] = [("send", status, code)]
                assert (await ad.send_document("s", str(doc), reply_to="pho_msg_gone")).success
                assert [k for k, _, _ in sent] == ["upload", "send", "send"]
                first, second = [json.loads(b) for _, _, b in sent[1:]]
                assert first.pop("parentMessageId") == "pho_msg_gone" and first == second

    asyncio.run(run())


@pytest.mark.parametrize("status", [408, 409, 429, 500, "timeout"])
def test_ambiguous_failure_keeps_parent_and_key(tmp_path, monkeypatch, status):
    monkeypatch.setattr(mod, "SEND_RETRY_DELAY", 0)
    sent = []

    async def post(request):
        sent.append((request.headers["Idempotency-Key"], (await request.json()).get("parentMessageId")))
        code = "IDEMPOTENCY_REQUEST_IN_PROGRESS" if status == 409 else ""
        return web.json_response({"code": code}, status=status, headers={"Retry-After": "0"})

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                if status == "timeout":
                    class Timeout:
                        closed = False

                        def post(self, url, *, headers, json, **kw):
                            sent.append((headers["Idempotency-Key"], json.get("parentMessageId")))
                            raise asyncio.TimeoutError
                    real, ad._session = ad._session, Timeout()
                    res = await ad.send("s", "**hi**", reply_to="pho_msg_in")
                    ad._session = real
                else:
                    res = await ad.send("s", "**hi**", reply_to="pho_msg_in")
        assert not res.success and len(sent) == mod.SEND_ATTEMPTS
        assert set(sent) == {(sent[0][0], "pho_msg_in")}

    asyncio.run(run())


@pytest.mark.parametrize("wrapped", [False, True])
def test_validation_issues_are_logged_without_content(tmp_path, monkeypatch, caplog, wrapped):
    def issue(path, code="invalid_type"):
        return {"path": path, "code": code, "location": "json", "message": "secret message"}
    issues = [issue("/content/text"), issue("secret path\nforged", "too_big"), issue("p" * 65, "secret code!"),
              "secret", issue("$.parts[0]", 5), issue("/sixth")]
    answers = [{"code": "VALIDATION_FAILED", "detail": "secret detail", "title": "secret title", "issues": issues},
               {"code": "VALIDATION_FAILED", "issues": "secret"}, ["secret"]]

    async def post(request):
        body = answers.pop(0)
        return web.json_response({"error": body} if wrapped else body, status=422)

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        async with TestServer(app) as server:
            host, route = str(server.make_url("")).rstrip("/"), {"space": "s", "agent": "a"}
            content = {"type": "text", "format": "plain", "text": "hi"}
            async with mod.aiohttp.ClientSession() as session:
                errors = [(await mod._post_message(session, host, PROJECT, "pho_sk_x", route, content)).error
                          for _ in range(3)]
        assert errors == ["HTTP 422 VALIDATION_FAILED"] * 2 + ["HTTP 422"]

    asyncio.run(run())
    assert [r.getMessage() for r in caplog.records if "issues" in r.getMessage()] == [
        "photon2 send issues: /content/text invalid_type, too_big, $.parts[0]"]
    assert "secret" not in caplog.text and "sixth" not in caplog.text


def test_react_tool(tmp_path, monkeypatch):
    from gateway.session_context import clear_session_vars, set_session_vars
    posts, space = [], "pho_spc_" + PHONE

    async def post(request):
        posts.append(await request.json())
        return web.json_response({"id": "pho_msg_r"}, status=202)

    async def react(emoji, platform="photon2", message_id="pho_msg_1", chat=space, turn_event=None):
        tokens = set_session_vars(platform=platform, chat_id=chat, message_id=message_id, turn_event=turn_event)
        try:
            return json.loads(await mod._react({"emoji": emoji}))
        finally:
            clear_session_vars(tokens)

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes[space] = {"space": space, "agent": AGENT["id"]}
            ad._state.save()
            refused = [await react("👍", platform="telegram"), await react("👍", message_id=""),
                       await react("👍", chat="pho_spc_unknown")]
            foreign = await react("👍", message_id="automation_1")
            assert foreign == {"error": "imessage_react: there is no message to react to"}
            for bad in ("", "ok", "a", "1", "👍👍", "🏽", "👍 yes", "🇩🇪🇩🇪", "👨\u200d" * 20, None, 5):
                refused.append(await react(bad))
            assert all("error" in r for r in refused) and posts == []
            good = ["😂", "❤️", "👍🏽", "👩🏽\u200d💻", "🏳️\u200d🌈", "🇩🇪", "1️⃣", "‼️"]
            assert [await react(e) for e in good] == [{"success": True}] * len(good)
            assert posts[0] == {"spaceId": space, "senderId": AGENT["id"], "parentMessageId": "pho_msg_1",
                                "content": {"type": "reaction", "kind": "emoji", "reaction": "😂"}}
            assert posts[1]["content"] == {"type": "reaction", "kind": "native", "reaction": "love"}
            assert [p["content"]["reaction"] for p in posts[2:]] == good[2:]

            # the running turn's event wins over the session env (a queued follow-up keeps the opener's id)
            got = []

            async def capture(ev):
                got.append(ev)
            ad.handle_message = capture
            await ad._handle(event("pho_msg_2"))
            turn = got[0]
            assert await react("👍", turn_event=turn) == {"success": True}
            assert posts[-1]["parentMessageId"] == "pho_msg_2"
            turn.reply_anchor_override = "pho_msg_3"  # the turn was redirected onto a newer message
            assert await react("👍", turn_event=turn) == {"success": True}
            assert posts[-1]["parentMessageId"] == "pho_msg_3"
            sent = len(posts)
            turn.reply_anchor_override = ""  # a tapback turn
            assert "error" in await react("👍", turn_event=turn)
            turn.reply_anchor_override, turn.internal = None, True
            assert "error" in await react("👍", turn_event=turn) and len(posts) == sent

    asyncio.run(run())


def test_register_tool_optional():
    platforms, tools = [], []

    class NoTools:
        def register_platform(self, **kwargs):
            platforms.append(kwargs)

    class Refusing(NoTools):
        def register_tool(self, **kwargs):
            raise PermissionError("no")

    class Ctx(NoTools):
        def register_tool(self, **kwargs):
            tools.append(kwargs)

    for ctx in (NoTools(), Refusing(), Ctx()):
        mod.register(ctx)
    assert len(platforms) == 3
    (tool,) = tools
    assert tool["name"] == "imessage_react" and tool["is_async"] and tool["default_platforms"] == ("photon2",)
    assert tool["schema"]["parameters"]["required"] == ["emoji"]


@pytest.mark.parametrize("swallows", [False, True])
def test_stalled_handshake(tmp_path, monkeypatch, swallows):
    monkeypatch.setattr(mod, "SUBSCRIBE_TIMEOUT", 0.02)
    monkeypatch.setattr(mod, "ABANDON_TIMEOUT", 0.05, raising=False)
    ad = _adapter(tmp_path, monkeypatch)

    class Stalled(FakeSio):
        async def stall(self):
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                if not swallows:
                    raise
                await asyncio.sleep(3600)

        async def connect(self, url, **kw):
            await self.stall()

        async def disconnect(self):
            await self.stall()

    async def run():
        ad._sio_factory = Stalled
        session = asyncio.ensure_future(ad._stream_session())
        done, _ = await asyncio.wait({session}, timeout=2)
        assert done and isinstance(session.exception(), mod._Refused)

    asyncio.run(run())


def _running(tmp_path, monkeypatch, handle, script, sio=FakeSio):
    ad = _adapter(tmp_path, monkeypatch)
    ad._sio_factory, ad.handle_message, ad._running = sio, handle, True
    FakeSio.script = script
    return ad


def test_stream_end_keeps_event_in_hand(tmp_path, monkeypatch):
    got = []

    async def handle(ev):  # like the host's cancel_session_processing, it swallows a cancel
        try:
            await asyncio.sleep(0.4)  # FakeSio drops the stream after 0.2 s
            got.append(ev.message_id)
        except asyncio.CancelledError:
            got.append("cancelled")

    ad = _running(tmp_path, monkeypatch, handle, [(1, event("m1", content={"type": "text", "text": "/stop"})),
                                                  (2, event("m2"))])

    async def run():
        await asyncio.wait_for(ad._stream_session(), 2)

    asyncio.run(run())
    assert got == ["m1"] and ad._state.cursor == 1  # finished and saved, the next left for the replay


def test_stuck_event_is_abandoned(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "WORKER_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(mod, "ABANDON_TIMEOUT", 0.05, raising=False)
    got, release = [], []

    async def handle(ev):
        got.append(ev.message_id)
        while not release[0].is_set():
            try:
                await release[0].wait()
            except asyncio.CancelledError:
                pass

    ad = _running(tmp_path, monkeypatch, handle, [(1, event("m1")), (2, event("m2"))])

    async def run():
        release.append(asyncio.Event())
        done, _ = await asyncio.wait({asyncio.ensure_future(ad._stream_session())}, timeout=2)
        assert done
        ad._state.cursor = 7  # a later session moved on
        release[0].set()
        await asyncio.sleep(0.05)
        assert got == ["m1"] and ad._state.cursor == 7  # no next event, never backwards

    asyncio.run(run())


@pytest.mark.parametrize("swallows", [False, True])
def test_disconnect_while_handling(tmp_path, monkeypatch, swallows):
    monkeypatch.setattr(mod, "ABANDON_TIMEOUT", 0.05, raising=False)
    started = []

    async def handle(ev):
        started.append(ev.message_id)
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            if not swallows:
                raise
            await asyncio.sleep(3600)  # the first cancel is lost

    ad = _running(tmp_path, monkeypatch, handle, [(1, event("m1"))])

    async def run():
        ad._task = asyncio.create_task(ad._run())
        await asyncio.sleep(0.05)
        done, _ = await asyncio.wait({asyncio.ensure_future(ad.disconnect())}, timeout=2)
        assert started == ["m1"] and done

    asyncio.run(run())


@pytest.mark.parametrize("text,kept", [("/approve", True), ("approve it", False)])
def test_cancelled_command_is_spent(tmp_path, monkeypatch, text, kept):
    ad = _adapter(tmp_path, monkeypatch)

    async def handle(ev):
        raise asyncio.CancelledError

    async def run():
        ad.handle_message = handle
        try:
            await ad._handle(event("c1", content={"type": "text", "text": text}))
        except asyncio.CancelledError:
            pass
        assert ad._dedup.contains("c1") is kept

    asyncio.run(run())


def _files(*routes):
    app = web.Application()
    for path, handler in routes:
        app.router.add_get(f"/v1/projects/{PROJECT}/{path}", handler)
    return app


def test_download_deadline(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "FETCH_DEADLINE", 0.3, raising=False)
    monkeypatch.setattr(mod, "FETCH_RETRY_DELAY", 0.1)
    cache = mod.cache_media_bytes

    def slow_cache(*a, **k):
        time.sleep(0.4)  # past the deadline: the bytes are here, so the file is kept
        return cache(*a, **k)
    monkeypatch.setattr(mod, "cache_media_bytes", slow_cache)

    async def content(request):
        if request.match_info["id"] == "ok":
            return web.Response(body=b"%PDF", content_type="application/pdf")
        if request.match_info["id"] == "busy":
            return web.Response(status=409)
        resp = web.StreamResponse()
        await resp.prepare(request)
        for _ in range(40):
            await resp.write(b"x")
            await asyncio.sleep(0.05)
        return resp

    async def run():
        async with TestServer(_files(("attachments/{id}/content", content))) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            got = []

            async def capture(ev):
                got.append(ev)
            ad.handle_message = capture
            parts = [{"type": "attachment", "attachmentId": x} for x in ("ok", "drip", "busy")]
            async with mod.aiohttp.ClientSession() as ad._session:
                started = time.monotonic()
                await ad._handle(event("d1", content={"type": "group", "parts": parts}))
                assert time.monotonic() - started < 1.5
            assert len(got[0].media_urls) == 1 and got[0].text.count("could not be downloaded") == 2

    asyncio.run(run())


@pytest.mark.parametrize("late", [False, True])
def test_stop_overtakes_a_download(tmp_path, monkeypatch, late):
    """/stop and /deny run while an earlier message is still downloading; nothing else does."""
    got, release = [], []

    def text(msg_id, body, **kw):
        return event(msg_id, content={"type": "text", "text": body}, **kw)

    async def content(request):
        await release[0].wait()
        return web.Response(body=b"%PDF", content_type="application/pdf")

    later = [(2, text("yes", "/approve")), (3, text("chat", "stop")), (4, text("evil", "/stop", handle="+15559999999")),
             (5, text("stop", "/STOP now")), (6, text("no", "/deny"))]

    class Stream(FakeSio):
        async def emit(self, name, data, callback=None):
            callback({"ok": True, "apiVersion": data["apiVersion"]})
            self.h["delivery"](event("file", content={"type": "attachment", "attachmentId": "a"}), {"seq": 1})
            if late:  # arrives once the download is running, not already queued when it starts
                await asyncio.sleep(0.1)
            for seq, ev in later:
                self.h["delivery"](ev, {"seq": seq})

    async def capture(ev):
        got.append(ev.message_id)

    async def run():
        release.append(asyncio.Event())
        async with TestServer(_files(("attachments/{id}/content", content))) as server:
            ad = _running(tmp_path, monkeypatch, capture, [], sio=Stream)
            ad._host = str(server.make_url("")).rstrip("/")
            async with mod.aiohttp.ClientSession() as ad._session:
                session = asyncio.create_task(ad._stream_session())
                await asyncio.sleep(0.3)
                assert got == ["stop", "no"] and ad._state.cursor == 0
                release[0].set()
                await asyncio.sleep(0.2)
                assert got == ["stop", "no", "file", "yes", "chat", "stop"] and ad._state.cursor == 6
                session.cancel()
                await asyncio.wait({session}, timeout=1)
                assert session.done() and not ad._command_tasks

    asyncio.run(run())


def test_download_does_not_follow_redirects(tmp_path, monkeypatch):
    followed = []

    async def content(request):
        raise web.HTTPFound("/v1/projects/%s/elsewhere" % PROJECT)

    async def elsewhere(request):
        followed.append(request.headers.get("Authorization"))
        return web.Response(body=b"secret")

    async def run():
        async with TestServer(_files(("attachments/{id}/content", content), ("elsewhere", elsewhere))) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            got = []

            async def capture(ev):
                got.append(ev)
            ad.handle_message = capture
            async with mod.aiohttp.ClientSession() as ad._session:
                await ad._handle(event("r1", content={"type": "attachment", "attachmentId": "a"}))
            assert followed == [] and not got[0].media_urls and "could not be downloaded" in got[0].text

    asyncio.run(run())


def test_only_the_users_words_control(tmp_path, monkeypatch):
    got = []

    async def capture(ev):
        got.append(ev)

    async def run():
        async with TestServer(_files()) as server:  # every lookup and download is a 404
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad.handle_message = capture
            lost = {"type": "attachment", "attachmentId": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                await ad._handle(event("n1", content=lost))
                await ad._handle(event("n2", content={"type": "voice", "attachmentId": "a"}))
                await ad._handle(event("n3", content={"type": "group", "parts": [{"type": "text", "text": "yes"}, lost]}))
                await ad._handle(event("n4"))
        assert [getattr(e, "allow_gateway_control", True) for e in got] == [False, False, True, True]

    asyncio.run(run())


@pytest.mark.parametrize("fmt,text,words", [
    ("xml", '<effect name="big">/stop</effect>', "/stop"),
    ("xml", '<mention handle="+15550000000">@agent</mention> AT&amp;T &lt;b&gt; &amp;lt;', "@agent AT&T <b> &lt;"),
    ("xml", "<u> </u>", None),
    ("plain", "<u>a &amp; b</u>", "<u>a &amp; b</u>"),
])
def test_xml_text(fmt, text, words):
    part = {"type": "text", "format": fmt, "text": text}
    hit = mod.screen_event(event(content=part), project_id=PROJECT, allowlist=ALLOW)
    assert (hit and hit[2]) == words
    assert mod._text_of({"content": part}) == (words or (" " if fmt == "xml" else ""))


def test_lost_caption_is_reported(tmp_path, monkeypatch):
    sent, script = [], [("send", 202, ""), ("send", 400, "NOPE")]
    doc = tmp_path / "a.txt"
    doc.write_text("x")

    async def run():
        app = web.Application()

        async def upload(request):
            sent.append("upload")
            return web.json_response({"id": "pho_att_1"}, status=201)

        async def send(request):
            kind = (await request.json())["content"]["type"]
            sent.append(kind)
            return web.json_response({"id": "m1", "code": "NOPE"}, status=400 if kind == "text" else 202)
        app.router.add_post(f"/v1/projects/{PROJECT}/attachments", upload)
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", send)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                res = await ad.send_document("s", str(doc), caption="look")
        assert not res.success and not res.retryable and res.message_id == "m1"
        assert "file was delivered" in res.error and res.raw_response["failure_notice_sent"]
        assert sent == ["upload", "attachment", "text"]

    asyncio.run(run())


def test_failed_delivery_is_logged(tmp_path, monkeypatch, caplog):
    ad = _adapter(tmp_path, monkeypatch)

    def failed(project=PROJECT, **obj):
        return {"type": "message.failed", "data": {"projectId": project, "object": obj}}

    async def run():
        ad.handle_message = None  # calling it would raise
        secret = {"id": "pho_msg_secret", "content": {"type": "text", "text": "secret"}}
        await ad._handle(failed(failure={"code": "RECIPIENT_UNREACHABLE", "detail": "secret"}, **secret))
        await ad._handle(failed("pho_prj_other", failure={"code": "OTHER"}))
        for bad in (failed(failure="x"), {"type": "message.failed", "data": 5}, failed()):
            await ad._handle(bad)

    asyncio.run(run())
    assert caplog.text.count("RECIPIENT_UNREACHABLE") == 1
    assert "secret" not in caplog.text and "OTHER" not in caplog.text


@pytest.mark.parametrize("start,seqs,warnings", [(3, [], 1), (9, [4, 5], 1), (9, [9], 0)])
def test_server_behind_cursor_warns_once(tmp_path, monkeypatch, caplog, start, seqs, warnings):
    class Behind(FakeSio):
        async def emit(self, name, data, callback=None):
            callback({"ok": True, "apiVersion": data["apiVersion"], "startSeq": start})
            for seq in seqs:
                self.h["delivery"](event(f"m{seq}"), {"seq": seq})
            self.h["disconnect"]()

    ad = _adapter(tmp_path, monkeypatch)
    ad._sio_factory, ad._state.cursor = Behind, 9

    async def run():
        await asyncio.wait_for(ad._stream_session(), 2)

    asyncio.run(run())
    assert caplog.text.count("behind the saved cursor") == warnings and ad._state.cursor == 9


@pytest.mark.parametrize("stable,delays", [(60, [1, 2, 4]), (0, [1, 1, 1])])
def test_backoff_resets_only_after_a_stable_session(tmp_path, monkeypatch, stable, delays):
    class Drops(FakeSio):
        async def emit(self, name, data, callback=None):
            callback({"ok": True, "apiVersion": data["apiVersion"]})
            self.h["disconnect"]()

    ad = _adapter(tmp_path, monkeypatch)
    ad._sio_factory, ad._running = Drops, True
    slept, sleep = [], asyncio.sleep

    async def record(delay, *a):
        slept.append(delay)
        ad._running = len(slept) < 3
        await sleep(0)

    monkeypatch.setattr(mod, "STABLE_SESSION", stable, raising=False)
    monkeypatch.setattr(mod.random, "random", lambda: 0.5)
    monkeypatch.setattr(mod.asyncio, "sleep", record)
    asyncio.run(ad._run())
    assert slept == delays


def test_client_leaves_sigint_alone(tmp_path, monkeypatch):
    seen = {}
    monkeypatch.setattr(mod.socketio, "AsyncClient", lambda **kw: seen.update(kw))
    _adapter(tmp_path, monkeypatch)  # sets the environment
    mod.Photon2Adapter(PlatformConfig(enabled=True))._sio_factory()
    assert seen == {"reconnection": False, "handle_sigint": False}


def test_non_ascii_handle_matches_nobody():
    allow = mod.parse_allowlist("sam@example.com")
    assert mod.screen_event(event(handle="SAM@example.com"), project_id=PROJECT, allowlist=allow)
    assert mod.screen_event(event(handle="ric\u212a@example.com"), project_id=PROJECT, allowlist=allow) is None
    assert mod.normalize_handle("ric\u212a@example.com") == ""


def test_later_parts_get_more_attempts(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "SEND_RETRY_DELAY", 0)
    script, sent = [], []

    async def post(request):
        sent.append(request.headers["Idempotency-Key"])
        return web.json_response({"id": "m"}, status=script.pop(0) if script else 202)

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")))
            ad._state.routes["s"] = {"space": "s", "agent": "a"}
            async with mod.aiohttp.ClientSession() as ad._session:
                script[:] = [202] + [503] * 5
                res = await ad.send("s", "word " * 1500)  # two parts
                assert res.success and len(sent) == 7 and len(set(sent[1:])) == 1  # one key throughout
                sent.clear()
                script[:] = [202] + [503] * 9
                res = await ad.send("s", "word " * 1500)
                assert res.raw_response == {"partial_overflow": True} and len(sent) == 7
                sent.clear()
                script[:] = [503] * 9
                assert not (await ad.send("s", "x")).success and len(sent) == 3  # the first part as before

    asyncio.run(run())


def _text(msg_id, body, space=None):
    ev = event(msg_id, content={"type": "text", "text": body})
    if space:
        ev["data"]["object"]["space"]["id"] = space
    return ev


def _photo(msg_id="photo"):
    return event(msg_id, content={"type": "attachment", "attachmentId": "a"})


def _behind_download(tmp_path, monkeypatch, scenario):
    """Run ``scenario(ad, got, release, connect)``: downloads hang until ``release``; ``got`` is (id, has control)."""
    got = []

    async def capture(ev):
        got.append((ev.message_id, ev.allow_gateway_control))

    async def run():
        release = asyncio.Event()

        async def content(request):
            await release.wait()
            return web.Response(body=b"%PDF", content_type="application/pdf")

        async with TestServer(_files(("attachments/{id}/content", content))) as server:
            ad = _running(tmp_path, monkeypatch, capture, [])
            ad._host = str(server.make_url("")).rstrip("/")

            async def connect(*deliveries):
                class Stream(FakeSio):
                    async def emit(self, name, data, callback=None):
                        callback({"ok": True, "apiVersion": data["apiVersion"]})
                        for seq, ev in deliveries:
                            self.h["delivery"](ev, {"seq": seq})
                        drop.append(self.h["disconnect"])
                drop = []
                ad._sio_factory = Stream
                session = asyncio.create_task(ad._stream_session())
                await asyncio.sleep(0.1)
                return session, drop[0]

            async with mod.aiohttp.ClientSession() as ad._session:
                await scenario(ad, got, release, connect)

    asyncio.run(run())


def test_overtaken_messages_lose_control(tmp_path, monkeypatch):
    async def scenario(ad, got, release, connect):
        session, drop = await connect((1, _photo()), (2, _text("approve", "/approve")),
                                      (3, _text("other", "/approve", "pho_spc_other")), (4, _text("deny", "/deny")),
                                      (5, _text("later", "/approve")))
        assert got == [("deny", True)]
        release.set()
        await asyncio.sleep(0.2)
        assert got == [("deny", True), ("photo", False), ("approve", False), ("other", True), ("later", True)]
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_overtaken_messages_stay_literal_after_a_drop(tmp_path, monkeypatch):
    queued = (2, _text("approve", "/approve")), (3, _text("deny", "/deny"))

    async def scenario(ad, got, release, connect):
        session, drop = await connect((1, _photo()), *queued)
        drop()
        release.set()
        await asyncio.wait_for(session, 2)
        assert got == [("deny", True), ("photo", False)] and ad._state.cursor == 1
        session, drop = await connect(*queued)  # the replay
        assert got[2:] == [("approve", False)] and ad._state.cursor == 3
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_stop_runs_again_in_its_place(tmp_path, monkeypatch):
    async def scenario(ad, got, release, connect):
        session, drop = await connect((1, _photo()), (2, _text("yes", "yes")), (3, _text("stop", "/stop")))
        assert got == [("stop", True)]
        release.set()
        await asyncio.sleep(0.2)
        assert got == [("stop", True), ("photo", False), ("yes", False), ("stop", True)]
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_stop_before_a_deny_stays_a_command(tmp_path, monkeypatch):
    async def scenario(ad, got, release, connect):
        session, drop = await connect((1, _photo()), (2, _text("stop", "/stop")), (3, _text("deny", "/deny")))
        release.set()
        await asyncio.sleep(0.2)
        assert got == [("stop", True), ("deny", True), ("photo", False), ("stop", True)]
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


@pytest.mark.parametrize("wait,overlaps", [(5, False), (0.05, True)])
def test_stop_waits_for_its_first_run(tmp_path, monkeypatch, wait, overlaps):
    monkeypatch.setattr(mod, "ABANDON_TIMEOUT", wait)

    async def scenario(ad, got, release, connect):
        finish, log = asyncio.Event(), []

        async def handle(ev):
            log.append(ev.message_id)
            if log == ["stop"]:  # the shortcut's run stays busy
                await finish.wait()
                log.append("stopped")
        ad.handle_message = handle
        stop = (2, _text("stop", "/stop"))
        session, drop = await connect((1, _photo()), stop)
        drop()
        release.set()
        await asyncio.wait_for(session, 2)
        session, drop = await connect(stop)  # replayed while the first run is still going
        finish.set()
        await asyncio.sleep(0.1)
        expected = ["stop", "photo", "stop", "stopped"] if overlaps else ["stop", "photo", "stopped", "stop"]
        assert log == expected and ad._state.cursor == 2
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_handled_command_is_not_run_again_by_a_later_download(tmp_path, monkeypatch):
    async def scenario(ad, got, release, connect):
        session, drop = await connect((1, _text("stop", "/stop")), (2, _photo()))
        release.set()
        await asyncio.sleep(0.2)
        assert got == [("stop", True), ("photo", True)]
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_cancelled_literal_command_stays_replayable(tmp_path, monkeypatch):
    ad = _adapter(tmp_path, monkeypatch)
    ad._overtaken["pho_spc_" + PHONE] = 9

    async def handle(ev):
        raise asyncio.CancelledError

    async def run():
        ad.handle_message = handle
        with pytest.raises(asyncio.CancelledError):
            await ad._handle(_text("lit", "/approve"), None, 2)
        assert not ad._dedup.contains("lit")

    asyncio.run(run())


# -- parallel tasks in one DM -------------------------------------------------

SPACE, OTHER = "pho_spc_" + PHONE, "pho_spc_" + EMAIL.lower()
T1, T2 = SPACE + "~t1", SPACE + "~t2"


def _msg(msg_id, body, parent=None, handle=PHONE):
    ev = event("pho_msg_" + msg_id, handle=handle, content={"type": "text", "text": body})
    if parent:
        ev["data"]["object"]["parentMessageId"] = parent if parent.startswith("pho_msg_") else "pho_msg_" + parent
    return ev


def _with_api(tmp_path, monkeypatch, scenario):
    """``scenario(ad, sent)`` against a fake API; ``sent`` holds every message body but typing, ids pho_msg_out<n>."""
    sent = []

    async def post(request):
        if request.content_type.startswith("multipart"):
            return web.json_response({"id": "pho_att_up"}, status=201)
        body = await request.json()
        if body["content"]["type"] == "typing":
            sent_typing.append(body["content"]["active"])
            return web.json_response({}, status=202)
        sent.append(body)
        return web.json_response({"id": f"pho_msg_out{len(sent)}"}, status=202)

    async def lookup(request):  # any message is one of ours, in the first DM
        return web.json_response({"id": request.match_info["id"], "space": {"id": SPACE}, "sentBy": AGENT})

    sent_typing = []

    async def run():
        app = web.Application()
        app.router.add_post(f"/v1/projects/{PROJECT}/messages", post)
        app.router.add_post(f"/v1/projects/{PROJECT}/attachments", post)
        app.router.add_get(f"/v1/projects/{PROJECT}/messages/{{id}}", lookup)
        async with TestServer(app) as server:
            ad = _adapter(tmp_path, monkeypatch, PHOTON2_API_HOST=str(server.make_url("")),
                          PHOTON2_ALLOWED_USERS=f"{PHONE},{EMAIL}")
            ad.typing_sent = sent_typing
            async with mod.aiohttp.ClientSession() as ad._session:
                await scenario(ad, sent)
                await asyncio.gather(*ad._reply_tasks, *ad._read_tasks)

    asyncio.run(run())


def _capture(ad):
    got = []

    async def capture(ev):
        got.append(ev)
    ad.handle_message = capture
    return got


async def _until(condition):
    for _ in range(500):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("timed out")


def _quotes(sent):
    return {b["content"]["text"]: b.get("parentMessageId") for b in sent}


ACK = "Started. To follow up: /t{n} and your message. To stop: /t{n} /stop"


def test_tasks_run_concurrently(tmp_path, monkeypatch):
    async def scenario(ad, sent):
        gates = {name: asyncio.Event() for name in ("boots", "sam", "plain")}
        running, cancelled = set(), []

        async def handler(ev):  # the real BasePlatformAdapter.handle_message runs this
            running.add(ev.text)
            try:
                await gates[ev.text].wait()
            except asyncio.CancelledError:
                cancelled.append(ev.text)
                raise
            running.discard(ev.text)
            return "done " + ev.text

        ad.set_message_handler(handler)
        await ad._handle(_msg("boots", "/task boots"))
        await ad._handle(_msg("sam", "/Task sam"))
        await ad._handle(_msg("plain", "plain"))
        await _until(lambda: running == {"boots", "sam", "plain"})
        assert len(ad._active_sessions) == 3 and not ad._pending_messages

        gates["sam"].set()
        await _until(lambda: "**Task 2**\ndone sam" in _quotes(sent))
        assert running == {"boots", "plain"} and not cancelled
        gates["boots"].set()
        gates["plain"].set()
        await _until(lambda: not ad._active_sessions)
        await asyncio.gather(*ad._reply_tasks)
        assert not cancelled
        assert _quotes(sent) == {
            "**Task 1**\n" + ACK.format(n=1): "pho_msg_boots", "**Task 2**\n" + ACK.format(n=2): "pho_msg_sam",
            "**Task 2**\ndone sam": "pho_msg_sam", "**Task 1**\ndone boots": "pho_msg_boots",
            "done plain": "pho_msg_plain"}
        await ad.cancel_background_tasks()

    _with_api(tmp_path, monkeypatch, scenario)


def test_follow_ups_reach_their_task(tmp_path, monkeypatch):
    png = tmp_path / "a.pdf"
    png.write_bytes(b"%PDF")

    async def scenario(ad, sent):
        got = _capture(ad)
        await ad._handle(_msg("a", "/task alpha"))
        await ad._handle(_msg("b", "/task beta"))
        await _until(lambda: len(sent) == 2)
        ack = f"pho_msg_out{1 + ['**Task 1**' in b['content']['text'] for b in sent].index(True)}"
        result = await ad.send(T1, "result", reply_to="")  # nothing to quote from Hermes: the task's first message
        assert sent[-1]["parentMessageId"] == "pho_msg_a" and sent[-1]["content"]["text"] == "**Task 1**\nresult"
        got.clear()
        for ev in (_msg("f1", "/t1 by number"), _msg("f2", "by root", parent="a"), _msg("f3", "by ack", parent=ack),
                   _msg("f4", "by result", parent=result.message_id), _msg("f5", "by follow-up", parent="f2"),
                   _msg("f6", "other", parent="b"), _msg("f7", "/t2 prefix wins", parent="a")):
            await ad._handle(ev)
        assert [(e.source.chat_id, e.text) for e in got] == [
            (T1, "by number"), (T1, "by root"), (T1, "by ack"), (T1, "by result"), (T1, "by follow-up"),
            (T2, "other"), (T2, "prefix wins")]

        await ad.send(T1, "re", reply_to="pho_msg_f2")  # Hermes' anchor is kept
        assert sent[-1]["parentMessageId"] == "pho_msg_f2"
        await ad.send_document(T2, str(png), caption="the file")
        assert [b.get("parentMessageId") for b in sent[-2:]] == ["pho_msg_b", "pho_msg_b"]
        assert sent[-1]["content"]["text"] == "**Task 2**\nthe file"
        assert ad._state.task_messages[f"pho_msg_out{len(sent) - 1}"] == T2  # the file itself
        long = await ad.send(T1, "word " * 1500)
        assert {ad._state.task_messages[i] for i in (long.message_id, *long.continuation_message_ids)} == {T1}

        got.clear()
        tap = _tap("pho_msg_tap", parent=result.message_id)
        await ad._handle(tap)
        assert [(e.source.chat_id, e.allow_gateway_control) for e in got] == [(T1, False)]

        done = await mod._standalone_send(PlatformConfig(), T2, "from cron")
        assert done["success"] and sent[-1]["parentMessageId"] == "pho_msg_b"
        assert sent[-1]["content"]["text"] == "**Task 2**\nfrom cron" and sent[-1]["spaceId"] == SPACE
        assert (await ad.send(SPACE + "~t3", "x")).error.startswith("no route")

        await ad.send_typing(T1)
        await ad.send_typing(SPACE)
        await ad.stop_typing(T1)
        assert ad.typing_sent == [True, True]  # the DM's bubble stays for the other chat
        await ad.stop_typing(SPACE)
        assert ad.typing_sent == [True, True, False]

    _with_api(tmp_path, monkeypatch, scenario)


def test_tasks_do_not_cross_dms(tmp_path, monkeypatch):
    async def scenario(ad, sent):
        got = _capture(ad)
        await ad._handle(_msg("a", "/task alpha"))
        await _until(lambda: len(sent) == 1)
        got.clear()
        await ad._handle(_msg("u", "unknown parent", parent="nothing"))
        await ad._handle(_msg("x1", "root of another DM", parent="a", handle=EMAIL.lower()))
        await ad._handle(_msg("x2", "its ack", parent="out1", handle=EMAIL.lower()))
        assert [(e.source.chat_id, e.text) for e in got] == [
            (SPACE, "unknown parent"), (OTHER, "root of another DM"), (OTHER, "its ack")]

        got.clear()
        sent.clear()
        no_task = "No such task. Start one with /task and what to do."
        await ad._handle(_msg("x3", "/t1 steal", parent="a", handle=EMAIL.lower()))
        await asyncio.gather(*ad._reply_tasks)
        await ad._handle(_msg("x3", "/t1 steal", parent="a", handle=EMAIL.lower()))  # answered once
        await ad._handle(_msg("z", "/t0 x"))
        await ad._handle(_msg("e", "/task  "))
        await ad._handle(_msg("e1", "/t1"))
        await asyncio.gather(*ad._reply_tasks)
        usage = "Write /task and what to do, or for task 1 /t1 and your message."
        assert not got and sorted((b["spaceId"], b["parentMessageId"], b["content"]["text"]) for b in sent) == sorted([
            (OTHER, "pho_msg_x3", no_task), (SPACE, "pho_msg_z", no_task),
            (SPACE, "pho_msg_e", usage), (SPACE, "pho_msg_e1", usage)])

        await ad._handle(_msg("c", "/task gamma", handle=EMAIL.lower()))
        await ad._handle(_msg("x4", "/t1 mine", handle=EMAIL.lower()))
        assert [(e.source.chat_id, e.text) for e in got] == [(OTHER + "~t1", "gamma"), (OTHER + "~t1", "mine")]

        await asyncio.gather(*ad._reply_tasks)
        before = (json.dumps([ad._state.tasks, ad._state.task_messages]), len(sent), len(got))
        for body in ("/task x", "/t1 x", "/t9 x", "/task"):
            await ad._handle(_msg("s" + body[-1], body, parent="a", handle="+15559999999"))
        assert not ad._reply_tasks
        assert before == (json.dumps([ad._state.tasks, ad._state.task_messages]), len(sent), len(got))

    _with_api(tmp_path, monkeypatch, scenario)


def test_task_approvals_and_stop_are_isolated(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock

    from approval import gate
    from approval.gateway_wait import _ApprovalEntry
    from gateway.config import GatewayConfig, Platform
    from gateway.run import GatewayRunner

    async def scenario(ad, sent):
        got = _capture(ad)
        for ev in (_msg("a", "/task alpha"), _msg("b", "/task beta"), _msg("m", "main"),
                   _msg("s1", "/t1 /stop"), _msg("y1", "/t1 /approve"), _msg("y2", "/t2 /approve"),
                   _msg("y", "/approve"), _msg("s", "/stop")):
            await ad._handle(ev)
        ev = {e.message_id.removeprefix("pho_msg_"): e for e in got}
        keys = {name: ad._event_session_key(ev[name]) for name in ("a", "b", "m")}
        assert len(set(keys.values())) == 3 and ad._event_session_key(ev["s1"]) == keys["a"]

        runner = object.__new__(GatewayRunner)
        runner.config = GatewayConfig(platforms={Platform("photon2"): PlatformConfig(enabled=True)})
        runner.adapters = {Platform("photon2"): MagicMock(send=AsyncMock())}
        runner.hooks = SimpleNamespace(emit=AsyncMock(), loaded_hooks=False)
        runner.session_store = MagicMock()
        runner._is_user_authorized = lambda _source: True
        runner._is_user_authorized_for_source = lambda source, **kw: True

        pending = _ApprovalEntry({"command": "rm -rf /tmp/x"})
        gate._gateway_queues.clear()
        gate._gateway_queues[keys["a"]] = [pending]
        try:
            await runner._handle_approve_command(ev["y"])
            await runner._handle_approve_command(ev["y2"])
            assert not pending.event.is_set()
            await runner._handle_approve_command(ev["y1"])
            assert pending.event.is_set() and pending.result == "once"
        finally:
            gate._gateway_queues.clear()

        interrupted = []

        async def interrupt(session_key, source, **kw):
            interrupted.append(session_key)

        def entry(key):
            return SimpleNamespace(session_key=key, session_id=key)
        runner._interrupt_and_clear_session = interrupt
        runner._running_agents = {keys["a"]: object(), keys["b"]: object()}
        source = ev["s"].source
        assert runner._chat_scoped_run_keys(source, runner._same_chat_runs(source, keys["m"])) == []
        for name, expected in (("s", []), ("s1", [keys["a"]])):
            interrupted.clear()
            own = ad._event_session_key(ev[name])
            runner.session_store = SimpleNamespace(
                get_or_create_session=lambda s, own=own: entry(own), snapshot_stop_targets=lambda *a, **k: [],
                _generate_session_key=lambda s, own=own: own)
            await runner._handle_stop_command(ev[name])
            assert interrupted == expected

    _with_api(tmp_path, monkeypatch, scenario)


@pytest.mark.parametrize("stop,urgent,got_after", [
    # what /stop, the chat it stops, and who keeps control once the download it overtook is done
    (_msg("stop", "/t1 /stop"), True, {"t": False, "main": True, "other": True}),
    (_msg("stop", "/stop", parent="a"), True, {"t": False, "main": True, "other": True}),
    (_msg("stop", "/stop"), True, {"t": True, "main": False, "other": True}),
    (_msg("stop", "/task /stop"), False, {"t": True, "main": True, "other": True}),
])
def test_stop_overtakes_only_its_own_chat(tmp_path, monkeypatch, stop, urgent, got_after):
    async def scenario(ad, got, release, connect):
        ad._state.tasks[SPACE] = ["pho_msg_a", "pho_msg_b"]
        ad._state.record(T1, "pho_msg_a")
        ad._state.routes[SPACE] = {"space": SPACE, "agent": "a"}
        session, drop = await connect((1, _photo()), (2, _msg("t", "/t1 /approve")), (3, _msg("main", "/approve")),
                                      (4, _msg("other", "/t2 /approve")), (5, stop))
        assert got == ([("pho_msg_stop", True)] if urgent else [])
        release.set()
        await asyncio.sleep(0.2)
        control = {i.removeprefix("pho_msg_"): c for i, c in got}
        assert {k: control[k] for k in got_after} == got_after
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_replayed_task_is_not_duplicated(tmp_path, monkeypatch):
    got, failing = [], [True]

    async def handle(ev):
        got.append((ev.message_id, ev.source.chat_id))
        if failing and failing.pop():
            raise RuntimeError("boom")

    async def scenario(ad, sent):
        ad.handle_message, ad._running, ad._sio_factory = handle, True, FakeSio
        task, follow = _msg("a", "/task alpha"), _msg("f", "/t1 more")
        for script in ([(1, task)], [(1, task), (1, task), (2, task), (3, follow)], [(1, task), (3, follow)]):
            FakeSio.script = script  # a failed hand-off, its replay with repeats, a reconnect
            await ad._stream_session()
            await asyncio.gather(*ad._reply_tasks)
        assert got == [("pho_msg_a", T1)] * 2 + [("pho_msg_f", T1)] and len(sent) == 1

        again = mod.Photon2Adapter(_config(), sio_factory=FakeSio)
        again.handle_message, again._running, again._session = handle, True, ad._session
        got.clear()
        FakeSio.script = [(1, task), (3, follow)]  # covered by the saved cursor
        await again._stream_session()
        assert not got
        FakeSio.script = [(4, task), (5, _msg("f2", "plain reply", parent="a"))]  # Hermes does get it again
        await again._stream_session()
        await asyncio.gather(*again._reply_tasks)
        assert got == [("pho_msg_a", T1), ("pho_msg_f2", T1)] and len(sent) == 1
        assert again._state.tasks == {SPACE: ["pho_msg_a"]}

    _with_api(tmp_path, monkeypatch, scenario)


def test_task_state_file(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    base = {"projectId": PROJECT, "cursor": 5, "routes": {SPACE: {"space": SPACE, "agent": "a"}}}

    def load(**extra):
        path.write_text(json.dumps({**base, **extra}))
        state = mod._State(path, PROJECT)
        assert (state.cursor, state.routes) == (5, base["routes"])  # never lost to bad task data
        return state

    for extra in ({}, {"tasks": None, "task_messages": []}, {"tasks": "x", "task_messages": 5},
                  {"tasks": {SPACE: "x", "": ["a"]}}, {"tasks": {SPACE: ["a", 5]}}, {"tasks": {SPACE: [""]}},
                  {"task_messages": {"a": 5, "b": SPACE, "": T1}}):
        state = load(**extra)
        assert (state.tasks, state.task_messages) == ({}, {})
        assert state.route(T1) is None and state.route(SPACE)

    state = load()
    assert state.new_task(SPACE, "a") == T1 and state.new_task(SPACE, "b") == T2 and state.new_task(SPACE, "a") == T1
    state.record(T1, "a", None, "")
    state.record(T2, *(f"m{i}" for i in range(mod.TASK_MESSAGES_MAX)))
    again = mod._State(path, PROJECT)
    assert again.tasks == {SPACE: ["a", "b"]} and again.route(T2) == base["routes"][SPACE]
    assert len(again.task_messages) == mod.TASK_MESSAGES_MAX and "a" not in again.task_messages  # oldest dropped
    assert list(again.task_messages)[-1] == f"m{mod.TASK_MESSAGES_MAX - 1}"
    assert path.stat().st_mode & 0o777 == 0o600


def test_messages_without_task_syntax_are_unchanged(tmp_path, monkeypatch):
    async def scenario(ad, sent):
        got = _capture(ad)
        bodies = ["hi", "/tasks", "/title x", "/t", "/tab", "/taskx a", "/t1x", "see /task x", "/stop", "/approve"]
        for i, body in enumerate(bodies):
            await ad._handle(_msg(str(i), body))
        assert [(e.source.chat_id, e.text) for e in got] == [(SPACE, b) for b in bodies]
        await ad.send(SPACE, "ok", reply_to="pho_msg_0")
        await ad.send(SPACE, "alone")
        route = {"spaceId": SPACE, "senderId": AGENT["id"]}
        assert sent == [{**route, "parentMessageId": "pho_msg_0",
                         "content": {"type": "text", "format": "markdown", "text": "ok"}},
                        {**route, "content": {"type": "text", "format": "markdown", "text": "alone"}}]
        assert not ad._state.tasks and not ad._state.task_messages and not ad._reply_tasks

    _with_api(tmp_path, monkeypatch, scenario)


@pytest.mark.parametrize("queued", ["/t1 more", "/task new"])
def test_stop_waits_for_its_queued_parent(tmp_path, monkeypatch, queued):
    async def scenario(ad, got, release, connect):
        ad._state.tasks[SPACE] = ["pho_msg_a"]
        ad._state.routes[SPACE] = {"space": SPACE, "agent": "a"}
        handled, capture = [], ad.handle_message

        async def handle(ev):
            handled.append((ev.source.chat_id, ev.text))
            await capture(ev)
        ad.handle_message = handle
        session, _ = await connect((1, _photo()), (2, _msg("q", queued)), (3, _msg("stop", "/stop", parent="q")))
        assert got == []  # it would have stopped the main chat
        release.set()
        await asyncio.sleep(0.2)
        assert handled[-1] == (T1 if queued.startswith("/t1") else T2, "/stop")
        assert (SPACE, "/stop") not in handled
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_task_prompts_name_their_task():
    prompt = "run: x /stop /deny\nReply `/approve` or /deny"
    text, parent = mod._for_task(2, "pho_msg_b", prompt, None)
    assert text.startswith(f"**Task 2**\n{prompt}\n\n") and "/t2 /approve" in text and parent == "pho_msg_b"  # shown as is
    assert mod._for_task(2, None, "see /etc/deny", None)[0] == "**Task 2**\nsee /etc/deny"
    assert mod._for_task(0, None, prompt, None) == (prompt, None)


# -- a model call places plain messages (auto_tasks) ---------------------------

class FakeLlm:
    """Scripted verdicts: a string, an exception to raise, or a coroutine function to await."""

    def __init__(self, *verdicts):
        self.verdicts, self.calls = list(verdicts), []

    async def acomplete(self, messages, **kw):
        self.calls.append((messages, kw))
        verdict = self.verdicts.pop(0)
        if callable(verdict):
            verdict = await verdict()
        if isinstance(verdict, BaseException):
            raise verdict
        return SimpleNamespace(text=verdict)


def _auto(ad, *verdicts):
    ad._llm = FakeLlm(*verdicts)
    return ad._llm


def _key(ad, chat=SPACE, user=PHONE):
    return ad._source_session_key(ad.build_source(chat_id=chat, chat_type="dm", user_id=user))


def _busy(ad, *chats):
    ad._active_sessions.update({_key(ad, chat): asyncio.Event() for chat in chats})


def _placed(got):
    return [(e.source.chat_id, e.text, e.allow_gateway_control) for e in got]


@pytest.fixture
def _no_prompts():
    from approval import clarify_gateway, gate, slash_confirm
    stores = (gate._gateway_queues, clarify_gateway._entries, clarify_gateway._session_index, slash_confirm._pending)
    for store in stores:
        store.clear()
    yield
    for store in stores:
        store.clear()


def _wait_on(kind, key):
    from approval import clarify_gateway, gate, slash_confirm
    if kind == "approval":
        gate._gateway_queues[key] = [object()]
    elif kind == "clarify":
        clarify_gateway.register("c1", key, "which?", ["a", "b"], authority={})
    else:
        slash_confirm.register(key, "s1", "reload", None, authority={})


def test_auto_second_job_runs_beside_the_first(tmp_path, monkeypatch):
    async def scenario(ad, sent):
        llm = _auto(ad, "new")
        gates = {name: asyncio.Event() for name in ("book a hotel", "reply to Sam")}
        running, cancelled = set(), []

        async def handler(ev):
            running.add(ev.text)
            try:
                await gates[ev.text].wait()
            except asyncio.CancelledError:
                cancelled.append(ev.text)
                raise
            running.discard(ev.text)
            return "done " + ev.text

        ad.set_message_handler(handler)
        await ad._handle(_msg("a", "book a hotel"))
        await ad._handle(_msg("b", "reply to Sam"))
        await _until(lambda: running == set(gates))
        assert len(ad._active_sessions) == 2 and not ad._pending_messages and len(llm.calls) == 1
        messages, kw = llm.calls[0]
        assert messages[1]["content"] == ("[MAIN] (working on it now)\nOwner: book a hotel\n"
                                          "Assistant: (no answer yet)\n\nNew message:\nreply to Sam")
        assert kw == {"temperature": 0, "max_tokens": 200, "timeout": 8, "purpose": "route message"}
        for gate_ in gates.values():
            gate_.set()
        await _until(lambda: not ad._active_sessions and len(sent) == 3)
        assert not cancelled
        ack = "**Task 1**\nStarted separately. To follow up: /t1 and your message. To stop: /t1 /stop"
        assert _quotes(sent) == {ack: "pho_msg_b", "**Task 1**\ndone reply to Sam": "pho_msg_b",
                                 "done book a hotel": "pho_msg_a"}
        assert ad._recent[T1][:2] == ("reply to Sam", "done reply to Sam")  # the ack is not an answer
        await ad.cancel_background_tasks()

    _with_api(tmp_path, monkeypatch, scenario)


async def _hang():
    await asyncio.sleep(5)


@pytest.mark.parametrize("verdict,busy,idle", [
    ("MAIN", (SPACE, "more", True), None),
    (" t1\n", (T1, "more", False), (T1, "more", False)),
    ("UNSURE", (SPACE, "/queue more", True), None),
    ("T1 I think", (SPACE, "/queue more", True), None),
    ("T2", (SPACE, "/queue more", True), None),  # not offered
    (_hang, (SPACE, "/queue more", True), None),
    (RuntimeError("secret"), (SPACE, "/queue more", True), None),
    ("NEW", (T2, "more", False), None),
])
def test_auto_verdicts(tmp_path, monkeypatch, _no_prompts, verdict, busy, idle):
    monkeypatch.setattr(mod, "ROUTE_TIMEOUT", 0.05)

    async def scenario(ad, sent):
        got = _capture(ad)
        await ad._handle(_msg("t", "/task alpha"))
        plain = _msg("today", "more", parent="nothing")
        await ad._handle(plain)
        today = got[-1]
        for main_busy, expected in ((True, busy), (False, idle)):
            got.clear()
            ad._dedup.discard("pho_msg_today")
            _auto(ad, verdict)
            ad._note(T1, asked="alpha")
            ad._active_sessions.clear()
            if main_busy:
                _busy(ad, SPACE)
            await ad._handle(plain)
            assert _placed(got) == [expected or (SPACE, "more", True)] and len(ad._llm.calls) == 1
            if expected is None or expected == (SPACE, "more", True):
                assert got[0] == today  # the very same event
            ad._state.task_messages.pop("pho_msg_today", None)  # not a replay
            ad._state.tasks[SPACE] = ["pho_msg_t"]

    _with_api(tmp_path, monkeypatch, scenario)


def test_auto_queue_word_starts_a_task_instead(tmp_path, monkeypatch):
    async def scenario(ad, sent):
        got = _capture(ad)
        _auto(ad, "UNSURE")
        _busy(ad, SPACE)
        await ad._handle(_msg("a", "Clear the shed tomorrow"))
        assert _placed(got) == [(T1, "Clear the shed tomorrow", False)]

    _with_api(tmp_path, monkeypatch, scenario)


def test_auto_asks_only_about_plain_messages(tmp_path, monkeypatch, _no_prompts):
    async def scenario(ad, sent):
        got = _capture(ad)
        llm = _auto(ad)  # any call would fail on the empty script and be counted
        await ad._handle(_msg("idle", "hello"))  # nothing to confuse it with
        ad._state.tasks[SPACE] = ["pho_msg_root"]
        ad._state.record(T1, "pho_msg_root")
        await ad._handle(_msg("idle2", "hello"))  # a task, but long idle
        ad._note(T1, asked="alpha")
        _busy(ad, SPACE)
        for i, body in enumerate(["/stop", "/approve", "/new", "/t1 x", "/task y", "  /t1 /stop", "restart gateway"]):
            await ad._handle(_msg(f"c{i}", body))
        await ad._handle(_msg("p", "about that", parent="root"))
        await ad._handle(_photo("pho_msg_photo"))
        await ad._handle(event("pho_msg_voice", content={"type": "voice", "attachmentId": "v"}))
        await ad._handle(_tap("pho_msg_tap"))
        await ad._handle(_msg("s", "steal", handle="+15559999999"))
        for kind in ("approval", "clarify", "confirm"):
            _wait_on(kind, _key(ad))
            await ad._handle(_msg(kind, "yes"))
            assert got[-1].source.chat_id == SPACE and got[-1].text == "yes" and got[-1].allow_gateway_control
            from approval import clarify_gateway, gate, slash_confirm
            for store in (gate._gateway_queues, clarify_gateway._entries, clarify_gateway._session_index,
                          slash_confirm._pending):
                store.clear()
        assert llm.calls == [] and len(got) == 16

    _with_api(tmp_path, monkeypatch, scenario)


def test_auto_is_opt_in(tmp_path, monkeypatch, caplog):
    _adapter(tmp_path, monkeypatch)
    llm = FakeLlm()
    on = PlatformConfig(enabled=True, extra={"auto_tasks": True})
    assert mod.Photon2Adapter(PlatformConfig(enabled=True), llm=llm)._llm is None
    assert mod.Photon2Adapter(PlatformConfig(enabled=True, extra={"auto_tasks": "yes"}), llm=llm)._llm is None
    assert mod.Photon2Adapter(on, llm=llm)._llm is llm and not caplog.records
    seen = {}

    class Ctx:
        def register_platform(self, **kwargs):
            seen.update(kwargs)

    mod.register(Ctx())  # a host without ctx.llm
    caplog.clear()
    assert seen["adapter_factory"](on)._llm is None
    assert [r.getMessage() for r in caplog.records if "auto_tasks" in r.getMessage()] == [
        "photon2: auto_tasks is off, this Hermes gives plugins no model access"]
    Ctx.llm = llm
    mod.register(Ctx())
    assert seen["adapter_factory"](on)._llm is llm
    assert seen["adapter_factory"](PlatformConfig(enabled=True))._llm is None


def test_auto_never_guesses_into_a_pending_prompt(tmp_path, monkeypatch, _no_prompts):
    async def scenario(ad, sent):
        got = _capture(ad)
        ad._state.tasks[SPACE] = ["pho_msg_a", "pho_msg_b"]
        _busy(ad, SPACE, T1, T2)
        _wait_on("approval", _key(ad, T1))
        llm = _auto(ad, "T1")
        await ad._handle(_msg("y", "yes"))
        assert "[T1]" not in llm.calls[0][0][1]["content"] and "[T2]" in llm.calls[0][0][1]["content"]
        assert _placed(got) == [(SPACE, "/queue yes", True)]

        for kind in ("approval", "clarify", "confirm"):  # it starts waiting while the model thinks
            async def late(kind=kind):
                _wait_on(kind, _key(ad, T2))
                return "T2"
            got.clear()
            _auto(ad, late)
            await ad._handle(_msg("late" + kind, "yes"))
            assert _placed(got) == [(SPACE, "/queue yes", True)]
            from approval import clarify_gateway, gate, slash_confirm
            for store in (gate._gateway_queues, clarify_gateway._entries, clarify_gateway._session_index,
                          slash_confirm._pending):
                store.clear()

        async def main_asks():
            _wait_on("approval", _key(ad))
            return "NEW"
        got.clear()
        _auto(ad, main_asks)
        await ad._handle(_msg("m", "yes"))
        assert _placed(got) == [(SPACE, "yes", True)]  # as without auto_tasks

    _with_api(tmp_path, monkeypatch, scenario)


@pytest.mark.parametrize("verdict", ["UNSURE", "NEW", "MAIN"])
def test_auto_stop_overtakes_the_model_call(tmp_path, monkeypatch, verdict):
    async def scenario(ad, got, release, connect):
        texts = []

        async def handle(ev):
            texts.append((ev.source.chat_id, ev.text, ev.allow_gateway_control))
        ad.handle_message = handle
        ad._state.routes[SPACE] = {"space": SPACE, "agent": "a"}
        _busy(ad, SPACE)

        async def slow():
            await release.wait()
            return verdict
        _auto(ad, slow)
        session, _ = await connect((1, _msg("m", "also the prices")), (2, _msg("s", "/stop")))
        assert texts == [(SPACE, "/stop", True)]
        release.set()
        await asyncio.sleep(0.2)
        assert texts == [(SPACE, "/stop", True), (SPACE, "also the prices", False), (SPACE, "/stop", True)]
        assert not ad._state.tasks
        session.cancel()

    _behind_download(tmp_path, monkeypatch, scenario)


def test_auto_replay_makes_one_task(tmp_path, monkeypatch):
    async def scenario(ad, sent):
        got, failing = [], [True]

        async def handle(ev):
            got.append((ev.source.chat_id, ev.allow_gateway_control))
            if failing and failing.pop():
                raise RuntimeError("boom")
        ad.handle_message = handle
        _auto(ad, "NEW")
        _busy(ad, SPACE)
        msg = _msg("a", "something else")
        with pytest.raises(RuntimeError):
            await ad._handle(msg)
        await ad._handle(msg)  # main still busy: no second call, no second task
        await asyncio.gather(*ad._reply_tasks)
        assert got == [(T1, False)] * 2 and len(ad._llm.calls) == 1 and ad._state.tasks == {SPACE: ["pho_msg_a"]}
        assert [b["content"]["text"].split(".")[0] for b in sent] == ["**Task 1**\nStarted separately"]

        again = mod.Photon2Adapter(_config(), sio_factory=FakeSio)
        again.handle_message, again._session = handle, ad._session
        llm = _auto(again)
        _busy(again, SPACE)
        got.clear()
        await again._handle(msg)
        assert got == [(T1, False)] and not llm.calls and len(sent) == 1
        assert again._state.tasks == {SPACE: ["pho_msg_a"]}

    _with_api(tmp_path, monkeypatch, scenario)


def test_auto_prompt_is_cut_per_dm_and_never_logged(tmp_path, monkeypatch, caplog):
    caplog.set_level("DEBUG")

    async def scenario(ad, sent):
        _capture(ad)
        llm = _auto(ad, "zebra-verdict", RuntimeError("zebra-error"))
        _busy(ad, SPACE)
        ad._state.tasks[OTHER] = ["pho_msg_o"]
        ad._note(OTHER, asked="walrus-other")
        ad._note(OTHER + "~t1", asked="walrus-task")
        _busy(ad, OTHER, OTHER + "~t1")
        ad._note(SPACE, asked="x" * 500 + "cut-ask")
        ad._state.routes[SPACE] = {"space": SPACE, "agent": "a"}
        assert (await ad.send(SPACE, "y" * 500 + "cut-answer")).success
        for i in (1, 2):
            await ad._handle(_msg(f"z{i}", "zebra-message"))
        first = llm.calls[0][0][1]["content"]
        assert first == ("[MAIN] (working on it now)\nOwner: " + "x" * 500 + "\nAssistant: " + "y" * 500
                         + "\n\nNew message:\nzebra-message")
        assert not any("walrus" in m[1]["content"] for m, _ in llm.calls)
        assert "RuntimeError" in caplog.text
        for secret in ("zebra", "walrus", "x" * 20, "y" * 20):
            assert secret not in caplog.text
        ad._state.save()
        assert "zebra" not in mod._state_path().read_text()

    _with_api(tmp_path, monkeypatch, scenario)


def test_auto_offers_the_newest_tasks(tmp_path, monkeypatch):
    async def scenario(ad, sent):
        _capture(ad)
        llm = _auto(ad, "T9", "MAIN")
        ad._state.tasks[SPACE] = [f"pho_msg_r{n}" for n in range(1, 8)]
        for n in range(1, 8):
            ad._note(f"{SPACE}~t{n}", asked=f"job {n}")
            ad._recent[f"{SPACE}~t{n}"] = (f"job {n}", "", time.monotonic() - 100 + n)
        ad._recent[SPACE + "~t7"] = ("job 7", "", time.monotonic() - mod.ROUTE_RECENT - 1)
        await ad._handle(_msg("a", "and?"))
        assert re.findall(r"\[(\w+)\]", llm.calls[0][0][1]["content"]) == ["MAIN", "T6", "T5", "T4", "T3", "T2"]

    _with_api(tmp_path, monkeypatch, scenario)


# -- one iMessage, several events (merge_window) -------------------------------

def _file(msg_id, parent=None, handle=PHONE):
    ev = event("pho_msg_" + msg_id, handle=handle, content={"type": "attachment", "attachmentId": "att_" + msg_id})
    if parent:
        ev["data"]["object"]["parentMessageId"] = "pho_msg_" + parent
    return ev


def _merging(tmp_path, monkeypatch, scenario, window=0.3):
    """``scenario(ad, got, deliver, drop)`` over a live stream; ``deliver`` numbers events from 1, ``drop`` ends it."""
    async def fetch(session, host, project, key, attachment_id, *args):
        return f"/cache/{attachment_id}.pdf", "application/pdf"
    monkeypatch.setattr(mod, "_fetch", fetch)

    class Stream(FakeSio):
        async def emit(self, name, data, callback=None):
            callback({"ok": True, "apiVersion": data["apiVersion"]})
            live.append(self)

    live: list = []

    async def run(ad, sent):
        got = _capture(ad)
        ad._merge_window, ad._running, ad._sio_factory = window, True, Stream
        tasks: list = []

        async def connect():
            before = len(live)
            tasks.append(asyncio.create_task(ad._stream_session()))
            await _until(lambda: len(live) > before)

        def deliver(*events, start=1):
            for seq, ev in enumerate(events, start):
                live[-1].h["delivery"](ev, {"seq": seq})

        async def drop():
            live[-1].h["disconnect"]()
            await asyncio.wait_for(tasks[-1], 5)

        await connect()
        await scenario(ad, got, deliver, SimpleNamespace(drop=drop, connect=connect))
        if not tasks[-1].done():
            await drop()

    _with_api(tmp_path, monkeypatch, run)


def _parts(e):
    return (e.message_id.removeprefix("pho_msg_"), e.source.chat_id, e.text,
            [Path(u).stem.removeprefix("att_") for u in e.media_urls])


@pytest.mark.parametrize("order", [("f1", "text", "f2"), ("f1", "f2", "text")])
def test_merge_sent_together(tmp_path, monkeypatch, order):
    async def scenario(ad, got, deliver, stream):
        read = []
        ad._mark_read = lambda space, agent: read.append(space)
        for seq, name in enumerate(order, 1):  # each gap is shorter than the window, all of them together are not
            deliver(_msg(name, "two files") if name == "text" else _file(name), start=seq)
            await asyncio.sleep(0.2)
        assert not got and ad._state.cursor == 0 and len(read) == 3
        await _until(lambda: got)
        await asyncio.sleep(0.1)
        assert [_parts(e) for e in got] == [("text", SPACE, "two files", ["f1", "f2"])]
        assert got[0].message_type == mod.MessageType.DOCUMENT and ad._state.cursor == 3
        assert all(ad._dedup.contains("pho_msg_" + name) for name in order)

    _merging(tmp_path, monkeypatch, scenario)


def test_merge_text_goes_at_once_and_its_files_follow(tmp_path, monkeypatch):
    """Seen live: files 2 to 3.3 s behind their text, 0.5 to 0.9 s apart, with status events in between."""
    async def scenario(ad, got, deliver, stream):
        status = {"type": "message.updated", "data": {"projectId": PROJECT, "object": {"id": "pho_msg_out"}}}
        deliver(_msg("t", "two files"))
        await asyncio.sleep(0.2)
        assert [_parts(e) for e in got] == [("t", SPACE, "two files", [])] and got[0].allow_gateway_control
        await asyncio.sleep(3.1)
        deliver(status, _file("f1"), {**status, "type": "message.failed"}, start=2)
        await asyncio.sleep(0.9)
        assert len(got) == 1 and ad._state.cursor == 2
        deliver(status, _file("f2"), start=5)
        await _until(lambda: len(got) == 2)
        await asyncio.sleep(0.1)
        assert _parts(got[1]) == ("f1", SPACE, mod.LATE_NOTE, ["f1", "f2"]) and ad._state.cursor == 6
        assert not got[1].allow_gateway_control  # our words, not the user's

    _merging(tmp_path, monkeypatch, scenario, window=mod.MERGE_WINDOW)


def test_merge_files_follow_a_text_into_its_new_task(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        _auto(ad, "NEW")
        _busy(ad, SPACE)
        ad._answer = lambda *a: None
        deliver(_msg("t", "sum these up"), _file("f1"), _file("f2"))
        await _until(lambda: len(got) == 2)
        assert [_parts(e) for e in got] == [("t", T1, "sum these up", []), ("f1", T1, mod.LATE_NOTE, ["f1", "f2"])]

    _merging(tmp_path, monkeypatch, scenario)


@pytest.mark.parametrize("between", ["time", "command", "sender", "voice"])
def test_merge_files_that_belong_to_nothing(tmp_path, monkeypatch, between):
    async def scenario(ad, got, deliver, stream):
        if between == "time":
            monkeypatch.setattr(mod, "MERGE_LATE", 0.1)
        ad._state.tasks[SPACE] = ["pho_msg_root"]
        deliver(_msg("t", "/t1 two files"))
        await _until(lambda: got)
        await asyncio.sleep(0.2)
        last = _file("f", handle=EMAIL.lower()) if between == "sender" else _file("f")
        if between == "voice":  # a message of its own
            last["data"]["object"]["content"]["type"] = "voice"
        deliver(*([_msg("c", "/status")] if between == "command" else []), last, start=2)
        await _until(lambda: got[-1].media_urls)
        assert _parts(got[-1]) == ("f", last["data"]["object"]["space"]["id"], "", ["f"])

    _merging(tmp_path, monkeypatch, scenario)


def test_merge_queued_text_waits_for_its_files(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "MERGE_QUEUED", 0.8)

    async def scenario(ad, got, deliver, stream):
        _auto(ad, "UNSURE", "UNSURE")
        _busy(ad, SPACE)
        deliver(_msg("t", "and these"))
        await asyncio.sleep(0.5)
        assert not got  # the running job goes first anyway
        deliver(_file("f1"), start=2)
        await _until(lambda: got)
        assert [_parts(e) for e in got] == [("t", SPACE, "/queue and these", ["f1"])]
        deliver(_msg("u", "and this"), start=3)
        await asyncio.sleep(0.2)
        deliver(_msg("s", "/stop"), start=4)
        await _until(lambda: len(got) == 4)
        assert sorted((e.message_id[8:], e.text) for e in got[1:]) == [("s", "/stop"), ("s", "/stop"), ("u", "and this")]
        assert got[-1].text == "/stop"  # the /stop came after it, and stops it too

    _merging(tmp_path, monkeypatch, scenario)


def test_merge_status_events_do_not_extend_the_wait(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        deliver(_file("f"))
        for seq in range(2, 8):
            await asyncio.sleep(0.2)
            deliver({"type": "message.updated", "data": {}}, start=seq)
        assert [_parts(e) for e in got] == [("f", SPACE, "", ["f"])]

    _merging(tmp_path, monkeypatch, scenario, window=0.6)


def test_merge_files_without_text(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        deliver(_file("f1"), _file("f2"))
        await _until(lambda: got)
        assert [_parts(e) for e in got] == [("f1", SPACE, "", ["f1", "f2"])]

    _merging(tmp_path, monkeypatch, scenario)


def test_merge_limits_the_whole(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        deliver(*(_file(f"f{n}") for n in range(mod.MAX_ATTACHMENTS + 2)), _msg("t", "many"))
        await _until(lambda: got)
        assert len(got) == 1 and len(got[0].media_urls) == mod.MAX_ATTACHMENTS
        assert got[0].text == "many\n[2 more attachments were not downloaded.]" and got[0].allow_gateway_control

    _merging(tmp_path, monkeypatch, scenario)


@pytest.mark.parametrize("events", [
    [_file("a"), _msg("b", "/new")],
    [_file("a"), _msg("b", "restart gateway")],
    [_file("a"), _tap("pho_msg_b")],
    [_file("a"), _file("b", handle=EMAIL.lower())],
    [_file("a"), _msg("b", "/task x")],
])
def test_merge_ends_at_anything_else(tmp_path, monkeypatch, events):
    async def scenario(ad, got, deliver, stream):
        deliver(*events, _file("last", handle="+15559999999"))
        await _until(lambda: len(got) >= 1)  # at once, not after the 5 s window
        assert got[0].message_id == "pho_msg_a" and len(got[0].media_urls) == 1

    started = time.monotonic()
    _merging(tmp_path, monkeypatch, scenario, window=5)
    assert time.monotonic() - started < 12  # the last one's hold ends with the stream, not before


@pytest.mark.parametrize("first", [
    _msg("a", "/new"), _msg("a", "/stop"), _msg("a", "restart gateway"), _tap("pho_msg_a"),
])
def test_merge_never_delays_commands(tmp_path, monkeypatch, first):
    async def scenario(ad, got, deliver, stream):
        deliver(first, _file("b"))
        await _until(lambda: got)
        assert len(got) == 1 and not got[0].media_urls

    _merging(tmp_path, monkeypatch, scenario, window=2)


@pytest.mark.parametrize("kind", ["approval", "clarify", "confirm"])
def test_merge_never_delays_an_answer(tmp_path, monkeypatch, _no_prompts, kind):
    async def scenario(ad, got, deliver, stream):
        _wait_on(kind, _key(ad))
        deliver(_msg("a", "yes"), _file("b"))
        await _until(lambda: got)
        assert _parts(got[0]) == ("a", SPACE, "yes", []) and got[0].allow_gateway_control

    _merging(tmp_path, monkeypatch, scenario, window=2)


def test_merge_late_files_leave_the_next_text_alone(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        deliver(_msg("t", "a file"), _file("f"), _msg("n", "something else"))
        await _until(lambda: len(got) == 3)
        assert [_parts(e) for e in got] == [
            ("t", SPACE, "a file", []), ("f", SPACE, mod.LATE_NOTE, ["f"]), ("n", SPACE, "something else", [])]

    _merging(tmp_path, monkeypatch, scenario)


def test_merge_never_joins_two_texts(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        deliver(_file("f"), _msg("a", "one"), _msg("b", "two"))
        await _until(lambda: len(got) == 2)
        assert [_parts(e) for e in got] == [("a", SPACE, "one", ["f"]), ("b", SPACE, "two", [])]

    _merging(tmp_path, monkeypatch, scenario, window=2)


def test_merge_off(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        deliver(_msg("t", "two files"), _file("f1"), _file("f2"))
        await _until(lambda: len(got) == 3)
        assert [e.text for e in got] == ["two files", "", ""]

    _merging(tmp_path, monkeypatch, scenario, window=0)
    for given, window in ((None, mod.MERGE_WINDOW), (0, 0), (-1, 0), (2, 2), (60, 5), ("x", mod.MERGE_WINDOW), (float("nan"), 0)):
        extra = {} if given is None else {"merge_window": given}
        assert mod.Photon2Adapter(PlatformConfig(enabled=True, extra=extra))._merge_window == window


def test_merge_stop_during_the_hold(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        deliver(_file("f1"), _msg("t", "two files"))
        await asyncio.sleep(0.1)
        assert not got
        deliver(_msg("s", "/stop"), start=3)
        await _until(lambda: len(got) == 3)
        assert [(e.message_id[8:], len(e.media_urls), e.allow_gateway_control) for e in got] == [
            ("s", 0, True), ("t", 1, False), ("s", 0, True)]

    _merging(tmp_path, monkeypatch, scenario, window=2)


def test_merge_replays_after_a_drop_or_a_failure(tmp_path, monkeypatch):
    events = _file("f1"), _msg("t", "two files"), _file("f2")

    async def scenario(ad, got, deliver, stream):
        deliver(*events[:2])
        await asyncio.sleep(0.1)
        await stream.drop()
        assert not got and ad._state.cursor == 0 and not ad._dedup.contains("pho_msg_t")
        capture, failing = ad.handle_message, [True]

        async def handle(ev):
            if failing and failing.pop():
                raise RuntimeError("boom")
            await capture(ev)
        ad.handle_message = handle
        await stream.connect()
        deliver(*events)
        await _until(lambda: not failing)
        await asyncio.sleep(0.1)
        assert not got and ad._state.cursor == 0 and not any(ad._dedup.contains("pho_msg_" + i) for i in ("t", "f1", "f2"))
        await stream.drop()  # the worker stopped: a reconnect replays
        await stream.connect()
        deliver(*events)
        await _until(lambda: got)
        await asyncio.sleep(0.4)
        await asyncio.gather(*ad._reply_tasks)
        assert [_parts(e) for e in got] == [("t", SPACE, "two files", ["f1", "f2"])] and ad._state.cursor == 3

    _merging(tmp_path, monkeypatch, scenario)


@pytest.mark.parametrize("head", ["/task two files", "/t1 two files"])
def test_merge_into_a_task(tmp_path, monkeypatch, head):
    async def scenario(ad, got, deliver, stream):
        sent_to = []
        ad._answer = lambda chat, reply_to, line: sent_to.append((chat, reply_to, line.split(".")[0]))
        if head.startswith("/t1"):
            ad._state.tasks[SPACE] = ["pho_msg_root"]
        deliver(_msg("t", head), _file("f1"), _file("f2", parent="t"), _msg("other", "main text"))
        await _until(lambda: len(got) == 3)
        assert [_parts(e) for e in got] == [("t", T1, "two files", []), ("f1", T1, mod.LATE_NOTE, ["f1", "f2"]),
                                            ("other", SPACE, "main text", [])]
        assert {i[8:] for i, c in ad._state.task_messages.items() if c == T1} == {"t", "f1", "f2"}
        assert sent_to == ([(T1, "pho_msg_t", "Started")] if head.startswith("/task") else [])

    _merging(tmp_path, monkeypatch, scenario)


def test_merge_keeps_other_chats_apart(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        ad._state.tasks[SPACE] = ["pho_msg_root"]
        ad._state.record(T1, "pho_msg_root")
        deliver(_msg("t", "main text"), _file("f1", parent="root"))
        await _until(lambda: len(got) == 2)
        assert [_parts(e) for e in got] == [("t", SPACE, "main text", []), ("f1", T1, "", ["f1"])]

    _merging(tmp_path, monkeypatch, scenario)


def test_merge_is_classified_once(tmp_path, monkeypatch):
    async def scenario(ad, got, deliver, stream):
        llm = _auto(ad, "UNSURE")
        _busy(ad, SPACE)
        deliver(_file("f1"), _msg("t", "and these"), _file("f2"))
        await _until(lambda: got)
        assert [_parts(e) for e in got] == [("t", SPACE, "/queue and these", ["f1", "f2"])]
        assert len(llm.calls) == 1 and llm.calls[0][0][1]["content"].endswith("New message:\nand these")
        deliver(_file("f3"), start=4)
        await _until(lambda: len(got) == 2)
        assert len(llm.calls) == 1  # nothing to read without text

    _merging(tmp_path, monkeypatch, scenario)


def test_auto_remembers_what_an_open_job_is_about(tmp_path, monkeypatch):
    ad = _adapter(tmp_path, monkeypatch)
    ad._llm = object()
    ad._note(SPACE, asked="Research hiking boots")
    ad._note(SPACE, asked="only waterproof " + "x" * 600)
    asked, answer, _ = ad._recent[SPACE]
    assert asked.startswith("Research hiking boots\nonly waterproof") and not answer and len(asked) <= mod.ROUTE_TEXT_MAX
    ad._note(SPACE, answer="Found 3")
    assert ad._recent[SPACE][:2] == (asked, "Found 3")
    ad._note(SPACE, asked="What's the weather?")
    assert ad._recent[SPACE][:2] == ("What's the weather?", "")
