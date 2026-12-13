import asyncio
import base64
import contextlib
import io
import os
import socket
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import aiohttp
from aiohttp import web
from yarl import URL

from orca_im_bridge.qq import bridge, qqbot

PEER = "B0A0" + "C" * 24 + "A0B0"
OTHER = "D0A0" + "C" * 24 + "A0D0"
SECRET = "f" * 32
CONFIG = {
    "app_id": "1234567890",
    "client_secret": SECRET,
    "home_peer": PEER,
    "allow_from": [PEER],
    "dm_policy": "allowlist",
    "group_policy": "disabled",
}


class FakeQQ(qqbot.QQBot):
    # Permit plain HTTP only for the test server below. Everything else uses
    # the production HTTP, WS, auth, dispatch and file paths.
    def _gateway_url(self, data):
        url = URL(data["url"])
        if url.host == "127.0.0.1" and url.port == URL(self._api_base).port:
            return url
        return super()._gateway_url(data)


class QQTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="nqq-", dir=None if os.name == "nt" else "/tmp")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.outbox = self.root / "outbox"
        self.outbox.mkdir(mode=0o700)
        self.state = self.root / "state"
        self.state.mkdir(mode=0o700)
        self.cache = self.root / "cache"
        self.cache.mkdir(mode=0o700)
        self.clock = 1_000.0
        self.requests = []
        self.messages = []
        self.uploads = []
        self.message_errors = []
        self.upload_error = False
        self.token_count = 0
        self.token_ttl = 1800
        self.gateway_count = 0
        self.ws_scripts = asyncio.Queue()
        self.ws_calls = asyncio.Queue()
        self.ws_objects = []
        self.download_routes = {}
        self.download_requests = []
        app = web.Application(client_max_size=8 * 1024 * 1024)
        app.router.add_post("/token", self.token_handler)
        app.router.add_get("/gateway", self.gateway_handler)
        app.router.add_get("/ws", self.ws_handler)
        app.router.add_get("/ws-redirect", self.ws_redirect_handler)
        app.router.add_post("/v2/users/{peer}/messages", self.message_handler)
        app.router.add_post("/v2/users/{peer}/files", self.upload_handler)
        app.router.add_get("/download/{kind}", self.download_handler)
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.base = f"http://127.0.0.1:{self.runner.addresses[0][1]}"
        self.incoming = AsyncMock()
        self.bot = FakeQQ(
            CONFIG,
            self.cache,
            self.state,
            self.incoming,
            token_url=self.base + "/token",
            api_base=self.base,
            clock=lambda: self.clock,
        )
        await self.bot.open()

    async def asyncTearDown(self):
        await self.bot.stop()
        await self.runner.cleanup()

    async def token_handler(self, req):
        self.token_count += 1
        self.requests.append(("token", await req.json()))
        return web.json_response(
            {"access_token": f"stub-token-{self.token_count}", "expires_in": str(self.token_ttl)}
        )

    async def gateway_handler(self, req):
        self.gateway_count += 1
        self.requests.append(("gateway", req.headers.get("Authorization")))
        return web.json_response({"url": self.base.replace("http", "ws", 1) + "/ws"})

    async def message_handler(self, req):
        body = await req.json()
        self.messages.append((req.match_info["peer"], body, req.headers.get("Authorization")))
        if self.message_errors:
            status, code = self.message_errors.pop(0)
            if status or code:
                return web.json_response(
                    {"code": code, "message": f"{SECRET} q=private {PEER}"}, status=status or 200
                )
        return web.json_response({"id": f"out-{len(self.messages)}"})

    async def upload_handler(self, req):
        self.uploads.append(await req.json())
        if self.upload_error:
            return web.json_response({"code": 4008}, status=400)
        return web.json_response({"file_info": "mock-file-info"})

    async def ws_handler(self, req):
        ws = web.WebSocketResponse()
        await ws.prepare(req)
        self.ws_objects.append(ws)
        await ws.send_json({"op": 10, "d": {"heartbeat_interval": 50}})
        try:
            auth = await ws.receive_json()
            await self.ws_calls.put(auth)
            script = await self.ws_scripts.get()
            await script(ws)
        except (aiohttp.ClientError, OSError, TypeError):
            pass
        return ws

    async def ws_redirect_handler(self, req):
        raise web.HTTPFound(self.base + "/ws")

    async def download_handler(self, req):
        kind = req.match_info["kind"]
        self.download_requests.append(req.raw_path)
        if kind in self.download_routes:
            return web.Response(**self.download_routes[kind])
        if kind == "redirect":
            raise web.HTTPFound(self.base + "/download/ok")
        if kind == "large":
            response = web.StreamResponse()
            await response.prepare(req)
            await response.write(b"12345")
            await response.write(b"6789")
            return response
        if kind == "truncated":
            response = web.StreamResponse(headers={"Content-Length": "9", "Content-Type": "application/pdf"})
            await response.prepare(req)
            await response.write(b"abc")
            req.transport.close()
            return response
        return web.Response(body=b"abc")

    @contextlib.contextmanager
    def local_attachment_server(self):
        # Only substitute the socket destination. Keep production URL and redirect decisions.
        real_get = self.bot._cdn.get

        def local_get(url, **kwargs):
            self.assertIn(url.raw_host, qqbot.ATTACHMENT_HOSTS)
            self.assertIs(kwargs["allow_redirects"], False)
            return real_get(URL(self.base + url.raw_path_qs, encoded=True), **kwargs)

        with patch.object(self.bot._cdn, "get", side_effect=local_get) as get:
            yield get

    def ws_url(self, path="/ws"):
        return URL(self.base.replace("http", "ws", 1) + path)

    @staticmethod
    async def ready(ws, seq=10):
        await ws.send_json({"op": 0, "s": seq, "t": "READY", "d": {"session_id": "stub-session"}})

    def admit(self, n=1, **data):
        self.bot._admit("C2C_MESSAGE_CREATE", {"id": f"in-{n}", "author": {"user_openid": PEER}, **data})

    async def test_token_concurrency_and_early_refresh(self):
        self.assertEqual(set(await asyncio.gather(*[self.bot.token() for _ in range(12)])), {"stub-token-1"})
        self.assertEqual(self.requests, [("token", {"appId": CONFIG["app_id"], "clientSecret": SECRET})])
        self.clock += 1499
        self.assertEqual(await self.bot.token(), "stub-token-1")
        self.clock += 1
        self.assertEqual(set(await asyncio.gather(*[self.bot.token() for _ in range(12)])), {"stub-token-2"})
        self.assertEqual(self.token_count, 2)

    async def test_short_token_does_not_refresh_on_every_call(self):
        self.token_ttl = 120
        await asyncio.gather(*[self.bot.token() for _ in range(8)])
        self.assertEqual(self.token_count, 1)

    async def test_auth_retry_reuses_reservation_and_is_bounded(self):
        self.admit()
        self.message_errors[:] = [(401, 0), (401, 0)]
        with self.assertLogs("orca.qq.transport", "WARNING") as records:
            with self.assertRaises(qqbot.QQError):
                await self.bot.send_text(PEER, "x")
        self.assertEqual(self.token_count, 2)
        self.assertEqual([body["msg_seq"] for _, body, _ in self.messages], [1, 1])
        self.assertEqual(len(self.messages), 2)
        self.assertNotIn(SECRET, str(records.output))
        self.assertNotIn(PEER, str(records.output))
        self.assertNotIn("stub-token", str(records.output))
        self.assertNotIn("q=private", str(records.output))

    async def test_read_only_probe_exact_calls(self):
        # Provide the production-shaped WSS URL for the probe without connecting.
        with patch.object(self.bot, "_gateway_url", return_value=URL("wss://api.sgroup.qq.com/websocket")):
            result = await self.bot.probe()
        self.assertEqual(result["token_http"], 200)
        self.assertEqual(result["gateway_http"], 200)
        self.assertEqual(result["gateway_host"], "api.sgroup.qq.com")
        self.assertEqual(self.token_count, 1)
        self.assertEqual(self.gateway_count, 1)
        self.assertEqual(len(self.ws_objects), 0)

    async def test_hello_identify_ack_reconnect_resume_and_sequence(self):
        observed = []

        async def first(ws):
            await self.ready(ws)
            await ws.send_json(
                {
                    "op": 0,
                    "s": 15,
                    "t": "C2C_MESSAGE_CREATE",
                    "d": {"author": {"user_openid": PEER}, "id": "replayed", "content": "hi"},
                }
            )
            for _ in range(2):
                observed.append(await ws.receive_json())
                await ws.send_json({"op": 11, "d": None})
            await ws.send_json({"op": 7})

        async def second(ws):
            await ws.send_json({"op": 0, "s": 16, "t": "RESUMED", "d": ""})
            await ws.send_json({"op": 1})
            observed.append(await ws.receive_json())
            await ws.send_json({"op": 11})
            await ws.close()

        for script in (first, second):
            self.ws_scripts.put_nowait(script)
            self.assertTrue(await asyncio.wait_for(self.bot._connect(self.ws_url()), timeout=2))
        identify = await self.ws_calls.get()
        resume = await self.ws_calls.get()
        self.assertEqual(
            identify, {"op": 2, "d": {"token": "QQBot stub-token-1", "intents": 1 << 25, "shard": [0, 1]}}
        )
        self.assertEqual(
            resume, {"op": 6, "d": {"token": "QQBot stub-token-1", "session_id": "stub-session", "seq": 15}}
        )
        self.assertEqual(observed, [{"op": 1, "d": 15}, {"op": 1, "d": 15}, {"op": 1, "d": 16}])
        self.assertTrue(self.bot._events.qsize())
        self.assertFalse(any(task.get_name() == "qq-heartbeat" for task in asyncio.all_tasks()))

    async def test_invalid_session_false_identifies_next(self):
        async def invalid(ws):
            await ws.send_json({"op": 9, "d": False})

        self.bot._session_id, self.bot._sequence = "old-session", 100
        self.ws_scripts.put_nowait(invalid)
        await self.bot._connect(self.ws_url())
        self.assertEqual((await self.ws_calls.get())["op"], 6)
        self.ws_scripts.put_nowait(invalid)
        await self.bot._connect(self.ws_url())
        self.assertEqual((await self.ws_calls.get())["op"], 2)

    async def test_invalid_session_true_only_retries_resume_once(self):
        async def invalid(ws):
            await ws.send_json({"op": 9, "d": True})

        self.bot._session_id, self.bot._sequence = "old-session", 100
        for expected in (6, 6, 2):
            self.ws_scripts.put_nowait(invalid)
            await self.bot._connect(self.ws_url())
            self.assertEqual((await self.ws_calls.get())["op"], expected)

    async def test_close_4006_reidentifies_and_4915_stops(self):
        async def invalid(ws):
            await ws.close(code=4006)

        async def blocked(ws):
            await ws.close(code=4915)

        self.bot._session_id, self.bot._sequence = "old-session", 100
        self.ws_scripts.put_nowait(invalid)
        self.assertTrue(await self.bot._connect(self.ws_url()))
        self.assertEqual((await self.ws_calls.get())["op"], 6)
        self.ws_scripts.put_nowait(blocked)
        self.assertFalse(await self.bot._connect(self.ws_url()))
        self.assertEqual((await self.ws_calls.get())["op"], 2)

    async def test_close_4004_refreshes_once_with_concurrent_callers_before_reconnect(self):
        self.assertEqual(await self.bot.token(), "stub-token-1")
        refreshing = asyncio.Event()
        resume_refresh = asyncio.Event()
        original_refresh = self.bot._refresh

        async def refresh():
            refreshing.set()
            await resume_refresh.wait()
            return await original_refresh()

        async def rejected(ws):
            await self.ready(ws)
            await ws.close(code=4004)

        async def final(ws):
            await ws.close(code=4915)

        self.ws_scripts.put_nowait(rejected)
        self.ws_scripts.put_nowait(final)
        with (
            patch.object(self.bot, "_refresh", side_effect=refresh),
            patch("orca_im_bridge.qq.qqbot.random.uniform", return_value=0.02) as jitter,
        ):
            await self.bot.start()
            try:
                first = await asyncio.wait_for(self.ws_calls.get(), 1)
                await asyncio.wait_for(refreshing.wait(), 0.5)
                callers = asyncio.gather(*[self.bot.token(rejected="stub-token-1") for _ in range(6)])
                await asyncio.sleep(0)
                self.assertEqual(self.gateway_count, 1)
                resume_refresh.set()
                self.assertEqual(await asyncio.wait_for(callers, 1), ["stub-token-2"] * 6)
                second = await asyncio.wait_for(self.ws_calls.get(), 1)
                await asyncio.wait_for(asyncio.shield(self.bot._runner), 1)
                jitter.assert_called_once_with(0.8, 1.2)
            finally:
                await self.bot.stop()
        self.assertEqual(
            [frame["d"]["token"] for frame in (first, second)], ["QQBot stub-token-1", "QQBot stub-token-2"]
        )
        self.assertEqual(self.token_count, 2)

    async def test_missing_ack_closes_connection_without_heartbeat_leak(self):
        async def missing(ws):
            await self.ready(ws)
            self.assertEqual((await ws.receive_json())["op"], 1)
            await ws.receive()

        self.ws_scripts.put_nowait(missing)
        with self.assertLogs("orca.qq.transport", "WARNING") as records:
            self.assertTrue(await asyncio.wait_for(self.bot._connect(self.ws_url()), 2))
        self.assertIn("missed heartbeat ACK", str(records.output))
        self.assertFalse(any(task.get_name() == "qq-heartbeat" for task in asyncio.all_tasks()))

    async def test_server_heartbeat_request_preserves_periodic_ack(self):
        received = []

        async def script(ws):
            await self.ready(ws, seq=42)
            received.append(await ws.receive_json(timeout=0.5))
            await ws.send_json({"op": 11})
            await ws.send_json({"op": 1})
            received.append(await ws.receive_json(timeout=0.5))
            # Delay ACK for the server-requested reply until the next timer tick.
            received.append(await ws.receive_json(timeout=0.5))
            await ws.send_json({"op": 11})
            await ws.send_json({"op": 7})

        self.ws_scripts.put_nowait(script)
        self.assertTrue(await asyncio.wait_for(self.bot._connect(self.ws_url()), 1))
        self.assertEqual(received, [{"op": 1, "d": 42}] * 3)

    async def test_gateway_loop_consumes_and_stops(self):
        event_seen = asyncio.Event()
        self.bot.on_message = AsyncMock(side_effect=lambda _: event_seen.set())

        async def script(ws):
            await self.ready(ws)
            await ws.send_json(
                {
                    "op": 0,
                    "s": 12,
                    "t": "C2C_MESSAGE_CREATE",
                    "d": {"author": {"user_openid": PEER}, "id": "in", "content": "hi"},
                }
            )
            while not ws.closed:
                message = await ws.receive()
                if message.type is not aiohttp.WSMsgType.TEXT:
                    break
                await ws.send_json({"op": 11})

        self.ws_scripts.put_nowait(script)
        await self.bot.start()
        await asyncio.wait_for(event_seen.wait(), 2)
        self.assertEqual(self.bot.on_message.await_args.args[0].text, "hi")
        self.assertEqual(self.gateway_count, 1)
        await self.bot.stop()
        self.assertFalse(self.bot.connected)
        self.assertFalse(
            any(
                task.get_name() in {"qq-heartbeat", "qq-gateway", "qq-inbound"}
                for task in asyncio.all_tasks()
            )
        )

    async def test_ws_redirect_is_rejected_before_second_request(self):
        with self.assertRaisesRegex(qqbot.QQError, "redirect refused"):
            await self.bot._connect(self.ws_url("/ws-redirect"))
        self.assertEqual(self.ws_objects, [])

    async def test_whitelist_group_and_dupe_precede_side_effects(self):
        data = {
            "id": "a",
            "author": {"user_openid": OTHER},
            "content": "x",
            "attachments": [{"url": "http://127.0.0.1/private"}],
        }
        with self.assertLogs("orca.qq.transport", "INFO") as logs:
            self.bot._admit("C2C_MESSAGE_CREATE", data)
        self.assertIn(qqbot.safe_id(OTHER), str(logs.output))
        self.assertNotIn(OTHER, str(logs.output))
        self.bot._admit("GROUP_AT_MESSAGE_CREATE", {**data, "author": {"user_openid": PEER}})
        self.assertTrue(self.bot._events.empty())
        self.assertEqual(self.bot._reply, {})
        self.incoming.assert_not_awaited()
        self.admit(1, content="a")
        self.admit(1, content="a")
        self.assertEqual(self.bot._events.qsize(), 1)

    async def test_passive_concurrency_cap_and_expiration(self):
        self.admit()
        await asyncio.gather(*[self.bot.send_text(PEER, str(n)) for n in range(7)])
        bodies = [body for _, body, _ in self.messages]
        self.assertEqual([x.get("msg_seq") for x in bodies], [1, 2, 3, 4, None, None, None])
        self.assertTrue(all(x.get("msg_id") == "in-1" for x in bodies[:4]))
        self.admit(2)
        await self.bot.send_text(PEER, "latest")
        self.assertEqual(self.messages[-1][1]["msg_id"], "in-2")
        self.clock += qqbot.PASSIVE_WINDOW
        await self.bot.send_text(PEER, "expired")
        self.assertNotIn("msg_id", self.messages[-1][1])

    async def test_expired_replay_and_out_of_order_event_dont_reset_latest(self):
        self.admit(1)
        self.admit(2, timestamp="2020-01-01T00:00:00Z")
        await self.bot.send_text(PEER, "x")
        self.assertEqual(self.messages[-1][1]["msg_id"], "in-1")

    async def test_definitive_url_rejection_retries_once_and_keeps_sequence(self):
        self.admit()
        self.message_errors[:] = [(400, 11253)]
        await self.bot.send_text(PEER, "https://example.com → HTTP://example.org")
        self.assertEqual(len(self.messages), 2)
        self.assertEqual([body["msg_seq"] for _, body, _ in self.messages], [1, 1])
        self.assertEqual(self.messages[-1][1]["content"], "https：//example.com → HTTP：//example.org")
        self.message_errors[:] = [(400, 11253), (400, 11253)]
        with self.assertRaises(qqbot.QQError):
            await self.bot.send_text(PEER, "https://example.com")
        self.assertEqual(len(self.messages), 4)

    async def test_dedup_error_is_not_a_url_rejection_and_never_reuses_seq(self):
        self.admit()
        self.message_errors[:] = [(400, 40054005)]
        with self.assertRaises(qqbot.QQError):
            await self.bot.send_text(PEER, "https://example.com")
        await self.bot.send_text(PEER, "next")
        self.assertEqual([b["msg_seq"] for _, b, _ in self.messages], [1, 2])

    async def test_url_rejection_extra_codes_retry_only_once_with_a_link(self):
        for code in (40054010, 304003):
            with self.subTest(code=code):
                self.messages.clear()
                self.message_errors[:] = [(400, code)]
                await self.bot.send_text(PEER, "https://example.com")
                self.assertEqual(
                    [body["content"] for _, body, _ in self.messages],
                    ["https://example.com", "https：//example.com"],
                )
                self.message_errors[:] = [(400, code), (400, code)]
                with self.assertRaises(qqbot.QQError):
                    await self.bot.send_text(PEER, "https://example.com")
                self.assertEqual(len(self.messages), 4)
                self.message_errors[:] = [(400, code)]
                with self.assertRaises(qqbot.QQError):
                    await self.bot.send_text(PEER, "no link")
                self.assertEqual(len(self.messages), 5)

    async def test_active_quota_message_logged_and_later_fragments_stopped(self):
        self.message_errors[:] = [(429, 40034100)]
        with self.assertLogs("orca.qq.transport", "WARNING") as logs:
            with self.assertRaises(qqbot.QQError):
                await self.bot.send_text(PEER, "A" * 3000)
        self.assertEqual(len(self.messages), 1)
        joined = str(logs.output)
        self.assertIn("active message failed", joined)
        self.assertIn("40034100", joined)
        self.assertNotIn(PEER, joined)
        self.assertNotIn(SECRET, joined)

    async def test_long_text_lossless_and_correctly_bounded(self):
        text = ("证据。 片段\n" * 500) + "尾" + " " * 2000
        await self.bot.send_text(PEER, text)
        parts = [body["content"] for _, body, _ in self.messages]
        self.assertEqual("".join(parts), text)
        self.assertTrue(all(0 < len(x) <= 1800 for x in parts))

    async def test_upload_types_file_info_and_unauthorized_destination(self):
        self.admit()
        for name in ("image.png", "clip.mp4", "sound.silk", "doc.txt"):
            path = self.outbox / name
            path.write_bytes(b"binary")
            await self.bot.send_file(PEER, str(path))
        self.assertEqual([x["file_type"] for x in self.uploads], [1, 2, 3, 4])
        self.assertTrue(
            all(
                x["srv_send_msg"] is False and base64.b64decode(x["file_data"]) == b"binary"
                for x in self.uploads
            )
        )
        self.assertTrue(
            all(
                x["media"] == {"file_info": "mock-file-info"} and x["msg_type"] == 7
                for _, x, _ in self.messages
            )
        )
        with self.assertRaisesRegex(qqbot.QQError, "destination refused"):
            await self.bot.send_file(OTHER, str(path))

    async def test_audio_format_mapping_uses_voice_only_for_silk(self):
        for name in ("voice.SILK", "music.mp3", "recording.wav", "sound.ogg"):
            path = self.root / name
            path.write_bytes(b"audio-format fixture")
            await self.bot.send_file(PEER, str(path))
        self.assertEqual([item["file_type"] for item in self.uploads], [3, 4, 4, 4])

    async def test_upload_explicit_absolute_path_outside_outbox(self):
        external = self.root / "桌面报告.txt"
        external.write_bytes(b"outside outbox")
        self.assertTrue(await self.bot.send_file(PEER, str(external)))
        self.assertEqual(self.uploads[0]["file_name"], external.name)
        self.assertEqual(base64.b64decode(self.uploads[0]["file_data"]), b"outside outbox")

    async def test_cli_and_assistant_attachment_accept_absolute_paths_outside_outbox(self):
        manual = self.root / "manual report.txt"
        automatic = self.root / "assistant report.txt"
        manual.write_text("manual")
        automatic.write_text("automatic")
        paths = {
            "STATE_DIR": self.state,
            "CACHE_DIR": self.cache,
            "LOGS_DIR": self.root / "logs",
            "SOCKET_PATH": self.state / "bridge.sock",
            "SESSIONS_PATH": self.state / "sessions.json",
        }
        with patch.multiple(bridge, **paths), patch.object(self.bot, "start", AsyncMock()):
            app = bridge.OrcaQQBridge(CONFIG)
            app.qq = self.bot
            await app.start()
            try:
                result = await asyncio.to_thread(bridge.main, ["send", "--file", str(manual)])
                self.assertEqual(result, 0)
                await app._deliver_assistant_reply(PEER, f"[QQ_FILE:{automatic}]")
            finally:
                await app.stop()
        self.assertEqual(
            [base64.b64decode(item["file_data"]) for item in self.uploads], [b"manual", b"automatic"]
        )
        self.assertEqual([body["msg_type"] for _, body, _ in self.messages], [7, 7])

    async def test_cli_dot_paths_and_quoted_markers_keep_traversal_and_symlink_checks(self):
        nested = self.root / "nested"
        nested.mkdir()
        first = self.root / "first.txt"
        second = nested / "second.txt"
        first.write_text("first")
        second.write_text("second")
        link = self.root / "linked.txt"
        link.symlink_to(first)
        for index in range(3):
            (self.root / f"marker-{index}.txt").write_text(f"marker-{index}")
        paths = {
            "STATE_DIR": self.state,
            "CACHE_DIR": self.cache,
            "LOGS_DIR": self.root / "logs",
            "SOCKET_PATH": self.state / "bridge.sock",
            "SESSIONS_PATH": self.state / "sessions.json",
        }
        with patch.multiple(bridge, **paths), patch.object(self.bot, "start", AsyncMock()):
            app = bridge.OrcaQQBridge(CONFIG)
            app.qq = self.bot
            await app.start()
            try:
                with (
                    patch.object(bridge.os, "getcwd", return_value=str(self.root)),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    good = await asyncio.to_thread(
                        bridge.main, ["send", "--file", "./first.txt", "--file", "nested/./second.txt"]
                    )
                    self.assertEqual(good, 0)
                    bad = await asyncio.to_thread(
                        bridge.main, ["send", "--file", "nested/../first.txt", "--file", "./linked.txt"]
                    )
                    self.assertEqual(bad, 1)
                markers = [
                    f"[QQ_FILE: {quote}  {self.root}/marker-{index}.txt  {quote} ]"
                    for index, quote in enumerate(("\x60", "'", '"'))
                ]
                await app._deliver_assistant_reply(PEER, " ".join(markers))
            finally:
                await app.stop()
        self.assertEqual(
            [base64.b64decode(item["file_data"]) for item in self.uploads],
            [b"first", b"second", b"marker-0", b"marker-1", b"marker-2"],
        )

    async def test_upload_blocks_unsafe_paths_types_and_bridge_state(self):
        external = self.root / "private.txt"
        external.write_text("secret")
        link = self.outbox / "link.txt"
        link.symlink_to(external)
        directory_link = self.root / "directory-link"
        directory_link.symlink_to(self.outbox, target_is_directory=True)
        (self.outbox / "ordinary.txt").write_text("ordinary file")
        hard = self.outbox / "hard.txt"
        hard.hardlink_to(external)
        protected = self.state / "config.json"
        protected.write_text("test secret")
        big = self.outbox / "big.txt"
        with big.open("wb") as stream:
            stream.truncate(qqbot.MAX_UPLOAD + 1)
        fifo = self.outbox / "fifo"
        if os.name == "nt":
            fifo.mkdir()
        else:
            os.mkfifo(fifo)
        for path in (
            link,
            hard,
            big,
            fifo,
            self.outbox,
            protected,
            self.outbox / ".." / external.name,
            directory_link / "ordinary.txt",
            "relative.txt",
            "file:///tmp/example.txt",
            f"{external}/",
            f"{self.root}/./private.txt",
        ):
            with self.subTest(path=path):
                with self.assertRaises(qqbot.QQError):
                    await asyncio.wait_for(self.bot.send_file(PEER, str(path)), 1)
        self.assertEqual(self.uploads, [])

    async def test_upload_rejects_file_swapped_between_stat_and_open(self):
        target = self.root / "report.txt"
        target.write_text("report")
        replacement = self.root / "replacement.txt"
        replacement.write_text("replacement")
        real_open = os.open

        def swap_before_open(path, flags, *args, **kwargs):
            if (path == target.name and kwargs.get("dir_fd") is not None) or path == target:
                replacement.replace(target)
            return real_open(path, flags, *args, **kwargs)

        with patch("orca_im_bridge.qq.qqbot.os.open", side_effect=swap_before_open):
            with self.assertRaisesRegex(qqbot.QQError, "changed before reading"):
                await self.bot.send_file(PEER, str(target))
        self.assertEqual(self.uploads, [])

    async def test_upload_rejects_file_owned_by_another_user(self):
        target = self.root / "report.txt"
        target.write_text("report")
        ownership = (
            patch("orca_im_bridge.attachments.windows_owned", return_value=False)
            if os.name == "nt"
            else patch("orca_im_bridge.qq.qqbot.os.getuid", return_value=target.stat().st_uid + 1)
        )
        with ownership:
            with self.assertRaisesRegex(qqbot.QQError, "owner"):
                await self.bot.send_file(PEER, str(target))
        self.assertEqual(self.uploads, [])

    async def test_stopping_delivery_between_upload_and_send(self):
        path = self.outbox / "a.txt"
        path.write_bytes(b"x")
        decisions = iter((True, False))
        result = await self.bot.send_file(PEER, str(path), should_send=lambda: next(decisions))
        self.assertEqual(result, "")
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(self.messages, [])

    async def test_attachment_download_sanitizes_and_preserves_size_and_mode(self):
        with patch("orca_im_bridge.qq.qqbot._attachment_url", return_value=URL(self.base + "/download/ok")):
            first = await self.bot._download({"url": "sample", "filename": "../../a.png"})
            second = await self.bot._download({"url": "sample", "filename": "C:\\a.png"})
        self.assertEqual(first.parent.parent, self.cache)
        self.assertTrue(first.name.endswith("-a.png"))
        self.assertTrue(second.name.endswith("-a.png"))
        self.assertNotEqual(first, second)
        self.assertEqual(first.read_bytes(), b"abc")
        if os.name != "nt":
            self.assertEqual(first.stat().st_mode & 0o777, 0o600)

    async def test_stream_limit_and_redirect_cleanup(self):
        with patch("orca_im_bridge.qq.qqbot.MAX_DOWNLOAD", 6):
            for kind in ("large", "redirect"):
                with patch(
                    "orca_im_bridge.qq.qqbot._attachment_url",
                    return_value=URL(self.base + "/download/" + kind),
                ):
                    with self.assertRaises(qqbot.QQError):
                        await self.bot._download({"url": "sample"})
        self.assertEqual(list(self.cache.glob("*/*")), [])

    async def test_reject_arbitrary_attachment_destinations(self):
        self.assertEqual(qqbot._attachment_url("multimedia.nt.qq.com/path").host, "multimedia.nt.qq.com")
        for url in (
            "file:///etc/passwd",
            "http://multimedia.nt.qq.com/path",
            "https://127.0.0.1/p",
            "https://evil.com/?secret=1",
            "https://multimedia.nt.qq.com.evil.com/p",
            "https://multimedia.nt.qq.com:8080/p",
            "https://user@multimedia.nt.qq.com/p",
        ):
            with self.assertRaisesRegex(qqbot.QQError, "attachment URL refused"):
                await self.bot._download({"url": url})
        self.assertEqual(list(self.cache.iterdir()), [])

    async def test_attachment_cdn_cn_accepts_exact_domain_only(self):
        self.assertEqual(
            qqbot._attachment_url("https://multimedia.nt.qq.com.cn:443/path").host, "multimedia.nt.qq.com.cn"
        )
        for url in (
            "https://multimedia.nt.qq.com.cn.evil.com/path",
            "http://multimedia.nt.qq.com.cn/path",
            "https://multimedia.nt.qq.com.cn:444/path",
        ):
            with self.assertRaises(qqbot.QQError):
                await self.bot._download({"url": url})

    async def test_cdn_resolver_refuses_private_ipv4_and_mapped_ipv6(self):
        resolver = qqbot.PublicResolver()
        try:
            for host in ("127.0.0.1", "169.254.169.254", "::ffff:127.0.0.1", "::1", "224.0.0.1"):
                with patch.object(resolver.resolver, "resolve", AsyncMock(return_value=[{"host": host}])):
                    with self.assertRaises(OSError):
                        await resolver.resolve("multimedia.nt.qq.com", 443, socket.AF_UNSPEC)
        finally:
            await resolver.close()

    async def test_cdn_resolver_allows_only_fake_ip_range_exception(self):
        resolver = qqbot.PublicResolver(True)
        self.addAsyncCleanup(resolver.close)
        allowed = (
            "198.18.0.0",
            "198.19.255.255",
            "198.17.255.255",
            "198.20.0.0",
            "8.8.8.8",
            "2606:4700:4700::1111",
        )
        denied = (
            "198.51.100.1",
            "100.127.255.255",
            "127.1.2.3",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.0.1",
            "169.254.169.254",
            "::1",
            "fe80::1",
            "fc00::1",
            "fdff::1",
            "::ffff:10.0.0.1",
            "::ffff:192.168.1.1",
            "::ffff:169.254.169.254",
            "::ffff:198.18.0.0",
            "0.0.0.0",
            "::",
            "224.0.0.1",
            "ff02::1",
        )
        # The immediately adjacent IPv4 addresses are global per ipaddress.
        for host in allowed:
            rows = [{"host": host}]
            with (
                self.subTest(host=host),
                patch.object(resolver.resolver, "resolve", AsyncMock(return_value=rows)),
            ):
                self.assertEqual(await resolver.resolve("multimedia.nt.qq.com", 443), rows)
        for host in denied:
            rows = [{"host": "198.18.0.0"}, {"host": host}]
            with (
                self.subTest(host=host),
                patch.object(resolver.resolver, "resolve", AsyncMock(return_value=rows)),
            ):
                with self.assertRaises(OSError):
                    await resolver.resolve("multimedia.nt.qq.com", 443)

    async def test_attachment_failure_still_delivers_text_and_good_file(self):
        with patch(
            "orca_im_bridge.qq.qqbot._attachment_url",
            side_effect=[
                qqbot.AttachmentError("url_refused"),
                URL(self.base + "/download/ok"),
            ],
        ):
            await self.bot._process_event(
                PEER,
                "in",
                {
                    "attachments": [{"url": "sample1"}, {"url": "sample2"}],
                    "content": "text",
                },
            )
        message = self.incoming.await_args.args[0]
        self.assertIn("text", message.text)
        self.assertIn("1 个", message.text)
        self.assertEqual(len(message.media_paths), 1)

    async def test_c2c_documents_without_text_keep_name_or_known_mime_extension(self):
        self.download_routes.update(
            {
                "sheet": {"body": b"xlsx-stub", "content_type": "application/octet-stream"},
                "word": {
                    "body": b"docx-stub",
                    "content_type": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                },
                "pdf": {"body": b"%PDF-stub", "content_type": "application/pdf"},
            }
        )
        with self.local_attachment_server() as get:
            await self.bot._process_event(
                PEER,
                "documents",
                {
                    "content": "",
                    "attachments": [
                        {
                            "url": "grouptalk.c2c.qq.com/download/sheet",
                            "filename": "财务 表.xlsx",
                            "content_type": "file",
                        },
                        {
                            "url": "//grouptalk.c2c.qq.com/download/word",
                            "filename": None,
                            "content_type": "file",
                        },
                        {
                            "url": "https://grouptalk.c2c.qq.com/download/pdf",
                            "content_type": "application/pdf",
                        },
                    ],
                },
            )
        message = self.incoming.await_args.args[0]
        self.assertEqual(message.text, "")
        self.assertEqual(message.media_types, ("QQ 附件",) * 3)
        self.assertEqual([call.args[0].raw_host for call in get.call_args_list], ["grouptalk.c2c.qq.com"] * 3)
        files = [Path(path) for path in message.media_paths]
        self.assertEqual([path.suffix for path in files], [".xlsx", ".docx", ".pdf"])
        self.assertTrue(files[0].name.endswith("财务 表.xlsx"))
        self.assertEqual([path.read_bytes() for path in files], [b"xlsx-stub", b"docx-stub", b"%PDF-stub"])
        if os.name != "nt":
            self.assertTrue(all(path.parent.stat().st_mode & 0o777 == 0o700 for path in files))

    async def test_attachment_file_cdn_is_an_exact_host(self):
        valid = qqbot._attachment_url("https://GROUPTALK.C2C.QQ.COM:443/download/file?sig=a")
        self.assertEqual(valid.raw_host, "grouptalk.c2c.qq.com")
        for authority in (
            "grouptalk.c2c.qq.com.example.net",
            "a.grouptalk.c2c.qq.com",
            "grouptalk.c2c.qq.com.",
            "ftn.qq.com",
            "download.qq.com",
            "other.qpic.cn",
            "grouptalk.c2c.qq.com:444",
            "@grouptalk.c2c.qq.com",
            "a:b@grouptalk.c2c.qq.com",
            "grouptalk.c2c.qq.com:0443",
            "grouptalk.c2c.qq.com:",
            "grouptalk.c2c.qq.com%2e",
            "[::1]",
            "2130706433",
        ):
            with self.subTest(authority=authority), self.assertRaises(qqbot.AttachmentError):
                qqbot._attachment_url(f"https://{authority}/download/file?sig=a")

    async def test_raw_unicode_space_encoding_preserves_existing_signed_bytes_on_wire(self):
        raw = "grouptalk.c2c.qq.com/download/账 单%2edocx?k=中文 空格&sig=%2f%2B%3d%252F+k&next=https://a.test/x&k=%7e"
        expected = (
            "/download/%E8%B4%A6%20%E5%8D%95%2edocx?"
            "k=%E4%B8%AD%E6%96%87%20%E7%A9%BA%E6%A0%BC&sig=%2f%2B%3d%252F+k&next=https://a.test/x&k=%7e"
        )
        with self.local_attachment_server():
            path = await self.bot._download({"url": raw})
        self.assertEqual(self.download_requests, [expected])
        self.assertTrue(path.name.endswith("账 单.docx"))
        for unsafe in ("https://grouptalk.c2c.qq.com/a\t?q=x", "https://grouptalk.c2c.qq.com/x#fragment"):
            with self.subTest(unsafe=unsafe), self.assertRaises(qqbot.AttachmentError):
                qqbot._attachment_url(unsafe)

    async def test_two_redirects_preserve_relative_and_absolute_signed_paths(self):
        self.download_routes.update(
            {
                "start": {"status": 302, "headers": {"Location": "./relative?sig=%2f+%3d&k=%7e&k=%252F"}},
                "relative": {
                    "status": 307,
                    "headers": {
                        "Location": "https://grouptalk.c2c.qq.com/download/%E5%B9%B4%20%E6%8A%A5.pdf?sig=%2f%2B%3d"
                    },
                },
            }
        )
        with self.local_attachment_server() as get:
            path = await self.bot._download(
                {"url": "https://multimedia.nt.qq.com.cn/download/start?sig=source"}
            )
        self.assertEqual(
            self.download_requests,
            [
                "/download/start?sig=source",
                "/download/relative?sig=%2f+%3d&k=%7e&k=%252F",
                "/download/%E5%B9%B4%20%E6%8A%A5.pdf?sig=%2f%2B%3d",
            ],
        )
        self.assertEqual(
            [call.args[0].raw_host for call in get.call_args_list],
            ["multimedia.nt.qq.com.cn", "multimedia.nt.qq.com.cn", "grouptalk.c2c.qq.com"],
        )
        self.assertTrue(path.name.endswith("年 报.pdf"))

    async def test_redirect_loop_and_third_redirect_stop_without_downloading_target(self):
        self.download_routes.update(
            {
                path: {"status": 302, "headers": {"Location": "/download/" + destination}}
                for path, destination in [
                    ("loop", "loop"),
                    ("first", "next"),
                    ("next", "last"),
                    ("last", "ok"),
                ]
            }
        )
        with self.local_attachment_server():
            for url_path, requested in [("loop", ["loop"]), ("first", ["first", "next", "last"])]:
                self.download_requests.clear()
                with self.subTest(url_path=url_path), self.assertRaises(qqbot.AttachmentError) as caught:
                    await self.bot._download({"url": "grouptalk.c2c.qq.com/download/" + url_path})
                self.assertEqual(caught.exception.reason, "redirect_refused")
                self.assertEqual(caught.exception.status, 302)
                self.assertEqual(caught.exception.redirect_host, "grouptalk.c2c.qq.com")
                self.assertEqual(self.download_requests, ["/download/" + path for path in requested])
        self.assertEqual(list(self.cache.glob("*/*")), [])

    async def test_redirect_refuses_unsafe_authority_and_redacts_location_and_header(self):
        for location in (
            f"https://{PEER.lower()}.example.net/Private.xlsx?signature=private",
            "https://127.0.0.1/Private.xlsx?signature=private",
            "https://169.254.169.254/Private.xlsx?signature=private",
            "//grouptalk.c2c.qq.com.example.net/Private.xlsx?signature=private",
            "http://grouptalk.c2c.qq.com/Private.xlsx?signature=private",
            "https://user:private@grouptalk.c2c.qq.com/Private.xlsx",
            "https://grouptalk.c2c.qq.com:81/Private.xlsx",
            "https://grouptalk.c2c.qq.com/Private.xlsx\tforged",
            None,
        ):
            headers = {"Content-Type": f"application/{PEER.lower()}"}
            if location is not None:
                headers["Location"] = location
            self.download_routes["start"] = {"status": 302, "headers": headers}
            with self.subTest(location=location), self.local_attachment_server() as get:
                with self.assertLogs("orca.qq.transport", "WARNING") as logs:
                    await self.bot._process_event(
                        PEER,
                        "redirect",
                        {
                            "attachments": [
                                {
                                    "url": "grouptalk.c2c.qq.com/download/start?token=private",
                                    "filename": "Private.xlsx",
                                },
                            ]
                        },
                    )
                self.assertEqual(get.call_count, 1)
                line = logs.output[0]
                self.assertIn(
                    "reason=redirect_refused host=grouptalk.c2c.qq.com status=302 content_type=<other>", line
                )
                self.assertRegex(line, r"redirect_host=(?:<unlisted>|grouptalk\.c2c\.qq\.com|-)$")
                for sensitive in (
                    PEER,
                    PEER.lower(),
                    "private",
                    "Private.xlsx",
                    "forged",
                    "example.net",
                    "127.0.0.1",
                    "169.254.169.254",
                ):
                    self.assertNotIn(sensitive, line)

    async def test_actual_cdn_connector_resolves_same_host_redirect_again_and_ignores_proxy_env(self):
        host = "grouptalk.c2c.qq.com"
        self.download_routes["start"] = {
            "status": 302,
            "headers": {
                "Location": "./private?sig=private",
            },
        }
        connector = self.bot._cdn.connector
        real_dial = connector._wrap_create_connection
        self.bot._resolver.allow_fake_ip = True
        fake_ip = "198.18.14.83"
        row = {
            "hostname": host,
            "host": fake_ip,
            "port": 443,
            "family": socket.AF_INET,
            "proto": socket.IPPROTO_TCP,
            "flags": socket.AI_NUMERICHOST,
        }

        async def only_loopback_stub(*args, **kwargs):
            # Exercise the real resolver, key and TLS context up to the dial boundary.
            self.assertEqual(kwargs["req"].url.raw_path, "/download/start")
            self.assertEqual(kwargs["server_hostname"], host)
            self.assertIs(kwargs["ssl"], qqbot.TLS)
            self.assertEqual(kwargs["addr_infos"][0][4], (fake_ip, 443))
            kwargs.update(
                ssl=None,
                server_hostname=None,
                addr_infos=[
                    (
                        socket.AF_INET,
                        socket.SOCK_STREAM,
                        socket.IPPROTO_TCP,
                        "",
                        ("127.0.0.1", URL(self.base).port),
                    ),
                ],
            )
            return await real_dial(*args, **kwargs)

        private_rows = [row, {"host": "169.254.169.254"}]
        with (
            patch.dict(
                os.environ,
                {"https_proxy": self.base, "HTTPS_PROXY": self.base, "no_proxy": "", "NO_PROXY": ""},
            ),
            patch.object(connector, "_wrap_create_connection", side_effect=only_loopback_stub) as dial,
            patch.object(
                self.bot._resolver.resolver, "resolve", AsyncMock(side_effect=[[row], private_rows])
            ) as lookup,
            self.assertLogs("orca.qq.transport", "WARNING") as logs,
        ):
            await self.bot._process_event(
                PEER,
                "private-redirect",
                {
                    "attachments": [
                        {"url": f"{host}/download/start", "content_type": "file"},
                    ]
                },
            )
        self.assertEqual([call.args for call in lookup.await_args_list], [(host, 443, socket.AF_UNSPEC)] * 2)
        self.assertEqual(dial.await_count, 1)
        self.assertEqual(self.download_requests, ["/download/start"])
        self.assertIn(
            "reason=ssrf_blocked host=grouptalk.c2c.qq.com status=- content_type=file "
            "redirect_host=grouptalk.c2c.qq.com",
            logs.output[0],
        )
        self.assertNotIn("sig=", logs.output[0])

    async def test_cdn_connector_uses_validated_fake_ip_for_dial(self):
        host = "grouptalk.c2c.qq.com"
        self.bot._resolver.allow_fake_ip = True
        fake_ip = "198.18.14.83"
        row = {
            "hostname": host,
            "host": fake_ip,
            "port": 443,
            "family": socket.AF_INET,
            "proto": socket.IPPROTO_TCP,
            "flags": socket.AI_NUMERICHOST,
        }
        with (
            patch.object(self.bot._resolver.resolver, "resolve", AsyncMock(return_value=[row])) as lookup,
            patch.object(
                self.bot._cdn.connector,
                "_wrap_create_connection",
                AsyncMock(side_effect=aiohttp.ClientConnectionError("signed URL is private")),
            ) as dial,
            self.assertLogs("orca.qq.transport", "WARNING") as logs,
        ):
            await self.bot._process_event(
                PEER,
                "fake-ip",
                {
                    "attachments": [
                        {"url": f"https://{host}/download/opaque?sig=private"},
                    ]
                },
            )
        lookup.assert_awaited_once()
        self.assertEqual(dial.await_args.kwargs["addr_infos"][0][4], (fake_ip, 443))
        self.assertIn("reason=network_error", logs.output[0])
        self.assertNotIn("private", logs.output[0])

    async def test_missing_url_invalid_metadata_and_unlisted_host_logs_are_private(self):
        with self.assertLogs("orca.qq.transport", "WARNING") as logs:
            await self.bot._process_event(PEER, "bad-container", {"attachments": {"url": "private"}})
            await self.bot._process_event(
                PEER,
                "bad-items",
                {
                    "attachments": [
                        {"filename": "Private.xlsx", "content_type": "application/pdf; name=Private.xlsx"},
                        "Private.xlsx",
                        {"url": 123, "content_type": "file\r\nlevel=FORGED"},
                        {
                            "url": f"https://{PEER.lower()}.example.net/Private.xlsx?token=private",
                            "content_type": f"application/{PEER.lower()}",
                        },
                    ]
                },
            )
        self.assertIn("reason=invalid_metadata", logs.output[0])
        self.assertIn("reason=missing_url host=- status=- content_type=application/pdf", logs.output[1])
        self.assertIn("reason=invalid_metadata", logs.output[2])
        self.assertIn("reason=invalid_metadata host=- status=- content_type=<invalid>", logs.output[3])
        self.assertIn("reason=url_refused host=<unlisted> status=- content_type=<other>", logs.output[4])
        for sensitive in ("Private.xlsx", PEER, PEER.lower(), "private", "FORGED", "example.net", "\r", "\n"):
            self.assertNotIn(sensitive, "".join(logs.output))
        self.assertIn("4 个 QQ 附件未能下载", self.incoming.await_args.args[0].text)

    async def test_attachment_failure_logs_http_and_limits_without_leaving_partial_files(self):
        self.download_routes.update(
            {
                "http": {"status": 403, "headers": {"Content-Type": "application/json; secret=private"}},
                "declared": {"body": b"1234567", "content_type": "application/pdf"},
            }
        )
        with (
            patch("orca_im_bridge.qq.qqbot.MAX_DOWNLOAD", 6),
            self.local_attachment_server(),
            self.assertLogs("orca.qq.transport", "WARNING") as logs,
        ):
            await self.bot._process_event(
                PEER,
                "limits",
                {
                    "attachments": [
                        {"url": "grouptalk.c2c.qq.com/download/ok?sig=private", "size": 7},
                        {"url": "grouptalk.c2c.qq.com/download/http?sig=private"},
                        {"url": "grouptalk.c2c.qq.com/download/declared?sig=private"},
                        {"url": "grouptalk.c2c.qq.com/download/large?sig=private"},
                    ]
                },
            )
        self.assertEqual(len(logs.output), 4)
        for line, fields in zip(
            logs.output,
            (
                ("size_exceeded", "-", "-"),
                ("http_status", "403", "application/json"),
                ("size_exceeded", "200", "application/pdf"),
                ("size_exceeded", "200", "application/octet-stream"),
            ),
        ):
            reason, status, mime = fields
            self.assertIn(
                f"reason={reason} host=grouptalk.c2c.qq.com status={status} content_type={mime}", line
            )
            self.assertNotIn("private", line)
        self.assertEqual(len(self.download_requests), 3)
        self.assertEqual(list(self.cache.glob("*/*")), [])

    async def test_attachment_truncated_payload_logs_network_failure_and_cleans_partial_file(self):
        with self.local_attachment_server(), self.assertLogs("orca.qq.transport", "WARNING") as logs:
            await self.bot._process_event(
                PEER,
                "truncated",
                {
                    "attachments": [
                        {"url": "grouptalk.c2c.qq.com/download/truncated?signature=private"},
                    ]
                },
            )
        self.assertIn(
            "reason=network_error host=grouptalk.c2c.qq.com status=200 content_type=application/pdf",
            logs.output[0],
        )
        self.assertNotIn("private", logs.output[0])
        self.assertEqual(list(self.cache.glob("*/*")), [])

    async def test_attachment_cache_refuses_symlink_and_keeps_outside_directory_empty(self):
        target = self.root / "outside"
        target.mkdir(mode=0o700)
        day = self.cache / qqbot.dt.date.today().isoformat()
        day.symlink_to(target, target_is_directory=True)
        with self.local_attachment_server(), self.assertLogs("orca.qq.transport", "WARNING") as logs:
            await self.bot._process_event(
                PEER,
                "unsafe-cache",
                {
                    "attachments": [
                        {"url": "grouptalk.c2c.qq.com/download/ok", "filename": "../../Private.pdf"},
                    ]
                },
            )
        self.assertIn("reason=cache_error", logs.output[0])
        self.assertNotIn("Private.pdf", logs.output[0])
        self.assertEqual(list(target.iterdir()), [])

    async def test_state_and_config_permissions_and_policy(self):
        path = self.state / "config.json"
        qqbot.atomic_json_write(path, CONFIG)
        if os.name != "nt":
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(qqbot.load_config(path), CONFIG)
        if os.name != "nt":
            path.chmod(0o644)
            with self.assertRaises(ValueError):
                qqbot.load_config(path)
        else:
            from orca_im_bridge.privacy import windows_owned

            self.assertTrue(windows_owned(path))
        qqbot.atomic_json_write(path, {**CONFIG, "dm_policy": "open"})
        with self.assertRaises(ValueError):
            qqbot.load_config(path)
