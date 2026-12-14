"""Offline tests. The renderer writes a marker, never an actual QR image."""

import asyncio
import contextlib
import io
import json
import logging
import os
import socket
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import urlunsplit

from orca_im_bridge import cli, config, ipc
from orca_im_bridge.attachments import read_attachment
from orca_im_bridge.qq import pair_qq, pair_weixin, qqbot


class Expired(Exception):
    pass


def mock_url(task):
    return urlunsplit(("https", "q.qq.com", "/qqbot/openclaw/connect.html", "task_id=" + task, ""))


class WeixinPairing(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        root = Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve() / "demo"
        self.wx, self.qq = root / "weixin", root / "qq"
        self.info = dict(
            bot_name="Demo", bot_home=str(root / "home"), bot_slug="demo",
            default_agent="codex", worktree_id="folder:demo",
        )
        self.owner = "owner@im.wechat"
        self.wx_cfg = dict(
            self.info, channel="weixin", data_dir=str(self.wx), dm_policy="allowlist",
            group_policy="disabled", allow_from=[self.owner], account_id="account",
            owner_user_id=self.owner,
        )
        config.prepare(self.wx)
        self.account = self.wx / "state/weixin/accounts/account.json"
        config.private_dir(self.account.parent.parent)
        config.save(self.account, dict(user_id=self.owner, token="mock-only"))
        self.endpoint = ipc.endpoint(self.wx / "state")
        if os.name == "nt":
            config.atomic(self.endpoint, b"mock")
        else:
            sock = stack.enter_context(socket.socket(socket.AF_UNIX))
            with ipc.short_socket(self.endpoint) as address:
                sock.bind(address)
            self.endpoint.chmod(0o600)
        self.status = dict(
            ok=True, has_context=True, account_id="account", owner_user_id=self.owner, peer_id=self.owner
        )
        self.result = SimpleNamespace(app_id="87654321", client_secret="s" * 32, user_openid="A" * 32)
        self.sent = []
        self.images = []
        self.mode = "success"
        self.client = None
        self.reply_peer = self.result.user_openid
        self.code = mock_url("mock-only")
        self.stopped = Mock()
        self.start = AsyncMock(side_effect=self.onboard)
        sdk = SimpleNamespace(start_onboard=self.start, OnboardExpiredError=Expired)
        modules = {"qqbot_agent_sdk": sdk, "qqbot_agent_sdk.onboard": SimpleNamespace(build_connect_url=mock_url)}
        stack.enter_context(patch.dict(sys.modules, modules))
        stack.enter_context(patch.object(cli, "discover", return_value=self.info))
        stack.enter_context(patch.object(cli, "location", side_effect=lambda bot, ch, path: root / ch))
        self.local = stack.enter_context(patch.object(pair_qq, "PairWindow"))
        self.renderer = stack.enter_context(patch("qrcode.make"))
        self.renderer.return_value.save.side_effect = lambda data, **kw: data.write(b"mock-only")
        self.ipc = stack.enter_context(patch.object(ipc, "call", side_effect=self.dispatch))
        self.token = stack.enter_context(patch.object(qqbot.QQBot, "token", return_value="mock-only"))
        stack.enter_context(patch.object(pair_weixin.secrets, "randbelow", return_value=12345678))

        async def gateway(client, *args):
            self.client = client
            return 200, {"url": "wss://gateway.sgroup.qq.com"}

        stack.enter_context(patch.object(qqbot.QQBot, "_api", gateway))
        self.connect = stack.enter_context(patch.object(qqbot.aiohttp.ClientSession, "ws_connect", side_effect=self.socket))
        self.download = stack.enter_context(patch.object(qqbot.QQBot, "_download"))

    @contextlib.asynccontextmanager
    async def socket(self, *args, **kwargs):
        self.packets = asyncio.Queue()
        self.packets.put_nowait({"op": 10, "d": {"heartbeat_interval": 60000}})
        if self.mode == "closed_before_ready":
            self.packets.put_nowait(None)
        elif self.mode != "no_ready":
            self.packets.put_nowait({"op": 0, "t": "READY", "d": {"session_id": "mock-only"}})

        async def receive():
            packet = await self.packets.get()
            if packet is None:
                return SimpleNamespace(type=qqbot.aiohttp.WSMsgType.CLOSED)
            return SimpleNamespace(type=qqbot.aiohttp.WSMsgType.TEXT, data=json.dumps(packet))

        yield SimpleNamespace(receive=receive, send_json=AsyncMock(), close_code=1000)

    def dm(self, content="确认绑定 12345678", *, peer=None, event="C2C_MESSAGE_CREATE", **extra):
        msg = dict(id=str(self.next_id), author=dict(user_openid=peer or self.reply_peer), content=content, **extra)
        self.next_id += 1
        self.packets.put_nowait({"op": 0, "t": event, "d": msg})

    async def onboard(self, *, on_qr_ready, poll_timeout):
        self.delivered = asyncio.Event()
        try:
            on_qr_ready(self.code)
            if self.mode == "duplicate":
                on_qr_ready(self.code)
            if self.mode == "already_expired":
                raise Expired(self.code)
            await self.delivered.wait()
            if self.mode == "expired":
                raise Expired(self.code)
            return self.result
        finally:
            self.stopped()

    async def dispatch(self, path, payload, timeout):
        if path != self.endpoint:
            raise AssertionError("Unexpected endpoint")
        if payload["action"] == "status":
            if self.mode == "changed" and self.sent:
                return dict(self.status, peer_id="other")
            if self.mode == "changed_before_send" and self.start.await_count:
                return dict(self.status, has_context=False)
            if self.mode == "changed_before_save" and len(self.sent) == 2:
                return dict(self.status, account_id="other")
            return self.status
        self.sent.append(payload)
        if "files" in payload:
            image = Path(payload["files"][0])
            self.images.append(image)
            blob = read_attachment(self.wx / "state", str(image), 1024)
            if blob != b"mock-only" or not image.is_relative_to(self.qq / "cache"):
                raise AssertionError("Bad temporary file")
            if self.mode == "cancel":
                raise asyncio.CancelledError
            if self.mode == "send_failed":
                raise RuntimeError(self.code)
            if self.mode == "ambiguous":
                return dict(ok=True, to="other", message_ids=["id"])
            self.delivered.set()
        else:
            if not self.client.connected:
                raise AssertionError("Prompt before READY")
            self.next_id = 1
            if self.mode == "after_receipt" or self.reply_peer != self.result.user_openid:
                asyncio.get_running_loop().call_soon(self.dm)
            elif self.mode == "other_first":
                self.dm("unrelated", peer="B" * 32)
                self.dm("unrelated", event="GROUP_AT_MESSAGE_CREATE")
                self.dm()
            elif self.mode == "group":
                self.dm(event="GROUP_AT_MESSAGE_CREATE")
            elif self.mode in ("wrong", "wrong_first", "wrong_pending"):
                self.dm("private-other-message")
                if self.mode == "wrong_first":
                    self.dm()
                if self.mode == "wrong_pending":
                    await asyncio.Event().wait()
            elif self.mode == "media":
                self.dm(attachments=[{"url": self.code}])
            elif self.mode == "bad_metadata":
                self.dm(attachments={})
            elif self.mode == "whitespace":
                self.dm(" 确认绑定 12345678\n")
            elif self.mode == "disconnect":
                self.packets.put_nowait(None)
            elif self.mode == "send_exception":
                logging.error("%s", payload["text"])
                raise RuntimeError(payload["text"] + self.code)
            elif self.mode != "silent":
                self.dm()
                await asyncio.wait({self.client.answer})
                if self.mode == "bad_receipt":
                    return dict(ok=True, to=self.owner, message_ids=[])
                if self.mode == "disconnect_pending":
                    self.packets.put_nowait(None)
                    await asyncio.sleep(0)
                if self.mode == "stuck_receipt":
                    await asyncio.Event().wait()
        return dict(ok=True, to=self.owner, message_ids=["id"])

    def invoke(self, *args, ok=False):
        config.save(self.wx / "config.json", self.wx_cfg)
        before = (self.wx / "config.json").read_bytes()
        output = io.StringIO()
        with (
            contextlib.redirect_stdout(output), contextlib.redirect_stderr(output),
            patch.object(pair_qq, "TIMEOUT", 1), self.assertNoLogs(level=logging.DEBUG),
        ):
            result = cli.main(["setup", "qq", "--pair-qr-weixin", *args])
        self.assertEqual(result, 0 if ok else 1, output.getvalue())
        self.assertEqual((self.wx / "config.json").read_bytes(), before)
        self.assertEqual((self.qq / "config.json").exists(), ok)
        self.assertFalse(list((self.qq / "cache").glob("*")))
        self.assertFalse(any(path.exists() for path in self.images))
        for item in self.sent:
            self.assertEqual(item["to"], self.owner)
            self.assertEqual(item["action"], "send")
        for secret in (self.code, "mock-only", self.owner, "12345678", "确认绑定", "private-other-message",
                       "A" * 32, "B" * 32, self.result.app_id, "s" * 32, str(self.qq), "://"):
            self.assertNotIn(secret, output.getvalue())
        self.local.assert_not_called()
        self.download.assert_not_called()
        if self.client:
            self.assertIsNone(self.client._runner)
            self.assertIsNone(self.client._http)
            self.assertIsNone(self.client.challenge)
        return output.getvalue()

    def test_confirmed_owner_only(self):
        self.invoke(ok=True)
        self.assertEqual([set(i) for i in self.sent], [{"to", "action", "files"}, {"to", "action", "text"}])
        self.assertEqual(len(self.images), 1)
        self.assertTrue(self.sent[1]["text"].endswith("确认绑定 12345678"))
        self.renderer.assert_called_once()
        self.token.assert_awaited()
        saved = qqbot.load_config(self.qq / "config.json")
        self.assertFalse(saved["auto_bind_first_dm"])
        self.assertEqual(saved["allow_from"], [self.result.user_openid])
        self.assertNotIn(self.owner, str(saved))

    def test_refuse_ambiguous_destination_before_onboard(self):
        for patch_cfg in (
            dict(allow_from=[]), dict(allow_from=[self.owner, "other"]), dict(group_policy="open"),
            dict(bot_slug="other"), dict(worktree_id="other"), dict(bot_home="other"),
            dict(owner_user_id="room@chatroom", allow_from=["room@chatroom"]),
            dict(account_id="../other"), dict(group_allow_from=["group"]),
        ):
            with self.subTest(change=list(patch_cfg)), patch.dict(self.wx_cfg, patch_cfg):
                self.invoke()
        for status in (
            dict(ok=False), dict(owner_user_id="other"), dict(peer_id="other"), dict(account_id="other"),
            dict(has_context=False),
        ):
            with self.subTest(change=list(status)), patch.dict(self.status, status):
                self.invoke()
        config.save(self.account, dict(user_id="other", token="mock-only"))
        self.invoke()
        self.start.assert_not_awaited()
        self.assertFalse(self.sent)

    def test_no_recipient_or_file_arguments(self):
        for flag in ("--to", "--qr-out", "--app-secret-file"):
            with self.subTest(flag=flag), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                cli.dispatch(["setup", "qq", "--pair-qr-weixin", flag, "other"])
        self.invoke("--data-dir", str(self.qq))
        self.start.assert_not_awaited()

    def test_unrelated_or_modified_code_never_rendered(self):
        for url in ("mock-only", self.code + "&extra=yes", self.code.replace("q.qq.com", "example.invalid"),
                    self.code.replace("/qqbot/", "/other/")):
            with self.subTest(), patch.object(self, "code", url):
                self.invoke()
        self.renderer.assert_not_called()
        self.assertFalse(self.sent)

    def test_expiry_duplicate_callback_and_stale_context(self):
        for self.mode in ("already_expired", "duplicate", "changed_before_send"):
            with self.subTest(mode=self.mode):
                self.invoke()
                self.assertFalse(self.sent)

    def test_no_retry_and_cleanup(self):
        for self.mode, reason in (
            ("cancel", "cancelled during WeChat image delivery"),
            ("send_failed", "failed during WeChat image delivery"),
            ("ambiguous", "WeChat image receipt"),
            ("expired", "expired during QQ scan authorization"),
            ("changed", "WeChat owner check before confirmation"),
        ):
            with self.subTest(mode=self.mode):
                self.sent.clear()
                self.stopped.reset_mock()
                self.assertIn(reason, self.invoke())
                self.assertEqual(len(self.sent), 1)
                self.stopped.assert_called_once()

    def test_confirmation_refused(self):
        for self.mode in ("wrong", "group"):
            with self.subTest(mode=self.mode):
                self.sent.clear()
                self.invoke()
                self.assertEqual(len(self.sent), 2)
        self.mode = "success"
        self.reply_peer = "B" * 32
        self.assertIn("expired during QQ owner reply", self.invoke())

    def test_identity_conflict_fails_before_confirmation(self):
        self.assertIn("identity verification", self.invoke("--openid", "B" * 32))
        self.assertEqual(len(self.sent), 1)
        self.token.assert_not_awaited()

    def test_correct_owner_reply_after_receipt(self):
        self.mode = "after_receipt"
        self.invoke(ok=True)

    def test_other_sender_and_group_do_not_consume_confirmation(self):
        self.mode = "other_first"
        self.invoke(ok=True)

    def test_disconnect_before_receipt_cannot_commit(self):
        self.mode = "disconnect_pending"
        self.assertIn("disconnected", self.invoke())

    def test_malformed_attachment_metadata_is_not_plain_text(self):
        self.mode = "bad_metadata"
        self.assertIn("attachment", self.invoke())

    def test_failure_reasons(self):
        for self.mode, reason, sends in (
            ("closed_before_ready", "gateway startup", 1),
            ("no_ready", "expired during QQ gateway startup", 1),
            ("send_exception", "confirmation delivery", 2),
            ("bad_receipt", "confirmation receipt", 2),
            ("stuck_receipt", "expired during WeChat confirmation delivery", 2),
            ("wrong_first", "text mismatch", 2),
            ("wrong_pending", "text mismatch", 2),
            ("whitespace", "text mismatch", 2),
            ("media", "attachment", 2),
            ("disconnect", "disconnected", 2),
            ("silent", "expired during QQ owner reply", 2),
            ("changed_before_save", "final WeChat owner check", 2),
        ):
            with self.subTest(mode=self.mode):
                self.sent.clear()
                self.connect.reset_mock()
                self.assertIn(reason, self.invoke())
                self.assertEqual(len(self.sent), sends)
                self.connect.assert_called_once()
