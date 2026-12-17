import asyncio
import contextlib
import io
import logging
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from orca_im_bridge import cli, config
from orca_im_bridge.qq import pair_qq, qqbot
from orca_im_bridge.qq.pair_qq import PairWindow


class Expired(Exception):
    pass


class PairQQ(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        home = Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        self.root = home / "qq"
        self.path = self.root / "config.json"
        info = dict(bot_name="Demo", bot_home=str(home), bot_slug="demo", default_agent="codex")
        stack.enter_context(patch.object(cli, "discover", return_value=info))
        self.result = SimpleNamespace(app_id="98765432", client_secret="s" * 32, user_openid="A" * 32)
        self.event = "sensitive-sdk-event"
        self.window = Mock(shown=False, confirmed=False, failed=False)
        self.window.show.side_effect = lambda url: setattr(self.window, "shown", True)
        self.window.ask_owner.side_effect = lambda: setattr(self.window, "confirmed", True)
        self.ui = stack.enter_context(patch.object(pair_qq, "PairWindow", return_value=self.window))
        self.start = AsyncMock(side_effect=self.onboard)
        self.sdk = SimpleNamespace(start_onboard=self.start, OnboardExpiredError=Expired)
        stack.enter_context(patch.dict(sys.modules, qqbot_agent_sdk=self.sdk))
        self.token = stack.enter_context(patch.object(qqbot.QQBot, "token", new_callable=AsyncMock))
        self.service = stack.enter_context(patch.object(cli, "service"))
        self.preflight = stack.enter_context(patch.object(cli, "preflight"))
        self.skill = stack.enter_context(patch.object(cli, "install_skill"))

    async def onboard(self, *, on_qr_ready, poll_timeout):
        print(self.event)
        print(self.result.client_secret, file=sys.stderr)
        logging.getLogger("qqbot_agent_sdk").critical("%s %s", self.event, self.result.user_openid)
        on_qr_ready(self.event)
        return self.result

    def setup_qq(self, *args, success=False):
        output = io.StringIO()
        previous = logging.root.manager.disable
        with (
            contextlib.redirect_stdout(output),
            contextlib.redirect_stderr(output),
            self.assertNoLogs(level=logging.DEBUG),
        ):
            code = cli.main(["setup", "qq", "--data-dir", str(self.root), "--pair-qr", *args])
        self.assertEqual(logging.root.manager.disable, previous)
        for private in (self.event, "s" * 32, "A" * 32, "98765432", str(self.root)):
            self.assertNotIn(private, output.getvalue())
        self.assertEqual(code, 0 if success else 1, output.getvalue())
        self.assertFalse(list(self.root.rglob("*.png")))
        if not success:
            self.assertFalse((self.root / "qq-ctl.ps1").exists())
            self.assertFalse((self.root / "qq-ctl").exists())
            self.service.assert_not_called()
            self.skill.assert_not_called()
        return output.getvalue()

    def test_pinned_owner_only_and_manual_reuse(self):
        with patch.dict(os.environ, ORCA_IM_APP_ID="123", ORCA_IM_APP_SECRET="x" * 32):
            self.setup_qq("--openid", self.result.user_openid, "--app-id", self.result.app_id, success=True)
        self.window.root.destroy.assert_called_once()
        self.window.hide_code.assert_called_once()
        self.window.ask_owner.assert_called_once()
        self.token.assert_awaited_once()
        cfg = config.load(self.path, "qq")
        self.assertEqual(cfg["client_secret"], self.result.client_secret)
        self.assertEqual(cfg["app_id"], self.result.app_id)
        self.assertTrue(cfg["welcome_on_first_dm"])
        self.assertEqual(cfg["allow_from"], [self.result.user_openid])
        self.assertEqual(cfg["allowed_openid"], self.result.user_openid)
        self.assertIs(cfg["auto_bind_first_dm"], False)
        bot = qqbot.QQBot(cfg, self.root / "cache", self.root / "state", AsyncMock())
        bot._admit("C2C_MESSAGE_CREATE", {"author": {"user_openid": "B" * 32}, "id": "1"})
        self.assertTrue(bot._events.empty())
        self.assertEqual(bot.home_peer, self.result.user_openid)
        with patch.dict(sys.modules, qqbot_agent_sdk=None), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli.dispatch(["setup", "qq", "--data-dir", str(self.root)]), 0)
        self.assertEqual(config.load(self.path, "qq"), cfg)

    def test_without_pins_requires_sdk_owner(self):
        self.setup_qq(success=True)
        cfg = qqbot.load_config(self.path)
        self.assertEqual(cfg["home_peer"], self.result.user_openid)
        self.assertFalse(cfg["auto_bind_first_dm"])

    def test_invalid_or_missing_values_never_use_manual_defaults(self):
        for field, value in (
            ("user_openid", ""), ("user_openid", None), ("user_openid", "invalid"),
            ("app_id", "bad"), ("client_secret", ""),
        ):
            with self.subTest(field=field, value=value), patch.object(self.result, field, value):
                self.setup_qq("--openid", "A" * 32)
                self.assertFalse(self.path.exists())
        del self.result.user_openid
        self.setup_qq()
        self.assertFalse(self.path.exists())
        self.token.assert_not_awaited()

    def test_conflicts(self):
        self.assertIn("identity verification", self.setup_qq("--openid", "B" * 32))
        self.assertIn("identity verification", self.setup_qq("--app-id", "123"))
        self.token.assert_not_awaited()
        self.assertFalse(self.path.exists())

    def test_existing_or_concurrent_configuration_preserved(self):
        def concurrent_write():
            self.path.write_bytes(b"other")
            self.window.confirmed = True

        self.window.ask_owner.side_effect = concurrent_write
        self.setup_qq()
        self.setup_qq()
        self.start.assert_awaited_once()
        self.assertEqual(self.path.read_bytes(), b"other")

    def test_token_check_fails_before_confirmation_or_install(self):
        self.token.side_effect = RuntimeError(self.event)
        self.assertIn("credential verification", self.setup_qq("--install-skill", "--install-service"))
        self.window.ask_owner.assert_not_called()
        self.assertFalse(self.path.exists())

    def test_setup_errors_outside_sdk_are_also_redacted(self):
        for operation, reason in (
            ("discover", "setup preparation"), ("save", "saving configuration"),
            ("install_controller", "saved but controller setup failed"),
        ):
            with self.subTest(operation=operation), patch.object(cli, operation, side_effect=OSError(self.event)):
                self.assertIn(reason, self.setup_qq())
                self.assertEqual(self.path.exists(), operation == "install_controller")

    def test_sdk_failure_timeout_expiry_and_cancel(self):
        for failure, hint in (
            (ValueError(self.event), "failed"), (TimeoutError(self.event), "expired"),
            (Expired(self.event), "expired"), (asyncio.CancelledError(), "cancelled"),
        ):
            with self.subTest(hint=hint):
                self.start.side_effect = failure
                self.assertIn(hint, self.setup_qq())
                self.assertFalse(self.path.exists())

    def test_deadline_cancels_stuck_sdk(self):
        stopped = Mock()

        async def stall(**kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                stopped()

        self.start.side_effect = stall
        with patch.object(pair_qq, "TIMEOUT", 0.1):
            self.assertIn("expired", self.setup_qq())
        stopped.assert_called_once()
        self.window.root.destroy.assert_called_once()
        self.assertFalse(self.path.exists())

    def test_owner_declines_after_scan(self):
        def decline():
            self.window.update.side_effect = asyncio.CancelledError

        self.window.ask_owner.side_effect = decline
        self.assertIn("cancelled", self.setup_qq())
        self.token.assert_awaited_once()
        self.assertFalse(self.path.exists())

    def test_no_window_or_no_callback(self):
        self.ui.side_effect = RuntimeError(self.event)
        self.setup_qq()
        self.start.assert_not_awaited()
        self.ui.side_effect = None
        self.start.side_effect = None
        self.start.return_value = self.result
        self.setup_qq()
        self.token.assert_not_awaited()
        self.assertFalse(self.path.exists())

    def test_sdk_swallows_display_error_and_keeps_polling(self):
        async def poll(*, on_qr_ready, poll_timeout):
            try:
                on_qr_ready(self.event)
            except Exception:
                pass
            await asyncio.Event().wait()

        self.window.show.side_effect = lambda url: PairWindow.show(self.window, url)
        self.window.update.side_effect = lambda: PairWindow.update(self.window)
        self.window.cancelled = False
        self.start.side_effect = poll
        with (
            patch.object(pair_qq, "_protect_window", side_effect=RuntimeError(self.event)),
            patch.object(pair_qq, "TIMEOUT", 1),
        ):
            self.assertIn("failed", self.setup_qq())
        self.token.assert_not_awaited()
        self.window.root.destroy.assert_called_once()
        self.assertFalse(self.path.exists())

    def test_extra_missing(self):
        with patch.dict(sys.modules, qqbot_agent_sdk=None):
            self.assertIn("qq-qr", self.setup_qq())
        self.ui.assert_not_called()
        self.assertFalse(self.path.exists())
