import asyncio
import contextlib
import io
import json
import os
import plistlib
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from PIL import Image

from orca_im_bridge import cli, config, discovery, launchd, skill_installer
from orca_im_bridge.attachments import UnsafeAttachment, read_attachment
from orca_im_bridge.qq import qqbot
from orca_im_bridge.weixin import ilink


class Setup(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve() / "demo bot"
        self.home.mkdir()
        self.info = dict(
            bot_name="Demo",
            bot_slug="demo",
            bot_home=str(self.home),
            default_agent="codex",
            worktree_id="folder:demo",
            orca_bin="/bin/orca",
        )
        self.root = self.home / "data" / "qq"
        self.path = self.root / "config.json"

    def test_select_home(self):
        bots = [{"name": "Agent", "agent": "codex"}, {"name": "Demo", "agent": "claude", "self": True}]
        trees = [
            {"bot": "Demo", "path": "/a/demo", "worktreeId": "folder:demo", "botHome": True},
            {"bot": "Demo", "path": "/other", "worktreeId": "other"},
        ]

        def output(cmd, **kwargs):
            self.assertEqual(cmd[-1], "--json")
            return json.dumps(
                {"result": {"bots": bots} if cmd[1:3] == ["bot", "list"] else {"worktrees": trees}}
            )

        with (
            patch("shutil.which", return_value="/bin/orca"),
            patch("subprocess.check_output", side_effect=output),
        ):
            self.assertEqual(discovery.discover()["worktree_id"], "folder:demo")
            bots[1].pop("self")
            with self.assertRaises(ValueError):
                discovery.discover(cwd=self.home)
            (self.home / "bot.json").write_text('{"name":"Demo"}')
            self.assertEqual(discovery.discover(cwd=self.home)["bot_slug"], "demo")
            self.assertEqual(discovery.discover("demo")["default_agent"], "claude")

    def test_models(self):
        _, models = config.model_map(
            dict(self.info, models=[dict(key="quick", agent="other", model="x", aliases=["q"])])
        )
        self.assertEqual(config.resolve("default", models).model, "")
        self.assertEqual(config.resolve("Q", models).model, "x")
        self.assertEqual(config.resolve("other:x:low", models).effort, "low")
        self.assertIsNone(config.resolve("agent:", models))
        self.assertIsNone(config.resolve("agent:--bad", models))

    def setup_qq(self, *args):
        with (
            patch.object(cli, "discover", return_value=self.info),
            patch.dict(os.environ, {"DEMO_SECRET": "s" * 32}),
        ):
            cli.dispatch(
                [
                    "setup",
                    "qq",
                    "--data-dir",
                    str(self.root),
                    "--app-id",
                    "12345",
                    "--app-secret-env",
                    "DEMO_SECRET",
                    *args,
                ]
            )
        return config.load(self.path, "qq")

    def test_config_controller_and_skill(self):
        peer = "A" * 32
        cfg = self.setup_qq("--openid", peer, "--install-skill")
        if os.name != "nt":
            self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        if os.name != "nt":
            self.assertEqual((self.root / "state").stat().st_mode & 0o777, 0o700)
        self.assertFalse(cfg["auto_bind_first_dm"])
        self.assertTrue(cfg["welcome_on_first_dm"])
        self.assertEqual(self.setup_qq()["allowed_openid"], peer)
        with self.assertRaises(ValueError):
            self.setup_qq("--openid", "B" * 32)
        with patch.dict(os.environ, {"ORCA_IM_OWNER_NAME": "Friend"}):
            self.assertEqual(config.load(self.path, "qq")["owner_name"], "Friend")
        pl = plistlib.loads(launchd.render(cfg))
        self.assertEqual(pl["Label"], "com.orca.demo.im-bridge.qq")
        self.assertEqual(pl["ProgramArguments"][-1], str(self.path))
        self.assertNotIn(cfg["client_secret"], str(pl))
        skill = skill_installer.install_skill(cfg)
        for part in ["Demo", pl["Label"], "qq-ctl"]:
            self.assertIn(part, skill.read_text(encoding="utf-8"))
        skill.write_text("custom")
        with self.assertRaises(ValueError):
            skill_installer.install_skill(cfg)
        self.assertIn(
            "Bot default",
            subprocess.check_output(
                [
                    str(
                        skill_installer.controller(cfg).with_suffix(".cmd")
                        if os.name == "nt"
                        else skill_installer.controller(cfg)
                    ),
                    "model",
                ],
                text=True,
            ),
        )
        if os.name == "nt":
            return
        self.path.chmod(0o644)
        with self.assertRaises(ValueError):
            config.load(self.path, "qq")

    def test_binding(self):
        cfg = self.setup_qq()
        peer = "A" * 32

        def client(cfg):
            return qqbot.QQBot(cfg, self.root / "cache", self.root / "state", AsyncMock())

        bot = client(cfg)

        def event(peer):
            return dict(author=dict(user_openid=peer), id="id", content="hello")

        bot._admit("GROUP_AT_MESSAGE_CREATE", event(peer))
        bot._admit("C2C_MESSAGE_CREATE", event("bad"))
        self.assertFalse(bot.home_peer)
        with patch.object(qqbot, "atomic_json_write", side_effect=OSError):
            with self.assertRaises(OSError):
                bot._admit("C2C_MESSAGE_CREATE", event(peer))
        self.assertFalse(bot.allowed(peer))
        bot._admit("C2C_MESSAGE_CREATE", event(peer))
        bot._admit("C2C_MESSAGE_CREATE", event("B" * 32))
        self.assertEqual(bot._events.qsize(), 1)
        saved = qqbot.load_config(self.path)
        self.assertFalse(saved["auto_bind_first_dm"])
        self.assertEqual(saved["allowed_openid"], peer)
        self.assertFalse(client(saved).allowed("B" * 32))
        if os.name != "nt":
            self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)

    def test_protected_paths(self):
        state = self.home / "state"
        state.mkdir()
        for sub in ("state/key", ".ssh/id", "config.json", ".orca/bots/test/bot.json", "state/account"):
            p = self.home / sub
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(b"data")
            with self.assertRaises(UnsafeAttachment):
                read_attachment(state, str(p), 1024)

    def test_service_commands(self):
        cfg = self.setup_qq()
        with (
            patch.object(Path, "home", return_value=self.home),
            patch.object(os, "getuid", return_value=501, create=True),
            patch.object(launchd.sys, "platform", "darwin"),
            patch.object(subprocess, "run") as run,
        ):
            run.return_value.returncode = 1
            launchd.service("install", cfg)
            self.assertEqual(run.call_args.args[0][1], "bootstrap")
            run.side_effect = lambda args, **kwargs: subprocess.CompletedProcess(
                args, 1 if args[1] == "print" and kwargs.get("capture_output") else 0
            )
            for action in ["status", "start", "restart", "stop", "uninstall"]:
                launchd.service(action, cfg)
            self.assertFalse(list(self.home.rglob("*.plist")))

    def test_weixin_setup_and_redirect(self):
        responses = [
            {"qrcode": "id", "qrcode_img_content": "https://example.org/login"},
            {"status": "scaned_but_redirect", "redirect_host": "region.weixin.qq.com"},
            {
                "status": "confirmed",
                "ilink_bot_id": "demo",
                "bot_token": "secret",
                "ilink_user_id": "owner",
                "baseurl": "https://region.weixin.qq.com/",
            },
        ]
        root = self.home / "data/weixin"
        with (
            patch.object(cli, "discover", return_value=self.info),
            patch.object(ilink, "_api_get", side_effect=responses) as get,
            patch.object(asyncio, "sleep", new_callable=AsyncMock),
            patch.object(ilink.sys, "platform", "darwin"),
            patch.object(ilink.subprocess, "run") as open_png,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            cli.dispatch(["setup", "weixin", "--data-dir", str(root), "--open-qr"])
        self.assertEqual(get.call_args.kwargs["base_url"], "https://region.weixin.qq.com")
        png = root / "state/login-qr.png"
        self.assertEqual(open_png.call_args.args[0][-1], str(png))
        with Image.open(png) as image:
            self.assertGreater(image.width, 500)
            image.verify()
        for path in (png, root / "state/weixin/accounts/demo.json", root / "config.json"):
            if os.name != "nt":
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        cfg = config.load(root / "config.json", "weixin")
        self.assertEqual(cfg["base_url"], "https://region.weixin.qq.com")
        self.assertNotIn("token", cfg)
        client = ilink.WeixinILinkClient(
            accounts_dir=root / "state/weixin/accounts",
            cache_dir=root / "cache",
            account_id="demo",
            allow_from=cfg["allow_from"],
            dm_policy="allowlist",
        )
        self.assertTrue(client._is_dm_allowed("owner"))
        self.assertFalse(client._is_dm_allowed("other"))
        self.assertFalse(client._is_group_allowed("owner"))
        self.assertTrue(ilink._is_session_expired({}, 0, -14))
        with self.assertRaises(ValueError):
            ilink.ilink_host("https://example.org")

    def test_send_test_waits_for_ready_socket(self):
        from orca_im_bridge.weixin import bridge

        root = self.home / "weixin"
        config.prepare(root)
        (root / "state/bridge.sock").touch()
        cfg = dict(self.info, channel="weixin", data_dir=str(root))
        old = bridge.SETTINGS
        self.addCleanup(bridge.configure, old)
        with (
            patch.object(
                bridge, "_ipc_call", side_effect=[ConnectionRefusedError(), {"ok": True}, {"ok": True}]
            ) as ipc,
            patch.object(asyncio, "sleep", new_callable=AsyncMock),
        ):
            asyncio.run(cli.send_test(cfg))
        self.assertEqual(ipc.await_count, 3)
        payload = ipc.await_args.args[0]
        self.assertEqual(payload["action"], "send")
        self.assertTrue(payload["text"].startswith("✅ 已成功接入 Orca Bot"))
        for word in ("/model", "/m 2", "/new", "/compact", "/clear", "/status", "/help", "图片", "文件"):
            self.assertIn(word, payload["text"])

    def test_configured_launch(self):
        from orca_im_bridge.weixin import bridge

        old = bridge.SETTINGS
        self.addCleanup(bridge.configure, old)
        cfg = dict(self.info, channel="weixin", data_dir=str(self.home))
        bridge.configure(cfg)

        async def launch(key):
            with patch.object(
                bridge, "run_orca_json", return_value={"ok": True, "result": {"outcome": {"sessionId": "demo"}}}
            ) as call:
                await bridge.OrcaWeixinBridge._create_session(None, bridge.resolve_model_spec(key))
                return call.await_args_list[0].args

        self.assertEqual(
            asyncio.run(launch("default")),
            ("agent", "launch", "--agent", "codex", "--worktree", "folder:demo", "--surface", "chat"),
        )
        self.assertEqual(
            asyncio.run(launch("other:example:high"))[-4:], ("--model", "example", "--effort", "high")
        )
