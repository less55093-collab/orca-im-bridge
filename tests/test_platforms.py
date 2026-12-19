import asyncio
import contextlib
import io
import json
import os
import plistlib
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from xml.etree import ElementTree

from test_qqbot import CONFIG, PEER

from orca_im_bridge import (
    cli,
    config,
    discovery,
    ipc,
    launchd,
    maintenance,
    orca,
    winservice,
)
from orca_im_bridge.attachments import UnsafeAttachment, read_attachment
from orca_im_bridge.filelock import FileLock
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.qq import qqbot
from orca_im_bridge.weixin import bridge as wx
from orca_im_bridge.weixin import ilink


class Fixture:
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="bridge-")
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.root = self.base / "data"
        self.info = dict(
            bot_name="Demo",
            bot_home=str(self.base),
            bot_slug="demo",
            worktree_id="folder:demo",
            orca_bin="orca",
            default_agent="test",
        )
        self.cfg = dict(
            self.info,
            data_dir=str(self.root),
            channel="weixin",
            account_id="account",
            owner_user_id="owner",
            allow_from=["owner"],
        )
        self.setup = ["setup", "weixin", "--data-dir", str(self.root)]
        for mod in [wx, qq]:
            self.addCleanup(mod.configure, mod.SETTINGS)
        mock = patch.object(cli, "discover", return_value=self.info)
        mock.start()
        self.addCleanup(mock.stop)


class SetupTests(Fixture, unittest.TestCase):
    def test_launch_program_and_cwd(self):
        config.prepare(self.root)
        for channel, mod in [("qq", qq), ("weixin", wx)]:
            cfg = dict(self.cfg, channel=channel)
            config.save(self.root / "config.json", cfg)
            pl = plistlib.loads(launchd.render(cfg))
            program = pl["ProgramArguments"]
            self.assertIn("-I", program)
            old = Path.cwd()
            try:
                os.chdir(pl["WorkingDirectory"])
                with patch.object(mod, "main", return_value=0) as main:
                    self.assertEqual(cli.dispatch(program[program.index("orca_im_bridge") + 1 :]), 0)
                    main.assert_called_once_with(["run"])
            finally:
                os.chdir(old)
        # A deliberately absent account must fail at identity validation, before polling.
        (self.root / "json.py").write_text("raise Exception('cwd import')")
        result = subprocess.run(program, cwd=self.root, capture_output=True, timeout=15)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn(b"dedicated data", result.stderr)
        self.assertIn(b"owner mismatch", (self.root / "logs/bridge.error.log").read_bytes())

    def test_interrupted_then_reused(self):
        with (
            patch.object(ilink, "qr_login", side_effect=KeyboardInterrupt),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(cli.main(self.setup), 130)
        self.assertTrue(cli.resumable(self.root))

        async def confirm(accounts_dir, **kwargs):
            ilink.atomic_json_write(accounts_dir / "account.json", {"token": "dummy", "user_id": "owner"})
            return dict(user_id="owner", account_id="account", base_url=ilink.ILINK_BASE_URL)

        with patch.object(ilink, "qr_login", side_effect=confirm) as login:
            for _ in range(2):
                self.assertEqual(cli.dispatch(self.setup), 0)
            self.assertEqual(login.await_count, 1)
        with (
            FileLock(self.root / "state/bridge.lock"),
            self.assertRaisesRegex(RuntimeError, "already running"),
        ):
            cli.dispatch(self.setup)

    def test_preflight_before_writes(self):
        skill = self.base / "skills/weixin/SKILL.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("private")
        with self.assertRaisesRegex(ValueError, "unmanaged"):
            cli.dispatch(self.setup + ["--install-skill"])
        with (
            patch.object(cli, "preflight", side_effect=ValueError("conflict")),
            self.assertRaisesRegex(ValueError, "conflict"),
        ):
            cli.dispatch(self.setup + ["--install-service"])
        self.assertFalse(self.root.exists())
        with self.assertRaisesRegex(ValueError, "setup weixin"):
            cli.dispatch(["weixin", "login", "--config", str(self.root / "config.json")])
        self.root.mkdir()
        (self.root / "report").touch()
        self.assertFalse(cli.resumable(self.root))

    def test_secret_permissions(self):
        source = self.base / "secret"
        source.write_text("sample")
        source.chmod(0o600)
        self.assertEqual(cli.secret_file(source), "sample")
        if os.name != "nt":
            source.chmod(0o640)
            with self.assertRaises(ValueError):
                cli.secret_file(source)
        link = self.base / "other"
        link.symlink_to(source)
        with self.assertRaises(ValueError):
            cli.secret_file(link)

    def test_private_qr(self):
        out = io.StringIO()
        qr = self.base / "qr.png"
        with contextlib.redirect_stdout(out):
            ilink.render_qr("example-login", qr)
            with patch.object(ilink.sys, "platform", "darwin"), patch.object(subprocess, "run"):
                ilink.render_qr("example-login", qr, True)
        self.assertNotIn("example-login", out.getvalue())
        self.assertEqual(out.getvalue().count("\n"), 2)
        if os.name == "nt":
            with patch("os.startfile") as start:
                ilink.render_qr("example-login", qr, True)
                start.assert_called_once_with(str(qr))
        for bad in [
            ".weixin.qq.com",
            "x.weixin.qq.com:444",
            "@x.weixin.qq.com",
            ":pwd@x.weixin.qq.com",
            "x.weixin.qq.com/",
            "x.weixin.qq.com?",
            "x.weixin.qq.com#x",
        ]:
            with self.assertRaises(ValueError):
                ilink.ilink_host("https://" + bad)

    def test_config_paths(self):
        config.prepare(self.root)
        config.save(self.root / "config.json", self.cfg)
        self.assertEqual(cli.location(self.info, "qq", self.base / "junk/../data"), self.root)
        self.assertEqual(config.load(self.root / "../data/config.json", "weixin")["data_dir"], str(self.root))
        with (
            patch.dict(os.environ, {"ORCA_IM_CONFIG": ""}),
            patch.object(cli, "location", return_value=self.root),
            patch.object(wx, "main", return_value=0),
        ):
            self.assertEqual(cli.dispatch(["weixin", "status"]), 0)
        for platform, part in [("darwin", "Application Support"), ("win32", "AppData"), ("linux", ".local")]:
            with (
                patch.object(sys, "platform", platform),
                patch.dict(os.environ, {"LOCALAPPDATA": str(self.base / "AppData")}),
            ):
                self.assertIn(part, str(cli.location(self.info, "qq", None)))
        with self.assertRaisesRegex(ValueError, "effort"):
            config.model_map(dict(self.info, models=[dict(key="fast", agent="a", effort="low")]))

    def test_launchctl_order_and_retry(self):
        pl = self.base / "Library/LaunchAgents" / (launchd.label(self.cfg) + ".plist")
        pl.parent.mkdir(parents=True)
        output = []

        def ctl(*args, **kwargs):
            output.append(args[0])
            if args[0] == "print":
                return int(output.count("print") >= 3)
            if args[0] == "bootstrap" and output.count("bootstrap") == 1:
                raise subprocess.CalledProcessError(5, args)
            return 0

        with (
            patch.object(Path, "home", return_value=self.base),
            patch.object(os, "getuid", create=True, return_value=501),
            patch.object(sys, "platform", "darwin"),
            patch.object(launchd, "ctl", side_effect=ctl),
            patch.object(launchd.time, "sleep"),
        ):
            pl.write_bytes(launchd.render(self.cfg))
            launchd.service("install", self.cfg)
            self.assertEqual(output, ["print", "bootout", "print", "print", "bootstrap", "bootstrap"])
            pl.write_bytes(plistlib.dumps({"Label": launchd.label(self.cfg), "ProgramArguments": []}))
            with self.assertRaises(ValueError):
                launchd.inspect_service(self.cfg)
            pl.unlink()
            with self.assertRaisesRegex(RuntimeError, "not installed"):
                launchd.service("restart", self.cfg)

    def test_scheduler(self):
        config.prepare(self.root)
        xml = winservice.render(self.cfg, "user")
        tree = ElementTree.fromstring(xml)
        self.assertEqual(tree.findtext(".//{*}RunLevel"), "LeastPrivilege")
        self.assertIn("-I -B", tree.findtext(".//{*}Arguments"))
        self.assertEqual(tree.findtext(".//{*}LogonTrigger/{*}UserId"), "user")
        gui = Path(sys.executable).with_name("pythonw.exe")
        self.assertEqual(tree.findtext(".//{*}Command"), str(gui) if gui.is_file() else sys.executable)
        with (
            patch.object(winservice, "run", return_value=subprocess.CompletedProcess([], 0, xml)) as run,
            patch.object(winservice, "tool", return_value="whoami"),
            patch.object(subprocess, "check_output", return_value="user"),
        ):
            for action in ("install", "start", "status", "stop", "restart", "uninstall"):
                self.assertEqual(winservice.service(action, self.cfg), 0)
            self.assertIn("Create", [x.args[1] for x in run.call_args_list])
            with self.assertRaises(ValueError):
                winservice.inspect_service(dict(self.cfg, data_dir="other"))

    def test_discovery_limit(self):
        with (
            patch("shutil.which", return_value="orca"),
            patch(
                "subprocess.check_output",
                side_effect=['{"result":{"bots":[]}}', '{"result":{"truncated":true}}'],
            ) as command,
        ):
            with self.assertRaisesRegex(ValueError, "truncated"):
                discovery.discover()
            self.assertIn("500", command.call_args.args[0])

    def test_attachment_scope_and_cleanup(self):
        config.prepare(self.root)
        report = self.base / "project/state/report.pdf"
        report.parent.mkdir(parents=True)
        report.write_bytes(b"abc")
        self.assertEqual(read_attachment(self.root / "state", str(report), 100), b"abc")
        with self.assertRaises(UnsafeAttachment):
            read_attachment(self.root / "state", str(self.base / "missing"), 100)
        day = self.root / "cache/2000-01-01"
        day.mkdir()
        media = day / "file"
        media.touch()
        os.utime(media, (10, 10))
        maintenance.purge(self.root / "cache")
        self.assertFalse(media.exists())


class AsyncTests(Fixture, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        config.prepare(self.root)
        wx.configure(self.cfg)
        qq.configure(dict(self.cfg, channel="qq"))
        self.app = wx.OrcaWeixinBridge(self.cfg)
        self.client = self.app.wx
        self.client.owner_user_id = "owner"
        self.bot = qq.OrcaQQBridge(CONFIG)

    async def test_loopback_authentication(self):
        for app in (self.app, self.bot):
            path = self.root / "state/bridge.endpoint.json"
            app._dispatch_ipc = AsyncMock(return_value={"ok": True})
            server = await ipc.start(app, path, tcp=True)
            async with server:
                ep = json.loads(path.read_bytes())
                self.assertEqual(len(ep["token"]), 64)
                for token in ["wrong", None]:
                    reader, writer = await asyncio.open_connection(ep["host"], ep["port"])
                    writer.write((json.dumps({"token": token, "action": "status"}) + "\n").encode())
                    self.assertFalse(json.loads(await reader.readline())["ok"])
                    writer.close()
                    await writer.wait_closed()
                app._dispatch_ipc.assert_not_awaited()
                for action in ("send", "switch_model", "compact", "clear", "status"):
                    self.assertTrue((await ipc.call(path, {"action": action}, tcp=True))["ok"])
                with self.assertRaisesRegex(ValueError, "256"):
                    await ipc.call(path, {"text": "x" * ipc.LIMIT}, tcp=True)

    async def test_no_context(self):
        for status in [{"ok": True, "has_context": False}, {"ok": True}]:
            output = io.StringIO()
            with (
                patch.object(
                    wx,
                    "_ipc_call",
                    side_effect=[asyncio.TimeoutError(), status, {"ok": False, "error": "prepare failed"}],
                ),
                patch.object(asyncio, "sleep", new_callable=AsyncMock),
                contextlib.redirect_stdout(output),
            ):
                await cli.send_test(self.cfg)
            self.assertIn("/status", output.getvalue())

    async def test_weixin_unverified(self):
        peer = self.app.store.peer("owner")
        peer["sessions"]["default"] = "known"
        with (
            patch.object(wx, "run_orca_json", side_effect=asyncio.TimeoutError()),
            patch.object(self.app, "_create_session") as create,
        ):
            with self.assertRaises(RuntimeError):
                await self.app.ensure_peer_session("owner")
            self.assertEqual(peer["sessions"]["default"], "known")
            create.assert_not_called()

    async def test_same_model_nonblocking(self):
        self.bot.qq.send_text = AsyncMock()
        event = qqbot.InboundQQMessage(PEER, "id", "/m default", (), ())
        async with self.bot._peer_lock(PEER):
            await asyncio.wait_for(self.bot.on_qq_message(event), 1)
            await asyncio.wait_for(asyncio.gather(*self.bot._turn_tasks), 1)
            self.bot.qq.send_text.assert_awaited_once()

    async def test_pre_dispatch_message_order(self):
        for module, app, peer in [(qq, self.bot, PEER), (wx, self.app, "owner")]:
            entered = asyncio.Event()
            release = asyncio.Event()
            completed = asyncio.Event()
            result = []

            async def run(peer, batch, turn):
                if not entered.is_set():
                    entered.set()
                    await release.wait()
                result.append([x.text for x in batch])
                if result[-1][-1] == "next":
                    completed.set()

            app._execute_turn_batch = run
            with patch.object(module, "TURN_DEBOUNCE_SECONDS", 0.01):
                await app._enqueue_turn(qqbot.InboundQQMessage(peer, "1", "first", (), ()))
                await asyncio.wait_for(entered.wait(), 2)
                await app._enqueue_turn(qqbot.InboundQQMessage(peer, "2", "next", (), ()))
                if module is wx:
                    release.set()
                await asyncio.wait_for(completed.wait(), 2)
            self.assertEqual(result, [["first"], ["next"]] if module is wx else [["first", "next"]])

    async def test_repeat_and_media_order(self):
        received = []

        async def receive(event):
            received.append(event.message_id)

        async def download(item):
            if item["type"] == ilink.ITEM_IMAGE:
                await asyncio.sleep(0.05)
                return "image", "image"
            return None, None

        self.client.on_message = receive
        self.client._download_item_media = download

        def message(mid, kind=ilink.ITEM_TEXT):
            return dict(
                from_user_id="owner",
                message_id=mid,
                item_list=[dict(type=kind, text_item={"text": "/status"})],
            )

        await asyncio.gather(
            *(
                self.client._handle_raw_message(row)
                for row in [
                    message("pic", ilink.ITEM_IMAGE),
                    message("a"),
                    message("b"),
                    message("b"),
                    message(""),
                    message(""),
                ]
            )
        )
        self.assertEqual(received, ["pic", "a", "b", ""])

    async def test_chunk_retry(self):
        async def record(*args, **kwargs):
            value = kwargs["chunk"] if kwargs else args[1]["content"]
            history.append(value)
            if len(history) == 2:
                raise qqbot.QQError("temporary")
            return "ok"

        self.client._send_chunk_delay_seconds = 0
        self.client._send_text_chunk = record
        self.bot.qq._post_message = record
        for module, method, send, peer in [
            (ilink, "split_weixin_chunks", self.client.send_text, "owner"),
            (qqbot, "chunk_text", self.bot.qq.send_text, PEER),
        ]:
            history = []
            with patch.object(module, method, return_value=["a", "b", "c"]):
                with self.assertRaises(qqbot.QQError):
                    await send(peer, "abc")
                self.assertEqual(history, ["a", "b"])
                await send(peer, "abc")
                self.assertEqual(history, ["a", "b", "b", "c"])

    async def test_fake_ip_disabled(self):
        resolver = qqbot.PublicResolver()
        with patch.object(resolver.resolver, "resolve", AsyncMock(return_value=[{"host": "198.18.0.1"}])):
            with self.assertRaises(OSError):
                await resolver.resolve("example.org")
        await resolver.close()

    async def test_runtime_paths(self):
        with patch.object(Path, "resolve", return_value=Path(Path.cwd().anchor) / "orca"):
            with self.assertRaises(RuntimeError):
                await orca.native_call("orca", self.root, "demo", {})
        with (
            patch.object(sys, "platform", "win32"),
            patch.object(Path, "is_file", return_value=True),
            patch.object(orca, "run_process", return_value={"ok": True, "result": {}}) as run,
        ):
            await orca.native_call(self.base / "Orca/resources/bin/orca.cmd", self.base, "demo", {})
            self.assertEqual(Path(run.call_args.args[1][0]), self.base / "Orca/Orca.exe")

    async def test_private_control_path(self):
        state = self.base / ("long" * (2 if os.name == "nt" else 31)) / "state"
        config.private_dir(state)
        path = ipc.endpoint(state)
        self.app._dispatch_ipc = AsyncMock(return_value={"ok": True})
        server = await ipc.start(self.app, path)
        async with server:
            if os.name == "nt":
                from orca_im_bridge.privacy import current_sid

                script = "(Get-Acl -LiteralPath $env:TEST_ENDPOINT).Sddl"
                acl = subprocess.check_output(
                    ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
                    env=dict(os.environ, TEST_ENDPOINT=str(path)),
                    text=True,
                )
                self.assertIn("D:P", acl)
                self.assertIn(current_sid(), acl)
            else:
                self.assertTrue(path.is_socket())
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertTrue((await ipc.call(path, {"action": "status"}))["ok"])
        path.unlink(missing_ok=True)

    async def test_qq_prebinding_status_and_validation(self):
        cfg = dict(CONFIG, allow_from=[], allowed_openid="", home_peer="", auto_bind_first_dm=True)
        bot = qq.OrcaQQBridge(cfg)
        status = await bot._dispatch_ipc("status", {})
        self.assertTrue(status["waiting_for_first_dm"])
        self.assertFalse(status["gateway_connected"])
        self.assertEqual(status["app_id"], cfg["app_id"])
        for key, label in [("client_secret", "AppSecret"), ("app_id", "AppID"), ("allowed_openid", "OpenID")]:
            with self.assertRaisesRegex(ValueError, label):
                qqbot.validate(dict(cfg, **{key: "bad"}))

    async def test_windows_discover_cmd_fallback(self):
        binary = self.base / "Programs/Orca/resources/bin/orca.cmd"
        binary.parent.mkdir(parents=True)
        binary.touch()
        responses = [
            {"bots": [dict(name="Demo", agent="test", self=True)]},
            {"worktrees": [dict(path=str(self.base), worktreeId="folder:demo", bot="Demo", botHome=True)]},
        ]
        with (
            patch.object(discovery.sys, "platform", "win32"),
            patch.dict(os.environ, {"LOCALAPPDATA": str(self.base)}),
            patch.object(discovery.shutil, "which", return_value=None),
            patch.object(
                subprocess, "check_output", side_effect=[json.dumps(dict(result=r)) for r in responses]
            ),
        ):
            self.assertEqual(discovery.discover()["orca_bin"], str(binary))

    async def test_weixin_switch_error_preserves_selection_and_replies(self):
        self.app.wx.send_text = AsyncMock()
        self.app.bots.cli = AsyncMock(side_effect=[
            {"ok": True, "result": {"bots": [{"name": "Demo", "id": "demo", "agent": "test"}]}},
            {"ok": True, "result": {"worktrees": [
                dict(bot="Demo", botHome=True, path=str(self.base), worktreeId="folder:demo")
            ]}},
        ])
        self.app._create_session = AsyncMock(side_effect=RuntimeError())
        event = ilink.InboundWeixinMessage("owner", "owner", "dm", "id", "/model codex", [], [], 0)
        await self.app.on_weixin_message(event)
        await asyncio.gather(*self.app._turn_tasks)
        self.assertIn("指令执行失败", self.app.wx.send_text.await_args.args[1])
        self.assertEqual(self.app.store.get_active_spec("owner").key, "default")
