"""Regression coverage for recovery, native Windows calls and private controllers."""

import asyncio
import ctypes
import io
import os
import plistlib
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from orca_im_bridge import (
    cli,
    config,
    discovery,
    ipc,
    launchd,
    orca,
    privacy,
    skill_installer,
    winservice,
)
from orca_im_bridge.filelock import FileLock
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.weixin import bridge as wx
from orca_im_bridge.weixin import ilink


class Startup(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve() / "private data"
        config.prepare(self.root)
        self.path = self.root / "config.json"
        self.info = dict(
            bot_name="Demo",
            bot_slug="demo",
            bot_home=tmp.name,
            worktree_id="demo",
            default_agent="test",
            orca_bin="orca",
        )
        self.cfg = dict(self.info, data_dir=str(self.root), channel="weixin")
        self.addCleanup(wx.configure, wx.SETTINGS)
        self.addCleanup(qq.configure, qq.SETTINGS)

    def test_descriptor_freed_as_memory(self):
        adv, kernel = Mock(), Mock()
        address = 0x100000123

        def populate(*args):
            ctypes.cast(args[-1], ctypes.POINTER(ctypes.c_void_p))[0] = address
            return 0

        adv.GetNamedSecurityInfoW.side_effect = populate
        with (
            patch.object(privacy, "_apis", return_value=(adv, kernel)),
            patch.object(privacy, "current_sid", return_value="dummy"),
        ):
            privacy.windows_owned(self.root)
        self.assertEqual(kernel.LocalFree.call_count, 2)
        self.assertEqual(kernel.LocalFree.call_args.args[0].value, address)
        kernel.CloseHandle.assert_not_called()

    def test_reparse_point_refused(self):
        fake = SimpleNamespace(st_mode=stat.S_IFREG, st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        with patch.object(Path, "lstat", return_value=fake), self.assertRaises(ValueError):
            FileLock(self.root / "lock").acquire()

    def test_task_stop_already_stopped_and_missing_data(self):
        state = self.root / "state"
        endpoint = state / "bridge.endpoint.json"
        endpoint.touch()
        with (
            patch.object(winservice, "inspect_service", return_value=True),
            patch.object(winservice, "run", return_value=subprocess.CompletedProcess([], 1)) as run,
        ):
            winservice.service("stop", self.cfg)
            run.assert_called_once_with(self.cfg, "End", probe=True)
            self.assertFalse(endpoint.exists())
            (state / "bridge.lock").unlink()
            state.rmdir()
            winservice.service("uninstall", self.cfg)
            run.assert_called_with(self.cfg, "Delete", "/F")
            self.assertFalse(state.exists())

    def test_active_lock_retains_endpoint(self):
        state = self.root / "state"
        endpoint = state / "bridge.endpoint.json"
        endpoint.touch()
        with (
            FileLock(state / "bridge.lock"),
            patch.object(winservice, "inspect_service", return_value=True),
            patch.object(winservice, "run"),
            patch.object(winservice.time, "sleep"),
            self.assertRaises(RuntimeError),
        ):
            winservice.service("stop", self.cfg)
        self.assertTrue(endpoint.exists())

    def test_gui_interpreter_fallback(self):
        with patch.object(sys, "executable", str(self.root / "python.exe")):
            self.assertEqual(winservice.command(self.cfg)[0], sys.executable)
            gui = self.root / "pythonw.exe"
            gui.touch()
            self.assertEqual(winservice.command(self.cfg)[0], str(gui))

    def test_windows_skill_uses_process_policy_for_both_channels(self):
        for channel, name in (("weixin", "wx-ctl"), ("qq", "qq-ctl")):
            cfg = dict(self.cfg, channel=channel, data_dir=str(self.root / "O'Neil 张"))
            with patch.object(skill_installer, "os", SimpleNamespace(name="nt")):
                rendered = skill_installer.render(cfg)
            script = str(Path(cfg["data_dir"]) / (name + ".ps1")).replace("'", "''")
            prefix = f"powershell -NoProfile -ExecutionPolicy Bypass -File '{script}' "
            commands = rendered.split("```powershell\n")[1].split("```")[0].splitlines()
            self.assertEqual(len(commands), 6)
            for line in commands:
                self.assertTrue(line.startswith(prefix), line)
            self.assertIn("--text-file", rendered)

    def test_optional_cmd_encoding_fallback_preserves_primary_controller(self):
        with (
            patch.object(skill_installer, "os", SimpleNamespace(name="nt")),
            patch.object(sys, "executable", r"C:\测试\python.exe"),
            patch.object(
                skill_installer.codecs,
                "encode",
                side_effect=UnicodeEncodeError("mbcs", "测试", 0, 2, "unmappable"),
            ),
        ):
            path = skill_installer.install_controller(self.cfg)
        self.assertEqual(path.suffix, ".ps1")
        self.assertIn(r"C:\测试\python.exe", path.read_text(encoding="utf-8-sig"))
        self.assertIn(r"C:\测试\python.exe", path.with_suffix(".cmd").read_text(encoding="utf-8"))

    def test_redirected_run_errors_reach_both_stderr_and_log(self):
        for channel, mod in [("weixin", wx), ("qq", qq)]:
            config.save(self.path, dict(self.cfg, channel=channel))
            reason = f"{channel} startup failed"
            redirected = io.StringIO()
            with (
                patch.object(sys, "stderr", redirected),
                patch.object(mod, "_run_daemon", side_effect=RuntimeError(reason)),
            ):
                self.assertEqual(cli.main([channel, "run", "--config", str(self.path)]), 1)
            self.assertIn(reason, redirected.getvalue())
            self.assertIn(reason, (self.root / "logs/bridge.error.log").read_text(encoding="utf-8"))

    def test_failure_logged_without_console(self):
        logfile = self.root / "logs/bridge.error.log"
        self.path.write_bytes(b"malformed")
        self.path.chmod(0o600)
        with patch.object(sys, "stderr", None), patch.object(sys, "stdout", None):
            self.assertEqual(cli.main(["weixin", "run", "--config", str(self.path)]), 1)
            self.assertIn("JSONDecodeError", logfile.read_text(encoding="utf-8"))
            config.save(self.path, dict(self.cfg, channel="qq"))
            with patch.object(qq, "_run_daemon", side_effect=RuntimeError("startup failure")):
                self.assertEqual(cli.main(["qq", "run", "--config", str(self.path)]), 1)
            self.assertIn("startup failure", logfile.read_text(encoding="utf-8"))
            config.save(self.path, self.cfg)
            with FileLock(self.root / "state/bridge.lock"):
                self.assertEqual(cli.main(["weixin", "run", "--config", str(self.path)]), 1)
            self.assertIn("already running", logfile.read_text(encoding="utf-8"))
        self.assertEqual(
            plistlib.loads(launchd.render(self.cfg))["StandardErrorPath"],
            str(self.root / "logs/launchd.stderr.log"),
        )

    def test_confirmed_login_killed_before_config(self):
        async def confirmed(accounts_dir, **kwargs):
            ilink.atomic_json_write(
                accounts_dir / "sample.json",
                dict(user_id="owner", token="fixture", base_url=ilink.ILINK_BASE_URL),
            )
            raise KeyboardInterrupt

        args = ["setup", "weixin", "--data-dir", str(self.root)]
        with (
            patch.object(cli, "discover", return_value=self.info),
            patch.object(ilink, "qr_login", side_effect=confirmed) as login,
        ):
            self.assertEqual(cli.main(args), 130)
            self.assertFalse(self.path.exists())
            self.assertEqual(cli.main(args), 0)
            login.assert_awaited_once()
        restored = config.load(self.path, "weixin")
        self.assertEqual(restored["account_id"], "sample")
        self.assertEqual(restored["allow_from"], ["owner"])
        self.assertNotIn("token", restored)

    def test_poll_ignores_stale_endpoint(self):
        with (
            patch.object(
                wx, "_ipc_call", side_effect=[ValueError("stale"), {"ok": True, "has_context": False}]
            ) as call,
            patch.object(asyncio, "sleep", new_callable=AsyncMock),
        ):
            asyncio.run(cli.send_test(self.cfg))
            self.assertEqual(call.await_count, 2)

    def test_flags_on_windows(self):
        with (
            patch.object(sys, "platform", "win32"),
            patch.object(subprocess, "CREATE_NO_WINDOW", 0x08000000, create=True),
            patch.object(
                subprocess, "check_output", return_value=b'{"ok":false,"error":{"code":"test"}}'
            ) as query,
            patch.object(discovery, "find_orca", return_value="orca.exe"),
        ):
            with self.assertRaises(RuntimeError):
                discovery.discover()
            self.assertEqual(query.call_args.kwargs["creationflags"], subprocess.CREATE_NO_WINDOW)
            with (
                patch.object(winservice, "tool", return_value="schtasks.exe"),
                patch.object(subprocess, "run") as run,
            ):
                winservice.run(self.cfg, "Query")
                self.assertEqual(run.call_args.kwargs["creationflags"], subprocess.CREATE_NO_WINDOW)
            process = Mock(returncode=0, communicate=AsyncMock(return_value=(b"{}", b"")))
            with patch.object(
                asyncio, "create_subprocess_exec", new_callable=AsyncMock, return_value=process
            ) as create:
                asyncio.run(orca.run_process(self.root, ("orca.exe",), "test", 2))
                self.assertEqual(create.call_args.kwargs["creationflags"], subprocess.CREATE_NO_WINDOW)


class Delivery(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve() / "bridge 演示"
        config.prepare(self.root)
        self.cfg = dict(config.runtime("weixin"), account_id="demo", bot_slug="demo", data_dir=str(self.root))
        self.addCleanup(wx.configure, wx.SETTINGS)
        wx.configure(self.cfg)
        self.app = wx.OrcaWeixinBridge(self.cfg)

    async def test_preserve_media_extension(self):
        path = Path(await self.app.wx._save_media_bytes(b"ok", "x" * 140 + ".docx"))
        self.assertTrue(path.name.endswith("x" * 48 + ".docx"))

    async def test_busy_model_does_not_report_switch(self):
        self.app.wx.send_text = AsyncMock()
        event = ilink.InboundWeixinMessage("owner", "owner", "dm", "id", "/m default", [], [], 0)
        async with self.app._peer_lock("owner"):
            await asyncio.wait_for(self.app._try_handle_slash_command(event), 1)
        reply = self.app.wx.send_text.await_args.args[1]
        self.assertIn("已在使用", reply)
        self.assertNotIn("已切换", reply)

    async def test_controller_round_trip(self):
        text = 'Q&A | ^ %USERPROFILE% "quoted & words" 世界'
        for channel in ("weixin", "qq"):
            cfg = dict(self.cfg, channel=channel)
            config.save(self.root / "config.json", cfg)
            path = skill_installer.install_controller(cfg)
            env = dict(os.environ, TEST_CONTROLLER=str(path), TEST_BODY=text)
            if os.name == "nt":
                self.assertEqual(path.suffix, ".ps1")
                self.assertNotIn("chcp", path.with_suffix(".cmd").read_text(encoding="mbcs"))
                self.assertIn(path.name, skill_installer.render(cfg))
                cmd = [
                    "powershell.exe",
                    "-NoProfile",
                    "-NonInteractive",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-Command",
                    "& $env:TEST_CONTROLLER send --text $env:TEST_BODY; exit $LASTEXITCODE",
                ]
            else:
                cmd = [str(path), "send", "--text", text]
            self.app._dispatch_ipc = AsyncMock(return_value={"ok": True})
            endpoint = ipc.endpoint(self.root / "state")
            server = await ipc.start(self.app, endpoint)
            async with server:
                proc = await asyncio.create_subprocess_exec(
                    *cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE
                )
                out, error = await asyncio.wait_for(proc.communicate(), 20)
                self.assertEqual(proc.returncode, 0, (out, error))
                self.assertEqual(self.app._dispatch_ipc.await_args.args[1]["text"], text)
            endpoint.unlink(missing_ok=True)
