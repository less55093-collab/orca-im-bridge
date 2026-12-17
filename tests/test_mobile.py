import asyncio
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from test_qqbot import CONFIG, OTHER, PEER

from orca_im_bridge import config, mobile
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.qq.qqbot import InboundQQMessage, MAX_TEXT
from orca_im_bridge.weixin import bridge as wx
from orca_im_bridge.weixin.ilink import InboundWeixinMessage


class PhoneTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.apps = []
        self.agents = [{"id": "b", "name": "Beta"}, {"id": "a", "name": "Alpha"}]
        self.catalogs = {
            "a": [
                {"id": "first", "label": "First", "defaultEffort": "low", "isDefault": True},
                {"id": "other", "label": "Other"},
            ],
            "b": [{"id": "demo/fast", "label": "Fast", "isDefault": True}],
        }
        self.native = AsyncMock(return_value={"current": {"model": "other", "effort": "high"}})
        self.cli = AsyncMock(side_effect=self.query)
        self.launches = []
        for module, channel in ((wx, "weixin"), (qq, "qq")):
            root = Path(temp.name) / channel
            config.prepare(root)
            cfg = dict(config.runtime(channel), **CONFIG, account_id="test")
            cfg.update(
                data_dir=str(root), default_agent="a", worktree_id="folder:example",
                models=[dict(key="quick", aliases=["q"], agent="b", model="demo/fast"),
                        dict(key="absent", agent="absent")],
            )
            self.addCleanup(module.configure, module.SETTINGS)
            module.configure(cfg)
            for name, stub in (("run_orca_json", self.cli), ("run_orca_native_json", self.native)):
                mocked = patch.object(module, name, stub)
                mocked.start()
                self.addCleanup(mocked.stop)
            app = wx.OrcaWeixinBridge(cfg) if module is wx else qq.OrcaQQBridge(cfg)
            app._enqueue_turn = AsyncMock()
            app._session_is_alive = AsyncMock(return_value=True)
            app.sender = app.wx if module is wx else app.qq
            app.sender.send_text = AsyncMock(return_value=["receipt"])
            self.apps.append(app)

    async def query(self, *args, **kwargs):
        command = args[:2]
        if command == ("agent", "installed"):
            result = {"agents": self.agents}
        elif command == ("agent", "models"):
            value = self.catalogs[args[3]]
            if isinstance(value, Exception):
                raise value
            if isinstance(value, str):
                return {"ok": False, "error": {"code": value, "message": "private detail"}}
            result = {"agent": args[3], "models": value}
        elif command == ("agent", "show"):
            result = {"kind": "chat", "orcaSessionId": args[2].split(":")[1]}
        elif command == ("agent", "launch"):
            self.launches.append(args)
            result = {"outcome": {"sessionId": f"sid-{len(self.launches)}"}}
        elif command == ("chat", "rename"):
            result = {}
        else:
            raise AssertionError(command)
        return {"ok": True, "result": result}

    async def send(self, app, text, peer=PEER):
        if hasattr(app, "wx"):
            event = InboundWeixinMessage(peer, peer, "dm", "id", text, [], [], 0)
        else:
            event = InboundQQMessage(peer, "id", text)
        self.assertTrue(await app._try_handle_slash_command(event))
        msg = app.sender.send_text.await_args.args[1]
        if hasattr(app, "qq"):
            self.assertNotRegex(msg, r"[#*`]")
        return msg

    async def test_both_channels_use_live_session_and_filter_agents(self):
        self.agents += [{"id": "bad", "enabled": False}, {"id": "gone"}, {"id": "a", "name": "Alpha"}]
        self.catalogs["gone"] = "agent_not_found"
        self.catalogs["a"].append({"id": "moving", "resolvedModel": "other"})
        for app in self.apps:
            app.store.peer(PEER)["sessions"]["default"] = "test"
            msg = await self.send(app, "/m")
            self.assertTrue(msg.startswith("当前会话：Alpha · Other (High)"))
            self.assertIn("【Alpha】\n1. Other (High) ← 当前\n2. First (Low)", msg)
            self.assertIn("【Beta】\n3. Fast", msg)
            self.assertNotRegex(msg, "absent|moving|gone|bad|private detail")
            self.assertEqual(msg.count("← 当前"), 1)
            self.native.assert_awaited_with("agentSession.options", {"sessionId": "test"}, timeout=5)
        self.assertFalse(self.launches)
        for call in self.cli.await_args_list:
            if call.args[1] in ("installed", "models"):
                self.assertEqual(call.args[-2:], ("--worktree", "folder:example"))
                self.assertGreater(call.kwargs["timeout"], 0)
                self.assertNotIn("bad", call.args)

    async def test_number_prompt_and_new_preserve_displayed_order(self):
        for app in self.apps:
            self.catalogs["a"][1]["id"] = "other"
            await self.send(app, "/model")
            self.catalogs["a"][1]["id"] = "changed"
            await self.send(app, "/model 2 first question")
            self.assertEqual(self.launches[-1][-2:], ("--model", "other"))
            self.assertEqual(app.store.get_active_spec(PEER).model, "other")
            self.assertEqual(app._enqueue_turn.await_args.args[0].text, "first question")
            self.assertFalse(app._enqueue_turn.await_args.kwargs["interrupt"])
            await self.send(app, "/m 3")
            self.assertEqual(app.store.get_active_spec(PEER).key, "quick")
            before = len(self.launches)
            await self.send(app, "/new 3 new prompt")
            self.assertEqual(len(self.launches), before + 1)
            self.assertEqual(self.launches[-1][-2:], ("--model", "demo/fast"))
            self.assertEqual(app._enqueue_turn.await_args.args[0].text, "new prompt")
            self.assertIsNone(app.store.peer(PEER)["pending_handoff_from"])

    async def test_current_choice_reuses_default_chat_but_new_uses_exact_model(self):
        for app in self.apps:
            app.store.peer(PEER)["sessions"]["default"] = "test"
            await self.send(app, "/models")
            count = len(self.launches)
            await self.send(app, "/m 1")
            self.assertEqual(len(self.launches), count)
            await self.send(app, "/new 1")
            self.assertEqual(self.launches[-1][-4:], ("--model", "other", "--effort", "high"))

    async def test_unseen_number_and_direct_syntax(self):
        for app in self.apps:
            await self.send(app, "/model 2")
            self.assertEqual(self.launches[-1][-2:], ("--model", "other"))
            self.cli.reset_mock()
            await self.send(app, "/m Q")
            self.assertEqual(app.store.get_active_spec(PEER).key, "quick")
            await self.send(app, "/new b:custom/model:low ask")
            self.assertEqual(self.launches[-1][-4:], ("--model", "custom/model", "--effort", "low"))
            self.assertEqual(app._enqueue_turn.await_args.args[0].text, "ask")
            await self.send(app, "/new")
            self.assertEqual(self.launches[-1][-2:], ("--effort", "low"))
            self.assertNotIn("installed", [c.args[1] for c in self.cli.await_args_list])

    async def test_peer_isolation_refresh_and_failed_delivery(self):
        app = self.apps[0]
        await self.send(app, "/m")
        self.agents.insert(0, {"id": "fresh"})
        self.catalogs["fresh"] = "capability_unsupported"
        self.catalogs["a"][1]["id"] = "latest"
        other = await self.send(app, "/model", OTHER)
        self.assertIn("【fresh】", other)
        with patch.object(app.bots.models(PEER), "_read", side_effect=RuntimeError("catalog failed")):
            with self.assertRaises(RuntimeError):
                await self.send(app, "/model")
        await self.send(app, "/m 2")
        self.assertEqual(self.launches[-1][-1], "other")
        with patch.object(app.sender, "send_text", side_effect=RuntimeError("delivery failed")):
            with self.assertRaises(RuntimeError):
                await self.send(app, "/model")
        self.assertIn("重新发 /model", await self.send(app, "/m 2"))
        self.assertEqual(self.launches[-1][-1], "other")
        await self.send(app, "/m 2", OTHER)
        self.assertEqual(self.launches[-1][-1], "latest")
        self.assertIn("【fresh】", await self.send(app, "/model"))

    async def test_expired_and_invalid_numbers_do_not_launch_or_forward(self):
        for app in self.apps:
            await self.send(app, "/m")
            for value in ("0", "4", "9" * 5000):
                self.assertIn("超出范围", await self.send(app, f"/new {value} skip"))
            with patch.object(mobile, "MENU_TTL", 0):
                self.assertIn("已过期", await self.send(app, "/m 1 skip"))
            self.assertIn("未识别", await self.send(app, "/model bad:--option"))
            app._enqueue_turn.assert_not_awaited()
        self.assertFalse(self.launches)

    async def test_catalog_failure_retains_only_current(self):
        self.cli.side_effect = RuntimeError("private detail")
        for app in self.apps:
            spec = config.resolve("a:custom:xhigh", {})
            app.store.set_active_spec(PEER, spec)
            app.store.peer(PEER)["sessions"][spec.key] = "existing"
            msg = await self.send(app, "/model")
            self.assertIn("1. custom (XHigh) ← 当前", msg)
            self.assertIn("暂不可用", msg)
            self.assertNotRegex(msg, "private|Beta|absent")
            self.assertIn("超出范围", await self.send(app, "/m 2"))

    async def test_menu_effort_matches_launch_even_if_defaults_change(self):
        app = self.apps[0]
        self.assertIn("1. First (Low)", await self.send(app, "/m"))
        self.catalogs["a"][0]["defaultEffort"] = "high"
        await self.send(app, "/model 1")
        self.assertEqual(self.launches[-1][-4:], ("--model", "first", "--effort", "low"))

    async def test_launch_without_model_on_default_only_agent_with_live_options(self):
        self.catalogs["a"] = "capability_unsupported"
        app = self.apps[1]
        app.store.peer(PEER)["sessions"]["default"] = "test"
        msg = await self.send(app, "/m")
        self.assertIn("当前会话：Alpha · other (High)", msg)
        self.assertIn("1. 默认模型 ← 当前", msg)
        await self.send(app, "/new 1")
        self.assertNotIn("--model", self.launches[-1])
        self.assertNotIn("--effort", self.launches[-1])

    async def test_agent_limit_and_bad_response(self):
        self.agents += [{"id": f"more-{n}"} for n in range(40)]
        self.catalogs["b"] = {"unexpected": "private detail"}
        app = self.apps[1]
        msg = await self.send(app, "/m")
        numbers = re.findall(r"^(\d+)\.", msg, re.M)
        self.assertEqual(numbers, [str(n) for n in range(1, mobile.MAX_CHOICES + 1)])
        self.assertIn("仅列精选", msg)
        self.assertIn("暂不可用", msg)
        self.assertNotIn("private detail", msg)
        self.assertLess(len(msg), MAX_TEXT)
        self.assertEqual(self.cli.await_count, mobile.MAX_CHOICES + 1)

    async def test_default_only_agent_and_timeout(self):
        self.catalogs.update(a=TimeoutError(), b="capability_unsupported")
        for app in self.apps:
            msg = await self.send(app, "/model")
            self.assertIn("暂不可用", msg)
            self.assertIn("【Beta】\n2. 默认模型", msg)
            await self.send(app, "/m 2")
            self.assertNotIn("--model", self.launches[-1])
            self.assertEqual(app.store.get_active_spec(PEER).agent, "b")

    async def test_slow_agent_cancelled_without_losing_fast_results(self):
        cancelled = asyncio.Event()

        async def slow(*args, **kwargs):
            if args[:4] == ("agent", "models", "--agent", "b"):
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()
            return await self.query(*args, **kwargs)

        self.cli.side_effect = slow
        with patch.object(mobile, "CATALOG_TIMEOUT", 0.05):
            msg = await self.send(self.apps[0], "/model")
        self.assertTrue(cancelled.is_set())
        self.assertIn("First", msg)
        self.assertIn("暂不可用", msg)

    async def test_large_catalog_plain_labels_and_shortlist(self):
        self.catalogs["a"] = [{"id": f"old-{n}", "label": "# **Test** `a`" + "x" * 100} for n in range(100)]
        self.catalogs["a"] += [{"id": "default", "isDefault": True}]
        self.agents += [{"id": "a", "name": "**Alpha**\n#"}, None, {"id": "--unsafe"}]
        self.catalogs["b"] += [None, {}, {"id": "--bad"}, {"id": "hidden", "available": False}]
        app = self.apps[1]
        app.store.peer(PEER)["sessions"]["default"] = "test"
        msg = await self.send(app, "/model")
        self.assertIn("1. other (High) ← 当前\n2. default", msg)
        self.assertIn("【Beta】\n5. Fast", msg)
        self.assertNotRegex(msg, "hidden|unsafe|bad")
        self.assertLess(len(msg), MAX_TEXT)
        self.assertIn("仅列精选", msg)
        self.assertIn("/model agent:model[:effort]", msg)

    async def test_empty_installation_never_lists_presets(self):
        self.agents.clear()
        msg = await self.send(self.apps[0], "/model")
        self.assertNotIn("【", msg)
        self.assertIn("未检测到", msg)
        self.assertIn("超出范围", await self.send(self.apps[0], "/m 1"))

    async def test_help_without_session_or_runtime(self):
        for app in self.apps:
            for command in ("/help", "/start"):
                msg = await self.send(app, command)
                for item in ("/model 序号", "/model 名称", "/new", "/compact", "/clear", "/status",
                             "/help", "图片", "文件"):
                    self.assertIn(item, msg)
        self.cli.assert_not_awaited()

    async def test_welcome_bound_dm_only_once_even_after_restart(self):
        app = self.apps[1]
        app.config["welcome_on_first_dm"] = True
        await app.on_qq_message(InboundQQMessage(OTHER, "id", "hi"))
        app.sender.send_text.assert_not_awaited()
        await app.on_qq_message(InboundQQMessage(PEER, "id", "hi"))
        app.store = qq.SessionStore(app.store.path)
        await app.on_qq_message(InboundQQMessage(PEER, "id2", "hi"))
        self.assertEqual(app._enqueue_turn.await_count, 2)
        app.sender.send_text.assert_awaited_once_with(PEER, mobile.WELCOME)
        self.assertNotRegex(mobile.WELCOME, r"[#*`]")
        self.assertLessEqual(len(mobile.WELCOME.splitlines()), 6)

    async def test_welcome_failure_does_not_swallow_first_message(self):
        app = self.apps[1]
        app.config["welcome_on_first_dm"] = True
        app.sender.send_text.side_effect = [RuntimeError(), ["receipt"]]
        for i in range(2):
            await app.on_qq_message(InboundQQMessage(PEER, str(i), "hi"))
        self.assertEqual(app._enqueue_turn.await_count, 2)
        self.assertTrue(app.store.data["welcomed"])
        self.assertEqual(app.sender.send_text.await_count, 2)


class DocumentationTests(unittest.TestCase):
    def test_entry_points_and_desktop_guide(self):
        root = Path(__file__).resolve().parents[1]
        url = "https://github.com/less55093-collab/orca-im-bridge"
        for filename in ("README.md", "README.en.md", "AGENT_SETUP.md"):
            doc = (root / filename).read_text(encoding="utf-8")
            self.assertNotIn("raw.githubusercontent.com", doc)
            if filename.startswith("README"):
                header = "\n".join(doc.splitlines()[:5])
                self.assertIn("AGENT_SETUP.md", header)
                self.assertIn("git clone " + url + ".git", header)
            if filename == "README.en.md":
                for name in ("QQ", "my personal WeChat"):
                    self.assertIn("Connect this Bot to " + name + " using " + url, doc)
            else:
                for name in ("个人微信", "QQ"):
                    self.assertIn("帮我把当前 Bot 接入" + (" " if name == "QQ" else "") + name + "：" + url, doc)
        guide = re.findall(r"```text\n([^`]+)\n```", doc)[-1]
        self.assertIn(len(guide.splitlines()), (5, 6))
        for item in ("/model 2", "/new", "/compact", "/clear", "/status", "/help", "图片", "文件"):
            self.assertIn(item, guide)
