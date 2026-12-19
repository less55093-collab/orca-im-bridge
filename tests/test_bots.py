"""All transports and Orca calls are local doubles. No signed-in runtime needed."""

import asyncio
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from test_qq_bridge import OrcaStub
from test_qqbot import CONFIG, OTHER, PEER

from orca_im_bridge import bots, config, mobile
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.qq.qqbot import InboundQQMessage
from orca_im_bridge.weixin import bridge as wx
from orca_im_bridge.weixin.ilink import ITEM_FILE, ITEM_TEXT, InboundWeixinMessage


class Runtime(OrcaStub):
    def __init__(self, root):
        super().__init__()
        self.rows, self.trees, self.commands, self.rpc = [], [], [], []
        self.root = root
        self.owners = {}
        self.fail = None
        self.truncated = False
        self.add("Alpha", "a")
        self.add("工作 助手", "b")

    def add(self, name, agent):
        uid = f"private-id-{len(self.rows)}"
        path = self.root / uid
        path.mkdir()
        self.rows.append(
            {
                "id": uid,
                "name": name,
                "agent": agent,
                "paused": False,
                "specialty": "secret-text",
                "chats": {"current": {"title": "private-title"}},
            }
        )
        self.trees.append(
            {
                "bot": name,
                "path": str(path),
                "botHome": True,
                "hostId": "local",
                "worktreeId": "folder:" + uid,
                "isArchived": False,
            }
        )

    def seed(self, sid, index=0):
        self.chats[sid] = f"pane-{sid}"
        self.owners[sid] = self.trees[index]["path"]

    async def process(self, home, argv, label, timeout, **kwargs):
        args = argv[1:-1]
        self.commands.append((str(home), args))
        cmd = args[:2]
        if cmd == self.fail:
            raise RuntimeError("private-error")
        if cmd == ("bot", "list"):
            return {"ok": True, "result": {"bots": self.rows}}
        if cmd == ("worktree", "ps"):
            return {"ok": True, "result": {"worktrees": self.trees, "truncated": self.truncated}}
        if cmd == ("bot", "chats"):
            if not any(t["worktreeId"] == "folder:" + args[3] and t["path"] == str(home) for t in self.trees):
                raise AssertionError("wrong home for chats")
            return {
                "ok": True,
                "result": {"chats": [{"id": sid} for sid in self.chats if self.owners[sid] == str(home)]},
            }
        res = await self.cli(*args)
        if cmd == ("agent", "launch"):
            self.owners[res["result"]["outcome"]["sessionId"]] = str(home)
        return res

    async def rpc_call(self, binary, home, method, params, **kwargs):
        self.rpc.append((str(home), method, params))
        return await self.native(method, params, **kwargs)

    def launches(self):
        return [(home, args) for home, args in self.commands if args[:2] == ("agent", "launch")]

    def sent(self):
        return [
            (home, p["envelope"]["sessionId"], p["body"]["blocks"][0]["text"])
            for home, method, p in self.rpc
            if method == "agentSession.send"
        ]


class BotTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.runtime = Runtime(self.root)
        self.apps = []
        for module, channel in ((wx, "weixin"), (qq, "qq")):
            cfg = dict(config.runtime(channel), **CONFIG, account_id="account", owner_user_id=PEER)
            root = self.root / channel
            config.prepare(root)
            cfg.update(
                data_dir=str(root),
                bot_name="Alpha",
                default_agent="a",
                bot_home=self.runtime.trees[0]["path"],
                worktree_id=self.runtime.trees[0]["worktreeId"],
                default_model="codex",
                initial_session_id="legacy",
            )
            self.addCleanup(module.configure, module.SETTINGS)
            module.configure(cfg)
            for key, value in (
                ("run_process", self.runtime.process),
                ("native_call", self.runtime.rpc_call),
                ("TURN_DEBOUNCE_SECONDS", 0.005),
                ("TURN_POLL_SECONDS", 0.001),
            ):
                st = patch.object(module, key, value)
                st.start()
                self.addCleanup(st.stop)
            if module is wx:
                media = patch.object(wx, "MEDIA_DEBOUNCE_SECONDS", 0.01)
                media.start()
                self.addCleanup(media.stop)
            self.apps.append(self.app(module, cfg))

    def app(self, module, cfg):
        if module is wx:
            app = wx.OrcaWeixinBridge(cfg)
            app.wx.owner_user_id = PEER
            app.wx.set_typing = AsyncMock()
            app.sender = app.wx
            app.accept = app.on_weixin_message
        else:
            app = qq.OrcaQQBridge(cfg)
            app.sender = app.qq
            app.accept = app.on_qq_message
        app.sender.send_text = AsyncMock(return_value=["receipt"])
        app.sender.send_file = AsyncMock(return_value="receipt")
        self.addAsyncCleanup(self.cleanup_tasks, app)
        return app

    async def cleanup_tasks(self, app):
        tasks = list(app._turn_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def send(self, app, text, *, peer=PEER, files=(), wait=True):
        types = ("file",) * len(files)
        if hasattr(app, "wx"):
            event = InboundWeixinMessage(peer, peer, "dm", "test", text, list(files), list(types), 0)
        else:
            event = InboundQQMessage(peer, "test", text, files, types)
        await app.accept(event)
        if wait:
            async with config.deadline(2):
                while app._turn_tasks:
                    await asyncio.gather(*list(app._turn_tasks), return_exceptions=True)
                    await asyncio.sleep(0)
        last = app.sender.send_text.await_args
        return last.args[1] if last else ""

    async def test_menu_private_local_authorized_and_no_dispatch(self):
        r = self.runtime
        for label, flags in (
            ("remote", {"on": "remote"}),
            ("denied", {"canUse": False}),
            ("paused", {"paused": True}),
            ("dup", {}),
            ("DUP", {}),
            ("# forgery\n2. Secret", {}),
            ("withoutID", {"id": ""}),
        ):
            r.add(label, "other")
            r.rows[-1].update(flags)
        for label, flags in (
            ("archived", {"isArchived": True}),
            ("project", {"botHome": False}),
            ("remoteHome", {"hostId": "elsewhere"}),
            ("missing", {"path": "/no/home"}),
        ):
            r.add(label, "other")
            r.trees[-1].update(flags)
        r.add("two homes", "other")
        r.trees.append(dict(r.trees[-1], worktreeId="folder:another"))
        a, b = self.apps
        await a.accept(InboundWeixinMessage(PEER, PEER, "group", "test", "/bot", [], [], 0))
        for app in (a, b):
            await self.send(app, "/b", peer=OTHER)
            app.sender.send_text.assert_not_awaited()
        self.assertFalse(r.commands)
        for app in self.apps:
            for text in ("/bot", "/B"):
                msg = await self.send(app, text)
                self.assertIn("1. Alpha ← 当前\n2. 工作 助手", msg)
                self.assertNotRegex(msg, r"3\.|private|secret|remote|denied|dup|#|\*|" + self.root.name)
        self.assertTrue(all(args[-2:] == ("--environment", "local") for _, args in r.commands))
        self.assertFalse(r.rpc)
        self.assertFalse(r.launches())

    async def test_legacy_roundtrip_isolation_actual_envelopes_and_restart(self):
        r = self.runtime
        r.seed("legacy")
        r.seed("handoff")
        for app, mod in zip(self.apps, (wx, qq)):
            old = {
                "active_model": "custom",
                "custom_specs": {"custom": {"agent": "a", "model": "old"}},
                "sessions": {"custom": "legacy", "other": "handoff"},
                "pending_handoff_from": "handoff",
                "delivered_assistant_item_ids": {"legacy": ["seen"]},
            }
            mod.atomic_json_write(app.store.path, {"peers": {PEER: old}, "welcomed": True})
            app = self.app(mod, app.config)
            self.assertEqual(app.store.get_active_spec(PEER).model, "old")
            old = copy.deepcopy(app.store.peer(PEER))
            await self.send(app, "/bot")
            reply = await self.send(app, "/b 2 你好\n第二行")
            self.assertEqual(reply, "answer")
            self.assertIn("工作 助手", app.sender.send_text.await_args_list[-2].args[1])
            self.assertEqual(app.store.get_active_spec(PEER).agent, "b")
            home, launch = r.launches()[-1]
            self.assertEqual(home, r.trees[1]["path"])
            self.assertEqual(launch[2:6], ("--agent", "b", "--worktree", r.trees[1]["worktreeId"]))
            self.assertNotIn("--model", launch)
            self.assertEqual(r.sent()[-1][0], home)
            self.assertTrue(r.sent()[-1][2].endswith("你好\n第二行"))
            self.assertNotRegex(r.sent()[-1][2], "prior context|handoff|/b 2")
            self.assertEqual(app.store.data["peers"][PEER], old)
            self.assertEqual(app.store.get_active_spec(OTHER).key, "codex")
            self.assertIn("工作 助手", await self.send(app, "/status"))
            self.assertIn("刷新", await self.send(app, "/m 1 skip"))
            await self.send(app, "/model")
            self.assertIn((home, ("agent", "installed", "--worktree", r.trees[1]["worktreeId"])), r.commands)
            await self.send(app, "/m b:next:high 第二次")
            self.assertIn("prior context", r.sent()[-1][2])
            self.assertEqual(r.sent()[-1][0], home)
            sid = app.store.peer(PEER)["sessions"]["b:next:high"]
            self.assertNotRegex(app.store.path.read_text(encoding="utf-8"), "secret-text|private-title|你好")
            fresh = self.app(mod, app.config)
            self.assertTrue(fresh.store.data["welcomed"])
            self.assertEqual(fresh.store.get_active_spec(PEER).model, "next")
            self.assertEqual((await fresh._dispatch_ipc("status", {}))["session_id"], sid)
            if mod is wx:
                async with fresh.bots.scope(PEER):
                    await fresh._seed_sessions(PEER)
                self.assertNotIn("legacy", fresh.store.peer(PEER)["sessions"].values())
            self.assertIn("请先发", await self.send(fresh, "/b 1 stale"))
            count = len(r.launches())
            await self.send(fresh, "/bot Alpha")
            self.assertEqual(fresh.store.get_active_spec(PEER).model, "old")
            self.assertEqual(fresh.store.peer(PEER)["sessions"]["custom"], "legacy")
            self.assertEqual(fresh.store.peer(PEER)["delivered_assistant_item_ids"]["legacy"], ["seen"])
            await self.send(fresh, '/bot "工作 助手" 接着聊')
            self.assertEqual(len(r.launches()), count)
            self.assertEqual(r.sent()[-1][:2], (home, r.chats[sid]))
            self.assertNotIn("prior context", r.sent()[-1][2])
            if mod is wx:
                self.assertTrue(self.apps[1].store.original(PEER))

    async def test_spaces_numeric_chinese_aliases_and_ambiguous_prefix(self):
        r = self.runtime
        for name in ("写作", "23", "Dev", "Dev Ops"):
            r.add(name, "helper")
        for app in self.apps:
            for text, name, prompt in (
                ("/bot 工作 助手 给我建议", "工作 助手", "给我建议"),
                ("/b 写作 你好", "写作", "你好"),
                ("/bot “23” 2", "23", "2"),
                ('/bot "dev ops" /clear', "Dev Ops", "/clear"),
            ):
                self.assertEqual(await self.send(app, text), "answer")
                self.assertIn(name, app.sender.send_text.await_args_list[-2].args[1])
                self.assertTrue(r.sent()[-1][2].endswith("\n" + prompt))
            count = len(r.sent())
            for text in (
                '/bot "Dev Ops',
                "/bot Dev Ops secret",
                "/bot Dev  Ops secret",
                "/bot Nope secret",
                "/b 0 hidden",
            ):
                await self.send(app, text)
                self.assertEqual(len(r.sent()), count)
            await self.send(app, "2")
            self.assertEqual(len(r.sent()), count + 1)
            self.assertTrue(r.sent()[-1][2].endswith("\n2"))

    async def test_numbers_pin_delivered_id_and_expire(self):
        r = self.runtime
        app = self.apps[1]
        await self.send(app, "/b")
        r.add("Bravo", "c")
        # A failed lookup doesn't put a different menu on the phone.
        r.fail = ("bot", "list")
        self.assertIn("无法确认", await self.send(app, "/bot"))
        r.fail = None
        await self.send(app, "/b 2 correct")
        self.assertEqual(r.sent()[-1][0], r.trees[1]["path"])
        with (
            patch.object(app.sender, "send_text", side_effect=RuntimeError("private-error")),
            self.assertRaises(RuntimeError),
        ):
            await app.bots.handle(InboundQQMessage(PEER, "id", "/bot"), app._send_notice)
        # Once send was invoked its failure cannot prove nothing was visible.
        self.assertIn("请先发", await self.send(app, "/b 2 uncertain"))
        self.assertEqual(len(r.sent()), 1)
        self.assertIn("3. 工作 助手", await self.send(app, "/bot"))
        self.assertIn("请先发", await self.send(self.apps[0], "/b 2"))
        r.rows[1]["id"] = "replacement"
        for text in ("/bot 工作 助手 secret", "/b 3 secret", "/b 0", "/b " + "2" * 5000):
            await self.send(app, text)
        with patch.object(bots, "MENU_TTL", 0):
            self.assertIn("请先发", await self.send(app, "/bot 1"))
        self.assertEqual(len(r.sent()), 1)
        self.assertEqual(len(r.launches()), 1)
        await self.send(app, "do not fall back")
        self.assertEqual(len(r.sent()), 1)

    async def test_failed_switch_no_fallback_or_prompt_leak(self):
        r = self.runtime
        for app in self.apps:
            await self.send(app, "legacy")
            before = copy.deepcopy(app.store.data)
            count = len(r.sent())
            r.truncated = True
            self.assertIn("无法确认", await self.send(app, "/bot"))
            r.truncated = False
            for cmd in (("bot", "list"), ("worktree", "ps"), ("agent", "launch"), ("bot", "chats")):
                r.fail = cmd
                msg = await self.send(app, "/bot 工作 助手 hidden")
                self.assertNotRegex(msg, "private|hidden")
                self.assertEqual(app.store.data, before)
            r.fail = None
            with patch.object(app.store, "save", side_effect=OSError("private-error")):
                self.assertIn("保留", await self.send(app, "/b 工作 助手 hidden"))
            self.assertEqual(app.store.data, before)
            self.assertEqual(len(r.sent()), count)
            self.assertTrue(app.store.original(PEER))
            self.assertTrue(json.loads(app.store.path.read_bytes()) == before)

    async def test_debounce_files_and_running_turn_never_move(self):
        r = self.runtime
        for app in self.apps:
            entered, release = asyncio.Event(), asyncio.Event()

            async def wait(turn, entered=entered, release=release):
                entered.set()
                await release.wait()
                return "success", ["ok"]

            with patch.object(app, "_wait_for_turn_reply", wait):
                await self.send(app, "private", files=("sensitive.png",), wait=False)
                self.assertIn("正在处理", await self.send(app, "/bot 工作 助手 nope", wait=False))
                await asyncio.wait_for(entered.wait(), 1)
                self.assertIn("正在处理", await self.send(app, "/bot 工作 助手 nope", wait=False))
                release.set()
                await asyncio.gather(*list(app._turn_tasks))
            self.assertEqual(r.sent()[-1][0], r.trees[0]["path"])
            self.assertIn("sensitive.png", r.sent()[-1][2])
            self.assertIn("未转发", await self.send(app, "/b 工作 助手", files=("file",)))
            await self.send(app, "/b 工作 助手 fresh")
            self.assertEqual(r.sent()[-1][0], r.trees[1]["path"])
            self.assertNotRegex(r.sent()[-1][2], "sensitive|private|nope|prior context")

    async def test_barrier_for_pending_slash_concurrent_switch_and_ipc(self):
        for app in self.apps:
            await self.send(app, "/new", wait=False)
            self.assertIn("正在处理", await self.send(app, "/b 工作 助手", wait=False))
            await asyncio.gather(*list(app._turn_tasks))
            await asyncio.sleep(0)
            self.assertTrue(app.store.original(PEER))
            entered, release = asyncio.Event(), asyncio.Event()
            create = app._create_session

            async def slow(spec, entered=entered, release=release, create=create):
                entered.set()
                await release.wait()
                return await create(spec)

            with patch.object(app, "_create_session", slow):
                task = asyncio.create_task(self.send(app, "/bot 工作 助手"))
                await asyncio.wait_for(entered.wait(), 1)
                for msg in ("/clear", "/bot Alpha", "sensitive"):
                    self.assertIn("未发送", await self.send(app, msg))
                self.assertFalse((await app._dispatch_ipc("clear", {}))["ok"])
                release.set()
                await task
            self.assertFalse(self.runtime.sent())
            self.assertEqual(app.store.get_active_spec(PEER).agent, "b")

    async def test_controls_after_switch_and_inactive_watcher(self):
        r = self.runtime
        for app in self.apps:
            await self.send(app, "old")
            await self.send(app, "/b 工作 助手")
            home = r.trees[1]["path"]
            r.rpc.clear()
            status = await app._dispatch_ipc("status", {})
            self.assertEqual(status["bot_name"], "工作 助手")
            switched = await app._dispatch_ipc("switch_model", {"model": "default", "force_new": True})
            self.assertTrue(switched["ok"])
            self.assertEqual(r.launches()[-1][0], home)
            self.assertEqual(r.launches()[-1][1][3], "b")
            await self.send(app, "/compact")
            self.assertTrue((await app._dispatch_ipc("clear", {}))["ok"])
            commands = [p["command"] for _, method, p in r.rpc if method.endswith("conversationCommand")]
            self.assertEqual(commands, ["compact", "clear"])
            if hasattr(app, "qq"):
                await app._check_watcher_peer(PEER, app.store.data["peers"][PEER])
            else:
                app._running = True
                with patch.object(wx, "WATCHER_POLL_SECONDS", 0.001):
                    watcher = asyncio.create_task(app._async_session_watcher())
                    await asyncio.sleep(0.03)
                    app._running = False
                    await asyncio.wait_for(watcher, 1)
            self.assertEqual({h for h, _, _ in r.rpc}, {home})

    async def test_cache_and_unavailable_controls(self):
        app = self.apps[0]
        scope = ("account", PEER)
        app.wx._quotes.put(scope, "1", "private")
        await self.send(app, "/bot 工作 助手")
        self.assertIsNone(app.wx._quotes.get(scope, "1"))
        self.runtime.rows[1]["paused"] = True
        self.runtime.rpc.clear()
        await self.send(app, "private")
        await self.send(app, "/clear")
        self.assertFalse((await app._dispatch_ipc("compact", {}))["ok"])
        self.assertFalse(self.runtime.rpc)
        await self.send(app, "/bot Alpha back")
        self.assertEqual(self.runtime.sent()[-1][0], self.runtime.trees[0]["path"])

    async def test_channel_concurrency_does_not_share_cwd_or_target(self):
        a, b = self.apps
        await self.send(a, "/b 工作 助手")
        await asyncio.gather(self.send(a, "WX only"), self.send(b, "QQ only"))
        sent = self.runtime.sent()
        self.assertEqual(len(sent), 2)
        for home, _, prompt in sent:
            wx_turn = "WX only" in prompt
            self.assertNotEqual(wx_turn, "QQ only" in prompt)
            self.assertEqual(home, self.runtime.trees[int(wx_turn)]["path"])
        self.assertIsNone(bots.current.get())

    async def test_unknown_receipt_requires_reconfirmation_across_restart(self):
        for app, mod in zip(self.apps, (wx, qq)):
            with patch.object(app.sender, "send_text", side_effect=[TimeoutError("secret"), ["error"]]):
                await self.send(app, "/b 工作 助手 do not forward")
            fresh = self.app(mod, app.config)
            count = len(self.runtime.sent())
            self.assertIn("/bot", await self.send(fresh, "private"))
            self.assertEqual(len(self.runtime.sent()), count)
            self.assertIn("工作 助手 ← 当前", await self.send(fresh, "/bot"))
            self.assertEqual(await self.send(fresh, "safe"), "answer")
            self.assertNotRegex(self.runtime.sent()[-1][2], "private|do not forward")

    async def test_weixin_inline_quote_and_referenced_file_cannot_cross_switch(self):
        app = self.apps[0]
        await self.send(app, "/b 工作 助手")
        for client in (app.wx, self.app(wx, app.config).wx):
            client._download_item_media = AsyncMock(return_value=("old-file", "image"))
            client.on_message = AsyncMock()
            raw = {"type": ITEM_TEXT, "text_item": {"text": "old-body"}, "msg_id": "1"}
            for mid, ref in enumerate((raw, {"type": ITEM_FILE}), 2):
                item = {
                    "type": ITEM_TEXT,
                    "text_item": {"text": "new text"},
                    "ref_msg": {"message_item": ref, "title": "old-title", "svr_id": "1"},
                }
                await client._process_message(
                    {"from_user_id": PEER, "message_id": str(mid), "item_list": [item]}
                )
                msg = client.on_message.await_args.args[0]
                self.assertIn("new text", msg.text)
                self.assertNotIn("old-", msg.text)
                self.assertFalse(msg.media_paths)
            client._download_item_media.assert_not_awaited()
            item["ref_msg"] = {"svr_id": "2"}
            item["text_item"] = {"text": "another"}
            await client._process_message({"from_user_id": PEER, "message_id": "4", "item_list": [item]})
            self.assertIn("原文：new text", client.on_message.await_args.args[0].text)

    async def test_wrong_session_owner_never_reused_or_read_for_handoff(self):
        r = self.runtime
        r.seed("foreign")
        for app in self.apps:
            await self.send(app, "/bot 工作 助手")
            peer = app.store.peer(PEER)
            peer["pending_handoff_from"] = "foreign"
            await self.send(app, "new")
            self.assertNotIn("prior context", r.sent()[-1][2])
            peer["sessions"]["default"] = "foreign"
            count = len(r.sent())
            await self.send(app, "private")
            self.assertFalse((await app._dispatch_ipc("clear", {}))["ok"])
            self.assertEqual(len(r.sent()), count)
            self.assertFalse(
                any(
                    "orca_session_id:foreign" in args and args[:2] == ("agent", "read")
                    for _, args in r.commands
                )
            )

    async def test_invalid_state_does_not_reset_to_original(self):
        for app, mod in zip(self.apps, (wx, qq)):
            config.atomic(app.store.path, b"{")
            with self.assertRaises(ValueError):
                self.app(mod, app.config)

    async def test_replacement_during_launch_does_not_commit(self):
        app = self.apps[1]
        create = app._create_session

        async def racing(spec):
            sid = await create(spec)
            self.runtime.rows[1]["id"] = "replacement"
            return sid

        with patch.object(app, "_create_session", racing):
            self.assertIn("保留", await self.send(app, "/bot 工作 助手 private"))
        self.assertTrue(app.store.original(PEER))
        self.assertFalse(self.runtime.sent())

    async def test_bot_rename_preserves_id_but_invalidates_number(self):
        app = self.apps[1]
        await self.send(app, "/bot")
        await self.send(app, "/b 2")
        self.runtime.rows[1]["name"] = self.runtime.trees[1]["bot"] = "改名后"
        self.assertIn("变化", await self.send(app, "/b 2 stale"))
        self.assertIn("改名后 ← 当前", await self.send(app, "/b"))
        self.assertEqual(await self.send(app, "hello"), "answer")
        self.assertEqual(len(self.runtime.launches()), 1)
        self.assertEqual(len(self.runtime.sent()), 1)

    async def test_inflight_ipc_blocks_switch_until_delivery(self):
        app = self.apps[0]
        entered, release = asyncio.Event(), asyncio.Event()

        async def delayed(peer, command, instructions):
            entered.set()
            await release.wait()
            return {"ok": True, "bot": bots.current.get().id}

        with patch.object(app, "_run_context_command", delayed):
            task = asyncio.create_task(app._dispatch_ipc("clear", {}))
            await asyncio.wait_for(entered.wait(), 1)
            self.assertIn("正在处理", await self.send(app, "/b 工作 助手"))
            release.set()
            self.assertEqual((await task)["bot"], self.runtime.rows[0]["id"])
        self.assertIn("已切换", await self.send(app, "/b 工作 助手"))

    def test_guides_and_help(self):
        for text in (
            mobile.HELP,
            mobile.WELCOME,
            *(Path(p).read_text(encoding="utf-8") for p in ("README.md", "README.en.md", "AGENT_SETUP.md")),
        ):
            self.assertIn("/bot", text)
            self.assertIn("/b ", text)
