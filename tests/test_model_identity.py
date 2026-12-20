"""Offline regressions for the agent that actually receives a numbered prompt."""

import asyncio
import re
import unittest
from unittest.mock import patch

import test_bot_receipts as receipts
import test_bot_routing as routing
from test_qqbot import PEER

from orca_im_bridge import bots, config
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.weixin import bridge as wx


class IdentityTests(unittest.IsolatedAsyncioTestCase):
    app = routing.RoutingTests.app
    send = routing.RoutingTests.send
    cleanup_tasks = routing.RoutingTests.cleanup_tasks
    drain = routing.RoutingTests.drain
    gateway = routing.RoutingTests.gateway
    writes = routing.RoutingTests.writes
    park = receipts.ReceiptTests.park

    def setUp(self):
        routing.RoutingTests.setUp(self)
        r = self.runtime
        self.launched = {}
        # Panes now reported under another Bot: a real crossed wire, unlike a
        # model the owner switched on the desktop.
        self.foreign = set()
        self.history = {}
        invoke, native = r.cli, r.native

        async def cli(*args, **kwargs):
            result = await invoke(*args, **kwargs)
            op = args[:2]
            data = result.get("result", {})
            if op == ("agent", "installed"):
                data["agents"] = [{"id": a, "name": a} for a in ("gemini", "codex")]
            elif op == ("agent", "models"):
                data["models"] = [{"id": args[3] + "-demo", "isDefault": True}]
            elif op == ("agent", "launch"):
                pane = r.chats[data["outcome"]["sessionId"]]
                agent = args[args.index("--agent") + 1]
                model = args[args.index("--model") + 1] if "--model" in args else agent + "-demo"
                self.launched[pane] = agent, model
            elif op == ("agent", "show"):
                pane = r.chats[data["orcaSessionId"]]
                data["places"][0]["agent"] = self.launched[pane][0]
            elif op == ("agent", "read"):
                sid = args[2].split(":", 1)[1]
                data["orcaSessionId"] = sid
                data["entries"] = [
                    {"kind": "message", "role": "user", "text": prompt}
                    for prompt in self.history.get(r.chats[sid], [])
                ]
            return result

        async def rpc(method, params, **kwargs):
            result = await native(method, params, **kwargs)
            if method == "agentSession.options":
                result["current"] = {"model": self.launched[params["sessionId"]][1]}
                if params["sessionId"] in self.foreign:
                    result["botId"] = "someone-else"
            elif method == "agentSession.send":
                pane = params["envelope"]["sessionId"]
                text = params["body"]["blocks"][0]["text"]
                self.history.setdefault(pane, []).append(text.splitlines()[-1])
            return result

        r.cli, r.native = cli, rpc

    def assert_drift_notice(self, app, live):
        notices = [c.args[1] for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]]
        self.assertTrue(notices, "no drift notice")
        self.assertIn(live, notices[-1])

    def reset_trace(self):
        self.runtime.commands.clear()
        self.runtime.rpc.clear()

    def no_dispatch(self):
        self.assertFalse(self.writes())
        self.assertFalse(
            any(
                args[:2] in {("agent", "launch"), ("agent", "read"), ("chat", "rename")}
                for _, args in self.runtime.commands
            )
        )

    def assert_target(self, agent, text):
        home, pane, prompt = self.runtime.sent()[-1]
        self.assertEqual(home, self.runtime.trees[1]["path"])
        self.assertEqual(self.launched[pane], (agent, agent + "-demo"))
        self.assertTrue(prompt.endswith("\n" + text))
        return prompt

    async def stale_default(self, app, module, *, desktop=False, restart=False):
        r = self.runtime
        r.rows[1]["agent"] = "gemini"
        await self.send(app, "/b 工作 助手")
        r.rows[1]["agent"] = "codex"
        app = self.app(module, app.config)
        self.assertIn("2. codex-demo", await self.send(app, "/model"))
        if desktop:
            response = await app._dispatch_ipc("switch_model", {"model": "default", "force_new": True})
            self.assertTrue(response["ok"])
        else:
            await self.send(app, "/new default")
        self.assertEqual(await self.send(app, "codex-history-only"), "answer")
        self.assert_target("codex", "codex-history-only")
        if restart:
            app = self.app(module, app.config)
        return app

    async def check_rejected_then_refresh(self, app):
        original = app.store.peer(PEER)["sessions"].copy()
        self.reset_trace()
        async with self.gateway(app) as (submit, flush):
            for cmd in ("/m 2 private", "/model ２ private", "/new 2 private", "/models 2", "/reset 2"):
                submit(cmd)
                await flush()
                self.assertIn("/model", app.sender.send_text.await_args.args[1])
                self.no_dispatch()
                self.assertEqual(app.store.peer(PEER)["sessions"], original)
            self.assertFalse(any(args[:2] == ("agent", "installed") for _, args in self.runtime.commands))
            submit("/model")
            await flush()
            menu = app.sender.send_text.await_args.args[1]
            self.assertIn("1. codex-demo", menu)
            self.assertIn("2. gemini-demo", menu)
            submit("/model 1 verified")
            await flush()
            self.assert_target("codex", "verified")
            submit("/m 2 intentional")
            await flush()
            body = self.assert_target("gemini", "intentional")
            self.assertIn("codex-history-only", body)
            self.assertNotIn("private", body)
            self.assertEqual(len(self.runtime.sent()), 2)

    async def test_phone_rebuild_cannot_reorder_old_number(self):
        for app, module in zip(self.apps, (wx, qq)):
            await self.check_rejected_then_refresh(await self.stale_default(app, module))

    async def test_ipc_rebuild_cannot_reenable_unseen_number(self):
        for app, module in zip(self.apps, (wx, qq)):
            app = await self.stale_default(app, module, desktop=True)
            # A second desktop command can already have built a fresh menu adapter.
            self.assertTrue((await app._dispatch_ipc("switch_model", {"model": "default"}))["ok"])
            await self.check_rejected_then_refresh(app)

    async def test_restart_after_rebuild_requires_new_receipt(self):
        for app, module in zip(self.apps, (wx, qq)):
            await self.check_rejected_then_refresh(await self.stale_default(app, module, restart=True))

    async def test_live_agent_drift_without_rebuilding_default(self):
        for app in self.apps:
            self.runtime.rows[1]["agent"] = "gemini"
            await self.send(app, "/b 工作 助手")
            self.assertIn("2. codex-demo", await self.send(app, "/model"))
            self.runtime.rows[1]["agent"] = "codex"
            self.reset_trace()
            self.assertIn("/model", await self.send(app, "/new 2 stale"))
            self.no_dispatch()
            self.assertIn("2. codex-demo", await self.send(app, "/model"))
            self.assertEqual(await self.send(app, "/new 2 hello"), "answer")
            self.assert_target("codex", "hello")

    async def test_numbered_first_prompt_pins_the_selected_model_during_debounce(self):
        for app, module in zip(self.apps, (wx, qq)):
            self.runtime.rows[1]["agent"] = "gemini"
            await self.send(app, "/bot 工作 助手")
            self.assertIn("2. codex-demo", await self.send(app, "/model"))
            self.reset_trace()
            with patch.object(module, "TURN_DEBOUNCE_SECONDS", 0.1):
                await self.send(app, "/m 2 first", wait=False)
                async with config.deadline(1):
                    while not app._debounce_batches.get(PEER):
                        await asyncio.sleep(0.001)
                self.assertFalse((await app._dispatch_ipc("switch_model", {"model": "gemini"}))["ok"])
                await self.send(app, "/new default")
            self.assertEqual(len(self.runtime.launches()), 1)
            self.assertEqual(len(self.runtime.sent()), 1)
            self.assert_target("codex", "first")

    async def test_paused_raw_name_conflicts_with_escape_but_number_remains_usable(self):
        r = self.runtime
        arrow, literal = "记录←助手", r"记录\u2190助手"
        r.add(arrow, "gemini")
        r.add(literal, "codex")
        r.rows[-1]["paused"] = True
        for app in self.apps:
            self.reset_trace()
            for arg in (literal, f'"{literal}"', f"“{literal}”"):
                self.assertIn("序号", await self.send(app, f"/bot {arg} secret"))
                self.no_dispatch()
                self.assertTrue(app.store.original(PEER))
            menu = await self.send(app, "/bot")
            number = re.search(r"(?m)^(\d+)\. " + re.escape(literal) + "$", menu)[1]
            self.assertEqual(await self.send(app, f"/b {number} by-number"), "answer")
            self.assertEqual(r.sent()[-1][0], r.trees[-2]["path"])
            self.assertEqual(await self.send(app, f"/bot {arrow} by-name"), "answer")
            self.assertEqual(r.sent()[-1][0], r.trees[-2]["path"])
            self.assertNotIn("secret", str(r.sent()))

    async def test_pending_hint_repairs_original_model_not_the_current_one(self):
        for app, module in zip(self.apps, (wx, qq)):
            saved = await self.park(app, module)
            app = self.app(module, app.config)
            await self.send(app, "/m newagent:other")
            self.reset_trace()
            self.assertIn("/new codex", await self.send(app, "/bot 工作 助手"))
            self.no_dispatch()
            await self.send(app, "/new")
            self.assertIn("/new codex", await self.send(app, "/bot 工作 助手"))
            await self.send(app, "/new codex")
            self.assertEqual(await self.send(app, "/bot 工作 助手 recovered"), "answer")
            self.assertEqual(len(self.runtime.page(saved["native"])["queuedMessages"]), 1)
            self.assertEqual([m for _, m, _ in self.writes()], ["agentSession.send"])

    async def test_paused_original_requires_restoration_and_ownership_verification(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            await self.send(app, "/b 工作 助手")
            saved = await self.park(app, module)
            r.rows[1]["paused"] = True
            app = self.app(module, app.config)
            self.reset_trace()
            for cmd in ("/bot Alpha", "/new"):
                notice = await self.send(app, cmd)
                self.assertIn("恢复原 Bot", notice)
                self.assertNotIn("/new", notice)
            r.page(saved["native"])["queuedMessages"].clear()
            r.push(saved["native"], saved["prompt"])
            app = self.app(module, app.config)
            self.assertIn("恢复原 Bot", await self.send(app, "/bot Alpha"))
            self.assertFalse(r.rpc)
            r.rows[1]["paused"] = False
            logical = next(iter(app.store.peer(PEER)["pending_operations"]))
            r.owners[logical] = r.trees[0]["path"]
            self.assertIn("恢复原 Bot", await self.send(app, "/bot Alpha"))
            self.no_dispatch()
            self.assertTrue(app.store.peer(PEER)["pending_operations"])
            r.owners[logical] = r.trees[1]["path"]
            # Missing roster membership alone is inconclusive. Recovery
            # must respect the same backoff as phone and watcher probes.
            self.assertEqual(await self.send(app, "/bot Alpha too-soon"), bots.RETRY)
            self.assertFalse(r.rpc)
            with patch.object(bots, "time", wraps=bots.time) as clock:
                clock.monotonic.return_value = app.bots.retry[PEER][1]
                self.assertEqual(await self.send(app, "/bot Alpha recovered"), "answer")
            self.assertEqual(r.sent()[-1][0], r.trees[0]["path"])
            self.assertEqual([m for _, m, _ in self.writes()], ["agentSession.send"])

    async def test_agent_only_choice_cannot_be_rewritten_to_live_default(self):
        r = self.runtime
        cli = r.cli

        async def only_default(*args, **kwargs):
            if args[:4] == ("agent", "models", "--agent", "gemini"):
                return {"ok": False, "error": {"code": "capability_unsupported"}}
            return await cli(*args, **kwargs)

        with patch.object(r, "cli", only_default):
            for app, module in zip(self.apps, (wx, qq)):
                r.rows[1]["agent"] = "gemini"
                await self.send(app, "/b 工作 助手")
                r.rows[1]["agent"] = "codex"
                app = self.app(module, app.config)
                self.assertIn("1. 默认模型", await self.send(app, "/model"))
                self.assertEqual(await self.send(app, "/new 1 explicit"), "answer")
                self.assert_target("gemini", "explicit")
                self.assertNotIn("--model", r.launches()[-1][1])
                saved = await self.park(app, module)
                app = self.app(module, app.config)
                await self.send(app, "/m codex")
                self.assertIn("/new gemini:", await self.send(app, "/b Alpha"))
                await self.send(app, "/new gemini:")
                self.assertEqual(await self.send(app, "/b Alpha recovered"), "answer")
                self.assertEqual(len(r.page(saved["native"])["queuedMessages"]), 1)

    async def test_numbered_prompt_follows_agent_switched_on_desktop(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            r.rows[1]["agent"] = "gemini"
            await self.send(app, "/bot 工作 助手")
            await self.send(app, "history")
            self.assertIn("2. codex-demo", await self.send(app, "/model"))
            self.reset_trace()
            with patch.object(module, "TURN_DEBOUNCE_SECONDS", 0.1):
                await self.send(app, "/model 2 secret", wait=False)
                async with config.deadline(1):
                    while not app._debounce_batches.get(PEER):
                        await asyncio.sleep(0.001)
                pane = r.chats[app.store.peer(PEER)["sessions"]["codex:codex-demo"]]
                self.assertEqual(self.launched[pane], ("codex", "codex-demo"))
                self.launched[pane] = ("gemini", "gemini-demo")
                await self.drain(app)
            self.assertTrue(r.sent()[-1][2].endswith("secret"))
            self.assert_drift_notice(app, "gemini-demo")
            self.reset_trace()
            self.assertEqual(await self.send(app, "/m 2 next"), "answer")
            self.assertEqual(r.sent()[-1][1], pane)
            self.assertFalse(app.store.peer(PEER).get("model_paused"))

    async def test_reused_default_detects_changed_or_missing_live_model(self):
        r = self.runtime
        native = r.native
        for app in self.apps:
            r.rows[1]["agent"] = "gemini"
            await self.send(app, "/bot 工作 助手")
            self.assertIn("1. gemini-demo", await self.send(app, "/model"))
            pane = r.chats[app.store.peer(PEER)["sessions"]["default"]]
            self.launched[pane] = ("gemini", "different-model")
            self.assertEqual(await self.send(app, "/m 1 switched-on-desktop"), "answer")
            self.assert_drift_notice(app, "different-model")
            self.launched[pane] = ("gemini", "gemini-demo")
            # Missing or unreadable live options still wait for a recheck.
            for changed in ({}, None):
                self.assertIn("1. gemini-demo", await self.send(app, "/model"))
                self.reset_trace()

                async def drift(method, params, changed=changed, **kwargs):
                    if method == "agentSession.options":
                        if changed is None:
                            raise TimeoutError
                        return {"current": changed}
                    return await native(method, params, **kwargs)

                with patch.object(r, "native", drift):
                    self.assertIn("/model", await self.send(app, "/m 1"))
                    self.assertIn("/model", await self.send(app, "/m 1 never"))
                self.assertIn("/model", await self.send(app, "/m 1 still-blocked"))
                self.no_dispatch()
            await self.send(app, "/model")
            self.assertEqual(await self.send(app, "/m 1 okay"), "answer")
            self.assert_target("gemini", "okay")

    async def test_drift_notice_once_and_never_masks_a_crossed_wire(self):
        r = self.runtime
        for app in self.apps:
            r.rows[1]["agent"] = "gemini"
            await self.send(app, "/bot 工作 助手")
            await self.send(app, "seed")
            pane = r.chats[app.store.peer(PEER)["sessions"]["default"]]
            self.launched[pane] = ("gemini", "switched")
            for text in ("one", "two"):
                self.assertEqual(await self.send(app, text), "answer")
            notices = [c.args[1] for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]]
            self.assertEqual(len(notices), 1)
            # A model switch together with another Bot's echo is still a hard stop.
            native = r.native

            async def foreign(method, params, **kwargs):
                result = await native(method, params, **kwargs)
                if method == "agentSession.options":
                    result.update(agent="codex")
                    result["current"]["botId"] = "someone-else"
                return result

            self.reset_trace()
            with patch.object(r, "native", foreign):
                self.assertEqual(await self.send(app, "blocked"), bots.PAUSED)
            self.no_dispatch()

    async def drifted_default(self, app):
        r = self.runtime
        r.rows[1]["agent"] = "gemini"
        await self.send(app, "/bot 工作 助手")
        await self.send(app, "seed")
        pane = r.chats[app.store.peer(PEER)["sessions"]["default"]]
        # The desktop switched this gemini chat to another agent entirely.
        self.launched[pane] = ("codex", "codex-demo")
        self.reset_trace()
        return pane

    async def test_agent_switch_with_unreadable_options_waits_for_recheck(self):
        r = self.runtime
        for app in self.apps:
            await self.drifted_default(app)
            native = r.native
            for reply in ({}, {"current": None}, {"current": "bad"}, {"current": {}}):
                async def options(method, params, reply=reply, **kwargs):
                    if method == "agentSession.options":
                        return reply
                    return await native(method, params, **kwargs)

                with patch.object(r, "native", options):
                    self.assertIn("自动复查", await self.send(app, "unproven"))
                self.assertFalse(app.store.peer(PEER).get("model_paused"))
                app.bots.retry.clear()
            self.no_dispatch()
            self.assertFalse([c for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]])

    async def test_agent_switch_never_skips_the_preset_check(self):
        for app in self.apps:
            await self.drifted_default(app)
            state = app.store.peer(PEER)
            state["model_bindings"]["default"]["request"] = ["gemini", "other-preset", None]
            app.store.save()
            self.assertEqual(await self.send(app, "blocked"), bots.PAUSED)
            self.no_dispatch()

    async def test_drift_notice_is_sanitized_and_renewed_after_switching_back(self):
        r = self.runtime
        for app in self.apps:
            pane = await self.drifted_default(app)
            native = r.native

            async def forged(method, params, **kwargs):
                result = await native(method, params, **kwargs)
                if method == "agentSession.options":
                    result["agent"] = "codex\nFAKE"
                    result["current"]["effort"] = "high\nFAKE_LINE"
                return result

            with patch.object(r, "native", forged):
                self.assertIn("自动复查", await self.send(app, "bad-effort"))
            app.bots.retry.clear()
            self.assertEqual(await self.send(app, "first"), "answer")
            notices = [c.args[1] for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]]
            self.assertEqual(len(notices), 1)
            self.assertNotIn("FAKE", notices[0])
            self.assertNotIn("\n", notices[0].split("已换成", 1)[1].split("，", 1)[0])
            self.launched[pane] = ("gemini", "gemini-demo")
            self.assertEqual(await self.send(app, "back"), "answer")
            self.launched[pane] = ("codex", "codex-demo")
            self.assertEqual(await self.send(app, "again"), "answer")
            notices = [c.args[1] for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]]
            self.assertEqual(len(notices), 2)

    async def test_no_drift_notice_when_the_switch_is_rolled_back(self):
        r = self.runtime
        for app in self.apps:
            r.rows[1]["agent"] = "gemini"
            await self.send(app, "/bot 工作 助手")
            await self.send(app, "/m codex:codex-demo warm")
            pane = r.sent()[-1][1]
            await self.send(app, "/m default")
            self.launched[pane] = ("codex", "codex-other")
            with patch.object(app.store, "save", side_effect=OSError("disk full")):
                await self.send(app, "/m codex:codex-demo not-saved")
            self.assertFalse([c for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]])

    async def test_resolved_model_alias_is_not_a_conflict(self):
        r = self.runtime
        cli, native = r.cli, r.native

        async def catalog(*args, **kwargs):
            result = await cli(*args, **kwargs)
            if args[:4] == ("agent", "models", "--agent", "codex"):
                result["result"]["models"][0]["resolvedModel"] = "codex-fixed"
            return result

        async def options(method, params, **kwargs):
            result = await native(method, params, **kwargs)
            if method == "agentSession.options" and result["current"]["model"] == "codex-demo":
                result["current"]["model"] = "codex-fixed"
            return result

        with patch.object(r, "cli", catalog), patch.object(r, "native", options):
            for app in self.apps:
                r.rows[1]["agent"] = "gemini"
                await self.send(app, "/bot 工作 助手")
                self.assertIn("2. codex-demo", await self.send(app, "/model"))
                self.assertEqual(await self.send(app, "/m 2 verified"), "answer")
                self.assert_target("codex", "verified")

    async def test_live_model_changed_after_launch_forwards_with_notice(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            r.rows[1]["agent"] = "gemini"
            await self.send(app, "/bot 工作 助手")
            await self.send(app, "private-history")
            self.assertIn("2. codex-demo", await self.send(app, "/model"))
            self.reset_trace()
            with patch.object(module, "TURN_DEBOUNCE_SECONDS", 0.1):
                await self.send(app, "/m 2 private", wait=False)
                async with config.deadline(1):
                    while not app._debounce_batches.get(PEER):
                        await asyncio.sleep(0.001)
                pane = r.chats[app.store.peer(PEER)["sessions"]["codex:codex-demo"]]
                self.assertEqual(self.launched[pane], ("codex", "codex-demo"))
                self.launched[pane] = ("codex", "codex-other")
                await self.drain(app)
            # The owner switched the model on the desktop: forward, tell them once.
            self.assertTrue(self.writes())
            self.assertTrue(r.sent()[-1][2].endswith("private"))
            self.assert_drift_notice(app, "codex-other")
            self.assertFalse(app.store.peer(PEER).get("model_paused"))
