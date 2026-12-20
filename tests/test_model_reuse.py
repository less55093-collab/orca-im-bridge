"""Exercise actual model selection, persistence, handoff and dispatch with offline panes."""

import asyncio
import json
import unittest
from unittest.mock import patch

import test_model_identity as identity
from test_qqbot import PEER

from orca_im_bridge import bots, config
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.weixin import bridge as wx
from orca_im_bridge.weixin.ilink import ITEM_TEXT

KEY = "codex:codex-demo"


class ReuseTests(unittest.IsolatedAsyncioTestCase):
    app = identity.IdentityTests.app
    send = identity.IdentityTests.send
    cleanup_tasks = identity.IdentityTests.cleanup_tasks
    drain = identity.IdentityTests.drain
    gateway = identity.IdentityTests.gateway
    writes = identity.IdentityTests.writes
    park = identity.IdentityTests.park
    reset_trace = identity.IdentityTests.reset_trace
    no_dispatch = identity.IdentityTests.no_dispatch
    assert_target = identity.IdentityTests.assert_target

    def setUp(self):
        identity.IdentityTests.setUp(self)
        self.runtime.rows[1]["agent"] = "gemini"
        cli = self.runtime.cli

        async def catalog(*args, **kwargs):
            result = await cli(*args, **kwargs)
            if args[:4] == ("agent", "models", "--agent", "codex"):
                result["result"]["models"].append({"id": "codex-other"})
            return result

        self.runtime.cli = catalog

    def channels(self):
        return zip(self.apps, (wx, qq))

    def disk(self, app):
        data = json.loads(app.store.path.read_bytes())
        route = data["bot_routes"][PEER]
        if route["active"] == route["original"]:
            return data["peers"][PEER]
        return route["others"][route["active"]]["state"]

    def reads(self):
        return [
            args[2].split(":", 1)[1] for _, args in self.runtime.commands if args[:2] == ("agent", "read")
        ]

    def no_success(self, app):
        for call in app.sender.send_text.await_args_list:
            self.assertNotRegex(call.args[1], "已切换|新建会话|已开启|已在使用|当前已是|✅")

    async def prepare(self, app, *, drift=True):
        await self.send(app, "/bot 工作 助手")
        await self.send(app, "/model")
        await self.send(app, "/m 2 warm-up")
        self.assert_target("codex", "warm-up")
        target = self.runtime.sent()[-1][1]
        await self.send(app, "/m default history-at-source")
        self.assert_target("gemini", "history-at-source")
        source = self.runtime.sent()[-1][1]
        if drift:
            # Unsafe target: now reported under another Bot. A model merely
            # switched on the desktop is followed instead (see drift tests).
            self.foreign.add(target)
        menu = await self.send(app, "/model")
        self.assertIn("2. codex-demo", menu)
        self.assertIn("3. codex-other", menu)
        self.reset_trace()
        app.sender.send_text.reset_mock()
        return target, source

    async def stale(self, prompt):
        for app, module in self.channels():
            target, source = await self.prepare(app)
            before = app.store.path.read_bytes()
            async with self.gateway(app) as (submit, flush):
                submit("/model ２ rejected-text" if prompt else "/m 2")
                await flush()
            self.no_success(app)
            self.no_dispatch()
            notice = app.sender.send_text.await_args.args[1]
            for word in ("/model", "/new", "未发送"):
                self.assertIn(word, notice)
            self.assertTrue(
                any(
                    op == "agentSession.options" and p["sessionId"] == target for _, op, p in self.runtime.rpc
                )
            )
            self.assertEqual(app.store.path.read_bytes(), before)
            self.assertEqual(self.disk(app)["active_model"], "default")
            self.assertIsNone(self.disk(app)["pending_handoff_from"])
            for text in ("ordinary", "after-restart"):
                if text == "after-restart":
                    app = self.app(module, app.config)
                self.assertEqual(await self.send(app, text), "answer")
                self.assertNotIn("rejected-text", self.assert_target("gemini", text))
                self.assertEqual(self.runtime.sent()[-1][1], source)
                self.assertFalse(self.reads())
            await self.send(app, "/model")
            self.reset_trace()
            self.assertIn("/new", await self.send(app, "/m 2 still-conflicted"))
            self.no_dispatch()
            await self.send(app, "/model")
            self.assertEqual(await self.send(app, "/new 2 restored"), "answer")
            body = self.assert_target("codex", "restored")
            self.assertNotEqual(self.runtime.sent()[-1][1], target)
            self.assertNotIn("history-at-source", body)
            self.assertNotIn("rejected-text", body)
            self.assertFalse(self.reads())

    async def test_number_without_prompt_preserves_verified_source(self):
        await self.stale(False)

    async def test_number_with_prompt_preserves_verified_source(self):
        await self.stale(True)

    async def test_matching_reuse_and_handoff_after_restart(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            await self.send(app, "/m 2")
            state = self.disk(app)
            self.assertEqual(state["active_model"], KEY)
            self.assertEqual(state["pending_handoff_from"], state["sessions"]["default"])
            app = self.app(module, app.config)
            self.assertEqual(await self.send(app, "resume"), "answer")
            self.assertIn("history-at-source", self.assert_target("codex", "resume"))
            self.assertEqual(self.runtime.sent()[-1][1], target)
            self.assertEqual(self.reads(), [state["pending_handoff_from"]])
            self.assertIsNone(self.disk(app)["pending_handoff_from"])
            self.assertFalse(self.runtime.launches())

    async def test_typed_key_ipc_waits_on_options_failure_then_follows_desktop_drift(self):
        r = self.runtime
        native = r.native
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            original = app.store.path.read_bytes()

            async def unavailable(method, params, target=target, **kwargs):
                if method == "agentSession.options" and params["sessionId"] == target:
                    raise TimeoutError
                return await native(method, params, **kwargs)

            with patch.object(r, "native", unavailable):
                self.assertIn("/model", await self.send(app, "/model " + KEY))
            self.no_dispatch()
            self.no_success(app)
            self.assertEqual(original, app.store.path.read_bytes())
            self.assertEqual(await self.send(app, "/m " + KEY + " recovered"), "answer")
            self.assertEqual(r.sent()[-1][1], target)
            self.assertIn("history-at-source", self.assert_target("codex", "recovered"))
            for live in (("codex", "codex-other"), ("gemini", "codex-demo")):
                self.launched[target] = live
                self.assertEqual(await self.send(app, "/m " + KEY + " drifted"), "answer")
                self.assertEqual(r.sent()[-1][1], target)
                self.assertTrue((await app._dispatch_ipc("switch_model", {"model": KEY}))["ok"])
                notices = [c.args[1] for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]]
                self.assertIn(live[0], notices[-1])
            self.assertFalse(self.disk(app).get("model_paused"))

    async def test_legacy_conflict_blocks_ordinary_and_controls_until_explicit_repair(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app)
            state = app.store.peer(PEER)
            state.pop("model_bindings", None)
            state.update(active_model=KEY, pending_handoff_from=state["sessions"]["default"])
            app.store.save()
            app = self.app(module, app.config)
            self.assertIn("/new", await self.send(app, "first", files=("sensitive.jpg",)))
            self.assertTrue(self.disk(app).get("model_paused"))
            self.assertIsNone(self.disk(app)["pending_handoff_from"])
            app = self.app(module, app.config)
            self.foreign.discard(target)
            for text in ("ordinary", "/compact", "/clear"):
                self.assertIn("/model", await self.send(app, text))
            self.assertFalse((await app._dispatch_ipc("clear", {}))["ok"])
            self.no_dispatch()
            await self.send(app, "/model")
            self.assertEqual(await self.send(app, "/model " + KEY + " repair"), "answer")
            self.assertFalse(self.disk(app).get("model_paused"))
            self.assertFalse(self.reads())
            self.assertNotRegex(self.assert_target("codex", "repair"), "sensitive|history-at-source|ordinary")
            self.assertEqual(self.runtime.sent()[-1][1], target)

    async def test_late_conflict_during_debounce_persists_pause_and_drops_batch(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            with patch.object(module, "TURN_DEBOUNCE_SECONDS", 0.1):
                await self.send(app, "/m 2 first-private", wait=False)
                async with config.deadline(1):
                    while not app._debounce_batches.get(PEER):
                        await asyncio.sleep(0.001)
                self.foreign.add(target)
                await self.send(app, "batched-private")
            self.assertTrue(self.disk(app).get("model_paused"))
            self.assertIsNone(self.disk(app)["pending_handoff_from"])
            self.assertIn("/new", await self.send(app, "later"))
            app = self.app(module, app.config)
            self.assertIn("/new", await self.send(app, "later-again"))
            self.no_dispatch()
            self.assertEqual(await self.send(app, "/new " + KEY + " safe"), "answer")
            self.assertNotRegex(self.assert_target("codex", "safe"), "private|history-at-source|later")
            self.assertNotRegex(app.store.path.read_text(), "first-private|batched-private")
            self.assertFalse(self.reads())

    def lazy_panes(self):
        """Orca launches chats lazily: until the first message, agent show
        lists the owned chat with no places; that message opens a pane whose
        ID is the chat ID."""
        r = self.runtime
        fresh, opened = set(), set()
        cli, native = r.cli, r.native

        async def show(*args, **kwargs):
            result = await cli(*args, **kwargs)
            if args[:2] == ("agent", "launch"):
                sid = result["result"]["outcome"]["sessionId"]
                self.launched[sid] = self.launched.pop(r.chats[sid])
                r.chats[sid] = sid
                fresh.add(sid)
            elif args[:2] == ("agent", "show"):
                sid = args[2].split(":", 1)[1]
                if sid in fresh and sid not in opened:
                    result["result"]["places"] = []
            return result

        async def rpc(method, params, **kwargs):
            if method == "agentSession.send":
                opened.add(params["envelope"]["sessionId"])
            return await native(method, params, **kwargs)

        return patch.multiple(r, cli=show, native=rpc), fresh, opened

    async def test_new_chat_without_open_pane_is_bound_and_first_prompt_sent(self):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__):
                await self.send(app, "/bot 工作 助手")
                await self.send(app, "/model")
                lazy, fresh, opened = self.lazy_panes()
                with lazy:
                    self.assertEqual(await self.send(app, "/new 2 hello"), "answer")
                    sid = self.disk(app)["sessions"][KEY]
                    self.assertIn(sid, fresh)
                    self.assertIn(sid, opened)
                    self.assertEqual(self.runtime.sent()[-1][1], sid)
                    self.assertTrue(self.runtime.sent()[-1][2].endswith("hello"))
                    self.assertFalse(self.disk(app).get("model_paused"))
                    # The next message verifies the now-open pane normally.
                    self.assertEqual(await self.send(app, "again"), "answer")
                    binding = self.disk(app)["model_bindings"][KEY]
                    self.assertEqual(binding["model"], "codex-demo")
                    self.assertNotIn("unopened", binding)
                    self.assertEqual(binding["native_sid"], sid)

    async def test_new_chat_switch_alone_then_plain_message_opens_it(self):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__):
                await self.send(app, "/bot 工作 助手")
                await self.send(app, "/model")
                lazy, fresh, opened = self.lazy_panes()
                with lazy:
                    reply = await self.send(app, "/new 2")
                    self.assertNotIn("无法核实", reply)
                    self.assertNotIn("未发送", reply)
                    binding = self.disk(app)["model_bindings"][KEY]
                    self.assertTrue(binding["unopened"])
                    self.assertIsNone(binding["model"])
                    self.assertNotIn("native_sid", binding)
                    self.assertEqual(await self.send(app, "hello"), "answer")
                    self.assertEqual(self.runtime.sent()[-1][1], self.disk(app)["sessions"][KEY])

    async def test_unopened_chat_with_changed_request_is_not_reused(self):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__):
                await self.send(app, "/bot 工作 助手")
                await self.send(app, "/model")
                lazy, fresh, opened = self.lazy_panes()
                with lazy:
                    await self.send(app, "/new 2")
                    binding = app.store.peer(PEER)["model_bindings"][KEY]
                    self.assertTrue(binding["unopened"])
                    binding["request"] = ["codex", "codex-other", None]
                    app.store.save()
                    self.reset_trace()
                    self.assertNotEqual(await self.send(app, "hello"), "answer")
                    self.assertFalse(self.runtime.sent())

    async def test_first_pane_verification_does_not_abort_the_turn_in_flight(self):
        # /status may verify the pane the first prompt just opened while that
        # turn still waits for its reply; that upgrade must not lose the reply.
        self.assertTrue(bots._same_binding(
            {"sid": "s", "request": ["a", "m", None], "model": None, "unopened": True,
             "bot_id": "b", "worktree": "w"},
            {"sid": "s", "request": ["a", "m", None], "model": "m", "effort": "high",
             "bot_id": "b", "worktree": "w", "native_sid": "s"},
        ))
        for change in ({"sid": "t"}, {"request": ["a", "x", None]}, {"bot_id": "c"}, {"unopened": True}):
            now = dict({"sid": "s", "request": ["a", "m", None], "model": "m",
                        "bot_id": "b", "worktree": "w"}, **change)
            self.assertFalse(bots._same_binding(
                {"sid": "s", "request": ["a", "m", None], "model": None, "unopened": True,
                 "bot_id": "b", "worktree": "w"}, now,
            ))
        self.assertFalse(bots._same_binding({"sid": "s", "model": "m"}, {"sid": "s", "model": "n"}))

    async def test_paneless_chat_not_created_here_is_still_unverified(self):
        # /clear drops the recorded pane; a legacy chat has no binding at all.
        # Neither may be bound just because agent show lists no places.
        r = self.runtime
        for app, module in self.channels():
            for case in ("cleared", "legacy"):
                with self.subTest(channel=module.__name__, case=case):
                    await self.send(app, "/bot 工作 助手")
                    await self.send(app, "seed")
                    state = app.store.peer(PEER)
                    key = app.store.get_active_spec(PEER).key
                    if case == "cleared":
                        state["model_bindings"][key].pop("native_sid")
                    else:
                        state["model_bindings"].pop(key)
                    app.store.save()
                    app = self.app(module, app.config)
                    self.reset_trace()
                    cli = r.cli

                    async def empty(*args, **kwargs):
                        result = await cli(*args, **kwargs)
                        if args[:2] == ("agent", "show"):
                            result["result"]["places"] = []
                        return result

                    with patch.object(r, "cli", empty):
                        self.assertNotEqual(await self.send(app, "blocked"), "answer")
                    self.assertFalse(self.runtime.sent())
                    self.assertNotIn("unopened", app.store.peer(PEER).get("model_bindings", {}).get(key, {}))

    async def test_switch_back_cannot_commit_inactive_bot_with_drifted_chat(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            await self.send(app, "/m 2")
            await self.send(app, "/b Alpha")
            app = self.app(module, app.config)
            self.foreign.add(target)
            before = app.store.path.read_bytes()
            self.reset_trace()
            self.assertIn("保留", await self.send(app, "/b 工作 助手 private"))
            self.no_success(app)
            self.assertEqual(app.store.path.read_bytes(), before)
            self.assertTrue(app.store.original(PEER))
            self.no_dispatch()
            self.foreign.discard(target)
            self.assertEqual(await self.send(app, "/b 工作 助手 verified"), "answer")
            self.assertEqual(self.runtime.sent()[-1][1], target)
            self.assertNotIn("private", self.assert_target("codex", "verified"))

    async def test_pending_queue_not_withdrawn_on_conflicting_followup(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            await self.send(app, "/m 2")
            item = await self.park(app, module)
            self.assertEqual(item["native"], target)
            self.foreign.add(target)
            self.reset_trace()
            app = self.app(module, app.config)
            self.assertIn("/new", await self.send(app, "second"))
            self.assertTrue(self.disk(app).get("model_paused"))
            self.assertIn(item["operation"], str(self.disk(app)["pending_operations"]))
            self.no_dispatch()
            self.assertEqual(await self.send(app, "/new " + KEY + " detached"), "answer")
            self.assertEqual(len(self.runtime.page(target)["queuedMessages"]), 1)
            self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])
            self.assertNotEqual(self.runtime.sent()[-1][1], target)

    async def test_weixin_does_not_quote_rejected_switch_by_id_or_inline_text(self):
        app = self.apps[0]
        # The installation Bot has no cross-Bot quote restriction before a
        # switch. A nested title must still not replay rejected command text.
        ref = {"title": "leak", "message_item": {"type": ITEM_TEXT, "text_item": {"text": "/M 2 secret"}}}
        item = {"type": ITEM_TEXT, "text_item": {"text": "follow"}, "ref_msg": ref}
        await app.wx._handle_raw_message({"from_user_id": PEER, "message_id": "20", "item_list": [item]})
        await self.drain(app)
        self.assertNotRegex(self.runtime.sent()[-1][2], "leak|secret")
        await self.prepare(app)
        async with self.gateway(app) as (submit, flush):
            submit("/m 2 rejected-original")
            await flush()
            self.no_dispatch()
            submit("quote-followup", quote="1")
            await flush()
            prompt = self.assert_target("gemini", "quote-followup")
            self.assertNotIn("rejected-original", prompt)
            self.assertIn("引用原文不可用", prompt)
            submit("normal-reference", quote="2")
            await flush()
            self.assertIn("原文：quote-followup", self.runtime.sent()[-1][-1])

    async def test_alias_resolution_is_proved_before_commit_and_pinned_across_restart(self):
        r = self.runtime
        cli = r.cli

        async def alias(*args, **kwargs):
            result = await cli(*args, **kwargs)
            if args[:4] == ("agent", "models", "--agent", "codex"):
                result["result"]["models"] = [{"id": "moving", "resolvedModel": "fixed-v1"}]
            if args[:2] == ("agent", "launch") and "moving" in args:
                pane = r.chats[result["result"]["outcome"]["sessionId"]]
                self.launched[pane] = ("codex", "fixed-v1")
            return result

        with patch.object(r, "cli", alias):
            for app, module in self.channels():
                preset = {"key": "quick", "agent": "codex", "model": "moving", "aliases": ["q"]}
                app = self.app(module, dict(app.config, models=[preset, {"key": "codex", "agent": "codex"}]))
                await self.send(app, "/bot 工作 助手")
                self.assertEqual(await self.send(app, "/m q first"), "answer")
                target = r.sent()[-1][1]
                await self.send(app, "/m default")
                app = self.app(module, app.config)
                await self.send(app, "/model")
                self.assertEqual(await self.send(app, "/m 2 second"), "answer")
                self.assertEqual(r.sent()[-1][1], target)
                await self.send(app, "/m default")
                self.foreign.add(target)
                self.reset_trace()
                app.sender.send_text.reset_mock()
                for key in ("q", "quick"):
                    self.assertIn("/new", await self.send(app, "/model " + key + " private"))
                self.assertFalse((await app._dispatch_ipc("switch_model", {"model": "q"}))["ok"])
                self.no_dispatch()
                self.no_success(app)
                self.foreign.discard(target)
                self.assertEqual(await self.send(app, "/model quick verified"), "answer")
                self.assertEqual(r.sent()[-1][1], target)
                self.assertFalse(r.launches())
                # The alias moving on (or a desktop switch) is followed with a notice.
                self.launched[target] = ("codex", "fixed-v2")
                self.assertEqual(await self.send(app, "moved"), "answer")
                self.assertEqual(r.sent()[-1][1], target)

    async def test_bad_launch_or_state_write_never_commits_selection(self):
        r = self.runtime
        cli = r.cli

        async def wrong_model(*args, **kwargs):
            result = await cli(*args, **kwargs)
            if args[:2] == ("agent", "launch"):
                pane = r.chats[result["result"]["outcome"]["sessionId"]]
                self.launched[pane] = ("codex", "codex-other")
            return result

        for app, module in self.channels():
            _, source = await self.prepare(app, drift=False)
            before = app.store.path.read_bytes()
            with patch.object(app.store, "save", side_effect=OSError("disk full")):
                await self.send(app, "/m " + KEY + " not-saved")
            self.no_success(app)
            self.assertEqual(app.store.path.read_bytes(), before)
            self.assertEqual(app.store.peer(PEER)["active_model"], "default")
            self.assertFalse(self.writes())
            self.assertFalse(self.reads())
            self.assertEqual(await self.send(app, "still-original"), "answer")
            self.assertEqual(r.sent()[-1][1], source)
            # Orca launching another model than asked is followed, with a notice.
            with patch.object(r, "cli", wrong_model):
                self.assertEqual(await self.send(app, "/new " + KEY + " launched"), "answer")
            self.assertNotEqual(r.sent()[-1][1], source)
            notices = [c.args[1] for c in app.sender.send_text.await_args_list if "已换成" in c.args[1]]
            self.assertIn("codex-other", notices[-1])

    async def test_final_native_check_before_send_still_stops_crossed_wire(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            await self.send(app, "/m 2")
            self.reset_trace()
            original = app._context_journal_page

            async def change(pane, *, limit, target=target, original=original):
                page = await original(pane, limit=limit)
                if pane == target and limit == 1:
                    self.foreign.add(pane)
                return page

            with patch.object(app, "_context_journal_page", change):
                self.assertIn("/new", await self.send(app, "must-not-send"))
            self.assertFalse(self.writes())
            self.assertTrue(self.disk(app).get("model_paused"))
            self.assertIsNone(self.disk(app)["pending_handoff_from"])
            self.assertIn("/new", await self.send(self.app(module, app.config), "still-blocked"))
            self.assertFalse(self.writes())

    async def test_late_desktop_model_change_before_send_is_followed(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            await self.send(app, "/m 2")
            self.reset_trace()
            original = app._context_journal_page

            async def change(pane, *, limit, target=target, original=original):
                page = await original(pane, limit=limit)
                if pane == target and limit == 1:
                    self.launched[pane] = ("codex", "codex-other")
                return page

            with patch.object(app, "_context_journal_page", change):
                self.assertEqual(await self.send(app, "switched"), "answer")
            self.assertEqual(self.runtime.sent()[-1][1], target)
            self.assertFalse(self.disk(app).get("model_paused"))

    async def test_live_options_lost_before_handoff_stay_blocked_while_unverified(self):
        r = self.runtime
        native = r.native
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            await self.send(app, "/m 2")
            self.reset_trace()

            async def timeout(method, params, target=target, **kwargs):
                if method == "agentSession.options" and params["sessionId"] == target:
                    raise asyncio.TimeoutError
                return await native(method, params, **kwargs)

            with patch.object(r, "native", timeout):
                self.assertIn("自动复查", await self.send(app, "options-lost"))
                app = self.app(module, app.config)
                self.assertIn("/model", await self.send(app, "no-auto-resume"))
                self.assertIsNone(self.disk(app)["pending_handoff_from"])
            self.no_dispatch()
            self.assertEqual(await self.send(app, "/model " + KEY + " verified"), "answer")
            self.assertEqual(r.sent()[-1][1], target)
            self.assertFalse(self.reads())
            self.assertNotRegex(r.sent()[-1][2], "options-lost|no-auto-resume|history-at-source")

    async def test_corrupt_legacy_target_not_used_as_source_during_recovery(self):
        for app, module in self.channels():
            _, source = await self.prepare(app)
            state = app.store.peer(PEER)
            state.pop("model_bindings", None)
            state.update(active_model=KEY, pending_handoff_from=state["sessions"]["default"])
            app.store.save()
            app = self.app(module, app.config)
            self.assertEqual(await self.send(app, "/m default safe"), "answer")
            self.assertEqual(self.runtime.sent()[-1][1], source)
            self.assertFalse(self.reads())
            self.assertNotIn("warm-up", self.assert_target("gemini", "safe"))

    async def test_agent_only_without_live_model_still_reuses_its_chat(self):
        r = self.runtime
        native, cli = r.native, r.cli

        async def unsupported(*args, **kwargs):
            if args[:4] == ("agent", "models", "--agent", "gemini"):
                return {"ok": False, "error": {"code": "capability_unsupported"}}
            return await cli(*args, **kwargs)

        async def legacy(method, params, **kwargs):
            if method == "agentSession.options":
                return {"conversationCommands": []}
            return await native(method, params, **kwargs)

        with patch.object(r, "cli", unsupported), patch.object(r, "native", legacy):
            for app, module in self.channels():
                await self.send(app, "/b 工作 助手 initial")
                target = r.sent()[-1][1]
                self.assertNotIn("--model", r.launches()[-1][1])
                app = self.app(module, app.config)
                self.assertIn("1. 默认模型", await self.send(app, "/model"))
                self.reset_trace()
                self.assertEqual(await self.send(app, "/m 1 same"), "answer")
                self.assertEqual(r.sent()[-1][1], target)
                self.assertFalse(r.launches())
