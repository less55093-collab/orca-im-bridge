"""Offline recovery tests. Real bridge routing, fake CLI, RPC, gateways and time."""

import asyncio
import time
import unittest
from unittest.mock import AsyncMock, patch

import test_model_reuse as reuse
from test_qqbot import PEER

from orca_im_bridge import bots
from orca_im_bridge.weixin.ilink import ITEM_FILE, ITEM_TEXT


class RetryTests(unittest.IsolatedAsyncioTestCase):
    app = reuse.ReuseTests.app
    send = reuse.ReuseTests.send
    cleanup_tasks = reuse.ReuseTests.cleanup_tasks
    drain = reuse.ReuseTests.drain
    gateway = reuse.ReuseTests.gateway
    writes = reuse.ReuseTests.writes
    park = reuse.ReuseTests.park
    reset_trace = reuse.ReuseTests.reset_trace
    no_dispatch = reuse.ReuseTests.no_dispatch
    assert_target = reuse.ReuseTests.assert_target
    channels = reuse.ReuseTests.channels
    prepare = reuse.ReuseTests.prepare
    disk = reuse.ReuseTests.disk
    reads = reuse.ReuseTests.reads
    lazy_panes = reuse.ReuseTests.lazy_panes

    def setUp(self):
        reuse.ReuseTests.setUp(self)
        clock = patch.object(bots, "time", wraps=time)
        self.now = clock.start().monotonic
        self.addCleanup(clock.stop)
        self.now.return_value = 10000

    async def seed(self, app):
        await self.send(app, "/b 工作 助手 warm-up")
        pane = self.runtime.sent()[-1][1]
        self.reset_trace()
        return pane

    async def watch(self, app):
        async with app.bots.watching(PEER) as target:
            return target

    async def outage(self, app):
        with patch.object(self.runtime, "native", side_effect=TimeoutError):
            self.assertEqual((await app._dispatch_ipc("status", {}))["error"], bots.RETRY)
        self.now.return_value += 2
        self.assertTrue((await app._dispatch_ipc("status", {}))["ok"])

    async def opened_new_chat(self, app):
        await self.send(app, "/bot 工作 助手")
        await self.send(app, "/model")
        lazy, fresh, opened = self.lazy_panes()
        lazy.start()
        self.addCleanup(lazy.stop)
        self.assertEqual(await self.send(app, "/new 2 hello"), "answer")
        sid = self.disk(app)["sessions"][reuse.KEY]
        self.assertIn(sid, opened)
        self.reset_trace()
        return lazy, sid, opened

    async def test_unopened_marker_ends_when_first_pane_check_times_out(self):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__):
                lazy, sid, opened = await self.opened_new_chat(app)
                with patch.object(self.runtime, "native", side_effect=TimeoutError):
                    self.assertIn("自动复查", await self.send(app, "x"))
                self.assertNotIn("unopened", self.disk(app)["model_bindings"][reuse.KEY])
                # The pane disappears again: that is no longer "not opened yet".
                opened.discard(sid)
                self.now.return_value += 61
                self.assertIn("自动复查", await self.send(app, "y"))
                self.assertFalse(self.runtime.sent())
                self.assertTrue(self.disk(app).get("model_retry"))
                opened.add(sid)
                self.now.return_value += 61
                self.assertEqual(await self.send(app, "z"), "answer")
                self.assertFalse(self.disk(app).get("model_retry"))
                lazy.stop()

    async def test_unopened_marker_cannot_lift_a_pause_from_the_first_pane(self):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__):
                lazy, sid, opened = await self.opened_new_chat(app)
                self.foreign.add(sid)
                self.assertEqual(await self.send(app, "x"), bots.PAUSED)
                self.assertTrue(self.disk(app)["model_paused"])
                self.assertNotIn("unopened", self.disk(app)["model_bindings"][reuse.KEY])
                opened.discard(sid)
                menu = await self.send(app, "/model")
                self.assertIn("1. codex-demo ← 当前", menu)
                await self.send(app, "/m 1 retry")
                self.assertTrue(self.disk(app)["model_paused"])
                self.assertFalse(self.runtime.sent())
                lazy.stop()

    async def test_mixed_evidence_latches_conflict_before_incomplete_fields(self):
        for app, module in self.channels():
            await self.seed(app)
            for field in ("model", "agent"):
                with self.subTest(channel=module.__name__, field=field):
                    # A model switch with incomplete identity echoes waits for a recheck.
                    live = {"agent": "", "model": "gemini-demo", field: "other"}
                    with patch.object(self.runtime, "native", return_value={"sessionId": "", "current": live}):
                        self.assertIn("自动复查", await self.send(app, "unproven"))
                    self.assertFalse(self.disk(app).get("model_paused"))
                    self.now.return_value += 61
            self.no_dispatch()
            for field in ("worktreeId", "botId", "orcaSessionId", "sessionId"):
                with self.subTest(channel=module.__name__, field=field):
                    live = {"agent": "", "model": "gemini-demo", field: "other"}
                    with patch.object(self.runtime, "native", return_value={"sessionId": "", "current": live}):
                        self.assertEqual(await self.send(app, "blocked"), bots.PAUSED)
                    self.assertTrue(self.disk(app)["model_paused"])
                    self.assertNotIn("model_retry", self.disk(app))
                    app = self.app(module, app.config)
                    self.assertEqual(await self.send(app, "after-restart"), bots.PAUSED)
                    self.no_dispatch()
                    await self.send(app, "/m default")
                    self.assertFalse(self.disk(app).get("model_paused"))

    async def test_missing_roster_plus_foreign_show_is_not_a_temporary_absence(self):
        r = self.runtime
        original = r.cli

        async def foreign(*args, **kwargs):
            result = await original(*args, **kwargs)
            if args[:2] == ("agent", "show"):
                result["result"].pop("kind")
                result["result"].update(worktreeId="", botId=r.rows[0]["id"])
            return result

        for app, module in self.channels():
            await self.seed(app)
            sid = self.disk(app)["sessions"]["default"]
            with patch.dict(r.owners, {sid: r.trees[0]["path"]}), patch.object(r, "cli", foreign):
                self.assertEqual(await self.send(app, "rejected"), bots.PAUSED)
            self.assertFalse(r.rpc)
            self.assertEqual(await self.send(self.app(module, app.config), "after"), bots.PAUSED)
            self.no_dispatch()

    async def test_catalog_conflicts_before_filtering_and_legacy_route_after_restart(self):
        r = self.runtime
        for app, module in self.channels():
            await self.seed(app)
            for change in ({"botId": r.rows[0]["id"]}, {"worktreeId": "folder:changed"}):
                binding = app.store.peer(PEER)["model_bindings"]["default"]
                for field in ("native_sid", "worktree", "bot_id"):
                    binding.pop(field)
                app.store.save()
                app = self.app(module, app.config)
                with patch.dict(r.trees[1], change):
                    self.assertEqual((await app._dispatch_ipc("status", {}))["error"], bots.PAUSED)
                app = self.app(module, app.config)
                self.assertEqual(await self.send(app, "restored"), bots.PAUSED)
                self.no_dispatch()
                await self.send(app, "/m default")

    async def test_original_config_binds_worktree_even_without_saved_bot_id(self):
        r = self.runtime
        for app, module in self.channels():
            await self.send(app, "seed")
            app.store.peer(PEER).pop("model_bindings")
            app.store.save()
            cfg = app.config.copy()
            cfg.pop("bot_id", None)
            app = self.app(module, cfg)
            self.reset_trace()
            with patch.dict(r.trees[0], {"worktreeId": "folder:moved"}):
                self.assertEqual(await self.send(app, "/status"), bots.PAUSED)
            self.assertEqual(await self.send(self.app(module, cfg), "restored"), bots.PAUSED)
            self.no_dispatch()

    async def test_mixed_debounce_batch_keeps_only_fresh_text_and_attachments(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            async with app._peer_lock(PEER):
                await self.send(app, "stale-body", files=("stale.jpg",), wait=False)
                await self.outage(app)
                await self.send(app, "fresh-body", files=("fresh.jpg",), wait=False)
            await self.drain(app)
            self.assertEqual([row[1] for row in self.runtime.sent()], [pane])
            prompt = self.runtime.sent()[0][2]
            self.assertNotIn("stale", prompt)
            self.assertIn("fresh.jpg", prompt)
            self.assertEqual(prompt.count("fresh-body"), 1)

    async def test_failure_during_last_await_invalidates_already_composed_prompt(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            original = app.bots.check_active

            async def delayed(*args, **kwargs):
                actual = await original(*args, **kwargs)
                if kwargs.get("pane"):
                    await self.outage(app)
                return actual

            with patch.object(app.bots, "check_active", delayed):
                await self.send(app, "stale-body", files=("stale.jpg",))
            self.no_dispatch()
            self.assertFalse(self.disk(app).get("pending_operations"))
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual([row[1] for row in self.runtime.sent()], [pane])
            self.assertNotIn("stale", self.runtime.sent()[0][2])

    async def test_receipt_waits_for_matching_model_after_outage_and_restart(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            item = await self.park(app, module)
            self.reset_trace()
            with patch.object(r, "native", side_effect=TimeoutError):
                self.assertFalse((await app._dispatch_ipc("status", {}))["ok"])
            self.reset_trace()
            self.assertEqual(await self.send(app, "/b Alpha"), bots.RETRY)
            self.assertFalse(r.rpc)
            app = self.app(module, app.config)
            self.foreign.add(pane)
            self.assertEqual(await self.send(app, "/b Alpha"), bots.PAUSED)
            self.assertEqual([op for _, op, _ in r.rpc], ["agentSession.options"])
            self.assertTrue(self.disk(app)["model_paused"])
            self.foreign.discard(pane)
            self.reset_trace()
            app = self.app(module, app.config)
            self.assertEqual(await self.send(app, "/b Alpha"), bots.PAUSED)
            self.assertFalse(r.rpc)
            self.assertIn(item["operation"], str(self.disk(app)["pending_operations"]))
            self.no_dispatch()
            await self.send(app, "/m default")
            self.reset_trace()
            self.assertIn("/new", await self.send(app, "/b Alpha"))
            self.assertEqual([op for _, op, _ in r.rpc], ["agentSession.options", "agentSession.history"])
            self.assertTrue(all(data["sessionId"] == pane for _, _, data in r.rpc))
            self.assertIn(item["operation"], str(self.disk(app)["pending_operations"]))
            self.no_dispatch()
            r.page(pane)["queuedMessages"].clear()
            r.push(pane, item["prompt"])
            self.assertEqual(await self.send(app, "/b Alpha done"), "answer")
            self.assertEqual(len(r.sent()), 1)

    async def test_inactive_receipt_does_not_borrow_current_model_verification(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            item = await self.park(app, module)
            app = self.app(module, app.config)
            await self.send(app, "/m " + reuse.KEY)
            self.assertEqual(self.disk(app)["active_model"], reuse.KEY)
            self.foreign.add(pane)
            self.reset_trace()
            await self.send(app, "/b Alpha blocked")
            self.assertEqual([(op, p["sessionId"]) for _, op, p in r.rpc], [("agentSession.options", pane)])
            self.assertIn(item["operation"], str(self.disk(app)["pending_operations"]))
            self.assertFalse(self.disk(app).get("model_paused"))
            self.no_dispatch()

    async def test_pending_after_restart_verifies_options_before_history_even_without_retry(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            saved = await self.park(app, module)
            app = self.app(module, app.config)
            self.reset_trace()
            if module is reuse.wx:
                async with app.bots.scope(PEER):
                    await app._seed_sessions(PEER)
                self.assertFalse(r.rpc)
            self.foreign.add(pane)
            self.assertEqual(await self.send(app, "/b Alpha"), bots.PAUSED)
            self.assertEqual([op for _, op, _ in r.rpc], ["agentSession.options"])
            self.assertIn(saved["operation"], str(self.disk(app)["pending_operations"]))
            self.no_dispatch()

    async def test_live_receipt_survives_failure_while_reading_its_completion(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            saved = await self.park(app, module)
            r.page(pane)["queuedMessages"].clear()
            r.push(pane, saved["prompt"])
            self.reset_trace()
            history = app._context_journal_page

            async def during_read(*args, **kwargs):
                page = await history(*args, **kwargs)
                if kwargs.get("limit") == 60:
                    app.bots.pause(PEER)
                return page

            with patch.object(app, "_context_journal_page", during_read):
                await self.send(app, "/b Alpha")
            self.assertEqual([op for _, op, _ in r.rpc], ["agentSession.options", "agentSession.history"])
            self.assertTrue(app._pending_orca)
            self.assertIn(saved["operation"], str(self.disk(app)["pending_operations"]))
            self.assertTrue(self.disk(app)["model_paused"])
            self.no_dispatch()

    async def test_watcher_timeout_cooldown_and_no_replay(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            with (
                patch.object(self.runtime, "native", side_effect=asyncio.TimeoutError("private-value")),
                self.assertRaises(bots.ModelUnavailable),
            ):
                await self.watch(app)
            self.assertFalse(self.disk(app).get("model_paused"))
            self.assertTrue(self.disk(app)["model_retry"])
            self.reset_trace()
            download = AsyncMock(side_effect=AssertionError("download attempted"))
            if hasattr(app, "wx"):
                app.wx._download_item_media = download
            else:
                app.qq._download = download
            async with self.gateway(app) as (submit, flush):
                submit("rejected-body")
                submit("rejected-file", attached=True)
                submit("/status")
                await flush()
                self.assertIn("自动复查", app.sender.send_text.await_args.args[1])
                stamp = app.bots.arrival(PEER)
                for action in ("status", "clear", "compact"):
                    self.assertEqual(await app._dispatch_ipc(action, {}), {"ok": False, "error": bots.RETRY})
                self.assertIsNone(await self.watch(app))
                self.assertFalse(self.runtime.rpc or self.runtime.commands)
                download.assert_not_awaited()
                self.now.return_value += 2
                self.assertEqual((await self.watch(app))[-1], pane)
                self.assertFalse(self.disk(app).get("model_retry"))
                self.assertTrue((await app._dispatch_ipc("status", {}))["ok"])
                self.assertEqual(app.bots.refusal(PEER, "queued", False, stamp), bots.RETRY)
                self.no_dispatch()
                submit("new", quote="1")
                await flush()
                self.assertEqual(len(self.runtime.sent()), 1)
                self.assertEqual(self.runtime.sent()[0][1], pane)
                self.assertNotRegex(self.runtime.sent()[0][2], "rejected-|private-value")
                self.assertFalse(self.runtime.launches() or self.reads())
                self.assertNotRegex(app.store.path.read_text(), "rejected-|private-value")

    async def test_real_poll_loop_recovers_without_a_phone_command(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            original = self.runtime.native
            attempts = []

            async def flaky(method, params, **kwargs):
                if method == "agentSession.options":
                    attempts.append(params["sessionId"])
                    if len(attempts) == 1:
                        raise TimeoutError
                return await original(method, params, **kwargs)

            async def wait_until(condition):
                while not condition():
                    await asyncio.sleep(0.001)

            app._running = True
            with patch.object(self.runtime, "native", flaky), patch.object(module, "WATCHER_POLL_SECONDS", 0.005):
                watcher = asyncio.create_task(app._async_session_watcher())
                try:
                    await asyncio.wait_for(wait_until(lambda: app.bots.blocked(PEER)), 1)
                    self.assertFalse(self.disk(app).get("model_paused"))
                    self.assertFalse([op for _, op, _ in self.runtime.rpc if op == "agentSession.history"])
                    self.now.return_value += 2
                    await asyncio.wait_for(wait_until(lambda: not self.disk(app).get("model_retry")), 1)
                finally:
                    app._running = False
                    await asyncio.wait_for(watcher, 1)
            self.assertEqual(set(attempts), {pane})
            self.assertGreaterEqual(len(attempts), 2)
            self.no_dispatch()
            self.assertEqual(await self.send(app, "after-poll"), "answer")
            self.assertEqual([row[1] for row in self.runtime.sent()], [pane])

    async def test_no_requeue_when_fresh_message_interrupts_rejection_notice(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            notice = asyncio.Event()

            async def slow_notice(peer, text, **kwargs):
                if text == bots.RETRY:
                    notice.set()
                    await asyncio.sleep(0.2)
                return ["receipt"]

            with patch.object(app.sender, "send_text", side_effect=slow_notice):
                with patch.object(self.runtime, "native", side_effect=TimeoutError):
                    await self.send(app, "rejected", files=("rejected.png",), wait=False)
                    await asyncio.wait_for(notice.wait(), 1)
                self.now.return_value += 2
                await self.send(app, "fresh")
            self.assertEqual([row[1] for row in self.runtime.sent()], [pane])
            self.assertNotIn("rejected", self.runtime.sent()[0][2])

    async def test_confirmed_clear_allows_a_successor_but_drift_does_not(self):
        for app, module in self.channels():
            # The fake journal numbers every pane's replies from a0. Start
            # with an empty pane so unrelated replies don't share an ID.
            await self.send(app, "/b 工作 助手")
            self.reset_trace()
            pane = self.disk(app)["model_bindings"]["default"]["native_sid"]
            successor = pane + "-next"
            self.launched[successor] = self.launched[pane]
            self.assertTrue((await app._dispatch_ipc("clear", {}))["ok"])
            app = self.app(module, app.config)
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual(self.runtime.sent()[0][1], successor)
            sid = self.disk(app)["sessions"]["default"]
            self.runtime.chats[sid] = pane
            self.assertEqual(await self.send(app, "rejected"), bots.PAUSED)
            self.assertEqual(len(self.runtime.sent()), 1)

    async def test_switch_model_during_backoff_skips_handoff_and_has_its_own_binding(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            with patch.object(self.runtime, "native", side_effect=TimeoutError):
                self.assertIn("自动复查", await self.send(app, "rejected"))
            self.assertEqual(await self.send(app, "/m " + reuse.KEY + " switched"), "answer")
            self.assertNotEqual(self.runtime.sent()[0][1], pane)
            self.assertNotRegex(self.assert_target("codex", "switched"), "warm-up|rejected")
            self.assertFalse(self.reads())
            self.assertFalse(self.disk(app).get("model_retry"))
            self.assertEqual(await self.send(app, "/m default back"), "answer")
            self.assertEqual(self.runtime.sent()[-1][1], pane)
            self.assertNotIn("rejected", str(self.runtime.sent()))

    async def test_retry_backoff_uses_monotonic_time_and_sanitized_logging(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            with (
                self.assertLogs(bots.logger, "WARNING") as captured,
                patch.object(self.runtime, "native", side_effect=RuntimeError("private-error")) as rpc,
            ):
                for n, delay in enumerate((2, 4, 8, 16, 32, 60, 60), 1):
                    with self.assertRaises(bots.ModelUnavailable):
                        await self.watch(app)
                    self.now.return_value += delay - 0.01
                    self.assertIsNone(await self.watch(app))
                    self.assertIn("未发送", await self.send(app, "private-body"))
                    self.assertEqual(rpc.await_count, n)
                    self.now.return_value += 0.01
            self.assertLessEqual(len(captured.output), 3)
            self.assertIn("stage=options reason=unavailable", captured.output[0])
            self.assertNotIn("private", str(captured.output))
            self.assertNotIn(PEER, str(captured.output))
            self.assertFalse(self.disk(app).get("model_paused"))
            self.no_dispatch()
            self.assertEqual(await self.send(app, "new-image", files=("new.png",)), "answer")
            self.assertEqual(len(self.runtime.sent()), 1)
            self.assertEqual(self.runtime.sent()[0][1], pane)
            self.assertIn("new.png", self.runtime.sent()[0][2])
            self.assertNotIn("private-body", self.runtime.sent()[0][2])

    async def test_incomplete_responses_never_authorize_or_create_a_chat(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            for reply in (None, {}, {"current": {}}, {"current": None}, {"conversationCommands": []},
                          {"ok": False, "error": {"message": "private"}},
                          {"sessionId": "", "current": {"model": "gemini-demo"}}):
                with patch.object(self.runtime, "native", return_value=reply):
                    self.assertIn("自动复查", await self.send(app, "reject", files=("reject.png",)))
                self.assertFalse(self.disk(app).get("model_paused"))
                self.now.return_value += 61
            for op, data in (
                (("bot", "list"), {}),
                (("bot", "chats"), {"chats": []}),
                (("agent", "show"), {}),
                (("agent", "show"), {"places": []}),
            ):
                async def incomplete(home, argv, *args, **kwargs):
                    result = await self.runtime.process(home, argv, *args, **kwargs)
                    if argv[1:3] == op:
                        result["result"] = dict(result["result"], **data) if data else {}
                    return result

                with patch.object(module, "run_process", incomplete):
                    self.assertIn("自动复查", await self.send(app, "/status"))
                self.assertFalse(self.disk(app).get("model_paused"))
                self.now.return_value += 61
            self.no_dispatch()
            self.assertEqual(await self.send(app, "verified"), "answer")
            self.assertEqual(self.runtime.sent()[0][1], pane)
            self.assertNotIn("reject", self.runtime.sent()[0][2])

    async def test_status_failure_restart_and_fresh_turn_drop_handoff(self):
        for app, module in self.channels():
            target, _ = await self.prepare(app, drift=False)
            await self.send(app, "/m 2")
            self.assertTrue(self.disk(app)["pending_handoff_from"])
            with patch.object(self.runtime, "native", side_effect=TimeoutError):
                self.assertIn("自动复查", await self.send(app, "/status"))
            self.assertIsNone(self.disk(app)["pending_handoff_from"])
            self.no_dispatch()
            app = self.app(module, app.config)
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual(self.runtime.sent()[0][1], target)
            self.assertNotIn("history-at-source", self.runtime.sent()[0][2])
            self.assertFalse(self.reads() or self.runtime.launches())

    async def test_unavailable_then_conflict_persists_until_explicit_repair(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            with patch.object(self.runtime, "native", side_effect=TimeoutError):
                self.assertIn("自动复查", await self.send(app, "timeout"))
            app = self.app(module, app.config)
            self.foreign.add(pane)
            self.assertEqual(await self.send(app, "drift"), bots.PAUSED)
            self.assertTrue(self.disk(app)["model_paused"])
            self.foreign.discard(pane)
            app = self.app(module, app.config)
            self.now.return_value += 100
            self.assertIsNone(await self.watch(app))
            self.assertEqual(await self.send(app, "/status"), bots.PAUSED)
            self.assertIn(bots.PAUSED, await self.send(app, "/b 工作 助手 forbidden"))
            with patch.object(self.runtime, "native", side_effect=TimeoutError):
                self.assertEqual(await self.send(app, "/m default"), bots.PAUSED)
            self.assertTrue(self.disk(app)["model_paused"])
            self.no_dispatch()
            result = await app._dispatch_ipc("switch_model", {"model": "default"})
            self.assertTrue(result["ok"])
            self.assertFalse(result["created"])
            self.assertEqual(await self.send(app, "approved"), "answer")
            self.assertEqual(self.runtime.sent()[0][1], pane)
            self.assertNotRegex(self.runtime.sent()[0][2], "timeout|drift|forbidden")

    async def test_queued_turn_cannot_cross_outage_even_if_status_recovers_first(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            async with app._peer_lock(PEER):
                await self.send(app, "queued-rejected", files=("private.jpg",), wait=False)
                with patch.object(self.runtime, "native", side_effect=TimeoutError):
                    self.assertFalse((await app._dispatch_ipc("status", {}))["ok"])
                self.now.return_value += 2
                self.assertTrue((await app._dispatch_ipc("status", {}))["ok"])
            await self.drain(app)
            self.no_dispatch()
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual(self.runtime.sent()[0][1], pane)
            self.assertNotRegex(str(self.runtime.sent()), "queued-rejected|private.jpg")

    async def test_repeated_transport_event_after_recovery_is_not_replayed(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            # Each new gateway helper starts the simulated upstream IDs at 1.
            async with self.gateway(app) as (submit, flush):
                with patch.object(self.runtime, "native", side_effect=TimeoutError):
                    submit("retry-private")
                    await flush()
            self.now.return_value += 2
            self.assertEqual((await self.watch(app))[-1], pane)
            async with self.gateway(app) as (submit, flush):
                submit("retry-private")
                await flush()
                self.no_dispatch()
                submit("once")
                await flush()
            self.assertEqual(len(self.runtime.sent()), 1)
            self.assertNotIn("retry-private", self.runtime.sent()[0][2])

    async def test_legacy_pause_survives_switch_back_and_auto_checks(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            state = app.store.peer(PEER)
            state.update(model_paused=True, pending_handoff_from="private")
            for key in ("native_sid", "bot_id", "worktree"):
                state["model_bindings"]["default"].pop(key, None)
            app.store.save()
            app = self.app(module, app.config)
            self.assertIsNone(await self.watch(app))
            self.assertFalse((await app._dispatch_ipc("status", {}))["ok"])
            self.assertEqual(await self.send(app, "blocked"), bots.PAUSED)
            self.no_dispatch()
            await self.send(app, "/bot Alpha")
            self.reset_trace()
            self.assertIn(bots.PAUSED, await self.send(app, "/bot 工作 助手 blocked"))
            self.assertTrue(self.disk(app)["model_paused"])
            self.no_dispatch()
            await self.send(app, "/model default")
            self.assertFalse(self.disk(app).get("model_paused"))
            self.assertEqual(await self.send(app, "new"), "answer")
            self.assertEqual(self.runtime.sent()[0][1], pane)
            self.assertFalse(self.reads() or self.runtime.launches())

    async def test_bot_worktree_agent_logical_and_native_mismatches_are_hard(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            for field in ("botId", "worktreeId", "orcaSessionId", "sessionId"):
                reply = {"current": {"model": "gemini-demo"}, field: "other"}
                with patch.object(self.runtime, "native", return_value=reply):
                    self.assertEqual(await self.send(app, "blocked"), bots.PAUSED, field)
                self.assertTrue(self.disk(app)["model_paused"])
                await self.send(app, "/m default")
            # Another agent in the same owned chat is a desktop switch, not a crossed wire.
            native = self.runtime.native

            async def switched(method, params, **kwargs):
                result = await native(method, params, **kwargs)
                if method == "agentSession.options":
                    result["agent"] = "other"
                return result

            with patch.object(self.runtime, "native", switched):
                self.assertEqual(await self.send(app, "followed"), "answer")
            self.assertFalse(self.disk(app).get("model_paused"))
            self.reset_trace()
            sid = self.disk(app)["sessions"]["default"]
            self.runtime.chats[sid] = "different-pane"
            self.launched["different-pane"] = self.launched[pane]
            self.assertEqual(await self.send(app, "blocked"), bots.PAUSED)
            self.assertEqual(await self.send(app, "/model default"), bots.PAUSED)
            self.no_dispatch()

    async def test_stale_check_after_selection_cannot_pause_or_rebind(self):
        for app, module in self.channels():
            await self.seed(app)
            for outcome in ("timeout", "conflict", "success"):
                entered, release = asyncio.Event(), asyncio.Event()
                original = app.bots.inspect_model

                async def delayed(*args, **kwargs):
                    result = await original(*args, **kwargs)
                    if not entered.is_set():
                        entered.set()
                        await release.wait()
                        if outcome == "timeout":
                            raise bots.ModelUnavailable("options", TimeoutError())
                        if outcome == "conflict":
                            raise bots.ModelConflict(bots.MODEL_REFUSED)
                        result[1]["model"] = "stale"
                    return result

                with patch.object(app.bots, "inspect_model", delayed):
                    async with app.bots.scope(PEER):
                        spec = app.store.get_active_spec(PEER)
                        sid = self.disk(app)["sessions"][spec.key]
                        check = asyncio.create_task(app.bots.check_active(PEER, spec, sid))
                    await asyncio.wait_for(entered.wait(), 1)
                    await self.send(app, "/model " + reuse.KEY)
                    await self.send(app, "/model default")
                    before = app.store.path.read_bytes()
                    release.set()
                    with self.assertRaises(bots.RouteError):
                        await check
                    self.assertEqual(app.store.path.read_bytes(), before)
                    self.assertFalse(app.bots.blocked(PEER))
                    self.assertEqual(self.disk(app)["model_bindings"]["default"]["model"], "gemini-demo")

    async def test_weixin_rejected_quote_unavailable_even_inline_after_restart(self):
        app = self.apps[0]
        await self.send(app, "original")
        self.reset_trace()
        async with self.gateway(app) as (submit, flush):
            with patch.object(self.runtime, "native", side_effect=TimeoutError):
                submit("rejected-private")
                await flush()
            self.no_dispatch()
            self.now.return_value += 2
            submit("fresh", quote="1")
            await flush()
            self.assertIn("引用原文不可用", self.runtime.sent()[0][2])
        app = self.app(reuse.wx, app.config)
        app.wx._download_item_media = AsyncMock(return_value=("secret.png", "image"))
        for idx, kind in enumerate((ITEM_TEXT, ITEM_FILE), 10):
            source = {"type": kind, "text_item": {"text": "rejected-private"}}
            ref = {"title": "rejected-title", "svr_id": "1", "message_item": source}
            item = {"type": ITEM_TEXT, "text_item": {"text": "follow"}, "ref_msg": ref}
            await app.wx._handle_raw_message({"from_user_id": PEER, "message_id": str(idx), "item_list": [item]})
            await self.drain(app)
        app.wx._download_item_media.assert_not_awaited()
        self.assertEqual(len(self.runtime.sent()), 3)
        self.assertNotRegex(str(self.runtime.sent()), "rejected-|secret.png")
