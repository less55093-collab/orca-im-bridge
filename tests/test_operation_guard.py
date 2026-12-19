"""Pause and recovery while native calls are already in flight, on both channels."""

import asyncio
import unittest
from unittest.mock import patch

import test_model_retry as retry
from test_qqbot import PEER

from orca_im_bridge import bots, config


class OperationTests(unittest.IsolatedAsyncioTestCase):
    setUp = retry.RetryTests.setUp
    app = retry.RetryTests.app
    send = retry.RetryTests.send
    cleanup_tasks = retry.RetryTests.cleanup_tasks
    drain = retry.RetryTests.drain
    writes = retry.RetryTests.writes
    park = retry.RetryTests.park
    reset_trace = retry.RetryTests.reset_trace
    channels = retry.RetryTests.channels
    disk = retry.RetryTests.disk
    seed = retry.RetryTests.seed
    watch = retry.RetryTests.watch

    async def conflict(self, app, pane):
        self.launched[pane] = "gemini", "different"
        self.assertEqual((await app._dispatch_ipc("status", {}))["error"], bots.PAUSED)
        self.assertTrue(self.disk(app)["model_paused"])
        self.reset_trace()
        app.sender.send_text.reset_mock()

    async def restore(self, app, pane):
        self.launched[pane] = "gemini", "gemini-demo"
        selected = await app._dispatch_ipc("switch_model", {"model": "default"})
        self.assertTrue(selected["ok"])
        self.assertFalse(selected["created"])
        self.assertFalse(self.disk(app).get("model_paused"))

    def retained(self, app, op):
        self.assertIn(op, str(self.disk(app)["pending_operations"]))
        self.assertEqual([t.operation_id for t in app._pending_orca.values()], [op])
        self.assertFalse(self.runtime.rpc)
        self.assertFalse(self.runtime.launches())

    async def test_current_reselection_latches_foreign_owner_but_candidate_does_not(self):
        r = self.runtime
        cli = r.cli
        for app, module in self.channels():
            pane = await self.seed(app)
            sid = self.disk(app)["sessions"]["default"]

            async def foreign(*args, **kwargs):
                result = await cli(*args, **kwargs)
                if args[:2] == ("agent", "show") and result["result"]["orcaSessionId"] == sid:
                    result["result"].update(botId=r.rows[0]["id"], worktreeId=r.trees[0]["worktreeId"])
                return result

            for active in (True, False):
                if not active:
                    await self.send(app, "/b Alpha")
                    self.reset_trace()
                with patch.dict(r.owners, {sid: r.trees[0]["path"]}), patch.object(r, "cli", foreign):
                    notice = await self.send(app, "/b 工作 助手 blocked")
                self.assertFalse(self.writes())
                self.assertEqual(bool(self.disk(app).get("model_paused")), active)
                app = self.app(module, app.config)
                if active:
                    self.assertEqual(notice, bots.PAUSED)
                    self.assertEqual(await self.send(app, "after"), bots.PAUSED)
                    self.assertFalse(self.writes())
                    await self.restore(app, pane)
                else:
                    self.assertTrue(app.store.original(PEER))
                    self.assertEqual(await self.send(app, "after"), "answer")
                    self.assertEqual(len(r.sent()), 1)
                    self.assertNotEqual(r.sent()[0][1], pane)
                    self.assertNotIn("blocked", r.sent()[0][2])

    async def late_ack(self, restart):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            started, release = asyncio.Event(), asyncio.Event()

            async def hold(sid, op, prompt):
                started.set()
                await release.wait()
                r.push(sid, prompt, text="private-late-reply")

            with patch.object(r, "on_send", hold):
                await self.send(app, "submitted-once", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                self.assertEqual(len(r.sent()), 1)
                op = next(iter(app._pending_orca.values())).operation_id
                await self.conflict(app, pane)
                release.set()
                await self.drain(app)
            self.retained(app, op)
            app.sender.send_text.assert_not_awaited()
            if restart:
                app = self.app(module, app.config)
            self.assertIsNone(await self.watch(app))
            self.assertFalse(r.rpc)
            await self.restore(app, pane)
            self.reset_trace()
            self.assertEqual((await self.watch(app))[-1], pane)
            self.assertFalse(app._pending_orca)
            self.assertFalse(self.disk(app)["pending_operations"])
            ops = [op for _, op, _ in r.rpc]
            self.assertEqual(ops[:3], ["agentSession.options", "agentSession.options", "agentSession.history"])
            self.assertFalse(self.writes())
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual([x[1] for x in r.sent()], [pane])
            self.assertNotIn("submitted-once", r.sent()[0][2])
            self.assertNotIn("private-late-reply", str(app.sender.send_text.await_args_list))

    async def test_conflicting_candidate_directory_row_cannot_pause_healthy_original(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            with patch.dict(r.trees[0], {"botId": r.rows[1]["id"]}):
                await self.send(app, "/b Alpha blocked")
                self.assertFalse(self.writes())
                self.assertFalse(self.disk(app).get("model_paused"))
                self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual([row[1] for row in r.sent()], [pane])
            self.assertNotIn("blocked", r.sent()[0][2])

    async def test_late_ack_reconciles_once_after_manual_verification(self):
        await self.late_ack(False)

    async def test_late_ack_reconciles_after_restart(self):
        await self.late_ack(True)

    async def blocked_interrupt(self, *, queued, during_item=False):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            saved = await self.park(app, module)
            page = r.page(pane)
            if not queued:
                page["queuedMessages"].clear()
                running = r.push(pane, saved["prompt"], state="running", outcome=None, alias=True)
            started, release = asyncio.Event(), asyncio.Event()
            native = r.native

            async def hold(method, params, **kwargs):
                if method == ("agentSession.item" if during_item else "agentSession.history"):
                    started.set()
                    await release.wait()
                return await native(method, params, **kwargs)

            with patch.object(r, "native", hold):
                await self.send(app, "/stop" if hasattr(app, "wx") else "blocked-replacement", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                await self.conflict(app, pane)
                release.set()
                await self.drain(app)
            self.retained(app, saved["operation"])
            if queued:
                self.assertEqual(page["queuedMessages"], [{"messageId": saved["operation"]}])
                page["queuedMessages"].clear()
                r.push(pane, saved["prompt"])
            else:
                self.assertEqual(running["state"], "running")
                running.update(state="completed", outcome="success")
            await self.restore(app, pane)
            self.assertEqual((await self.watch(app))[-1], pane)
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertFalse(self.writes())

    async def test_pause_before_queued_withdrawal(self):
        await self.blocked_interrupt(queued=True)

    async def test_pause_before_running_cancel(self):
        await self.blocked_interrupt(queued=False)

    async def test_pause_during_opener_lookup_prevents_running_cancel(self):
        await self.blocked_interrupt(queued=False, during_item=True)

    async def test_already_issued_cancel_keeps_tracking_until_verified_terminal(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            saved = await self.park(app, module)
            page = r.page(pane)
            page["queuedMessages"].clear()
            running = r.push(pane, saved["prompt"], state="running", outcome=None)
            started, release = asyncio.Event(), asyncio.Event()

            async def cancel(sid, operation, turn_id):
                started.set()
                await release.wait()
                running.update(state="interrupted", outcome="cancellation")

            with patch.object(r, "on_cancel", cancel):
                await self.send(app, "/stop" if hasattr(app, "wx") else "replacement", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                await self.conflict(app, pane)
                release.set()
                await self.drain(app)
            self.retained(app, saved["operation"])
            await self.restore(app, pane)
            self.assertEqual((await self.watch(app))[-1], pane)
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertFalse(app._pending_orca)
            self.assertFalse(self.writes())

    async def test_normal_withdrawal_and_cancel_each_submit_replacement_once(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            for queued in (True, False):
                saved = await self.park(app, module)
                if not queued:
                    r.page(pane)["queuedMessages"].clear()
                    running = r.push(pane, saved["prompt"], state="running", outcome=None, alias=True)

                async def cancel(sid, operation, turn_id):
                    running.update(state="interrupted", outcome="cancellation")

                self.reset_trace()
                with patch.object(r, "on_cancel", cancel):
                    if hasattr(app, "wx"):
                        await self.send(app, "/stop")
                    self.assertEqual(await self.send(app, "fresh"), "answer")
                expected = "agentSession.queuedMessageDelete" if queued else "agentSession.cancel"
                self.assertEqual([op for _, op, _ in self.writes()], [expected, "agentSession.send"])
                self.assertEqual([row[1] for row in r.sent()], [pane])
                self.assertNotIn("unsettled-secret", r.sent()[0][2])
                self.assertFalse(self.disk(app)["pending_operations"])

    async def test_full_timeout_recovery_while_history_is_pending_cannot_revive_old_reader(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            started, release = asyncio.Event(), asyncio.Event()
            native = r.native

            async def hold(method, params, **kwargs):
                if method == "agentSession.history" and params["limit"] == 60:
                    started.set()
                    await release.wait()
                return await native(method, params, **kwargs)

            with patch.object(r, "native", hold):
                await self.send(app, "once", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                op = next(iter(app._pending_orca.values())).operation_id
                await retry.RetryTests.outage(self, app)
                self.reset_trace()
                app.sender.send_text.reset_mock()
                release.set()
                await self.drain(app)
            self.retained(app, op)
            app.sender.send_text.assert_not_awaited()
            self.assertEqual((await self.watch(app))[-1], pane)
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertFalse(self.writes())

    async def test_changed_receipt_identity_blocks_late_ack_even_if_target_unchanged(self):
        r = self.runtime
        for app, module in self.channels():
            await self.seed(app)
            started, release = asyncio.Event(), asyncio.Event()

            async def hold(sid, op, prompt):
                started.set()
                await release.wait()
                r.push(sid, prompt)

            with patch.object(r, "on_send", hold):
                await self.send(app, "first", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                record = next(iter(app.store.peer(PEER)["pending_operations"].values()))
                record["operation_id"] = "other-operation"
                app.store.save()
                self.reset_trace()
                release.set()
                await self.drain(app)
            self.assertFalse(r.rpc)
            self.assertIn("other-operation", str(self.disk(app)["pending_operations"]))

    async def test_pause_during_initial_history_does_not_read_another_page(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            app.store.peer(PEER)["assistant_delivery_initialized"].clear()
            started, release = asyncio.Event(), asyncio.Event()
            native = r.native

            async def hold(method, params, **kwargs):
                if method == "agentSession.history" and params["limit"] == 100:
                    started.set()
                    await release.wait()
                return await native(method, params, **kwargs)

            with patch.object(r, "native", hold):
                await self.send(app, "blocked", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                await self.conflict(app, pane)
                release.set()
                await self.drain(app)
            self.assertFalse(r.rpc)
            self.assertFalse(self.disk(app).get("pending_operations"))

    async def test_pause_during_first_attachment_prevents_further_delivery(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            started, release = asyncio.Event(), asyncio.Event()
            tag = "WX_FILE" if hasattr(app, "wx") else "QQ_FILE"

            async def reply(sid, op, prompt):
                r.push(sid, prompt, text=f"[{tag}:/one.jpg]\n[{tag}:/two.jpg]\nprivate-late-reply")

            async def first(*args, **kwargs):
                started.set()
                await release.wait()
                return "receipt"

            with patch.object(r, "on_send", reply), patch.object(app.sender, "send_file", side_effect=first) as send:
                await self.send(app, "first", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                op = next(iter(app._pending_orca.values())).operation_id
                await self.conflict(app, pane)
                release.set()
                await self.drain(app)
                self.assertEqual(send.await_count, 1)
            self.retained(app, op)
            app.sender.send_text.assert_not_awaited()

    async def test_same_target_concurrent_recovery_rechecks_and_sends_once(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            with patch.object(r, "native", side_effect=TimeoutError):
                self.assertFalse((await app._dispatch_ipc("status", {}))["ok"])
            app = self.app(module, app.config)
            self.reset_trace()
            entered, release, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
            native, check = r.native, app.bots.check_active

            async def slow(method, params, **kwargs):
                if method == "agentSession.options" and not entered.is_set():
                    entered.set()
                    await release.wait()
                return await native(method, params, **kwargs)

            async def mark(*args, **kwargs):
                if entered.is_set():
                    waiting.set()
                return await check(*args, **kwargs)

            with patch.object(r, "native", slow), patch.object(app.bots, "check_active", mark):
                async with config.deadline(2):
                    status = asyncio.create_task(app._dispatch_ipc("status", {}))
                    await entered.wait()
                    await self.send(app, "fresh", files=("fresh.jpg",), wait=False)
                    await waiting.wait()
                    release.set()
                    self.assertTrue((await status)["ok"])
                    await self.drain(app)
            self.assertEqual([s[1] for s in r.sent()], [pane])
            self.assertIn("fresh.jpg", r.sent()[0][2])
            methods = [op for _, op, _ in r.rpc]
            self.assertGreaterEqual(methods[:methods.index("agentSession.send")].count("agentSession.options"), 3)
            self.assertFalse(self.disk(app)["pending_operations"])
