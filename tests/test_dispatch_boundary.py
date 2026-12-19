"""Offline first-submission and stale-interrupt races shared by WeChat and QQ."""

import asyncio
import sys
import unittest
from unittest.mock import AsyncMock, Mock, patch

import test_operation_guard as operations
from test_qqbot import PEER

from orca_im_bridge import bots, config, orca


class DispatchBoundaryTests(unittest.IsolatedAsyncioTestCase):
    setUp = operations.OperationTests.setUp
    app = operations.OperationTests.app
    send = operations.OperationTests.send
    cleanup_tasks = operations.OperationTests.cleanup_tasks
    drain = operations.OperationTests.drain
    writes = operations.OperationTests.writes
    park = operations.OperationTests.park
    reset_trace = operations.OperationTests.reset_trace
    channels = operations.OperationTests.channels
    disk = operations.OperationTests.disk
    seed = operations.OperationTests.seed
    conflict = operations.OperationTests.conflict
    restore = operations.OperationTests.restore

    async def queued(self, app, intervene):
        """Insert one callback between synchronous preregistration and child startup."""
        registered = []
        journal = app.store.journal_send
        app.sender.send_text.reset_mock()
        self.reset_trace()

        def register(turn):
            journal(turn)
            registered.append(turn)
            asyncio.get_running_loop().call_soon(intervene, turn)

        with patch.object(app.store, "journal_send", register):
            await self.send(app, "not-for-host", files=("old.jpg",))
            await self.drain(app)
        self.assertEqual(len(registered), 1)
        self.assertFalse(self.writes())
        self.assertFalse(app._pending_orca)
        self.assertFalse(app._interrupt_tasks)
        app.sender.send_text.assert_awaited_once_with(PEER, bots.UNSENT)
        self.assertNotIn("not-for-host", app.store.path.read_text())
        self.assertNotIn("old.jpg", app.store.path.read_text())
        return registered[0]

    async def test_hard_pause_after_preregistration_no_phantom_receipt_after_restart(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            await self.queued(app, lambda turn: app.bots.pause(PEER))
            self.assertTrue(self.disk(app)["model_paused"])
            self.assertFalse(self.disk(app)["pending_operations"])
            app = self.app(module, app.config)
            self.assertEqual(await self.send(app, "blocked"), bots.PAUSED)
            await self.restore(app, pane)
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual([row[1] for row in self.runtime.sent()], [pane])
            self.assertNotRegex(self.runtime.sent()[0][2], "old.jpg|not-for-host|blocked")

    async def test_temporary_failure_after_preregistration_never_replays(self):
        for app, module in self.channels():
            pane = await self.seed(app)

            def defer(turn):
                error = bots.ModelUnavailable("options", TimeoutError(), turn.native_sid)
                app.bots.defer(PEER, app.store.get_active_spec(PEER), turn.store_sid, error)

            await self.queued(app, defer)
            self.assertTrue(self.disk(app)["model_retry"])
            self.assertFalse(self.disk(app)["pending_operations"])
            self.now.return_value += 2
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual([row[1] for row in self.runtime.sent()], [pane])
            self.assertNotRegex(self.runtime.sent()[0][2], "old.jpg|not-for-host")

    async def test_same_selection_after_aba_is_not_the_same_generation(self):
        for app, module in self.channels():
            await self.seed(app)

            def aba(turn):
                state = app.store.peer(PEER)
                original = state["active_model"]
                for key in ("codex", original):
                    state["active_model"] = key
                    app.bots._changed(PEER)

            await self.queued(app, aba)
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual(len(self.runtime.sent()), 1)

    async def test_cleanup_addresses_original_bot_after_route_copy(self):
        for app, module in self.channels():
            await self.seed(app)
            catalog = await bots.Catalog.read(app.bots.cli)
            target = next(bot for bot in catalog.choices if bot.name == "Alpha")

            def switch(turn):
                route, new, spec = app.store.stage(PEER, target, catalog)
                new["pending_operations"] = {turn.store_sid: {"operation_id": "replacement"}}
                app.store.commit(PEER, route, new)
                app.bots._changed(PEER)

            old = await self.queued(app, switch)
            fresh = self.app(module, app.config)
            self.assertTrue(fresh.store.original(PEER))
            self.assertIn("replacement", str(self.disk(fresh)["pending_operations"]))
            self.assertNotIn(old.operation_id, str(fresh.store.data))

    async def test_cleanup_does_not_remove_replacement_receipt(self):
        for app, module in self.channels():
            await self.seed(app)

            def replace(turn):
                record = app.store.peer(PEER)["pending_operations"][turn.store_sid]
                record["operation_id"] = "replacement"
                app.store.save()

            await self.queued(app, replace)
            self.assertIn("replacement", str(self.disk(app)["pending_operations"]))

    async def test_child_cancelled_before_first_instruction(self):
        for app, module in self.channels():
            await self.seed(app)
            await self.queued(app, lambda turn: turn.dispatch.cancel())
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertEqual(await self.send(app, "fresh"), "answer")

    async def test_cancelled_foreground_cannot_start_child(self):
        for app, module in self.channels():
            await self.seed(app)
            await self.queued(app, lambda turn: app._foreground[PEER][1].cancel())
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertEqual(await self.send(app, "fresh"), "answer")

    async def test_superseded_before_first_instruction_does_not_start_stop_or_resend(self):
        for app, module in self.channels():
            await self.seed(app)
            await self.queued(app, lambda turn: app._supersede_foreground(PEER))
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual(len(self.runtime.sent()), 1)
            self.assertNotIn("old.jpg", self.runtime.sent()[0][2])

    async def test_process_created_but_no_input_yet(self):
        for app, module in self.channels():
            pane = await self.seed(app)
            started, release = asyncio.Event(), asyncio.Event()
            proc = Mock(returncode=None, communicate=AsyncMock(return_value=(b"{}", b"")))
            original = module.native_call

            async def launch(*args, **kwargs):
                started.set()
                await release.wait()
                return proc

            async def adapter(binary, home, method, params, **kwargs):
                if method == "agentSession.send":
                    return await orca.run_process(home, ("fake",), method, 1, input_bytes=b"private")
                return await original(binary, home, method, params, **kwargs)

            with patch.object(module, "native_call", adapter), patch.object(asyncio, "create_subprocess_exec", launch):
                await self.send(app, "not-for-host", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                await self.conflict(app, pane)
                release.set()
                await self.drain(app)
            proc.kill.assert_called_once()
            proc.stdin.write.assert_not_called()
            proc.communicate.assert_awaited_once_with()
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertFalse(app._pending_orca)
            app.sender.send_text.assert_awaited_once_with(PEER, bots.UNSENT)

    async def test_subprocess_receives_large_input_and_eof(self):
        # Exercise the actual pipe logic with an isolated interpreter only.
        payload = b"test" * 262144
        program = "import json,sys; print(json.dumps(dict(size=len(sys.stdin.buffer.read()))))"
        reply = await orca.run_process(
            self.root, (sys.executable, "-I", "-c", program), "agentSession.send", 5, input_bytes=payload
        )
        self.assertEqual(reply, {"size": len(payload)})

    async def test_child_cancelled_after_host_entry_is_not_treated_as_unsent(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            entered = asyncio.Event()
            saved = {}

            async def hold(sid, op, prompt):
                saved.update(op=op, prompt=prompt)
                entered.set()
                await asyncio.Event().wait()

            with patch.object(r, "on_send", hold):
                await self.send(app, "original", wait=False)
                await asyncio.wait_for(entered.wait(), 1)
                next(iter(app._pending_orca.values())).dispatch.cancel()
                await self.drain(app)
            self.assertEqual(app.sender.send_text.await_args.args[1], bots.UNCONFIRMED)
            self.assertIn(saved["op"], str(self.disk(app)["pending_operations"]))
            self.assertEqual(len(r.sent()), 1)
            r.push(pane, saved["prompt"])
            self.reset_trace()
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual([row[1] for row in r.sent()], [pane])
            self.assertNotIn("original", r.sent()[0][2])

    async def test_unknown_receipt_never_withdraws_queued_message(self):
        r = self.runtime
        native = r.native
        for app, module in self.channels():
            pane = await self.seed(app)

            async def unknown(method, params, **kwargs):
                if method == "agentSession.send":
                    op = params["envelope"]["clientOperationId"]
                    r.page(pane)["queuedMessages"] = [{"messageId": op}]
                    return {"ok": True, "value": {"clientMessageId": "foreign"}}
                return await native(method, params, **kwargs)

            with patch.object(r, "native", unknown):
                self.assertEqual(await self.send(app, "uncertain"), bots.UNCONFIRMED)
            self.reset_trace()
            self.assertIn("未发送", await self.send(app, "next"))
            self.assertFalse(self.writes())
            self.assertTrue(self.disk(app)["pending_operations"])
            self.assertEqual(len(r.page(pane)["queuedMessages"]), 1)

    async def test_timeout_after_host_entry_preserves_tracking_and_never_resubmits(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            original = {}

            async def uncertain(sid, op, prompt):
                original.update(op=op, prompt=prompt)
                raise TimeoutError("private-exception")

            with patch.object(r, "on_send", uncertain):
                self.assertEqual(await self.send(app, "once"), bots.UNCONFIRMED)
            self.assertEqual(len(r.sent()), 1)
            self.assertIn(original["op"], str(self.disk(app)["pending_operations"]))
            self.reset_trace()
            self.assertIn("未发送", await self.send(app, "not-confirmed"))
            self.assertFalse(self.writes())
            r.push(pane, original["prompt"])
            self.assertEqual(await self.send(app, "fresh"), "answer")
            self.assertEqual([s[1] for s in r.sent()], [pane])
            self.assertNotRegex(r.sent()[0][2], "once|not-confirmed")
            self.assertFalse(self.disk(app)["pending_operations"])

    async def lost_interrupt(self, *, unresolved=False, cancel=False):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            old = await self.park(app, module)
            started, release = asyncio.Event(), asyncio.Event()
            original = r.native

            async def delayed(method, params, **kwargs):
                if method == "agentSession.history" and "interrupt" in asyncio.current_task().get_name():
                    started.set()
                    await release.wait()
                return await original(method, params, **kwargs)

            with patch.object(r, "native", delayed):
                await self.send(app, "/stop" if hasattr(app, "wx") else "pre-pause", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                if cancel:
                    next(iter(app._interrupt_tasks.values())).cancel()
                else:
                    await self.conflict(app, pane)
                release.set()
                await self.drain(app)
            self.assertFalse(app._interrupt_tasks)
            self.assertIn(old["operation"], str(self.disk(app)["pending_operations"]))
            if not cancel:
                await self.restore(app, pane)
            self.reset_trace()
            if unresolved:
                self.assertIn("未发送", await self.send(app, "uncertain"))
                self.assertFalse(self.writes())
                self.assertEqual(r.page(pane)["queuedMessages"], [{"messageId": old["operation"]}])
                self.assertIn(old["operation"], str(self.disk(app)["pending_operations"]))
            r.page(pane)["queuedMessages"].clear()
            r.push(pane, old["prompt"])
            # Intentionally no watcher between successful verification and fresh input.
            self.assertEqual(await self.send(app, "fresh", files=("fresh.jpg",)), "answer")
            self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])
            self.assertEqual([s[1] for s in r.sent()], [pane])
            self.assertIn("fresh.jpg", r.sent()[0][2])
            self.assertNotRegex(r.sent()[0][2], "unsettled-secret|private-image|pre-pause|uncertain")
            self.assertFalse(self.disk(app)["pending_operations"])
            self.assertFalse(app._pending_orca)

    async def test_first_fresh_after_repair_before_watcher(self):
        await self.lost_interrupt()

    async def test_unknown_old_operation_refuses_explicitly_without_withdrawal(self):
        await self.lost_interrupt(unresolved=True)

    async def test_cancelled_interrupt_never_cancels_new_waiter(self):
        await self.lost_interrupt(unresolved=True, cancel=True)

    async def test_terminal_receipt_does_not_wait_on_obsolete_interrupt(self):
        r = self.runtime
        for app, module in self.channels():
            pane = await self.seed(app)
            old = await self.park(app, module)
            key, turn = next(iter(app._pending_orca.items()))
            started, release = asyncio.Event(), asyncio.Event()
            original = r.native

            async def delayed(method, params, **kwargs):
                if method == "agentSession.history" and "interrupt" in asyncio.current_task().get_name():
                    started.set()
                    await release.wait()
                return await original(method, params, **kwargs)

            with patch.object(r, "native", delayed):
                task = app._start_interrupt(key, turn)
                try:
                    await asyncio.wait_for(started.wait(), 1)
                    await self.conflict(app, pane)
                    r.page(pane)["queuedMessages"].clear()
                    r.push(pane, old["prompt"])
                    await self.restore(app, pane)
                    self.reset_trace()
                    await self.send(app, "fresh", wait=False)
                    async with config.deadline(1):
                        while not r.sent():
                            await asyncio.sleep(0.001)
                finally:
                    release.set()
                    await self.drain(app)
            self.assertTrue(task.done())
            self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])
            self.assertFalse(app._pending_orca or app._interrupt_tasks)
            self.assertFalse(self.disk(app)["pending_operations"])
