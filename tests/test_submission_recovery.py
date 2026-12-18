"""Read-only receipt reconciliation and actual local pipe boundaries on both channels."""

import asyncio
import sys
import unittest
from unittest.mock import patch

import test_operation_guard as operations
from test_qqbot import PEER

from orca_im_bridge import bots, config, orca


class SubmissionRecoveryTests(unittest.IsolatedAsyncioTestCase):
    setUp = operations.OperationTests.setUp
    app = operations.OperationTests.app
    send = operations.OperationTests.send
    cleanup_tasks = operations.OperationTests.cleanup_tasks
    drain = operations.OperationTests.drain
    writes = operations.OperationTests.writes
    reset_trace = operations.OperationTests.reset_trace
    channels = operations.OperationTests.channels
    disk = operations.OperationTests.disk
    seed = operations.OperationTests.seed
    watch = operations.OperationTests.watch
    conflict = operations.OperationTests.conflict
    restore = operations.OperationTests.restore

    async def uncertain(self, app):
        pane = await self.seed(app)

        async def timeout(sid, op, prompt):
            raise asyncio.TimeoutError()

        with patch.object(self.runtime, "on_send", timeout):
            self.assertEqual(await self.send(app, "uncertain", files=("old.png",)), bots.UNCONFIRMED)
        self.assertEqual(len(self.runtime.sent()), 1)
        prompt = self.runtime.sent()[0][2]
        turn, = app._pending_orca.values()
        self.assertTrue(turn.reconcile_only)
        self.assertEqual(self.disk(app)["pending_operations"][turn.store_sid], app.store.receipt(turn))
        self.reset_trace()
        return pane, turn, prompt

    async def fresh_once(self, app, pane):
        self.assertEqual(await self.send(app, "fresh"), "answer")
        self.assertEqual([row[1:] for row in self.writes()], [("agentSession.send", pane)])
        prompt = self.runtime.sent()[0][2]
        self.assertTrue(prompt.endswith("fresh"))
        self.assertNotRegex(prompt, "uncertain|old.png|blocked")
        self.assertFalse(app._pending_orca)

    async def rejected(self, *, background=False, restart=False, manual=False):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__):
                pane, turn, _ = await self.uncertain(app)
                page = self.runtime.page(pane)
                field = "queuedMessageId" if background else "clientMessageId"
                page["submissions"] = [
                    {field: turn.operation_id, "dispatchState": "rejected"},
                    {"clientMessageId": "other", "dispatchState": "accepted", "keptAsQueuedMessageId": "other"},
                ]
                page["queuedMessages"] = [{"messageId": "other"}]
                other = dict(app.store.receipt(turn), native_sid="other-pane", operation_id="other")
                app.store.peer(PEER)["pending_operations"]["other-session"] = other
                app.store.save()
                if restart:
                    app = self.app(module, app.config)
                    self.assertFalse(app._pending_orca)
                if manual:
                    await self.conflict(app, pane)
                    self.assertIsNone(await self.watch(app))
                    self.assertEqual(await self.send(app, "blocked"), bots.PAUSED)
                    self.assertFalse(self.runtime.rpc)
                    self.assertIn(turn.store_sid, self.disk(app)["pending_operations"])
                    await self.restore(app, pane)
                    self.assertTrue((await app._dispatch_ipc("status", {}))["ok"])
                if background:
                    self.assertEqual((await self.watch(app))[-1], pane)
                    self.assertFalse(app._pending_orca)
                    self.assertEqual(self.disk(app)["pending_operations"], {"other-session": other})
                self.assertFalse(self.writes())
                await self.fresh_once(app, pane)
                self.assertEqual(self.disk(app)["pending_operations"], {"other-session": other})
                self.assertEqual(page["queuedMessages"], [{"messageId": "other"}])

    async def test_rejected_without_turn_in_foreground(self):
        await self.rejected()

    async def test_rejected_without_turn_in_background(self):
        await self.rejected(background=True)

    async def test_rejected_without_turn_after_restart(self):
        await self.rejected(restart=True)

    async def test_rejected_only_after_manual_verification(self):
        await self.rejected(manual=True)

    async def test_rejected_in_restored_watcher_after_manual_verification(self):
        await self.rejected(manual=True, restart=True, background=True)

    async def conflicting_draft(self, *, restart=False, background=False, manual=False):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__):
                pane, turn, _ = await self.uncertain(app)
                original = self.disk(app)["pending_operations"]
                page = self.runtime.page(pane)
                op = turn.operation_id
                rejected = dict(sessionId=pane, clientOperationId=op, clientMessageId=op, dispatchState="rejected")
                draft = dict(
                    sessionId=pane, clientOperationId=op, dispatchState="accepted",
                    queuedMessageId="draft", keptAsQueuedMessageId="draft",
                )
                page.update(queuedMessages=[{"messageId": "draft"}], submissions=[rejected, draft])
                if restart:
                    app = self.app(module, app.config)
                if manual:
                    await self.conflict(app, pane)
                    self.assertIsNone(await self.watch(app))
                    self.assertFalse(self.runtime.rpc)
                    await self.restore(app, pane)
                    self.assertEqual(self.disk(app)["pending_operations"], original)
                    self.assertFalse(self.writes())
                for rows in ([rejected, draft], [draft, rejected]):
                    page["submissions"] = rows
                    self.reset_trace()
                    if background:
                        self.assertIsNone(await self.watch(app))
                        self.assertEqual(self.disk(app)["pending_operations"], original)
                    self.assertIn("未发送", await self.send(app, "blocked", files=("blocked.png",)))
                    methods = [method for _, method, _ in self.runtime.rpc]
                    self.assertLess(methods.index("agentSession.options"), methods.index("agentSession.history"))
                    self.assertEqual(self.disk(app)["pending_operations"], original)
                    self.assertFalse(self.writes())
                    self.assertEqual(page["queuedMessages"], [{"messageId": "draft"}])

                # Only the operation number changes. The unrelated draft must survive.
                draft["clientOperationId"] = "other"
                if background:
                    self.assertEqual((await self.watch(app))[-1], pane)
                    self.assertFalse(self.disk(app)["pending_operations"])
                    self.assertFalse(self.writes())
                await self.fresh_once(app, pane)
                self.assertFalse(self.disk(app)["pending_operations"])
                self.assertEqual(page["queuedMessages"], [{"messageId": "draft"}])

    async def test_operation_draft_conflicts_in_foreground(self):
        await self.conflicting_draft()

    async def test_operation_draft_conflicts_in_watcher_after_restart(self):
        await self.conflicting_draft(restart=True, background=True)

    async def test_operation_draft_conflicts_after_manual_verification(self):
        await self.conflicting_draft(manual=True, background=True)

    async def test_rejection_must_be_unambiguous(self):
        for app, module in self.channels():
            pane, turn, prompt = await self.uncertain(app)
            page = self.runtime.page(pane)
            original = self.disk(app)["pending_operations"]
            op = turn.operation_id
            rejected = {"clientMessageId": op, "dispatchState": "rejected"}
            accepted = dict(rejected, dispatchState="accepted")
            operation_only = {"clientOperationId": op, "dispatchState": "rejected"}
            cases = (
                ("nothing", [], []),
                ("different", [dict(rejected, clientMessageId=op + "-other")], []),
                ("mixed IDs", [dict(rejected, queuedMessageId="other")], []),
                ("different session", [dict(rejected, sessionId="other")], []),
                ("accepted", [accepted], []),
                ("conflict", [rejected, accepted], []),
                ("operation only", [operation_only], []),
                ("operation accepted", [rejected, dict(operation_only, dispatchState="accepted")], []),
                ("operation pending", [dict(operation_only, dispatchState="pending"), rejected], []),
                ("operation unknown", [rejected, dict(operation_only, dispatchState="unknown")], []),
                ("operation session", [dict(operation_only, sessionId="other"), rejected], []),
                ("operation message", [rejected, dict(operation_only, clientMessageId="other")], []),
                ("operation draft", [rejected, dict(operation_only, keptAsQueuedMessageId="draft")], []),
                ("incomplete", [rejected, {"queuedMessageId": op}], []),
                ("draft", [dict(rejected, keptAsQueuedMessageId="draft")], []),
                ("other draft", [rejected, {"keptAsQueuedMessageId": op}], []),
                ("queue", [rejected], [{"messageId": op}]),
                ("unknown queue", [rejected], None),
                ("turn reference", [dict(rejected, turnId="active")], []),
            )
            for name, rows, queue in cases:
                with self.subTest(channel=module.__name__, case=name):
                    page.update(submissions=rows, queuedMessages=queue)
                    self.assertIsNone(await self.watch(app))
                    self.assertIn("未发送", await self.send(app, "blocked"))
                    self.assertEqual(self.disk(app)["pending_operations"], original)
                    self.assertFalse(self.writes())
            page.update(submissions=[rejected], queuedMessages=[])
            record = self.runtime.push(pane, prompt, state="running", outcome=None, alias=True)
            for state in ("running", "completed", "interrupted"):
                with self.subTest(channel=module.__name__, state=state):
                    record.update(state=state)
                    app = self.app(module, app.config)
                    self.assertIsNone(await self.watch(app))
                    self.assertIn("未发送", await self.send(app, "blocked"))
                    self.assertEqual(self.disk(app)["pending_operations"], original)
                    self.assertFalse(self.writes())
            # Even with a matching terminal turn, the operation still has
            # contradictory submission states until the pending row goes.
            page["submissions"] = [accepted, dict(operation_only, dispatchState="pending")]
            self.assertIsNone(await self.watch(app))
            self.assertEqual(self.disk(app)["pending_operations"], original)
            self.assertFalse(self.writes())
            page["submissions"] = [accepted]
            await self.fresh_once(app, pane)
            self.assertFalse(self.disk(app)["pending_operations"])

    async def test_rejection_cannot_clear_newer_receipt_during_lookup(self):
        for app, module in self.channels():
            pane, turn, _ = await self.uncertain(app)
            page = self.runtime.page(pane)
            page["submissions"] = [{"clientMessageId": turn.operation_id, "dispatchState": "rejected"}]
            lookup = app._pending_record

            async def replace(*args):
                record = await lookup(*args)
                app.store.peer(PEER)["pending_operations"][turn.store_sid]["operation_id"] = "new"
                app.store.save()
                return record

            with patch.object(app, "_pending_record", replace), self.assertRaises(bots.VerificationLost):
                await self.watch(app)
            self.assertEqual(self.disk(app)["pending_operations"][turn.store_sid]["operation_id"], "new")
            self.assertFalse(self.writes())

    async def pipe_case(self, app, module, mode):
        pane = await self.seed(app)
        app.sender.send_text.reset_mock()
        seen = self.root / (module.__name__ + ".seen")
        program = (
            "import sys, time\n"
            "with open(sys.argv[1], 'wb', buffering=0) as f:\n"
            "    print('ready', flush=True)\n"
            "    f.write(sys.stdin.buffer.read())\n"
            "time.sleep(float(sys.argv[2]))\n"
            "print('{}')\n"
        )
        payload = b"test" * 262144 if mode == "large" else b"synthetic"
        delay = "10" if mode in ("after", "timeout") else "0"
        timeout = {"timeout": 0.3, "expired": 0}.get(mode, 3)
        original, spawn = module.native_call, asyncio.create_subprocess_exec
        events, children, registrations, writers = [], [], [], []

        async def adapter(binary, home, method, params, **kwargs):
            if method != "agentSession.send":
                return await original(binary, home, method, params, **kwargs)
            args = (sys.executable, "-I", "-c", program, str(seen), delay)
            reply = await orca.run_process(home, args, method, timeout, input_bytes=payload)
            if mode == "large":
                self.runtime.push(pane, params["body"]["blocks"][0]["text"])
                return {"ok": True, "value": {"clientMessageId": params["envelope"]["clientOperationId"]}}
            return reply

        def cancel(turn):
            events.append("cancel" if turn.dispatch.cancel() else "missed")

        async def launch(*args, **kwargs):
            proc = await spawn(*args, **kwargs)
            turn, = app._pending_orca.values()
            children.append((proc, turn))
            registrations.append(self.disk(app)["pending_operations"])
            await proc.stdout.readline()
            original_write = proc.stdin.write

            def write(data):
                writers.append(asyncio.current_task())
                events.append("write")
                if mode == "broken":
                    raise BrokenPipeError()
                return original_write(data)

            proc.stdin.write = write
            loop = asyncio.get_running_loop()

            def tick(count):
                if count == 1:
                    cancel(turn)
                else:
                    loop.call_soon(tick, count - 1)

            if mode == "spawn":
                loop.call_soon(cancel, turn)
            elif mode == "before":
                # Third callback hits the 3.10 wait_for child-task race.
                loop.call_soon(tick, 3)
            return proc

        with patch.object(module, "native_call", adapter), patch.object(asyncio, "create_subprocess_exec", launch):
            await self.send(app, "pipe", wait=False)
            if mode == "after":
                async with config.deadline(2):
                    while not seen.exists() or seen.stat().st_size < len(payload):
                        await asyncio.sleep(0.005)
                cancel(children[0][1])
            await self.drain(app)

        (proc, turn), = children
        expected = {turn.store_sid: app.store.receipt(turn)}
        self.assertEqual(registrations, [expected])
        self.assertIsNotNone(proc.returncode)
        pending = self.disk(app)["pending_operations"]
        data = seen.read_bytes()
        if mode in ("spawn", "before", "expired"):
            self.assertEqual(events, [] if mode == "expired" else ["cancel"])
            self.assertFalse(writers)
            self.assertEqual(data, b"")
            self.assertFalse(pending or app._pending_orca)
            app.sender.send_text.assert_awaited_once_with(PEER, bots.UNSENT)
        else:
            self.assertEqual(events, ["write", "cancel"] if mode == "after" else ["write"])
            self.assertEqual(writers, [turn.dispatch])
            self.assertEqual(data, b"" if mode == "broken" else payload)
            if mode == "large":
                self.assertEqual(proc.returncode, 0)
                self.assertFalse(pending or app._pending_orca)
                self.assertEqual(app.sender.send_text.await_args.args[1], "answer")
            else:
                self.assertTrue(turn.reconcile_only)
                self.assertEqual(pending, expected)
                app.sender.send_text.assert_awaited_once()
                self.assertEqual(app.sender.send_text.await_args.args, (PEER, bots.UNCONFIRMED))
                self.assertIn("未发送", await self.send(app, "blocked"))
                self.assertFalse(self.writes())
                self.assertEqual(self.disk(app)["pending_operations"], expected)
        return events, len(data), len(registrations), len(pending), proc.returncode

    async def pipes(self, mode):
        for app, module in self.channels():
            with self.subTest(channel=module.__name__, mode=mode):
                await self.pipe_case(app, module, mode)

    async def test_cancel_while_spawning(self):
        await self.pipes("spawn")

    async def test_cancel_before_pipe_write(self):
        await self.pipes("before")

    async def test_cancel_after_pipe_write(self):
        await self.pipes("after")

    async def test_expired_before_pipe_write(self):
        await self.pipes("expired")

    async def test_timeout_after_pipe_write(self):
        await self.pipes("timeout")

    async def test_unknown_after_pipe_write(self):
        await self.pipes("unknown")

    async def test_exception_during_pipe_write_keeps_receipt(self):
        await self.pipes("broken")

    async def test_large_pipe_write(self):
        await self.pipes("large")
