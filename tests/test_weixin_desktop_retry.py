"""Reproduce Orca desktop retry history using only synthetic, local transports."""

import copy
import unittest
from unittest.mock import patch

import test_operation_guard as operations
from test_qq_bridge import message
from test_qqbot import PEER

from orca_im_bridge import bots
from orca_im_bridge.weixin import bridge as wx


class DesktopRetryTests(unittest.IsolatedAsyncioTestCase):
    app = operations.OperationTests.app
    send = operations.OperationTests.send
    cleanup_tasks = operations.OperationTests.cleanup_tasks
    drain = operations.OperationTests.drain
    writes = operations.OperationTests.writes
    reset_trace = operations.OperationTests.reset_trace
    disk = operations.OperationTests.disk
    seed = operations.OperationTests.seed
    watch = operations.OperationTests.watch
    conflict = operations.OperationTests.conflict
    restore = operations.OperationTests.restore

    def setUp(self):
        operations.OperationTests.setUp(self)
        self.bridge = self.apps[0]

    async def reject(self, *, immediate=False, waiting=False):
        app = self.bridge
        self.pane = await self.seed(app)
        app.sender.send_text.reset_mock()
        page = self.page = self.runtime.page(self.pane)
        page.update(epoch="test-epoch", working=False)

        async def fail(sid, op, prompt):
            self.prompt, self.op = prompt, op
            original = message("orca:" + op, "user", prompt)
            page["items"].append(original)
            page["submissions"] = [{
                "dispatchState": "rejected", "clientMessageId": op, "keptAsQueuedMessageId": op,
                "rejection": {"kind": "startFailed"}, "payloadFingerprint": "opaque",
                "options": {"model": "gemini-demo"},
            }]
            page["queuedMessages"] = [{
                "messageId": op, "returnedRejection": {"kind": "startFailed"},
                "body": copy.deepcopy(original["body"]),
            }]
            if waiting:
                await self.send(app, "queued-before-failure", wait=False)
            if immediate:
                self.accept_retry()

        with patch.object(self.runtime, "on_send", fail):
            await self.send(app, "synthetic-private-input")
        if not immediate:
            self.assertIn("启动失败", str(app.sender.send_text.await_args_list))
            self.assertIn(self.op, str(self.disk(app)["pending_operations"]))
            self.assertNotIn("synthetic-private-input", str(self.disk(app)))
            app.sender.send_text.reset_mock()
        self.reset_trace()

    def accept_retry(self, state="completed", outcome="success"):
        p = self.page
        record = self.runtime.push(self.pane, self.prompt, text="verified-answer", state=state, outcome=outcome)
        self.item = p["items"][-1]
        p["queuedMessages"] = []
        p["submissions"].append({
            "dispatchState": "accepted", "clientMessageId": "desktop-op", "queuedMessageId": self.op,
            "providerItemId": record["userItemId"], "payloadFingerprint": "opaque",
            "options": {"model": "gemini-demo"},
        })
        return record

    def restart(self, **updates):
        self.bridge = self.app(wx, dict(self.bridge.config, **updates))
        return self.bridge

    def delivered(self, app):
        state = self.disk(app)
        return self.item["itemId"] in state["delivered_assistant_item_ids"][state["sessions"]["default"]]

    async def successful(self, *, restart=False):
        await self.reject()
        self.accept_retry()
        app = self.restart() if restart else self.bridge
        self.assertIsNotNone(await self.watch(app))
        self.assertFalse(app._pending_orca)
        self.assertFalse(self.disk(app)["pending_operations"])
        self.assertTrue(self.delivered(app))
        app.sender.send_text.assert_awaited_once_with(PEER, "verified-answer")
        self.assertIsNotNone(await self.watch(app))
        app.sender.send_text.assert_awaited_once()
        fresh = self.restart()
        self.assertIsNotNone(await self.watch(fresh))
        fresh.sender.send_text.assert_not_awaited()
        self.assertFalse(self.writes())

    async def test_prequeued_input_does_not_delete_returned_draft(self):
        await self.reject(waiting=True)
        self.assertTrue(self.page["queuedMessages"])
        self.assertTrue(self.disk(self.bridge)["pending_operations"])
        self.accept_retry()
        self.assertIsNotNone(await self.watch(self.bridge))
        self.assertTrue(self.delivered(self.bridge))

    async def test_stop_failed_draft_allows_next_input(self):
        await self.reject()
        self.assertIn("已结束", await self.send(self.bridge, "/stop"))
        self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.queuedMessageDelete"])
        self.assertFalse(self.disk(self.bridge)["pending_operations"])
        self.assertEqual(await self.send(self.bridge, "fresh"), "answer")

    async def test_stop_never_touches_desktop_retry_across_pages(self):
        await self.reject()
        active = self.accept_retry(state="running", outcome=None)
        p = self.page
        p.update(liveCursor={"epoch": "test-epoch", "sequence": 100})
        self.runtime.old_pages[self.pane] = dict(
            p, items=p["items"][:-3], submissions=p["submissions"][:1], hasOlder=False
        )
        p.update(items=p["items"][-3:], submissions=p["submissions"][1:],
                 hasOlder=True, window={"nextCursor": {"before": 8}})
        self.assertIn("无法确认", await self.send(self.bridge, "/stop"))
        self.assertFalse(self.writes())
        self.assertEqual(active["state"], "running")
        active.update(state="completed", outcome="success")
        self.assertIsNotNone(await self.watch(self.bridge))
        self.assertFalse(self.disk(self.bridge)["pending_operations"])

    async def test_superseded_retry_can_retire_without_resending(self):
        await self.reject()
        turn, = self.bridge._pending_orca.values()
        turn.superseded = turn.reconcile_only = True
        self.accept_retry()
        self.assertIsNotNone(await self.watch(self.bridge))
        self.assertFalse(self.disk(self.bridge)["pending_operations"])
        self.assertFalse(self.writes())
        self.bridge.sender.send_text.assert_not_awaited()

    async def test_live_verified_desktop_success_once(self):
        await self.successful()

    async def test_restart_verified_desktop_success_once(self):
        await self.successful(restart=True)

    async def test_long_retry_requires_consistent_pagination(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        page = self.page
        page.update(liveCursor={"epoch": "test-epoch", "sequence": 100})
        older = self.runtime.old_pages[self.pane] = dict(page, items=page["items"][:-1], fence=4)
        page.update(items=[self.item], submissions=[], hasOlder=True, window={"nextCursor": {"before": 8}})
        self.assertIsNone(await self.watch(app))
        app.sender.send_text.assert_not_awaited()
        older["fence"] = page["fence"]
        self.assertIsNotNone(await self.watch(app))
        app.sender.send_text.assert_awaited_once_with(PEER, "verified-answer")
        self.assertTrue(self.delivered(app))
        self.assertFalse(self.writes())

    async def test_desktop_retry_with_stream_restart_keeps_only_verified_answer(self):
        await self.reject()
        self.accept_retry()
        page = self.page
        record = page["items"][-2]
        scope = f"legacy:antigravity:{self.pane}:turn-lifecycle%3Ap%3A11111111-1111-1111-1111-111111111111%3Aprompt"
        record["itemId"] = page["latestTurn"]["itemId"] = scope
        self.item.update(turnScope={"turnItemId": scope}, sequence=6, observedAt=4000)
        partial = message("partial", "assistant", "partial text", scope=scope)
        partial.update(sequence=3, observedAt=1000)
        boundary = {
            "itemId": "split", "turnScope": {"turnItemId": scope}, "sequence": 4, "observedAt": 3000,
            "body": {"kind": "status", "providerFrame": {"kind": "reply-boundary"}},
        }
        page["items"][-1:-1] = [partial, boundary]
        with patch.object(wx.stream_retry, "_confirmed", return_value=({"partial"}, set())) as proof:
            self.assertIsNotNone(await self.watch(self.bridge))
            proof.assert_called_once()
        self.bridge.sender.send_text.assert_awaited_once_with(PEER, "verified-answer")
        self.assertTrue(self.delivered(self.bridge))
        self.assertFalse(self.writes())

    async def test_fast_desktop_retry_before_foreground_poll(self):
        await self.reject(immediate=True)
        app = self.bridge
        app.sender.send_text.assert_awaited_once_with(PEER, "verified-answer")
        self.assertTrue(self.delivered(app))
        self.assertFalse(self.disk(app)["pending_operations"])

    async def test_fresh_input_after_success_does_not_stop_or_repeat_it(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        self.assertEqual(await self.send(app, "only-fresh"), "answer")
        self.assertEqual([r.args[1] for r in app.sender.send_text.await_args_list], ["verified-answer", "answer"])
        self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])
        self.assertNotIn("synthetic-private-input", self.runtime.sent()[0][2])

    async def test_running_retry_blocks_new_work_without_cancel(self):
        await self.reject()
        active = self.accept_retry(state="running", outcome=None)
        app = self.bridge
        self.assertIsNone(await self.watch(app))
        self.assertIn("未发送", await self.send(app, "blocked"))
        self.assertFalse(self.writes())
        self.assertTrue(self.disk(app)["pending_operations"])
        active.update(state="completed", outcome="success")
        self.assertIsNotNone(await self.watch(app))
        self.assertTrue(self.delivered(app))

    async def test_interrupted_retry_retired_without_delivery(self):
        await self.reject()
        self.accept_retry(state="interrupted", outcome="cancellation")
        app = self.bridge
        self.assertIsNotNone(await self.watch(app))
        self.assertFalse(self.disk(app)["pending_operations"])
        app.sender.send_text.assert_not_awaited()
        self.assertFalse(self.writes())

    async def test_pre_upgrade_completed_receipt_just_retires(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        receipt, = app.store.peer(PEER)["pending_operations"].values()
        del receipt["retry_binding"]
        app.store.save()
        app = self.restart()
        self.assertIsNotNone(await self.watch(app))
        app.sender.send_text.assert_not_awaited()
        self.assertFalse(self.disk(app)["pending_operations"])
        self.assertFalse(self.delivered(app))
        self.assertFalse(self.writes())
        self.assertFalse(await app._read_async_replies(self.pane, page=self.page))

    async def test_expired_retry_does_not_publish(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        with patch.object(wx, "TURN_TIMEOUT_SECONDS", 0):
            self.assertIsNotNone(await self.watch(app))
        self.assertFalse(self.disk(app)["pending_operations"])
        self.assertFalse(self.delivered(app))
        app.sender.send_text.assert_not_awaited()

    async def test_wrong_account_or_epoch_cannot_publish(self):
        await self.reject()
        self.accept_retry()
        for name, epoch in (("different", "test-epoch"), ("account", "another")):
            app = self.restart(account_id=name)
            self.page["epoch"] = epoch
            self.assertIsNone(await self.watch(app))
            self.assertTrue(self.disk(app)["pending_operations"])
            app.sender.send_text.assert_not_awaited()
        self.assertFalse(self.writes())

    async def test_model_conflict_blocks_delivery(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        await self.conflict(app, self.pane)
        self.assertIsNone(await self.watch(app))
        app.sender.send_text.assert_not_awaited()
        self.assertFalse(self.writes())

    async def test_only_unchanged_self_owned_failed_card_can_be_withdrawn(self):
        await self.reject()
        app = self.bridge
        self.assertIsNone(await self.watch(app))
        self.assertFalse(self.writes())
        queue = self.page["queuedMessages"]
        queue.append({"messageId": "other"})
        original = queue[0]
        queue[0] = dict(original, body=message("x", "user", "edited")["body"])
        self.assertIn("未发送", await self.send(app, "blocked"))
        self.assertFalse(self.writes())
        queue[0] = original
        self.assertEqual(await self.send(app, "fresh"), "answer")
        self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.queuedMessageDelete", "agentSession.send"])
        self.assertEqual(self.page["queuedMessages"], [{"messageId": "other"}])
        self.assertNotIn("synthetic-private-input", self.runtime.sent()[0][2])
        self.assertFalse(self.disk(app)["pending_operations"])

    async def test_restarted_fresh_input_retires_only_own_unchanged_card(self):
        await self.reject()
        app = self.restart()
        self.assertEqual(await self.send(app, "fresh"), "answer")
        self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.queuedMessageDelete", "agentSession.send"])
        self.assertNotIn("synthetic-private-input", self.runtime.sent()[0][2])

    async def test_ambiguous_send_receipt_does_not_duplicate_or_mark_delivered(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        app.sender.send_text.side_effect = TimeoutError()
        await self.watch(app)
        self.assertFalse(self.delivered(app))
        app.sender.send_text.assert_awaited_once()
        fresh = self.restart()
        await self.watch(fresh)
        fresh.sender.send_text.assert_not_awaited()
        self.assertFalse(self.writes())

    async def test_no_publish_until_durable_claim_and_no_repeat_after_crash(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        save = app.store.save

        def fail_claim():
            if app.store.peer(PEER).get("weixin_retry_claims"):
                raise OSError("disk unavailable")
            save()

        with patch.object(app.store, "save", fail_claim):
            with self.assertRaises(OSError):
                await self.watch(app)
        app.sender.send_text.assert_not_awaited()
        self.assertTrue(self.disk(app)["pending_operations"])

        async def lost(*args):
            raise KeyboardInterrupt()

        app.sender.send_text.side_effect = lost
        with self.assertRaises(KeyboardInterrupt):
            await self.watch(app)
        app.sender.send_text.assert_awaited_once()
        fresh = self.restart()
        self.assertIsNotNone(await self.watch(fresh))
        fresh.sender.send_text.assert_not_awaited()
        self.assertFalse(self.disk(fresh)["pending_operations"])
        self.assertFalse(self.writes())

    async def test_conflicting_or_forged_retries_remain_pending(self):
        await self.reject()
        self.accept_retry()
        app = self.bridge
        original = copy.deepcopy(self.page)
        cases = (
            lambda p: p["submissions"][-1].update(providerItemId="unrelated"),
            lambda p: p["submissions"][-1].update(clientMessageId=self.op),
            lambda p: p["submissions"][-1].update(queuedMessageId="unrelated"),
            lambda p: p["submissions"][-1].update(sessionId="other"),
            lambda p: p["submissions"][-1].update(options={"model": "other"}),
            lambda p: p["submissions"][-1].update(payloadFingerprint="other"),
            lambda p: p["submissions"].append(dict(p["submissions"][-1], clientMessageId="third")),
            lambda p: p["submissions"].append({"clientOperationId": self.op, "dispatchState": "pending"}),
            lambda p: p["queuedMessages"].append({"messageId": self.op}),
            lambda p: p["items"][-3]["body"].update(blocks=[{"type": "text", "text": self.prompt + "extra"}]),
            lambda p: p["items"][-1]["turnScope"].update(turnItemId="other"),
            lambda p: p["items"].pop(-4),
            lambda p: p["items"].append(message("copied", "user", self.prompt)),
        )
        for index, change in enumerate(cases):
            with self.subTest(index=index):
                self.page.update(copy.deepcopy(original))
                change(self.page)
                self.assertIsNone(await self.watch(app))
                self.assertTrue(self.disk(app)["pending_operations"])
                app.sender.send_text.assert_not_awaited()
        self.assertFalse(self.writes())
