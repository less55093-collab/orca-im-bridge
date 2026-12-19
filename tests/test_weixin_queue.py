"""WeChat queue, media and explicit stop regressions. No live credentials or gateways."""

import asyncio
import unittest
from unittest.mock import patch

import test_bot_receipts as fixtures
from test_qqbot import OTHER, PEER

from orca_im_bridge import bots
from orca_im_bridge.weixin import bridge as wx


class WeixinQueueTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.ReceiptTests.setUp
    app = fixtures.ReceiptTests.app
    send = fixtures.ReceiptTests.send
    drain = fixtures.ReceiptTests.drain
    cleanup_tasks = fixtures.ReceiptTests.cleanup_tasks
    writes = fixtures.ReceiptTests.writes
    park = fixtures.ReceiptTests.park

    async def running(self, app):
        ready = asyncio.Event()
        details = {}

        async def start(sid, op, text):
            record = self.runtime.push(sid, text, state="running", outcome=None, text="first-reply")
            details.update(record=record, op=op, sid=sid)
            ready.set()

        with patch.object(self.runtime, "on_send", start):
            await self.send(app, "first", wait=False)
            await asyncio.wait_for(ready.wait(), 1)
        return details

    async def test_media_caption_extends_text_window_and_joins_one_prompt(self):
        app = self.apps[0]
        with patch.object(wx, "MEDIA_DEBOUNCE_SECONDS", 0.1):
            await self.send(app, "", files=("photo.png",), wait=False)
            await asyncio.sleep(0.025)
            self.assertFalse(self.writes())
            deadline = app._debounce_batches[PEER][0].ready_at
            await self.send(app, "caption", wait=False)
            self.assertEqual(app._debounce_batches[PEER][0].ready_at, deadline)
            await self.drain(app)
        self.assertEqual(len(self.runtime.sent()), 1)
        prompt = self.runtime.sent()[0][2]
        self.assertIn("photo.png", prompt)
        self.assertEqual(prompt.count("caption"), 1)

    async def test_fifo_while_running_and_no_model_or_session_change(self):
        app = self.apps[0]
        running = await self.running(app)
        await self.send(app, "second", wait=False)
        await asyncio.sleep(0.025)
        await self.send(app, "third", wait=False)
        await asyncio.sleep(0.025)
        self.assertEqual(len(app._debounce_batches[PEER]), 2)
        self.assertEqual(await self.send(app, "/b 工作 助手", wait=False), bots.BUSY)
        self.assertFalse((await app._dispatch_ipc("switch_model", {"model": "default"}))["ok"])
        self.assertFalse((await app._dispatch_ipc("clear", {}))["ok"])
        await self.send(app, "/new", wait=False)
        await self.send(app, "/status", wait=False)
        await asyncio.sleep(0.03)
        self.assertIn("待发送**：2", str(app.sender.send_text.await_args_list))
        self.assertEqual(len(self.runtime.sent()), 1)
        running["record"].update(state="completed", outcome="success")
        await self.drain(app)
        self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"] * 3)
        self.assertEqual([s for _, s, _ in self.runtime.sent()], [running["sid"]] * 3)
        self.assertEqual([t.splitlines()[-1] for _, _, t in self.runtime.sent()], ["first", "second", "third"])
        self.assertFalse(app._debounce_batches or app._pending_orca or app._foreground)

    async def test_stop_clears_sealed_and_unsealed_and_cancels_only_our_turn(self):
        app = self.apps[0]
        active = await self.running(app)
        other = self.runtime.push(active["sid"], "unrelated", state="running", outcome=None)
        await self.send(app, "sealed", wait=False)
        await asyncio.sleep(0.025)
        with patch.object(wx, "MEDIA_DEBOUNCE_SECONDS", 0.5):
            await self.send(app, "waiting", files=("do-not-send.jpg",), wait=False)
        self.assertEqual(len(app._debounce_batches[PEER]), 2)

        async def cancel(sid, operation, turn_id):
            self.assertEqual(turn_id, active["record"]["turnId"])
            active["record"].update(state="interrupted", outcome="cancellation")

        with patch.object(self.runtime, "on_cancel", cancel), patch.object(wx, "INTERRUPT_POLL_SECONDS", 0.001):
            notice = await self.send(app, "/stop")
        self.assertIn("已清除 2 条", notice)
        self.assertIn("已结束", notice)
        self.assertEqual(other["state"], "running")
        self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send", "agentSession.cancel"])
        self.assertFalse(app._pending_orca or app._foreground or app._interrupt_tasks or app._debounce_batches)
        self.assertNotIn("first-reply", str(app.sender.send_text.await_args_list))
        self.assertEqual(await self.send(app, "after"), "answer")
        self.assertNotRegex(self.runtime.sent()[-1][2], "sealed|waiting|do-not-send")

    async def test_no_auto_cancel_after_timeout_and_no_orphan_stop_after_detach(self):
        app = self.apps[0]
        old = await self.park(app, wx)
        self.assertIn("未发送", await self.send(app, "do-not-withdraw"))
        self.assertFalse(self.writes())
        await self.send(app, "/new")
        self.assertIn("没有正在执行", await self.send(app, "/stop"))
        self.assertEqual(await self.send(app, "new-work"), "answer")
        self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])
        self.assertNotEqual(self.runtime.sent()[0][1], old["native"])
        self.assertEqual(self.runtime.page(old["native"])["queuedMessages"], [{"messageId": old["operation"]}])

    async def test_only_standalone_owner_stop_and_no_native_send_before_debounce(self):
        app = self.apps[0]
        with patch.object(wx, "TURN_DEBOUNCE_SECONDS", 0.4):
            await self.send(app, "pending", wait=False)
            await self.send(app, "/stop", peer=OTHER, wait=False)
            await self.send(app, "/stop later", wait=False)
            await self.send(app, "/stop", files=("pic.jpg",), wait=False)
            self.assertEqual(len(app._debounce_batches[PEER]), 1)
            self.assertIn("已清除 1 条", await self.send(app, "/STOP"))
        self.assertFalse(app._debounce_batches or self.writes())
        self.assertIn("/stop", await self.send(app, "/help"))

    async def test_stop_never_cancels_retry_with_rejected_operation_id(self):
        app = self.apps[0]
        old = await self.park(app, wx)
        page = self.runtime.page(old["native"])
        page["queuedMessages"].clear()
        page["submissions"].append({"clientMessageId": old["operation"], "dispatchState": "rejected"})
        self.runtime.push(old["native"], old["prompt"], state="running", outcome=None)
        self.assertIn("无法确认", await self.send(app, "/stop"))
        self.assertFalse(self.writes())
        self.assertTrue(app._pending_orca)

    async def test_stop_while_lookup_is_pending_drops_model_prompt(self):
        app = self.apps[0]
        ready, release = asyncio.Event(), asyncio.Event()
        create = app._create_session

        async def slow(spec):
            ready.set()
            await release.wait()
            return await create(spec)

        with patch.object(app, "_create_session", slow):
            await self.send(app, "/new default held", wait=False)
            await asyncio.wait_for(ready.wait(), 1)
            await self.send(app, "cross-session", wait=False)
            await self.send(app, "/stop", wait=False)
            release.set()
            await self.drain(app)
        self.assertFalse(self.writes())
        self.assertEqual(await self.send(app, "fresh"), "answer")
        self.assertNotRegex(self.runtime.sent()[0][2], "held|cross-session")

    async def test_followup_joins_explicit_stop_and_repeated_stop_cancels_once(self):
        app = self.apps[0]
        active = await self.running(app)
        stopping, release = asyncio.Event(), asyncio.Event()

        async def cancel(sid, operation, turn_id):
            stopping.set()
            await release.wait()
            active["record"].update(state="interrupted", outcome="cancellation")

        with patch.object(self.runtime, "on_cancel", cancel), patch.object(wx, "INTERRUPT_POLL_SECONDS", 0.001):
            await self.send(app, "/stop", wait=False)
            await asyncio.wait_for(stopping.wait(), 1)
            await self.send(app, "/stop", wait=False)
            await self.send(app, "next-question", wait=False)
            await asyncio.sleep(0.04)
            self.assertEqual(len(self.runtime.sent()), 1)
            release.set()
            await self.drain(app)
        self.assertEqual(
            [op for _, op, _ in self.writes()], ["agentSession.send", "agentSession.cancel", "agentSession.send"]
        )
        self.assertTrue(self.runtime.sent()[-1][2].endswith("next-question"))

    async def test_stopped_before_dispatch_does_not_requeue_body(self):
        app = self.apps[0]
        started = asyncio.Event()

        async def hold(*args, **kwargs):
            started.set()
            await asyncio.Event().wait()

        with patch.object(app.bots, "session_for", hold):
            await self.send(app, "discard", files=("held.png",), wait=False)
            await asyncio.wait_for(started.wait(), 1)
            await self.send(app, "/stop")
        self.assertFalse(self.writes())
        self.assertEqual(await self.send(app, "fresh"), "answer")
        self.assertEqual(len(self.runtime.sent()), 1)
        self.assertNotRegex(self.runtime.sent()[0][2], "discard|held.png")

    async def test_bursts_preserve_media_deadlines_and_fifo_backlog(self):
        app = self.apps[0]
        first = await self.running(app)
        with (
            patch.object(wx, "TURN_DEBOUNCE_SECONDS", 0.01),
            patch.object(wx, "MEDIA_DEBOUNCE_SECONDS", 0.08),
            patch.object(wx, "MAX_BATCH_SECONDS", 0.08),
        ):
            for i in range(3):
                await self.send(app, "", files=(f"img{i}.png",), wait=False)
                await self.send(app, f"caption{i}", wait=False)
            batches = app._debounce_batches[PEER]
            self.assertEqual([len(batch.events) for batch in batches], [2, 2, 2])
            self.assertEqual(sum(batch.task is not None for batch in batches), 1)
            await asyncio.sleep(0.11)
            self.assertEqual(len(self.runtime.sent()), 1)
        first["record"].update(state="completed", outcome="success")
        await self.drain(app)
        sent = self.runtime.sent()
        self.assertEqual(len(sent), 4)
        for i, (_, _, text) in enumerate(sent[1:]):
            self.assertIn(f"img{i}.png", text)
            self.assertIn(f"caption{i}", text)
            self.assertEqual(text.count("caption"), 1)

    async def test_stop_refuses_unverifiable_record(self):
        app = self.apps[0]
        old = await self.park(app, wx)
        page = self.runtime.page(old["native"])
        page["queuedMessages"].clear()
        self.runtime.push(old["native"], old["prompt"], state="unverifiable", outcome=None)
        self.assertIn("无法确认", await self.send(app, "/stop"))
        self.assertTrue(app._pending_orca)
        self.assertFalse(self.writes())
