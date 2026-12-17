"""Menu and dispatch receipts at real gateway boundaries, with offline transports."""

import asyncio
import contextlib
import json
import unittest
from unittest.mock import AsyncMock, patch

import test_bot_routing as routing
from test_qqbot import PEER

from orca_im_bridge import bots
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.qq.qqbot import QQError
from orca_im_bridge.weixin import bridge as wx
from orca_im_bridge.weixin import ilink


class ReceiptTests(unittest.IsolatedAsyncioTestCase):
    setUp = routing.RoutingTests.setUp
    app = routing.RoutingTests.app
    send = routing.RoutingTests.send
    cleanup_tasks = routing.RoutingTests.cleanup_tasks
    drain = routing.RoutingTests.drain
    gateway = routing.RoutingTests.gateway
    writes = routing.RoutingTests.writes

    async def burst(self, app, *texts):
        """Admit the entire batch before any event can finish delivery."""
        if hasattr(app, "wx"):
            client = app.wx
            messages = [
                {
                    "from_user_id": PEER,
                    "message_id": str(n),
                    "item_list": [{"type": ilink.ITEM_TEXT, "text_item": {"text": text}}],
                }
                for n, text in enumerate(texts, 501)
            ]

            async def respond(*args, **kwargs):
                client._running = False
                return {"ret": 0, "msgs": messages}

            with (
                patch.object(client, "_running", True),
                patch.object(client, "_poll_session", object()),
                patch.object(client, "_fetch_typing_ticket", AsyncMock()),
                patch.object(ilink, "_api_post", respond),
            ):
                await client._poll_loop()
                await asyncio.gather(*list(client._inbound_tasks))
        else:
            for n, text in enumerate(texts, 501):
                app.qq._admit(
                    "C2C_MESSAGE_CREATE", {"author": {"user_openid": PEER}, "id": str(n), "content": text}
                )
            consumer = asyncio.create_task(app.qq._consume())
            try:
                await asyncio.wait_for(app.qq._events.join(), 2)
            finally:
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)
        await self.drain(app)

    def no_switch(self, app):
        self.assertTrue(app.store.original(PEER))
        self.assertFalse(self.runtime.launches())
        self.assertFalse(any(args[:2] == ("chat", "rename") for _, args in self.runtime.commands))
        self.assertFalse(self.writes())
        self.assertNotIn(PEER, app.store.routes)

    async def menus(self):
        for app in self.apps:
            self.assertIn("2. 工作 助手", await self.send(app, "/bot"))

    async def test_no_menu_at_arrival_cannot_borrow_one_from_same_poll(self):
        for app in self.apps:
            await self.burst(app, "/bot", "/b ２ secret")
            self.assertIn("/bot", app.sender.send_text.await_args.args[1])
            self.no_switch(app)

    async def test_changed_number_across_batch_then_complete_refresh(self):
        await self.menus()
        self.runtime.add("Bravo", "b")
        for app in self.apps:
            await self.burst(app, "/bot", "/bot 2 old")
            self.no_switch(app)
            self.assertIn("2. Bravo", app.sender.send_text.await_args_list[-2].args[1])
            self.assertIn("/bot", app.sender.send_text.await_args.args[1])
        for app in self.apps:
            self.assertEqual(await self.send(app, "/b 2 fresh"), "answer")
            home, _, prompt = self.runtime.sent()[-1]
            self.assertEqual(home, self.runtime.trees[2]["path"])
            self.assertTrue(prompt.endswith("fresh"))
            self.assertNotIn("old", prompt)

    async def test_equal_number_still_requires_completed_refresh_before_arrival(self):
        await self.menus()
        for app in self.apps:
            await self.burst(app, "/bot", "/b 2 early")
            self.no_switch(app)
        for app in self.apps:
            self.assertEqual(await self.send(app, "/b 2 after"), "answer")
            self.assertEqual(self.runtime.sent()[-1][0], self.runtime.trees[1]["path"])

    async def test_in_flight_refresh_cannot_reinterpret_gateway_number(self):
        await self.menus()
        self.runtime.add("Bravo", "c")
        for app in self.apps:
            started, release = asyncio.Event(), asyncio.Event()

            async def hold(peer, text, started=started, release=release):
                if text.startswith("本机 Bot"):
                    started.set()
                    await release.wait()
                return ["id"]

            with patch.object(app.sender, "send_text", side_effect=hold):
                async with self.gateway(app) as (submit, flush):
                    submit("/bot")
                    await asyncio.wait_for(started.wait(), 1)
                    submit("/b 2 old")
                    await asyncio.sleep(0.01)
                    release.set()
                    await flush()
                self.assertIn("/bot", app.sender.send_text.await_args.args[1])
                self.no_switch(app)

    async def test_partial_menu_requires_full_retry_from_chunk_one(self):
        await self.menus()
        self.runtime.add("Bravo", "c")
        for i in range(42):
            self.runtime.add(f"助手{i}" + "文" * 46, "c")
        for app in self.apps:
            client = app.sender
            weixin = hasattr(app, "wx")
            parts = []

            async def post(*args, parts=parts, weixin=weixin, **kwargs):
                part = kwargs["chunk"] if weixin else args[1]["content"]
                parts.append(part)
                if len(parts) == 2:
                    raise TimeoutError() if weixin else QQError("mock failed")
                return "receipt"

            with contextlib.ExitStack() as patches:
                patches.enter_context(
                    patch.object(client, "send_text", type(client).send_text.__get__(client))
                )
                patches.enter_context(
                    patch.object(client, "_send_text_chunk" if weixin else "_post_message", post)
                )
                if weixin:
                    patches.enter_context(patch.object(client, "_send_chunk_delay_seconds", 0))
                await self.send_without_mock(app, "/bot")
                self.assertIn("2. Bravo", parts[0])
                self.assertGreaterEqual(len(parts), 2)
                await self.burst(app, "/b 2 ambiguous")
                self.no_switch(app)
                self.assertIn("/bot", parts[-1])
                offset = len(parts)
                await self.send_without_mock(app, "/bot")
                self.assertEqual(parts[offset : offset + 2], parts[:2])
        for app in self.apps:
            self.assertEqual(await self.send(app, "/b 2 confirmed"), "answer")
            self.assertEqual(self.runtime.sent()[-1][0], self.runtime.trees[2]["path"])

    async def send_without_mock(self, app, text):
        if hasattr(app, "wx"):
            await app.accept(ilink.InboundWeixinMessage(PEER, PEER, "dm", "id", text, [], [], 0))
        else:
            await app.accept(qq.InboundQQMessage(PEER, "id", text))

    async def test_lost_receipt_or_cancellation_invalidates_old_number_not_explicit_name(self):
        await self.menus()
        self.runtime.add("Bravo", "c")
        for app in self.apps:
            for failure in (TimeoutError(), [], asyncio.CancelledError()):
                with patch.object(app.sender, "send_text", side_effect=[failure, ["notice"]]):
                    if isinstance(failure, asyncio.CancelledError):
                        with self.assertRaises(asyncio.CancelledError):
                            await self.send(app, "/bot")
                    else:
                        await self.send(app, "/bot")
                self.assertIn("/bot", await self.send(app, "/b 2 stale"))
                self.no_switch(app)
                if not isinstance(failure, asyncio.CancelledError):
                    await self.send(app, "/bot")
        for app in self.apps:
            self.assertEqual(await self.send(app, '/b "工作 助手" explicit'), "answer")
            self.assertEqual(self.runtime.sent()[-1][0], self.runtime.trees[1]["path"])

    async def test_model_refresh_also_protects_buffered_and_uncertain_numbers(self):
        for app in self.apps:
            await self.send(app, "/model")
            await self.burst(app, "/model", "/new 1 early")
            self.assertIn("/model", app.sender.send_text.await_args.args[1])
            self.no_switch(app)
            with patch.object(app.sender, "send_text", side_effect=[TimeoutError(), ["error"]]):
                await self.send(app, "/m")
            self.assertIn("/model", await self.send(app, "/m 1 private"))
            self.no_switch(app)
        for app in self.apps:
            await self.send(app, "/m")
            self.assertEqual(await self.send(app, "/m 1 fresh"), "answer")

    async def test_special_legacy_names_use_raw_identity_and_safe_labels(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            for index, name in enumerate(("工作\u3000助手", "开发👩\u200d💻", "中文←助手", "Dev & Ops")):
                r.rows[0]["name"] = r.trees[0]["bot"] = name
                cfg = dict(app.config, bot_name=name)
                cfg.pop("bot_id", None)
                sid = f"legacy-{index}"
                r.seed(sid)
                module.atomic_json_write(
                    app.store.path,
                    {"peers": {PEER: {"active_model": "default", "sessions": {"default": sid}}}},
                )
                fresh = self.app(module, cfg)
                self.assertEqual(await self.send(fresh, "hello"), "answer")
                self.assertEqual(r.sent()[-1][1], r.chats[sid])
                menu = await self.send(fresh, "/bot")
                self.assertEqual(menu.count("←"), 1)
                self.assertIn(bots.display_name(name) + " ← 当前", menu)
                self.assertIn("工作 助手", menu)
                self.assertNotIn("\u200d", menu)
                self.assertNotIn("\u3000", menu)
                self.assertEqual(await self.send(fresh, f'/bot "{name}" direct'), "answer")
                self.assertEqual(r.sent()[-1][1], r.chats[sid])
        self.assertNotEqual(bots.display_name("←"), bots.display_name(r"\u2190"))

    async def test_explicit_chat_owner_mismatch_and_optional_omissions(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            for owner in ("Alpha", {"id": "private-id-1", "name": "Alpha"}):

                async def conflicting(*args, owner=owner, **kwargs):
                    res = await r.process(*args, **kwargs)
                    if args[1][1:3] == ("bot", "chats"):
                        res["result"]["bot"] = owner
                    return res

                with patch.object(module, "run_process", conflicting):
                    self.assertIn("保留", await self.send(app, "/b 工作 助手 secret"))
                self.assertTrue(app.store.original(PEER))
                self.assertFalse(self.writes())
        for app in self.apps:
            self.assertEqual(await self.send(app, "/b 工作 助手 safe"), "answer")

    async def test_handoff_rejects_each_explicit_read_conflict_but_allows_missing_metadata(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            await self.send(app, "/b 工作 助手")
            for key in ("orcaSessionId", "worktreeId", "botId"):

                async def bad_read(*args, key=key, **kwargs):
                    result = await r.process(*args, **kwargs)
                    if args[1][1:3] == ("agent", "read"):
                        result["result"][key] = "other"
                    return result

                with patch.object(module, "run_process", bad_read):
                    self.assertEqual(await self.send(app, "/m codex question"), "answer")
                    self.assertNotIn("prior context", r.sent()[-1][2])
                self.assertEqual(await self.send(app, "/m default allowed"), "answer")
                self.assertIn("prior context", r.sent()[-1][2])

    async def park(self, app, module):
        r = self.runtime
        saved = {}

        async def park_message(sid, operation, prompt):
            saved.update(
                native=sid, operation=operation, prompt=prompt, disk=json.loads(app.store.path.read_bytes())
            )
            r.page(sid)["queuedMessages"] = [{"messageId": operation}]

        with patch.object(module, "TURN_TIMEOUT_SECONDS", 0.055), patch.object(r, "on_send", park_message):
            await self.send(app, "unsettled-secret", files=("private-image.jpg",))
        disk = saved["disk"]
        state = disk["peers"][PEER]
        if not app.store.original(PEER):
            route = disk["bot_routes"][PEER]
            state = route["others"][route["active"]]["state"]
        record = state["pending_operations"]
        self.assertIn(saved["operation"], str(record))
        self.assertNotIn("unsettled-secret", str(record))
        self.assertNotIn("private-image.jpg", str(record))
        r.rpc.clear()
        return saved

    async def test_restart_requires_matching_completion_not_just_an_empty_queue(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            saved = await self.park(app, module)
            fresh = self.app(module, app.config)
            self.assertFalse(fresh._pending_orca)
            self.assertIn("/new", await self.send(fresh, "/bot 工作 助手 private"))
            self.assertEqual(len(r.page(saved["native"])["queuedMessages"]), 1)
            await self.send(fresh, "must not overwrite")
            self.assertFalse((await fresh._dispatch_ipc("clear", {}))["ok"])
            self.assertFalse(self.writes())
            r.page(saved["native"])["queuedMessages"].clear()
            r.push(saved["native"], "unrelated completion")
            self.assertIn("/new", await self.send(fresh, "/b 工作 助手 still blocked"))
            self.assertFalse(self.writes())
            r.push(saved["native"], saved["prompt"])
            self.assertEqual(await self.send(fresh, "/b 工作 助手 recovered"), "answer")
            self.assertEqual([m for _, m, _ in self.writes()], ["agentSession.send"])
            self.assertEqual(r.sent()[-1][0], r.trees[1]["path"])
            self.assertFalse(json.loads(fresh.store.path.read_bytes())["peers"][PEER]["pending_operations"])

    async def test_explicit_new_after_restart_detaches_without_deleting_old_queue(self):
        for app, module in zip(self.apps, (wx, qq)):
            saved = await self.park(app, module)
            fresh = self.app(module, app.config)
            await self.send(fresh, "/new")
            self.assertEqual(await self.send(fresh, "/b 工作 助手 next"), "answer")
            self.assertEqual(len(self.runtime.page(saved["native"])["queuedMessages"]), 1)
            self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])

    async def test_switched_bot_restart_checks_correct_pane_and_recovers(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            await self.send(app, "/bot 工作 助手")
            saved = await self.park(app, module)
            fresh = self.app(module, app.config)
            self.assertIn("/new", await self.send(fresh, "/b Alpha blocked"))
            self.assertFalse(self.writes())
            self.assertTrue(r.rpc)
            self.assertEqual({h for h, _, _ in r.rpc}, {r.trees[1]["path"]})
            r.page(saved["native"])["queuedMessages"].clear()
            r.push(saved["native"], saved["prompt"], state="interrupted", outcome="cancellation")
            self.assertEqual(await self.send(fresh, "/b Alpha recovered"), "answer")
            self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])
            self.assertEqual(r.sent()[-1][0], r.trees[0]["path"])

    async def test_no_native_send_unless_the_pending_record_is_durable(self):
        for app in self.apps:
            await self.send(app, "initial")
            self.runtime.rpc.clear()
            save = app.store.save

            def fail_pending(save=save, app=app):
                if app.store.peer(PEER).get("pending_operations"):
                    raise OSError("simulated disk full")
                return save()

            with patch.object(app.store, "save", fail_pending):
                await self.send(app, "secret")
            self.assertFalse(self.writes())
            self.assertFalse(app.store.peer(PEER).get("pending_operations"))
            self.assertEqual(await self.send(app, "after recovery"), "answer")
            self.assertNotIn("secret", self.runtime.sent()[-1][2])
