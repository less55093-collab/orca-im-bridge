"""Offline gateway, session ownership and ordering regressions for both transports."""

import asyncio
import contextlib
import io
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import test_bots as fixtures
from test_qqbot import PEER

from orca_im_bridge import bots, config
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.weixin import bridge as wx
from orca_im_bridge.weixin.ilink import ITEM_FILE, ITEM_TEXT


class RoutingTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.BotTests.setUp
    app = fixtures.BotTests.app
    send = fixtures.BotTests.send
    cleanup_tasks = fixtures.BotTests.cleanup_tasks

    async def drain(self, app):
        async with config.deadline(3):
            while app._turn_tasks:
                await asyncio.gather(*list(app._turn_tasks), return_exceptions=True)
                await asyncio.sleep(0)

    @contextlib.asynccontextmanager
    async def gateway(self, app):
        """Exercise the actual pre-download ordering boundary, without a network."""
        jobs = []
        consumer = None
        seq = 0
        if hasattr(app, "qq"):
            consumer = asyncio.create_task(app.qq._consume())

        def submit(text, *, attached=False, quote=None):
            nonlocal seq
            seq += 1
            if consumer:
                app.qq._admit(
                    "C2C_MESSAGE_CREATE",
                    {
                        "author": {"user_openid": PEER},
                        "id": str(seq),
                        "content": text,
                        "attachments": [{}] if attached else [],
                    },
                )
            else:
                item = {"type": ITEM_TEXT, "text_item": {"text": text}}
                if quote:
                    item["ref_msg"] = {"svr_id": quote}
                items = [item, {"type": ITEM_FILE}] if attached else [item]
                jobs.append(
                    asyncio.create_task(
                        app.wx._handle_raw_message(
                            {"from_user_id": PEER, "message_id": str(seq), "item_list": items}
                        )
                    )
                )

        async def flush():
            async with config.deadline(3):
                if consumer:
                    await app.qq._events.join()
                else:
                    await asyncio.gather(*jobs)
                await self.drain(app)

        try:
            yield submit, flush
        finally:
            for task in [*jobs, *([consumer] if consumer else [])]:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    def writes(self):
        return [
            (home, op, data["envelope"]["sessionId"])
            for home, op, data in self.runtime.rpc
            if "envelope" in data
        ]

    async def test_unconfirmed_events_never_released_by_viewing_menu(self):
        for app, module in zip(self.apps, (wx, qq)):
            with patch.object(app.sender, "send_text", side_effect=[TimeoutError(), ["error"]]):
                await self.send(app, "/b 工作 助手 secret")
            fresh = self.app(module, app.config)
            self.runtime.rpc.clear()
            async with self.gateway(fresh) as (submit, flush):
                submit("never_sent")
                submit("/clear")
                submit("file", attached=True)
                submit("/bot")
                await flush()
                self.assertFalse(self.writes())
                self.assertFalse(fresh._debounce_batches)
                self.assertFalse(fresh.store.routes[PEER].get("unconfirmed"))
                submit("new", quote="1")
                await flush()
                self.assertEqual(len(self.runtime.sent()), 1)
                self.assertTrue(self.runtime.sent()[0][2].endswith("new"))
                self.assertNotIn("never_sent", self.runtime.sent()[0][2])

    async def run_arrival_race(self, app, *, fail=False, same_batch=False):
        await self.send(app, "seed")
        r = self.runtime
        r.rpc.clear()
        entered, resume = asyncio.Event(), asyncio.Event()
        create = app._create_session

        async def delayed(spec):
            entered.set()
            await resume.wait()
            if fail:
                raise RuntimeError("offline")
            return await create(spec)

        with patch.object(app, "_create_session", delayed):
            async with self.gateway(app) as (submit, flush):
                submit("/bot 工作 助手")
                if not same_batch:
                    await asyncio.wait_for(entered.wait(), 1)
                submit("/clear")
                submit("/m codex")
                submit("private", attached=True)
                await asyncio.sleep(0)
                resume.set()
                await flush()
                self.assertFalse(self.writes())
                self.assertEqual(app.store.original(PEER), fail)
                notices = [c.args[1] for c in app.sender.send_text.await_args_list]
                self.assertEqual(notices.count(bots.SWITCHING), 3)
                submit("fresh")
                await flush()
                self.assertEqual(r.sent()[-1][0], r.trees[0 if fail else 1]["path"])
                self.assertNotIn("private", r.sent()[-1][2])

    async def test_gateway_during_successful_switch(self):
        for app in self.apps:
            await self.run_arrival_race(app)

    async def test_gateway_during_failed_switch(self):
        for app in self.apps:
            await self.run_arrival_race(app, fail=True)

    async def test_same_batch_cannot_cross_switch(self):
        for app in self.apps:
            await self.run_arrival_race(app, same_batch=True)

    async def test_acknowledged_queue_must_settle_before_switch(self):
        r = self.runtime
        saved = {}

        async def queue(sid, operation, prompt):
            saved[sid] = prompt
            r.page(sid)["queuedMessages"] = [{"messageId": operation}]

        for app, module in zip(self.apps, (wx, qq)):
            r.on_send = queue
            with patch.object(module, "TURN_TIMEOUT_SECONDS", 0.05):
                await self.send(app, "waiting")
            turn = next(iter(app._pending_orca.values()))
            self.assertTrue(turn.dispatch.done())
            r.on_send = None
            r.rpc.clear()
            notice = await self.send(app, "/bot 工作 助手 secret")
            self.assertIn("/new", notice)
            self.assertFalse(self.writes())
            self.assertTrue(app.store.original(PEER))
            page = r.page(turn.native_sid)
            self.assertEqual(page["queuedMessages"], [{"messageId": turn.operation_id}])
            page["queuedMessages"].clear()
            r.push(turn.native_sid, saved[turn.native_sid])
            await self.send(app, "/b 工作 助手 fresh")
            self.assertFalse(app._pending_orca)
            self.assertEqual([method for _, method, _ in self.writes()], ["agentSession.send"])
            self.assertEqual(r.sent()[-1][0], r.trees[1]["path"])

    async def test_interrupt_uses_the_dispatched_bot_for_queued_and_running_turns(self):
        r = self.runtime
        for app in self.apps:
            await self.send(app, "/bot 工作 助手")
            for queued in (True, False):
                entered = asyncio.Event()
                running = {}

                async def pending(sid, op, text, queued=queued, entered=entered, running=running):
                    if queued:
                        r.page(sid)["queuedMessages"] = [{"messageId": op}]
                    else:
                        running[sid] = r.push(sid, text, state="running", outcome=None)
                    entered.set()

                async def cancel(sid, operation, turn_id, running=running):
                    running[sid].update(state="interrupted", outcome="cancellation")

                r.on_send, r.on_cancel = pending, cancel
                r.rpc.clear()
                await self.send(app, "old", wait=False)
                await asyncio.wait_for(entered.wait(), 1)
                r.on_send = None
                if hasattr(app, "wx"):
                    await self.send(app, "/stop")
                await self.send(app, "replacement")
                op = "agentSession.queuedMessageDelete" if queued else "agentSession.cancel"
                self.assertEqual(
                    [m for _, m, _ in self.writes()], ["agentSession.send", op, "agentSession.send"]
                )
                self.assertEqual({h for h, _, _ in self.writes()}, {r.trees[1]["path"]})
                self.assertEqual(len({sid for _, _, sid in self.writes()}), 1)

    async def test_watcher_only_reads_effective_model_after_preset_removal(self):
        r = self.runtime
        r.seed("foreign")
        r.push("pane-foreign", "external", text="foreign_reply", wakeup=True)
        for app, module in zip(self.apps, (wx, qq)):
            await self.send(app, "/bot 工作 助手")
            peer = app.store.peer(PEER)
            peer["sessions"]["removed"] = "foreign"
            peer["active_model"] = "removed"
            peer["assistant_delivery_initialized"] = {"foreign": "pane-foreign" if module is qq else True}
            app.store.save()
            fresh = self.app(module, app.config)
            r.rpc.clear()
            r.commands.clear()
            if module is qq:
                await fresh._check_watcher_peer(PEER, app.store.data["peers"][PEER])
            else:
                fresh._running = True
                with patch.object(wx, "WATCHER_POLL_SECONDS", 0.001):
                    watcher = asyncio.create_task(fresh._async_session_watcher())
                    try:
                        async with config.deadline(1):
                            while not r.rpc:
                                await asyncio.sleep(0.001)
                    finally:
                        fresh._running = False
                        await watcher
            self.assertFalse(any("orca_session_id:foreign" in args for _, args in r.commands))
            self.assertEqual(
                {p["sessionId"] for _, m, p in r.rpc if m == "agentSession.history"},
                {r.chats[peer["sessions"]["default"]]},
            )
            fresh.sender.send_text.assert_not_awaited()

    @contextlib.contextmanager
    def conflict(self, sid=None):
        r = self.runtime
        cli = r.cli

        async def show(*args, **kwargs):
            result = await cli(*args, **kwargs)
            if args[:2] == ("agent", "show") and (sid is None or args[2] == "orca_session_id:" + sid):
                result["result"]["places"][0]["worktreeId"] = r.trees[0]["worktreeId"]
            return result

        with patch.object(r, "cli", show):
            yield

    async def test_workspace_conflict_before_rename_or_change(self):
        for app in self.apps:
            with self.conflict():
                self.assertIn("保留", await self.send(app, "/bot 工作 助手 private"))
            self.assertTrue(app.store.original(PEER))
        self.assertFalse(self.writes())
        self.assertFalse(any(args[:2] == ("chat", "rename") for _, args in self.runtime.commands))

    async def test_conflicting_handoff_source_is_never_read(self):
        for app in self.apps:
            await self.send(app, "/b 工作 助手")
            sid = app.store.peer(PEER)["sessions"]["default"]
            self.runtime.commands.clear()
            with self.conflict(sid):
                self.assertEqual(await self.send(app, "/m codex go"), "answer")
            self.assertFalse(any(args[:2] == ("agent", "read") for _, args in self.runtime.commands))
            self.assertNotIn("prior context", self.runtime.sent()[-1][2])

    async def test_clear_keeps_original_target_across_slow_validation(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            await self.send(app, "/bot 工作 助手")
            await self.send(app, "/m codex")
            await self.send(app, "/m default")
            sessions = app.store.peer(PEER)["sessions"]
            original = r.chats[sessions["default"]]
            started, release = asyncio.Event(), asyncio.Event()

            async def delayed(*args, started=started, release=release, **kwargs):
                response = await r.process(*args, **kwargs)
                if args[1][1:3] == ("bot", "chats") and not started.is_set():
                    started.set()
                    await release.wait()
                return response

            r.rpc.clear()
            with patch.object(module, "run_process", delayed):
                await self.send(app, "/clear", wait=False)
                await asyncio.wait_for(started.wait(), 1)
                await self.send(app, "/m codex", wait=False)
                await asyncio.sleep(0.01)
                self.assertEqual(app.store.get_active_spec(PEER).key, "default")
                release.set()
                await self.drain(app)
            self.assertEqual(
                self.writes(), [(r.trees[1]["path"], module.ORCA_CONVERSATION_COMMAND, original)]
            )
            self.assertEqual(app.store.get_active_spec(PEER).key, "codex")

    async def test_paired_server_cannot_hide_or_substitute_for_a_local_bot(self):
        r = self.runtime
        menu = self.apps[0].bots
        r.add("工作 助手", "remote")
        r.rows[-1]["server"] = {"on": "remote"}
        r.trees.pop()
        catalog = await bots.Catalog.read(menu.cli)
        self.assertEqual([b.id for b in catalog.choices], ["private-id-0", "private-id-1"])
        r.rows.pop(1)
        catalog = await bots.Catalog.read(menu.cli)
        self.assertEqual([b.id for b in catalog.choices], ["private-id-0"])

    async def test_names_display_verbatim_and_use_ids_for_chats(self):
        r = self.runtime
        r.add("__Neon__", "codex")
        r.add("Neon", "other")
        r.add("Dev & Ops", "other")
        for app, module in zip(self.apps, (wx, qq)):
            cfg = dict(
                app.config,
                bot_name="Dev & Ops",
                bot_home=r.trees[4]["path"],
                worktree_id=r.trees[4]["worktreeId"],
            )
            fresh = self.app(module, cfg)
            self.assertEqual(await self.send(fresh, "hello"), "answer")
            menu = await self.send(fresh, "/bot")
            self.assertIn("Dev & Ops ← 当前", menu)
            self.assertIn("1. __Neon__", menu)
            self.assertIn(". Neon\n", menu)
            self.assertIn("__Neon__", await self.send(fresh, "/b 1"))
            self.assertIn("__Neon__", await self.send(fresh, "/status"))
            self.assertIn("__Neon__", await self.send(fresh, "/new"))
            self.assertEqual(fresh.store.routes[PEER]["active"], "private-id-2")
            self.assertIn("到 Neon", await self.send(fresh, "/bot Neon"))
            self.assertEqual(fresh.store.routes[PEER]["active"], "private-id-3")
        for home, args in r.commands:
            if args[:2] == ("bot", "chats"):
                self.assertEqual(args[3], Path(home).name)
                self.assertEqual(args[-2:], ("--environment", "local"))

    async def test_mismatched_bot_id_in_chats_fails_closed(self):
        for app, module in zip(self.apps, (wx, qq)):

            async def wrong_owner(*args, **kwargs):
                result = await self.runtime.process(*args, **kwargs)
                if args[1][1:3] == ("bot", "chats"):
                    result["result"]["botId"] = "private-id-0"
                return result

            with patch.object(module, "run_process", wrong_owner):
                self.assertIn("保留", await self.send(app, "/b 工作 助手 private"))
                self.assertTrue(app.store.original(PEER))
        self.assertFalse(self.runtime.sent())

    async def test_switch_with_media_rejected_even_if_all_downloads_would_fail(self):
        for app in self.apps:
            download = AsyncMock(side_effect=AssertionError("attachment download must not start"))
            if hasattr(app, "wx"):
                app.wx._download_item_media = download
            else:
                app.qq._download = download
            async with self.gateway(app) as (submit, flush):
                submit("/bot 工作 助手 secret", attached=True)
                await flush()
            download.assert_not_awaited()
            self.assertIn("未转发", app.sender.send_text.await_args.args[1])
            self.assertTrue(app.store.original(PEER))
        self.assertFalse(self.runtime.launches())
        self.assertFalse(self.runtime.sent())

    async def test_new_default_uses_live_agent_and_preserves_existing_chat(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            r.rows[1]["agent"] = "b"
            await self.send(app, "/b 工作 助手")
            existing = app.store.peer(PEER)["sessions"]["default"]
            await self.send(app, "/b Alpha")
            r.rows[1]["agent"] = "updated"
            fresh = self.app(module, app.config)
            await self.send(fresh, "/b 工作 助手")
            self.assertEqual(fresh.store.peer(PEER)["sessions"]["default"], existing)
            self.assertEqual(fresh.store.get_active_spec(PEER).agent, "b")
            await self.send(fresh, "/new default")
            self.assertEqual(r.launches()[-1][1][3], "updated")
            self.assertEqual(self.app(module, app.config).store.get_active_spec(PEER).agent, "updated")

    async def test_closed_session_allows_recovery_without_reading_history(self):
        r = self.runtime
        for app, module in zip(self.apps, (wx, qq)):
            await self.send(app, "/b 工作 助手")
            old = app.store.peer(PEER)["sessions"]["default"]

            async def closed(*args, old=old, **kwargs):
                result = await r.process(*args, **kwargs)
                if args[1][1:3] == ("bot", "chats"):
                    for chat in result["result"]["chats"]:
                        chat["closed"] = chat["id"] == old
                return result

            r.commands.clear()
            r.rpc.clear()
            with patch.object(module, "run_process", closed):
                self.assertIn("/new", await self.send(app, "/status"))
                self.assertIn("/new", await self.send(app, "/clear"))
                self.assertIn("/model", await self.send(app, "/model"))
                self.assertEqual(await self.send(app, "/m codex hello"), "answer")
            self.assertNotIn("prior context", r.sent()[-1][2])
            self.assertFalse(any("orca_session_id:" + old in args for _, args in r.commands))
            self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])

    async def test_first_prompt_pinned_through_debounce_for_phone_and_ipc(self):
        for app, module in zip(self.apps, (wx, qq)):
            with patch.object(module, "TURN_DEBOUNCE_SECONDS", 0.1):
                await self.send(app, "/b 工作 助手 first", wait=False)
                sid = app.store.peer(PEER)["sessions"]["default"]
                await self.send(app, "/model codex", wait=False)
                result = await app._dispatch_ipc("switch_model", {"model": "codex", "force_new": True})
                self.assertFalse(result["ok"])
                await self.drain(app)
            self.assertEqual(self.runtime.sent()[-1][1], self.runtime.chats[sid])
            self.assertTrue(self.runtime.sent()[-1][2].endswith("first"))
            self.assertEqual(app.store.get_active_spec(PEER).key, "default")
            await self.send(app, "/m codex")
            self.assertEqual(app.store.get_active_spec(PEER).key, "codex")

    def test_static_cli_distinguishes_installed_presets(self):
        for module in (wx, qq):
            with contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(module.main(["model"]), 0)
            self.assertIn("installation Bot", output.getvalue())
            self.assertIn("/model", output.getvalue())

    async def test_lost_receipt_and_missing_bot_require_explicit_reselection(self):
        for app in self.apps:
            self.runtime.rows[1]["paused"] = False
            with patch.object(app.sender, "send_text", side_effect=[TimeoutError(), ["error"]]):
                await self.send(app, "/b 工作 助手")
            self.runtime.rows[1]["paused"] = True
            self.assertIn("暂不可用", await self.send(app, "/bot"))
            self.assertIn("/bot", await self.send(app, "secret"))
            self.assertIn("Alpha", await self.send(app, "/bot Alpha"))
        self.assertFalse(self.runtime.sent())

    async def test_new_detaches_stalled_queue_without_cross_bot_withdrawal(self):
        r = self.runtime

        async def queue(sid, operation, text):
            r.page(sid)["queuedMessages"] = [{"messageId": operation}]

        for app, module in zip(self.apps, (wx, qq)):
            r.on_send = queue
            with patch.object(module, "TURN_TIMEOUT_SECONDS", 0.05):
                await self.send(app, "old")
            turn = next(iter(app._pending_orca.values()))
            r.on_send = None
            r.rpc.clear()
            await self.send(app, "/new")
            self.assertEqual(await self.send(app, "/b 工作 助手 next"), "answer")
            self.assertEqual([op for _, op, _ in self.writes()], ["agentSession.send"])
            self.assertEqual(r.page(turn.native_sid)["queuedMessages"], [{"messageId": turn.operation_id}])
