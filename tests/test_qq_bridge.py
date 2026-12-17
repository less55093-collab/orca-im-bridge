import asyncio
import contextlib
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from test_qqbot import CONFIG, OTHER, PEER

from orca_im_bridge.qq import bridge
from orca_im_bridge.qq.qqbot import InboundQQMessage, PassiveReply, QQError

REAL_DEBOUNCE_SECONDS = bridge.TURN_DEBOUNCE_SECONDS
PANE_GUID = "00000000-0000-0000-0000-000000000001"


class OrcaProcessTests(unittest.IsolatedAsyncioTestCase):
    async def test_nonzero_error_json_requires_opt_in_and_valid_structure(self):
        async def run(stdout, *, opt_in=False, wait=0):
            program = f"import sys, time; print({stdout!r}, flush=True); time.sleep({wait!r}); sys.exit(7)"
            with patch.object(bridge, "ORCA_BIN", sys.executable):
                opts = {"allow_error_json": True} if opt_in else {}
                return await bridge.run_orca_json("-c", program, timeout=0.2 if wait else 2, **opts)

        data = {"ok": False, "error": {"code": "agent_unknown", "message": "Agent not found"}}
        self.assertEqual(await run(json.dumps(data), opt_in=True), data)
        with self.assertRaisesRegex(RuntimeError, "exited 7"):
            await run(json.dumps(data))
        for output in (
            "invalid JSON",
            "{}",
            "[]",
            '{"ok":true,"error":{"code":"agent_unknown"}}',
            '{"ok":false,"error":{}}',
            '{"ok":false,"error":"agent_unknown"}',
        ):
            with self.subTest(output=output), self.assertRaisesRegex(RuntimeError, "exited 7"):
                await run(output, opt_in=True)
        with self.assertRaisesRegex(RuntimeError, "timed out"):
            await run(json.dumps(data), opt_in=True, wait=3)


def message(item_id, role, text, *, scope=None, wakeup=False, shortened=False):
    body = {"kind": "message", "role": role, "blocks": [{"type": "text", "text": text}]}
    if wakeup:
        body["from"] = {
            "kind": "agent",
            "orchestration": {
                "message": "mail-notice",
                "messages": [{"from": "worker"}],
            },
        }
    return {"itemId": item_id, "body": body, "shortened": shortened, "turnScope": {"turnItemId": scope}}


def turn_row(item_id, opener, state="completed", outcome="success"):
    return {
        "itemId": item_id,
        "body": {
            "kind": "turn",
            "state": state,
            "outcome": outcome,
            "turnId": f"native-{item_id}",
            "userItemId": opener,
        },
    }


class OrcaStub:
    def __init__(self):
        self.chats = {}
        self.pages = {}
        self.calls = []
        self.aliases = {}
        self.old_pages = {}
        self.on_send = None
        self.on_cancel = None
        self.command_support = True
        self.compact_instructions = True
        self.compact_outcome = "success"

    def page(self, sid):
        return self.pages.setdefault(
            sid, {"sessionId": sid, "fence": 3, "items": [], "queuedMessages": [], "submissions": []}
        )

    async def cli(self, *args, **kwargs):
        self.calls.append(("cli", args))
        command = args[:2]
        if command == ("agent", "installed"):
            return {"ok": True, "result": {"agents": [{"id": "codex", "name": "Codex"}]}}
        if command == ("agent", "models"):
            return {"ok": True, "result": {"models": [{"id": "example", "isDefault": True}]}}
        if command == ("agent", "launch"):
            sid = f"chat-{len(self.chats) + 1}"
            self.chats[sid] = f"pane-{sid}"
            return {"ok": True, "result": {"outcome": {"sessionId": sid}}}
        if command == ("chat", "rename"):
            return {"ok": True}
        if command == ("bot", "chats"):
            return {"ok": True, "result": {"chats": [{"id": sid} for sid in self.chats]}}
        sid = args[2].removeprefix("orca_session_id:")
        if command == ("agent", "show"):
            pane = self.chats[sid]
            return {
                "ok": True,
                "result": {
                    "kind": "chat",
                    "orcaSessionId": sid,
                    "places": [
                        {
                            "paneKey": f"structured-agent-session-{pane}:{PANE_GUID}",
                            "state": "idle",
                        }
                    ],
                },
            }
        if command == ("agent", "read"):
            return {
                "ok": True,
                "result": {
                    "state": "idle",
                    "entries": [
                        {"kind": "message", "role": "assistant", "text": "prior context"},
                    ],
                },
            }
        raise AssertionError(args)

    def push(
        self, sid, opener, *, text="answer", state="completed", outcome="success", alias=False, wakeup=False
    ):
        page = self.page(sid)
        suffix = len(page["items"])
        opener_id, turn_id = f"u{suffix}", f"t{suffix}"
        ref = f"alias-{opener_id}" if alias else opener_id
        user = message(opener_id, "user", opener, wakeup=wakeup)
        if alias:
            self.aliases[(sid, ref)] = user
        row = turn_row(turn_id, ref, state, outcome)
        page["items"].extend((user, row, message(f"a{suffix}", "assistant", text, scope=turn_id)))
        page["latestTurn"] = {"itemId": turn_id, "turn": row["body"]}
        return row["body"]

    async def native(self, method, payload, **kwargs):
        self.calls.append((method, payload))
        if method == "agentSession.history":
            sid = payload["sessionId"]
            page = self.old_pages[sid] if payload["direction"] == "before" else self.page(sid)
            return {"ok": True, "page": page}
        if method == "agentSession.item":
            sid, item_id = payload["sessionId"], payload["itemId"]
            canonical = self.aliases.get((sid, item_id))
            if not canonical:
                canonical = next(
                    (item for item in self.page(sid)["items"] if item["itemId"] == item_id), None
                )
            return {"ok": True, "item": canonical}
        if method == "agentSession.options":
            return {
                "conversationCommands": ["compact", "clear"] if self.command_support else [],
                "compactInstructions": self.compact_instructions,
            }

        envelope = payload["envelope"]
        sid, operation = envelope["sessionId"], envelope["clientOperationId"]
        assert envelope["expectedRuntimeFence"] == 3
        if method == "agentSession.send":
            assert payload["delivery"] == "queue-if-active"
            prompt = payload["body"]["blocks"][0]["text"]
            if self.on_send:
                await self.on_send(sid, operation, prompt)
            else:
                self.push(sid, prompt, alias=True)
            return {"ok": True, "value": {"clientMessageId": operation}}
        if method == "agentSession.cancel":
            if self.on_cancel:
                await self.on_cancel(sid, operation, payload["turnId"])
            return {"ok": True, "value": {"turnId": payload["turnId"], "cancelled": True}}
        if method == "agentSession.queuedMessageDelete":
            msg_id = payload["messageId"]
            self.page(sid)["queuedMessages"] = [
                row for row in self.page(sid)["queuedMessages"] if row["messageId"] != msg_id
            ]
            return {"ok": True, "value": {"messageId": msg_id, "deleted": True}}
        if method == bridge.ORCA_CONVERSATION_COMMAND:
            command = payload["command"]
            if command == "clear":
                chat = next(chat for chat, pane in self.chats.items() if pane == sid)
                self.chats[chat] = f"{sid}-next"
            else:
                item_id = f"orca:command-turn%3A{operation}"
                self.page(sid)["items"] += [
                    {
                        "itemId": item_id,
                        "body": {
                            "turnId": f"compact:{operation}",
                            "state": "completed",
                            "outcome": self.compact_outcome,
                        },
                    },
                    {
                        "itemId": "compaction",
                        "body": {"presentation": "compaction"},
                        "turnScope": {"turnItemId": item_id},
                    },
                ]
            return {"ok": True, "value": {"state": "completed", "command": command}}
        raise AssertionError(method)


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="nqqb-", dir=None if os.name == "nt" else "/tmp")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.socket = bridge.ipc.endpoint(self.root)
        self.state = self.root / "sessions.json"
        self.orca = OrcaStub()
        values = {
            "STATE_DIR": self.root,
            "CACHE_DIR": self.root / "cache",
            "LOGS_DIR": self.root / "logs",
            "SESSIONS_PATH": self.state,
            "SOCKET_PATH": self.socket,
            "TURN_DEBOUNCE_SECONDS": 0.015,
            "TURN_POLL_SECONDS": 0.007,
            "INTERRUPT_POLL_SECONDS": 0.004,
            "INTERRUPT_TIMEOUT_SECONDS": 0.65,
            "WATCHER_POLL_SECONDS": 30,
            "run_orca_json": self.orca.cli,
            "run_orca_native_json": self.orca.native,
        }
        for name, value in values.items():
            replacement = patch.object(bridge, name, value)
            replacement.start()
            self.addCleanup(replacement.stop)
        self.bridge = bridge.OrcaQQBridge(CONFIG)
        self.bridge.qq.send_text = AsyncMock(return_value=["out"])
        self.bridge.qq.send_file = AsyncMock(return_value="out")
        self.bridge.qq.start = AsyncMock()
        self.bridge.qq.stop = AsyncMock()

    async def asyncTearDown(self):
        await self.bridge.stop()

    def event(self, text, msg_id="in", media=()):
        return InboundQQMessage(PEER, msg_id, text, tuple(media), ("QQ 附件",) * len(media))

    async def send(self, text, msg_id="in", media=()):
        await self.bridge.on_qq_message(self.event(text, msg_id, media))
        if text.startswith("/"):
            await asyncio.sleep(0)

    async def wait(self, check):
        async with bridge.deadline(1):
            while not check():
                await asyncio.sleep(0.003)

    async def idle(self):
        await self.wait(lambda: not self.bridge._turn_tasks and not self.bridge._foreground)

    def texts(self):
        return [call.args[1] for call in self.bridge.qq.send_text.await_args_list]

    def native_calls(self, method):
        return [params for name, params in self.orca.calls if name == method]

    async def test_normal_turn_envelope_and_alias(self):
        await self.send("question")
        await self.idle()
        self.assertEqual(self.texts(), ["answer"])
        [sent] = self.native_calls("agentSession.send")
        prompt = sent["body"]["blocks"][0]["text"]
        self.assertRegex(prompt, r"^\[qq-turn:[a-f0-9]{12}\]")
        self.assertIn("严禁只输出 NO_REPLY", prompt)
        self.assertIn("[QQ_FILE:/文件绝对路径]", prompt)
        self.assertIn("QQ 聊天不支持 Markdown 渲染", prompt)
        self.assertIn("清爽纯文本", prompt)
        self.assertIn("question", prompt)
        self.assertTrue(
            any(params["itemId"].startswith("alias-") for params in self.native_calls("agentSession.item"))
        )
        [launch] = [
            args for name, args in self.orca.calls if name == "cli" and args[:2] == ("agent", "launch")
        ]
        self.assertNotIn("--model", launch)
        self.assertNotIn("--effort", launch)
        self.assertTrue(
            any(
                args[-1] == "QQ · Bot (Bot default)"
                for name, args in self.orca.calls
                if name == "cli" and args[:2] == ("chat", "rename")
            )
        )
        if os.name != "nt":
            self.assertEqual(self.state.stat().st_mode & 0o777, 0o600)
        self.assertNotIn("client_secret", self.state.read_text(encoding="utf-8"))

    async def test_real_debounce_window_combines_text_and_attachment(self):
        self.assertEqual(REAL_DEBOUNCE_SECONDS, 1.2)
        with patch.object(bridge, "TURN_DEBOUNCE_SECONDS", 1.2):
            await self.send("first")
            await asyncio.sleep(0.05)
            await self.send("second", "in-2", media=(str(self.root / "in.png"),))
            self.assertFalse(self.native_calls("agentSession.send"))
            async with bridge.deadline(2):
                while self.bridge._turn_tasks:
                    await asyncio.sleep(0.015)
        [sent] = self.native_calls("agentSession.send")
        text = sent["body"]["blocks"][0]["text"]
        self.assertIn("first\n\nsecond", text)
        self.assertIn(str(self.root / "in.png"), text)

    async def test_1_2_3_waiter_cancel_preserves_old_stop_and_merges_second_and_third(self):
        old_admitted = asyncio.Event()
        old_send_receipt = asyncio.Event()
        stop_entered = asyncio.Event()
        release_stop = asyncio.Event()
        old = {}

        async def on_send(sid, operation, prompt):
            if prompt.endswith("one"):
                old["state"] = self.orca.push(
                    sid, prompt, text="old reply", state="running", outcome=None, alias=True
                )
                old_admitted.set()
                await old_send_receipt.wait()
            else:
                self.orca.push(sid, prompt, text="new answer")

        async def on_cancel(sid, operation, turn_id):
            self.assertEqual(turn_id, old["state"]["turnId"])
            stop_entered.set()
            await release_stop.wait()
            old["state"].update(state="interrupted", outcome="cancellation")

        self.orca.on_send = on_send
        self.orca.on_cancel = on_cancel
        await self.send("one")
        await asyncio.wait_for(old_admitted.wait(), 1)
        await self.send("two", "in-2")
        await asyncio.wait_for(stop_entered.wait(), 1)
        await self.wait(
            lambda: PEER in self.bridge._foreground and not self.bridge._foreground[PEER][0].superseded
        )
        self.assertEqual(len(self.native_calls("agentSession.send")), 1)
        await self.send("three", "in-3")
        await self.wait(
            lambda: PEER in self.bridge._foreground and not self.bridge._foreground[PEER][0].superseded
        )
        self.assertEqual(self.texts(), [])
        old_send_receipt.set()
        release_stop.set()
        await self.idle()
        self.assertEqual(self.texts(), ["new answer"])
        self.assertEqual(len(self.native_calls("agentSession.cancel")), 1)
        self.assertEqual(len(self.native_calls("agentSession.send")), 2)
        self.assertTrue(
            self.native_calls("agentSession.send")[-1]["body"]["blocks"][0]["text"].endswith("two\n\nthree")
        )
        self.assertFalse(self.bridge._pending_orca)
        self.assertFalse(self.bridge._active_turns)
        self.assertFalse(self.bridge._busy_peers)

    async def test_ambiguous_stop_replays_same_operation_and_scoped_turn(self):
        called = asyncio.Event()
        state = []

        async def send(sid, operation, prompt):
            state.append(
                self.orca.push(sid, prompt, state="running", outcome=None)
            ) if not state else self.orca.push(sid, prompt, text="next")
            called.set()

        async def cancel(sid, operation, turn_id):
            if len(self.native_calls("agentSession.cancel")) == 1:
                raise RuntimeError("test transport timeout")
            state[0].update(state="interrupted", outcome="cancellation")

        self.orca.on_send, self.orca.on_cancel = send, cancel
        await self.send("one")
        await asyncio.wait_for(called.wait(), 1)
        await self.send("two", "in-2")
        await self.idle()
        first, second = self.native_calls("agentSession.cancel")
        self.assertEqual(first, second)
        self.assertEqual(self.texts(), ["next"])

    async def test_unconfirmed_cancel_blocks_same_session_but_new_session_works(self):
        submitted = asyncio.Event()

        async def send(sid, operation, prompt):
            if prompt.endswith("old"):
                self.orca.push(sid, prompt, state="running", outcome=None)
                submitted.set()
            else:
                self.orca.push(sid, prompt, text="fresh lane")

        async def cancel(*args):
            raise RuntimeError("ambiguous test stop")

        self.orca.on_send, self.orca.on_cancel = send, cancel
        with patch.object(bridge, "INTERRUPT_TIMEOUT_SECONDS", 0.09):
            await self.send("old")
            await asyncio.wait_for(submitted.wait(), 1)
            await self.send("same-lane", "in-2")
            await self.idle()
            self.assertEqual(len(self.native_calls("agentSession.send")), 1)
            self.assertIn("本轮处理失败", self.texts()[-1])
            old_lane = next(iter(self.bridge._pending_orca))
            await self.send("/new")
            await self.send("fresh", "in-3")
            await self.idle()
        self.assertEqual(self.texts()[-1], "fresh lane")
        self.assertIn(old_lane, self.bridge._pending_orca)
        self.assertNotEqual(self.native_calls("agentSession.send")[-1]["envelope"]["sessionId"], old_lane[1])

    async def test_pending_returned_draft_withdrawn_before_next_native_send(self):
        queued = asyncio.Event()

        async def on_send(sid, op, prompt):
            if prompt.endswith("one"):
                self.orca.page(sid)["queuedMessages"].append({"messageId": op})
                queued.set()
            else:
                self.orca.push(sid, prompt)

        self.orca.on_send = on_send
        await self.send("one")
        await asyncio.wait_for(queued.wait(), 1)
        await self.send("two", "in-2")
        await self.idle()
        mutations = [
            name
            for name, _ in self.orca.calls
            if name in {"agentSession.send", "agentSession.queuedMessageDelete"}
        ]
        self.assertEqual(
            mutations, ["agentSession.send", "agentSession.queuedMessageDelete", "agentSession.send"]
        )
        self.assertEqual(self.texts(), ["answer"])

    async def test_terminal_unverifiable_does_not_leave_pending_barrier(self):
        async def on_send(sid, op, prompt):
            if prompt.endswith("one"):
                self.orca.push(sid, prompt, text="bad", state="unverifiable", outcome="failure")
            else:
                self.orca.push(sid, prompt, text="new")

        self.orca.on_send = on_send
        await self.send("one")
        await self.idle()
        await self.send("two", "in-2")
        await self.idle()
        self.assertIn("处理失败", self.texts()[0])
        self.assertEqual(self.texts()[-1], "new")
        self.assertFalse(self.bridge._pending_orca)

    async def test_reply_scope_alias_and_pagination_skip_unrelated_items(self):
        sid = "pane"
        opener = message("u", "user", "[qq-turn:123456abcdef]\n---\nhello")
        turn = turn_row("t", "user-alias")
        self.orca.aliases[(sid, "user-alias")] = opener
        self.orca.aliases[(sid, "turn-alias")] = turn
        self.orca.aliases[(sid, "clipped")] = message("clipped", "assistant", "full", scope="turn-alias")
        page = self.orca.page(sid)
        page.update(
            items=[
                turn,
                message("clipped", "assistant", "preview", scope="turn-alias", shortened=True),
                message("other", "assistant", "old text", scope="other"),
            ],
            hasOlder=True,
            window={"nextCursor": {"itemId": "t"}},
        )
        self.orca.old_pages[sid] = {
            "sessionId": sid,
            "items": [opener, message("a", "assistant", "first", scope="t")],
        }
        context = bridge.QQTurn(marker="123456abcdef", native_sid=sid)
        self.assertEqual((await self.bridge._find_qq_turn(context, page))["state"], "completed")
        self.assertEqual(context.opener_item_id, "u")
        items = await self.bridge._terminal_scoped_items(context, page)
        self.assertEqual(
            [await self.bridge._assistant_item_text(sid, item) for item in items], ["first", "full"]
        )

    async def test_model_help_status_new_switch_and_handoff(self):
        await self.send("/help")
        await self.send("/status")
        await self.send("/model")
        await self.idle()
        self.assertIn("尚未创建", self.texts()[1])
        self.assertIn("1. example ← 当前", self.texts()[2])
        self.assertFalse(self.orca.chats)
        await self.send("/new default first")
        await self.idle()
        first = self.bridge.store.peer(PEER)["sessions"]["default"]
        await self.send("/model codex next")
        await self.idle()
        peer = self.bridge.store.peer(PEER)
        self.assertEqual(peer["active_model"], "codex")
        self.assertNotEqual(peer["sessions"]["codex"], first)
        self.assertIsNone(peer["pending_handoff_from"])
        self.assertIn(
            "prior context", self.native_calls("agentSession.send")[-1]["body"]["blocks"][0]["text"]
        )
        await self.send("/model default")
        self.assertEqual(peer["sessions"]["default"], first)
        self.assertEqual(len(self.orca.chats), 2)

    async def test_model_switch_failure_does_not_commit_active_model(self):
        await self.send("/new default")
        original_cli = self.orca.cli

        async def cli(*args, **kwargs):
            if args[:2] == ("agent", "launch"):
                return {"ok": True, "result": {}}
            return await original_cli(*args, **kwargs)

        with patch.object(bridge, "run_orca_json", cli):
            await self.send("/model codex")
        self.assertEqual(self.bridge.store.peer(PEER)["active_model"], "default")
        self.assertIn("指令执行失败", self.texts()[-1])

    async def test_missing_agent_status_and_recreation_via_nonzero_cli(self):
        class ShowError:
            code = "agent_unknown"

        async def cli(*args, **kwargs):
            if args[:2] != ("agent", "show") or args[2] != "orca_session_id:old-chat":
                return await self.orca.cli(*args, **kwargs)
            payload = json.dumps({"ok": False, "error": {"code": ShowError.code}})
            script = f"import sys; print({payload!r}); sys.exit(1)"
            return await bridge._run_orca_process((sys.executable, "-c", script), "agent show", 2, **kwargs)

        peer = self.bridge.store.peer(PEER)
        peer["sessions"]["default"] = "old-chat"
        with patch.object(bridge, "run_orca_json", cli):
            await self.send("/status")
            await self.idle()
            self.assertIn("missing", self.texts()[-1])
            self.assertEqual(peer["sessions"]["default"], "old-chat")
            ShowError.code = "runtime_unavailable"
            await self.send("/status")
            await self.idle()
            self.assertIn("指令执行失败", self.texts()[-1])
            with self.assertRaises(RuntimeError):
                await self.bridge.ensure_peer_session(PEER)
            self.assertEqual(peer["sessions"]["default"], "old-chat")
            ShowError.code = "agent_unknown"
            await self.send("replacement chat please")
            await self.idle()
        self.assertEqual(peer["sessions"]["default"], "chat-1")
        self.assertEqual(self.texts()[-1], "answer")

    async def test_switch_back_rechecks_finished_failed_stop_before_sending(self):
        admitted = asyncio.Event()
        old_record = None

        async def send(sid, operation, prompt):
            nonlocal old_record
            if prompt.endswith("old turn"):
                old_record = self.orca.push(sid, prompt, text="stale", state="running", outcome=None)
                admitted.set()
            else:
                self.orca.push(sid, prompt, text="returned safely")

        async def fail_stop(*args):
            raise RuntimeError("provider unavailable")

        self.orca.on_send = send
        self.orca.on_cancel = fail_stop
        with patch.object(bridge, "INTERRUPT_TIMEOUT_SECONDS", 0.06):
            await self.send("old turn")
            await asyncio.wait_for(admitted.wait(), 1)
            await self.send("/model codex")
            await self.idle()
            key, pending = next(iter(self.bridge._pending_orca.items()))
            self.assertTrue(pending.superseded)
            self.assertTrue(self.bridge._interrupt_tasks[key].done())
            operation = pending.cancel_params["envelope"]["clientOperationId"]
            old_record.update(state="interrupted", outcome="cancellation")
            self.orca.on_cancel = AsyncMock()
            await self.send("/model default")
            await self.send("returned after model switch")
            await self.idle()
        self.assertEqual(self.texts()[-1], "returned safely")
        self.assertNotIn("stale", self.texts())
        self.orca.on_cancel.assert_awaited_once_with(key[1], operation, old_record["turnId"])
        self.assertNotIn(key, self.bridge._interrupt_tasks)
        self.assertNotIn(key, self.bridge._pending_orca)

    async def test_compact_and_clear_use_native_fence_and_preserve_public_session(self):
        await self.send("/new")
        peer = self.bridge.store.peer(PEER)
        sid = peer["sessions"]["default"]
        old_native = self.orca.chats[sid]
        await self.send("/compact focus these facts")
        self.assertIn("已压缩", self.texts()[-1])
        await self.send("/clear bad")
        self.assertIn("无参数", self.texts()[-1])
        await self.send("/clear")
        calls = self.native_calls("agentSession.conversationCommand")
        self.assertEqual([call["command"] for call in calls], ["compact", "clear"])
        self.assertEqual(calls[0]["instructions"], "focus these facts")
        self.assertEqual(peer["sessions"]["default"], sid)
        self.assertNotEqual(self.orca.chats[sid], old_native)
        await self.send("on the successor")
        await self.idle()
        self.assertEqual(
            self.native_calls("agentSession.send")[-1]["envelope"]["sessionId"], self.orca.chats[sid]
        )

    async def test_context_command_blocks_missing_busy_or_unsupported_chat(self):
        self.assertFalse((await self.bridge._run_context_command(PEER, "compact"))["ok"])
        await self.send("/new")
        self.orca.compact_instructions = False
        self.assertIn("附带说明", (await self.bridge._run_context_command(PEER, "compact", "focus"))["error"])
        self.orca.command_support = False
        self.assertIn("不支持", (await self.bridge._run_context_command(PEER, "clear"))["error"])
        self.bridge._busy_peers.add(PEER)
        self.assertIn("执行中", (await self.bridge._run_context_command(PEER, "clear"))["error"])
        self.assertFalse(self.native_calls("agentSession.conversationCommand"))

    async def test_watcher_excludes_foreground_manual_chat_and_dedups_external_text_and_file(self):
        await self.send("/new")
        self.bridge.qq.send_text.reset_mock()
        peer = self.bridge.store.peer(PEER)
        sid = peer["sessions"]["default"]
        native = self.orca.chats[sid]
        await self.bridge._check_watcher_peer(PEER, peer)
        self.orca.push(native, "[qq-turn:123456abcdef]\n---\nold", text="stale", alias=True)
        await self.bridge._check_watcher_peer(PEER, peer)
        self.orca.push(native, "typed by desktop", text="private")
        await self.bridge._check_watcher_peer(PEER, peer)
        self.orca.push(
            native, "worker notice", text="shipped [QQ_FILE:/outbox/note.txt]", alias=True, wakeup=True
        )
        await self.bridge._check_watcher_peer(PEER, peer)
        await self.bridge._check_watcher_peer(PEER, peer)
        reloaded = bridge.SessionStore(self.state).peer(PEER)
        await self.bridge._check_watcher_peer(PEER, reloaded)
        self.assertEqual(self.texts(), ["shipped"])
        self.assertEqual(self.bridge.qq.send_file.await_count, 1)

    async def test_switching_and_native_changing_watcher_cannot_emit_old_result(self):
        await self.send("/new")
        self.bridge.qq.send_text.reset_mock()
        peer = self.bridge.store.peer(PEER)
        sid = peer["sessions"]["default"]
        first = self.orca.chats[sid]
        await self.bridge._check_watcher_peer(PEER, peer)
        self.orca.push(first, "old worker notice", text="old", wakeup=True)
        # History already visible in the successor at the switch is baselined, never replayed.
        self.orca.push(f"{first}-next", "previous cursor", text="stale", wakeup=True)
        await self.send("/clear")
        self.bridge.qq.send_text.reset_mock()
        second = self.orca.chats[sid]
        self.assertEqual(second, f"{first}-next")
        await self.bridge._check_watcher_peer(PEER, peer)
        self.orca.push(second, "worker notice", text="new", wakeup=True)
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["new"])

    async def test_qq_commands_are_plain_text_but_ipc_results_are_unchanged(self):
        for command in ("/models", "/status", "/compact", "/clear bad", "/new"):
            await self.send(command)
            await self.idle()
        self.assertEqual(len(self.texts()), 5)
        self.assertIn("【Codex】", self.texts()[0])
        self.assertIn("/model 名称", self.texts()[0])
        self.assertIn("/clear", self.texts()[3])
        for text in self.texts():
            self.assertNotIn("**", text)
            self.assertNotIn("`", text)
        result = await self.bridge._dispatch_ipc("clear", {"to": PEER, "instructions": "bad"})
        self.assertIn("`/clear`", result["error"])

    async def test_manual_and_automatic_dedup_use_rendered_text_in_both_directions(self):
        result = await self.bridge._dispatch_ipc("send", {"to": PEER, "text": "### **标题**"})
        self.assertEqual(result, {"ok": True, "message_ids": ["out"], "errors": []})
        await self.bridge._deliver_assistant_reply(PEER, "标题")
        await self.bridge._deliver_assistant_reply(PEER, "[报告](file:///outbox/report.pdf)")
        await self.bridge._send_manual(PEER, "**报告**", [])
        self.assertEqual(self.texts(), ["标题", "报告"])

    async def test_file_tags_precede_formatting_and_manual_text_cannot_trigger_upload(self):
        path = "/outbox/a **b** _c_.txt"
        tag = f"[QQ_FILE:`{path}`]"
        await self.bridge._send_manual(PEER, f"**示例** {tag}", [])
        self.bridge.qq.send_file.assert_not_awaited()
        await self.bridge._deliver_assistant_reply(PEER, f"**附件** {tag}\n`{tag}`\nNO_REPLY")
        self.assertEqual(self.bridge.qq.send_file.await_args.args, (PEER, path))
        self.assertEqual(self.bridge.qq.send_file.await_count, 1)
        self.assertEqual(self.texts(), [f"示例 {tag}", "附件"])

    async def test_manual_and_automatic_text_file_dedup_bidirectional(self):
        file1, file2 = "/outbox/a.txt", "/outbox/b.txt"
        await self.bridge._send_manual(PEER, "one", [file1])
        await self.bridge._deliver_assistant_reply(PEER, f"one [QQ_FILE:{file1}]")
        await self.bridge._deliver_assistant_reply(PEER, f"two [QQ_FILE:{file2}]")
        await self.bridge._send_manual(PEER, "two", [file2])
        self.assertEqual(self.texts(), ["one", "two"])
        self.assertEqual(self.bridge.qq.send_file.await_count, 2)

    async def test_whitespace_dedup_preserves_list_and_code_indentation(self):
        for index, (raw, expected) in enumerate([
            ("  你好  ", "你好"),
            ("  - 项1\n  - 项2", "  - 项1\n  - 项2"),
            ("\n  ```py\n    # **keep**  \n  ```\n", "    # **keep**  "),
            ("  1. 第一项\n  2. 第二项", "  1. 第一项\n  2. 第二项"),
        ]):
            with self.subTest(raw=raw):
                if index % 2:
                    await self.bridge._deliver_assistant_reply(PEER, raw)
                    await self.bridge._send_manual(PEER, raw, [])
                else:
                    await self.bridge._send_manual(PEER, raw, [])
                    await self.bridge._deliver_assistant_reply(PEER, raw)
                self.assertEqual(self.texts()[-1], expected)
                self.assertEqual(len(self.texts()), index + 1)
                key = self.bridge._delivery_key(PEER, "text", expected)
                self.assertIn(key, self.bridge._recent_deliveries)

    async def test_wrapped_file_tags_leave_no_empty_markup_or_extra_messages(self):
        for index, mark in enumerate(("*", "**", "`", "``", "````")):
            path = f"/outbox/file_{index} *a*.png"
            raw = f"{mark}[QQ_FILE:{path}]{mark}"
            self.assertEqual(self.bridge._segment_cost(raw, ("sid", str(index))), 1)
            await self.bridge._deliver_assistant_reply(PEER, raw)
            self.assertEqual(self.bridge.qq.send_file.await_args.args, (PEER, path))
        self.assertEqual(self.texts(), [])
        await self.bridge._deliver_assistant_reply(PEER, "**[QQ_FILE:/outbox/x]** 说明")
        self.assertEqual(self.texts(), ["说明"])

    async def test_underscore_and_strike_wrapped_files_do_not_send_text(self):
        for index, mark in enumerate(("_", "__", "___", "~~")):
            with self.subTest(mark=mark):
                path = f"/outbox/report_{index}.pdf"
                text = f"{mark}[QQ_FILE:{path}]{mark}"
                self.assertEqual(self.bridge._prepare_reply(text), ("", [path]))
                self.assertEqual(self.bridge._segment_cost(text, ("sid", str(index))), 1)
                await self.bridge._deliver_assistant_reply(PEER, text)
                self.assertEqual(self.bridge.qq.send_file.await_args.args, (PEER, path))
        self.bridge.qq.send_text.assert_not_awaited()

    async def test_bad_file_and_wx_tags_do_not_drop_later_deliverables(self):
        self.bridge.qq.send_file.side_effect = [QQError("upload"), "good"]
        await self.bridge._deliver_assistant_reply(PEER, "NO_REPLY")
        await self.bridge._deliver_assistant_reply(
            PEER,
            "reply [QQ_FILE:relative] [QQ_FILE:/deliverable] [WX_FILE:/ignored]\nNO_REPLY",
        )
        self.assertEqual(
            [call.args[1] for call in self.bridge.qq.send_file.await_args_list], ["relative", "/deliverable"]
        )
        self.assertIn("[WX_FILE:/ignored]", self.texts()[0])
        self.assertIn("附件无法发送", self.texts()[0])

    async def test_disallowed_peer_never_opens_session_or_invokes_commands(self):
        await self.bridge.on_qq_message(InboundQQMessage(OTHER, "in", "/new"))
        result = await self.bridge._dispatch_ipc("switch_model", {"to": OTHER, "model": "default"})
        self.assertFalse(result["ok"])
        self.assertEqual(self.orca.chats, {})
        self.assertEqual(self.bridge.store.data["peers"], {})
        self.assertFalse(self.bridge._debounce_batches)

    async def test_socket_permissions_lock_shutdown_and_status(self):
        await self.bridge.start()
        info = self.socket.stat()
        print(f"test socket stat: {info.st_mode & 0o777:o}, live Unix socket")
        if os.name != "nt":
            self.assertEqual(info.st_mode & 0o777, 0o600)
        self.assertTrue(self.socket.is_file() if os.name == "nt" else self.socket.is_socket())
        sibling = bridge.OrcaQQBridge(CONFIG)
        with self.assertRaisesRegex(RuntimeError, "already running"):
            await sibling.start()
        result = await bridge._ipc_call({"action": "status"})
        self.assertTrue(result["ok"])
        self.assertEqual(result["peer"], "B0A0…A0B0")
        self.assertNotIn(CONFIG["client_secret"], json.dumps(result))
        await self.bridge.stop()
        self.assertFalse(self.socket.exists())

    async def test_ipc_rejects_loose_permissions_and_malformed_json(self):
        await self.bridge.start()
        if os.name == "nt":
            ep = json.loads(self.socket.read_bytes())
            reader, writer = await asyncio.open_connection(ep["host"], ep["port"])
        else:
            self.socket.chmod(0o666)
            with self.assertRaisesRegex(ValueError, "unsafe"):
                await bridge._ipc_call({"action": "status"})
            self.socket.chmod(0o600)
            reader, writer = await asyncio.open_unix_connection(str(self.socket))
        try:
            writer.write(b"{bad}\n")
            await writer.drain()
            self.assertFalse(json.loads(await reader.readline())["ok"])
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

    async def test_ipc_path_actions_consume_file_and_force_new(self):
        await self.bridge.start()
        new = await bridge._ipc_call({"action": "switch_model", "model": "default", "force_new": True})
        self.assertTrue(new["ok"])
        send = await bridge._ipc_call({"action": "send", "text": "local", "files": ["/outbox/a.txt"]})
        self.assertTrue(send["ok"])
        self.assertEqual(send["message_ids"], ["out", "out"])
        clear = await bridge._ipc_call({"action": "clear"})
        self.assertTrue(clear["ok"])
        compact = await bridge._ipc_call({"action": "compact", "instructions": "focus"})
        self.assertTrue(compact["ok"])

    def test_public_cli_model_and_no_daemon_error(self):
        cli = [sys.executable, "-m", "orca_im_bridge.qq.bridge"]
        models = subprocess.run([*cli, "model"], capture_output=True, text=True, check=True)
        self.assertIn("Bot default", models.stdout)
        bad = subprocess.run([*cli, "send"], capture_output=True, text=True)
        self.assertEqual(bad.returncode, 2)
        self.assertIn("send requires", bad.stderr)
        with patch.object(bridge, "SOCKET_PATH", self.root / "missing.sock"):
            with patch("sys.stderr") as stderr:
                self.assertEqual(bridge.main(["status"]), 1)
                self.assertIn("missing control socket", str(stderr.write.call_args_list))


# --- Streaming delivery regressions (real Orca journal schema) ---

IDLE_BG = {
    "state": "monitoring",
    "workerDock": {"revision": "r1", "open": True},
    "supportsStopAll": False,
    "children": [],
}
MAIL = {"kind": "agent", "orchestration": {"message": "mail-notice", "messages": [{"from": "worker"}]}}


def jrow(item_id, sequence, body, scope=None, *, revision=1, shortened=False):
    row = {
        "itemId": item_id,
        "sequence": sequence,
        "revision": revision,
        "observedAt": 1000 + sequence,
        "shortened": shortened,
        "body": body,
    }
    if scope:
        row["turnScope"] = {"kind": "turn", "turnItemId": scope}
    return row


def say(item_id, sequence, text, scope="turn", **kwargs):
    return jrow(
        item_id,
        sequence,
        {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": text}]},
        scope,
        **kwargs,
    )


def think(item_id, sequence, scope="turn"):
    return jrow(
        item_id, sequence, {"kind": "message", "role": "reasoning", "blocks": [], "state": "completed"}, scope
    )


def tool(item_id, sequence, scope="turn", state="completed"):
    return jrow(item_id, sequence, {"kind": "tool-call", "name": "Bash", "state": state}, scope)


def reply_boundary(item_id, sequence, scope="turn"):
    return jrow(
        item_id,
        sequence,
        {"kind": "status", "providerFrame": {"kind": "reply-boundary"}, "text": "orca · reply-boundary"},
        scope,
    )


def lifecycle(item_id, sequence, opener, state="completed", outcome="success", started=100):
    body = {
        "kind": "turn",
        "turnId": f"native-{item_id}",
        "state": state,
        "userItemId": opener,
        "startedAt": started,
    }
    if outcome:
        body["outcome"] = outcome
    return jrow(item_id, sequence, body)


def ask(item_id, sequence, text, *, mail=False):
    body = {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": text}]}
    if mail:
        body["from"] = MAIL
    return jrow(item_id, sequence, body)


QQ_OPENER = "[qq-turn:0123456789ab]\n---\nquestion"


class StreamingDeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        BridgeTests.setUp(self)
        self.passive()  # A fresh inbound message: all passive replies available.

    def passive(self, seq=0, ttl=270):
        now = self.bridge.qq._clock()
        self.bridge.qq._reply[PEER] = PassiveReply("in", now, now + ttl, seq)
        return self.bridge.qq._reply[PEER]

    asyncTearDown = BridgeTests.asyncTearDown
    texts = BridgeTests.texts
    native_calls = BridgeTests.native_calls
    event = BridgeTests.event
    send = BridgeTests.send
    wait = BridgeTests.wait
    idle = BridgeTests.idle

    def prime(self, sid="logical", native="native"):
        peer = self.bridge.store.peer(PEER)
        peer["sessions"]["default"] = sid
        peer["assistant_delivery_initialized"][sid] = native
        peer["delivered_assistant_item_ids"][sid] = []
        self.orca.chats[sid] = native
        return peer

    def turn(self, **kwargs):
        values = dict(
            marker="0123456789ab",
            peer_id=PEER,
            store_sid="logical",
            native_sid="native",
            turn_item_id="turn",
            opener_item_id="open",
            operation_id="op",
        )
        values.update(kwargs)
        return bridge.QQTurn(**values)

    def files(self):
        return [call.args[1] for call in self.bridge.qq.send_file.await_args_list]

    def script(self, *pages):
        """Feed pages to the foreground poller, recording what QQ had seen at each poll."""
        seen = []
        remaining = list(pages)

        async def next_page(sid, **kwargs):
            seen.append(list(self.texts()))
            return remaining.pop(0) if len(remaining) > 1 else remaining[0]

        self.bridge._context_journal_page = AsyncMock(side_effect=next_page)
        return seen

    async def test_running_turn_streams_only_segments_sealed_by_same_turn_boundaries(self):
        peer = self.prime()
        head = [ask("open", 1, QQ_OPENER), lifecycle("turn", 2, "open", state="running", outcome=None)]
        running_1 = {"items": head + [say("a1", 3, "先看日志")], "backgroundTasks": IDLE_BG}
        running_2 = {
            "items": head + [say("a1", 4, "先看日志，再查配置", revision=2), tool("t1", 5)],
            "backgroundTasks": IDLE_BG,
        }
        running_3 = {
            "items": head
            + [
                say("a1", 4, "先看日志，再查配置", revision=2),
                tool("t1", 5),
                think("r1", 6),
                say("a2", 7, "配置有误"),
                reply_boundary("rb", 8),
                say("a3", 9, "正在修复"),
            ],
            "backgroundTasks": IDLE_BG,
        }
        done = {
            "items": [
                ask("open", 1, QQ_OPENER),
                say("a1", 4, "先看日志，再查配置", revision=2),
                tool("t1", 5),
                think("r1", 6),
                say("a2", 7, "配置有误"),
                reply_boundary("rb", 8),
                say("a3", 10, "已修复\nNO_REPLY", revision=3),
                lifecycle("turn", 11, "open", outcome="success"),
            ]
        }
        seen = self.script(running_1, running_2, running_3, done)
        state, sent = await self.bridge._wait_for_turn_reply(self.turn())
        self.assertEqual(state, "success")
        self.assertEqual(sent, ["a1", "a2", "a3"])
        self.assertEqual(self.texts(), ["先看日志，再查配置", "配置有误", "已修复"])
        # Poll 2 saw nothing yet (a1 still growing on poll 1); a1 went out right after the tool call sealed it.
        self.assertEqual(seen[:4], [[], [], ["先看日志，再查配置"], ["先看日志，再查配置", "配置有误"]])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["a1", "a2", "a3"])
        self.assertNotIn("native", peer["delivered_assistant_item_ids"])

    async def test_idle_background_dict_and_external_rows_never_seal_a_growing_reply(self):
        turn = self.turn()
        record = {"state": "running", "startedAt": 100}
        for revision, text in ((1, "半"), (2, "半句"), (3, "半句话还在写")):
            page = {
                "items": [say("live", 10 + revision, text, revision=revision)],
                "backgroundTasks": IDLE_BG,
                "hostNow": 10**9,
            }
            self.assertEqual(await self.bridge._stable_running_assistant_items(turn, page, record), [])
        live = say("live", 13, "半句话还在写", revision=3)
        externals = [
            jrow("status", 14, {"kind": "status", "text": "worker started"}),
            ask("mail", 15, "worker done", mail=True),
            jrow("system", 16, {"kind": "message", "role": "system", "blocks": []}),
            reply_boundary("other-rb", 17, scope="other-turn"),
            tool("other-tool", 18, scope="other-turn"),
            lifecycle("older-turn", 19, "older-open", started=50),  # An older turn's row revised later.
        ]
        page = {"items": [live, *externals], "backgroundTasks": IDLE_BG}
        self.assertEqual(await self.bridge._stable_running_assistant_items(turn, page, record), [])
        newer = lifecycle("newer-turn", 20, "newer-open", state="running", outcome=None, started=200)
        page["items"].append(newer)
        self.assertEqual(
            [row["itemId"] for row in await self.bridge._stable_running_assistant_items(turn, page, record)],
            ["live"],
        )

    async def test_alias_scope_resolves_once_for_streamed_segments(self):
        self.prime()
        turn = self.turn()
        self.orca.aliases[("native", "turn-alias")] = lifecycle(
            "turn", 2, "open", state="running", outcome=None
        )
        page = {"items": [say("a1", 3, "alias segment", scope="turn-alias"), tool("t1", 4)]}
        for _ in range(2):
            stable = await self.bridge._stable_running_assistant_items(turn, page, {"state": "running"})
            self.assertEqual([row["itemId"] for row in stable], ["a1"])
        self.assertEqual([call["itemId"] for call in self.native_calls("agentSession.item")], ["turn-alias"])

    async def test_worker_preempting_qq_turn_with_trailing_no_reply_still_delivers_reply_and_file(self):
        await self.send("/new")
        peer = self.bridge.store.peer(PEER)
        sid = peer["sessions"]["default"]
        native = self.orca.chats[sid]
        self.bridge.qq.send_text.reset_mock()

        async def on_send(native_sid, operation, prompt):
            # The worker mail took over the turn scope: the QQ turn ends empty and the
            # real answer lands in the worker turn, followed by a boundary and NO_REPLY.
            page = self.orca.page(native_sid)
            page["items"] = [
                ask("qq-open", 1, prompt),
                lifecycle("qq-turn", 9, "qq-open"),
                ask("mail", 3, "worker report", mail=True),
                say("real", 5, "结果如下 [QQ_FILE:/outbox/report.pdf]", scope="w-turn"),
                reply_boundary("rb", 6, scope="w-turn"),
                say("tail", 7, "\n\nNO_REPLY", scope="w-turn"),
                lifecycle("w-turn", 8, "mail"),
            ]
            page["latestTurn"] = {"itemId": "w-turn", "turn": page["items"][-1]["body"]}

        self.orca.on_send = on_send
        with self.assertLogs("orca.qq.bridge", "WARNING") as logs:
            await self.send("question")
            await self.idle()
        self.assertTrue(any("empty reply" in line for line in logs.output))
        self.assertEqual(self.texts(), [])
        await self.bridge._check_watcher_peer(PEER, peer)
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["结果如下"])
        self.assertEqual(self.files(), ["/outbox/report.pdf"])
        self.assertEqual(peer["delivered_assistant_item_ids"][sid], ["real", "tail"])
        self.assertNotIn(native, peer["delivered_assistant_item_ids"])

    async def test_consecutive_wakeups_ordered_and_latest_turn_without_sequence_sorted_after(self):
        peer = self.prime()
        page = self.orca.page("native")
        page.update(
            items=[
                ask("mail-1", 1, "worker one", mail=True),
                lifecycle("w1", 4, "mail-1"),
                say("one", 3, "第一份汇报", scope="w1"),
                ask("mail-2", 5, "worker two", mail=True),
                say("two", 7, "第二份汇报", scope="w2"),
            ],
            latestTurn={
                "itemId": "w2",
                "turn": {"state": "completed", "outcome": "success", "userItemId": "mail-2"},
            },
        )
        replies = await self.bridge._read_async_replies("native", page=page)
        self.assertEqual([turn_id for turn_id, _ in replies], ["w1", "w2"])
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["第一份汇报", "第二份汇报"])
        self.assertEqual(len(self.native_calls("agentSession.history")), 1)
        before = len(self.orca.calls)
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["第一份汇报", "第二份汇报"])
        # Delivered turns are filtered before any opener or scope lookup.
        self.assertEqual([name for name, _ in self.orca.calls[before:]], ["cli", "agentSession.history"])

    async def test_first_upgrade_baselines_history_without_replay_or_redundant_save(self):
        peer = self.bridge.store.peer(PEER)
        peer["sessions"]["default"] = "logical"
        peer["watcher_seen"]["logical"] = {"native_sid": "native", "item_id": "w1"}
        self.orca.chats["logical"] = "native"
        page = self.orca.page("native")
        page.update(
            items=[
                ask("mail-1", 1, "worker", mail=True),
                say("old", 2, "旧汇报", scope="w1"),
                lifecycle("w1", 3, "mail-1"),
                ask("mail-2", 4, "worker", mail=True),
                say("live", 5, "进行中", scope="w2"),
                lifecycle("w2", 6, "mail-2", state="running", outcome=None),
            ],
            latestTurn={"itemId": "w2", "turn": {"state": "running", "userItemId": "mail-2"}},
        )
        saves = []
        original_save = self.bridge.store.save
        self.bridge.store.save = lambda: (saves.append(1), original_save())
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), [])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["old"])
        self.assertEqual(peer["assistant_delivery_initialized"]["logical"], "native")
        self.assertEqual(len(saves), 1)
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(len(saves), 1)  # Nothing changed, nothing written.
        page["items"][-1] = lifecycle("w2", 7, "mail-2")
        page["latestTurn"] = {"itemId": "w2", "turn": page["items"][-1]["body"]}
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["进行中"])
        persisted = json.loads(self.state.read_text(encoding="utf-8"))["peers"][PEER]
        self.assertEqual(persisted["delivered_assistant_item_ids"]["logical"], ["old", "live"])

    async def test_clear_keys_state_by_logical_sid_and_reads_only_successor_native(self):
        await self.send("/new")
        peer = self.bridge.store.peer(PEER)
        sid = peer["sessions"]["default"]
        old_native = self.orca.chats[sid]
        successor = f"{old_native}-next"
        self.orca.page(successor)["items"] = [
            ask("m0", 1, "worker", mail=True),
            say("seen", 2, "旧的", scope="w0"),
            lifecycle("w0", 3, "m0"),
        ]
        start = len(self.orca.calls)
        await self.send("/clear")
        after = self.orca.calls[start:]
        command_at = next(i for i, (name, _) in enumerate(after) if name == bridge.ORCA_CONVERSATION_COMMAND)
        history_after = [
            params["sessionId"] for name, params in after[command_at:] if name == "agentSession.history"
        ]
        self.assertEqual(history_after, [successor])
        shows = [
            args[2] for name, args in after[command_at:] if name == "cli" and args[:2] == ("agent", "show")
        ]
        self.assertEqual(shows, [f"orca_session_id:{sid}"])
        self.assertEqual(peer["assistant_delivery_initialized"], {sid: successor})
        self.assertEqual(peer["delivered_assistant_item_ids"], {sid: ["seen"]})
        # A shortened item from the successor is expanded through the native ID.
        self.orca.page(successor)["items"] += [
            ask("m1", 4, "worker", mail=True),
            say("clip", 5, "预览…", scope="w1", shortened=True),
            lifecycle("w1", 6, "m1"),
        ]
        self.orca.aliases[(successor, "clip")] = say("clip", 5, "完整的长回复", scope="w1")
        self.bridge.qq.send_text.reset_mock()
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["完整的长回复"])
        self.assertIn({"sessionId": successor, "itemId": "clip"}, self.native_calls("agentSession.item"))
        self.assertEqual(peer["delivered_assistant_item_ids"], {sid: ["seen", "clip"]})

    async def test_shortened_item_whose_full_text_is_missing_stays_retryable(self):
        peer = self.prime()
        item = say("clip", 3, "预览", shortened=True)
        self.bridge._journal_item = AsyncMock(side_effect=[{}, say("clip", 3, "恢复的全文")])
        with self.assertRaises(RuntimeError):
            await self.bridge._deliver_journal_item(PEER, "logical", peer, item, native_sid="native")
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], [])
        self.assertTrue(
            await self.bridge._deliver_journal_item(PEER, "logical", peer, item, native_sid="native")
        )
        self.assertEqual(self.texts(), ["恢复的全文"])
        self.assertEqual(self.bridge._journal_item.await_args_list[0].args, ("native", "clip"))

    async def test_running_empty_text_is_not_settled_but_finished_empty_text_is(self):
        peer = self.prime()
        empty = say("blank", 3, "   ")
        self.assertFalse(
            await self.bridge._deliver_journal_item(
                PEER, "logical", peer, empty, native_sid="native", turn=self.turn(), final=False
            )
        )
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], [])
        self.assertFalse(
            await self.bridge._deliver_journal_item(
                PEER, "logical", peer, empty, native_sid="native", turn=self.turn(), final=True
            )
        )
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["blank"])

    async def test_text_retry_never_resends_attachment_for_foreground_or_async_item(self):
        for label, turn in (("foreground", self.turn()), ("async", None)):
            with self.subTest(label):
                peer = self.prime()
                self.bridge.qq.send_text.reset_mock()
                self.bridge.qq.send_file.reset_mock()
                self.bridge.qq.send_text.side_effect = [QQError("temporary"), ["out"]]
                item = say(f"{label}-item", 3, f"正文 [QQ_FILE:/outbox/{label}.pdf]")
                with self.assertRaises(QQError):
                    await self.bridge._deliver_journal_item(
                        PEER, "logical", peer, item, native_sid="native", turn=turn
                    )
                self.assertEqual(self.files(), [f"/outbox/{label}.pdf"])
                self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], [])
                self.assertTrue(
                    await self.bridge._deliver_journal_item(
                        PEER, "logical", peer, item, native_sid="native", turn=turn
                    )
                )
                self.assertEqual(self.files(), [f"/outbox/{label}.pdf"])
                self.assertEqual(self.texts(), ["正文", "正文"])
                self.assertNotIn(("logical", f"{label}-item"), self.bridge._attachment_delivery)
                self.bridge.qq.send_text.side_effect = None
        for index in range(bridge.ATTACHMENT_CACHE_LIMIT + 5):
            self.bridge._attachment_delivery[("logical", f"x{index}")] = set()
        await self.bridge._deliver_assistant_reply(PEER, "ok", item_key=("logical", "last"))
        self.assertLessEqual(len(self.bridge._attachment_delivery), bridge.ATTACHMENT_CACHE_LIMIT)

    async def test_deliver_items_keeps_ids_sent_before_a_later_failure(self):
        peer = self.prime()
        self.bridge.qq.send_text.side_effect = [["out"], QQError("second failed")]
        sent = []
        with self.assertRaises(QQError):
            await self.bridge._deliver_items(
                PEER,
                "logical",
                peer,
                [say("s2", 4, "二"), say("s1", 3, "一")],
                native_sid="native",
                sent_ids=sent,
            )
        self.assertEqual(sent, ["s1"])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["s1"])

    async def test_terminal_turn_with_opener_on_first_page_reads_no_older_page(self):
        self.prime()
        page = {
            "items": [ask("open", 1, QQ_OPENER), say("reply", 3, "好的"), lifecycle("turn", 4, "open")],
            "hasOlder": True,
            "window": {"nextCursor": {"sequence": 1}},
        }
        self.script(page)
        state, sent = await self.bridge._wait_for_turn_reply(self.turn())
        self.assertEqual((state, sent), ("success", ["reply"]))
        self.assertEqual(self.bridge._context_journal_page.await_count, 1)

    async def test_terminal_long_turn_pages_back_until_its_opener(self):
        self.prime()
        tail = [say("late", 140, "后半段")]
        tail += [tool(f"tool-{i}", 141 + i) for i in range(58)]
        tail.append(lifecycle("turn", 200, "open"))  # Re-sequenced when the turn completed.
        first = {"items": tail, "hasOlder": True, "window": {"nextCursor": {"sequence": 140}}}
        middle = {
            "items": [say("mid", 90, "中段")] + [tool(f"m-{i}", 91 + i) for i in range(40)],
            "hasOlder": True,
            "window": {"nextCursor": {"sequence": 90}},
        }
        oldest = {
            "items": [ask("open", 1, QQ_OPENER), say("early", 3, "前半段")],
            "hasOlder": True,
            "window": {"nextCursor": {"sequence": 1}},
        }
        pages = [first, middle, oldest]

        async def history(sid, *, limit, before=None):
            return pages.pop(0)

        self.bridge._context_journal_page = AsyncMock(side_effect=history)
        state, sent = await self.bridge._wait_for_turn_reply(self.turn())
        self.assertEqual(state, "success")
        self.assertEqual(sent, ["early", "mid", "late"])
        # Undelivered segments of a finished turn go out as one reply.
        self.assertEqual(self.texts(), ["前半段\n\n中段\n\n后半段"])
        befores = [call.kwargs.get("before") for call in self.bridge._context_journal_page.await_args_list]
        self.assertEqual(befores, [None, {"sequence": 140}, {"sequence": 90}])

    async def test_terminal_repeated_cursor_is_refused(self):
        self.prime()
        loop = {
            "items": [say("x", 5, "x"), lifecycle("turn", 6, "open")],
            "hasOlder": True,
            "window": {"nextCursor": {"sequence": 5}},
        }
        self.bridge._context_journal_page = AsyncMock(return_value=loop)
        with self.assertRaisesRegex(RuntimeError, "repeated"):
            await self.bridge._terminal_scoped_items(self.turn(), loop)

    async def test_terminal_persistent_delivery_failure_stops_after_bounded_rounds(self):
        self.prime()
        turn = self.turn()
        self.bridge._pending_orca[(PEER, "native")] = turn
        self.script(
            {"items": [ask("open", 1, QQ_OPENER), say("reply", 3, "好的"), lifecycle("turn", 4, "open")]}
        )
        self.bridge.qq.send_text.side_effect = QQError("quota exhausted")
        with patch.object(bridge, "SEGMENT_RETRY_BASE_SECONDS", 0):
            with self.assertRaisesRegex(QQError, "quota"):
                await self.bridge._wait_for_turn_reply(turn)
        self.assertEqual(
            self.bridge.qq.send_text.await_count,
            bridge.SEGMENT_SEND_ATTEMPTS * bridge.TERMINAL_DELIVERY_ROUNDS,
        )
        self.assertNotIn((PEER, "native"), self.bridge._pending_orca)

    async def test_running_transient_failure_retries_and_keeps_watching_the_turn(self):
        peer = self.prime()
        running = {
            "items": [
                ask("open", 1, QQ_OPENER),
                lifecycle("turn", 2, "open", state="running", outcome=None),
                say("seg", 3, "阶段汇报"),
                tool("t1", 4),
            ]
        }
        done = {
            "items": [
                ask("open", 1, QQ_OPENER),
                say("seg", 3, "阶段汇报"),
                tool("t1", 4),
                say("final", 5, "完成"),
                lifecycle("turn", 6, "open"),
            ]
        }
        self.script(running, done)
        self.bridge.qq.send_text.side_effect = [QQError("temporary"), ["out"], ["out"]]
        with patch.object(bridge, "SEGMENT_RETRY_BASE_SECONDS", 0):
            state, sent = await self.bridge._wait_for_turn_reply(self.turn())
        self.assertEqual((state, sent), ("success", ["seg", "final"]))
        self.assertEqual(
            [call.args[1] for call in self.bridge.qq.send_text.await_args_list],
            ["阶段汇报", "阶段汇报", "完成"],
        )
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["seg", "final"])

    async def test_interrupt_stops_old_segments_and_watcher_never_replays_them(self):
        peer = self.prime()
        turn = self.turn()

        async def send_then_interrupt(peer_id, text, **kwargs):
            turn.superseded = True  # A new QQ message arrives while this segment is sent.
            return ["out"]

        self.bridge.qq.send_text.side_effect = send_then_interrupt
        await self.bridge._deliver_items(
            PEER,
            "logical",
            peer,
            [say("a", 3, "第一段"), say("b", 5, "旧的第二段")],
            native_sid="native",
            turn=turn,
        )
        self.assertEqual(self.texts(), ["第一段"])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["a"])
        self.bridge.qq.send_text.side_effect = None
        page = self.orca.page("native")
        page.update(
            items=[
                ask("open", 1, QQ_OPENER),
                say("a", 3, "第一段"),
                say("b", 5, "旧的第二段"),
                lifecycle("turn", 6, "open", state="interrupted", outcome="cancellation"),
            ]
        )
        await self.bridge._check_watcher_peer(PEER, peer)
        page["items"][-1] = lifecycle("turn", 7, "open")  # Even if Orca records it as completed.
        self.bridge._async_ignored_turns.clear()
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["第一段"])

    async def test_async_failure_backs_off_without_marking_delivered(self):
        peer = self.prime()
        page = self.orca.page("native")
        page.update(
            items=[
                ask("mail", 1, "worker", mail=True),
                say("r", 2, "汇报", scope="w"),
                lifecycle("w", 3, "mail"),
            ]
        )
        self.bridge.qq.send_text.side_effect = QQError("temporary")
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], [])
        self.assertEqual(self.bridge._async_retry[("logical", "r")][0], 1)
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.bridge.qq.send_text.await_count, 1)  # Still backing off.
        self.bridge._async_retry[("logical", "r")] = (1, 0.0)
        self.bridge.qq.send_text.side_effect = None
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["r"])
        self.assertNotIn(("logical", "r"), self.bridge._async_retry)

    async def test_manual_qq_ctl_and_streamed_segment_never_duplicate(self):
        peer = self.prime()
        await self.bridge._send_manual(PEER, "已发送报告", ["/outbox/a.pdf"])
        self.assertTrue(
            await self.bridge._deliver_journal_item(
                PEER,
                "logical",
                peer,
                say("s1", 3, "已发送报告 [QQ_FILE:/outbox/a.pdf]"),
                native_sid="native",
                turn=self.turn(),
            )
        )
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["s1"])
        await self.bridge._deliver_journal_item(
            PEER, "logical", peer, say("s2", 4, "第二段 [QQ_FILE:/outbox/b.pdf]"), native_sid="native"
        )
        await self.bridge._send_manual(PEER, "第二段", ["/outbox/b.pdf"])
        self.assertEqual(self.texts(), ["已发送报告", "第二段"])
        self.assertEqual(self.files(), ["/outbox/a.pdf", "/outbox/b.pdf"])

    async def test_trailing_no_reply_stripped_and_bare_no_reply_skipped(self):
        self.assertEqual(bridge._strip_no_reply_suffix("完成\nNO_REPLY"), "完成")
        self.assertEqual(bridge._strip_no_reply_suffix("完成\n\n  NO_REPLY \n"), "完成")
        self.assertEqual(bridge._strip_no_reply_suffix("说 NO_REPLY 这个词"), "说 NO_REPLY 这个词")
        self.assertTrue(bridge._is_no_reply("\n\nNO_REPLY\n"))
        peer = self.prime()
        rows = [
            say("tail", 3, "完成\nNO_REPLY"),
            say("bare", 4, "\n\nNO_REPLY\n"),
            say("file", 5, "[QQ_FILE:/outbox/c.pdf]\nNO_REPLY"),
        ]
        sent = await self.bridge._deliver_items(PEER, "logical", peer, rows, native_sid="native")
        self.assertEqual(sent, ["tail", "file"])
        self.assertEqual(self.texts(), ["完成"])
        self.assertEqual(self.files(), ["/outbox/c.pdf"])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["tail", "bare", "file"])
        self.assertTrue(await self.bridge._deliver_assistant_reply(PEER, "NO_REPLY"))
        self.assertEqual(self.texts(), ["完成"])

    async def test_delivered_list_is_trimmed_but_a_long_turn_never_replays_early_segments(self):
        peer = self.prime()
        turn = self.turn()
        rows = [say(f"s{i}", i + 1, f"段{i}") for i in range(bridge.DELIVERED_ASSISTANT_ITEM_LIMIT + 3)]
        await self.bridge._deliver_items(PEER, "logical", peer, rows, native_sid="native", turn=turn)
        self.assertEqual(
            len(peer["delivered_assistant_item_ids"]["logical"]), bridge.DELIVERED_ASSISTANT_ITEM_LIMIT
        )
        count = self.bridge.qq.send_text.await_count
        await self.bridge._deliver_items(PEER, "logical", peer, rows, native_sid="native", turn=turn)
        self.assertEqual(self.bridge.qq.send_text.await_count, count)

    async def test_async_retry_gives_up_after_max_attempts_and_later_turns_still_deliver(self):
        peer = self.prime()
        page = self.orca.page("native")
        page.update(
            items=[
                ask("mail-1", 1, "worker", mail=True),
                say("bad", 2, "坏", scope="w1"),
                lifecycle("w1", 3, "mail-1"),
                ask("mail-2", 4, "worker", mail=True),
                say("good", 5, "好", scope="w2"),
                lifecycle("w2", 6, "mail-2"),
            ]
        )

        async def flaky(peer_id, text, **kwargs):
            if text == "坏":
                raise QQError("rejected")
            return ["out"]

        self.bridge.qq.send_text.side_effect = flaky
        self.bridge._async_retry[("logical", "bad")] = (bridge.ASYNC_MAX_ATTEMPTS - 1, 0.0)
        with self.assertLogs("orca.qq.bridge", "ERROR"):
            await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(peer["abandoned_assistant_item_ids"]["logical"], ["bad"])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["good"])
        self.assertNotIn(("logical", "bad"), self.bridge._async_retry)
        persisted = json.loads(self.state.read_text(encoding="utf-8"))["peers"][PEER]
        self.assertEqual(persisted["abandoned_assistant_item_ids"]["logical"], ["bad"])
        calls = self.bridge.qq.send_text.await_count
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.bridge.qq.send_text.await_count, calls)
        # A huge failure count can neither overflow the backoff nor exceed the cap.
        with patch.object(bridge, "ASYNC_MAX_ATTEMPTS", 10**6):
            self.bridge._async_retry[("logical", "x")] = (5000, 0.0)
            self.assertFalse(self.bridge._defer_async_item(peer, "logical", "x"))
        failures, retry_at = self.bridge._async_retry[("logical", "x")]
        self.assertEqual(failures, 5001)
        self.assertLessEqual(retry_at - time.monotonic(), bridge.ASYNC_RETRY_MAX_SECONDS)

    async def test_terminal_paging_refuses_partial_history(self):
        self.prime()
        first = {
            "items": [say("late", 50, "后"), lifecycle("turn", 60, "open")],
            "hasOlder": True,
            "window": {"nextCursor": {"sequence": 50}},
        }
        cases = {
            "without a cursor": {"items": [say("mid", 20, "中")], "hasOlder": True, "window": {}},
            "empty page": {"items": [], "hasOlder": True, "window": {"nextCursor": {"sequence": 1}}},
        }
        for message, older in cases.items():
            with self.subTest(message):
                self.bridge._context_journal_page = AsyncMock(return_value=older)
                with self.assertRaisesRegex(RuntimeError, message):
                    await self.bridge._terminal_scoped_items(self.turn(), first)
        pages = iter(range(1, 100))

        async def endless(sid, *, limit, before=None):
            n = next(pages)
            return {
                "items": [tool(f"t{n}", 50 - n)],
                "hasOlder": True,
                "window": {"nextCursor": {"sequence": -n}},
            }

        self.bridge._context_journal_page = AsyncMock(side_effect=endless)
        with (
            patch.object(bridge, "TERMINAL_MAX_PAGES", 3),
            self.assertRaisesRegex(RuntimeError, "more journal pages"),
        ):
            await self.bridge._terminal_scoped_items(self.turn(), first)
        self.assertEqual(self.bridge._context_journal_page.await_count, 3)
        # The journal's own start is complete history even without the opener.
        self.bridge._context_journal_page = AsyncMock(
            return_value={"items": [say("early", 2, "前")], "hasOlder": False}
        )
        items = await self.bridge._terminal_scoped_items(self.turn(), first)
        self.assertEqual([row["itemId"] for row in items], ["early", "late"])

        # A terminal page error is retried a bounded number of times, then reported.
        async def broken(sid, *, limit, before=None):
            return cases["empty page"] if before else first

        self.bridge._context_journal_page = AsyncMock(side_effect=broken)
        with (
            patch.object(bridge, "SEGMENT_RETRY_BASE_SECONDS", 0),
            patch.object(bridge, "TURN_POLL_SECONDS", 0),
        ):
            with self.assertRaisesRegex(RuntimeError, "empty page"):
                await self.bridge._wait_for_turn_reply(self.turn())
        older_reads = [
            call for call in self.bridge._context_journal_page.await_args_list if call.kwargs.get("before")
        ]
        self.assertEqual(len(older_reads), bridge.SEGMENT_SEND_ATTEMPTS * bridge.TERMINAL_DELIVERY_ROUNDS)

    async def test_self_opened_synthetic_turn_is_delivered_without_opener_lookup(self):
        peer = self.prime()
        self.orca.page("native").update(
            items=[lifecycle("auto", 2, "auto"), say("s", 3, "定时任务汇报", scope="auto")]
        )
        self.bridge._journal_opener = AsyncMock(side_effect=AssertionError("no opener lookup"))
        await self.bridge._check_watcher_peer(PEER, peer)
        self.assertEqual(self.texts(), ["定时任务汇报"])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["s"])

    async def test_mid_turn_segments_keep_one_passive_reply_for_the_final_answer(self):
        self.prime()
        reply = self.passive(seq=2)  # Two passive replies left for this inbound message.

        async def passive_send(peer_id, text, **kwargs):
            reply.seq += len(list(bridge.chunk_text(text)))
            return ["out"]

        self.bridge.qq.send_text.side_effect = passive_send
        head = [ask("open", 1, QQ_OPENER), lifecycle("turn", 2, "open", state="running", outcome=None)]
        running_1 = {"items": head + [say("a1", 3, "第一段"), tool("t1", 4)]}
        running_2 = {
            "items": head + [say("a1", 3, "第一段"), tool("t1", 4), say("a2", 5, "第二段"), tool("t2", 6)]
        }
        running_3 = {"items": running_2["items"] + [say("a3", 7, "第三段"), reply_boundary("rb", 8)]}
        done = {
            "items": [
                ask("open", 1, QQ_OPENER),
                say("a1", 3, "第一段"),
                tool("t1", 4),
                say("a2", 5, "第二段"),
                tool("t2", 6),
                say("a3", 7, "第三段"),
                reply_boundary("rb", 8),
                say("a4", 9, "结论"),
                lifecycle("turn", 10, "open"),
            ]
        }
        seen = self.script(running_1, running_2, running_3, done)
        turn = self.turn()
        state, sent = await self.bridge._wait_for_turn_reply(turn)
        self.assertEqual(state, "success")
        self.assertTrue(turn.passive_hold)
        self.assertEqual(seen[2:4], [["第一段"], ["第一段"]])  # Held while only one passive reply was left.
        self.assertEqual(self.texts(), ["第一段", "第二段\n\n第三段\n\n结论"])
        self.assertEqual(sent, ["a1", "a2", "a3", "a4"])
        self.assertEqual(reply.seq, bridge.PASSIVE_LIMIT)  # The final answer used the reserved passive reply.

    async def test_budget_and_segments_use_the_same_rendered_body_once(self):
        peer = self.prime()
        turn = self.turn()
        text = "`**literal**` [短](file:///" + "x" * 4000 + ")"
        self.assertEqual(self.bridge._segment_cost(text, ("logical", "s1")), 1)
        self.assertEqual(self.bridge._segment_cost(text + " [QQ_FILE:/outbox/x]", ("logical", "s1")), 2)
        sent = []
        await self.bridge._deliver_running_segments(turn, peer, [say("s1", 3, text)], sent)
        rows = [say("s2", 5, "### 结论"), say("s3", 7, "```py\n    # **literal**\n```")]
        await self.bridge._deliver_final_segments(turn, peer, rows, sent)
        self.assertEqual(sent, ["s1", "s2", "s3"])
        self.assertEqual(self.texts(), ["**literal** 短", "结论\n\n    # **literal**"])

    async def test_journal_indentation_survives_until_dedup(self):
        peer = self.prime()
        text = "  - first\n  - second"
        await self.bridge._send_manual(PEER, text, [])
        await self.bridge._deliver_final_segments(self.turn(), peer, [say("s1", 3, text + "\nNO_REPLY")], [])
        self.assertEqual(self.texts(), [text])

    async def test_passive_budget_counts_chunks_files_and_closing_windows(self):
        self.passive(seq=1)
        self.assertEqual(self.bridge._passive_budget(PEER), bridge.PASSIVE_LIMIT - 1)
        self.passive(seq=0, ttl=bridge.PASSIVE_EXPIRY_MARGIN_SECONDS - 1)
        self.assertEqual(self.bridge._passive_budget(PEER), 0)
        self.bridge.qq._reply.clear()
        self.assertEqual(self.bridge._passive_budget(PEER), 0)
        key = ("logical", "item")
        self.assertEqual(
            self.bridge._segment_cost("x" * 4000 + " [QQ_FILE:/a.pdf] [QQ_FILE:/b.pdf]\nNO_REPLY", key), 5
        )
        self.bridge._attachment_delivery[key] = {"/a.pdf"}
        self.assertEqual(self.bridge._segment_cost("短 [QQ_FILE:/a.pdf] [QQ_FILE:/b.pdf]", key), 2)

    async def test_several_no_reply_lines_are_not_counted_as_sent(self):
        self.assertTrue(bridge._is_no_reply("NO_REPLY\n\nNO_REPLY\n"))
        self.assertFalse(bridge._is_no_reply("NO_REPLY 但还有话"))
        self.assertEqual(bridge._strip_no_reply_suffix("完成\nNO_REPLY\n\nNO_REPLY"), "完成")
        peer = self.prime()
        sent = await self.bridge._deliver_items(
            PEER,
            "logical",
            peer,
            [say("n", 3, "NO_REPLY\nNO_REPLY"), say("d", 4, "完成\nNO_REPLY\nNO_REPLY")],
            native_sid="native",
        )
        self.assertEqual(sent, ["d"])
        self.assertEqual(self.texts(), ["完成"])
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["n", "d"])

    async def test_baseline_resolves_alias_scopes_of_a_running_turn(self):
        peer = self.bridge.store.peer(PEER)
        self.orca.aliases[("native", "run-alias")] = lifecycle("run", 4, "m2", state="running", outcome=None)
        items = [
            ask("m1", 1, "worker", mail=True),
            say("old", 2, "旧", scope="w1"),
            lifecycle("w1", 3, "m1"),
            lifecycle("run", 4, "m2", state="running", outcome=None),
            say("live", 5, "进行中", scope="run-alias"),
        ]
        self.assertTrue(await self.bridge._ensure_delivery_baseline(peer, "logical", "native", items))
        self.assertEqual(peer["delivered_assistant_item_ids"]["logical"], ["old"])

    async def test_final_merge_never_resends_a_file_sent_by_an_earlier_segment_attempt(self):
        peer = self.prime()
        turn = self.turn()
        rows = [say("a2", 5, "第二段 [QQ_FILE:/outbox/r.pdf]"), say("a3", 7, "结论")]
        self.bridge.qq.send_text.side_effect = QQError("temporary")
        with self.assertRaises(QQError):
            await self.bridge._deliver_journal_item(
                PEER, "logical", peer, rows[0], native_sid="native", turn=turn
            )
        self.bridge.qq.send_text.side_effect = None
        sent = []
        await self.bridge._deliver_final_segments(turn, peer, rows, sent)
        self.assertEqual(sent, ["a2", "a3"])
        self.assertEqual(self.files(), ["/outbox/r.pdf"])
        self.assertEqual(self.texts()[-1], "第二段\n\n结论")
        self.assertFalse(self.bridge._attachment_delivery)
