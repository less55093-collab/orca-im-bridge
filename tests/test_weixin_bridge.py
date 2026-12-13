import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from orca_im_bridge.weixin import bridge

IDLE_BG = {
    "state": "monitoring",
    "workerDock": {"revision": "r1", "open": True},
    "supportsStopAll": False,
    "children": [],
}


def assistant(item_id, sequence, text, turn_id="turn", revision=1, shortened=False):
    return {
        "itemId": item_id,
        "sequence": sequence,
        "revision": revision,
        "observedAt": 1000,
        "shortened": shortened,
        "turnScope": {"kind": "turn", "turnItemId": turn_id},
        "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": text}]},
    }


def boundary(item_id, sequence, turn_id="turn"):
    return {
        "itemId": item_id,
        "sequence": sequence,
        "turnScope": {"kind": "turn", "turnItemId": turn_id},
        "body": {
            "kind": "status",
            "providerFrame": {"kind": "reply-boundary"},
            "text": "orca · reply-boundary",
        },
    }


class FakeWeixin:
    owner_user_id = "owner"

    def __init__(self):
        self.texts, self.files, self.typing = [], [], []
        self.fail_text = 0

    async def send_text(self, peer_id, text):
        if self.fail_text:
            self.fail_text -= 1
            raise RuntimeError("temporary send failure")
        self.texts.append((peer_id, text))
        return [f"text-{len(self.texts)}"]

    async def send_file(self, peer_id, path):
        self.files.append((peer_id, path))
        return f"file-{len(self.files)}"

    async def set_typing(self, peer_id, *, start):
        self.typing.append((peer_id, start))


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.bridge = object.__new__(bridge.OrcaWeixinBridge)
        self.bridge.store = bridge.SessionStore(Path(self.temp.name) / "sessions.json")
        self.bridge.wx = FakeWeixin()
        self.bridge._recent_manual_hashes = {}
        self.bridge._attachment_delivery = {}
        self.bridge._active_turns = bridge.Counter()
        self.bridge._debounce_batches = {}
        self.bridge._peer_locks = {}

    def tearDown(self):
        self.temp.cleanup()

    def peer(self):
        peer = self.bridge.store.peer("owner")
        peer["assistant_delivery_initialized"] = {"sid": True}
        peer["delivered_assistant_item_ids"] = {"sid": []}
        return peer

    async def test_true_same_turn_boundaries_deliver_segments_and_ignore_no_reply(self):
        peer = self.peer()
        with tempfile.NamedTemporaryFile() as attachment:
            rows = [
                assistant("a", 1, "A"),
                {
                    "itemId": "tool",
                    "sequence": 2,
                    "turnScope": {"turnItemId": "turn"},
                    "body": {"kind": "tool-call"},
                },
                assistant("b", 3, f"B [WX_FILE:{attachment.name}]"),
                boundary("rb", 4),
                assistant("nr", 5, "\n\nNO_REPLY"),
                assistant("c", 6, "C"),
            ]
            found = self.bridge._stable_running_assistant_items(
                "ns", {"items": rows, "backgroundTasks": IDLE_BG}, "turn"
            )
            self.assertEqual([row["itemId"] for row in found], ["a", "b", "nr"])
            await self.bridge._deliver_items("owner", "sid", peer, found, native_sid="ns", keep_typing=True)
            self.assertEqual([t for _, t in self.bridge.wx.texts], ["A", "B"])
            self.assertEqual(len(self.bridge.wx.files), 1)
            self.assertEqual(self.bridge.wx.typing, [("owner", True), ("owner", True)])
            await self.bridge._deliver_items("owner", "sid", peer, rows, native_sid="ns")
            self.assertEqual([t for _, t in self.bridge.wx.texts], ["A", "B", "C"])
            self.assertEqual(peer["delivered_assistant_item_ids"]["sid"], ["a", "b", "nr", "c"])

    async def test_streaming_revisions_and_idle_background_never_truncate_after_three_seconds(self):
        item = assistant("live", 1, "half", revision=1)
        for revision, text in ((1, "half"), (2, "half sentence"), (3, "half sentence growing")):
            item = assistant("live", 1, text, revision=revision)
            page = {"items": [item], "backgroundTasks": IDLE_BG, "hostNow": 999999}
            self.assertFalse(self.bridge._stable_running_assistant_items("ns", page, "turn"))
        active = {"tasks": [{"state": "running"}], "children": []}
        self.assertFalse(
            self.bridge._stable_running_assistant_items(
                "ns", {"items": [item], "backgroundTasks": active}, "turn"
            )
        )

    async def test_cross_turn_user_status_and_system_items_do_not_seal(self):
        item = assistant("live", 1, "still growing")
        externals = [
            {"itemId": "external-status", "sequence": 2, "body": {"kind": "status", "text": "notice"}},
            {"itemId": "mail", "sequence": 3, "body": {"kind": "message", "role": "user", "blocks": []}},
            {"itemId": "system", "sequence": 4, "body": {"kind": "message", "role": "system", "blocks": []}},
        ]
        self.assertEqual(
            self.bridge._stable_running_assistant_items(
                "ns", {"items": [item, *externals], "backgroundTasks": IDLE_BG}, "turn"
            ),
            [],
        )
        self.assertEqual(
            self.bridge._stable_running_assistant_items(
                "ns", {"items": [item, boundary("rb", 2, "other")], "backgroundTasks": IDLE_BG}, "turn"
            ),
            [],
        )

    async def test_legacy_baseline_marks_all_visible_history_not_duplicate_hash_watermark(self):
        peer = self.peer()
        peer.pop("assistant_delivery_initialized")
        peer.pop("delivered_assistant_item_ids")
        peer["last_seen_assistant_hash"] = {"sid": bridge._hash_text("NO_REPLY")}
        rows = [
            assistant("old", 1, "NO_REPLY"),
            assistant("repeated", 2, "好的"),
            assistant("desktop", 3, "NO_REPLY"),
        ]
        self.assertTrue(self.bridge._ensure_delivery_baseline(peer, "sid", rows))
        self.assertEqual(peer["delivered_assistant_item_ids"]["sid"], ["old", "repeated", "desktop"])
        self.assertFalse(self.bridge._ensure_delivery_baseline(peer, "sid", rows))

    async def test_native_store_ids_separate_for_shortened_delivery(self):
        peer = self.peer()
        turn = bridge.WeixinTurn(peer_id="owner", native_sid="native-new", store_sid="sid")
        item = assistant("short", 1, "", shortened=True)
        self.bridge._journal_item = AsyncMock(return_value=assistant("short", 1, "expanded"))
        await self.bridge._deliver_items("owner", "sid", peer, [item], native_sid="native-new", turn=turn)
        self.bridge._journal_item.assert_awaited_once_with("native-new", "short")
        self.assertEqual(peer["delivered_assistant_item_ids"]["sid"], ["short"])
        self.assertEqual([t for _, t in self.bridge.wx.texts], ["expanded"])

    async def test_clear_successor_native_session_extends_store_key_baseline(self):
        peer = self.peer()
        self.assertTrue(
            self.bridge._ensure_delivery_baseline(
                peer, "sid", [assistant("old-native-history", 1, "old")], force=True
            )
        )
        self.assertEqual(peer["delivered_assistant_item_ids"]["sid"], ["old-native-history"])
        self.assertFalse(
            self.bridge._ensure_delivery_baseline(peer, "sid", [assistant("same-native", 2, "not forced")])
        )

    async def test_clear_uses_native_history_once_and_logical_id_for_session_read(self):
        peer = self.peer()
        peer["sessions"]["default"] = "logical-sid"
        self.bridge._busy_peers = set()
        self.bridge._pending_orca = {}
        self.bridge._resolve_native_session = AsyncMock(return_value="native-after-clear")
        self.bridge._read_session_state_and_last_assistant = AsyncMock(return_value=("idle", "last"))
        self.bridge._context_journal_page = AsyncMock(
            side_effect=[
                {"fence": 1},
                {"items": [assistant("new-baseline", 1, "fresh")]},
            ]
        )
        with (
            patch.object(
                bridge,
                "run_orca_json",
                new=AsyncMock(
                    return_value={
                        "result": {"kind": "chat", "orcaSessionId": "logical-sid", "places": []},
                    }
                ),
            ),
            patch.object(
                bridge,
                "run_orca_native_json",
                new=AsyncMock(
                    side_effect=[
                        {"conversationCommands": ["clear"]},
                        {"ok": True, "value": {"state": "completed", "command": "clear"}},
                    ]
                ),
            ),
        ):
            result = await self.bridge._run_context_command("owner", "clear")
        self.assertTrue(result["ok"])
        self.assertEqual(self.bridge._context_journal_page.await_count, 2)
        self.assertEqual(self.bridge._context_journal_page.await_args_list[1].args[0], "native-after-clear")
        self.assertEqual(
            self.bridge._read_session_state_and_last_assistant.await_args_list,
            [unittest.mock.call("logical-sid"), unittest.mock.call("logical-sid")],
        )

    async def test_shortened_missing_full_item_is_retryable(self):
        peer = self.peer()
        item = assistant("short", 1, "", shortened=True)
        self.bridge._journal_item = AsyncMock(side_effect=[{}, assistant("short", 1, "recovered")])
        with self.assertRaises(RuntimeError):
            await self.bridge._deliver_journal_item("owner", "sid", peer, item)
        self.assertEqual(peer["delivered_assistant_item_ids"]["sid"], [])
        self.assertTrue(await self.bridge._deliver_journal_item("owner", "sid", peer, item))

    async def test_send_retry_does_not_repeat_successful_attachment(self):
        peer = self.peer()
        with tempfile.NamedTemporaryFile() as attachment:
            turn = bridge.WeixinTurn(peer_id="owner", native_sid="ns", store_sid="sid")
            item = assistant("item", 1, f"body [WX_FILE:{attachment.name}]")
            self.bridge.wx.fail_text = 1
            with self.assertRaises(RuntimeError):
                await self.bridge._deliver_journal_item(
                    "owner", "sid", peer, item, native_sid="ns", turn=turn
                )
            self.assertEqual(len(self.bridge.wx.files), 1)
            self.assertTrue(
                await self.bridge._deliver_journal_item(
                    "owner", "sid", peer, item, native_sid="ns", turn=turn
                )
            )
            self.assertEqual(len(self.bridge.wx.files), 1)
            self.assertEqual([t for _, t in self.bridge.wx.texts], ["body"])

    async def test_async_delivery_attachment_cache_works_without_turn(self):
        peer = self.peer()
        with tempfile.NamedTemporaryFile() as attachment:
            item = assistant("async-item", 2, f"body [WX_FILE:{attachment.name}]")
            self.bridge.wx.fail_text = 1
            with self.assertRaises(RuntimeError):
                await self.bridge._deliver_journal_item("owner", "sid", peer, item, native_sid="ns")
            self.assertEqual(len(self.bridge.wx.files), 1)
            self.assertTrue(
                await self.bridge._deliver_journal_item("owner", "sid", peer, item, native_sid="ns")
            )
            self.assertEqual(len(self.bridge.wx.files), 1)

    async def test_deliver_items_keeps_successful_ids_when_later_segment_fails(self):
        peer = self.peer()
        sent_ids = []
        first, second = assistant("first", 1, "one"), assistant("second", 2, "two")
        original = self.bridge._deliver_journal_item
        calls = 0

        async def fail_second(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("second segment failed")
            return await original(*args, **kwargs)

        self.bridge._deliver_journal_item = fail_second
        with self.assertRaisesRegex(OSError, "second segment"):
            await self.bridge._deliver_items("owner", "sid", peer, [first, second], sent_ids=sent_ids)
        self.assertEqual(sent_ids, ["first"])

    async def test_running_turn_retries_transient_delivery_without_abandoning_watch(self):
        self.peer()
        turn = bridge.WeixinTurn(
            peer_id="owner", native_sid="ns", store_sid="sid", turn_item_id="turn", operation_id="op"
        )
        running = {
            "items": [
                assistant("a", 1, "segment"),
                {
                    "itemId": "tool",
                    "sequence": 2,
                    "turnScope": {"turnItemId": "turn"},
                    "body": {"kind": "tool-call"},
                },
            ],
            "backgroundTasks": IDLE_BG,
        }
        completed = {"items": [assistant("a", 1, "segment")], "backgroundTasks": IDLE_BG}
        self.bridge._context_journal_page = AsyncMock(side_effect=[running, completed])
        self.bridge._find_weixin_turn = AsyncMock(
            side_effect=[{"state": "running"}, {"state": "completed", "outcome": "success"}]
        )
        original = self.bridge._deliver_items
        calls = 0

        async def flaky(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("temporary iLink error")
            return await original(*args, **kwargs)

        self.bridge._deliver_items = flaky
        with patch.object(bridge, "TURN_POLL_SECONDS", 0):
            state, sent = await self.bridge._wait_for_turn_reply(turn)
        self.assertEqual(state, "success")
        self.assertEqual(sent, ["a"])
        self.assertEqual(calls, 3)
        self.assertEqual([text for _, text in self.bridge.wx.texts], ["segment"])

    async def test_completed_turn_paginates_more_than_sixty_items(self):
        self.peer()
        turn = bridge.WeixinTurn(
            peer_id="owner", native_sid="ns", store_sid="sid", turn_item_id="turn", operation_id="op"
        )
        tail = [assistant("late", 120, "late")]
        tail.extend(
            {
                "itemId": f"tool-{i}",
                "sequence": 121 + i,
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "tool-call"},
            }
            for i in range(59)
        )
        first = {
            "items": tail,
            "hasOlder": True,
            "window": {"nextCursor": {"itemId": "tool-0"}},
            "backgroundTasks": IDLE_BG,
        }
        older = {"items": [assistant("early", 2, "early")], "hasOlder": False, "backgroundTasks": IDLE_BG}
        self.bridge._context_journal_page = AsyncMock(side_effect=[first, older])
        self.bridge._find_weixin_turn = AsyncMock(return_value={"state": "completed", "outcome": "success"})
        with patch.object(bridge, "TURN_POLL_SECONDS", 0):
            state, sent = await self.bridge._wait_for_turn_reply(turn)
        self.assertEqual(state, "success")
        self.assertEqual(sent, ["early", "late"])
        self.assertEqual([text for _, text in self.bridge.wx.texts], ["early", "late"])
        self.assertEqual(
            self.bridge._context_journal_page.await_args_list[1].kwargs["before"], {"itemId": "tool-0"}
        )

    async def test_completed_turn_does_not_page_when_opener_is_in_home_page(self):
        self.peer()
        turn = bridge.WeixinTurn(
            peer_id="owner",
            native_sid="ns",
            store_sid="sid",
            turn_item_id="turn",
            opener_item_id="open",
            operation_id="op",
        )
        first = {
            "items": [
                {"itemId": "open", "sequence": 1, "body": {"kind": "message", "role": "user", "blocks": []}},
                assistant("reply", 3, "ok"),
            ],
            "hasOlder": True,
            "window": {"nextCursor": {"itemId": "open"}},
            "backgroundTasks": IDLE_BG,
        }
        self.bridge._context_journal_page = AsyncMock(return_value=first)
        self.bridge._find_weixin_turn = AsyncMock(return_value={"state": "completed", "outcome": "success"})
        state, sent = await self.bridge._wait_for_turn_reply(turn)
        self.assertEqual((state, sent), ("success", ["reply"]))
        self.assertEqual(self.bridge._context_journal_page.await_count, 1)

    async def test_completed_turn_persistent_send_failure_exits_after_bounded_attempts(self):
        self.peer()
        turn = bridge.WeixinTurn(
            peer_id="owner", native_sid="ns", store_sid="sid", turn_item_id="turn", operation_id="op"
        )
        page = {"items": [assistant("reply", 2, "ok")], "backgroundTasks": IDLE_BG}
        self.bridge._context_journal_page = AsyncMock(return_value=page)
        self.bridge._find_weixin_turn = AsyncMock(return_value={"state": "completed", "outcome": "success"})
        self.bridge._deliver_items = AsyncMock(side_effect=OSError("persistent iLink failure"))
        with patch.object(bridge, "TURN_POLL_SECONDS", 0):
            with self.assertRaisesRegex(OSError, "persistent"):
                await self.bridge._wait_for_turn_reply(turn)
        self.assertEqual(self.bridge._deliver_items.await_count, 6)

    async def test_async_latest_turn_without_sequence_sorts_after_visible_scoped_turn(self):
        visible = assistant("visible-reply", 4, "visible", "visible-turn")
        latest_reply = assistant("latest-reply", 8, "latest", "latest-turn")
        rows = [
            {
                "itemId": "visible-turn",
                "sequence": 2,
                "body": {
                    "kind": "turn",
                    "state": "completed",
                    "outcome": "success",
                    "userItemId": "visible-turn",
                },
            },
            visible,
            {
                "itemId": "latest-mail",
                "sequence": 6,
                "body": {
                    "kind": "message",
                    "role": "user",
                    "blocks": [{"type": "text", "text": "worker"}],
                    "from": {
                        "kind": "agent",
                        "orchestration": {"message": "mail-notice", "messages": [{"from": "x"}]},
                    },
                },
            },
            latest_reply,
        ]
        page = {
            "items": rows,
            "latestTurn": {
                "itemId": "latest-turn",
                "turn": {"state": "completed", "outcome": "success", "userItemId": "latest-mail"},
            },
        }
        self.bridge._journal_opener = AsyncMock(return_value=rows[2])
        result = await self.bridge._read_async_replies("ns", page=page)
        self.assertEqual([turn_id for turn_id, _ in result], ["visible-turn", "latest-turn"])

    async def test_superseded_turn_never_delivers_remaining_or_async_replay(self):
        peer = self.peer()
        turn = bridge.WeixinTurn(peer_id="owner", native_sid="ns", store_sid="sid")
        await self.bridge._deliver_items(
            "owner", "sid", peer, [assistant("a", 1, "first")], native_sid="ns", turn=turn
        )
        turn.superseded = True
        await self.bridge._deliver_items(
            "owner", "sid", peer, [assistant("b", 2, "stale")], native_sid="ns", turn=turn
        )
        self.assertEqual([t for _, t in self.bridge.wx.texts], ["first"])
        self.assertEqual(peer["delivered_assistant_item_ids"]["sid"], ["a"])

    async def test_no_reply_suffix_and_manual_failure_timestamp_window(self):
        self.assertEqual(bridge._strip_no_reply_suffix("done\nNO_REPLY"), "done")
        self.assertTrue(bridge._is_no_reply("\n\nNO_REPLY"))
        peer = self.peer()
        await self.bridge._deliver_journal_item("owner", "sid", peer, assistant("tail", 2, "done\nNO_REPLY"))
        self.assertEqual([text for _, text in self.bridge.wx.texts], ["done"])
        self.bridge.wx.fail_text = 1
        with self.assertRaises(RuntimeError):
            await self.bridge._dispatch_ipc("send", {"to": "owner", "text": "failed"})
        self.assertEqual(self.bridge._recent_manual_hashes.get("owner", []), [])

    async def test_async_history_page_reused_and_consecutive_turns_kept_in_sequence(self):
        first = assistant("reply1", 3, "one", "turn1")
        second = assistant("reply2", 6, "two", "turn2")
        rows = [
            {
                "itemId": "mail1",
                "sequence": 1,
                "body": {
                    "kind": "message",
                    "role": "user",
                    "blocks": [{"type": "text", "text": "worker one"}],
                    "from": {
                        "kind": "agent",
                        "orchestration": {"message": "mail-notice", "messages": [{"from": "x"}]},
                    },
                },
            },
            {
                "itemId": "turn1",
                "sequence": 2,
                "body": {"kind": "turn", "state": "completed", "outcome": "success", "userItemId": "mail1"},
            },
            first,
            {
                "itemId": "mail2",
                "sequence": 4,
                "body": {
                    "kind": "message",
                    "role": "user",
                    "blocks": [{"type": "text", "text": "worker two"}],
                    "from": {
                        "kind": "agent",
                        "orchestration": {"message": "mail-notice", "messages": [{"from": "x"}]},
                    },
                },
            },
            {
                "itemId": "turn2",
                "sequence": 5,
                "body": {"kind": "turn", "state": "completed", "outcome": "success", "userItemId": "mail2"},
            },
            second,
        ]
        page = {
            "items": rows,
            "latestTurn": {
                "itemId": "turn2",
                "turn": {"state": "completed", "outcome": "success", "userItemId": "mail2"},
            },
        }
        self.bridge._context_journal_page = AsyncMock()
        result = await self.bridge._read_async_replies("ns", page=page)
        self.bridge._context_journal_page.assert_not_awaited()
        self.assertEqual([row[0] for row in result], ["turn1", "turn2"])

    async def test_async_delivered_turn_is_filtered_before_opener_lookup_and_self_reference_survives(self):
        msg = assistant("reply-self", 3, "synthetic reply", "self-turn")
        lifecycle = {
            "itemId": "self-turn",
            "sequence": 2,
            "body": {"kind": "turn", "state": "completed", "outcome": "success", "userItemId": "self-turn"},
        }
        page = {"items": [lifecycle, msg]}
        self.bridge._journal_opener = AsyncMock(
            side_effect=AssertionError("delivered turn must be filtered before opener lookup")
        )
        filtered = await self.bridge._read_async_replies("ns", page=page, delivered_ids={"reply-self"})
        self.assertEqual(filtered, [])
        self.bridge._journal_opener = AsyncMock()
        pending = await self.bridge._read_async_replies("ns", page=page)
        self.assertEqual([row[0] for row in pending], ["self-turn"])
        self.bridge._journal_opener.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
