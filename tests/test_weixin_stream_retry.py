"""Offline regression tests for ACP stream read retries and legitimate segments."""

import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

import test_weixin_bridge as fixtures
from orca_im_bridge.weixin import bridge, stream_retry

SESSION = "native-session"
CONVERSATION = "11111111-1111-1111-1111-111111111111"
TURN = f"legacy:antigravity:{SESSION}:turn-lifecycle%3Ap%3A{CONVERSATION}%3Aprompt%253Atest"
BASE = int(datetime(2025, 2, 10, 11, 20).timestamp() * 1000)
LOG = "acp-server-20250210_111900-123.log"
START = f"I0210 11:20:00.150000  7 server.go:2274] Sending user message to conversation {CONVERSATION} (items=1)"
RESPONSE = "http_helpers.go:844] URL: https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent Trace: 1 ResponseID: sample"
READ = "machine_generate.go:599] Run: attempt 1 failed (stream reading error: unexpected EOF), retrying in 4s"
ORIGINAL = f"I0210 11:20:01.010000  9 {RESPONSE}"
FAILURE = f"I0210 11:20:20.010000  9 {READ}"
RESUME = f"I0210 11:20:29.010000  9 {RESPONSE}"
DONE = {"state": "completed", "outcome": "success"}


def reply(key, seq, text, at):
    return dict(fixtures.assistant(key, seq, text, TURN), observedAt=BASE + at)


def split(seq=4, at=29015):
    return dict(fixtures.boundary(f"b{seq}", seq, TURN), observedAt=BASE + at)


def note(seq, kind="tool-call"):
    return {"itemId": f"n{seq}", "sequence": seq, "turnScope": {"turnItemId": TURN},
            "body": {"kind": kind, "role": "reasoning"}}


class StreamRetryTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.BridgeTests.setUp
    tearDown = fixtures.BridgeTests.tearDown
    peer = fixtures.BridgeTests.peer

    def log(self, *lines):
        self.path.write_text("\n".join(lines) + "\n")
        os.utime(self.path, (BASE / 1000 + 120,) * 2)

    async def asyncSetUp(self):
        self.peer()
        self.path = Path(self.temp.name).resolve() / LOG
        self.log(START, ORIGINAL, FAILURE, RESUME)
        self.real_log_dir = stream_retry._log_dir
        logs = patch.object(stream_retry, "_log_dir", return_value=self.path.parent)
        self.lookup = logs.start()
        self.addCleanup(logs.stop)
        self.turn = bridge.WeixinTurn(peer_id="owner", native_sid=SESSION, store_sid="sid",
                                      turn_item_id=TURN, operation_id="test")
        self.draft = reply("draft", 3, "观点一，我建议先打", 3000)
        self.answer = reply("answer", 6, "完整的重写答案。", 31000)
        self.rows = [self.draft, split(), note(5, "message"), self.answer]

    async def run_turn(self, *windows):
        self.bridge._context_journal_page = AsyncMock(side_effect=[{"items": rows} for rows in windows])
        self.bridge._find_weixin_turn = AsyncMock(side_effect=[{"state": "running"}] * (len(windows) - 1) + [DONE])
        with patch.object(bridge, "TURN_POLL_SECONDS", 0):
            state, sent = await self.bridge._wait_for_turn_reply(self.turn)
        self.assertEqual(state, "success")
        return sent

    async def test_realistic_sequence_keeps_progress_but_not_broken_answer(self):
        progress = [reply("progress", 1, "先查记录。", 100), note(2)]
        windows = [progress + self.rows[:n] for n in (1, 2, 3, 4, 4)]
        sent = await self.run_turn(*windows)
        self.assertEqual(sent, ["progress", "answer"])
        self.assertEqual(self.bridge.wx.texts, [("owner", "先查记录。"), ("owner", "完整的重写答案。")])
        self.assertEqual(self.bridge.store.peer("owner")["delivered_assistant_item_ids"]["sid"], sent)

    async def test_does_not_submit_partial_when_boundary_precedes_next_reasoning(self):
        self.assertEqual(await self.run_turn(self.rows[:2], self.rows), ["answer"])
        self.assertEqual(self.lookup.call_count, 1)

    async def test_terminal_first_poll_and_transport_retry(self):
        self.bridge.wx.fail_text = 1
        self.assertEqual(await self.run_turn(self.rows), ["answer"])
        self.assertEqual(len(self.bridge.wx.texts), 1)

    async def test_multiple_read_retries_only_replace_their_own_drafts(self):
        self.log(START, ORIGINAL, FAILURE, RESUME, FAILURE.replace("20.010", "36.010"),
                 RESUME.replace("29.010", "49.010"))
        rows = self.rows + [split(7, 49012), reply("last", 8, "Final", 50000)]
        self.assertEqual(await self.run_turn(rows[:4], rows[:5], rows), ["last"])

    async def test_identical_normal_text_sent_twice_and_first_still_streams(self):
        self.log(START, ORIGINAL, RESUME)
        self.rows[-1] = reply("answer", 6, "观点一，我建议先打", 31000)
        first = True

        async def page(*args, **kwargs):
            nonlocal first
            if first:
                first = False
                return {"items": self.rows[:2]}
            self.assertEqual(self.bridge.wx.texts, [("owner", "观点一，我建议先打")])
            return {"items": self.rows}
        self.bridge._context_journal_page = page
        self.bridge._find_weixin_turn = AsyncMock(side_effect=[{"state": "running"}, DONE])
        with patch.object(bridge, "TURN_POLL_SECONDS", 0):
            self.assertEqual((await self.bridge._wait_for_turn_reply(self.turn))[1], ["draft", "answer"])
        self.assertEqual(len(self.bridge.wx.texts), 2)

    async def test_same_worker_timeout_read_is_also_a_stream_retry(self):
        timeout = FAILURE.replace("unexpected EOF", "stream idle timeout (5m0s): context deadline exceeded")
        self.log(START, ORIGINAL, timeout, RESUME)
        self.assertEqual(await self.run_turn(self.rows), ["answer"])

    async def test_never_guess_from_resemblance_or_unrelated_errors(self):
        scenarios = [
            (START, ORIGINAL, FAILURE.replace("stream reading error", "request failed"), RESUME),
            (START, ORIGINAL, FAILURE.replace(" 9 ", " 8 "), RESUME),
            (START, ORIGINAL, FAILURE, RESUME.replace(" 9 ", " 8 ")),
            (START, ORIGINAL, FAILURE, RESUME.replace("29.010", "24.000")),
            (START, ORIGINAL, FAILURE, START, RESUME),
            (START, ORIGINAL, FAILURE, START.replace("Sending user message", "ACP Request received: session/cancel"), RESUME),
            (START.replace(CONVERSATION, "22222222-2222-2222-2222-222222222222"), ORIGINAL, FAILURE, RESUME),
            (START, ORIGINAL.replace("01.010", "06.010"), FAILURE, RESUME),
            (START, ORIGINAL, FAILURE.replace("20.010", "02.010"), RESUME),
            (START, FAILURE, RESUME),
            (START, ORIGINAL, FAILURE),
            (START, ORIGINAL, RESUME),
            ("unrelated",),
        ]
        for i, lines in enumerate(scenarios):
            with self.subTest(scenario=i):
                self.log(*lines)
                retained = await self.bridge._stream_segments(SESSION, TURN, self.rows, [self.draft, self.answer])
                self.assertEqual(retained, [self.draft, self.answer])

    async def test_non_antigravity_and_other_turn_do_not_access_log(self):
        for other in ("codex-turn", TURN.replace(SESSION, "elsewhere"), "legacy:antigravity:bad"):
            self.assertEqual(await self.bridge._stream_segments(SESSION, other, self.rows, [self.draft]), [self.draft])
        self.rows[1]["turnScope"]["turnItemId"] = "other"
        self.assertEqual(await self.run_turn(self.rows), ["draft", "answer"])
        self.lookup.assert_not_called()

    async def test_missing_log_or_unreadable_timestamp_preserves_segments(self):
        self.path.unlink()
        self.assertEqual(await self.run_turn(self.rows), ["draft", "answer"])
        self.log(START, ORIGINAL, FAILURE, RESUME)
        self.rows[1].pop("observedAt")
        self.assertEqual(await self.bridge._stream_segments(SESSION, TURN, self.rows, [self.draft]), [self.draft])

    async def test_tool_call_is_not_a_rewrite(self):
        rows = [self.draft, split(), note(5), self.answer]
        self.assertEqual(await self.run_turn(rows, rows), ["draft", "answer"])

    async def test_retry_has_no_answer_keep_original(self):
        self.assertEqual(await self.run_turn(self.rows[:3], self.rows[:3]), ["draft"])

    async def test_no_reply_does_not_erase_a_prior_message(self):
        self.rows[-1] = reply("answer", 6, "NO_REPLY", 31000)
        self.assertEqual(await self.run_turn(self.rows[:3], self.rows), ["draft"])

    async def test_unique_file_survives(self):
        with tempfile.NamedTemporaryFile() as file:
            self.rows[0] = reply("file", 3, f"report [WX_FILE:{file.name}]", 3000)
            self.assertEqual(await self.run_turn(self.rows), ["file", "answer"])
            self.assertEqual(len(self.bridge.wx.files), 1)

    async def test_repeated_file_and_shortened_answer_are_sent_once(self):
        with tempfile.NamedTemporaryFile() as file:
            self.rows[0] = reply("file", 3, f"partial [WX_FILE:{file.name}]", 3000)
            full = reply("answer", 6, f"complete [WX_FILE:{file.name}]", 31000)
            self.answer["shortened"] = True
            self.bridge._journal_item = AsyncMock(return_value=full)
            self.assertEqual(await self.run_turn(self.rows), ["answer"])
            self.assertEqual(len(self.bridge.wx.files), 1)
            self.assertEqual(self.bridge.wx.texts, [("owner", "complete")])

    async def test_already_delivered_progress_and_final_after_pagination(self):
        early = reply("early", 1, "unchanged", 500)
        self.peer()["delivered_assistant_item_ids"]["sid"].append("early")
        tail = {"items": self.rows[1:], "hasOlder": True, "window": {"nextCursor": {"itemId": "a"}}}
        older = {"items": [early, note(2), self.draft], "hasOlder": False}
        self.bridge._context_journal_page = AsyncMock(side_effect=[tail, older])
        self.bridge._find_weixin_turn = AsyncMock(return_value=DONE)
        self.assertEqual(await self.bridge._wait_for_turn_reply(self.turn), ("success", ["answer"]))

    async def test_async_wakeup_does_not_replay_skipped_item_after_log_rotation(self):
        first = {"itemId": TURN, "sequence": 1, "body": dict(DONE, kind="turn", userItemId=TURN)}
        page = {"items": [first, *self.rows]}
        skipped = set()
        pick = self.bridge._read_async_replies
        self.assertEqual(await pick(SESSION, page=page, skipped=skipped), [(TURN, [self.answer])])
        self.assertEqual(skipped, {"draft"})
        self.path.unlink()
        self.assertEqual(await pick(SESSION, page=page, skipped=skipped), [(TURN, [self.answer])])

    async def test_slow_log_flush_holds_until_verified_and_preserves_without_evidence(self):
        self.log(START, ORIGINAL, FAILURE)
        window = self.rows[:2]
        with patch.object(stream_retry.time, "time", return_value=BASE / 1000 + 30):
            live = await self.bridge._stream_segments(
                SESSION, TURN, window, [self.draft], running=True, turn=self.turn
            )
            self.assertFalse(live)
            self.assertFalse(self.turn.interrupted_drafts)
            keep = await self.bridge._stream_segments(SESSION, TURN, self.rows, [self.draft, self.answer])
            self.assertEqual(keep, [self.draft, self.answer])
        self.log(START, ORIGINAL, FAILURE, RESUME)
        self.assertEqual(await self.run_turn(self.rows), ["answer"])

    async def test_log_rotation_after_positive_confirmation(self):
        live = await self.bridge._stream_segments(
            SESSION, TURN, self.rows[:2], [self.draft], running=True, turn=self.turn
        )
        self.assertFalse(live)
        self.path.unlink()
        self.assertEqual(await self.run_turn(self.rows), ["answer"])

    async def test_cached_detection_cannot_skip_after_the_boundary_is_removed(self):
        self.turn.interrupted_drafts.add("draft")
        self.assertEqual(await self.run_turn([self.draft, note(4), self.answer]), ["draft", "answer"])

    async def test_permissions_error_or_malformed_log_leaves_normal_delivery(self):
        self.lookup.side_effect = PermissionError()
        keep = await self.bridge._stream_segments(SESSION, TURN, self.rows, [self.draft, self.answer])
        self.assertEqual(keep, [self.draft, self.answer])
        self.lookup.side_effect = None
        self.log(START, ORIGINAL, FAILURE.replace("0210", "0231"), RESUME)
        self.assertEqual(await self.run_turn(self.rows), ["draft", "answer"])

    async def test_retryable_shortened_lookup_never_sends_the_draft(self):
        full = dict(self.answer)
        self.answer["shortened"] = True
        self.bridge._journal_item = AsyncMock(side_effect=[OSError("temporary"), full, full])
        self.assertEqual(await self.run_turn(self.rows), ["answer"])

    async def test_same_turn_later_ordinary_boundary_still_streams(self):
        rows = self.rows + [split(7, 41000), reply("conclusion", 8, "最后一步。", 43000)]
        self.assertEqual(await self.run_turn(rows[:2], rows[:5], rows), ["answer", "conclusion"])

    async def test_route_invalidated_during_log_read_prevents_delivery(self):
        from orca_im_bridge.delivery import guarded
        valid = True

        def authorize():
            if not valid:
                raise bridge.bots.VerificationLost()

        def invalidate(*args):
            nonlocal valid
            valid = False
            return {"draft"}, set()

        with patch.object(stream_retry, "_confirmed", side_effect=invalidate), guarded(authorize):
            with self.assertRaises(bridge.bots.VerificationLost):
                await self.run_turn(self.rows)
        self.assertFalse(self.bridge.wx.texts)

    async def test_log_location_is_scoped_to_hashed_native_session(self):
        import hashlib
        self.lookup.side_effect = None
        folder = hashlib.sha256(SESSION.encode()).hexdigest()[:32]
        # Patch the home directory rather than probing a real account.
        with patch("sys.platform", "darwin"), patch.object(Path, "home", return_value=self.path.parent):
            path = self.real_log_dir
            expected = self.path.parent / "Library/Application Support/orca/agy-sessions" / folder / "log"
            self.assertEqual(path(SESSION), expected)
        with patch("sys.platform", "win32"), patch.dict(os.environ, APPDATA=str(self.path.parent)):
            self.assertEqual(path(SESSION), self.path.parent / "orca/agy-sessions" / folder / "log")
