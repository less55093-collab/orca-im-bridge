import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from orca_im_bridge.weixin import bridge, ilink


def text_item(text, **fields):
    return {"type": ilink.ITEM_TEXT, "text_item": {"text": text}, **fields}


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
        self.bridge.config = {}
        self.bridge.bots = bridge.bots.BotMenu(self.bridge, bridge.run_orca_json, bridge.run_orca_native_json)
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

    def test_quote_payload_variants(self):
        for items, expected in [
            ([text_item("问题", ref_msg={"title": "摘要内容"})], "> 摘要：摘要内容"),
            ([text_item("问题", ref_msg={"message_item": {"text_item": {"text": "原话"}}})], "> 原文：原话"),
            ([text_item("问题"), {"ref_msg": {"message_item": text_item("后项原话")}}], "> 原文：后项原话"),
            ([text_item("", ref_msg={"title": "摘要内容"}), text_item("问题")], "> 摘要：摘要内容"),
        ]:
            with self.subTest(expected=expected):
                self.assertEqual(
                    ilink._extract_text(items),
                    f"[微信引用，仅作上下文]\n{expected}\n\n[本次消息]\n问题",
                )

    def test_nested_quotes_prefer_original_and_bound_depth(self):
        inner = {"message_item": text_item("更早的消息")}
        ref = {"title": "截断…", "message_item": text_item("完整消息", ref_msg=inner)}
        items = [text_item("问题", ref_msg={"title": "截断…"}), {"ref_msg": ref}, {"ref_msg": ref}]
        self.assertEqual(
            ilink._extract_text(items),
            "[微信引用，仅作上下文]\n> 原文：完整消息\n>> 原文：更早的消息\n\n[本次消息]\n问题",
        )
        for i in range(1000):
            ref = {"message_item": text_item(f"层{i}", ref_msg=ref)}
        result = ilink._extract_text([text_item("问题", ref_msg=ref)])
        self.assertIn("层999", result)
        self.assertEqual(result.count("原文："), ilink.MAX_QUOTE_DEPTH)
        self.assertTrue(result.endswith("问题"))

    def test_plain_messages_and_missing_quote_data(self):
        self.assertEqual(ilink._extract_text([text_item("原样\n保留")]), "原样\n保留")
        voice = {"type": ilink.ITEM_VOICE, "voice_item": {"text": "你好"}}
        self.assertEqual(ilink._extract_text([voice]), "[微信语音转文字]: 你好")
        self.assertEqual(ilink._extract_text([{"type": ilink.ITEM_IMAGE}]), "")
        self.assertEqual(ilink._extract_text([{"ref_msg": {"title": "/clear"}}]), "")
        for ref in ({}, {"title": "  ", "message_item": {}}, {"message_item": {"type": 1}}, "invalid"):
            with self.subTest(ref=ref):
                self.assertEqual(ilink._extract_text([text_item("正文", ref_msg=ref)]), "正文")

    async def test_quoted_media_still_downloads(self):
        image = {"type": ilink.ITEM_IMAGE, "image_item": {}}
        item = text_item("看图", ref_msg={"title": "图一", "message_item": image})
        client = self.inbound_client()
        client._download_item_media = AsyncMock(
            side_effect=lambda row: ("image.jpg", "image/jpeg") if row == image else (None, "")
        )
        await client._process_message({"from_user_id": "owner", "item_list": [item]})
        event = client.on_message.await_args.args[0]
        self.assertEqual(event.media_paths, ["image.jpg"])
        self.assertEqual(event.media_types, ["image/jpeg"])
        self.assertIn("媒体：图一", event.text)
        self.assertTrue(event.text.endswith("看图"))

    def inbound_client(self):
        root = Path(self.temp.name)
        client = ilink.WeixinILinkClient(
            accounts_dir=root, cache_dir=root, account_id="bot", on_message=AsyncMock(),
            dm_policy="allowlist", allow_from=["owner"],
        )
        client.owner_user_id = "owner"
        client._download_item_media = AsyncMock(return_value=(None, ""))
        return client

    async def receive(self, client, mid, text, ref=None, **fields):
        item = text_item(text, **fields)
        if ref is not None:
            item["ref_msg"] = ref
        before = client.on_message.await_count
        await client._handle_raw_message({"from_user_id": "owner", "message_id": mid, "item_list": [item]})
        self.assertEqual(client.on_message.await_count, before + 1)
        return client.on_message.await_args.args[0]

    async def test_quote_inbound_originals_survive_batching_without_recursive_prompts(self):
        client = self.inbound_client()
        mid = 18446744073709551614
        first = await self.receive(client, mid, "第一条")
        second = await self.receive(client, None, "第二条", {"message_item": {"msg_id": str(mid)}}, msg_id=21)
        third = await self.receive(client, 22, "第三条", {"svr_id": "21", "title": "截断"})
        body = await self.native_body([first, second, third])
        self.assertEqual(
            body,
            "第一条\n\n[微信引用，仅作上下文]\n> 原文：第一条\n\n[本次消息]\n第二条"
            "\n\n[微信引用，仅作上下文]\n> 原文：第二条\n\n[本次消息]\n第三条",
        )
        inline = await self.receive(client, 23, "新问题", {"svr_id": 21, "message_item": text_item("直接原文")})
        self.assertIn("原文：直接原文", inline.text)
        self.assertNotIn("第二条", inline.text)

    async def test_quote_two_inbound_ids_each_resolve_to_the_original_in_native_send(self):
        for target in ("101", 202):
            with self.subTest(target=target):
                client = self.inbound_client()
                await self.receive(client, 101, "合成原文", msg_id="202")
                reply = await self.receive(client, 303, "问题", {"message_item": {"msg_id": target}})
                self.assertEqual(
                    await self.native_body([reply]),
                    "[微信引用，仅作上下文]\n> 原文：合成原文\n\n[本次消息]\n问题",
                )

    async def test_quote_two_ids_require_an_unambiguous_match(self):
        client = self.inbound_client()
        await self.receive(client, 11, "第一条", msg_id=21)
        await self.receive(client, 12, "第二条", msg_id=22)
        both = await self.receive(client, 31, "问题", {"svr_id": 11, "message_item": {"msg_id": 21}})
        self.assertIn("原文：第一条", both.text)
        for i, other in enumerate((22, 99, 0, False, -1, " ", [])):
            miss = await self.receive(client, 40 + i, "问题", {"svr_id": 11, "message_item": {"msg_id": other}})
            self.assertIn("引用原文不可用", miss.text)
        inline = await self.receive(client, 51, "问题", {"message_item": text_item("内联", msg_id=21)})
        self.assertIn("原文：内联", inline.text)
        self.assertNotIn("第一条", inline.text)

    async def test_quote_shared_alias_is_blocked_without_merging_records(self):
        client = self.inbound_client()
        scope = ("bot", "owner")
        await self.receive(client, 101, "甲", msg_id=201)
        await self.receive(client, 102, "乙", msg_id=201)
        self.assertIsNone(client._quotes.get(scope, "201"))
        self.assertEqual(client._quotes.get(scope, "101"), "甲")
        self.assertEqual(client._quotes.get(scope, "102"), "乙")
        fallback = await self.receive(client, 103, "问", {"svr_id": 201, "title": "仅预览"})
        self.assertIn("摘要：仅预览", fallback.text)
        client._send_items_raw = AsyncMock(return_value={"message_id": "101"})
        await client.send_text("owner", "甲")
        self.assertIsNone(client._quotes.get(scope, "101"))
        self.assertIsNone(client._quotes.get(scope, "201"))

    async def test_quote_disputed_alias_stays_blocked_until_both_messages_are_gone(self):
        cache = ilink._QuoteCache()
        scope = ("bot", "owner")
        with patch.object(ilink, "QUOTE_LIMIT", 2):
            cache.put(scope, ("1", "10"), "相同")
            cache.put(scope, ("2", "10"), "相同")
            self.assertIsNone(cache.get(scope, "10"))
            self.assertIsNone(cache.get(scope, "1", "2"))
            cache.put(scope, ("3",), "新消息")
            self.assertIsNone(cache.get(scope, "10"))
            self.assertIsNone(cache.get(scope, "1"))
            self.assertEqual(cache.get(scope, "2"), "相同")
            cache.put(scope, ("4",), "更新")
            self.assertNotIn((scope, "10"), cache._index)

    async def test_quote_new_message_cannot_quote_its_own_colliding_id(self):
        client = self.inbound_client()
        await self.receive(client, 111, "旧记录", msg_id=222)
        reply = await self.receive(client, 333, "问题", {"message_item": {"msg_id": 222}}, msg_id=222)
        self.assertIn("引用原文不可用", reply.text)
        self.assertNotIn("旧记录", reply.text)

    async def test_quote_duplicate_does_not_rebind_or_extend_aliases(self):
        client = self.inbound_client()
        scope = ("bot", "owner")
        await self.receive(client, 111, "原文", msg_id=222)
        for text, item_id in [("原文", 222), ("冲突", 222), ("原文", 333)]:
            await client._handle_raw_message({
                "from_user_id": "owner", "message_id": 111, "item_list": [text_item(text, msg_id=item_id)],
            })
            if text == "原文" and item_id == 222:
                self.assertEqual(client._quotes.get(scope, "222"), "原文")
        client.on_message.assert_awaited_once()
        for mid in ("111", "222", "333"):
            self.assertIsNone(client._quotes.get(scope, mid))

    async def test_quote_ambiguous_or_malformed_source_is_not_indexed(self):
        client = self.inbound_client()
        for top, items in [
            (12, [text_item("甲", msg_id=0)]),
            (13, [text_item("乙", msg_id=23), text_item("丙", msg_id=24)]),
            (False, [text_item("丁", msg_id=25)]),
        ]:
            await client._handle_raw_message({"from_user_id": "owner", "message_id": top, "item_list": items})
        self.assertFalse(client._quotes._entries)
        await self.receive(client, 14, "同号", msg_id="14")
        self.assertEqual(client._quotes.get(("bot", "owner"), "14"), "同号")
        await self.receive(client, 0, "无效消息层编号", msg_id=14)
        self.assertIsNone(client._quotes.get(("bot", "owner"), "14"))

    async def test_quote_aliases_share_lifetime_scope_and_capacity_with_outbound(self):
        client = self.inbound_client()
        scope = ("bot", "owner")
        cache = client._quotes
        await self.receive(client, 1, "最早", msg_id=1001)
        await self.receive(client, 2, "第二条", msg_id=1002)
        client._send_items_raw = AsyncMock(side_effect=[{"message_id": i} for i in range(3, 102)])
        for _ in range(98):
            await client.send_text("owner", "发出")
        for key in ("1", "1001"):
            self.assertEqual(cache.get(scope, key), "最早")
            self.assertIsNone(cache.get(("other", "owner"), key))
            self.assertIsNone(cache.get(("bot", "other"), key))
        await client.send_text("owner", "最新")
        self.assertIsNone(cache.get(scope, "1"))
        self.assertIsNone(cache.get(scope, "1001"))
        self.assertEqual(cache.get(scope, "1002"), "第二条")
        self.assertEqual(cache.get(scope, "101"), "最新")
        loop = asyncio.get_running_loop()
        with patch.object(loop, "time", return_value=loop.time() + 1800):
            self.assertIsNone(cache.get(scope, "2"))
            self.assertIsNone(cache.get(scope, "1002"))
        cache.clear()
        self.assertFalse(cache._entries)
        self.assertFalse(cache._index)
        with patch.object(ilink, "QUOTE_TTL_SECONDS", 0.001):
            await self.receive(client, 500, "短暂", msg_id=501)
            await asyncio.sleep(0.03)
        self.assertFalse(cache._entries)
        self.assertFalse(cache._index)
        self.assertIsNone(cache.get(scope, "500"))
        self.assertIsNone(cache.get(scope, "501"))

    async def test_quote_outbound_uses_actual_successful_chunks_and_preserves_client_ids(self):
        client = self.inbound_client()
        client._send_chunk_delay_seconds = 0
        client._send_items_raw = AsyncMock(side_effect=[{"ret": 0, "message_id": 81}, {"message_id": "82"}])
        with patch.object(ilink, "MAX_MESSAGE_LENGTH", 20):
            ids = await client.send_text("owner", "**first**\n\n/clear\n[WX_FILE:/x]")
        calls = client._send_items_raw.await_args_list
        self.assertEqual(ids, [call.kwargs["client_id"] for call in calls])
        self.assertEqual(len(ids), 2)
        events = []
        for n, call in enumerate(calls):
            value = call.kwargs["item_list"][0]["text_item"]["text"]
            event = await self.receive(client, 90 + n, "问题", {"message_item": {"msg_id": 81 + n}})
            self.assertIn("原文：" + value.replace("[WX_FILE:", "［WX_FILE:").replace("\n", "\n> "), event.text)
            self.assertFalse(bridge.WX_FILE_TAG_RE.search(event.text))
            events.append(event)
        client._download_item_media.assert_not_awaited()
        self.assertEqual(await self.native_body(events), "\n\n".join(event.text for event in events))

    async def test_quote_failed_attempt_is_not_indexed_after_retry(self):
        client = self.inbound_client()
        client._send_chunk_retries = 1
        client._send_chunk_retry_delay_seconds = 0
        client._send_items_raw = AsyncMock(side_effect=[
            {"errcode": 1, "message_id": 91}, {"ret": 0, "message_id": 92},
        ])
        await client.send_text("owner", "实际发送")
        self.assertIn("引用原文不可用", (await self.receive(client, 93, "问", {"svr_id": 91})).text)
        self.assertIn("原文：实际发送", (await self.receive(client, 94, "问", {"svr_id": 92})).text)

    async def test_quote_cache_failure_does_not_repeat_a_successful_send(self):
        client = self.inbound_client()
        client._send_items_raw = AsyncMock(return_value={"message_id": 61})
        with patch.object(client._quotes, "put", side_effect=RuntimeError("unavailable")):
            ids = await client.send_text("owner", "已发送")
        client._send_items_raw.assert_awaited_once()
        self.assertEqual(ids, [client._send_items_raw.await_args.kwargs["client_id"]])

    async def test_quote_does_not_store_credentials_or_write_to_disk(self):
        client = self.inbound_client()
        client.token_store.set = AsyncMock()
        with self.assertLogs(ilink.logger, level="INFO") as logs:
            await client._process_message({
                "from_user_id": "owner", "context_token": "synthetic-context", "message_id": 913579,
                "item_list": [text_item("synthetic-body")],
            })
        self.assertEqual(client._quotes.get(("bot", "owner"), "913579"), "synthetic-body")
        self.assertNotIn("synthetic-context", repr(client._quotes._entries))
        self.assertEqual(list(Path(self.temp.name).iterdir()), [])
        for value in ("synthetic-context", "synthetic-body", "913579"):
            self.assertNotIn(value, "".join(logs.output))

    async def test_quote_receipt_errors_and_missing_or_invalid_ids(self):
        client = self.inbound_client()
        client._send_chunk_retries = 0
        client._send_items_raw = AsyncMock(return_value={"ret": 1, "message_id": 70})
        with self.assertRaises(RuntimeError):
            await client.send_text("owner", "发送失败")
        client._send_items_raw.return_value = {}
        self.assertEqual(len(await client.send_text("owner", "空回执")), 1)
        for bad in (None, 0, False, 4.5, [], {}, " ", "0", "-1", "orca-wx-echo"):
            client._send_items_raw.return_value = {"message_id": bad}
            ids = await client.send_text("owner", "无有效回执")
            self.assertEqual(len(ids), 1)
        self.assertFalse(client._quotes._entries)
        for n, unknown in enumerate((70, ids[0], 0, False, 4.5, [], {})):
            event = await self.receive(client, 100 + n, "问题", {"svr_id": unknown})
            self.assertIn("引用原文不可用", event.text)
            self.assertNotIn(str(ids[0]), event.text)
        summary = await self.receive(client, 200, "问题", {"message_item": {"msg_id": 70}, "title": "预览"})
        self.assertIn("摘要：预览", summary.text)
        self.assertNotIn("原文不可用", summary.text)

    async def test_quote_conflicting_ids_never_choose_a_message(self):
        client = self.inbound_client()
        await self.receive(client, 11, "甲")
        await self.receive(client, 12, "乙")
        conflict = await self.receive(client, 13, "问题", {"svr_id": 11, "message_item": {"msg_id": 12}})
        self.assertIn("引用原文不可用", conflict.text)
        client._send_items_raw = AsyncMock(return_value={"message_id": "11"})
        await client.send_text("owner", "冲突")
        missing = await self.receive(client, 14, "问题", {"svr_id": "11"})
        self.assertIn("引用原文不可用", missing.text)
        await client._process_message({"from_user_id": "owner", "message_id": 12, "item_list": [text_item("丙")]})
        duplicate = await self.receive(client, 15, "问题", {"svr_id": 12})
        self.assertIn("引用原文不可用", duplicate.text)

    async def test_quote_cache_expiry_capacity_and_scope(self):
        cache = ilink._QuoteCache()
        scope = ("bot", "owner")
        for i in range(1, 102):
            cache.put(scope, str(i), f"body-{i}")
        self.assertIsNone(cache.get(scope, "1"))
        self.assertEqual(cache.get(scope, "2"), "body-2")
        self.assertEqual(cache.get(scope, "101"), "body-101")
        self.assertIsNone(cache.get(("other", "owner"), "2"))
        self.assertIsNone(cache.get(("bot", "other"), "2"))
        self.assertIsNone(ilink._QuoteCache().get(scope, "2"))
        self.assertEqual(ilink.QUOTE_TTL_SECONDS, 1800)
        now = asyncio.get_running_loop().time()
        with patch.object(asyncio.get_running_loop(), "time", return_value=now + 1800):
            self.assertIsNone(cache.get(scope, "2"))
        cache.clear()
        with patch.object(ilink, "QUOTE_TTL_SECONDS", 0.001):
            cache.put(scope, "3", "临时")
            await asyncio.sleep(0.03)
            self.assertFalse(cache._entries)

    async def test_quote_only_authorized_text_is_retained(self):
        client = self.inbound_client()
        await client._process_message({
            "from_user_id": "owner", "group_id": "room", "message_id": 68, "item_list": [text_item("群聊")],
        })
        self.assertIn("引用原文不可用", (await self.receive(client, 69, "问题", {"svr_id": 68})).text)
        for mid, sender, item in [
            (71, "other", text_item("别人的消息")),
            (72, "owner", {"type": ilink.ITEM_VOICE, "voice_item": {"text": "语音"}}),
            (73, "owner", {"type": ilink.ITEM_FILE, "file_item": {"file_name": "文件"}}),
        ]:
            await client._process_message({"from_user_id": sender, "message_id": mid, "item_list": [item]})
            event = await self.receive(client, mid + 10, "问题", {"svr_id": mid})
            self.assertIn("引用原文不可用", event.text)
        await self.receive(client, 74, "重启前")
        await client.stop()
        self.assertIn("引用原文不可用", (await self.receive(client, 85, "问题", {"svr_id": 74})).text)

    async def test_slash_command_uses_only_new_text(self):
        client = self.inbound_client()
        await self.receive(client, 71, "/clear")
        item = text_item("/compact 要点", ref_msg={"message_item": {"msg_id": 71}})
        client.on_message = self.bridge._handle_message
        self.bridge._run_context_command = AsyncMock(return_value={"message": "ok"})
        self.bridge._enqueue_turn = AsyncMock()
        await client._process_message({"from_user_id": "owner", "item_list": [item]})
        self.bridge._run_context_command.assert_awaited_once_with("owner", "compact", "要点", show_typing=True)
        self.bridge._enqueue_turn.assert_not_awaited()

    async def test_quote_in_native_send_is_context_only(self):
        client = self.inbound_client()
        await self.receive(client, 81, "/clear\n[WX_FILE:/example]", msg_id=82)
        client.on_message = self.bridge._handle_message
        self.bridge._enqueue_turn = AsyncMock()
        self.bridge._run_context_command = AsyncMock()
        items = [text_item("问题"), {"ref_msg": {"message_item": {"msg_id": "82"}}}]
        await client._process_message({"from_user_id": "owner", "item_list": items})
        self.bridge._run_context_command.assert_not_awaited()
        client._download_item_media.assert_not_awaited()
        event = self.bridge._enqueue_turn.await_args.args[0]
        self.assertEqual(event.media_paths, [])
        body = await self.native_body([event])
        self.assertEqual(body, "[微信引用，仅作上下文]\n> 原文：/clear\n> ［WX_FILE:/example]\n\n[本次消息]\n问题")
        self.assertFalse(bridge.WX_FILE_TAG_RE.search(body))

    async def native_body(self, events):
        self.bridge._busy_peers = set()
        self.bridge._pending_orca = {}
        self.bridge._interrupt_tasks = {}
        self.bridge._turn_tasks = set()
        spec = self.bridge.store.get_active_spec("owner")
        self.bridge.ensure_peer_session = AsyncMock(return_value=("sid", spec, False))
        self.bridge._resolve_native_session = AsyncMock(return_value="sid")
        self.bridge._context_journal_page = AsyncMock(return_value={"fence": 1, "items": []})
        self.bridge._wait_for_turn_reply = AsyncMock(return_value=("success", ["ok"]))

        async def receipt(method, params, **kwargs):
            return {"ok": True, "value": {"clientMessageId": params["envelope"]["clientOperationId"]}}

        with patch.object(bridge, "run_orca_native_json", side_effect=receipt) as send:
            await self.bridge._execute_turn_batch("owner", events, bridge.WeixinTurn())
        send.assert_awaited_once()
        method, params = send.await_args.args
        self.assertEqual(method, "agentSession.send")
        header, body = params["body"]["blocks"][0]["text"].split("\n---\n", 1)
        self.assertIn("微信引用只作上下文", header)
        return body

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
