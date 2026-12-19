"""Recognize the specific Orca returned-draft protocol, never infer a retry from text alone."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from ..orca import _is_assistant_item, _journal_text, _journal_turn


def binding(account, peer, sid, model_key, epoch, prompt):
    # The prompt starts with a fresh random marker. Store neither text nor file paths.
    fields = [account, peer, sid, model_key, epoch, prompt.strip()]
    return hashlib.sha256(json.dumps(fields, ensure_ascii=False).encode()).hexdigest()


def has_successor(page, op):
    return bool(op) and any(
        isinstance(row, dict) and row.get("queuedMessageId") == op
        and row.get("clientMessageId") != op
        for row in page.get("submissions") or []
    )


def start_failed(page, op):
    return any(
        isinstance(row, dict) and row.get("clientMessageId") == op
        and row.get("dispatchState") == "rejected"
        and (row.get("rejection") or {}).get("kind") == "startFailed"
        and row.get("keptAsQueuedMessageId") == op
        for row in page.get("submissions") or []
    )


async def history(turn, page, fetch):
    """Locate a long retry's original submission on a consistent journal snapshot."""
    op = turn.operation_id
    window = page
    for _ in range(8):
        if not window.get("hasOlder") or any(
            r.get("clientMessageId") == op for r in page.get("submissions") or []
        ):
            return page
        cursor = (window.get("window") or {}).get("nextCursor")
        if not cursor or not page.get("liveCursor"):
            return None
        window = await fetch(turn.native_sid, limit=100, before=cursor)
        if not window.get("items") or any(
            window.get(k) != page.get(k) for k in ("sessionId", "epoch", "fence", "liveCursor")
        ):
            return None
        page = dict(
            page,
            items=window["items"] + page["items"],
            submissions=(window.get("submissions") or []) + (page.get("submissions") or []),
        )
    return None


@dataclass(frozen=True)
class Recovery:
    prompt: str
    draft: bool = False
    replies: tuple = ()


def _references(row, op):
    return any(row.get(key) == op for key in (
        "clientMessageId", "clientOperationId", "queuedMessageId", "keptAsQueuedMessageId",
    ))


def verify(page, turn, marker):
    """Return a verified self-owned draft or terminal successor, otherwise nothing.

    A provider rejection retains the original message as a queue card. Desktop
    retry creates a *new* operation that consumes that exact card. Mixed rows,
    edited messages, missing history and running successors must stay pending.
    """
    sid, op = turn.native_sid, turn.operation_id
    queue, rows, items = (page.get(k) for k in ("queuedMessages", "submissions", "items"))
    if (
        page.get("sessionId") != sid or not op or page.get("hasNewer")
        or not all(isinstance(seq, list) and all(isinstance(x, dict) for x in seq)
                   for seq in (queue, rows, items))
        or any(not q.get("messageId") for q in queue)
    ):
        return None
    related = [r for r in rows if _references(r, op)]
    originals = [r for r in related if r.get("clientMessageId") == op]
    if len(originals) != 1 or not start_failed(page, op):
        return None
    original = originals[0]
    if (
        original.get("clientOperationId", op) != op or original.get("sessionId", sid) != sid
        or original.get("queuedMessageId") or original.get("providerItemId") or original.get("turnId")
        or not original.get("payloadFingerprint")
    ):
        return None

    by_id = {i.get("itemId"): i for i in items}
    if len(by_id) != len(items) or not all(by_id):
        return None
    failed_id = "orca:" + op
    failed = by_id.get(failed_id) or {}
    prompt = _journal_text(failed, "user")
    if (
        failed.get("shortened") or not prompt or marker(prompt) != turn.marker
        or any(_journal_turn(i).get("userItemId") == failed_id for i in items)
    ):
        return None
    cards = [q for q in queue if q["messageId"] == op]
    if cards:
        if (
            len(related) == len(cards) == 1 and not page.get("working")
            and (cards[0].get("returnedRejection") or {}).get("kind") == "startFailed"
            and cards[0].get("body") == failed["body"]
            and not cards[0].get("consumedAs")
            and not any(marker(_journal_text(i, "user")) == turn.marker for i in items if i is not failed)
        ):
            return Recovery(prompt, draft=True)
        return None

    if len(related) != 2:
        return None
    retry = next(r for r in related if r is not original)
    new_id, opener = retry.get("clientMessageId"), retry.get("providerItemId")
    if (
        not new_id or not opener or new_id == op or opener == failed_id
        or retry.get("queuedMessageId") != op or retry.get("dispatchState") != "accepted"
        or retry.get("clientOperationId", new_id) != new_id or retry.get("sessionId", sid) != sid
        or retry.get("keptAsQueuedMessageId") or retry.get("rejection")
        or retry.get("payloadFingerprint") != original["payloadFingerprint"]
        or retry.get("options") != original.get("options")
        or any(_references(r, new_id) or r.get("providerItemId") == opener for r in rows if r is not retry)
        or any(q["messageId"] == new_id for q in queue)
    ):
        return None

    user = by_id.get(opener) or {}
    turns = [i for i in items if _journal_turn(i).get("userItemId") == opener]
    if (
        user.get("shortened") or user.get("body") != failed["body"] or len(turns) != 1
        or any(marker(_journal_text(i, "user")) == turn.marker
               for i in items if i is not failed and i is not user)
    ):
        return None
    target = turns[0]
    record = _journal_turn(target)
    if (
        not record.get("turnId") or retry.get("turnId", record["turnId"]) != record["turnId"]
        or record.get("state") not in ("completed", "interrupted")
        or (turn.turn_item_id and turn.turn_item_id != target["itemId"])
        or (turn.opener_item_id and turn.opener_item_id != opener)
    ):
        return None
    latest = page.get("latestTurn") or {}
    if latest.get("itemId") == target["itemId"] and latest.get("turn"):
        if any(latest["turn"].get(k) != record.get(k) for k in ("state", "outcome", "userItemId", "turnId")):
            return None
    if record["state"] == "interrupted" or record.get("outcome") in ("failure", "cancellation"):
        return Recovery(prompt)
    if record.get("outcome") != "success":
        return None
    replies = tuple(i for i in items if _is_assistant_item(i)
                    and (i.get("turnScope") or {}).get("turnItemId") == target["itemId"])
    if not replies:
        return None
    return Recovery(prompt, replies=replies)
