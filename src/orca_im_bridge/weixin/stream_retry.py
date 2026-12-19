"""Correlate Antigravity's interrupted streams with Orca journal boundaries.

A reply-boundary by itself is normal. Only a read failure and a new stream
on the same worker in the same prompt can identify an interrupted draft.
Missing or unfamiliar local evidence leaves normal WeChat delivery intact.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import stat
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote

from ..orca import _is_assistant_item

# The native session ID determines the local agent directory. Never use
# paths from chat text, provider frames or log lines.
_LOG_NAME = re.compile(r"acp-server-(\d{8}_\d{6})-\d+\.log")
_LINE = re.compile(rb"^[IWE](\d{2})(\d{2}) (\d{2}):(\d{2}):(\d{2})\.(\d{6})\s+(\d+) (\w+\.go):\d+\] (.*)")
_CONVERSATION = re.compile(rb"Sending user message to conversation ([\da-fA-F-]+) ")
_READ_RETRY = re.compile(rb"Run: attempt \d+ failed \(stream reading error: .+\), retrying in ")
_STREAM = b"URL: https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent"
_MAX_BYTES = 1024 * 1024


def _log_dir(sid: str) -> Path | None:
    if sys.platform == "darwin":
        root = Path.home() / "Library/Application Support"
    elif sys.platform == "win32" and os.environ.get("APPDATA"):
        root = Path(os.environ["APPDATA"])
    else:
        return None
    folder = hashlib.sha256(sid.encode()).hexdigest()[:32]
    directory = root / "orca" / "agy-sessions" / folder / "log"
    if not root.is_absolute() or directory.resolve() != root.resolve() / directory.relative_to(root):
        return None
    return directory


def _events(data, year, month, conversation):
    """Yield (original response, stream failure, replacement response) in local epoch ms."""
    active = False
    streams, failures = {}, {}
    for line in data.splitlines():
        if len(line) > 4096 or not (m := _LINE.match(line)):
            continue
        worker, source, msg = m.group(7, 8, 9)
        if source == b"server.go":
            if msg.startswith((b"ACP Request received: session/prompt", b"ACP Request received: session/cancel",
                               b"Sending user message to conversation ")):
                streams.clear()
                failures.clear()
                sent = _CONVERSATION.match(msg)
                active = bool(sent and sent[1] == conversation)
            continue
        if not active:
            continue
        stream = source == b"http_helpers.go" and msg.startswith(_STREAM) and b"ResponseID:" in msg
        retry = source == b"machine_generate.go" and _READ_RETRY.match(msg)
        if not stream and not retry:
            continue
        mm, dd, hh, minute, ss, us = map(int, m.group(1, 2, 3, 4, 5, 6))
        at = int(datetime(year + (mm < month), mm, dd, hh, minute, ss, us).timestamp() * 1000)
        if retry:
            if worker in streams:
                failures[worker] = at
        else:
            if worker in failures:
                yield streams[worker], failures.pop(worker), at
            streams[worker] = at
    # A just-started retry can be visible in Orca before its log line
    # has flushed. This warrants a short hold, never permanent suppression.
    for worker, failure in failures.items():
        yield streams[worker], failure, None


def _confirmed(sid, conversation, candidates):
    directory = _log_dir(sid)
    if not directory:
        return set(), set()
    latest = max(boundary for _, boundary in candidates.values())
    cutoff = datetime.fromtimestamp(latest / 1000 + 1).strftime("%Y%m%d_%H%M%S")
    # Only inspect the two nearest local server logs, never scan older
    # conversations or follow links. No raw log content leaves this call.
    paths = sorted(
        (p for p in directory.iterdir() if (m := _LOG_NAME.fullmatch(p.name)) and m[1] <= cutoff),
        reverse=True,
    )
    found, waiting = set(), set()
    now = time.time() * 1000
    for path in paths[:2]:
        meta = path.lstat()
        if not stat.S_ISREG(meta.st_mode) or path.resolve() != path:
            continue
        if meta.st_mtime * 1000 < min(d for d, _ in candidates.values()):
            continue
        with path.open("rb") as f:
            if meta.st_size > _MAX_BYTES:
                f.seek(meta.st_size - _MAX_BYTES)
            data = f.read(_MAX_BYTES)
        started = datetime.strptime(_LOG_NAME.fullmatch(path.name)[1], "%Y%m%d_%H%M%S")
        for start, failure, resume in _events(data, started.year, started.month, conversation):
            for item_id, (draft, boundary) in candidates.items():
                # A failure starting a *later* request must not erase a
                # valid progress report produced by an earlier response.
                if not start <= draft <= failure < boundary:
                    continue
                if resume is None:
                    if 0 <= now - boundary <= 3000:
                        waiting.add(item_id)
                elif failure < resume and 0 <= boundary - resume <= 1500:
                    found.add(item_id)
    return found, waiting


async def interrupted(sid, turn_id, rows, selected, known, *, running):
    """Return only the adjacent assistant IDs verified as broken streams."""
    if not selected or not turn_id.startswith(f"legacy:antigravity:{sid}:"):
        return set()
    match = re.search(r":turn-lifecycle:p:([0-9a-fA-F-]{36}):", unquote(turn_id))
    if not match:
        return set()
    candidates, confirmed, waiting = {}, set(), set()
    selected_ids = {item["itemId"] for item in selected if item.get("itemId")}
    for draft, boundary in zip(rows, rows[1:]):
        item_id = draft.get("itemId")
        body = boundary.get("body") or {}
        if (
            item_id not in selected_ids or not _is_assistant_item(draft)
            or body.get("kind") != "status" or (body.get("providerFrame") or {}).get("kind") != "reply-boundary"
            or (draft.get("turnScope") or {}).get("turnItemId") != turn_id
            or (boundary.get("turnScope") or {}).get("turnItemId") != turn_id
        ):
            continue
        first, last = draft.get("observedAt"), boundary.get("observedAt")
        if isinstance(first, (int, float)) and isinstance(last, (int, float)) and 0 < first < last:
            if item_id in known:
                confirmed.add(item_id)
            else:
                candidates[item_id] = (first, last)
    if candidates:
        try:
            found, waiting = await asyncio.to_thread(_confirmed, sid, match[1].encode(), candidates)
            known.update(found)
            confirmed.update(found)
        except (OSError, RuntimeError, ValueError, OverflowError):
            # Logging may be disabled, inaccessible or rotated.
            pass
    return confirmed | waiting if running else confirmed
