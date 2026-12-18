"""Orca qq daemon and local controller."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import hashlib
import json
import logging
import os
import re
import signal
import stat
import sys
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .. import bots, ipc, maintenance
from ..attachments import read_attachment
from ..config import (
    TIMEOUT_ERRORS,
    ModelSpec,
    deadline,
    load,
    model_map,
    resolve,
    runtime,
)
from ..delivery import deliver, guarded, require_current
from ..filelock import FileLock
from ..mobile import HELP, WELCOME
from ..orca import (
    ORCA_MISSING_AGENT_CODES,
    _is_assistant_item,
    _journal_text,
    _journal_turn,
    _native_mutation,
    _orca_error_code,
    check_native_start,
    native_call,
    run_process,
)
from .plain_text import plain_text
from .qqbot import (
    PASSIVE_LIMIT,
    InboundQQMessage,
    QQBot,
    QQError,
    atomic_json_write,
    chunk_text,
    read_json,
    require_private,
    safe_id,
)


def configure(config):
    # One daemon / controller per process. Share the exact same paths in both.
    global BRIDGE_DIR, STATE_DIR, CACHE_DIR, LOGS_DIR, CONFIG_PATH, SESSIONS_PATH, SOCKET_PATH
    global BOT_HOME, WORKTREE_ID, BOT_NAME, OWNER_NAME, ORCA_BIN, DEFAULT_MODEL_KEY
    global MODEL_PRESETS, _PRESET_MAP, SETTINGS
    SETTINGS = config
    BRIDGE_DIR = Path(config["data_dir"])
    STATE_DIR = BRIDGE_DIR / "state"
    CACHE_DIR = BRIDGE_DIR / "cache"
    LOGS_DIR = BRIDGE_DIR / "logs"
    CONFIG_PATH = BRIDGE_DIR / "config.json"
    SESSIONS_PATH = STATE_DIR / "sessions.json"
    SOCKET_PATH = ipc.endpoint(STATE_DIR)
    BOT_HOME = Path(config["bot_home"])
    BOT_NAME = config["bot_name"]
    OWNER_NAME = config.get("owner_name", "主人")
    WORKTREE_ID = config["worktree_id"]
    ORCA_BIN = config["orca_bin"]
    MODEL_PRESETS, _PRESET_MAP = model_map(config, stored=True)
    DEFAULT_MODEL_KEY = resolve(config.get("default_model", "default"), _PRESET_MAP).key


configure(runtime("qq"))

TURN_DEBOUNCE_SECONDS = 1.2
TURN_TIMEOUT_SECONDS = 1800.0
TURN_POLL_SECONDS = 1.0
INTERRUPT_TIMEOUT_SECONDS = 25.0
INTERRUPT_POLL_SECONDS = 0.35
WATCHER_POLL_SECONDS = 4.0
CONTEXT_COMMAND_TIMEOUT_SECONDS = 195.0
ORCA_CONVERSATION_COMMAND = "agentSession.conversationCommand"
QQ_FILE_TAG_RE = re.compile(
    r"(?P<quote>(?<!`)`+|\*{1,3}|_{1,3}|~~|)\[QQ_FILE:(?P<path>[^\]\r\n]*)\](?P=quote)"
)
SLASH_COMMAND_RE = re.compile(r"^/[a-zA-Z][a-zA-Z0-9_-]*(?:\s|$)")
TERMINAL_TURN_STATES = frozenset({"completed", "interrupted", "unverifiable"})
QQ_TURN_RE = re.compile(r"^\[qq-turn:([0-9a-f]{12})\](?:\n|$)")
NO_REPLY_SUFFIX_RE = re.compile(r"(?:\s*\n\s*NO_REPLY)+\s*$")
IPC_LIMIT = 256 * 1024
# Streaming delivery bounds.
DELIVERED_ASSISTANT_ITEM_LIMIT = 200
ATTACHMENT_CACHE_LIMIT = 200
ASYNC_IGNORED_TURN_LIMIT = 500
SEGMENT_SEND_ATTEMPTS = 3
SEGMENT_RETRY_BASE_SECONDS = 0.5
TERMINAL_DELIVERY_ROUNDS = 2
RUNNING_RETRY_MAX_SECONDS = 30.0
ASYNC_RETRY_MAX_SECONDS = 300.0
RETRY_EXPONENT_CAP = 10  # Keeps 2 ** n finite whatever the failure count.
ASYNC_MAX_ATTEMPTS = 10
ABANDONED_ASSISTANT_ITEM_LIMIT = 200
TERMINAL_MAX_PAGES = 20
# QQ C2C allows PASSIVE_LIMIT passive replies per inbound message. Mid-turn
# segments must leave this many for the final answer, and are held when the
# passive window is about to close, so they never spend active-message quota.
PASSIVE_RESERVE_FOR_FINAL = 1
PASSIVE_EXPIRY_MARGIN_SECONDS = 20.0

logger = logging.getLogger("orca.qq.bridge")


@dataclasses.dataclass
class QQTurn:
    marker: str = dataclasses.field(default_factory=lambda: uuid.uuid4().hex[:12])
    superseded: bool = False
    bot: bots.Bot | None = None
    batch: list = dataclasses.field(default_factory=list)
    delivering: bool = False
    native_sid: str = ""
    operation_id: str = ""
    dispatch_started: bool = False
    reconcile_only: bool = False
    dispatch: Optional[asyncio.Task[Dict[str, Any]]] = None
    turn_item_id: str = ""
    opener_item_id: str = ""
    cancel_params: Optional[Dict[str, Any]] = None
    stop_accepted: bool = False
    peer_id: str = ""
    # Logical Orca session ID. sessions.json delivery state is keyed by this,
    # never by native_sid, which changes after /clear.
    store_sid: str = ""
    # Raw turnScope.turnItemId -> canonical turn item ID (provider aliases).
    resolved_scopes: Dict[str, str] = dataclasses.field(default_factory=dict)
    # Item IDs this turn already handled (sent, NO_REPLY or empty), so a trim
    # of the persisted list cannot replay an early segment of a long turn.
    handled_ids: set = dataclasses.field(default_factory=set)
    # Mid-turn segments are held to save a passive reply for the final answer.
    passive_hold: bool = False


def resolve_model_spec(raw: str) -> Optional[ModelSpec]:
    return resolve(raw, _PRESET_MAP)


async def run_orca_json(*args: str, timeout: float = 30.0, allow_error_json: bool = False) -> Dict[str, Any]:
    return await _run_orca_process(
        (ORCA_BIN, *args, "--json"),
        "orca " + " ".join(args[:2]),
        timeout,
        allow_error_json=allow_error_json,
    )


async def run_orca_native_json(method, params, *, timeout=15.0):
    check_native_start(method)
    try:
        return await native_call(ORCA_BIN, bots.home(BOT_HOME), method, params, timeout=timeout)
    finally:
        # The submitting context handles the send receipt. Never mask the
        # adapter's proof that a stale request did not reach the host.
        if method != "agentSession.send":
            require_current()


async def _run_orca_process(*args, **kwargs):
    catalog = args[0][1:3] in (("bot", "list"), ("worktree", "ps"))
    return await run_process(STATE_DIR if catalog else bots.home(BOT_HOME), *args, **kwargs)


def _sequence(item: Dict[str, Any]) -> int:
    value = item.get("sequence")
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def _scope_id(item: Dict[str, Any]) -> str:
    return str((item.get("turnScope") or {}).get("turnItemId") or "")


def _is_no_reply(text: str) -> bool:
    # NO_REPLY alone, including several NO_REPLY lines and blank lines around them.
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    return bool(lines) and all(line == "NO_REPLY" for line in lines)


def _strip_no_reply_suffix(text: str) -> str:
    body = NO_REPLY_SUFFIX_RE.sub("", text or "")
    return body if body.strip() else ""


def _is_queued(page: Dict[str, Any], operation_id: str) -> bool:
    return any(row.get("messageId") == operation_id for row in page.get("queuedMessages") or [])


def _qq_marker(text: str) -> str:
    header = text.split("\n---\n", 1)[0]
    match = QQ_TURN_RE.search(header)
    return match[1] if match else ""


def _is_external_wakeup(item: Dict[str, Any]) -> bool:
    body = item.get("body") or {}
    source = body.get("from") or {}
    mail = source.get("orchestration") or {}
    messages = mail.get("messages")
    return (
        body.get("kind") == "message"
        and body.get("role") == "user"
        and source.get("kind") == "agent"
        and mail.get("message") == "mail-notice"
        and isinstance(messages, list)
        and bool(messages)
        and all(
            isinstance(row, dict) and row.get("from") not in {None, "", "qq", "qqbot", "weixin"}
            for row in messages
        )
    )


class SessionStore(bots.BotSessions):
    cursor_fields = ("watcher_seen", "delivered_assistant_item_ids", "assistant_delivery_initialized",
                     "abandoned_assistant_item_ids")

    def __init__(self, path: Path, config=None):
        if path.exists() or path.is_symlink():
            require_private(path, 0o600, stat.S_ISREG)
        super().__init__(path, read_json(path), config or SETTINGS)

    def save(self) -> None:
        atomic_json_write(self.path, self.data)


class OrcaQQBridge:
    turn_type = QQTurn

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.account_id = config["app_id"]
        self.store = SessionStore(SESSIONS_PATH, {**SETTINGS, **config})
        self.bots = bots.BotMenu(self, run_orca_json, run_orca_native_json)
        self.qq = QQBot(config, CACHE_DIR, STATE_DIR, self.on_qq_message)
        self.qq.inbound_gate = self.bots
        self._peer_locks: Dict[str, asyncio.Lock] = {}
        self._busy_peers: set[str] = set()
        self._active_turns: Counter[str] = Counter()
        self._delivery_locks: Dict[str, asyncio.Lock] = {}
        self._recent_deliveries: Dict[Tuple[str, str, str], Tuple[str, float]] = {}
        # (store_sid, item_id) -> attachment paths already sent for that item.
        self._attachment_delivery: Dict[Tuple[str, str], set[str]] = {}
        # (store_sid, item_id) -> (failures, monotonic time of next attempt).
        self._async_retry: Dict[Tuple[str, str], Tuple[int, float]] = {}
        # (native_sid, turn_item_id) of completed turns the watcher never delivers.
        self._async_ignored_turns: set[Tuple[str, str]] = set()
        # native_sid -> raw turnScope ID -> canonical turn item ID.
        self._async_scope_cache: Dict[str, Dict[str, str]] = {}
        self._debounce_batches: Dict[str, List[InboundQQMessage]] = {}
        self._debounce_tasks: Dict[str, asyncio.Task[None]] = {}
        self._foreground: Dict[str, Tuple[QQTurn, asyncio.Task[None]]] = {}
        self._pending_orca: Dict[bots.Lane, QQTurn] = {}
        self._interrupt_tasks: Dict[bots.Lane, asyncio.Task[None]] = {}
        self._turn_tasks: set[asyncio.Task[Any]] = set()
        self._ipc_server: Optional[asyncio.AbstractServer] = None
        self._ipc_clients: set[asyncio.Task[Any]] = set()
        self._switching: Counter[str] = Counter()
        self._watcher_task: Optional[asyncio.Task[None]] = None
        self._lock = FileLock(STATE_DIR / "bridge.lock")
        self._running = False
        self._stopping = False

    def _peer_lock(self, peer_id: str) -> asyncio.Lock:
        if peer_id not in self._peer_locks:
            self._peer_locks[peer_id] = asyncio.Lock()
        return self._peer_locks[peer_id]

    def _release_active_turn(self, session_id: str) -> None:
        self._active_turns[session_id] -= 1
        if self._active_turns[session_id] <= 0:
            del self._active_turns[session_id]

    def _track_turn_task(self, task: asyncio.Task[Any]) -> None:
        self._turn_tasks.add(task)

        def finished(completed: asyncio.Task[Any]) -> None:
            self._turn_tasks.discard(completed)
            if not completed.cancelled() and (error := completed.exception()) is not None:
                logger.debug("QQ background task %s failed: %s", completed.get_name(), type(error).__name__)

        task.add_done_callback(finished)

    async def start(self) -> None:
        require_private(STATE_DIR, 0o700, stat.S_ISDIR)
        for directory in (CACHE_DIR, LOGS_DIR):
            directory.mkdir(mode=0o700, exist_ok=True)
            require_private(directory, 0o700, stat.S_ISDIR)

        if not self._lock.acquire():
            raise RuntimeError("QQ bridge already running or lock unavailable")
        try:
            if self.config.get("data_dir") and load(CONFIG_PATH, "qq") != self.config:
                raise RuntimeError("Configuration changed during startup. Restart the service")
            self._ipc_server = await ipc.start(self, SOCKET_PATH)
            self._stopping = False
            self._running = True
            await self.qq.start()
            self._watcher_task = asyncio.create_task(self._async_session_watcher(), name="qq-session-watcher")
            logger.info("QQ bridge started")
        except BaseException:
            await self.stop()
            raise

    async def stop(self) -> None:
        self._stopping = True
        self._running = False
        try:
            if self._ipc_server:
                self._ipc_server.close()
                await self._ipc_server.wait_closed()
                self._ipc_server = None
                SOCKET_PATH.unlink(missing_ok=True)
            tasks = self._turn_tasks | self._ipc_clients
            if self._watcher_task is not None:
                tasks.add(self._watcher_task)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.qq.stop()
        finally:
            self._lock.release()
        logger.info("QQ bridge stopped")

    # --- Orca Session Helpers ---

    async def _session_is_alive(self, session_id: str) -> bool:
        if not session_id:
            return False
        try:
            if bots.current.get():
                return await bots.owns(run_orca_json, session_id, check_missing=True)
            chats_resp = await run_orca_json("bot", "chats", "--bot", BOT_NAME, "--all")
            chats = (chats_resp.get("result") or {}).get("chats")
            if chats_resp.get("ok") is not True or not isinstance(chats, list):
                raise RuntimeError("Could not list Orca chats")
            for ch in chats:
                if ch.get("id") == session_id:
                    return not bool(ch.get("closed"))
            resp = await run_orca_json(
                "agent", "show", f"orca_session_id:{session_id}", allow_error_json=True
            )
            result = resp.get("result") or {}
            if resp.get("ok") and result.get("orcaSessionId") == session_id:
                return not result.get("closed") and result.get("kind") == "chat"
            if _orca_error_code(resp) in ORCA_MISSING_AGENT_CODES:
                return False
            raise RuntimeError("Orca did not confirm chat availability")
        except Exception:
            raise RuntimeError("Could not verify existing QQ Orca chat") from None

    async def _get_session_show(self, session_id: str) -> Tuple[str, int]:
        resp = await run_orca_json("agent", "show", f"orca_session_id:{session_id}", allow_error_json=True)
        if _orca_error_code(resp) in ORCA_MISSING_AGENT_CODES:
            return "missing", 0
        res = resp.get("result") or {}
        if resp.get("ok") is not True or res.get("orcaSessionId") != session_id:
            raise RuntimeError("Orca did not confirm chat status")
        places = res.get("places") or []
        if not places:
            return ("idle" if res.get("orcaSessionId") else "missing"), 0
        place = places[0]
        return str(place.get("state") or "unknown"), int(place.get("updatedAt") or 0)

    def _native_session_id(self, sid: str, target: Dict[str, Any]) -> str:
        if target.get("kind") != "chat" or target.get("orcaSessionId") != sid:
            raise RuntimeError("无法确认当前 Orca 会话。请在 Orca 核对会话后重试。")
        places = target.get("places") or []
        bots.verify_places(target)
        if not places:
            return sid
        pane = bots.pane_id(places[0])
        if not pane:
            raise RuntimeError("无法确认当前 Orca 会话地址，请在 Orca 打开该会话后重试。")
        return pane

    async def _resolve_native_session(self, sid: str) -> str:
        show = await run_orca_json("agent", "show", f"orca_session_id:{sid}")
        return self._native_session_id(sid, show.get("result") or {})

    async def _read_session_entries(
        self, session_id: str, limit: int = 40
    ) -> Tuple[str, List[Dict[str, Any]]]:
        resp = await run_orca_json("agent", "read", f"orca_session_id:{session_id}", "--limit", str(limit))
        return bots.read_entries(resp, session_id)

    async def _build_recent_context_snippet(self, session_id: str, max_messages: int = 6) -> str:
        try:
            if not await bots.owns(run_orca_json, session_id):
                return ""
            require_current()
            _, entries = await self._read_session_entries(session_id, limit=30)
        except Exception:
            return ""
        msgs = [
            e
            for e in entries
            if e.get("kind") == "message"
            and e.get("role") in {"user", "assistant"}
            and str(e.get("text") or "").strip()
        ]
        if not msgs:
            return ""
        tail = msgs[-max_messages:]
        lines: List[str] = []
        for m in tail:
            role_label = OWNER_NAME if m.get("role") == "user" else bots.name(BOT_NAME)
            txt = str(m.get("text") or "").strip()
            # Strip bridge envelope header if present
            if _qq_marker(txt) and "---\n" in txt:
                txt = txt.split("---\n", 1)[-1].strip()
            if len(txt) > 350:
                txt = txt[:350] + "..."
            lines.append(f"- {role_label}: {txt}")
        return "\n".join(lines)

    async def _create_session(self, spec: ModelSpec) -> str:
        spec.validate_target()
        cmd = [
            "agent",
            "launch",
            "--agent",
            spec.agent,
            "--worktree",
            bots.worktree(WORKTREE_ID),
            "--surface",
            "chat",
        ]
        if spec.model:
            cmd.extend(["--model", spec.model])
        if spec.effort:
            cmd.extend(["--effort", spec.effort])
        resp = await run_orca_json(*cmd, timeout=45.0)
        outcome = (resp.get("result") or {}).get("outcome") or {}
        sid = outcome.get("sessionId")
        if (resp.get("ok") is not True or not isinstance(sid, str) or not sid.strip()
                or not await bots.owns(run_orca_json, sid)):
            raise RuntimeError("Orca did not confirm a new chat for this Bot")
        chat_title = f"QQ · {bots.title_name(BOT_NAME)} ({spec.label})"
        try:
            await run_orca_json("chat", "rename", "--session", sid, "--name", chat_title)
        except Exception:
            logger.warning("Could not set QQ Orca conversation title")
        logger.info("Created new Orca Bot session %s (%s)", sid, chat_title)
        return sid

    async def ensure_peer_session(
        self, peer_id: str, *, force_new: bool = False
    ) -> Tuple[str, ModelSpec, bool]:
        spec = self.store.get_active_spec(peer_id)
        sid = self.store.peer(peer_id)["sessions"].get(spec.key)
        if not force_new and sid and await self._session_is_alive(sid):
            return sid, spec, False
        return await self.bots.activate(peer_id, spec, force_new=True)

    def _supersede_foreground(self, peer_id: str) -> None:
        foreground = self._foreground.get(peer_id)
        if not foreground:
            return
        turn, task = foreground
        if turn.superseded or task.done():
            return
        turn.superseded = True
        if not turn.operation_id and turn.batch:
            self._debounce_batches.setdefault(peer_id, [])[:0] = turn.batch
            if peer_id not in self._debounce_tasks:
                self._schedule_flush(peer_id)
        key = bots.lane(peer_id, turn.native_sid, turn.bot)
        if (
            self._pending_orca.get(key) is turn and key not in self._interrupt_tasks
            and turn.dispatch_started and not turn.reconcile_only
        ):
            self._start_interrupt(key, turn)
        if not turn.delivering:
            task.cancel()

    async def _switch_model(self, peer_id: str, spec: ModelSpec, *, force_new=False, choice=None):
        self.bots.guard_model_change(peer_id, spec)
        if (
            not force_new
            and spec.key == self.store.get_active_spec(peer_id).key
            and self._peer_lock(peer_id).locked()
        ):
            sid = await self.bots.busy_session(peer_id, spec, choice)
            return sid, spec, False
        self._switching[peer_id] += 1
        try:
            if force_new or spec.key != self.store.get_active_spec(peer_id).key:
                self._supersede_foreground(peer_id)
            async with self._peer_lock(peer_id):
                return await self.bots.activate(peer_id, spec, force_new=force_new, choice=choice)
        finally:
            self._switching[peer_id] -= 1
            if not self._switching[peer_id]:
                del self._switching[peer_id]

    async def _status_for(self, peer_id: str) -> dict:
        peer = self.store.peer(peer_id)
        spec = self.store.get_active_spec(peer_id)
        sid = peer["sessions"].get(spec.key, "")
        state, _ = await self._get_session_show(sid) if sid else ("none", 0)
        if sid in self._active_turns:
            state = "working"
        return {
            "ok": True,
            "app_id": self.account_id,
            "peer": safe_id(peer_id),
            "bot_name": bots.name(BOT_NAME),
            "active_model": spec.key,
            "model_label": spec.label,
            "session_id": sid,
            "session_state": state,
            "gateway_connected": self.qq.connected,
        }

    # --- QQ commands ---

    async def _send_notice(self, peer_id: str, text: str, **kwargs) -> list[str]:
        # Context command results also serve the CLI. Format only the QQ copy.
        return await self.qq.send_text(peer_id, plain_text(text), **kwargs)

    async def _try_handle_slash_command(self, event: InboundQQMessage) -> bool:
        raw = (event.text or "").strip()
        if bots.command(raw) in {"/bot", "/b"}:
            await self.bots.handle(event, self.qq.send_text)
            return True
        if not raw.startswith("/") or event.media_paths:
            return False
        parts = raw.split(None, 2)
        cmd = parts[0].lower()
        peer_id = event.chat_id

        if cmd in {"/compact", "/clear"}:
            instructions = raw[len(parts[0]) :].strip()
            result = await self._run_context_command(peer_id, cmd[1:], instructions)
            await self._send_notice(peer_id, result.get("message") or result["error"])
            return True

        if cmd in {"/help", "/start"}:
            await self._send_notice(peer_id, HELP)
            return True

        if cmd in {"/model", "/models", "/m"} and len(parts) == 1:
            await self.bots.show_models(peer_id, self._send_notice)
            return True

        if cmd == "/status":
            status = await self._status_for(peer_id)
            msg = (
                f"- 状态：{status['session_state']}\n"
                f"- 模型：{status['active_model']} ({status['model_label']})\n"
                f"- Orca 会话：{status['session_id'] or '尚未创建'}"
            )
            await self.qq.send_text(peer_id, f"📡 {bots.name(BOT_NAME)} QQ 网关状态\n" + plain_text(msg))
            return True

        if cmd in {"/model", "/models", "/m", "/new", "/reset"}:
            force_new = cmd in {"/new", "/reset"}
            if len(parts) > 1:
                spec, choice = await self.bots.select_model(
                    event, parts[1], self._send_notice, force_new=force_new
                )
                if spec is None:
                    return True
            else:
                spec, choice = self.store.get_active_spec(peer_id), None
            if (
                not force_new
                and spec.key == self.store.get_active_spec(peer_id).key
                and self._peer_lock(peer_id).locked()
            ):
                sid = await self.bots.busy_session(peer_id, spec, choice)
                if len(parts) >= 3 and parts[2].strip():
                    await self._enqueue_turn(self.bots.model_prompt(event, parts, spec, sid, choice))
                else:
                    await self.qq.send_text(peer_id, f"{bots.name(BOT_NAME)} 已在使用 {plain_text(spec.label)} ({spec.key})")
                return True
            sid, spec, created = await self._switch_model(
                peer_id, spec, force_new=force_new, choice=choice
            )
            if len(parts) >= 3 and parts[2].strip():
                await self._enqueue_turn(self.bots.model_prompt(event, parts, spec, sid, choice), interrupt=False)
            verb = f"{bots.name(BOT_NAME)} 新建会话" if force_new else "已切换模型"
            await self.qq.send_text(
                peer_id,
                f"✅ {verb}：{plain_text(spec.label)} ({spec.key})\n"
                f"- 会话：{sid[:8]}…（{'新建' if created else '复用'}）",
            )
            return True

        return False

    async def _run_context_command(
        self,
        peer_id: str,
        command: str,
        instructions: str = "",
    ) -> Dict[str, Any]:
        if command == "clear" and instructions:
            return {"ok": False, "error": "请直接发送 `/clear`（无参数）。需要指定模型时可用 `/new 模型名`。"}

        lock = self._peer_lock(peer_id)
        busy_message = f"当前会话仍在执行中，请等本轮回复完成后再发 `/{command}`。"
        if peer_id in self._busy_peers or self._debounce_batches.get(peer_id):
            return {"ok": False, "error": busy_message}

        async with lock, contextlib.AsyncExitStack() as cleanup:
            if peer_id in self._busy_peers or self._debounce_batches.get(peer_id):
                return {"ok": False, "error": busy_message}
            self._busy_peers.add(peer_id)
            cleanup.callback(self._busy_peers.discard, peer_id)
            peer = self.store.peer(peer_id)
            spec = self.store.get_active_spec(peer_id)
            sid = str(peer["sessions"].get(spec.key) or "").strip()
            if not sid:
                return {"ok": False, "error": "当前模型还没有绑定会话。请先发送一条消息或使用 `/new`。"}
            if sid in self._active_turns:
                return {"ok": False, "error": busy_message}

            try:
                if not await bots.owns(run_orca_json, sid):
                    return {"ok": False, "error": "当前会话已关闭，请发 /new。"}
                show = await run_orca_json("agent", "show", f"orca_session_id:{sid}")
                target = show.get("result") or {}
                if target.get("kind") != "chat" or target.get("orcaSessionId") != sid:
                    return {"ok": False, "error": "无法确认当前 Orca 会话。请在 Orca 核对会话后重试。"}
                places = target.get("places") or []
                if any(place.get("state") == "working" for place in places):
                    return {"ok": False, "error": busy_message}
                # The pane address names the current conversation, including successors of old clears.
                native_sid = self._native_session_id(sid, target)
                if not await self.bots.recovered(peer_id, bots.current.get(), sid):
                    return {"ok": False, "error": bots.PENDING}
                if bots.lane(peer_id, native_sid, bots.current.get()) in self._pending_orca:
                    return {
                        "ok": False,
                        "error": f"上一轮消息还在等待确认，请先发新消息重试或使用 `/new` 切换会话，再发 `/{command}`。",
                    }
                page = await self._context_journal_page(native_sid, limit=1)
                if page.get("working") or page.get("actionablePromptIds") or page.get("queuedMessages"):
                    return {"ok": False, "error": busy_message}
                fence = page.get("fence")
                if type(fence) is not int or fence <= 0:
                    return {
                        "ok": False,
                        "error": "无法确认当前 Orca 会话的运行版本，请在 Orca 打开该会话后重试。",
                    }
                options = await run_orca_native_json("agentSession.options", {"sessionId": native_sid})
                if command not in (options.get("conversationCommands") or []):
                    return {"ok": False, "error": f"当前代理不支持 `/{command}`。"}
                if instructions and options.get("compactInstructions") is not True:
                    return {
                        "ok": False,
                        "error": "当前代理支持 `/compact`，但不支持附带说明。请直接发送 `/compact`。",
                    }
                if bots.current.get():
                    await self.bots.check_active(peer_id, spec, sid, pane=native_sid)
            except bots.RouteError as error:
                return {"ok": False, "error": str(error)}
            except Exception:
                return {"ok": False, "error": "无法检查 Orca 会话状态。"}

            self._active_turns[sid] += 1
            fields = {"command": command}
            if instructions:
                fields["instructions"] = instructions
            params = _native_mutation(ORCA_CONVERSATION_COMMAND, native_sid, fence, fields)
            operation_id = params["envelope"]["clientOperationId"]
            try:
                async with deadline(CONTEXT_COMMAND_TIMEOUT_SECONDS):
                    reply = await run_orca_native_json(
                        ORCA_CONVERSATION_COMMAND,
                        params,
                        timeout=CONTEXT_COMMAND_TIMEOUT_SECONDS,
                    )
                    value = reply.get("value") or {}
                    if reply.get("ok") is not True:
                        return {"ok": False, "error": f"Orca 未接受 `/{command}`。"}
                    if (
                        value.get("error")
                        or value.get("state") != "completed"
                        or value.get("command") != command
                    ):
                        return {"ok": False, "error": f"Orca 未确认 `/{command}` 完成。"}
                    if command == "compact":
                        result = await self._wait_for_native_compaction(native_sid, operation_id)
                    else:
                        if peer["sessions"].get(self.store.get_active_spec(peer_id).key) == sid:
                            self.bots.cleared(peer_id, spec, sid)
                            peer["pending_handoff_from"] = None
                        peer["watcher_seen"][sid] = {"native_sid": native_sid, "item_id": ""}
                        await self._baseline_after_clear(peer, sid)
                        self.store.save()
                        result = {
                            "ok": True,
                            "message": "已清空当前会话上下文，模型和 Orca 会话 ID 保持不变。",
                        }
                    return {"session_id": sid, **result}
            except TIMEOUT_ERRORS:
                return {
                    "ok": False,
                    "error": f"等待 `/{command}` 超时，Orca 尚未确认结果。请在 Orca 核对后再试。",
                }
            except Exception:
                return {"ok": False, "error": f"无法确认 `/{command}` 的结果。"}
            finally:
                self._release_active_turn(sid)

    async def _baseline_after_clear(self, peer: Dict[str, Any], store_sid: str) -> None:
        # /clear moves the logical chat to a successor native conversation.
        # Resolve it through the logical ID and read only the successor, so
        # nothing visible there at the switch is ever replayed to QQ.
        try:
            native_sid = await self._resolve_native_session(store_sid)
            page = await self._context_journal_page(native_sid, limit=100)
            await self._ensure_delivery_baseline(
                peer,
                store_sid,
                native_sid,
                page.get("items") or [],
                latest=page.get("latestTurn"),
                force=True,
            )
        except Exception as exc:
            # The watcher baselines the successor on first sight instead.
            logger.warning("Could not baseline QQ chat after /clear (%s)", type(exc).__name__)

    async def _context_journal_page(
        self,
        sid: str,
        *,
        limit: int,
        before: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        params = {"sessionId": sid, "direction": "tail", "limit": limit}
        if before is not None:
            params.update(direction="before", cursor=before)
        result = await run_orca_native_json(
            "agentSession.history",
            params,
        )
        page = result.get("page")
        if result.get("ok") is not True or not isinstance(page, dict) or page.get("sessionId") != sid:
            raise RuntimeError("Orca 未返回当前会话的有效记录。")
        return page

    async def _wait_for_native_compaction(self, sid: str, operation_id: str) -> Dict[str, Any]:
        # The RPC's completed state is handover. Check the matching journal turn for completion.
        item_id = f"orca:command-turn%3A{operation_id}"
        while True:
            result = await run_orca_native_json("agentSession.item", {"sessionId": sid, "itemId": item_id})
            # Orca returns a successful response with item: null until the journal row is visible.
            turn = (result.get("item") or {}).get("body") or {}
            if turn.get("turnId") == f"compact:{operation_id}" and turn.get("state") != "running":
                break
            await asyncio.sleep(2.0)

        page = await self._context_journal_page(sid, limit=40)
        for item in reversed(page.get("items") or []):
            if (item.get("turnScope") or {}).get("turnItemId") != item_id:
                continue
            body = item.get("body") or {}
            if body.get("presentation") == "compaction-skipped":
                return {"ok": True, "message": "Orca 跳过了压缩，当前会话无需压缩。", "skipped": True}
            if body.get("presentation") == "compaction" and turn.get("outcome") == "success":
                return {"ok": True, "message": "已压缩当前会话上下文。"}
            if body.get("tone") == "error" and body.get("text"):
                return {"ok": False, "error": "Orca 压缩失败，请在 Orca 查看详情。"}
        if turn.get("outcome") == "cancellation":
            return {"ok": False, "error": "Orca 压缩已取消。"}
        return {"ok": False, "error": "Orca 未提供压缩成功的记录，请在 Orca 查看本次压缩结果。"}

    # --- Inbound Debounce & Turn Execution ---

    async def on_qq_message(self, event: InboundQQMessage) -> None:
        if self._stopping or not self.qq.allowed(event.chat_id):
            return
        if event.arrival is None:
            event = dataclasses.replace(event, arrival=self.bots.arrival(event.chat_id))
        # Wait for the verified owner's first DM so the welcome can use a
        # passive reply. Never consume a new quota slot on service restarts.
        if self.config.get("welcome_on_first_dm") and not self.store.data.get("welcomed"):
            self.store.data["welcomed"] = True
            try:
                await self._send_notice(event.chat_id, WELCOME)
                self.store.save()
            except Exception as error:
                self.store.data.pop("welcomed", None)
                logger.warning("QQ welcome failed (%s)", type(error).__name__)
        await self.bots.receive(event, self._send_notice)

    def _reset_bot_cache(self, peer_id):
        self._recent_deliveries = {k: v for k, v in self._recent_deliveries.items() if k[0] != peer_id}

    async def _handle_message(self, event):
        try:
            if await self.bots.handle_command(event):
                return
        except bots.RouteError as error:
            await self._send_notice(event.chat_id, str(error))
            return
        except Exception as error:
            logger.warning("QQ command failed for %s (%s)", safe_id(event.chat_id), type(error).__name__)
            if not isinstance(error, QQError):
                with contextlib.suppress(QQError):
                    await self._send_notice(event.chat_id, "⚠️ QQ 指令执行失败，请在 Orca 核对会话。")
            return
        is_slash_command = SLASH_COMMAND_RE.match((event.text or "").lstrip()) is not None
        await self._enqueue_turn(event, interrupt=not is_slash_command)

    async def _enqueue_turn(self, event: InboundQQMessage, *, interrupt: bool = True) -> None:
        if self._stopping or not self.qq.allowed(event.chat_id):
            return
        peer_id = event.chat_id
        self._debounce_batches.setdefault(peer_id, []).append(event)
        if interrupt:
            self._supersede_foreground(peer_id)
        self._schedule_flush(peer_id)

    def _schedule_flush(self, peer_id):
        existing = self._debounce_tasks.get(peer_id)
        if existing and not existing.done():
            existing.cancel()
        task = asyncio.create_task(self._flush_debounced_batch(peer_id), name="qq-debounce")
        self._debounce_tasks[peer_id] = task
        self._track_turn_task(task)

    async def _flush_debounced_batch(self, peer_id: str) -> None:
        task = asyncio.current_task()
        try:
            await asyncio.sleep(TURN_DEBOUNCE_SECONDS)
            async with self._peer_lock(peer_id):
                if self._stopping:
                    return
                batch = self._debounce_batches.pop(peer_id)
                self._debounce_tasks.pop(peer_id)
                turn = QQTurn(batch=batch, peer_id=peer_id)
                self._foreground[peer_id] = (turn, task)
                try:
                    await self._execute_turn_batch(peer_id, batch, turn)
                finally:
                    del self._foreground[peer_id]
        finally:
            if self._debounce_tasks.get(peer_id) is task:
                self._debounce_tasks.pop(peer_id, None)
                self._debounce_batches.pop(peer_id, None)

    def _compose_orca_envelope(
        self,
        *,
        turn_id: str,
        spec: ModelSpec,
        batch: List[InboundQQMessage],
        handoff_context: str,
    ) -> str:
        texts = [m.text.strip() for m in batch if m.text and m.text.strip()]
        media_items: List[Tuple[str, str]] = []
        for m in batch:
            for mp, mt in zip(m.media_paths, m.media_types):
                media_items.append((mp, mt))

        header_lines = [
            f"[qq-turn:{turn_id}]",
            f"[QQ专属会话 · 来自{OWNER_NAME} | 模型:{spec.label}]",
            "投递规则（务必遵守）：",
            "1. 本条消息由主人从个人QQ发出，桥接服务正在等待本轮完成并将你的【最终回复正文】直接发回主人QQ。",
            "2. 请直接在你的最终回复里写出给主人的完整答复（不要执行 orchestration reply，严禁只输出 NO_REPLY）。",
            "3. 发送此次明确要交付的附件时，直接在最终回复里写 [QQ_FILE:/文件绝对路径]。",
            "4. QQ 聊天不支持 Markdown 渲染。请直接用清爽纯文本，用【标题】、换行、序号或短横线分段。"
            "不要使用 **加粗**、### 标题、反引号、Markdown 表格、代码块围栏或 [名称](file:///...) 链接。",
        ]
        if handoff_context:
            header_lines.extend(
                [
                    "",
                    "【切换模型前的最近对话参考】：",
                    handoff_context,
                ]
            )
        header_lines.append("---")
        body_parts: List[str] = []
        if texts:
            body_parts.append("\n\n".join(texts))
        if media_items:
            media_desc = "\n".join(f"- 本地已下载附件 ({mt}): {mp}" for mp, mt in media_items)
            body_parts.append(f"【随消息发来的QQ媒体文件】：\n{media_desc}")
        return "\n".join(header_lines) + "\n" + "\n\n".join(body_parts)

    @staticmethod
    def _delivery_key(peer_id: str, kind: str, value: str) -> Tuple[str, str, str]:
        return (peer_id, kind, hashlib.sha256(value.encode("utf-8")).hexdigest())

    def _remember_delivery(self, key: Tuple[str, str, str], source: str) -> None:
        now = time.monotonic()
        self._recent_deliveries = {
            k: entry for k, entry in self._recent_deliveries.items() if now - entry[1] < 20
        }
        self._recent_deliveries[key] = (source, now)

    def _already_delivered_by(self, key: Tuple[str, str, str], source: str) -> bool:
        entry = self._recent_deliveries.get(key)
        return entry is not None and entry[0] == source and time.monotonic() - entry[1] < 20

    @staticmethod
    def _file_tag_path(raw: str) -> str:
        path = raw.strip()
        if len(path) >= 2 and path[0] in (chr(96), "'", '"') and path[0] == path[-1]:
            return path[1:-1].strip()
        return path

    def _prepare_reply(self, text: str) -> tuple[str, list[str]]:
        """Extract control tags before formatting. Use the same body for quota and delivery."""
        text = _strip_no_reply_suffix(text)
        paths = {}

        def extract(match: re.Match) -> str:
            paths[self._file_tag_path(match["path"])] = None
            return ""

        body = QQ_FILE_TAG_RE.sub(extract, text)
        return plain_text(body), list(paths)

    async def _deliver_assistant_reply(
        self,
        peer_id: str,
        raw_reply: str,
        *,
        turn: Optional[QQTurn] = None,
        item_key: Optional[Tuple[str, str]] = None,
    ) -> bool:
        """Send one reply. True when it is settled (sent or nothing to send).

        False means it was not sent because its turn or lane is no longer
        current; the caller must not record it as delivered. QQ send errors
        propagate so the caller can retry without losing the segment.
        """
        if not raw_reply or not raw_reply.strip() or _is_no_reply(raw_reply):
            return True
        cleaned, files = self._prepare_reply(raw_reply)
        if item_key is not None:
            already_sent = self._attachment_delivery.setdefault(item_key, set())
            if len(self._attachment_delivery) > ATTACHMENT_CACHE_LIMIT:
                for old_key in list(self._attachment_delivery)[:-ATTACHMENT_CACHE_LIMIT]:
                    if old_key != item_key:
                        self._attachment_delivery.pop(old_key, None)
        else:
            already_sent = set()

        def settle() -> None:
            if item_key is not None:
                self._attachment_delivery.pop(item_key, None)

        delivery_lock = self._delivery_locks.setdefault(peer_id, asyncio.Lock())
        async with delivery_lock:
            if turn is not None:
                if turn.superseded:
                    settle()
                    return False
                turn.delivering = True
            try:

                def still_current():
                    require_current()
                    if self._stopping:
                        return False
                    if turn is not None:
                        return not turn.superseded
                    return not self._switching[peer_id] and not self._debounce_batches.get(peer_id)

                def abandoned() -> bool:
                    if turn is not None and turn.superseded:
                        settle()
                    return False

                errors = []
                for path in files:
                    if not still_current():
                        return abandoned()
                    if path in already_sent:
                        continue
                    key = self._delivery_key(peer_id, "file", path)
                    if self._already_delivered_by(key, "manual"):
                        continue
                    try:
                        if await self.qq.send_file(peer_id, path, should_send=still_current):
                            self._remember_delivery(key, "automatic")
                            already_sent.add(path)
                        elif not still_current():
                            return abandoned()
                    except QQError as error:
                        errors.append("⚠️ 一个 QQ 附件无法发送。")
                        logger.warning("QQ attachment send failed for %s: %s", safe_id(peer_id), error)
                require_current()
                if self._already_delivered_by(self._delivery_key(peer_id, "text", cleaned), "manual"):
                    cleaned = ""
                text = "\n\n".join(part for part in (cleaned, "\n".join(errors)) if part)
                if text:
                    if not still_current():
                        return abandoned()
                    if not await deliver(
                        item_key, self.qq.send_text, peer_id, text, should_send=still_current
                    ):
                        return abandoned()
                    self._remember_delivery(self._delivery_key(peer_id, "text", text), "automatic")
                require_current()
                settle()
                return True
            finally:
                if turn is not None:
                    turn.delivering = False

    def _forget_interrupt(self, key: bots.Lane, task: asyncio.Task[None]) -> None:
        if self._interrupt_tasks.get(key) is task:
            del self._interrupt_tasks[key]

    def _start_interrupt(self, key: bots.Lane, turn: QQTurn) -> asyncio.Task[None]:
        # Supersession often originates in an unscoped gateway callback.
        with bots.use(turn.bot):
            task = asyncio.create_task(self._interrupt_turn(key, turn), name="qq-interrupt")
        self._interrupt_tasks[key] = task
        self._track_turn_task(task)

        def forget_settled(completed: asyncio.Task[None]) -> None:
            if completed.cancelled() or isinstance(completed.exception(), bots.VerificationLost):
                turn.reconcile_only = True
            if self._pending_orca.get(key) is not turn or turn.reconcile_only:
                self._forget_interrupt(key, completed)

        task.add_done_callback(forget_settled)
        return task

    async def _settle_previous_turn(self, key: bots.Lane) -> None:
        # Retire work from other sessions in the background. Only the target
        # session's Stop can hold its next send behind the native barrier.
        for old_key, previous in list(self._pending_orca.items()):
            if old_key[0] != key[0] or old_key == key or old_key[2:] != key[2:]:
                continue
            if previous.reconcile_only or not previous.dispatch_started:
                continue
            if previous.bot and previous.store_sid not in self.store.peer(key[0])["sessions"].values():
                continue
            previous.superseded = True
            task = self._interrupt_tasks.get(old_key)
            if task is None or task.done():
                task = self._start_interrupt(old_key, previous)
            task.add_done_callback(lambda done, lane=old_key: self._forget_interrupt(lane, done))

        previous = self._pending_orca.get(key)
        task = self._interrupt_tasks.get(key)
        if task is not None and (task.done() or previous is None):
            # Recheck pending work with a fresh waiter. Preserve any uncertain
            # native cancel operation on the turn for idempotent replay.
            self._forget_interrupt(key, task)
            task = None
        if previous is not None and (previous.reconcile_only or not previous.dispatch_started):
            raise bots.RouteError(bots.PENDING)
        if previous is not None and task is None:
            task = self._start_interrupt(key, previous)
        if task is not None:
            try:
                # A third incoming message can cancel this waiter. The old Stop
                # still owns the barrier until the next waiter joins it.
                await asyncio.shield(task)
            except asyncio.CancelledError:
                if task.cancelled() and not self._stopping:
                    raise bots.RouteError(bots.PENDING) from None
                raise
            finally:
                if task.done():
                    self._forget_interrupt(key, task)

    def _clear_pending_turn(self, key: bots.Lane, turn: QQTurn) -> None:
        require_current()
        if self._pending_orca.get(key) is turn:
            self.store.forget_send(turn)
            del self._pending_orca[key]

    async def _execute_turn_batch(
        self,
        peer_id: str,
        batch: List[InboundQQMessage],
        turn: QQTurn,
    ) -> None:
        try:
            async with self.bots.scope(peer_id, forward=True):
                turn.bot = bots.current.get()
                await self._dispatch_batch(peer_id, batch, turn)
        except bots.RouteError as error:
            turn.batch = []
            if not turn.superseded and not self._stopping:
                await self._send_notice(peer_id, str(error))

    async def _dispatch_batch(self, peer_id, batch, turn):
        session_id = ""
        self._busy_peers.add(peer_id)
        try:
            session_id, spec, native = await self.bots.session_for(peer_id, batch)
            self.bots.guard_batch(peer_id, batch)
            self._active_turns[session_id] += 1
            turn.peer_id = peer_id
            turn.store_sid = session_id
            turn.native_sid = native
            key = bots.lane(peer_id, turn.native_sid, turn.bot)
            await self._settle_previous_turn(key)
            self.bots.guard_batch(peer_id, batch)

            peer = self.store.peer(peer_id)
            # The target can lose verification during a baseline page or
            # alias lookup, before there is a send operation to track.
            def check_batch():
                self.bots.guard_batch(peer_id, batch)

            with guarded(check_batch):
                if peer["assistant_delivery_initialized"].get(session_id) != turn.native_sid:
                    # First turn after the upgrade or a native switch: never replay history.
                    baseline = await self._context_journal_page(turn.native_sid, limit=100)
                    if await self._ensure_delivery_baseline(
                        peer,
                        session_id,
                        turn.native_sid,
                        baseline.get("items") or [],
                        latest=baseline.get("latestTurn"),
                    ):
                        self.store.save()
            prev_sid = str(peer.get("pending_handoff_from") or "").strip()
            handoff_context = ""
            if (
                prev_sid and prev_sid != session_id and prev_sid in peer["sessions"].values()
                and await self.bots.verified_source(peer_id, prev_sid)
            ):
                await self.bots.check_active(peer_id, spec, session_id, pane=native)
                with guarded(check_batch):
                    handoff_context = await self._build_recent_context_snippet(prev_sid)

            check_batch()
            text = self._compose_orca_envelope(
                turn_id=turn.marker,
                spec=spec,
                batch=batch,
                handoff_context=handoff_context,
            )
            page = await self._context_journal_page(turn.native_sid, limit=1)
            check_batch()
            await self.bots.check_active(peer_id, spec, session_id, pane=native)
            check_batch()
            if turn.superseded or self._stopping:
                return
            params = _native_mutation(
                "agentSession.send",
                turn.native_sid,
                page.get("fence"),
                {
                    "delivery": "queue-if-active",
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": text}]},
                },
            )
            async with bots.submitting(
                self, key, turn, params, run_orca_native_json, self._send_notice, "qq-native-send"
            ):
                if turn.superseded:
                    return
                logger.info("Dispatched QQ turn %s -> Orca session %s (%s)", turn.marker, session_id, spec.key)
                result, sent_ids = await self._wait_for_turn_reply(turn)
                require_current()
                if turn.superseded:
                    return
                self._clear_pending_turn(key, turn)
            if result == "failure":
                raise RuntimeError("Orca 未成功完成本轮回复，请在 Orca 查看会话。")
            if (
                result == "success"
                and prev_sid
                and prev_sid != session_id
                and peer.get("pending_handoff_from") == prev_sid
                and peer["sessions"].get(self.store.get_active_spec(peer_id).key) == session_id
            ):
                peer["pending_handoff_from"] = None
                self.store.save()
            if not sent_ids:
                # Segments stream as they seal; warn only when nothing reached QQ.
                logger.warning("Turn %s finished with empty reply on session %s", turn.marker, session_id)
        except bots.VerificationLost:
            turn.batch = []
            if not turn.operation_id:
                # This batch lost the previous operation's waiter. It never
                # had a send of its own, so its caller needs a refusal.
                raise bots.RouteError(bots.UNSENT) from None
            if turn.dispatch_started:
                turn.reconcile_only = True
        except Exception as exc:
            turn.batch = []  # Supersession during the notice must never requeue a rejected batch.
            if not isinstance(exc, (bots.ModelUnavailable, bots.ModelConflict)):
                logger.warning("QQ turn failed for %s (%s)", safe_id(peer_id), type(exc).__name__)
            if not turn.superseded and not self._stopping and not isinstance(exc, QQError):
                with contextlib.suppress(QQError):
                    await self._send_notice(
                        peer_id,
                        str(exc) if isinstance(exc, bots.RouteError) else "⚠️ 本轮处理失败，请在 Orca 查看会话。",
                        should_send=lambda: not self._stopping and not turn.superseded,
                    )
        finally:
            if session_id:
                self._release_active_turn(session_id)
            self._busy_peers.discard(peer_id)

    @staticmethod
    def _send_refused(result: Dict[str, Any]) -> bool:
        # Transport failures and uncertain provider admission need journal proof.
        code = (result.get("refusal") or {}).get("code")
        return (
            result.get("ok") is False
            and isinstance(code, str)
            and bool(code)
            and code != "agent_session_operation_unknown"
        )

    async def _journal_item(self, sid: str, item_id: str) -> Dict[str, Any]:
        result = await run_orca_native_json("agentSession.item", {"sessionId": sid, "itemId": item_id})
        item = result.get("item")
        if (
            result.get("ok") is not False
            and isinstance(item, dict)
            and isinstance(item.get("itemId"), str)
            and item["itemId"]
        ):
            # A provider alias resolves to the journal's canonical item ID.
            return item
        return {}

    async def _journal_opener(
        self,
        sid: str,
        items: Dict[str, Dict[str, Any]],
        opener_id: str,
    ) -> Dict[str, Any]:
        opener = items.get(opener_id)
        if opener is None or opener.get("shortened"):
            return await self._journal_item(sid, opener_id)
        return opener

    # --- Assistant item delivery (itemId-idempotent, keyed by logical session) ---

    async def _ensure_delivery_baseline(
        self,
        peer: Dict[str, Any],
        store_sid: str,
        native_sid: str,
        items: List[Dict[str, Any]],
        *,
        latest: Optional[Dict[str, Any]] = None,
        force: bool = False,
    ) -> bool:
        """Record visible finished history as delivered. True only when state changed.

        Runs on first sight of a logical session and whenever its native
        conversation changes (/clear), so upgrading never replays history.
        """
        initialized = peer.setdefault("assistant_delivery_initialized", {})
        if not force and initialized.get(store_sid) == native_sid:
            return False
        delivered = peer.setdefault("delivered_assistant_item_ids", {})
        ordered = list(delivered.get(store_sid) or [])
        known = set(ordered)
        changed = initialized.get(store_sid) != native_sid
        # Items of a running turn stay pending for whoever owns that turn.
        running = {
            str(item.get("itemId"))
            for item in items
            if item.get("itemId") and _journal_turn(item).get("state") == "running"
        }
        latest = latest or {}
        if latest.get("itemId") and (latest.get("turn") or {}).get("state") == "running":
            running.add(str(latest["itemId"]))
        known_turns = {
            str(item.get("itemId")) for item in items if item.get("itemId") and _journal_turn(item)
        }
        known_turns |= running
        cache: Dict[str, str] = {}
        misses: set = set()
        for item in sorted((row for row in items if _is_assistant_item(row)), key=_sequence):
            item_id = str(item.get("itemId") or "")
            if not item_id or item_id in known:
                continue
            scope = _scope_id(item)
            if scope in running:
                continue
            if running and scope and scope not in known_turns:
                # A provider alias may name the running turn. Resolve it only
                # while some turn is running; baselines are rare.
                try:
                    if await self._canonical_scope(native_sid, scope, cache, misses) in running:
                        continue
                except bots.VerificationLost:
                    raise
                except Exception:
                    pass  # Unresolvable: baseline it, never risk a replay.
            known.add(item_id)
            ordered.append(item_id)
            changed = True
        delivered[store_sid] = ordered[-DELIVERED_ASSISTANT_ITEM_LIMIT:]
        initialized[store_sid] = native_sid
        cursor = {"native_sid": native_sid, "item_id": str(latest.get("itemId") or "")}
        watcher_seen = peer.setdefault("watcher_seen", {})
        if watcher_seen.get(store_sid) != cursor:
            # Keeps the legacy cursor consistent for a rollback to the old watcher.
            watcher_seen[store_sid] = cursor
            changed = True
        return changed

    async def _canonical_scope(
        self,
        native_sid: str,
        scope_id: str,
        cache: Dict[str, str],
        misses: set,
    ) -> str:
        if not scope_id or scope_id in misses:
            return ""
        if scope_id in cache:
            return cache[scope_id]
        canonical = str((await self._journal_item(native_sid, scope_id)).get("itemId") or "")
        if canonical:
            cache[scope_id] = canonical
        else:
            # Not cached across polls: the row may not be visible yet.
            misses.add(scope_id)
        return canonical

    async def _in_turn_scope(
        self,
        turn: QQTurn,
        item: Dict[str, Any],
        known_turns: set,
        misses: set,
    ) -> bool:
        scope_id = _scope_id(item)
        if not scope_id or not turn.turn_item_id:
            return False
        if scope_id == turn.turn_item_id:
            return True
        if scope_id in known_turns:
            return False  # A canonical row of some other turn.
        return (
            await self._canonical_scope(
                turn.native_sid,
                scope_id,
                turn.resolved_scopes,
                misses,
            )
            == turn.turn_item_id
        )

    async def _assistant_item_text(self, native_sid: str, item: Dict[str, Any]) -> str:
        if item.get("shortened"):
            original_id = str(item.get("itemId") or "")
            full = await self._journal_item(native_sid, original_id)
            if not full or not _is_assistant_item(full) or full.get("itemId") != original_id:
                # Never record a clipped item as delivered; the caller retries.
                raise RuntimeError("Orca did not return the full assistant item")
            item = full
        # The shared journal reader strips indentation. Let the QQ renderer
        # normalize the raw blocks exactly as it does for manual sends.
        if not _is_assistant_item(item):
            return ""
        return "\n".join(
            block["text"]
            for block in item["body"].get("blocks") or []
            if block.get("type") == "text" and block.get("text")
        )

    def _mark_handled(
        self,
        peer: Dict[str, Any],
        store_sid: str,
        item_id: str,
        turn: Optional[QQTurn],
    ) -> None:
        require_current()
        delivered = peer.setdefault("delivered_assistant_item_ids", {}).setdefault(store_sid, [])
        if turn is not None:
            turn.handled_ids.add(item_id)
        self._async_retry.pop((store_sid, item_id), None)
        if item_id in delivered:
            return
        delivered.append(item_id)
        del delivered[:-DELIVERED_ASSISTANT_ITEM_LIMIT]
        self.store.save()

    async def _deliver_journal_item(
        self,
        peer_id: str,
        store_sid: str,
        peer: Dict[str, Any],
        item: Dict[str, Any],
        *,
        native_sid: str,
        turn: Optional[QQTurn] = None,
        final: bool = True,
        text: Optional[str] = None,
    ) -> bool:
        """Deliver one assistant item. True only when text or files were sent."""
        item_id = str(item.get("itemId") or "")
        if not item_id or not _is_assistant_item(item):
            return False
        if turn is not None and (turn.superseded or item_id in turn.handled_ids):
            return False
        if item_id in ((peer.get("delivered_assistant_item_ids") or {}).get(store_sid) or []):
            return False
        raw = text if text is not None else await self._assistant_item_text(native_sid, item)
        require_current()
        if _is_no_reply(raw):
            self._mark_handled(peer, store_sid, item_id, turn)
            return False
        text = _strip_no_reply_suffix(raw)
        if not text:
            # A running item may still be filling in. Only a finished turn
            # may settle an empty item for good.
            if final:
                self._mark_handled(peer, store_sid, item_id, turn)
            return False
        if not await self._deliver_assistant_reply(peer_id, text, turn=turn, item_key=(store_sid, item_id)):
            return False
        self._mark_handled(peer, store_sid, item_id, turn)
        return True

    async def _deliver_items(
        self,
        peer_id: str,
        store_sid: str,
        peer: Dict[str, Any],
        items: List[Dict[str, Any]],
        *,
        native_sid: str,
        turn: Optional[QQTurn] = None,
        final: bool = True,
        sent_ids: Optional[List[str]] = None,
    ) -> List[str]:
        # Successful IDs are appended as they happen, so a later failure keeps them.
        sent_ids = sent_ids if sent_ids is not None else []
        for item in sorted(items, key=_sequence):
            if self._stopping or (turn is not None and turn.superseded):
                break
            if turn is None and (self._switching[peer_id] or self._debounce_batches.get(peer_id)):
                break
            if await self._deliver_journal_item(
                peer_id,
                store_sid,
                peer,
                item,
                native_sid=native_sid,
                turn=turn,
                final=final,
            ):
                sent_ids.append(str(item.get("itemId")))
        return sent_ids

    def _is_reply_boundary(
        self,
        item: Dict[str, Any],
        in_scope: bool,
        turn: QQTurn,
        record: Dict[str, Any],
    ) -> bool:
        lifecycle = _journal_turn(item)
        if lifecycle:
            # A later lifecycle row of another, newer turn: this turn's output moved on.
            if str(item.get("itemId") or "") == turn.turn_item_id or lifecycle.get(
                "state"
            ) not in TERMINAL_TURN_STATES | {"running"}:
                return False
            ours, theirs = record.get("startedAt"), lifecycle.get("startedAt")
            if isinstance(ours, int) and isinstance(theirs, int) and theirs < ours:
                return False  # An older turn's row revised later.
            return True
        if not in_scope:
            # Other turns' items, external status (no turn), user and system rows never seal.
            return False
        body = item.get("body") or {}
        kind = body.get("kind")
        if kind in {"tool-call", "diff"}:
            return True
        if kind == "message":
            return body.get("role") in {"assistant", "reasoning"}
        if kind == "status":
            frame = body.get("providerFrame") or {}
            block_text = " ".join(
                str(block.get("text") or "")
                for block in body.get("blocks") or []
                if isinstance(block, dict) and block.get("type") == "text"
            )
            status_text = str(body.get("text") or body.get("label") or block_text)
            return frame.get("kind") == "reply-boundary" or "orca · reply-boundary" in status_text
        return False

    async def _stable_running_assistant_items(
        self,
        turn: QQTurn,
        page: Dict[str, Any],
        record: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Assistant items of a running turn followed by a real same-turn boundary.

        Orca bumps an item's sequence on every revision, so a boundary with a
        larger sequence proves the message stopped growing. Idle-state fields
        such as a non-empty backgroundTasks dict are never treated as a seal.
        """
        rows = sorted(page.get("items") or [], key=_sequence)
        known_turns = {str(row.get("itemId")) for row in rows if _journal_turn(row)}
        misses: set = set()
        record = record or {}
        stable: List[Dict[str, Any]] = []
        sealed = False
        for row in reversed(rows):
            in_scope = await self._in_turn_scope(turn, row, known_turns, misses) if _scope_id(row) else False
            if _is_assistant_item(row) and in_scope and sealed:
                state = (row.get("body") or {}).get("state")
                if state not in {"running", "streaming"}:
                    stable.append(row)
            if not sealed and self._is_reply_boundary(row, in_scope, turn, record):
                sealed = True
        return list(reversed(stable))

    async def _terminal_scoped_items(self, turn: QQTurn, page: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Every assistant item of a finished turn, paging back only when needed."""
        rows = list(page.get("items") or [])
        # The opener precedes every item of its turn. The lifecycle row does
        # not: Orca re-sequences it when the turn completes.
        stop_ids = {turn.opener_item_id} if turn.opener_item_id else {turn.turn_item_id}
        if page.get("hasOlder") and not stop_ids & {str(row.get("itemId") or "") for row in rows}:
            cursor = (page.get("window") or {}).get("nextCursor")
            if not cursor:
                raise RuntimeError("Orca reports older journal items without a cursor")
            visited_cursors = set()
            while cursor:
                if len(visited_cursors) >= TERMINAL_MAX_PAGES:
                    raise RuntimeError("QQ turn reply spans more journal pages than allowed")
                cursor_key = json.dumps(cursor, sort_keys=True)
                if cursor_key in visited_cursors:
                    raise RuntimeError("Orca repeated a journal cursor")
                visited_cursors.add(cursor_key)
                older = await self._context_journal_page(turn.native_sid, limit=100, before=cursor)
                older_rows = list(older.get("items") or [])
                rows = older_rows + rows
                if stop_ids & {str(row.get("itemId") or "") for row in older_rows}:
                    break
                if not older.get("hasOlder"):
                    break  # Reached the start of the journal: this is all of it.
                # Never treat a partial history as the whole turn.
                if not older_rows:
                    raise RuntimeError("Orca returned an empty page before the turn's start")
                cursor = (older.get("window") or {}).get("nextCursor")
                if not cursor:
                    raise RuntimeError("Orca reports older journal items without a cursor")
        unique: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            if row.get("itemId"):
                unique[str(row["itemId"])] = row  # The newest copy wins.
        known_turns = {item_id for item_id, row in unique.items() if _journal_turn(row)}
        misses: set = set()
        scoped = [
            row
            for row in unique.values()
            if _is_assistant_item(row) and await self._in_turn_scope(turn, row, known_turns, misses)
        ]
        return sorted(scoped, key=_sequence)

    def _passive_budget(self, peer_id: str) -> int:
        """Passive replies still available for the latest inbound QQ message.

        qqbot.py has no public query, so this reads its own bookkeeping
        (QQBot._reply[peer]: seq is reserved before each POST, for every text
        chunk, file and qq-ctl send). Missing or expiring windows count as 0.
        """
        reply = (getattr(self.qq, "_reply", None) or {}).get(peer_id)
        clock = getattr(self.qq, "_clock", time.monotonic)
        try:
            if reply is None or clock() >= reply.expires_at - PASSIVE_EXPIRY_MARGIN_SECONDS:
                return 0
            return max(0, PASSIVE_LIMIT - int(reply.seq))
        except (AttributeError, TypeError, ValueError):
            return 0

    def _segment_cost(self, text: str, item_key: Tuple[str, str]) -> int:
        """QQ messages one segment would use: text chunks plus unsent files."""
        body, files = self._prepare_reply(text)
        sent = self._attachment_delivery.get(item_key) or set()
        return len(list(chunk_text(body))) + len(set(files) - sent)

    async def _deliver_running_segments(
        self,
        turn: QQTurn,
        peer: Dict[str, Any],
        items: List[Dict[str, Any]],
        sent_ids: List[str],
    ) -> None:
        """Send sealed mid-turn segments only while passive quota is left for the final answer."""
        for item in sorted(items, key=_sequence):
            if self._stopping or turn.superseded:
                return
            item_id = str(item.get("itemId") or "")
            if (
                not item_id
                or item_id in turn.handled_ids
                or item_id in ((peer.get("delivered_assistant_item_ids") or {}).get(turn.store_sid) or [])
            ):
                continue
            text = await self._assistant_item_text(turn.native_sid, item)
            if not _is_no_reply(text) and _strip_no_reply_suffix(text):
                cost = self._segment_cost(text, (turn.store_sid, item_id))
                if self._passive_budget(turn.peer_id) < cost + PASSIVE_RESERVE_FOR_FINAL:
                    # Hold this and every later segment; the final pass merges them.
                    if not turn.passive_hold:
                        logger.info("QQ turn %s holds mid-turn segments to keep a passive reply", turn.marker)
                    turn.passive_hold = True
                    return
            if await self._deliver_journal_item(
                turn.peer_id,
                turn.store_sid,
                peer,
                item,
                native_sid=turn.native_sid,
                turn=turn,
                final=False,
                text=text,
            ):
                sent_ids.append(item_id)

    async def _deliver_final_segments(
        self,
        turn: QQTurn,
        peer: Dict[str, Any],
        items: List[Dict[str, Any]],
        sent_ids: List[str],
    ) -> None:
        """Send everything not yet delivered as one reply, chunked by qqbot at MAX_TEXT."""
        pending: List[Tuple[Dict[str, Any], str]] = []
        for item in sorted(items, key=_sequence):
            if self._stopping or turn.superseded:
                return
            item_id = str(item.get("itemId") or "")
            if (
                not item_id
                or item_id in turn.handled_ids
                or item_id in ((peer.get("delivered_assistant_item_ids") or {}).get(turn.store_sid) or [])
            ):
                continue
            text = await self._assistant_item_text(turn.native_sid, item)
            if _is_no_reply(text) or not _strip_no_reply_suffix(text):
                self._mark_handled(peer, turn.store_sid, item_id, turn)
                continue
            pending.append((item, _strip_no_reply_suffix(text)))
        if len(pending) == 1:
            item, text = pending[0]
            if await self._deliver_journal_item(
                turn.peer_id,
                turn.store_sid,
                peer,
                item,
                native_sid=turn.native_sid,
                turn=turn,
                text=text,
            ):
                sent_ids.append(str(item["itemId"]))
            return
        if not pending:
            return
        ids = [str(item["itemId"]) for item, _ in pending]
        # The attachment ledger key names the exact merged set, so a retry of
        # the same set never re-sends a file that already went out.
        merged_key = (turn.store_sid, "merged:" + ",".join(ids))
        # Files an earlier per-item attempt already sent count as sent here too.
        carried = self._attachment_delivery.setdefault(merged_key, set())
        for item_id in ids:
            carried |= self._attachment_delivery.get((turn.store_sid, item_id)) or set()
        if await self._deliver_assistant_reply(
            turn.peer_id,
            "\n\n".join(text for _, text in pending),
            turn=turn,
            item_key=merged_key,
        ):
            for item_id in ids:
                self._attachment_delivery.pop((turn.store_sid, item_id), None)
                self._mark_handled(peer, turn.store_sid, item_id, turn)
            sent_ids.extend(ids)

    async def _deliver_turn_segments(
        self,
        turn: QQTurn,
        page: Dict[str, Any],
        record: Dict[str, Any],
        *,
        final: bool,
        sent_ids: List[str],
    ) -> Optional[Exception]:
        """Bounded backoff for one pass. Returns the last error instead of raising."""
        peer = self.store.peer(turn.peer_id)
        items: Optional[List[Dict[str, Any]]] = None
        last_error: Optional[Exception] = None
        for attempt in range(SEGMENT_SEND_ATTEMPTS):
            try:
                require_current()
                if items is None:
                    items = (
                        await self._terminal_scoped_items(turn, page)
                        if final
                        else await self._stable_running_assistant_items(turn, page, record)
                    )
                require_current()
                if final:
                    await self._deliver_final_segments(turn, peer, items, sent_ids)
                else:
                    await self._deliver_running_segments(turn, peer, items, sent_ids)
                return None
            except bots.VerificationLost:
                raise
            except Exception as exc:
                last_error = exc
                if turn.superseded or self._stopping:
                    return None
                if attempt + 1 < SEGMENT_SEND_ATTEMPTS:
                    await asyncio.sleep(SEGMENT_RETRY_BASE_SECONDS * 2**attempt)
        return last_error

    async def _find_qq_turn(self, turn: QQTurn, page: Dict[str, Any]) -> Dict[str, Any]:
        items = {item["itemId"]: item for item in page.get("items") or []}
        if turn.turn_item_id:
            latest = page.get("latestTurn") or {}
            if (
                turn.turn_item_id not in items
                and latest.get("itemId") == turn.turn_item_id
                and isinstance(latest.get("turn"), dict)
                and latest["turn"]
            ):
                return latest["turn"]
            item = items.get(turn.turn_item_id) or await self._journal_item(
                turn.native_sid, turn.turn_item_id
            )
            if record := _journal_turn(item):
                return record
        records = {item_id: record for item_id, item in items.items() if (record := _journal_turn(item))}
        latest = page.get("latestTurn") or {}
        if latest.get("itemId"):
            # Prefer the host's latest projection, then check other visible turns.
            latest_id = latest["itemId"]
            latest_record = latest.get("turn") or records.get(latest_id) or {}
            records.pop(latest_id, None)
            records[latest_id] = latest_record
        for item_id, record in reversed(list(records.items())):
            opener_id = record.get("userItemId")
            if not opener_id or opener_id == item_id:
                continue
            opener = await self._journal_opener(turn.native_sid, items, opener_id)
            if _qq_marker(_journal_text(opener, "user")) == turn.marker:
                turn.turn_item_id = item_id
                turn.opener_item_id = opener["itemId"]
                return record
        return {}

    async def _pending_record(self, turn, page):
        return await self._find_qq_turn(turn, page)

    async def _interrupt_turn(self, key: bots.Lane, turn: QQTurn) -> None:
        try:
            async with deadline(INTERRUPT_TIMEOUT_SECONDS), bots.interrupting(self, turn):
                while True:
                    require_current()
                    dispatch = turn.dispatch
                    if (
                        turn.cancel_params is None
                        and dispatch is not None
                        and dispatch.done()
                        and not dispatch.cancelled()
                    ):
                        if dispatch.exception() is None and self._send_refused(dispatch.result()):
                            break
                    page = await self._context_journal_page(turn.native_sid, limit=60)
                    require_current()
                    record = await self._find_qq_turn(turn, page)
                    require_current()
                    state = record.get("state")
                    if state == "running" and record.get("turnId") and not turn.stop_accepted:
                        if turn.cancel_params is None:
                            turn.cancel_params = _native_mutation(
                                "agentSession.cancel",
                                turn.native_sid,
                                page.get("fence"),
                                {"turnId": record["turnId"]},
                            )
                    if turn.cancel_params is not None:
                        # Replay an ambiguous Stop even if the turn just ended.
                        # Orca serializes the same operation ID behind the
                        # original and does not apply it a second time.
                        params = turn.cancel_params
                        try:
                            result = await run_orca_native_json("agentSession.cancel", params)
                        except bots.VerificationLost:
                            raise
                        except (RuntimeError, OSError, *TIMEOUT_ERRORS):
                            await asyncio.sleep(INTERRUPT_POLL_SECONDS)
                            continue
                        require_current()
                        value = result.get("value") or {}
                        if result.get("ok") is not True or value.get("turnId") != params["turnId"]:
                            raise RuntimeError("Orca 未确认上一轮的取消操作。")
                        turn.stop_accepted = value.get("cancelled") is True
                        turn.cancel_params = None

                    queued = _is_queued(page, turn.operation_id)
                    if queued:
                        params = _native_mutation(
                            "agentSession.queuedMessageDelete",
                            turn.native_sid,
                            page.get("fence"),
                            {"messageId": turn.operation_id},
                        )
                        result = await run_orca_native_json("agentSession.queuedMessageDelete", params)
                        require_current()
                        value = result.get("value") or {}
                        if (
                            result.get("ok") is True
                            and value.get("messageId") == turn.operation_id
                            and (value.get("deleted") is True or value.get("disposition") == "withdrawn")
                        ):
                            if not record:
                                break
                            queued = False

                    if not queued and turn.cancel_params is None and state in TERMINAL_TURN_STATES:
                        break

                    rejected = any(
                        (
                            row.get("clientMessageId") == turn.operation_id
                            or row.get("queuedMessageId") == turn.operation_id
                        )
                        and row.get("dispatchState") == "rejected"
                        and not row.get("keptAsQueuedMessageId")
                        for row in page.get("submissions") or []
                    )
                    if rejected and not queued and not record:
                        break
                    await asyncio.sleep(INTERRUPT_POLL_SECONDS)
                self._clear_pending_turn(key, turn)
        except bots.VerificationLost:
            raise
        except Exception as exc:
            raise RuntimeError("无法确认上一轮已经停止，未投递这条QQ消息。") from exc

    async def _wait_for_turn_reply(self, turn: QQTurn) -> Tuple[str, List[str]]:
        """Stream sealed segments while running, then the rest once complete.

        Returns the outcome and the IDs of items actually sent to QQ.
        """
        if not turn.peer_id or not turn.store_sid:
            raise RuntimeError("QQ turn has no logical Orca session")
        delivered_ids: List[str] = []
        terminal_failures = 0
        running_failures = 0
        running_retry_at = 0.0
        try:
            async with deadline(TURN_TIMEOUT_SECONDS):
                read_failures = 0
                while True:
                    try:
                        require_current()
                        page = await self._context_journal_page(turn.native_sid, limit=60)
                        require_current()
                        record = await self._find_qq_turn(turn, page)
                        require_current()
                    except bots.VerificationLost:
                        raise
                    except Exception:
                        read_failures += 1
                        if read_failures >= 3:
                            raise
                        await asyncio.sleep(TURN_POLL_SECONDS)
                        continue
                    read_failures = 0
                    if turn.superseded:
                        return "superseded", delivered_ids
                    state = record.get("state")
                    terminal = state in TERMINAL_TURN_STATES
                    if terminal and _is_queued(page, turn.operation_id):
                        # The turn ended but Orca still has a returned draft.
                        # Keep its pending ownership for the next retirement.
                        raise RuntimeError("Orca 已结束本轮，原消息仍在队列中，请在 Orca 查看会话。")
                    success = state == "completed" and record.get("outcome") == "success"
                    running = state == "running" and time.monotonic() >= running_retry_at
                    if turn.turn_item_id and (success or running):
                        error = await self._deliver_turn_segments(
                            turn,
                            page,
                            record,
                            final=success,
                            sent_ids=delivered_ids,
                        )
                        require_current()
                        if turn.superseded:
                            return "superseded", delivered_ids
                        if error is not None and success:
                            terminal_failures += 1
                            logger.warning(
                                "QQ reply delivery failed for turn %s (%s), round %d",
                                turn.marker,
                                type(error).__name__,
                                terminal_failures,
                            )
                            if terminal_failures >= TERMINAL_DELIVERY_ROUNDS:
                                # The turn is finished; nothing is left to retire.
                                self._clear_pending_turn(bots.lane(turn.peer_id, turn.native_sid, turn.bot), turn)
                                raise error
                            await asyncio.sleep(TURN_POLL_SECONDS)
                            continue
                        if error is not None:
                            # Keep watching the running turn; back off further sends.
                            running_failures += 1
                            running_retry_at = time.monotonic() + min(
                                RUNNING_RETRY_MAX_SECONDS,
                                2.0 ** min(running_failures, RETRY_EXPONENT_CAP),
                            )
                            logger.warning(
                                "QQ segment delivery failed for turn %s (%s); still watching",
                                turn.marker,
                                type(error).__name__,
                            )
                        else:
                            running_failures = 0
                    if terminal:
                        return ("success" if success else "failure"), delivered_ids
                    rejected = any(
                        (
                            row.get("clientMessageId") == turn.operation_id
                            or row.get("queuedMessageId") == turn.operation_id
                        )
                        and row.get("dispatchState") == "rejected"
                        for row in page.get("submissions") or []
                    )
                    if rejected:
                        # If Orca saved a returned draft, keep it tracked so
                        # the next input can withdraw it before submitting.
                        raise RuntimeError("Orca 拒绝了本轮消息，请在 Orca 查看会话。")
                    await asyncio.sleep(TURN_POLL_SECONDS)
        except TIMEOUT_ERRORS as exc:
            raise TimeoutError(
                f"等待 Bot 回复超时（>{int(TURN_TIMEOUT_SECONDS)}s），请发送 /status 查看会话状态。"
            ) from exc

    # --- Background Watcher ---

    def _ignore_async_turn(self, key: Tuple[str, str]) -> None:
        if len(self._async_ignored_turns) >= ASYNC_IGNORED_TURN_LIMIT:
            self._async_ignored_turns.clear()
        self._async_ignored_turns.add(key)

    async def _read_async_replies(
        self,
        native_sid: str,
        *,
        page: Dict[str, Any],
        delivered_ids: Optional[set] = None,
    ) -> List[Tuple[str, List[Dict[str, Any]]]]:
        """Undelivered assistant items of finished wakeup turns, oldest turn first.

        A turn qualifies when it completed successfully, was opened by an
        external agent wakeup or is a self-opened synthetic turn, and is not a
        [qq-turn:...] turn (the foreground owns those, including leftovers of
        an interrupted one).
        """
        if page.get("actionablePromptIds"):
            return []
        delivered_ids = delivered_ids or set()
        rows = list(page.get("items") or [])
        items = {str(row["itemId"]): row for row in rows if row.get("itemId")}
        records = {item_id: record for item_id, row in items.items() if (record := _journal_turn(row))}
        latest = page.get("latestTurn") or {}
        if latest.get("itemId"):
            records[str(latest["itemId"])] = latest.get("turn") or records.get(str(latest["itemId"])) or {}

        # Group only undelivered items, so a fully delivered turn costs no lookups.
        cache = self._async_scope_cache.setdefault(native_sid, {})
        if len(cache) > ASYNC_IGNORED_TURN_LIMIT:
            cache.clear()
        misses: set = set()
        pending: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            item_id = str(row.get("itemId") or "")
            if not item_id or item_id in delivered_ids or not _is_assistant_item(row):
                continue
            scope = _scope_id(row)
            if (native_sid, scope) in self._async_ignored_turns:
                continue
            canonical = (
                scope if scope in records else await self._canonical_scope(native_sid, scope, cache, misses)
            )
            if canonical in records and (native_sid, canonical) not in self._async_ignored_turns:
                pending.setdefault(canonical, []).append(row)

        max_sequence = max((_sequence(row) for row in rows), default=0)

        def order(turn_item_id: str) -> int:
            if turn_item_id in items and _sequence(items[turn_item_id]):
                return _sequence(items[turn_item_id])
            # latestTurn may have slid out of the window without a sequence.
            return min(
                (_sequence(row) for row in pending[turn_item_id] if _sequence(row)), default=max_sequence + 1
            )

        results = []
        for turn_item_id in sorted(pending, key=order):
            record = records[turn_item_id]
            state = record.get("state")
            if state != "completed" or record.get("outcome") not in {None, "success"}:
                if state in TERMINAL_TURN_STATES:
                    self._ignore_async_turn((native_sid, turn_item_id))
                continue
            opener_id = str(record.get("userItemId") or "")
            if not opener_id:
                self._ignore_async_turn((native_sid, turn_item_id))
                continue
            if opener_id != turn_item_id:
                opener = await self._journal_opener(native_sid, items, opener_id)
                if not opener:
                    continue
                if _qq_marker(_journal_text(opener, "user")) or not _is_external_wakeup(opener):
                    self._ignore_async_turn((native_sid, turn_item_id))
                    continue
            results.append((turn_item_id, sorted(pending[turn_item_id], key=_sequence)))
        return results

    def _watcher_lane_current(self, peer_id: str, pdata: Dict[str, Any], model: str, sid: str) -> bool:
        return not (
            self._stopping
            or pdata.get("model_paused")
            or pdata.get("model_retry")
            or self._debounce_batches.get(peer_id)
            or self._switching[peer_id]
            or sid in self._active_turns
            or self.store.get_active_spec(peer_id).key != model
            or (pdata.get("sessions") or {}).get(model) != sid
        )

    def _settled_async_ids(self, pdata: Dict[str, Any], store_sid: str) -> set:
        return set((pdata.get("delivered_assistant_item_ids") or {}).get(store_sid) or []) | set(
            (pdata.get("abandoned_assistant_item_ids") or {}).get(store_sid) or []
        )

    def _defer_async_item(self, pdata: Dict[str, Any], store_sid: str, item_id: str) -> bool:
        """Back off a failed async item. True when it was given up for good."""
        key = (store_sid, item_id)
        failures = self._async_retry.get(key, (0, 0.0))[0] + 1
        if failures >= ASYNC_MAX_ATTEMPTS:
            self._async_retry.pop(key, None)
            abandoned = pdata.setdefault("abandoned_assistant_item_ids", {}).setdefault(store_sid, [])
            if item_id not in abandoned:
                abandoned.append(item_id)
                del abandoned[:-ABANDONED_ASSISTANT_ITEM_LIMIT]
                self.store.save()
            logger.error("QQ async reply item gave up after %d attempts; later replies continue", failures)
            return True
        delay = min(
            ASYNC_RETRY_MAX_SECONDS, WATCHER_POLL_SECONDS * 2 ** min(failures - 1, RETRY_EXPONENT_CAP)
        )
        if key not in self._async_retry and len(self._async_retry) >= ATTACHMENT_CACHE_LIMIT:
            self._async_retry.pop(next(iter(self._async_retry)))
        self._async_retry[key] = (failures, time.monotonic() + delay)
        return False

    async def _deliver_async_turn(
        self,
        peer_id: str,
        pdata: Dict[str, Any],
        store_sid: str,
        native_sid: str,
        items: List[Dict[str, Any]],
    ) -> List[str]:
        """Deliver one wakeup turn item by item; one bad item never stops the others."""
        sent: List[str] = []
        for row in sorted(items, key=_sequence):
            item_id = str(row.get("itemId") or "")
            if not item_id or item_id in self._settled_async_ids(pdata, store_sid):
                continue
            if time.monotonic() < self._async_retry.get((store_sid, item_id), (0, 0.0))[1]:
                break  # Keep this turn's order; later turns still go out.
            try:
                await self._deliver_items(
                    peer_id, store_sid, pdata, [row], native_sid=native_sid, sent_ids=sent
                )
            except bots.VerificationLost:
                raise
            except Exception as exc:
                logger.warning(
                    "QQ async delivery failed for %s (%s); will retry", safe_id(peer_id), type(exc).__name__
                )
                if not self._defer_async_item(pdata, store_sid, item_id):
                    break
                continue
            if item_id not in self._settled_async_ids(pdata, store_sid):
                break  # The lane changed mid-delivery; retry on a later poll.
        return sent

    async def _check_watcher_peer(self, peer_id: str, pdata: dict) -> None:
        if not self.qq.allowed(peer_id) or not isinstance(pdata, dict):
            return
        async with self.bots.watching(peer_id) as target:
            if target is None:
                return
            pdata, model, sid, native_sid = target
            # One history read per poll; everything below reuses this page.
            page = await self._context_journal_page(native_sid, limit=100)
            if not self._watcher_lane_current(peer_id, pdata, model, sid):
                return
            if await self._ensure_delivery_baseline(
                pdata,
                sid,
                native_sid,
                page.get("items") or [],
                latest=page.get("latestTurn"),
            ):
                self.store.save()
            replies = await self._read_async_replies(
                native_sid,
                page=page,
                delivered_ids=self._settled_async_ids(pdata, sid),
            )
            sent_any = False
            for _, items in replies:
                if not self._watcher_lane_current(peer_id, pdata, model, sid):
                    return
                try:
                    sent = await self._deliver_async_turn(peer_id, pdata, sid, native_sid, items)
                except bots.VerificationLost:
                    raise
                except Exception as exc:  # Defensive: one turn never blocks the next.
                    logger.warning(
                        "QQ async turn delivery failed for %s (%s)", safe_id(peer_id), type(exc).__name__
                    )
                    continue
                sent_any = sent_any or bool(sent)
                if sent:
                    logger.info("Delivered %d async QQ segments to %s", len(sent), safe_id(peer_id))
            latest_id = str((page.get("latestTurn") or {}).get("itemId") or "")
            cursor = {"native_sid": native_sid, "item_id": latest_id}
            if sent_any and pdata.setdefault("watcher_seen", {}).get(sid) != cursor:
                pdata["watcher_seen"][sid] = cursor
                self.store.save()

    async def _async_session_watcher(self) -> None:
        while self._running:
            await asyncio.sleep(WATCHER_POLL_SECONDS)
            for peer_id, pdata in list(self.store.data["peers"].items()):
                try:
                    await self._check_watcher_peer(peer_id, pdata)
                except (bots.ModelUnavailable, bots.ModelConflict, bots.VerificationLost):
                    continue  # The shared verifier logs fixed, rate-limited reasons.
                except Exception as exc:
                    logger.warning("QQ watcher failed for %s (%s)", safe_id(peer_id), type(exc).__name__)

    # --- Local control socket ---

    def _handle_ipc_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._stopping or len(self._ipc_clients) >= 16:
            writer.close()
            return
        task = asyncio.create_task(self._serve_ipc(reader, writer), name="qq-ipc")
        self._ipc_clients.add(task)
        task.add_done_callback(self._ipc_clients.discard)

    async def _serve_ipc(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                raw = await asyncio.wait_for(reader.readline(), timeout=10.0)
                req = json.loads(raw) if raw else None
                ipc.authenticate(req, self._ipc_token)
                response = await self._dispatch_ipc(req.get("action"), req)
            except (UnicodeError, ValueError, RecursionError, *TIMEOUT_ERRORS):
                response = {"ok": False, "error": "Invalid or timed-out IPC request"}
            except QQError as error:
                response = {"ok": False, "error": str(error)}
            except Exception as error:
                logger.warning("QQ IPC request failed (%s)", type(error).__name__)
                response = {"ok": False, "error": "QQ bridge request failed"}
            writer.write((json.dumps(response, ensure_ascii=False) + "\n").encode("utf-8"))
            await asyncio.wait_for(writer.drain(), timeout=5)
        except (OSError, *TIMEOUT_ERRORS):
            pass
        finally:
            writer.close()
            with contextlib.suppress(OSError, *TIMEOUT_ERRORS):
                await asyncio.wait_for(writer.wait_closed(), timeout=2)

    async def _dispatch_ipc(self, action: str, req: dict) -> dict:
        peer_id = req.get("to") or self.qq.home_peer
        if action == "status" and not peer_id and self.qq._binding:
            return {
                "ok": True,
                "waiting_for_first_dm": True,
                "gateway_connected": self.qq.connected,
                "app_id": self.account_id,
            }
        if self._stopping or not self.qq.allowed(peer_id):
            return {"ok": False, "error": "Destination is not on the QQ allowlist"}
        try:
            async with self.bots.control(
                peer_id, verify_chat=action in {"status", "clear", "compact"}, manual=action == "send"
            ):
                return await self._dispatch_active_ipc(peer_id, action, req)
        except bots.RouteError as error:
            return {"ok": False, "error": str(error)}

    async def _dispatch_active_ipc(self, peer_id, action, req):
        if action in ("compact", "clear"):
            instructions = req.get("instructions", "")
            if not isinstance(instructions, str) or len(instructions) > 4096:
                return {"ok": False, "error": "Invalid compact instructions"}
            return await self._run_context_command(peer_id, action, instructions)
        if action == "status":
            return await self._status_for(peer_id)
        if action == "switch_model":
            raw = req.get("model")
            spec = resolve(raw, self.bots.models(peer_id).lookup) if isinstance(raw, str) else None
            if not spec:
                return {"ok": False, "error": "Unknown model. Run qq-ctl model for choices"}
            sid, spec, created = await self._switch_model(peer_id, spec, force_new=req.get("force_new") is True)
            return {
                "ok": True,
                "active_model": spec.key,
                "label": spec.label,
                "session_id": sid,
                "created": created,
            }
        if action == "send":
            text = req.get("text", "")
            files = req.get("files", [])
            if (
                not isinstance(text, str)
                or not isinstance(files, list)
                or len(files) > 8
                or not all(isinstance(path, str) for path in files)
                or not (text.strip() or files)
            ):
                return {"ok": False, "error": "Specify text or up to eight local files"}
            return await self._send_manual(peer_id, text, files)
        return {"ok": False, "error": "Unknown QQ bridge action"}

    async def _send_manual(self, peer_id: str, text: str, files: list[str]) -> dict:
        # Manual attachments come exclusively from --file, never from message text.
        text = plain_text(text)
        ids = []
        errors = []
        delivery_lock = self._delivery_locks.setdefault(peer_id, asyncio.Lock())
        async with delivery_lock:
            key = self._delivery_key(peer_id, "text", text)
            if text.strip() and not self._already_delivered_by(key, "automatic"):
                try:
                    ids.extend(await self.qq.send_text(peer_id, text))
                    self._remember_delivery(key, "manual")
                except QQError as error:
                    errors.append(str(error))
            for path in dict.fromkeys(files):
                key = self._delivery_key(peer_id, "file", path)
                if self._already_delivered_by(key, "automatic"):
                    continue
                try:
                    ids.append(await self.qq.send_file(peer_id, path))
                    self._remember_delivery(key, "manual")
                except QQError as error:
                    errors.append(str(error))
        return {"ok": not errors, "message_ids": ids, "errors": errors}


async def _ipc_call(payload, timeout=60.0):
    return await ipc.call(SOCKET_PATH, payload, timeout)


async def _run_daemon() -> int:
    os.umask(0o077)
    bridge = OrcaQQBridge(SETTINGS)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    await bridge.start()
    cleanup = asyncio.create_task(maintenance.maintain(CACHE_DIR, SETTINGS.get("cache_days", 7)))
    try:
        await stop.wait()
    finally:
        cleanup.cancel()
        await asyncio.gather(cleanup, return_exceptions=True)
        await bridge.stop()
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Orca Bot QQ bridge")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="Run the QQ bridge daemon")
    run.add_argument("--verbose", action="store_true")
    actions = {
        name: sub.add_parser(name, help=help_text)
        for name, help_text in (
            ("status", "Show gateway and conversation status"),
            ("send", "Send text or local files"),
            ("compact", "Compact the current conversation"),
            ("clear", "Clear the current conversation"),
            ("model", "List or switch models"),
        )
    }
    for action in actions.values():
        action.add_argument("--to", default="", help="Allowlisted QQ OpenID, defaults to home peer")
    send = actions["send"]
    text_source = send.add_mutually_exclusive_group()
    text_source.add_argument("--text", default="")
    text_source.add_argument("--text-file", type=Path)
    send.add_argument("--file", action="append", default=[], help="Local file path (repeatable)")
    actions["compact"].add_argument("instructions", nargs="*")
    actions["model"].add_argument("name", nargs="?")
    actions["model"].add_argument("--new", action="store_true")
    logs = sub.add_parser("logs", help="Show daemon logs")
    logs.add_argument("--error", action="store_true")
    logs.add_argument("--follow", "-f", action="store_true")
    logs.add_argument("--lines", "-n", type=int, default=100)
    args = parser.parse_args(argv)

    try:
        if args.command == "run":
            return asyncio.run(_run_daemon())
        if args.command == "logs":
            if not 1 <= args.lines <= 10000:
                parser.error("--lines must be between 1 and 10000")
            file = LOGS_DIR / ("bridge.error.log" if args.error else "bridge.log")
            if not file.is_file():
                raise RuntimeError("QQ bridge log is not available")
            return maintenance.tail(file, args.lines, args.follow)
        payload = {"action": args.command, "to": args.to}
        timeout = 60
        if args.command == "model":
            if not args.name:
                if args.new or args.to:
                    parser.error("model --new/--to requires a model name")
                print("Static presets for the installation Bot. Use /model in the DM for the active Bot.")
                for spec in MODEL_PRESETS:
                    print(f"{spec.key:16s} {spec.label} ({spec.agent}:{spec.model}:{spec.effort or '-'})")
                return 0
            payload.update(action="switch_model", model=args.name, force_new=args.new)
        if args.command == "compact":
            payload["instructions"] = " ".join(args.instructions)
        if args.command in {"compact", "clear"}:
            timeout = CONTEXT_COMMAND_TIMEOUT_SECONDS + 60
        if args.command == "send":
            text = args.text
            if args.text_file:
                text = read_attachment(
                    STATE_DIR, str(args.text_file.expanduser().absolute()), IPC_LIMIT
                ).decode()
            if not text.strip() and not args.file:
                parser.error("send requires --text, --text-file or --file")
            files = [str(Path(os.getcwd()) / Path(path).expanduser()) for path in args.file]
            payload.update(text=text, files=files)
            timeout = 240
        response = asyncio.run(_ipc_call(payload, timeout=timeout))
        print(json.dumps(response, ensure_ascii=False, indent=2))
        return 0 if response.get("ok") else 1
    except (RuntimeError, ValueError, OSError, *TIMEOUT_ERRORS, UnicodeError) as error:
        message = str(error) if type(error) is RuntimeError else type(error).__name__
        if args.command == "run" or sys.stderr is None:
            logger.error("QQ bridge: %s: %s", type(error).__name__, error)
        if sys.stderr is not None:
            print(f"QQ bridge: {message}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
