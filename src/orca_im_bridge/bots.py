"""Local Bot discovery, phone selection and task-local Orca routing."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import time
import unicodedata
from collections import Counter
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, replace
from pathlib import Path

from .config import ModelSpec, effort_id, id_token, model_id, model_map, resolve
from .delivery import deliver_menu, guarded, require_current
from .discovery import local_host
from .mobile import MENU_TTL, IdentityCheck, IdentityMismatch, ModelMenu, verify_model
from .orca import ORCA_MISSING_AGENT_CODES, NotSubmitted, _orca_error_code

UNAVAILABLE = "无法确认本机 Bot，请发 /bot 刷新后重试。"
PENDING = "上一轮尚未确认结束，本条消息未发送。请稍后重试，或用 /new 另开会话后再切换。"
UNSENT = "本条消息和附件未发送。请先发 /status 核对当前会话，确认后再重发。"
UNCONFIRMED = "本轮投递结果未确认，已保留跟踪。请先在 Orca 核对，避免重复发送。"
RESTORE = "原 Bot 暂不可用或无法核实归属。请先在 Orca 恢复原 Bot，核对工作区后发 /bot 重试。"
PAUSED = "模型会话无法核实，已暂停转发，消息未发送。请发 /model 核对后重新选择，或发 /new 序号 新建。"
MODEL_REFUSED = "目标会话的模型无法核实，已保留原选择，消息未发送。请发 /model 核对后用 /new 序号 新建。"
DRIFT = "提示：这个会话在电脑上已换成 {live}，消息照常转发。要换回请发 /model。"
RETRY = "暂时无法核实模型会话，消息未发送。将自动复查，请稍后发 /status 确认后重发，或发 /model 核对。"
logger = logging.getLogger("orca.im.verification")
BUSY = "还有消息或指令正在处理，请等回复完成后再切换 Bot。"
SWITCHING = "正在切换 Bot，这条消息未发送，请确认当前 Bot 后重发。"


class RouteError(RuntimeError):
    """Only safe, fixed messages may reach the phone or IPC client."""


class VerificationLost(RouteError):
    """A submitted operation can no longer be observed or mutated safely."""

    def __init__(self):
        super().__init__("会话核验状态已变化，上一轮仍待确认，请先发 /status 核对。")


class ModelConflict(RouteError):
    """A confirmed mismatch, or an existing hard stop."""

    def __init__(self, message, stage="identity"):
        super().__init__(message)
        self.stage = stage


class ModelUnavailable(RouteError):
    """Only fixed categories, never payloads or remote exception strings."""

    def __init__(self, stage, error=None, pane=None):
        super().__init__(RETRY)
        self.stage, self.pane = stage, pane
        if isinstance(error, (TimeoutError, asyncio.TimeoutError)) or isinstance(
            getattr(error, "__cause__", None), (TimeoutError, asyncio.TimeoutError)
        ):
            self.reason = "timeout"
        elif isinstance(error, (ValueError, LookupError, TypeError, AttributeError)):
            self.reason = "incomplete"
        else:
            self.reason = "unavailable"


# The owner may switch a chat's agent, model or effort on the desktop. That is
# their choice, not a crossed wire: keep forwarding and tell them once. Only a
# different Bot, workspace, host, chat or pane holds messages back.
DRIFT_FIELDS = frozenset({"agent", "model", "effort", "alias", "menu"})


def drifted(exc):
    return isinstance(exc, IdentityMismatch) and bool(exc.args) and exc.args[0] in DRIFT_FIELDS


@dataclass(frozen=True)
class Bot:
    id: str
    name: str
    agent: str
    worktree: str
    home: Path


# A send/interrupt task inherits its own immutable target, never a process-wide
# "current bot". In particular, native RPCs must also run from the right home.
current: ContextVar[Bot | None] = ContextVar("im_bot", default=None)


Lane = tuple[str, str] | tuple[str, str, str, str]


def lane(peer, native_sid, bot):
    # Embedded, single-Bot controllers retain the legacy two-part key.
    if bot is None:
        return peer, native_sid
    return peer, native_sid, bot.id, bot.worktree


def home(default):
    bot = current.get()
    return bot.home if bot else default


def name(default):
    bot = current.get()
    return display_name(bot.name if bot else default)


def worktree(default):
    bot = current.get()
    return bot.worktree if bot else default


def _key(text):
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


def _local(row):
    return (
        local_host(row)
        and not any(row.get(k) for k in ("unavailable", "disabled", "archived", "isArchived"))
        and all(
            row.get(k, True) is True
            for k in (
                "available",
                "enabled",
                "canUse",
                "accessible",
                "canChat",
                "isLocal",
                "reachable",
                "allowed",
            )
        )
    )


def _valid_name(value):
    # Preserve legal names (including ZWJ and wide spaces) for identity.
    return (
        0 < len(value) <= 96
        and bool(value.strip())
        and not any(unicodedata.category(c) in {"Cc", "Cs", "Zl", "Zp"} for c in value)
    )


def display_name(value):
    # Escape the current marker, invisible controls and the escape character
    # itself. A literal "\u2190" must look different from an arrow.
    return "".join(c if c.isprintable() and c not in "\\←" else f"\\u{ord(c):04X}" for c in value)


def _name_matches(bot, label):
    return label.casefold() in {bot.name.casefold(), display_name(bot.name).casefold()}


def _counts(rows, field):
    return Counter(row.get(field) for row in rows)


@dataclass(frozen=True)
class Catalog:
    choices: tuple[Bot, ...]
    # Keep even unavailable names as ambiguity guards, never as menu entries.
    names: frozenset[str]
    ambiguous: frozenset[str]

    @staticmethod
    def check_home(expected, rows, trees):
        """Check positive local ownership evidence before filtering choices.

        An unavailable, renamed or absent Bot is not by itself a transfer.
        An explicit owner or an unambiguous name-to-ID mapping can prove one.
        """
        identity, worktree, name = expected
        by_name = {}
        for row in rows:
            if isinstance(row, dict) and local_host(row) and isinstance(row.get("name"), str):
                by_name.setdefault(row["name"], []).append(row.get("id"))

        def unique(label):
            ids = by_name.get(label, []) if isinstance(label, str) else []
            return ids[0] if len(ids) == 1 else None

        identity = identity or unique(name)
        # Another candidate can contradict its own name/ID mapping. That
        # cannot prove a move when the original home is still accounted for.
        original_present = any(
            isinstance(t, dict) and local_host(t) and t.get("worktreeId") == worktree
            and t.get("botHome") is True and identity in (t.get("botId"), unique(t.get("bot")))
            for t in trees
        )
        for tree in trees:
            if not isinstance(tree, dict) or not local_host(tree):
                continue
            wid, label = tree.get("worktreeId"), tree.get("bot")
            if not isinstance(wid, str) or not re.fullmatch(r"[\w][\w:.-]*", wid):
                continue
            if (wid == worktree and not identity and name and isinstance(label, str)
                    and label.strip() and label != name):
                raise IdentityMismatch("bot")
            owners = tree.get("botId"), unique(label)
            if wid != worktree and original_present and all(owners) and owners[0] != owners[1]:
                continue
            for owner in owners:
                if not identity or not isinstance(owner, str) or not re.fullmatch(r"[\w][\w.-]{0,199}", owner):
                    continue
                if wid == worktree and owner != identity:
                    raise IdentityMismatch("botId")
                if owner == identity and wid != worktree and tree.get("botHome") is True and _local(tree):
                    raise IdentityMismatch("worktreeId")

    @classmethod
    async def read(cls, cli, *, expected=None):
        async def fetch(*args):
            resp = await cli(*args, "--environment", "local", timeout=8)
            data = resp["result"]
            if resp.get("ok") is not True:
                raise ValueError(UNAVAILABLE)
            return data

        listing, workspaces = await asyncio.gather(
            fetch("bot", "list"), fetch("worktree", "ps", "--limit", "500"), return_exceptions=True
        )
        rows = listing.get("bots") if isinstance(listing, dict) else None
        trees = workspaces.get("worktrees") if isinstance(workspaces, dict) else None
        if expected and isinstance(trees, list):
            cls.check_home(expected, rows if isinstance(rows, list) else [], trees)
        for result in (listing, workspaces):
            if isinstance(result, BaseException):
                raise result
        if (not isinstance(rows, list) or not isinstance(trees, list)
                or listing.get("truncated") or workspaces.get("truncated")):
            raise TypeError(UNAVAILABLE)
        rows = [r for r in rows if local_host(r)]
        trees = [t for t in trees if local_host(t)]
        names = Counter(row["name"].casefold() for row in rows)
        ids = _counts(rows, "id")
        homes = [t for t in trees if t.get("botHome") is True and _local(t)]
        by_name = _counts(homes, "bot")
        by_id = _counts(trees, "worktreeId")
        paths = Counter(Path(t["path"]) for t in homes)
        choices = []
        for row in rows:
            label, identity, agent = row["name"], row.get("id"), row.get("agent")
            if (
                not _local(row)
                or row.get("paused", False) is not False
                or not _valid_name(label)
                or names[label.casefold()] != 1
                or ids[identity] != 1
                or not isinstance(identity, str)
                or not re.fullmatch(r"[\w][\w.-]{0,199}", identity)
                or not isinstance(agent, str)
                or not re.fullmatch(r"[\w][\w.-]*", agent)
                or by_name[label] != 1
            ):
                continue
            tree = next(t for t in homes if t["bot"] == label)
            path, wid = Path(tree["path"]), tree.get("worktreeId")
            if (
                not path.is_absolute()
                or not path.is_dir()
                or paths[path] != 1
                or tree.get("botId", identity) != identity
                or not isinstance(wid, str)
                or not re.fullmatch(r"[\w][\w:.-]*", wid)
                or by_id[wid] != 1
            ):
                continue
            choices.append(Bot(identity, label, agent, wid, path))
        # Count each local Bot once per spelling, including paused or otherwise
        # unavailable Bots. A literal escape may be another Bot's display name.
        spellings = Counter(
            label for row in rows for label in {row["name"].casefold(), display_name(row["name"]).casefold()}
        )
        return cls(
            tuple(sorted(choices, key=lambda b: (_key(b.name), b.name))),
            frozenset(_key(label) for label in spellings),
            frozenset(label for label, count in spellings.items() if count > 1),
        )

    def render(self, active):
        lines = ["本机 Bot"]
        for index, bot in enumerate(self.choices, 1):
            lines.append(f"{index}. {display_name(bot.name)}" + (" ← 当前" if bot == active else ""))
        if not active:
            lines.append("当前 Bot 暂不可用")
        if self.choices:
            lines += [
                "",
                "发 /b 序号 或 /bot 名称，可接问题（序号 10 分钟有效）",
                '例如 /b 2 总结一下，含空格用 /bot "工作 助手"',
            ]
        else:
            lines.append("未找到可用的本机 Bot，请在 Orca 检查。")
        return "\n".join(lines)

    def select(self, text, shown):
        first, *rest = text.split(None, 1)
        if first.isdecimal():
            if not shown or time.monotonic() - shown[0] >= MENU_TTL:
                raise ValueError("请先发 /bot 查看列表，序号 10 分钟内有效。")
            index = int(first) if len(first) <= 3 else 0
            choices = shown[1].choices
            if not 1 <= index <= len(choices):
                raise ValueError("序号超出范围，请发 /bot 查看列表。")
            bot = choices[index - 1]
            if bot not in self.choices:
                raise ValueError("Bot 列表已变化，请重新发 /bot 确认。")
            return bot, rest[0] if rest else ""

        invalid = 'Bot 名称不明确或不可用，请发 /bot 看序号，或用 /bot "完整名称"。'
        if text[0] in "\"'“":
            end = "”" if text[0] == "“" else text[0]
            label, closed, tail = text[1:].partition(end)
            if not closed or (tail and not tail[0].isspace()):
                raise ValueError(invalid)
        else:
            # Match complete words only. A paused "Dev Ops" must never become
            # a prompt beginning "Ops" for a different Bot called "Dev".
            names = self.names | (shown[1].names if shown else frozenset())
            candidates = [
                (text[:i], text[i:])
                for i in range(1, min(96, len(text)) + 1)
                if not text[i - 1].isspace()
                and (i == len(text) or text[i].isspace())
                and _key(text[:i]) in names
            ]
            if len(candidates) != 1:
                raise ValueError(invalid)
            label, tail = candidates[0]
        if label.casefold() in self.ambiguous or (shown and label.casefold() in shown[1].ambiguous):
            raise ValueError("名称与其他本机 Bot 的显示名重合，请发 /bot 查看列表后按序号选择。")
        matches = [b for b in self.choices if _name_matches(b, label)]
        if len(matches) != 1:
            raise ValueError(invalid)
        bot = matches[0]
        if shown and any(_name_matches(b, label) and b != bot for b in shown[1].choices):
            raise ValueError("Bot 身份已变化，请重新发 /bot 确认。")
        return bot, tail.strip()


class BotSessions:
    """Keep the original peer record intact. Other Bots have independent records
    under their stable Orca IDs in the same atomic channel state file.
    """

    def __init__(self, path, raw, config):
        self.path, self.config = path, config
        if (raw is not None and not isinstance(raw, dict)) or (raw is None and path.exists()):
            raise ValueError("Invalid bridge session state")
        self.data = raw if raw is not None else {}
        self.data.setdefault("peers", {})
        self.routes = self.data.get("bot_routes", {})
        if not isinstance(self.routes, dict):
            raise TypeError("Invalid Bot routes")
        for route in self.routes.values():
            if not route["active"] or (
                route["active"] != route["original"] and route["active"] not in route["others"]
            ):
                raise ValueError("Invalid active Bot")

    def original(self, peer):
        return peer not in self.routes or self.routes[peer]["active"] == self.routes[peer]["original"]

    def expected_home(self, peer):
        route = self.routes.get(peer)
        if not self.original(peer):
            identity = route["active"]
            return identity, route["others"][identity]["worktree"], None
        identity = route["original"] if route else self.config.get("bot_id")
        if not identity:
            state = self.peer(peer)
            key = self.get_active_spec(peer).key
            identity = state.get("model_bindings", {}).get(key, {}).get("bot_id") or (
                state.get("model_retry") or {}
            ).get("bot_id")
        return identity, self.config["worktree_id"], self.config["bot_name"]

    def active(self, peer, catalog):
        route = self.routes.get(peer)
        if self.original(peer):
            wid = self.config["worktree_id"]
            identity = route["original"] if route else self.config.get("bot_id")
            return next(
                (
                    b
                    for b in catalog.choices
                    if b.worktree == wid
                    and b.home == Path(self.config["bot_home"])
                    and (b.id == identity if identity else b.name == self.config["bot_name"])
                ),
                None,
            )
        identity = route["active"]
        wid = route["others"][identity]["worktree"]
        return next((b for b in catalog.choices if b.id == identity and b.worktree == wid), None)

    def settings(self, peer):
        if self.original(peer):
            return self.config
        route = self.routes[peer]
        record = route["others"][route["active"]]
        return dict(
            self.config,
            default_model="default",
            default_agent=record["agent"],
            worktree_id=record["worktree"],
        )

    def peer(self, peer_id):
        if self.original(peer_id):
            states = self.data["peers"]
            if peer_id not in states:
                states[peer_id] = self.blank()
                self.save()
            state = states[peer_id]
        else:
            route = self.routes[peer_id]
            state = route["others"][route["active"]]["state"]
        for k, v in self.blank(original=self.original(peer_id)).items():
            state.setdefault(k, v)
        return state

    def blank(self, *, original=True):
        default = "default"
        if original:
            default = resolve(
                self.config.get("default_model", "default"), model_map(self.config, stored=True)[1]
            ).key
        return dict(
            active_model=default,
            custom_specs={},
            sessions={},
            pending_handoff_from=None,
            **{key: {} for key in self.cursor_fields},
        )

    def spec(self, state, cfg):
        lookup = model_map(cfg, stored=True)[1]
        key = state.get("active_model") or cfg.get("default_model", "default")
        spec = resolve(key, lookup)
        if spec:
            return spec
        custom = state["custom_specs"].get(key)
        if custom:
            return ModelSpec(
                key, custom["agent"], custom["model"], custom.get("effort"), custom.get("label", key)
            )
        return resolve(cfg.get("default_model", "default"), lookup)

    def launch_spec(self, spec):
        bot = current.get()
        if spec.key == "default" and bot and bot.worktree != self.config["worktree_id"]:
            return replace(spec, agent=bot.agent)
        return spec

    def record_default(self, peer, spec):
        if spec.key == "default" and not self.original(peer):
            route = self.routes[peer]
            route["others"][route["active"]]["agent"] = spec.agent

    def get_active_spec(self, peer_id):
        return self.spec(self.peer(peer_id), self.settings(peer_id))

    def set_active_spec(self, peer_id, spec):
        state = self.peer(peer_id)
        state["active_model"] = spec.key
        if spec.key.lower() not in model_map(self.settings(peer_id), stored=True)[1]:
            state["custom_specs"][spec.key] = {
                "agent": spec.agent,
                "model": spec.model,
                "effort": spec.effort,
                "label": spec.label,
            }
        self.save()

    @staticmethod
    def bind(state, key, sid):
        # /new explicitly detaches the old chat. Never cancel its remote work.
        previous = state["sessions"].get(key)
        state["sessions"][key] = sid
        if previous and previous not in state["sessions"].values():
            state.get("pending_operations", {}).pop(previous, None)

    @staticmethod
    def receipt(turn):
        return {
            "bot_id": turn.bot.id,
            "worktree": turn.bot.worktree,
            "native_sid": turn.native_sid,
            "operation_id": turn.operation_id,
            "marker": turn.marker,
        }

    @staticmethod
    def resume_options(row):
        return {}

    def journal_send(self, turn):
        # Write before spawning the RPC. A lost receipt or process exit leaves
        # only opaque identifiers, never the question or attachment paths.
        if turn.bot is None:
            return
        state = self.peer(turn.peer_id)
        records = state.setdefault("pending_operations", {})
        if turn.store_sid in records:
            raise RouteError(PENDING)
        records[turn.store_sid] = self.receipt(turn)
        try:
            self.save()
        except BaseException:
            del records[turn.store_sid]
            raise

    def forget_send(self, turn):
        if turn.bot is None:
            return
        self.forget_receipt(turn.peer_id, turn.store_sid, self.receipt(turn))

    def forget_receipt(self, peer, sid, expected):
        # The route may have changed while a queued child was waiting to
        # start. Address the original Bot, never the newly active selection.
        route = self.routes.get(peer)
        identity = expected["bot_id"]
        if not route or route["original"] == identity:
            state = self.data["peers"].get(peer, {})
        else:
            state = route["others"].get(identity, {}).get("state", {})
        records = state.get("pending_operations", {})
        item = records.get(sid)
        if item != expected:
            raise VerificationLost()
        del records[sid]
        try:
            self.save()
        except BaseException:
            records[sid] = item
            raise

    def stage(self, peer, target, catalog):
        """Prepare a detached record. No observable change during Orca calls."""

        if peer in self.routes:
            route = deepcopy(self.routes[peer])
        else:
            original = self.active(peer, catalog)
            route = {"original": original.id if original else self.config.get("bot_id"), "others": {}}
        route["active"] = target.id
        if target.worktree == self.config["worktree_id"] or target.id == route["original"]:
            if (
                target.worktree != self.config["worktree_id"]
                or target.home != Path(self.config["bot_home"])
                or (route["original"] and target.id != route["original"])
                or (not route["original"] and target.name != self.config["bot_name"])
            ):
                raise ValueError(UNAVAILABLE)
            route["original"] = target.id
            state = deepcopy(self.data["peers"].get(peer, self.blank()))
            cfg = self.config
        else:
            record = route["others"].setdefault(
                target.id,
                {"worktree": target.worktree, "agent": target.agent, "state": self.blank(original=False)},
            )
            if record["worktree"] != target.worktree:
                raise ValueError(UNAVAILABLE)
            state = record["state"]
            cfg = dict(self.config, default_agent=record["agent"], default_model="default")
        for key, value in self.blank(original=target.id == route["original"]).items():
            state.setdefault(key, value)
        return route, state, self.spec(state, cfg)

    def confirmed(self, peer):
        # Persist a delivery barrier along with the new selection. If the
        # confirmation was lost, even a restart must not silently redirect DMs.
        route = self.routes.get(peer)
        if route and route.pop("unconfirmed", False):
            try:
                self.save()
            except BaseException:
                route["unconfirmed"] = True
                raise

    def commit(self, peer, route, state):
        peers = self.data["peers"]
        old, previous = self.routes.get(peer), peers.get(peer)
        self.data["bot_routes"] = self.routes
        self.routes[peer] = route
        if self.original(peer):
            peers[peer] = state
        elif peer not in peers:
            peers[peer] = self.blank()
        try:
            self.save()
        except BaseException:
            for rows, value in ((self.routes, old), (peers, previous)):
                if value is None:
                    rows.pop(peer, None)
                else:
                    rows[peer] = value
            if not self.routes:
                self.data.pop("bot_routes", None)
            raise


@contextlib.contextmanager
def use(bot):
    token = current.set(bot)
    try:
        yield
    finally:
        current.reset(token)


def operation(bridge, turn, *, live=True):
    if not turn.bot:  # Embedded controllers have no persisted Bot route.
        return contextlib.nullcontext()
    return bridge.bots.observing(turn.peer_id, turn.store_sid, turn.native_sid, turn=turn, live=live)


def _submission_settled(turn, page, record):
    """Read-only reconciliation after verifying the route, operation and queue."""
    operation_id = turn.operation_id
    submissions = page.get("submissions", [])
    if not operation_id or not isinstance(submissions, list):
        return False
    matching = []
    message_matched = False
    for row in submissions:
        if not isinstance(row, dict) or row.get("keptAsQueuedMessageId") == operation_id:
            return False
        ids = (row.get("clientMessageId"), row.get("queuedMessageId"))
        # An echoed operation ID can reveal a conflicting row, but only
        # an exact message or queue ID can establish a rejection.
        if operation_id in ids:
            message_matched = True
        elif row.get("clientOperationId") != operation_id:
            continue
        if (
            any(value not in (None, "", operation_id) for value in ids)
            or row.get("keptAsQueuedMessageId") not in (None, "")
            or row.get("sessionId", turn.native_sid) != turn.native_sid
            or row.get("clientOperationId", operation_id) != operation_id
        ):
            return False
        matching.append(row)

    state = matching[0].get("dispatchState") if matching else None
    if any(row.get("dispatchState") != state for row in matching):
        return False
    # A rejected submission need never produce a turn. An observed turn
    # or a returned draft defeats that proof.
    if state == "rejected":
        return (
            message_matched and not record and not turn.turn_item_id and not turn.opener_item_id
            and isinstance(page.get("items"), list)
            and not any(row.get("turnId") for row in matching)
        )
    return record.get("state") in {"completed", "interrupted"}


@contextlib.asynccontextmanager
async def submitting(bridge, key, turn, params, native, notice, name):
    """Journal first, then bind the child and its waiter to the same proof."""
    if key in bridge._pending_orca:
        raise RouteError(PENDING)
    peer, sid = key[0], turn.store_sid
    turn.operation_id = params["envelope"]["clientOperationId"]
    waiter = None
    expected = bridge.store.receipt(turn) if turn.bot else None
    bridge.store.journal_send(turn)
    bridge._pending_orca[key] = turn

    def ready():
        if verify is not None:
            verify()
        envelope = params["envelope"]
        if (
            turn.superseded or getattr(bridge, "_stopping", False)
            or (waiter is not None and waiter.cancelled())
            or turn.operation_id != envelope.get("clientOperationId")
            or turn.native_sid != envelope.get("sessionId")
        ):
            raise VerificationLost()

    async def send():
        # The same check reaches the adapter's spawn and first write.
        with guarded(ready):
            turn.dispatch_started = True
            try:
                return await native("agentSession.send", params, timeout=45.0)
            except NotSubmitted:
                turn.dispatch_started = False
                raise VerificationLost() from None

    def confirmed(receipt):
        value = receipt.get("value") if isinstance(receipt, dict) else None
        return (
            isinstance(value, dict) and receipt.get("ok") is True
            and value.get("clientMessageId") == turn.operation_id
        )

    def finished(task):
        # Also runs on cancellation before the coroutine's first instruction,
        # and when the foreground waiter has already been superseded.
        if turn.dispatch_started:
            if task.cancelled() or task.exception() is not None or not confirmed(task.result()):
                turn.reconcile_only = True
            return
        turn.batch = []
        try:
            if expected:
                bridge.store.forget_receipt(peer, sid, expected)
        except VerificationLost:
            pass  # A newer operation owns the record.
        except Exception:
            logger.warning("Could not persist cleanup of an unsubmitted operation")
        if bridge._pending_orca.get(key) is turn and turn.dispatch is task:
            del bridge._pending_orca[key]
        if not getattr(bridge, "_stopping", False):
            # This fixed notice belongs to the channel, not the stale Bot.
            with use(None), guarded(None):
                bridge._track_turn_task(asyncio.create_task(notice(peer, UNSENT)))

    try:
        with operation(bridge, turn) as verify:
            # create_task copies the context NOW. The child checks it again
            # when actually scheduled, before it enters the native adapter.
            pending = send()
            try:
                turn.dispatch = asyncio.create_task(pending, name=name)
            except BaseException as error:
                pending.close()
                if isinstance(error, Exception):
                    raise VerificationLost() from None
                raise
            turn.dispatch.add_done_callback(finished)
            bridge._track_turn_task(turn.dispatch)
            waiter = asyncio.shield(turn.dispatch)
            try:
                receipt = await waiter
            except asyncio.CancelledError:
                if not turn.dispatch_started:
                    turn.dispatch.cancel()
                elif turn.dispatch.cancelled() and not getattr(bridge, "_stopping", False):
                    require_current()
                    raise RouteError(UNCONFIRMED) from None
                elif not turn.superseded:
                    turn.reconcile_only = True
                raise
            except Exception:
                if not turn.dispatch_started:
                    raise VerificationLost() from None
                require_current()
                raise RouteError(UNCONFIRMED) from None
            require_current()
            if not confirmed(receipt):
                if isinstance(receipt, dict) and bridge._send_refused(receipt):
                    bridge._clear_pending_turn(key, turn)
                    raise RouteError(UNSENT)
                turn.reconcile_only = True
                raise RouteError(UNCONFIRMED)
            yield
    finally:
        if turn.dispatch is None:
            finished(None)


@contextlib.asynccontextmanager
async def interrupting(bridge, turn):
    # Stops may be spawned from a different foreground operation. Do not
    # inherit its authorization, and never mutate a quarantined operation.
    with guarded(None):
        if turn.reconcile_only:
            raise VerificationLost()
        if turn.bot:
            await bridge.bots.check_turn(turn)
        with operation(bridge, turn) as verify:
            def check():
                if turn.reconcile_only:
                    raise VerificationLost()
                if verify is not None:
                    verify()

            with guarded(check):
                yield


async def owns(cli, sid, *, check_missing=False):
    if current.get() is None:
        return True
    return await owned_chat(cli, sid, check_missing=check_missing) is not None


async def owned_chat(cli, sid, *, check_missing=False, agent=None, expected_pane=None):
    """Only the Bot roster can authorize use. A global show can still disprove it."""
    bot = current.get()
    result = await cli("bot", "chats", "--bot", bot.id, "--all", "--environment", "local")
    data = result["result"]
    if result.get("ok") is not True:
        raise ValueError(UNAVAILABLE)
    check = IdentityCheck()
    _check_places(check, data)
    chats = data.get("chats")
    if not isinstance(chats, list):
        raise ValueError(UNAVAILABLE)
    rows = [row for row in chats if isinstance(row, dict) and row.get("id") == sid]
    for row in rows:
        _check_places(check, row, sid=sid, agent=agent)
    if data.get("truncated") or len(rows) > 1 or not all(isinstance(row, dict) for row in chats):
        raise ValueError(UNAVAILABLE)
    if rows and rows[0].get("closed") is True:
        check.finish()
        return None
    if not rows and not (check_missing or agent):
        raise RouteError(UNAVAILABLE)

    show = await cli("agent", "show", f"orca_session_id:{sid}", allow_error_json=not rows)
    if not rows and check_missing and _orca_error_code(show) in ORCA_MISSING_AGENT_CODES:
        check.finish()
        return None
    if show.get("ok") is not True:
        raise ValueError(UNAVAILABLE)
    target = show.get("result") or {}
    check.expect(target, "kind", "chat")
    _check_places(check, target, sid=sid, agent=agent)
    places = target.get("places")
    if expected_pane and isinstance(places, list) and len(places) == 1:
        pane = pane_id(places[0])
        if pane and pane != expected_pane:
            raise IdentityMismatch("native_sid")
    check.finish()
    if not rows or "kind" not in target or "orcaSessionId" not in target:
        raise ValueError(UNAVAILABLE)
    if rows[0].get("closed", False) is not False:
        raise ValueError(UNAVAILABLE)
    if target.get("closed") is True:
        return None
    if target.get("closed", False) is not False:
        raise ValueError(UNAVAILABLE)
    return target


def _same_binding(seen, now):
    """The first real pane replacing an "unopened" binding of the same chat and
    request is its verification, not a change under an in-flight turn."""
    if seen == now:
        return True
    return bool(
        seen and now and seen.get("unopened") and not now.get("unopened")
        and now.get("sid") == seen["sid"] and now.get("request") == seen["request"]
        and now.get("bot_id") == seen["bot_id"] and now.get("worktree") == seen["worktree"]
    )


def pane_id(place):
    key = place.get("paneKey") if isinstance(place, dict) else None
    match = re.fullmatch(r"structured-agent-session-(.+):[0-9a-f-]{36}", key) if isinstance(key, str) else None
    return match[1] if match else None


def _check_places(check, target, *, sid=None, agent=None):
    bot = current.get()
    if not bot:
        return
    places = target.get("places") or []
    if not isinstance(places, list):
        check.incomplete = True
        places = []
    for row in [target, *places]:
        if not isinstance(row, dict):
            check.incomplete = True
            continue
        owner = row.get("bot")
        if isinstance(owner, dict):
            check.expect(owner, "id", bot.id)
            check.expect(owner, "name", bot.name)
        elif owner is not None:
            check.expect(row, "bot", bot.name)
        check.expect(row, "worktreeId", bot.worktree)
        check.expect(row, "botId", bot.id)
        check.expect(row, "hostId", "local")
        if sid:
            check.expect(row, "orcaSessionId", sid)
        if agent:
            check.expect(row, "agent", agent)
        if row.get("server") is not None:
            raise IdentityMismatch("server")


def verify_places(target):
    check = IdentityCheck()
    _check_places(check, target)
    check.finish()


def read_entries(response, sid):
    data = response.get("result") or {}
    if (
        response.get("ok") is False
        or data.get("orcaSessionId", sid) != sid
        or data.get("sessionId", sid) != sid
    ):
        raise RouteError(UNAVAILABLE)
    verify_places(data)
    return str(data.get("state") or "unknown"), list(data.get("entries") or [])


def title_name(default):
    # The Windows CLI may be a .cmd shim. Don't interpolate shell metacharacters.
    return re.sub(r"[^\w .-]", "_", name(default))


def command(text):
    parts = (text or "").split(None, 1)
    return parts[0].lower() if parts else ""


@dataclass(frozen=True)
class Arrival:
    generation: int
    changing: bool
    unconfirmed: bool
    can_reselect: bool
    # Every completed send creates a fresh immutable tuple. Object identity
    # distinguishes even identical refreshes and binds the exact choices.
    bot_menu: tuple[float, Catalog] | None
    model_menu: tuple | None
    model_incomplete: bool
    blocked: str


class BotMenu:
    def __init__(self, bridge, cli, native):
        self.bridge, self.cli, self.native = bridge, cli, native
        self.shown: dict[str, tuple[float, Catalog]] = {}
        self.changing = set()
        self.generation = Counter()
        self.rejected_before = Counter()
        self.revision = Counter()
        self.checks = {}
        self.retry = {}
        self.last_log = {}
        self.drift_seen = {}
        self.drift_pending = {}
        self.controls = {}
        self.reselect = set()
        self.commands = Counter()
        self.listing = set()
        self.menus = {}
        # Only a genuinely new DM may select an unseen live model number.
        # No mapping survives restart, even when the selected chat survives.
        self.require_model_receipt = set(self.store.data["peers"])

    @property
    def store(self):
        return self.bridge.store

    def models(self, peer):
        cfg = self.store.settings(peer)
        old = self.menus.get(peer)
        bot = current.get()
        if old and (
            old.lookup["default"].agent != cfg["default_agent"] or (bot is not None and old.bot != bot)
        ):
            self.invalidate_models(peer)
        if peer not in self.menus:
            self.menus[peer] = ModelMenu(
                self.bridge,
                self.cli,
                self.native,
                worktree(cfg["worktree_id"]),
                *model_map(cfg, stored=True),
                bot=bot,
            )
        return self.menus[peer]

    def invalidate_models(self, peer):
        self.menus.pop(peer, None)
        self.require_model_receipt.add(peer)

    def record_default(self, peer, spec):
        if spec.key == "default" and self.store.settings(peer)["default_agent"] != spec.agent:
            self.invalidate_models(peer)
        self.store.record_default(peer, spec)

    async def show_models(self, peer, send):
        self.require_model_receipt.add(peer)
        await self.models(peer).show(peer, send)

    def pending_custom(self, peer, key):
        # An agent-only menu choice has no model ID and is stored as "agent:".
        # /new may name that exact pending choice even when it is not a preset.
        if not re.fullmatch(r"[\w][\w./+-]{0,199}:", key):
            return None
        state = self.store.peer(peer)
        sid = state["sessions"].get(key)
        if not sid or sid not in state.get("pending_operations", {}):
            return None
        spec = state["custom_specs"].get(key)
        if spec and spec.get("agent") == key[:-1] and not spec.get("model") and not spec.get("effort"):
            return ModelSpec(key, key[:-1], label=key[:-1] + " 默认模型")
        return None

    async def select_model(self, event, token, send, *, force_new):
        peer = event.chat_id
        if force_new and (pending := self.pending_custom(peer, token)):
            return pending, None
        stamp = event.arrival or self.arrival(peer)
        menu = self.models(peer)
        # Rebuilding for a changed agent must never enable first-use fallback.
        return await menu.select(
            peer,
            token,
            send,
            force_new=force_new,
            expected=stamp.model_menu,
            allow_first=peer not in self.require_model_receipt and not stamp.model_incomplete,
        )

    def model_prompt(self, event, parts, spec, sid, choice):
        if not current.get():
            return replace(event, text=parts[2].strip())
        if not sid:
            raise RouteError("会话尚未就绪，请重新发 /model 刷新序号。")
        return replace(event, text=parts[2].strip(), pinned=(current.get(), spec.key, sid, choice))

    def blocked(self, peer):
        if peer in self.store.data["peers"] and self.store.peer(peer).get("model_paused"):
            return PAUSED
        if peer in self.retry and time.monotonic() < self.retry[peer][1]:
            return RETRY
        return ""

    def _diagnose(self, peer, stage, reason, delay=0):
        now = time.monotonic()
        key = peer, stage, reason
        if now >= self.last_log.get(key, 0):
            self.last_log[key] = now + 60
            logger.warning("Model verification stage=%s reason=%s retry_s=%d", stage, reason, delay)

    def _changed(self, peer):
        # Invalidates in-flight observations, including A -> B -> A.
        self.revision[peer] += 1
        self.retry.pop(peer, None)

    def cleared(self, peer, spec, sid):
        # Only a confirmed /clear may rotate the native conversation under
        # this logical ID. The next full check must bind its successor.
        state = self.store.peer(peer)
        saved = state.get("model_bindings", {}).get(spec.key)
        if saved and saved["sid"] == sid and not (state.get("model_paused") or state.get("model_retry")):
            saved.pop("native_sid", None)
            self._changed(peer)

    def _guard(self, peer, state, revision):
        if self.revision[peer] != revision or self.store.peer(peer) is not state:
            raise RouteError(SWITCHING)

    def observing(self, peer, sid, native, *, turn=None, live=False):
        """Bind nested I/O to the exact verification, route and operation.

        No new RPC is needed at each boundary. A pause, failed probe or
        explicit reselection invalidates the whole observation, even A→B→A.
        A fresh observation can only start after verifying the target again.
        """
        bot = current.get()
        if not bot:
            return contextlib.nullcontext()
        state = self.store.peer(peer)
        revision = self.revision[peer]
        selected = state["active_model"]
        keys = [k for k, value in state["sessions"].items() if value == sid]
        if len(keys) != 1:
            raise VerificationLost()
        model = keys[0]
        binding = deepcopy(state.get("model_bindings", {}).get(model))
        key = lane(peer, native, bot)
        expected = self.store.receipt(turn) if turn else None

        def check():
            if (
                self.revision[peer] != revision
                or self.store.peer(peer) is not state
                or current.get() != bot
                or state["active_model"] != selected
                or state.get("model_paused")
                or state.get("model_retry")
                or state["sessions"].get(model) != sid
                or not _same_binding(binding, state.get("model_bindings", {}).get(model))
                or (binding and binding.get("native_sid", native) != native)
            ):
                raise VerificationLost()
            if turn is not None and (
                turn.bot != bot
                or turn.peer_id != peer
                or turn.store_sid != sid
                or self.store.receipt(turn) != expected
                or state.get("pending_operations", {}).get(sid) != expected
                or self.bridge._pending_orca.get(key) is not (turn if live else None)
            ):
                raise VerificationLost()

        return guarded(check)

    def _isolate(self, peer, state):
        self.generation[peer] += 1
        self.rejected_before[peer] = self.generation[peer]
        for lane_key, turn in self.bridge._pending_orca.items():
            if lane_key[0] == peer:
                # Once invalidated, observe only. A new prompt is not
                # permission to cancel or withdraw this operation.
                turn.reconcile_only = True
        state["pending_handoff_from"] = None
        if hasattr(self.bridge, "wx"):
            state["scoped_quotes"] = True
            self.bridge.wx.isolate_quotes()

    def defer(self, peer, spec, sid, error):
        state = self.store.peer(peer)
        if state.get("model_paused") or not sid:
            return
        previous, _ = self.retry.get(peer, (1, 0))
        delay = min(previous * 2, 60)
        self.retry[peer] = delay, time.monotonic() + delay
        self._diagnose(peer, error.stage, error.reason, delay)
        self._isolate(peer, state)
        self.revision[peer] += 1
        # Persist the recovery boundary, never a wall-clock deadline or a
        # message. After restart the first probe may run immediately.
        if error.pane:
            state.get("model_bindings", {}).get(spec.key, {}).pop("unopened", None)
        retry = state.get("model_retry")
        if not retry:
            retry = state["model_retry"] = {"key": spec.key, "sid": sid}
            if bot := current.get():
                retry.update(bot_id=bot.id, worktree=bot.worktree)
            if error.pane:
                retry["native_sid"] = error.pane
            self.store.save()
        elif error.pane and not retry.get("native_sid"):
            retry["native_sid"] = error.pane
            self.store.save()

    def pause(self, peer, stage="identity"):
        state = self.store.peer(peer)
        self.invalidate_models(peer)
        if not state.get("model_paused"):
            self._diagnose(peer, stage, "conflict")
            self._changed(peer)
            self._isolate(peer, state)
            state["model_paused"] = True
            state.pop("model_retry", None)
            for binding in state.get("model_bindings", {}).values():
                binding.pop("unopened", None)
            self.store.save()

    @staticmethod
    def _unopened(spec, sid, saved, choice, bot, *, fresh):
        """A chat Orca launched lazily: proven owned, no pane until its first
        message. Only a chat this bridge just created, or one it recorded as
        such, qualifies; /clear, legacy and previously opened chats do not."""
        spec.validate_target()
        request = [spec.agent, spec.model, spec.effort]
        if not fresh:
            if not (saved and saved.get("unopened") and saved.get("sid") == sid):
                raise ValueError("Incomplete pane")
            if saved.get("request") != request:
                raise IdentityMismatch("preset")
        if choice and choice.spec.agent != spec.agent:
            raise IdentityMismatch("menu")
        # Live model and effort stay unknown, and the pane unpinned, until the
        # first real pane reports them and the normal check replaces this.
        return {
            "sid": sid, "request": request, "model": None, "unopened": True,
            "bot_id": bot.id, "worktree": bot.worktree,
        }

    async def _live_after_drift(self, sid, pane, bot, place):
        """Re-prove everything except the model, and read what now runs.

        Unreadable or partial options never count as a switch: they raise and
        wait for a recheck, exactly like an unswitched chat."""
        options = await self.native("agentSession.options", {"sessionId": pane}, timeout=5)
        if not isinstance(options, dict) or options.get("ok", True) is not True:
            raise ValueError("Unconfirmed options")
        live = options.get("current")
        if not isinstance(live, dict):
            raise ValueError("Missing live options")
        check = IdentityCheck()
        for row in (options, live):
            check.expect(row, "sessionId", pane)
            check.expect(row, "botId", bot.id)
            check.expect(row, "orcaSessionId", sid)
            check.expect(row, "worktreeId", bot.worktree)
        check.finish()
        model = model_id(live.get("model"))
        if not model:
            raise ValueError("Unconfirmed live model")
        if live.get("effort") not in (None, "") and not effort_id(live.get("effort")):
            raise ValueError("Invalid live effort")
        agent = id_token(options.get("agent")) or id_token(live.get("agent")) or id_token((place or {}).get("agent"))
        return " · ".join(x for x in (agent, model, effort_id(live.get("effort"))) if x)

    def _note_drift(self, sid, live):
        # Only recorded here; sent once the check or switch has committed.
        self.drift_pending[sid] = live

    def _flush_drift(self, peer, sid):
        live = self.drift_pending.pop(sid, None)
        if not live or not peer or self.drift_seen.get(sid) == live:
            return
        text = DRIFT.format(live=live)
        if hasattr(self.bridge, "_send_notice"):
            send = self.bridge._send_notice(peer, text)
        elif hasattr(self.bridge, "wx"):
            send = self.bridge.wx.send_text(peer, text)
        else:
            return
        self.drift_seen[sid] = live
        task = asyncio.ensure_future(send)

        def done(task, sid=sid, live=live):
            if task.cancelled() or task.exception():
                logger.warning("Model switch notice not delivered")
                # Let the next check try again instead of staying silent.
                if self.drift_seen.get(sid) == live:
                    self.drift_seen.pop(sid)

        task.add_done_callback(done)
        if hasattr(self.bridge, "_track_turn_task"):
            self.bridge._track_turn_task(task)

    async def inspect_model(
        self, state, spec, sid, choice=None, *, allow_closed=False, expected_pane=None, fresh=False,
        peer=None,
    ):
        """No writes or success notices until this exact pane is verified."""
        bot = current.get()
        if bot is None:
            return None, None
        pane = None
        stage = "ownership"
        try:
            saved = state.get("model_bindings", {}).get(spec.key)
            if saved and saved["sid"] != sid:
                if state["sessions"].get(spec.key) == sid:
                    raise IdentityMismatch("session")
                saved = None
            retry = state.get("model_retry")
            if retry and retry["sid"] != sid:
                retry = None
            checks = IdentityCheck()
            for evidence in (saved, retry):
                if evidence:
                    checks.expect(evidence, "bot_id", bot.id)
                    checks.expect(evidence, "worktree", bot.worktree)
                    if expected_pane:
                        checks.expect(evidence, "native_sid", expected_pane)
                    else:
                        expected_pane = evidence.get("native_sid")
            drift = False
            try:
                target = await owned_chat(
                    self.cli, sid, check_missing=allow_closed, agent=spec.agent, expected_pane=expected_pane
                )
            except IdentityMismatch as exc:
                if not drifted(exc):
                    raise
                drift = True
                target = await owned_chat(self.cli, sid, check_missing=allow_closed, expected_pane=expected_pane)
            checks.finish()
            if target is None:
                if allow_closed:
                    return None, None
                raise ModelConflict(MODEL_REFUSED)
            stage = "pane"
            places = target.get("places")
            if not drift and isinstance(places, list) and not places and expected_pane in (None, sid):
                # Orca opens the pane on the first message, with the chat ID as
                # its pane ID. Refusing here made every /new fail.
                return sid, self._unopened(spec, sid, saved, choice, bot, fresh=fresh)
            if not isinstance(places, list) or len(places) != 1:
                raise ValueError("Incomplete pane")
            pane = self.bridge._native_session_id(sid, target)
            for evidence in (saved, retry):
                if evidence:
                    checks.expect(evidence, "native_sid", pane)
            checks.finish()
            if saved:
                # Once a real pane exists, "not opened yet" never applies again,
                # whatever this check concludes (verified, retry or pause).
                saved.pop("unopened", None)
            stage = "options"
            if not drift:
                try:
                    binding = await verify_model(
                        self.cli, self.native, bot.worktree, sid, pane, spec, saved, choice, bot_id=bot.id
                    )
                except IdentityMismatch as exc:
                    if not drifted(exc):
                        raise
                    drift = True
            if drift:
                # Only the model may differ: the preset itself must still hold.
                spec.validate_target()
                if saved and saved.get("request") != [spec.agent, spec.model, spec.effort]:
                    raise IdentityMismatch("preset")
                live = await self._live_after_drift(sid, pane, bot, places[0])
                self._diagnose(sid, stage, "drift")
                self._note_drift(sid, live)
                # Keep the original request: the chat stays under its menu key.
                binding = dict(saved) if saved else {
                    "sid": sid, "request": [spec.agent, spec.model, spec.effort], "model": None,
                }
            else:
                # Back on the requested model: a later switch is news again.
                self.drift_seen.pop(sid, None)
                self.drift_pending.pop(sid, None)
            binding.update(bot_id=bot.id, worktree=bot.worktree, native_sid=pane)
            return pane, binding
        except (IdentityMismatch, ModelConflict):
            raise ModelConflict(MODEL_REFUSED, stage) from None
        except Exception as exc:
            raise ModelUnavailable(stage, exc, pane) from None

    async def check_active(self, peer, spec, sid, *, pane=None, choice=None, allow_closed=False):
        """Also gates old on-disk selections without a saved model binding."""
        if not current.get():
            return pane or await self.bridge._resolve_native_session(sid)
        state = self.store.peer(peer)
        revision = self.revision[peer]

        def guard():
            self._guard(peer, state, revision)
            if reason := self.blocked(peer):
                raise RouteError(reason)
            if self.store.get_active_spec(peer) != spec or state["sessions"].get(spec.key) != sid:
                raise RouteError(SWITCHING)

        async with self.checks.setdefault(peer, asyncio.Lock()):
            guard()
            retry = state.get("model_retry")
            try:
                if retry and (retry["key"], retry["sid"]) != (spec.key, sid):
                    raise ModelConflict(PAUSED)
                actual, binding = await self.inspect_model(
                    state, spec, sid, choice, allow_closed=allow_closed and not retry, expected_pane=pane,
                    peer=peer,
                )
                guard()
                if not actual and allow_closed:
                    return None
                if pane and actual != pane:
                    raise ModelConflict(PAUSED)
            except ModelUnavailable as error:
                guard()
                self.defer(peer, spec, sid, error)
                raise
            except ModelConflict as error:
                guard()
                self.pause(peer, error.stage)
                raise ModelConflict(PAUSED) from None
            if retry or state.get("model_bindings", {}).get(spec.key) != binding:
                state.setdefault("model_bindings", {})[spec.key] = binding
                state.pop("model_retry", None)
                self.store.save()
                if retry:
                    # The outage already invalidated all earlier observations.
                    # This is proof of the same target, not a new selection.
                    # Concurrent arrivals must still run their own full check.
                    self.retry.pop(peer, None)
                    self._diagnose(peer, "identity", "recovered")
            self._flush_drift(peer, sid)
            return actual

    async def activate(self, peer, spec, *, force_new, choice=None):
        """Phone and desktop share a single check-before-commit path."""
        state = self.store.peer(peer)
        previous_spec = self.store.get_active_spec(peer)
        revision = self.revision[peer]
        recovering = bool(state.get("model_paused") or state.get("model_retry"))
        old = state["sessions"].get(previous_spec.key)
        sid = state["sessions"].get(spec.key)
        created = force_new or not sid
        binding = None
        try:
            if not created:
                if current.get():
                    _, binding = await self.inspect_model(
                        state, spec, sid, choice, allow_closed=not recovering, peer=peer
                    )
                    created = binding is None
                    if created and choice and choice.reported_sid == sid:
                        raise ModelConflict(MODEL_REFUSED)
                else:
                    created = not await self.bridge._session_is_alive(sid)
            if created:
                spec = self.store.launch_spec(spec)
                sid = await self.bridge._create_session(spec)
                _, binding = await self.inspect_model(state, spec, sid, choice, fresh=True)
        except ModelUnavailable as error:
            self._guard(peer, state, revision)
            self.invalidate_models(peer)
            if sid == old and not created:
                self.defer(peer, previous_spec, old, error)
                raise RouteError(PAUSED if state.get("model_paused") else RETRY) from None
            raise RouteError(MODEL_REFUSED) from None
        except ModelConflict as error:
            self._guard(peer, state, revision)
            self.invalidate_models(peer)
            if sid == old:
                self.pause(peer, error.stage)
                raise ModelConflict(PAUSED) from None
            if old:
                await self.check_active(peer, previous_spec, old)
            raise

        # No await between validation, binding and the atomic state write.
        self._guard(peer, state, revision)
        if recovering and not binding:
            raise RouteError(PAUSED)
        before = deepcopy(state)
        agent = self.store.settings(peer)["default_agent"]
        try:
            if created:
                self.record_default(peer, spec)
                previous = state["sessions"].get(spec.key)
                for field in self.store.cursor_fields:
                    if previous:
                        state[field].pop(previous, None)
                if "last_seen_assistant_hash" in state:
                    state["last_seen_assistant_hash"][sid] = ""
            self.store.bind(state, spec.key, sid)
            if binding:
                state.setdefault("model_bindings", {})[spec.key] = binding
            state.pop("model_paused", None)
            state.pop("model_retry", None)
            if force_new or recovering:
                state["pending_handoff_from"] = None
            elif old and old != sid:
                state["pending_handoff_from"] = old
            if (recovering or (old and old != sid)) and hasattr(self.bridge, "wx"):
                state["scoped_quotes"] = True
            self.store.set_active_spec(peer, spec)
        except BaseException:
            state.clear()
            state.update(before)
            self.store.record_default(peer, replace(spec, agent=agent))
            raise
        self._changed(peer)
        if recovering or (old and old != sid):
            self.generation[peer] += 1
            if hasattr(self.bridge, "wx"):
                self.bridge.wx.isolate_quotes()
        self._flush_drift(peer, sid)
        return sid, spec, created

    async def verified_source(self, peer, sid):
        """Recheck a saved chat before reading history or interrupting it."""
        if not current.get():
            return True
        state = self.store.peer(peer)
        keys = [key for key, value in state["sessions"].items() if value == sid]
        if len(keys) != 1:
            return False
        source = self.store.spec(dict(state, active_model=keys[0]), self.store.settings(peer))
        if source.key != keys[0]:
            return False
        try:
            native, _ = await self.inspect_model(state, source, sid)
        except (ModelConflict, ModelUnavailable):
            return False
        return native

    async def _catalog(self, peer):
        """A directory conflict is evidence even when discovered by a menu or receipt."""
        state = self.store.peer(peer) if peer in self.store.data["peers"] else None
        if not state or not state["sessions"] or state.get("model_paused"):
            return await Catalog.read(self.cli)
        revision = self.revision[peer]
        try:
            return await Catalog.read(self.cli, expected=self.store.expected_home(peer))
        except IdentityMismatch:
            self._guard(peer, state, revision)
            self.pause(peer, "catalog")
            raise ModelConflict(PAUSED) from None

    @contextlib.asynccontextmanager
    async def scope(self, peer, *, verify_chat=False, manual=False, watcher=False, forward=False):
        if peer in self.changing:
            raise RouteError(SWITCHING)
        if self.store.routes.get(peer, {}).get("unconfirmed"):
            raise RouteError(UNAVAILABLE)
        if not watcher:
            self.commands[peer] += 1
        try:
            if manual or (not self.bridge.config.get("worktree_id") and peer not in self.store.routes):
                # Embedded controllers without a configured Orca workspace.
                yield
                return
            checking = verify_chat or watcher or forward
            if checking and (reason := self.blocked(peer)):
                raise RouteError(reason)
            revision = self.revision[peer]
            state = self.store.peer(peer) if checking and peer in self.store.data["peers"] else None
            try:
                catalog = await self._catalog(peer)
                bot = self.store.active(peer, catalog)
                if bot is None:
                    if state:
                        self._guard(peer, state, revision)
                        spec = self.store.get_active_spec(peer)
                        saved = state.get("model_bindings", {}).get(spec.key, {})
                        if any(
                            b.id == saved.get("bot_id") or b.worktree == saved.get("worktree")
                            for b in catalog.choices
                        ):
                            self.pause(peer, "catalog")
                            raise ModelConflict(PAUSED)
                    if peer in self.store.data["peers"] and self.store.peer(peer).get("pending_operations"):
                        raise RouteError(RESTORE)
                    raise ValueError(UNAVAILABLE)
            except RouteError:
                raise
            except Exception as exc:
                if state:
                    self._guard(peer, state, revision)
                    spec = self.store.get_active_spec(peer)
                    if sid := state["sessions"].get(spec.key):
                        error = ModelUnavailable("catalog", exc)
                        self.defer(peer, spec, sid, error)
                        raise error from None
                raise RouteError(UNAVAILABLE) from None
            if state:
                self._guard(peer, state, revision)
            # A fresh phone/IPC request may have inherited an observer's
            # context. Its own checks must not borrow the older operation.
            with use(bot), guarded(None):
                if verify_chat:
                    spec = self.store.get_active_spec(peer)
                    sid = self.store.peer(peer)["sessions"].get(spec.key)
                    if sid:
                        await self.check_active(peer, spec, sid)
                yield
        finally:
            if not watcher:
                self.commands[peer] -= 1

    @contextlib.asynccontextmanager
    async def control(self, peer, *, verify_chat=False, manual=False):
        # Phone and desktop mutations share the same FIFO. Reserve before
        # discovery, not after the CLI has had a chance to change their order.
        if peer in self.changing:
            raise RouteError(SWITCHING)
        if self.store.routes.get(peer, {}).get("unconfirmed"):
            raise RouteError(UNAVAILABLE)
        self.commands[peer] += 1
        try:
            async with (
                self.controls.setdefault(peer, asyncio.Lock()),
                self.scope(peer, verify_chat=verify_chat, manual=manual),
            ):
                yield
        finally:
            self.commands[peer] -= 1

    async def handle_command(self, event):
        cmd = command(event.text)
        scoped = {"/model", "/models", "/m", "/new", "/reset", "/status", "/clear", "/compact"}
        if cmd in scoped and not event.media_paths:
            async with self.control(event.chat_id, verify_chat=cmd in {"/clear", "/compact", "/status"}):
                if reason := self.menu_refusal(
                    event.chat_id, event.text, event.arrival or self.arrival(event.chat_id)
                ):
                    raise RouteError(reason)
                return await self.bridge._try_handle_slash_command(event)
        return await self.bridge._try_handle_slash_command(event)

    def arrival(self, peer):
        """Capture at the gateway, before its ordered delivery queue or any await."""
        models = self.menus.get(peer)
        return Arrival(
            self.generation[peer],
            peer in self.changing,
            bool(self.store.routes.get(peer, {}).get("unconfirmed")),
            peer in self.reselect,
            None if peer in self.listing else self.shown.get(peer),
            models.shown.get(peer) if models else None,
            bool(models and peer in models.incomplete),
            self.blocked(peer),
        )

    def menu_refusal(self, peer, text, stamp):
        parts = (text or "").split(None, 2)
        if len(parts) < 2 or not parts[1].isdecimal():
            return ""
        cmd = parts[0].lower()
        if cmd in {"/bot", "/b"}:
            if not stamp.bot_menu or peer in self.listing or stamp.bot_menu is not self.shown.get(peer):
                return "请先发 /bot 查看完整列表，确认新序号后重发。"
        elif cmd in {"/m", "/model", "/models", "/new", "/reset"}:
            now = self.arrival(peer)
            if stamp.model_incomplete or now.model_incomplete or stamp.model_menu is not now.model_menu:
                return "模型列表已变化或未完整送达，请重新发 /model 后再选。"
        return ""

    def refusal(self, peer, text, attached, stamp=None):
        # A switch attempt invalidates any following, already buffered events,
        # including on failure. A later menu cannot authorize earlier events.
        stamp = stamp or self.arrival(peer)
        if stamp.generation < self.rejected_before[peer]:
            return self.blocked(peer) or "会话核验期间的消息未发送，请确认当前会话后重发。"
        if stamp.changing or peer in self.changing or stamp.generation != self.generation[peer]:
            return SWITCHING
        if attached and command(text) in {"/bot", "/b"}:
            return "切换 Bot 请单独发文字，附件未转发。"
        recovery = not attached and (
            (text or "").strip().lower() in {"/bot", "/b", "/help", "/start"}
            or (stamp.can_reselect and command(text) in {"/bot", "/b"})
        )
        if not recovery and (stamp.unconfirmed or self.store.routes.get(peer, {}).get("unconfirmed")):
            return UNAVAILABLE
        if attached or command(text) not in {
            "/bot", "/b", "/model", "/models", "/m", "/new", "/reset", "/help", "/start"
        }:
            if reason := stamp.blocked or self.blocked(peer):
                return reason
        return self.menu_refusal(peer, text, stamp) if not attached else ""

    async def receive(self, event, send):
        """Reserve slash commands before scheduling them. A switch is a barrier
        in each transport's ordered inbound stream, never a normal interruption.
        """
        peer = event.chat_id
        cmd = command(event.text)
        if event.arrival is None:
            event = replace(event, arrival=self.arrival(peer))
        if reason := self.refusal(peer, event.text, bool(event.media_paths), event.arrival):
            await send(peer, reason)
        elif cmd in {"/bot", "/b"}:
            await self.bridge._handle_message(event)
        elif cmd.startswith("/") and not event.media_paths:
            self.commands[peer] += 1
            task = asyncio.create_task(self.bridge._handle_message(event))
            self.bridge._track_turn_task(task)

            def release(_):
                self.commands[peer] -= 1

            task.add_done_callback(release)
            # Let the command enter the FIFO before a subsequent IPC call.
            await asyncio.sleep(0)
        else:
            await self.bridge._handle_message(event)

    @contextlib.asynccontextmanager
    async def watching(self, peer):
        app = self.bridge
        lock = app._peer_lock(peer)
        if lock.locked() or app._debounce_batches.get(peer) or self.blocked(peer):
            yield None
            return
        async with lock:
            state = self.store.peer(peer)
            model = self.store.get_active_spec(peer).key
            sid = state["sessions"].get(model)
            if not sid or sid in app._active_turns:
                yield None
                return
            async with self.scope(peer, watcher=True):
                native = await self.check_active(peer, self.store.get_active_spec(peer), sid)
                key = lane(peer, native, current.get())
                pending = app._pending_orca.get(key)
                if pending:
                    # A late acknowledgement may have lost verification while
                    # awaiting the host. Observe it without resending or stopping.
                    task = app._interrupt_tasks.get(key)
                    if (
                        not pending.dispatch or not pending.dispatch.done()
                        or (task and not task.done())
                        or not await self.settled(pending, action="watch")
                    ):
                        yield None
                        return
                    app._clear_pending_turn(key, pending)
                    if task:
                        app._forget_interrupt(key, task)
                if not await self.recovered(peer, current.get(), sid, action="watch"):
                    yield None
                    return
                with self.observing(peer, sid, native):
                    yield state, model, sid, native

    async def busy_session(self, peer, spec, choice):
        sid = self.store.peer(peer)["sessions"].get(spec.key)
        if not current.get():
            # Embedded controllers can report an unchanged preset before launch.
            return sid or ""
        if not sid:
            raise RouteError("会话尚未就绪，请稍后重试。")
        await self.check_active(peer, spec, sid, choice=choice)
        return sid

    def guard_model_change(self, peer, spec):
        # A legacy preset may be safe to retain but unsupported for execution.
        # Reject it before it can interrupt a running turn.
        try:
            spec.validate_target()
        except ValueError:
            raise ModelConflict(MODEL_REFUSED) from None
        batch = self.bridge._debounce_batches.get(peer, [])
        foreground = self.bridge._foreground.get(peer)
        if foreground:
            batch = [*batch, *foreground[0].batch]
        if any(getattr(event, "pinned", None) for event in batch):
            raise RouteError("首句仍在处理，请等回复后再切换模型。")
        if current.get() and (
            self.bridge._debounce_batches.get(peer) or (foreground and not foreground[0].operation_id)
        ):
            raise RouteError("消息尚未发出，请等回复后再切换模型。")

    def current_event(self, peer, event):
        return not event.arrival or event.arrival.generation >= self.rejected_before[peer]

    def guard_batch(self, peer, batch):
        # Once composed, a prompt cannot be edited to remove stale events.
        # Check again after the last await, before journaling the send.
        if not batch or not all(self.current_event(peer, event) for event in batch):
            raise RouteError("会话核验期间的消息未发送，请确认当前会话后重发。")

    async def session_for(self, peer, batch):
        # Validate all prompts, including ordinary follow-ups and legacy state.
        state = self.store.peer(peer)
        if reason := self.blocked(peer):
            raise RouteError(reason)
        # The debounce queue and a superseded turn may contain both sides of
        # an outage. Filter before using any text, attachment or selection pin.
        batch[:] = [event for event in batch if self.current_event(peer, event)]
        self.guard_batch(peer, batch)
        spec = self.store.get_active_spec(peer)
        sid = state["sessions"].get(spec.key)
        pins = [event.pinned for event in batch if getattr(event, "pinned", None)]
        if state.get("model_retry") and not sid:
            raise RouteError(PAUSED)
        if any(pin[:3] != (current.get(), spec.key, sid) for pin in pins):
            raise RouteError(MODEL_REFUSED)
        if current.get() and sid:
            choice = next((pin[3] for pin in pins if len(pin) == 4 and pin[3]), None)
            native = await self.check_active(peer, spec, sid, choice=choice, allow_closed=not pins)
            if not await self.recovered(peer, current.get(), sid, action="incoming"):
                raise RouteError(PENDING)
            if native:
                return sid, spec, native
        sid, spec, _ = await self.bridge.ensure_peer_session(peer)
        native = await self.check_active(peer, spec, sid)
        return sid, spec, native

    async def check_turn(self, turn):
        """Observation and interruption both require the original model and pane."""
        if not turn.bot:
            return
        peer = turn.peer_id
        bot, sid, receipt = turn.bot, turn.store_sid, self.store.receipt(turn)
        if reason := self.blocked(peer):
            raise RouteError(reason)
        state, revision = self.store.peer(peer), self.revision[peer]

        def guard():
            self._guard(peer, state, revision)
            if (
                turn.bot != bot or turn.store_sid != sid or turn.peer_id != peer
                or self.store.receipt(turn) != receipt
                or state.get("pending_operations", {}).get(sid) != receipt
            ):
                raise VerificationLost()

        guard()
        catalog = await self._catalog(peer)
        guard()
        if current.get() != turn.bot or self.store.active(peer, catalog) != turn.bot:
            raise RouteError(UNAVAILABLE)
        if list(state["sessions"].values()).count(turn.store_sid) != 1:
            raise RouteError(UNAVAILABLE)
        spec = self.store.get_active_spec(peer)
        if state["sessions"].get(spec.key) == turn.store_sid:
            await self.check_active(peer, spec, turn.store_sid, pane=turn.native_sid)
            guard()
            return
        # A pending operation can belong to an inactive preset. Never use
        # proof about the current model to read or cancel the other one.
        if state.get("model_retry"):
            active = state["sessions"].get(spec.key)
            if not active:
                raise RouteError(PAUSED)
            await self.check_active(peer, spec, active)
            guard()
        if await self.verified_source(peer, turn.store_sid) != turn.native_sid:
            raise RouteError(UNAVAILABLE)
        guard()

    async def settled(self, turn, *, action="observe", retry_only=False):
        if not turn.bot:
            return False
        await self.check_turn(turn)
        with operation(self.bridge, turn, live=turn.dispatch is not None):
            recovery = getattr(self.bridge, "_settle_start_failure", None)
            page = await self.bridge._context_journal_page(turn.native_sid, limit=60)
            require_current()
            if recovery:
                result = await recovery(turn, page, action=action)
                require_current()
                if result is not None or retry_only:
                    return result
            queue = page.get("queuedMessages")
            if not isinstance(queue, list) or any(
                not isinstance(row, dict) or not row.get("messageId") or row["messageId"] == turn.operation_id
                for row in queue
            ):
                return False
            record = await self.bridge._pending_record(turn, page)
            require_current()
            return _submission_settled(turn, page, record)

    async def recovered(self, peer, bot, sid=None, *, action="observe"):
        """Reconcile receipts without stopping a task or resubmitting a prompt.

        Only a new phone input may retire its own verified failed startup draft.
        """
        if peer not in self.store.data["peers"]:
            return True
        state = self.store.peer(peer)
        for logical, row in list(state.get("pending_operations", {}).items()):
            if sid and logical != sid:
                continue
            if not bot or row["bot_id"] != bot.id or row["worktree"] != bot.worktree:
                return False
            key = lane(peer, row["native_sid"], bot)
            live = self.bridge._pending_orca.get(key)
            if live:
                if live.reconcile_only:
                    if not live.dispatch or not live.dispatch.done():
                        return False
                    with use(bot):
                        if not await self.settled(live, action=action):
                            return False
                        self.bridge._clear_pending_turn(key, live)
                elif action == "incoming" and hasattr(self.bridge, "_settle_start_failure"):
                    # A failed startup may have been retried in Orca since the
                    # phone foreground waiter exited. Do not stop that retry.
                    task = self.bridge._interrupt_tasks.get(key)
                    if live.dispatch and live.dispatch.done() and (not task or task.done()):
                        with use(bot):
                            result = await self.settled(live, action=action, retry_only=True)
                            if result is False:
                                return False
                            if result:
                                self.bridge._clear_pending_turn(key, live)
                # Healthy turns retain the normal interrupt/receipt barrier.
                continue
            turn = self.bridge.turn_type(
                peer_id=peer,
                bot=bot,
                store_sid=logical,
                native_sid=row["native_sid"],
                operation_id=row["operation_id"],
                marker=row["marker"],
                **self.store.resume_options(row),
            )
            with use(bot):
                if not await self.settled(turn, action=action):
                    return False
            self.store.forget_send(turn)
        return True

    def pending_hint(self, peer, sid):
        state = self.store.peer(peer)
        keys = [key for key, value in state["sessions"].items() if value == sid]
        lookup = model_map(self.store.settings(peer), stored=True)[1]
        # Never suggest a bare /new for a different model. Numeric preset
        # names could be interpreted as a menu position; prefer a safe alias.
        for key in keys:
            spec = resolve(key, lookup) or self.pending_custom(peer, key)
            if spec and spec.key == key:
                for token in (key, *spec.aliases):
                    if not token.isdecimal():
                        return f"模型 {key} 的上一轮尚未确认结束。请稍后重试，或发 /new {token} 另开会话后再切换。"
            if key == self.store.get_active_spec(peer).key:
                return PENDING
            custom = state["custom_specs"].get(key, {})
            model = model_id(custom.get("model"))
            effort = custom.get("effort")
            if model and (not id_token(model) or (effort and not id_token(effort))):
                # The internal key is deliberately not a phone command.
                return f"模型 {model} 的上一轮尚未确认结束。请稍后重试，或发 /model 核对后用 /new 序号 另开会话。"
        return "旧模型的上一轮尚未确认结束。请先在 Orca 核实原会话已结束并恢复相应模型预设，再重试切换。"

    async def leave_refusal(self, peer, catalog):
        # A send receipt may mean "queued". Merely switching Bots is never
        # permission to withdraw a message or cancel work on another pane.
        app = self.bridge
        if peer not in self.store.data["peers"]:
            return ""
        state = self.store.peer(peer)
        active = self.store.active(peer, catalog)
        if state.get("pending_operations") and (reason := self.blocked(peer)):
            return reason
        for key, turn in list(app._pending_orca.items()):
            if key[0] != peer or turn.store_sid not in state["sessions"].values():
                continue
            if turn.bot and active != turn.bot:
                return RESTORE
            if turn.cancel_params or not turn.dispatch or not turn.dispatch.done():
                return self.pending_hint(peer, turn.store_sid)
            with use(turn.bot):
                if not await self.settled(turn):
                    return self.pending_hint(peer, turn.store_sid)
            app._clear_pending_turn(key, turn)
        for sid, row in list(state.get("pending_operations", {}).items()):
            if not active or row["bot_id"] != active.id or row["worktree"] != active.worktree:
                return RESTORE
            if not await self.recovered(peer, active, sid):
                return self.pending_hint(peer, sid)
        return ""

    async def handle(self, event, send):
        peer = event.chat_id
        args = event.text.strip().split(None, 1)
        if event.media_paths:
            await send(peer, "切换 Bot 请单独发文字，附件未转发。")
            return
        if len(args) == 1:
            if peer in self.listing or peer in self.changing:
                await send(peer, BUSY)
                return
            self.listing.add(peer)
            try:
                try:
                    catalog = await self._catalog(peer)
                    active = self.store.active(peer, catalog)
                    menu = catalog.render(active)
                except ModelConflict:
                    await send(peer, PAUSED)
                    return
                except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
                    await send(peer, UNAVAILABLE)
                    return
                # A timeout/cancellation can still leave visible chunks. Once
                # transmission begins neither the old nor new numbers are safe.
                self.shown.pop(peer, None)
                await deliver_menu(send, peer, menu)
                self.shown[peer] = (time.monotonic(), catalog)
                if active:
                    self.store.confirmed(peer)
                    self.reselect.discard(peer)
                elif self.store.routes.get(peer, {}).get("unconfirmed"):
                    # The lost receipt might name a Bot that has gone away.
                    # Permit an explicit new selection, never ordinary DMs.
                    self.reselect.add(peer)
            finally:
                self.listing.discard(peer)
            return

        stamp = event.arrival or self.arrival(peer)
        if reason := self.menu_refusal(peer, event.text, stamp):
            await send(peer, reason)
            return
        app = self.bridge
        self.generation[peer] += 1
        self.reselect.discard(peer)
        if (
            peer in self.changing
            or peer in self.listing
            or self.commands[peer]
            or app._debounce_batches.get(peer)
            or peer in app._foreground
            or peer in app._busy_peers
            or any(k[0] == peer and not task.done() for k, task in app._interrupt_tasks.items())
            or any(
                key[0] == peer and turn.dispatch and not turn.dispatch.done()
                for key, turn in app._pending_orca.items()
            )
        ):
            await send(peer, BUSY)
            return
        self.changing.add(peer)
        try:
            # The watcher also holds this lock through the last outbound segment.
            async with app._peer_lock(peer):
                try:
                    catalog = await self._catalog(peer)
                except ModelConflict:
                    await send(peer, PAUSED)
                    return
                except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
                    await send(peer, UNAVAILABLE)
                    return
                try:
                    target, prompt = catalog.select(args[1], stamp.bot_menu)
                except ValueError as error:
                    await send(peer, str(error))
                    return
                try:
                    refusal = await self.leave_refusal(peer, catalog)
                except ModelUnavailable as error:
                    refusal = RESTORE if error.stage == "ownership" else RETRY
                except ModelConflict as error:
                    refusal = str(error)
                except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
                    refusal = RESTORE
                if refusal:
                    await send(peer, refusal)
                    return
                changed = target != self.store.active(peer, catalog)
                try:
                    route, state, spec = self.store.stage(peer, target, catalog)
                    with use(target):
                        sid = state["sessions"].get(spec.key)
                        locked = state.get("model_paused") or state.get("model_retry")
                        if locked and not sid:
                            raise RouteError(PAUSED)
                        # Keep ownership contradictions typed, including the
                        # global show fallback for an absent roster entry.
                        if sid and not locked:
                            saved = state.get("model_bindings", {}).get(spec.key, {})
                            existing = await owned_chat(
                                self.cli, sid, check_missing=True, agent=spec.agent,
                                expected_pane=saved.get("native_sid"),
                            )
                            if existing is None:
                                sid = None
                        launched = not sid
                        if launched:
                            spec = self.store.launch_spec(spec)
                            sid = await app._create_session(spec)
                            if spec.key == "default" and target.id != route["original"]:
                                route["others"][target.id]["agent"] = spec.agent
                            self.store.bind(state, spec.key, sid)
                            state.get("model_bindings", {}).pop(spec.key, None)
                            state["pending_handoff_from"] = None
                    # Launch and rename can be slow. Revalidate the exact same
                    # Bot before committing, even for a switch without text.
                    if target not in (await self._catalog(peer)).choices:
                        raise RouteError(UNAVAILABLE)
                    with use(target):
                        _, binding = await self.inspect_model(state, spec, sid, fresh=launched)
                        state.setdefault("model_bindings", {})[spec.key] = binding
                        if state.pop("model_retry", None) or state.get("model_paused"):
                            state["pending_handoff_from"] = None
                    if app._stopping:
                        return
                    if changed:
                        route["unconfirmed"] = True
                    self.store.commit(peer, route, state)
                    self._changed(peer)
                except ModelUnavailable as error:
                    if not changed and self.store.peer(peer)["sessions"].get(spec.key) == sid:
                        self.defer(peer, spec, sid, error)
                        await send(peer, PAUSED if state.get("model_paused") else RETRY)
                    else:
                        await send(peer, MODEL_REFUSED)
                    return
                except (ModelConflict, IdentityMismatch) as error:
                    if not changed:
                        self.pause(peer, error.stage if isinstance(error, ModelConflict) else "ownership")
                        await send(peer, PAUSED)
                    else:
                        await send(
                            peer,
                            "目标 Bot 的会话无法核实，已保留原选择，首句未发送。请在 Orca 恢复目标模型或关闭该会话后重试 /bot。",
                        )
                    return
                except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
                    await send(peer, "无法切换 Bot，已保留原选择，首句未发送。请发 /bot 重试。")
                    return
                if changed:
                    self.invalidate_models(peer)
                    app._reset_bot_cache(peer)
                verb = "已切换到" if changed else "当前已是"
                notice = f"{verb} {display_name(target.name)} · {spec.label}（{spec.agent}）"
                if state.get("model_paused"):
                    notice += "\n" + PAUSED
                    prompt = ""
                await send(peer, notice)
                self.store.confirmed(peer)
                if prompt:
                    first = replace(event, text=prompt, pinned=(target, spec.key, sid))
                    await app._enqueue_turn(first, interrupt=False)
        finally:
            self.changing.discard(peer)
