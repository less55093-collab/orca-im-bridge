"""Shared phone commands. Catalog reads never launch or change a bridge chat."""

from __future__ import annotations

import asyncio
import re
import time
from collections import Counter
from dataclasses import dataclass, replace

from .config import ModelSpec, deadline, effort_id, id_token, model_id, resolve
from .delivery import deliver_menu
from .orca import ORCA_MISSING_AGENT_CODES, _orca_error_code

WELCOME = """✅ 已成功接入 Orca Bot，可直接发图片或文件
/bot 看 Bot，/b 2 切到第 2 个
/model 看模型，/m 2 切到第 2 个
/new 开新对话，/compact 压缩上下文
/clear 清空上下文，/status 看状态
随时发 /help 查看完整指令"""

HELP = """可以直接发消息、图片或文件。
/bot 或 /b 查看本机 Bot，标出当前选择
/bot 序号 或 /bot 名称 切换，可接问题
例如 /b 2 整理一下，或 /bot "工作 助手" 你好
序号先看列表，10 分钟有效。切回可续聊。
/model 或 /m 按智能体查看模型
/model 序号 或 /model 名称 切换，后面可接问题
例如 /m 2 帮我总结一下
/model agent:model[:effort] 按智能体、模型和可选等级切换
模型 ID 自带冒号、方括号等符号时，请用序号或预设名
/new [序号或名称] [首句] 开新对话
/compact [说明] 压缩上下文，部分智能体支持附加说明
/clear 清空上下文，保留模型和会话 ID
/status 看会话状态
/help 再看这些指令"""

MENU_TTL = 600
PER_AGENT = 4
MAX_CHOICES = 12
MAX_PROBES = 4
CATALOG_TIMEOUT = 8


def _label(value, fallback):
    def clean(text):
        return " ".join(re.sub(r"[#*`~|\[\]<>]|←\s*当前", "", text).split())

    value = clean(value if isinstance(value, str) else "") or clean(fallback)
    return value if len(value) <= 36 else value[:35] + "…"


def _title(spec, row):
    # Orca display labels may omit a window qualifier. Keep it visible even
    # if a long label is shortened. Identity always uses the unmodified ID.
    pattern = r"\[[0-9]+[kKmM]\]$"
    window = re.search(pattern, row.get("resolvedModel") or "") or re.search(pattern, spec.model)
    if window:
        suffix = window[0]
        label = row.get("label")
        if isinstance(label, str):
            label = label.removesuffix(suffix)
        name = _label(label, spec.model.removesuffix(suffix)) + suffix
    else:
        name = _label(row.get("label"), spec.model or "默认模型")
    effort = spec.effort
    if effort:
        level = "XHigh" if effort.casefold() == "xhigh" else _label(effort, "")[:12].capitalize()
        name += f" ({level})"
    return name


@dataclass(frozen=True)
class Choice:
    """The advertised model can be more specific than its saved chat alias."""

    spec: ModelSpec
    resolved_model: str
    reported_sid: str

    def matches(self, sid, model, effort):
        if not self.spec.model:
            return True
        if not model:
            # Some providers expose no live options. A previously reported
            # model disappearing from the very same session is not a match.
            return sid != self.reported_sid
        return model in (self.spec.model, self.resolved_model) and (
            not self.spec.effort or not effort or effort == self.spec.effort
        )


class IdentityMismatch(ValueError):
    """A positive contradiction, as opposed to missing evidence."""


class IdentityCheck:
    """Scan all echoes before deciding that a response is merely incomplete."""

    def __init__(self):
        self.incomplete = False

    def expect(self, row, field, expected):
        # Optional echoes can be omitted, but an empty echo proves nothing.
        if not isinstance(row, dict):
            self.incomplete = True
            return
        value = row.get(field, expected)
        if not isinstance(value, str) or not value.strip():
            self.incomplete = True
        elif value != expected:
            raise IdentityMismatch(field)

    def finish(self):
        if self.incomplete:
            raise ValueError("Incomplete identity")


async def _resolved_alias(cli, worktree, spec, live):
    """Only an unambiguous, local provider mapping can prove a typed alias."""
    response = await cli(
        "agent", "models", "--agent", spec.agent, "--worktree", worktree,
        timeout=CATALOG_TIMEOUT, allow_error_json=True,
    )
    result = response.get("result") or {}
    if response.get("ok") is not True:
        raise ValueError("Incomplete model catalog")
    check = IdentityCheck()
    check.expect(result, "agent", spec.agent)
    check.expect(result, "worktreeId", worktree)
    check.finish()
    if result.get("truncated") or not result.get("models") or not isinstance(result["models"], list):
        raise ValueError("Invalid model catalog")
    rows = [row for row in result["models"] if row.get("id") == spec.model]
    if len(rows) > 1 or (rows and "resolvedModel" in rows[0] and not model_id(rows[0]["resolvedModel"])):
        raise ValueError("Ambiguous model alias")
    return (
        len(rows) == 1
        and rows[0].get("available") is not False
        and rows[0].get("enabled") is not False
        and model_id(rows[0].get("resolvedModel")) == live
    )


async def verify_model(cli, native, worktree, sid, pane, spec, saved, choice=None, *, bot_id=None):
    """Check both the saved request and the option shown to the phone.

    Persist only identities. Never authorize a different live model because
    the same logical chat, native pane or agent happened to survive.
    """
    try:
        spec.validate_target()
    except ValueError:
        raise IdentityMismatch("preset") from None
    request = [spec.agent, spec.model, spec.effort]
    if saved and saved["request"] != request:
        raise IdentityMismatch("preset")
    options = await native("agentSession.options", {"sessionId": pane}, timeout=5)
    if options.get("ok", True) is not True:
        raise ValueError("Unconfirmed options")
    check = IdentityCheck()
    for row in (options, options.get("current") or {}):
        check.expect(row, "sessionId", pane)
        if bot_id:
            check.expect(row, "botId", bot_id)
        check.expect(row, "orcaSessionId", sid)
        check.expect(row, "agent", spec.agent)
        check.expect(row, "worktreeId", worktree)
    live = options.get("current")
    if live is None and "current" not in options and isinstance(options.get("conversationCommands"), list):
        # Older adapters expose conversation commands but no live options.
        live = {}
    if not isinstance(live, dict):
        raise ValueError("Missing live options")
    model = model_id(live.get("model")) or None
    effort = effort_id(live.get("effort")) or None
    pinned = saved and saved.get("effort")
    if model and saved and saved["model"] and model != saved["model"]:
        raise IdentityMismatch("model")
    if choice and (choice.spec.agent != spec.agent or (model and not choice.matches(sid, model, effort))):
        raise IdentityMismatch("menu")
    if effort and any(level and level != effort for level in (spec.effort, pinned, choice and choice.spec.effort)):
        raise IdentityMismatch("effort")
    if spec.model and model and model != spec.model and not (saved and saved["model"] == model):
        # A numbered selection is bound to the receipt, never a later catalog.
        if choice and choice.spec.model == spec.model:
            if choice.resolved_model != model:
                raise IdentityMismatch("alias")
        elif not await _resolved_alias(cli, worktree, spec, model):
            raise IdentityMismatch("alias")
    check.finish()
    if not model and (
        "current" in options or (saved and saved["model"]) or (choice and choice.reported_sid == sid)
    ):
        raise ValueError("Unconfirmed agent or model")
    if live.get("effort") not in (None, "") and not effort:
        raise ValueError("Invalid live effort")
    binding = {"sid": sid, "request": request, "model": model}
    # Orca may expose an Antigravity family and level as separate fields.
    # Pin a reported level even for a Bot default. Never derive it from the ID.
    expected = spec.effort or (choice and choice.spec.effort)
    if not effort and (pinned or (model and spec.agent == "antigravity" and expected)):
        raise ValueError("Unconfirmed effort")
    if effort:
        binding["effort"] = effort
    return binding


@dataclass(frozen=True)
class Menu:
    text: str
    choices: tuple[Choice, ...]
    # The current chat may be keyed by an alias or unnamed agent default.
    current: ModelSpec
    sid: str
    current_number: int | None


async def _current(bridge, cli, native, active, sid):
    if sid:
        try:
            async with deadline(9):
                show = await cli("agent", "show", f"orca_session_id:{sid}", timeout=5)
                target = show["result"]
                native_id = bridge._native_session_id(sid, target)
                options = await native("agentSession.options", {"sessionId": native_id}, timeout=5)
                current = options["current"]
                model = model_id(current.get("model")) if options.get("ok") is not False else ""
                if model:
                    place = (target.get("places") or [{}])[0]
                    agent = id_token(place.get("agent")) or active.agent
                    return replace(
                        active, agent=agent, model=model, effort=effort_id(current.get("effort")) or None
                    )
        except Exception:
            # Unknown session state must not prevent switching away from it.
            pass
    return active


async def _catalog(cli, worktree, active):
    scope = ("--worktree", worktree) if worktree else ()
    try:
        response = await cli("agent", "installed", *scope, timeout=5)
        agents = response["result"]["agents"]
        if response.get("ok") is not True or not isinstance(agents, list):
            return None, False
    except Exception:
        return None, False

    installed = {}
    for row in agents:
        if not isinstance(row, dict) or not (agent := id_token(row.get("id"))):
            continue
        if any(row.get(k) is False for k in ("installed", "enabled", "available")):
            continue
        installed[agent] = _label(row.get("name"), agent)
    order = sorted(installed, key=lambda a: (a != active.agent, installed[a].casefold(), a))
    slots = asyncio.Semaphore(MAX_PROBES)

    async def models(agent):
        async with slots:
            try:
                response = await cli(
                    "agent", "models", "--agent", agent, *scope,
                    timeout=CATALOG_TIMEOUT, allow_error_json=True,
                )
                code = _orca_error_code(response)
                if code in ORCA_MISSING_AGENT_CODES or code in {
                    "agent_disabled", "agent_unavailable", "agent_not_installed", "not_authenticated",
                }:
                    return None
                if code == "capability_unsupported":
                    return None, False  # Launchable, but only without --model.
                result = response["result"]
                rows = result["models"]
                if (
                    response.get("ok") is True
                    and result.get("agent", agent) == agent
                    and isinstance(rows, list)
                ):
                    # A launch ID must identify a single row. In particular,
                    # two mappings to different full IDs cannot share a number.
                    ids = Counter(model_id(row.get("id")) for row in rows if isinstance(row, dict))
                    valid = [
                        row for row in rows
                        if isinstance(row, dict) and model_id(row.get("id")) and ids[row["id"]] == 1
                        and (row.get("resolvedModel") is None or model_id(row["resolvedModel"]))
                        and (row.get("defaultEffort") in (None, "") or effort_id(row["defaultEffort"]))
                        and row.get("available") is not False and row.get("enabled") is not False
                    ]
                    return valid, not valid
            except Exception:
                pass
            return [], True

    selected = order[:MAX_CHOICES]
    tasks = [asyncio.create_task(models(agent)) for agent in selected]
    try:
        if tasks:
            await asyncio.wait(tasks, timeout=CATALOG_TIMEOUT)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    catalog = {}
    for agent, task in zip(selected, tasks):
        result = ([], True) if task.cancelled() else task.result()
        if result is not None:
            catalog[agent] = (installed[agent], *result)
    return catalog, len(order) > MAX_CHOICES


def _selection(agent, model, effort, presets):
    for spec in presets:
        if (spec.agent, spec.model, spec.effort) == (agent, model, effort):
            return spec
    # Keep existing keys stable. Non-command IDs are restored from the
    # structured saved spec, never by teaching the phone new syntax.
    opaque = (model and not id_token(model)) or (effort and not id_token(effort))
    separator = "::" if opaque else ":"
    key = f"{agent}{separator}{model}" + (f"{separator}{effort}" if effort else "")
    return ModelSpec(key, agent, model, effort, model or f"{agent} 默认模型")


def _group(agent, rows, current, presets):
    if rows is None:
        # Even when options reports the running model, launch only by agent.
        return [(_selection(agent, "", None, presets), "默认模型")]

    # Preserve provider order within each priority. Alias IDs can point to
    # the same resolved model, e.g. a moving alias and a fixed release.
    default = next((r for r in rows if r.get("isDefault") is True), {})
    entries = {}

    def add(row, model, effort=None):
        identity = model_id(row.get("resolvedModel")) or model
        if identity not in entries:
            # Pin any advertised launch default to the effort in this menu.
            level = effort or effort_id(row.get("defaultEffort")) or None
            spec = _selection(agent, model, level, presets)
            entries[identity] = (spec, _title(spec, row))

    if agent == current.agent:
        row = next((r for r in rows if current.model in (r["id"], r.get("resolvedModel"))), {})
        if not current.model:
            row = default
        model = current.model or row.get("id", "")
        add(row, model, current.effort)
    if default:
        add(default, default["id"])
    for row in rows:
        add(row, row["id"])
        if len(entries) > PER_AGENT:  # One extra entry signals truncation.
            break
    if not entries:
        add({}, "")
    return list(entries.values())


def render(active, sid, current, catalog, truncated, presets):
    partial = catalog is None
    if catalog is None:
        catalog = {current.agent: (_label(current.agent, "当前智能体"), [], True)}
    title = _title(current, {})
    name = _label(current.agent, "当前智能体")
    groups = {}
    for agent, (label, rows, failed) in catalog.items():
        entries = _group(agent, rows, current, presets)
        if agent == current.agent:
            name = label
            if rows is not None:
                title = entries[0][1]
        groups[agent] = entries
        partial |= failed
    header = f"当前会话：{name} · {title}"
    if not sid:
        header += "（尚未创建）"
    elif current is active:
        header += "（按配置显示）"
    lines = [header]
    choices = []
    current_number = None
    # Reserve space for every group before giving an agent more rows.
    remaining = MAX_CHOICES
    for index, (agent, entries) in enumerate(groups.items()):
        limit = min(PER_AGENT, remaining // (len(groups) - index))
        truncated |= len(entries) > limit
        lines.extend(("", f"【{catalog[agent][0]}】"))
        for offset, (spec, title) in enumerate(entries[:limit]):
            rows = catalog[agent][1] or []
            resolved = next((model_id(r.get("resolvedModel")) for r in rows if r["id"] == spec.model), "")
            marked = not offset and agent == current.agent
            reported = sid if marked and current is not active else ""
            choices.append(Choice(spec, resolved, reported))
            marker = ""
            if marked:
                current_number = len(choices)
                marker = " ← 当前"
            lines.append(f"{len(choices)}. {title}{marker}")
            remaining -= 1
    lines.append("")
    if partial:
        lines.append("部分目录暂不可用，仅列当前或已检测到的选项。")
    if not choices:
        lines.append("未检测到可用智能体，请在 Orca 检查设置。")
    else:
        lines.append("发 /model 序号 或 /model 名称 切换，可接问题（如 /m 1）")
    lines.append(("仅列精选，" if truncated else "") + "可用 /model agent:model[:effort] 直切")
    return Menu("\n".join(lines), tuple(choices), active, sid, current_number)


class ModelMenu:
    """One instance per channel. Only a delivered menu replaces its peer's numbers."""

    def __init__(self, bridge, cli, native, worktree, presets, lookup, *, bot):
        self.bot = bot
        self.bridge = bridge
        self.cli, self.native = cli, native
        self.worktree = worktree
        self.presets, self.lookup = presets, lookup
        self.shown = {}
        self.locks = {}
        self.incomplete = set()

    async def _read(self, peer):
        active = self.bridge.store.get_active_spec(peer)
        state = self.bridge.store.peer(peer)
        sid = state["sessions"].get(active.key, "")
        if sid and not await self.bridge._session_is_alive(sid):
            sid = ""
        current, (catalog, truncated) = await asyncio.gather(
            _current(self.bridge, self.cli, self.native, active, sid),
            _catalog(self.cli, self.worktree, active),
        )
        menu = render(active, sid, current, catalog, truncated, self.presets)
        if state.get("model_paused"):
            menu = replace(menu, text="转发已暂停。请核对后选模型，或发 /new 序号 新建。\n" + menu.text)
        elif state.get("model_retry"):
            menu = replace(menu, text="模型会话待复查，请发 /status 确认后重发。\n" + menu.text)
        return menu

    async def show(self, peer, send):
        async with self.locks.setdefault(peer, asyncio.Lock()):
            menu = await self._read(peer)
            self.incomplete.add(peer)
            self.shown.pop(peer, None)
            await deliver_menu(send, peer, menu.text)
            self.shown[peer] = (time.monotonic(), menu)
            self.incomplete.discard(peer)

    async def select(self, peer, token, send, *, expected, allow_first, force_new=False):
        if not token.isdecimal() or (allow_first and expected is None and token in self.lookup):
            spec = resolve(token, self.lookup)
            if not spec:
                await send(peer, "未识别的模型，请发 /model 查看列表，或用 agent:model[:effort]。")
            return spec, None
        async with self.locks.setdefault(peer, asyncio.Lock()):
            if (
                peer in self.incomplete
                or expected is not self.shown.get(peer)
                or (expected is None and not allow_first)
            ):
                await send(peer, "模型列表已变化或未完整送达，请重新发 /model 刷新序号。")
                return None, None
            if expected is not None:
                when, menu = expected
                if time.monotonic() - when >= MENU_TTL:
                    await send(peer, "序号已过期，请重新发 /model 查看。")
                    return None, None
            else:
                menu = await self._read(peer)
            number = int(token) if len(token) <= 3 else 0
            if not 1 <= number <= len(menu.choices):
                await send(peer, "序号超出范围，请发 /model 查看可用序号。")
                return None, None
            choice = menu.choices[number - 1]
            spec = choice.spec
            if (
                not force_new
                and number == menu.current_number
                and menu.sid
                and spec.agent == menu.current.agent
                and self.bridge.store.launch_spec(menu.current) == menu.current
                and self.bridge.store.peer(peer)["sessions"].get(menu.current.key) == menu.sid
            ):
                # Verification happens under the same lock as all other
                # selections, even for named choices and desktop commands.
                return menu.current, choice
            # Agent-only choices can map to "default". Pin the displayed
            # agent instead of letting a later launch substitute the Bot default.
            if self.bridge.store.launch_spec(spec) != spec:
                spec = _selection(spec.agent, spec.model, spec.effort, ())
            return spec, choice
