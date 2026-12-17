"""Shared on-disk format, model selection and private filesystem primitives."""

from __future__ import annotations

import asyncio
import json
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path

from .privacy import check, linked, restrict

TIMEOUT_ERRORS = (asyncio.TimeoutError, TimeoutError)

try:
    from asyncio import timeout as deadline  # noqa: F401
except ImportError:  # Python 3.10
    from contextlib import asynccontextmanager

    from async_timeout import timeout

    @asynccontextmanager
    async def deadline(seconds):
        try:
            async with timeout(seconds):
                yield
        except asyncio.TimeoutError as exc:
            raise TimeoutError from exc


def id_token(value):
    """A single command component, agent ID or effort, without separators."""
    return value if isinstance(value, str) and re.fullmatch(r"[\w][\w./+-]{0,199}", value) else ""


def model_id(value):
    """A complete model ID from Orca or a preset. Preserve every component."""
    if not isinstance(value, str) or not 1 <= len(value) <= 200:
        return ""
    return value if re.fullmatch(r"[\w][\w./+-]*(?::[\w][\w./+-]*)*", value) else ""


@dataclass(frozen=True)
class ModelSpec:
    key: str
    agent: str
    model: str = ""
    effort: str | None = None
    label: str = ""
    aliases: tuple[str, ...] = ()

    def __post_init__(self):
        if self.model != "" and not model_id(self.model):
            raise ValueError("Invalid model ID")
        if self.effort not in (None, "") and not id_token(self.effort):
            raise ValueError("Invalid effort")


def runtime(channel):
    # Module defaults for embedded controllers. CLI always configures before run.
    return dict(
        channel=channel,
        bot_name="Bot",
        bot_home=str(Path.cwd()),
        worktree_id="",
        default_agent="codex",
        orca_bin="orca",
        data_dir=str(Path.home() / ".orca-im" / channel),
    )


def resolve(raw, presets):
    token = raw.strip()
    if token.lower() in presets:
        return presets[token.lower()]
    parts = token.split(":")
    if len(parts) in (2, 3) and all(id_token(part) for part in parts):
        return ModelSpec(token, parts[0], parts[1], parts[2] if len(parts) == 3 else None, token)
    return None


def model_map(cfg):
    specs = [ModelSpec("default", cfg["default_agent"], label="Bot default")]
    for row in cfg.get("models", [{"key": a, "agent": a} for a in ("claude", "codex", "gemini")]):
        key = row["key"]
        model, effort = row.get("model"), row.get("effort")
        if effort and not model:
            raise ValueError("effort requires model")
        specs.append(
            ModelSpec(
                key,
                row["agent"],
                "" if model is None else model,
                effort,
                row.get("label") or key,
                tuple(row.get("aliases", ())),
            )
        )
    lookup = {}
    for spec in specs:
        for name in (spec.key, *spec.aliases):
            if not re.fullmatch(r"[\w.-]+", name) or name.lower() in lookup:
                raise ValueError("Invalid or duplicate preset or alias")
            lookup[name.lower()] = spec
    selected = resolve(cfg.get("default_model", "default"), lookup)
    if not selected:
        raise ValueError("Invalid default_model")
    lookup[selected.key] = selected
    return tuple(specs), lookup


def private_dir(path):
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    info = path.lstat()
    if linked(info) or not stat.S_ISDIR(info.st_mode) or (os.name != "nt" and info.st_uid != os.getuid()):
        raise ValueError("Expected owned private directory")
    restrict(path, 0o700)


def prepare(root):
    root = root.resolve()
    if root == root.parent or root == Path.home().resolve():
        raise ValueError("Choose a dedicated data directory")
    for child in ("", "state", "logs", "cache", "outbox"):
        private_dir(root / child)


def atomic(path, data, mode=0o600):
    fd, name = tempfile.mkstemp(dir=path.parent, prefix="." + path.name + ".")
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        restrict(Path(name), mode)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def save(path, cfg):
    private_dir(path.parent)
    atomic(path, (json.dumps(cfg, ensure_ascii=False, indent=2) + "\n").encode())


def load(path, channel, *, env=True):
    for target, mode, kind in [(path.parent, 0o700, stat.S_ISDIR), (path, 0o600, stat.S_ISREG)]:
        check(target.lstat(), mode, kind)
    cfg = json.loads(path.read_bytes())
    if (
        cfg["channel"] != channel
        or path.name != "config.json"
        or Path(cfg["data_dir"]).resolve() != path.parent.resolve()
    ):
        raise ValueError("Configuration path/channel mismatch")
    cfg["data_dir"] = str(path.parent.resolve())
    if env:
        for key in ("owner_name", "default_agent", "default_model", "orca_bin"):
            if value := os.getenv("ORCA_IM_" + key.upper()):
                cfg[key] = value
    model_map(cfg)
    return cfg
