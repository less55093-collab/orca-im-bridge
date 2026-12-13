"""Shared on-disk format, model selection and private filesystem primitives."""

from __future__ import annotations

import json
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path

try:
    from asyncio import timeout as deadline  # noqa: F401
except ImportError:  # Python 3.10
    import asyncio
    from contextlib import asynccontextmanager

    from async_timeout import timeout

    @asynccontextmanager
    async def deadline(seconds):
        try:
            async with timeout(seconds):
                yield
        except asyncio.TimeoutError as exc:
            raise TimeoutError from exc


@dataclass(frozen=True)
class ModelSpec:
    key: str
    agent: str
    model: str = ""
    effort: str | None = None
    label: str = ""
    aliases: tuple[str, ...] = ()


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
    if len(parts) in (2, 3) and all(re.fullmatch(r"[\w][\w./+-]*", p) for p in parts):
        return ModelSpec(token, parts[0], parts[1], parts[2] if len(parts) == 3 else None, token)
    return None


def model_map(cfg):
    specs = [ModelSpec("default", cfg["default_agent"], label="Bot default")]
    for row in cfg.get("models", [{"key": a, "agent": a} for a in ("claude", "codex", "gemini")]):
        key = row["key"]
        specs.append(
            ModelSpec(
                key,
                row["agent"],
                row.get("model") or "",
                row.get("effort"),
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
    if info.st_uid != os.getuid() or not stat.S_ISDIR(info.st_mode):
        raise ValueError("Expected an owned private directory")
    path.chmod(0o700)
    if stat.S_IMODE(path.stat().st_mode) != 0o700:
        raise ValueError("Cannot secure directory")


def prepare(root):
    if root in {Path.home(), Path("/"), Path.cwd()}:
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
        os.chmod(name, mode)
        if stat.S_IMODE(os.stat(name).st_mode) != mode:
            raise ValueError("Cannot secure file")
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def save(path, cfg):
    private_dir(path.parent)
    atomic(path, (json.dumps(cfg, ensure_ascii=False, indent=2) + "\n").encode())


def load(path, channel, *, env=True):
    for target, mode, kind in [(path.parent, 0o700, stat.S_ISDIR), (path, 0o600, stat.S_ISREG)]:
        info = target.lstat()
        if not kind(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != mode:
            raise ValueError("Unsafe configuration permissions (expected directory 0700 and file 0600)")
    cfg = json.loads(path.read_text())
    if cfg["channel"] != channel or path.name != "config.json" or Path(cfg["data_dir"]) != path.parent:
        raise ValueError("Configuration path/channel mismatch")
    if env:
        for key in ("owner_name", "default_agent", "default_model", "orca_bin"):
            if value := os.getenv("ORCA_IM_" + key.upper()):
                cfg[key] = value
    model_map(cfg)
    return cfg
