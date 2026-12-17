"""Resolve an Orca Bot to its own home workspace, never an arbitrary project."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from .orca import creation_flags


def local_host(row):
    # bot list includes paired computers even with --environment local.
    return (
        row.get("server") is None
        and row.get("hostId", "local") == "local"
        and row.get("isLocal", True) is True
        and not any(
            row.get(k)
            for k in (
                "remote",
                "isRemote",
                "on",
                "onClient",
                "onServer",
                "serverId",
                "clientId",
                "paired",
                "hostName",
            )
        )
    )


def find_orca():
    binary = next(
        (
            found
            for cmd in [os.getenv("ORCA_IM_ORCA_BIN"), os.getenv("ORCA_CLI_COMMAND"), "orca"]
            if cmd and (found := shutil.which(cmd))
        ),
        None,
    )
    if not binary and sys.platform == "win32":
        for root in [
            Path(os.getenv("LOCALAPPDATA", Path.home() / "AppData/Local")) / "Programs",
            Path(os.getenv("ProgramFiles", "C:/Program Files")),
        ]:
            for name in ["orca.exe", "orca.cmd"]:
                candidate = root / "Orca/resources/bin" / name
                if candidate.is_file():
                    binary = str(candidate)
                    break
            if binary:
                break
    if not binary:
        for root in (Path("/Applications"), Path.home() / "Applications"):
            binary = shutil.which(str(root / "Orca.app/Contents/Resources/bin/orca"))
            if binary:
                break
    if not binary:
        raise RuntimeError("Orca CLI not found")

    return str(Path(binary).resolve())


def discover(bot=None, cwd=None):
    binary = find_orca()

    def query(*args):
        try:
            raw = subprocess.check_output(
                [binary, *args, "--json"], timeout=30, creationflags=creation_flags()
            )
        except subprocess.CalledProcessError as error:
            if not error.output:
                raise
            raw = error.output
        response = json.loads(raw)
        if response.get("ok") is False:
            code = (response.get("error") or {}).get("code", "unknown")
            raise RuntimeError(
                f"Orca CLI returned {code}. Check that the desktop app is running for this user"
            )
        return response["result"]

    bots = [row for row in query("bot", "list", "--environment", "local")["bots"] if local_host(row)]
    result = query("worktree", "ps", "--limit", "500", "--environment", "local")
    if result.get("truncated"):
        raise ValueError("Orca worktree list truncated at 500; cannot verify Bot home")
    trees = result["worktrees"]
    local = (cwd or Path.cwd()) / "bot.json"
    if bot:
        matches = [b for b in bots if b["name"].casefold() == bot.casefold()]
    else:
        matches = [b for b in bots if b.get("self")]
        if not matches and local.is_file():
            info = json.loads(local.read_bytes())
            matches = [
                b
                for b in bots
                if (b.get("id") == info["id"] if info.get("id") else b["name"] == info.get("name"))
            ]
        if not matches and len(bots) == 1 and not local.is_file():
            matches = bots
    if len(matches) != 1:
        raise ValueError("Cannot uniquely select Bot. Specify --bot NAME")
    selected = matches[0]
    homes = [
        t
        for t in trees
        if t.get("bot") == selected["name"]
        and t.get("botHome")
        and local_host(t)
        and t.get("botId", selected.get("id")) == selected.get("id")
        and not t.get("isArchived")
    ]
    if len(homes) != 1:
        raise ValueError("No unique local Bot home worktree")
    home = Path(homes[0]["path"])
    slug = home.name.lower()
    if not re.fullmatch("[a-z0-9][a-z0-9_-]*", slug):
        slug = "bot-" + hashlib.sha256(str(home).encode()).hexdigest()[:12]
    return dict(
        bot_name=selected["name"],
        bot_id=selected.get("id"),
        bot_slug=slug,
        bot_home=str(home),
        worktree_id=homes[0]["worktreeId"],
        default_agent=selected["agent"],
        orca_bin=binary,
    )
