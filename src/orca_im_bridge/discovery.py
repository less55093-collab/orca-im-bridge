"""Resolve an Orca Bot to its own home workspace, never an arbitrary project."""

import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path


def discover(bot=None, cwd=None):
    binary = shutil.which(os.getenv("ORCA_CLI_COMMAND") or "orca")
    if not binary:
        for root in (Path("/Applications"), Path.home() / "Applications"):
            binary = shutil.which(str(root / "Orca.app/Contents/Resources/bin/orca"))
            if binary:
                break
    if not binary:
        raise RuntimeError("Orca CLI not found")

    def query(*args):
        raw = subprocess.check_output([binary, *args, "--json"], timeout=30)
        return json.loads(raw)["result"]

    bots = query("bot", "list")["bots"]
    trees = query("worktree", "ps")["worktrees"]
    local = (cwd or Path.cwd()) / "bot.json"
    if bot:
        matches = [b for b in bots if b["name"].casefold() == bot.casefold()]
    else:
        matches = [b for b in bots if b.get("self")]
        if not matches and local.is_file():
            info = json.loads(local.read_text())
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
        and t.get("hostId", "local") == "local"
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
        bot_slug=slug,
        bot_home=str(home),
        worktree_id=homes[0]["worktreeId"],
        default_agent=selected["agent"],
        orca_bin=str(Path(binary).resolve()),
    )
