"""Manage only this package's per-Bot user agents."""

import os
import plistlib
import re
import subprocess
import sys
from pathlib import Path

from .config import atomic


def label(cfg):
    slug, channel = cfg["bot_slug"], cfg["channel"]
    if channel not in ("weixin", "qq") or not re.fullmatch("[a-z0-9][a-z0-9_-]*", slug):
        raise ValueError("Invalid service identity")
    return f"com.orca.{slug}.im-bridge.{channel}"


def render(cfg):
    root = Path(cfg["data_dir"])
    return plistlib.dumps(
        dict(
            Label=label(cfg),
            ProgramArguments=[
                sys.executable,
                "-B",
                "-m",
                "orca_im_bridge",
                cfg["channel"],
                "run",
                "--config",
                str(root / "config.json"),
            ],
            WorkingDirectory=str(root),
            RunAtLoad=True,
            KeepAlive=True,
            ThrottleInterval=15,
            EnvironmentVariables={"PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"},
            StandardOutPath=str(root / "logs/bridge.log"),
            StandardErrorPath=str(root / "logs/bridge.error.log"),
            Umask=0o077,
        )
    )


def service(action, cfg):
    if sys.platform != "darwin":
        raise RuntimeError("LaunchAgents require macOS")
    domain = f"gui/{os.getuid()}"
    target = domain + "/" + label(cfg)
    path = Path.home() / "Library/LaunchAgents" / (label(cfg) + ".plist")

    def ctl(*args, probe=False):
        return subprocess.run(["/bin/launchctl", *args], check=not probe, capture_output=probe).returncode

    if action == "status":
        return ctl("print", target)
    if path.is_symlink():
        raise ValueError("Refusing a symlinked LaunchAgent")
    if path.exists():
        old = plistlib.loads(path.read_bytes())
        if old.get("Label") != label(cfg) or old["ProgramArguments"][-1] != str(
            Path(cfg["data_dir"]) / "config.json"
        ):
            raise ValueError("Existing service uses another data directory")
    active = ctl("print", target, probe=True) == 0
    if active and not path.exists():
        raise ValueError("Refusing to replace an unmanaged service")
    if action == "install":
        path.parent.mkdir(parents=True, exist_ok=True)
        atomic(path, render(cfg))
    if active and action in ("install", "stop", "uninstall"):
        ctl("bootout", target)
    if action == "uninstall":
        path.unlink(missing_ok=True)
    elif action == "install" or (not active and action in ("start", "restart")):
        ctl("bootstrap", domain, str(path))
    elif active and action in ("start", "restart"):
        ctl("kickstart", *(["-k"] if action == "restart" else []), target)
    return 0
