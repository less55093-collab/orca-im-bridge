"""Manage only this package's per-Bot user agents."""

import os
import plistlib
import re
import subprocess
import sys
import time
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
                "-I",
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
            StandardOutPath="/dev/null",
            StandardErrorPath=str(root / "logs/launchd.stderr.log"),
            Umask=0o077,
        )
    )


def ctl(*args, probe=False):
    return subprocess.run(["/bin/launchctl", *args], check=not probe, capture_output=probe).returncode


def inspect_service(cfg):
    domain = f"gui/{os.getuid()}"
    target = domain + "/" + label(cfg)
    path = Path.home() / "Library/LaunchAgents" / (label(cfg) + ".plist")
    if path.is_symlink():
        raise ValueError("Refusing linked LaunchAgent")
    if path.exists():
        old = plistlib.loads(path.read_bytes())
        args = old.get("ProgramArguments") or []
        if (
            old.get("Label") != label(cfg)
            or not isinstance(args, list)
            or not args
            or args[-1] != str(Path(cfg["data_dir"]) / "config.json")
        ):
            raise ValueError("Existing service uses another data directory")
    active = ctl("print", target, probe=True) == 0
    if active and not path.is_file():
        raise ValueError("Refusing to replace an unmanaged service")
    return domain, target, path, active


def service(action, cfg):
    if sys.platform != "darwin":
        raise RuntimeError("LaunchAgents require macOS")
    domain, target, path, active = inspect_service(cfg)
    if action == "status":
        return ctl("print", target)
    if action in ("start", "restart") and not path.is_file():
        raise RuntimeError("Service not installed. Run service install first")
    if active and action in ("install", "stop", "uninstall", "restart"):
        ctl("bootout", target)
        for _ in range(40):
            if ctl("print", target, probe=True):
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("Timed out waiting for service to stop")
        active = False
    if action == "install":
        path.parent.mkdir(parents=True, exist_ok=True)
        atomic(path, render(cfg))
    if action == "uninstall":
        path.unlink(missing_ok=True)
    elif action in ("install", "start", "restart") and not active:
        for attempt in range(3):
            try:
                ctl("bootstrap", domain, str(path))
                break
            except subprocess.CalledProcessError as exc:
                if exc.returncode != 5 or attempt == 2:
                    raise
                time.sleep(0.4 * (attempt + 1))
    elif action == "start":
        ctl("kickstart", target)
    return 0
