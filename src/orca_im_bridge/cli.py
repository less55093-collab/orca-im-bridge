"""Public entry point. Credentials are never accepted as literal CLI options."""

import argparse
import asyncio
import fcntl
import getpass
import json
import os
import subprocess
import sys
from pathlib import Path

from . import __version__
from .config import load, prepare, private_dir, save
from .discovery import discover
from .launchd import service
from .skill_installer import install_controller, install_skill

CHANNELS = ("weixin", "qq")


def location(info, channel, directory):
    return (
        Path(directory).expanduser().absolute()
        if directory
        else Path(info["bot_home"]) / "im-bridge" / channel
    )


def qr_options(parser):
    parser.add_argument("--qr-out", type=Path)
    parser.add_argument("--open-qr", action="store_true")


def login(cfg, args):
    from .weixin.ilink import qr_login

    state = Path(cfg["data_dir"]) / "state"
    private_dir(state / "weixin")
    png = (args.qr_out or state / "login-qr.png").expanduser().absolute()
    if png.suffix.lower() != ".png" or png.is_symlink():
        raise ValueError("Use a regular .png path")
    creds = asyncio.run(
        qr_login(
            state / "weixin/accounts",
            qr_out=png,
            open_qr=args.open_qr,
            expected_owner=cfg.get("owner_user_id"),
        )
    )
    if not creds:
        raise RuntimeError("WeChat login expired")
    cfg.update(
        owner_user_id=creds["user_id"],
        allow_from=[creds["user_id"]],
        account_id=creds["account_id"],
        base_url=creds["base_url"],
    )
    save(state.parent / "config.json", cfg)


def qq_setup(cfg, args):
    from .qq.qqbot import validate

    app = args.app_id or cfg.get("app_id") or os.getenv("ORCA_IM_APP_ID")
    if not app:
        raise ValueError("Specify --app-id")
    if cfg.get("app_id", app) != app:
        raise ValueError("Use a fresh directory for a different QQ application")
    if args.app_secret_env:
        secret = os.getenv(args.app_secret_env, "")
    elif args.app_secret_file:
        secret = args.app_secret_file.expanduser().read_text()
    elif args.prompt_secret:
        if not sys.stdin.isatty():
            raise ValueError("--prompt-secret requires a terminal")
        secret = getpass.getpass("AppSecret: ")
    else:
        secret = cfg.get("client_secret") or os.getenv("ORCA_IM_APP_SECRET", "")
    if not secret.strip():
        raise ValueError("Supply --app-secret-env, --app-secret-file or --prompt-secret")
    old = cfg.get("allowed_openid")
    peer = args.openid or old or ""
    if old and peer != old:
        raise ValueError("Cannot change a bound owner in place")
    cfg.update(
        app_id=app,
        client_secret=secret.strip(),
        home_peer=peer,
        allowed_openid=peer,
        allow_from=[peer] if peer else [],
        auto_bind_first_dm=not peer,
    )
    validate(cfg)
    if not peer:
        print(
            "WARNING: First private sender gains Bot access. Keep the QQ bot private until bound.",
            file=sys.stderr,
        )


async def send_test(cfg):
    from .weixin import bridge

    bridge.configure(cfg)
    for _ in range(60):
        try:
            if bridge.SOCKET_PATH.exists() and (await bridge._ipc_call({"action": "status"}, timeout=2)).get(
                "ok"
            ):
                break
        except (OSError, RuntimeError, TimeoutError):
            pass
        await asyncio.sleep(0.5)
    else:
        raise RuntimeError("Service unavailable. Start the daemon before --send-test")
    result = await bridge._ipc_call({"action": "send", "text": "✅ 已成功接入 Orca Bot"})
    if not result.get("ok"):
        raise RuntimeError("Test delivery failed. Send a DM first, then retry via wx-ctl send")
    print("Test message sent")


def setup(args):
    info = discover(args.bot)
    root = location(info, args.channel, args.data_dir)
    path = root / "config.json"
    if not path.exists() and root.exists() and any(root.iterdir()):
        raise ValueError("Use a dedicated empty data directory")
    cfg = load(path, args.channel, env=False) if path.exists() else {}
    if cfg and cfg["bot_home"] != info["bot_home"]:
        raise ValueError("Data directory belongs to a different Bot")
    cfg.update(
        info,
        channel=args.channel,
        data_dir=str(root),
        dm_policy="allowlist",
        group_policy="disabled",
        owner_name=args.owner or cfg.get("owner_name", "主人"),
    )
    cfg.setdefault("default_model", "default")
    cfg.setdefault("models", [{"key": a, "agent": a} for a in ("claude", "codex", "gemini")])
    if args.channel == "qq":
        qq_setup(cfg, args)
    prepare(root)
    if args.channel == "weixin":
        login(cfg, args)
    else:
        # Serialize setup against the gateway's first-sender binding. A live
        # daemon owns this lock until it has stopped processing messages.
        fd = os.open(root / "state/bridge.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError("Stop the QQ service before changing its configuration") from None
            if path.exists():
                latest = load(path, "qq", env=False)
                if latest.get("allowed_openid") and latest["allowed_openid"] != cfg["allowed_openid"]:
                    raise ValueError("QQ owner changed during setup. Retry")
            save(path, cfg)
        finally:
            os.close(fd)
    print("Controller:", install_controller(cfg))
    if args.install_skill:
        print("Skill:", install_skill(cfg))
    if args.install_service:
        service("install", cfg)
    if getattr(args, "send_test", False):
        asyncio.run(send_test(cfg))
    return 0


def channel_main(channel, argv):
    if channel == "qq":
        from .qq import bridge
    else:
        from .weixin import bridge
    options = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    options.add_argument("--config", type=Path, default=os.getenv("ORCA_IM_CONFIG"))
    options.add_argument("--bot")
    opts, rest = options.parse_known_args(argv)
    is_login = channel == "weixin" and rest[:1] == ["login"]
    if is_login:
        qr = argparse.ArgumentParser(prog="orca-im weixin login")
        qr_options(qr)
        args = qr.parse_args(rest[1:])
    elif not rest or "-h" in rest or "--help" in rest:
        print(
            "Options: --config PATH | --bot NAME"
            + ("; also: login [--open-qr] [--qr-out PNG]" if channel == "weixin" else "")
        )
        return bridge.main(rest or ["--help"])
    path = (
        opts.config.expanduser().absolute()
        if opts.config
        else location(discover(opts.bot), channel, None) / "config.json"
    )
    cfg = load(path, channel, env=not is_login)
    if is_login:
        login(cfg, args)
        print("Restart the service to load the new account token.")
        return 0
    if rest[0] == "run":
        prepare(path.parent)
    bridge.configure(cfg)
    return bridge.main(rest)


def dispatch(argv):
    if argv and argv[0] in CHANNELS:
        return channel_main(argv[0], argv[1:])
    parser = argparse.ArgumentParser(prog="orca-im", allow_abbrev=False)
    parser.add_argument("--version", action="version", version=__version__)
    sub = parser.add_subparsers(dest="command", required=True)
    probe = sub.add_parser("discover", help="Identify the current Orca Bot and home workspace")
    probe.add_argument("--bot")
    probe.add_argument("--json", action="store_true")
    services = sub.add_parser("service", help="Manage a user LaunchAgent")
    services.add_argument("action", choices=("install", "start", "stop", "restart", "status", "uninstall"))
    services.add_argument("channel", choices=CHANNELS)
    services.add_argument("--bot")
    services.add_argument("--data-dir")
    setup_commands = sub.add_parser("setup", help="Connect a channel").add_subparsers(
        dest="channel", required=True
    )
    for ch in CHANNELS:
        sub.add_parser(ch, help=f"{ch} controller and daemon")
        p = setup_commands.add_parser(ch, allow_abbrev=False)
        for key in ("bot", "owner", "data-dir"):
            p.add_argument("--" + key)
        for key in ("install-service", "install-skill"):
            p.add_argument("--" + key, action="store_true")
        if ch == "weixin":
            qr_options(p)
            p.add_argument("--send-test", action="store_true")
        else:
            p.add_argument("--app-id")
            p.add_argument("--openid", help="Omit to authorize the first DM sender")
            group = p.add_mutually_exclusive_group()
            group.add_argument("--app-secret-env")
            group.add_argument("--app-secret-file", type=Path)
            group.add_argument("--prompt-secret", action="store_true")
    args = parser.parse_args(argv)
    if args.command == "setup":
        return setup(args)
    info = discover(args.bot)
    if args.command == "discover":
        print(
            json.dumps(info, ensure_ascii=False, indent=2)
            if args.json
            else "\n".join(f"{k}: {v}" for k, v in info.items())
        )
        return 0
    root = location(info, args.channel, args.data_dir)
    if args.action == "install":
        cfg = load(root / "config.json", args.channel)
        if cfg["bot_home"] != info["bot_home"]:
            raise ValueError("Wrong Bot")
        prepare(root)
    return service(args.action, dict(info, channel=args.channel, data_dir=str(root)))


def main(argv=None):
    os.umask(0o077)
    try:
        return dispatch(sys.argv[1:] if argv is None else argv)
    except (OSError, KeyError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        print(f"orca-im: {exc}", file=sys.stderr)
        return 1
