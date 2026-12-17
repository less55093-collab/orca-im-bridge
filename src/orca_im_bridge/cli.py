"""Public entry point. Credentials are never accepted as literal CLI options."""

import argparse
import asyncio
import contextlib
import getpass
import json
import logging
import os
import stat
import subprocess
import sys
from pathlib import Path

from . import __version__, maintenance
from .config import TIMEOUT_ERRORS, atomic, load, prepare, private_dir, save
from .discovery import discover
from .filelock import FileLock
from .mobile import WELCOME
from .privacy import check, linked, windows_owned
from .service import preflight, service
from .skill_installer import check_skill, install_controller, install_skill

CHANNELS = ("weixin", "qq")


def location(info, channel, directory):
    if directory:
        path = Path(directory).expanduser()
        if path.is_symlink():
            raise ValueError("Refusing linked data directory")
        return path.resolve()
    if sys.platform == "darwin":
        base = Path.home() / "Library/Application Support"
    elif sys.platform == "win32":
        base = Path(os.getenv("LOCALAPPDATA", Path.home() / "AppData/Local"))
    else:
        base = Path.home() / ".local/share"
    return (base / "orca-im-bridge" / info["bot_slug"] / channel).resolve()


def secret_file(path):
    path = path.expanduser()
    before = path.lstat()
    if linked(before) or not stat.S_ISREG(before.st_mode) or (os.name == "nt" and not windows_owned(path)):
        raise ValueError("Use a regular private AppSecret file")
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    with os.fdopen(fd, encoding="utf-8-sig") as stream:
        info = os.fstat(fd)
        if not os.path.samestat(before, info) or (
            os.name != "nt" and (info.st_uid != os.getuid() or info.st_mode & 0o077)
        ):
            raise ValueError("AppSecret must be an owned file with permissions 0600")
        return stream.read(1024)


def resumable(root):
    if not root.exists():
        return True
    dirs = {"state", "state/weixin", "state/weixin/accounts", "cache", "logs", "outbox"}
    files = {".orca-im-bridge-init", "state/login-qr.png", "state/bridge.lock"}
    for path in root.rglob("*"):
        name = path.relative_to(root).as_posix()
        if linked(path.lstat()) or not (
            (path.is_dir() and name in dirs)
            or (
                path.is_file()
                and (
                    name in files
                    or (
                        path.parent == root / "state/weixin/accounts"
                        and path.suffix == ".json"
                        and (root / ".orca-im-bridge-init").exists()
                    )
                )
            )
        ):
            return False
    return True


def reusable(cfg):
    account = cfg.get("account_id")
    if not account or not cfg.get("owner_user_id") or Path(account).name != account:
        return False
    path = Path(cfg["data_dir"]) / "state/weixin/accounts" / (account + ".json")
    if not path.is_file() or path.is_symlink():
        return False
    stored = json.loads(path.read_bytes())
    return bool(stored.get("token") and stored.get("user_id") == cfg["owner_user_id"])


def recover_weixin(cfg):
    """Recover the one confirmed, private account left before config.json was saved."""
    from .weixin.ilink import ILINK_BASE_URL, ilink_host

    root = Path(cfg["data_dir"])
    accounts = root / "state/weixin/accounts"
    if not accounts.is_dir():
        return
    matches = []
    for path in accounts.glob("*.json"):
        if path.name.endswith((".sync.json", ".context-tokens.json")):
            continue
        check(path.lstat(), 0o600, stat.S_ISREG)
        data = json.loads(path.read_bytes())
        if not isinstance(data, dict) or not all(
            isinstance(data.get(k), str) and data[k].strip() for k in ("user_id", "token")
        ):
            continue
        if path.stem in (".", "..") or any(c in path.stem for c in "/\\:"):
            raise ValueError("Invalid account name")
        base = ilink_host(str(data.get("base_url") or ILINK_BASE_URL).rstrip("/"))
        matches.append((path.stem, data["user_id"], base))
    if len(matches) > 1:
        raise ValueError("Multiple confirmed WeChat accounts. Use a separate data directory")
    if matches:
        account, user, base = matches[0]
        cfg.update(account_id=account, owner_user_id=user, allow_from=[user], base_url=base)


def qr_options(parser):
    parser.add_argument(
        "--print-link", action="store_true", help="Expose QR link and ASCII in terminal output"
    )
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
            print_link=args.print_link,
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
        secret = secret_file(args.app_secret_file)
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
            status = await bridge._ipc_call({"action": "status"}, timeout=2)
            if status.get("ok"):
                break
        except (OSError, RuntimeError, ValueError, *TIMEOUT_ERRORS):
            pass
        await asyncio.sleep(0.5)
    else:
        raise RuntimeError("Service unavailable. Start the daemon before --send-test")
    hint = "服务已就绪，请先在微信给机器人发送 /status 建立上下文，之后可用 wx-ctl send 主动推送。"
    if status.get("has_context") is False:
        print(hint)
        return
    result = await bridge._ipc_call({"action": "send", "text": WELCOME})
    if not result.get("ok"):
        error = str(result.get("error", "unknown delivery error"))
        if any(
            word in error.lower()
            for word in ("context_token", "prepare failed", "message bot first", "ret=-2")
        ):
            print(error, hint)
            return
        raise RuntimeError(f"Test delivery failed: {error}")
    print("Test message sent")


class _PairingSetup:
    failure = "QQ pairing failed during setup preparation."


def setup(args):
    if args.channel != "qq" or not (args.pair_qr or args.pair_qr_weixin):
        return _setup(args)
    from .qq.pair_qq import PairingError

    # Paths, subprocess arguments and system errors can contain private data.
    pairing = _PairingSetup()
    try:
        return _setup(args, pairing)
    except PairingError:
        raise
    except Exception:
        raise PairingError(pairing.failure) from None


def _setup(args, pairing=None):
    info = discover(args.bot)
    root = location(info, args.channel, args.data_dir)
    path = root / "config.json"
    via_weixin = args.channel == "qq" and args.pair_qr_weixin
    if pairing:
        from .qq.pair_qq import PairingError, pair

        if via_weixin and args.data_dir:
            raise PairingError("WeChat delivery requires the Bot's default channel directories")
        if os.path.lexists(path):
            raise PairingError("QQ QR pairing requires a new configuration. Existing configuration preserved.")
    if root == Path(info["bot_home"]).resolve() or (not path.exists() and not resumable(root)):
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
        if not path.exists():
            cfg["welcome_on_first_dm"] = True
        cfg.setdefault("allow_fake_ip", False)
        if not pairing:
            qq_setup(cfg, args)
    if args.install_skill:
        check_skill(cfg)
    if args.install_service:
        preflight(cfg)
    if (
        args.channel == "weixin"
        and args.qr_out
        and (args.qr_out.suffix.lower() != ".png" or args.qr_out.expanduser().is_symlink())
    ):
        raise ValueError("Use a regular .png path")
    prepare(root)
    marker = root / ".orca-im-bridge-init"
    with FileLock(root / "state/bridge.lock"):
        if pairing:
            if os.path.lexists(path):
                raise PairingError("QQ configuration appeared during setup")
            cfg = pair(
                cfg, expected_app=args.app_id, expected_owner=args.openid,
                weixin_root=location(info, "weixin", None) if via_weixin else None,
            )
            if os.path.lexists(path):
                raise PairingError("QQ configuration appeared during pairing")
            pairing.failure = "QQ pairing failed while saving configuration. Check local state before retrying."
        elif path.exists():
            latest = load(path, args.channel, env=False)
            if any(
                latest.get(k) and latest[k] != cfg.get(k)
                for k in ("allowed_openid", "owner_user_id", "app_id", "bot_home")
            ):
                raise ValueError("Binding changed during setup. Retry")
        elif marker.is_file() and args.channel == "weixin":
            recover_weixin(cfg)
        else:
            atomic(marker, b"1")
        if args.channel == "weixin" and not reusable(cfg):
            login(cfg, args)
        else:
            save(path, cfg)
        if pairing:
            pairing.failure = "QQ pairing saved but setup cleanup failed."
        marker.unlink(missing_ok=True)
    if pairing:
        pairing.failure = "QQ pairing saved but controller setup failed."
    controller = install_controller(cfg)
    print("Controller ready." if pairing else f"Controller: {controller}")
    if args.install_skill:
        if pairing:
            pairing.failure = "QQ pairing saved but skill setup failed."
        skill = install_skill(cfg)
        print("Skill ready." if pairing else f"Skill: {skill}")
    if args.install_service:
        if pairing:
            pairing.failure = "QQ pairing saved but service setup failed."
        service("install", cfg)
    if getattr(args, "send_test", False):
        asyncio.run(send_test(cfg))
    if pairing:
        print("QQ pairing saved. Verify /status and a normal DM once the bridge is running.")
    return 0


def channel_bridge(channel):
    if channel == "qq":
        from .qq import bridge
    else:
        from .weixin import bridge
    return bridge


class StartupError(RuntimeError):
    def __init__(self, root, cause):
        self.root = root
        super().__init__(f"{type(cause).__name__}: {cause}")


def run_channel(path, channel, rest):
    try:
        cfg = load(path, channel)
        prepare(path.parent)
        with maintenance.setup_logging(path.parent / "logs", "--verbose" in rest):
            bridge = channel_bridge(channel)
            lock = (
                FileLock(path.parent / "state/bridge.lock")
                if channel == "weixin"
                else contextlib.nullcontext()
            )
            with lock:
                bridge.configure(load(path, channel) if channel == "weixin" else cfg)
                return bridge.main(rest)
    except Exception as exc:
        raise StartupError(path.parent, exc) from exc


def channel_main(channel, argv):
    options = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    options.add_argument("--config", type=Path, default=os.getenv("ORCA_IM_CONFIG") or None)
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
            + ("; also: login [--open-qr] [--qr-out PNG] [--print-link]" if channel == "weixin" else "")
        )
        return channel_bridge(channel).main(rest or ["--help"])
    path = (
        Path(os.path.abspath(opts.config.expanduser()))
        if opts.config
        else location(discover(opts.bot), channel, None) / "config.json"
    )
    if is_login and not path.exists():
        raise ValueError("No configuration. Run orca-im setup weixin first")
    if rest[0] == "run":
        return run_channel(path, channel, rest)
    cfg = load(path, channel, env=not is_login)
    if is_login:
        with FileLock(path.parent / "state/bridge.lock"):
            login(cfg, args)
        print("Restart the service to load the new account token.")
        return 0
    bridge = channel_bridge(channel)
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
    services = sub.add_parser("service", help="Manage the user service")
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
            p.add_argument("--openid", help="Expected owner. Omit for first-DM binding in manual mode only")
            group = p.add_mutually_exclusive_group()
            group.add_argument("--pair-qr", action="store_true", help="Pair QQ locally with the qq-qr extra")
            group.add_argument(
                "--pair-qr-weixin", action="store_true",
                help="Send one official QQ bot code to this Bot's bound WeChat owner and verify by QQ DM",
            )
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
    if os.name == "nt":
        for stream in (sys.stdout, sys.stderr):
            if stream and hasattr(stream, "reconfigure"):
                stream.reconfigure(encoding="utf-8", errors="replace")
    os.umask(0o077)
    try:
        return dispatch(sys.argv[1:] if argv is None else argv)
    except KeyboardInterrupt:
        print("操作中断。首次接入可重新执行同一条 setup 命令续跑。", file=sys.stderr)
        return 130
    except (
        OSError,
        KeyError,
        RuntimeError,
        UnicodeError,
        ValueError,
        subprocess.SubprocessError,
        *TIMEOUT_ERRORS,
    ) as exc:
        if isinstance(exc, StartupError):
            # Also handle config/permission failures before regular logging began.
            try:
                maintenance.log_startup_failure(exc.root, exc)
            except (OSError, ValueError):
                if sys.stderr is not None:
                    print(f"Cannot initialize daemon log: {exc}", file=sys.stderr)
                return 1
            if sys.stderr is not None:
                print(f"orca-im: {exc}", file=sys.stderr)
        elif sys.stderr is None:
            logging.error("Bridge failed: %s", exc)
        else:
            print(f"orca-im: {exc}", file=sys.stderr)
        return 1
