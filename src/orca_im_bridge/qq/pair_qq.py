"""One interactive QQ setup. The SDK owns the entire onboarding protocol."""

import asyncio
import contextlib
import ctypes
import logging
import os
import sys
from enum import Enum
from pathlib import Path

from ..config import TIMEOUT_ERRORS, deadline
from .qqbot import QQBot, validate

TIMEOUT = 300


class PairingError(RuntimeError):
    """A fixed, public diagnostic that the CLI can display verbatim."""


class Stage(Enum):
    """Only these local labels may reach the CLI, including on deadline expiry."""

    DESKTOP = "QQ desktop setup"
    OWNER = "initial WeChat owner check"
    ONBOARD = "QQ onboarding"
    CODE = "QQ code verification"
    IMAGE_CHECK = "WeChat owner check before image"
    IMAGE_SEND = "WeChat image delivery"
    IMAGE_RECEIPT = "WeChat image receipt"
    SCAN = "QQ scan authorization"
    IDENTITY = "QQ identity verification"
    TOKEN = "QQ credential verification"
    DESKTOP_CONFIRM = "desktop confirmation"
    GATEWAY = "QQ gateway startup"
    DISCONNECTED = "QQ confirmation (gateway disconnected)"
    PROMPT_CHECK = "WeChat owner check before confirmation"
    PROMPT_SEND = "WeChat confirmation delivery"
    PROMPT_RECEIPT = "WeChat confirmation receipt"
    REPLY = "QQ owner reply"
    ATTACHMENT = "QQ owner reply (attachment or invalid attachment metadata)"
    MISMATCH = "QQ owner reply (text mismatch)"
    FINAL = "final WeChat owner check"


class PairingProgress:
    # Survives cancellation and cleanup so the single overall deadline can
    # report the operation it interrupted.
    stage = Stage.DESKTOP


def _protect_window(root):
    if os.getenv("SSH_CONNECTION") or os.getenv("SSH_TTY"):
        raise RuntimeError("Local console required")
    if sys.platform != "win32":
        if root.tk.call("tk", "windowingsystem") == "x11" and not os.getenv("DISPLAY", "").startswith(":"):
            raise RuntimeError("Local display required")
        return
    kernel = ctypes.windll.kernel32
    session = ctypes.c_uint()
    if not kernel.ProcessIdToSessionId(os.getpid(), ctypes.byref(session)) or (
        session.value != kernel.WTSGetActiveConsoleSessionId()
    ):
        raise RuntimeError("Local console required")
    # Tk's widget is inside a native top-level frame. Protect it before
    # displaying anything sensitive (WDA_EXCLUDEFROMCAPTURE).
    frame = ctypes.c_void_p(int(root.wm_frame(), 0))
    if not ctypes.windll.user32.SetWindowDisplayAffinity(frame, 0x11):
        raise RuntimeError("Cannot protect QQ window")


class PairWindow:
    def __init__(self):
        import tkinter as tk
        from PIL import ImageTk

        self.photo = ImageTk.PhotoImage
        self.cancelled = self.confirmed = self.shown = self.failed = False
        self.root = tk.Tk()
        try:
            self.root.title("Orca · QQ")
            self.root.protocol("WM_DELETE_WINDOW", self.cancel)
            self.label = tk.Label(self.root, text="正在准备 QQ 扫码…", padx=20, pady=15, compound="top")
            self.label.pack()
            self.accept = tk.Button(self.root, text="我已亲自扫码并确认授权", command=self.confirm)
            tk.Button(self.root, text="取消", command=self.cancel).pack(pady=10)
            self.update()
            _protect_window(self.root)
        except BaseException:
            self.root.destroy()
            raise

    def cancel(self):
        self.cancelled = True

    def confirm(self):
        self.confirmed = True

    def update(self):
        self.root.update()
        if self.cancelled:
            raise asyncio.CancelledError
        if self.failed:
            raise RuntimeError("Cannot display QR")

    def show(self, url):
        # The SDK catches callback exceptions and keeps polling. Signal the
        # UI loop separately so a rendering failure always aborts the task.
        self.failed = True
        import qrcode

        _protect_window(self.root)
        image = qrcode.make(url, box_size=6).get_image()
        self.image = self.photo(image, master=self.root)
        self.label.configure(image=self.image, text="请用本人手机 QQ 扫码并确认，勿截图或转发")
        self.root.lift()
        self.shown = True
        self.failed = False

    def hide_code(self):
        self.label.configure(image="", text="正在校验 QQ 凭据…")
        self.image = None

    def ask_owner(self):
        self.label.configure(text="只有本人刚刚用自己的 QQ 扫码并授权，才可继续绑定。")
        self.accept.pack(pady=10)


async def _verify(cfg):
    root = Path(cfg["data_dir"])
    # Check credentials without starting the gateway or admitting any DM.
    client = QQBot(cfg, root / "cache", root / "state", None)
    try:
        await client.open()
        await client.token()
    finally:
        await client.stop()


async def _request(start, window, cfg, expected_app, expected_owner, progress):
    progress.stage = Stage.ONBOARD
    result = await start(on_qr_ready=window.show, poll_timeout=TIMEOUT)
    if not window.shown or window.failed:
        raise ValueError("QR not shown")
    window.hide_code()
    progress.stage = Stage.IDENTITY
    candidate = _candidate(result, cfg, expected_app, expected_owner)
    progress.stage = Stage.TOKEN
    await _verify(candidate)
    progress.stage = Stage.DESKTOP_CONFIRM
    window.ask_owner()
    return candidate


def _candidate(result, cfg, expected_app, expected_owner):
    owner = result.user_openid
    if (expected_owner is not None and expected_owner != owner) or (
        expected_app is not None and expected_app != result.app_id
    ):
        raise ValueError("QQ identity mismatch")
    candidate = dict(
        cfg,
        app_id=result.app_id,
        client_secret=result.client_secret,
        home_peer=owner,
        allowed_openid=owner,
        allow_from=[owner],
        auto_bind_first_dm=False,
    )
    return validate(candidate)


async def _run(start, window, cfg, expected_app, expected_owner, progress):
    async with deadline(TIMEOUT):
        task = asyncio.create_task(_request(start, window, cfg, expected_app, expected_owner, progress))
        try:
            while not task.done():
                window.update()
                await asyncio.sleep(0.05)
            candidate = task.result()
            while not window.confirmed:
                window.update()
                await asyncio.sleep(0.05)
            window.update()
            return candidate
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def _via_weixin(start, cfg, expected_app, expected_owner, root, progress):
    from .pair_weixin import WeixinOwner, confirm_by_dm

    async with deadline(TIMEOUT):
        progress.stage = Stage.OWNER
        recipient = WeixinOwner(root, cfg, progress)
        await recipient.check()
        progress.stage = Stage.ONBOARD
        result = await recipient.onboard(start, TIMEOUT)
        progress.stage = Stage.IDENTITY
        candidate = _candidate(result, cfg, expected_app, expected_owner)
        await confirm_by_dm(candidate, recipient)
        progress.stage = Stage.FINAL
        await recipient.check()
        return candidate


def pair(cfg, *, expected_app=None, expected_owner=None, weixin_root=None):
    # The SDK logs task IDs, API responses and OpenIDs. Silence only this
    # standalone CLI operation, including asyncio teardown and imports.
    previous = logging.root.manager.disable
    logging.disable(sys.maxsize)
    try:
        with contextlib.redirect_stdout(None), contextlib.redirect_stderr(None):
            try:
                from qqbot_agent_sdk import OnboardExpiredError, start_onboard
            except Exception:
                raise PairingError("Install the qq-qr extra for QQ pairing") from None
            if weixin_root is None:
                try:
                    window = PairWindow()
                except Exception:
                    raise PairingError("QQ pairing requires a private local desktop with Tk") from None
            progress = PairingProgress()
            try:
                if weixin_root is not None:
                    return asyncio.run(
                        _via_weixin(start_onboard, cfg, expected_app, expected_owner, weixin_root, progress)
                    )
                try:
                    return asyncio.run(_run(start_onboard, window, cfg, expected_app, expected_owner, progress))
                finally:
                    window.root.destroy()
            except (OnboardExpiredError, *TIMEOUT_ERRORS):
                outcome = "expired"
            except asyncio.CancelledError:
                outcome = "cancelled"
            except Exception:
                outcome = "failed"
            raise PairingError(f"QQ pairing {outcome} during {progress.stage.value}. No binding saved.") from None
    finally:
        logging.disable(previous)
