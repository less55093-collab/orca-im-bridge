"""Optional delivery to the same Bot's existing WeChat owner, with cross-channel confirmation."""

import asyncio
import io
import json
import os
import re
import secrets
import stat
import tempfile
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from .. import ipc
from ..config import atomic, load, private_dir
from ..privacy import check, windows_owned
from .pair_qq import Stage
from .qqbot import QQBot


def _official_code(url):
    from qqbot_agent_sdk.onboard import build_connect_url

    parsed = urlsplit(url)
    tasks = parse_qs(parsed.query).get("task_id", [])
    if (
        parsed.scheme != "https"
        or parsed.netloc != "q.qq.com"
        or parsed.path != "/qqbot/openclaw/connect.html"
        or len(tasks) != 1
        or not re.fullmatch(r"[A-Za-z0-9_-]{1,512}", tasks[0])
        or url != build_connect_url(tasks[0])
    ):
        raise ValueError("Unexpected QQ bot pairing code")


def _private(path, kind):
    info = path.lstat()
    check(info, 0o700 if kind is stat.S_ISDIR else 0o600, kind)
    if os.name == "nt" and not windows_owned(path):
        raise ValueError("Unowned WeChat state")
    return info.st_dev, info.st_ino, info.st_mtime_ns


class WeixinOwner:
    def __init__(self, root, bot, progress):
        self.progress = progress
        self.root = root
        self.cache = Path(bot["data_dir"]) / "cache"
        if (
            root.name != "weixin"
            or root.parent.name != bot["bot_slug"]
            or self.cache.parent != root.parent / "qq"
            or any((p / ".git").exists() for p in self.cache.parents)
        ):
            raise ValueError("Dedicated Bot directories required")
        self.bot = {key: bot[key] for key in ("bot_name", "bot_slug", "bot_home", "worktree_id")}
        self.endpoint = ipc.endpoint(root / "state")
        self.binding = None
        self.used = False

    async def check(self):
        state = self.root / "state"
        accounts = state / "weixin/accounts"
        for folder in (self.root, state, accounts.parent, accounts, self.cache):
            _private(folder, stat.S_ISDIR)
        path = self.root / "config.json"
        _private(path, stat.S_ISREG)
        cfg = load(path, "weixin", env=False)
        account, owner = cfg["account_id"], cfg["owner_user_id"]
        if (
            any(not value or cfg.get(key) != value for key, value in self.bot.items())
            or not re.fullmatch(r"[\w.@-]+", account)
            or not re.fullmatch(r"[\w.-]+@im\.wechat", owner)
            or account == owner
            or cfg.get("dm_policy") != "allowlist"
            or cfg.get("allow_from") != [owner]
            or cfg.get("group_policy") != "disabled"
            or cfg.get("group_allow_from")
        ):
            raise ValueError("No unique WeChat owner")
        saved = accounts / (account + ".json")
        _private(saved, stat.S_ISREG)
        identity = json.loads(saved.read_bytes())
        if (
            identity.get("user_id") != owner
            or not isinstance(identity.get("token"), str)
            or not identity["token"].strip()
        ):
            raise ValueError("WeChat account mismatch")
        del identity
        kind = stat.S_ISREG if os.name == "nt" else stat.S_ISSOCK
        endpoint_id = _private(self.endpoint, kind)
        binding = (account, owner, endpoint_id)
        if self.binding is not None and binding != self.binding:
            raise ValueError("WeChat binding changed")
        status = await ipc.call(self.endpoint, {"action": "status"}, timeout=10)
        if (
            status.get("ok") is not True
            or status.get("has_context") is not True
            or status.get("account_id") != account
            or status.get("owner_user_id") != owner
            or status.get("peer_id") != owner
            or _private(self.endpoint, kind) != endpoint_id
        ):
            raise ValueError("WeChat owner unavailable")
        self.binding = binding

    async def _send(self, payload, *, pending=None, gateway=None):
        # Pin the live daemon to the verified owner. Never use the daemon's
        # fallback peer, an argument from the caller, or a second delivery.
        self.progress.stage = Stage.IMAGE_CHECK if pending is not None else Stage.PROMPT_CHECK
        await self.check()
        if pending is not None and pending.done():
            pending.result()
            raise ValueError("Pairing no longer pending")
        if gateway is not None and (not gateway.connected or gateway._runner.done() or gateway.answer.done()):
            raise ValueError("Confirmation no longer pending")
        owner = self.binding[1]
        self.progress.stage = Stage.IMAGE_SEND if pending is not None else Stage.PROMPT_SEND
        reply = await ipc.call(self.endpoint, dict(payload, action="send", to=owner), timeout=45)
        self.progress.stage = Stage.IMAGE_RECEIPT if pending is not None else Stage.PROMPT_RECEIPT
        ids = reply.get("message_ids")
        if (
            reply.get("ok") is not True
            or reply.get("to") != owner
            or not isinstance(ids, list)
            or len(ids) != 1
            or not isinstance(ids[0], str)
            or not ids[0]
        ):
            raise RuntimeError("Unconfirmed WeChat delivery")

    async def onboard(self, start, timeout):
        import qrcode

        if self.used:
            raise ValueError("Pairing already started")
        self.used = True
        ready = asyncio.get_running_loop().create_future()

        def capture(url):
            if ready.done():
                task.cancel()
            else:
                ready.set_result(url)

        task = asyncio.create_task(start(on_qr_ready=capture, poll_timeout=timeout))
        try:
            await asyncio.wait((ready, task), return_when=asyncio.FIRST_COMPLETED)
            if task.done():
                task.result()
                raise ValueError("Pairing completed before delivery")
            url = ready.result()
            self.progress.stage = Stage.CODE
            _official_code(url)
            # The installed daemon accepts attachment paths only. Keep this
            # private file outside the checkout for the duration of one IPC.
            with tempfile.TemporaryDirectory(dir=self.cache) as folder:
                private_dir(Path(folder))
                image = Path(folder) / "pair.png"
                with io.BytesIO() as png:
                    qrcode.make(url, box_size=8).save(png, format="PNG")
                    atomic(image, png.getvalue())
                await self._send({"files": [str(image)]}, pending=task)
            self.progress.stage = Stage.SCAN
            return await task
        finally:
            ready.cancel()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


class _ConfirmationBot(QQBot):
    """Only consume the scanner's explicit reply. Never start an Orca chat or download media."""

    async def run(self):
        # A pairing attempt must not resume on a second gateway connection.
        _, data = await self._api("GET", "/gateway", "gateway")
        await self._connect(self._gateway_url(data))

    async def _process_event(self, peer, msg_id, data):
        if peer == self.home_peer and self.challenge and not self.answer.done():
            if data.get("attachments") not in (None, []):
                self.answer.set_result(Stage.ATTACHMENT)
            elif data.get("content") != self.challenge:
                self.answer.set_result(Stage.MISMATCH)
            else:
                self.answer.set_result(None)

    async def confirm(self, recipient, text):
        # Either order is valid. Require both successes, and fail immediately
        # if the gateway closes, the first owner DM is wrong or delivery fails.
        delivery = asyncio.create_task(recipient._send({"text": text}, gateway=self))
        pending = {delivery, self.answer}
        try:
            while pending:
                done, _ = await asyncio.wait(pending | {self._runner}, return_when=asyncio.FIRST_COMPLETED)
                if not self.connected or self._runner.done():
                    recipient.progress.stage = Stage.DISCONNECTED
                    raise RuntimeError("Gateway closed")
                if self.answer in done and self.answer.result() is not None:
                    recipient.progress.stage = self.answer.result()
                    raise ValueError("Owner reply refused")
                if delivery in done:
                    delivery.result()
                    recipient.progress.stage = Stage.REPLY
                pending.difference_update(done)
        finally:
            delivery.cancel()
            await asyncio.gather(delivery, return_exceptions=True)


async def confirm_by_dm(cfg, recipient):
    recipient.progress.stage = Stage.TOKEN
    root = Path(cfg["data_dir"])
    client = _ConfirmationBot(cfg, root / "cache", root / "state", None)
    client.answer = asyncio.get_running_loop().create_future()
    client.challenge = None
    try:
        await client.open()
        await client.token()
        recipient.progress.stage = Stage.GATEWAY
        await client.start()
        while not client.connected:
            if client._runner.done():
                raise RuntimeError("QQ gateway unavailable")
            await asyncio.sleep(0.1)
        client.challenge = f"确认绑定 {secrets.randbelow(10**8):08d}"
        text = (
            "仅限刚刚本人扫码并授权时，请向刚绑定的 QQ 机器人私聊发送下行文字。"
            "请勿回到微信发送或转发给任何人。\n" + client.challenge
        )
        await client.confirm(recipient, text)
    finally:
        client.challenge = None
        client.answer.cancel()
        await client.stop()
