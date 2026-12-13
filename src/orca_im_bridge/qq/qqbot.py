"""QQ Bot C2C transport. The gateway reader and inbound delivery use separate tasks."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import datetime as dt
import ipaddress
import json
import logging
import math
import os
import random
import re
import socket
import ssl
import stat
import time
import uuid
from pathlib import Path
from typing import Awaitable, Callable
from urllib.parse import quote

import aiohttp
import certifi
from yarl import URL

from ..attachments import UnsafeAttachment, read_attachment
from ..config import atomic
from ..config import deadline as timeout_scope

TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"
API_BASE = "https://api.sgroup.qq.com"
GATEWAY_HOSTS = frozenset({"api.sgroup.qq.com", "api.bot.qq.com", "gateway.sgroup.qq.com"})
ATTACHMENT_HOSTS = frozenset(
    {
        "multimedia.nt.qq.com",
        "multimedia.nt.qq.com.cn",
        "gchat.qpic.cn",
        "c2cpicdw.qpic.cn",
        "multimedia.qq.com",
        "grouptalk.c2c.qq.com",
    }
)
ATTACHMENT_REDIRECTS = {301, 302, 303, 307, 308}
MAX_ATTACHMENT_REDIRECTS = 2
ATTACHMENT_TIMEOUT = 20
DOCUMENT_SUFFIXES = {
    "application/pdf": ".pdf",
    "application/msword": ".doc",
    "application/vnd.ms-excel": ".xls",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ".docx",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
}
ATTACHMENT_LOG_TYPES = frozenset(DOCUMENT_SUFFIXES) | {
    "file",
    "voice",
    "image",
    "video",
    "audio",
    "application/octet-stream",
    "application/zip",
    "image/jpeg",
    "image/png",
    "image/gif",
    "image/webp",
    "video/mp4",
    "audio/silk",
    "audio/wav",
    "text/plain",
    "text/html",
    "application/json",
}
UNESCAPED_URL_TEXT = re.compile(r"[^\x21-\x7e]+")
URL_SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://")
CLASH_FAKE_IP = ipaddress.IPv4Network("198.18.0.0/15")
OPEN_ID = re.compile(r"[A-Za-z0-9_-]{16,128}\Z")
HTTPS_LINK = re.compile(r"https?://", re.IGNORECASE)
URL_ERRORS = {11253, 40054010, 304003}
AUTH_ERRORS = {11244, 11245, 40000001}
PASSIVE_WINDOW = 270
PASSIVE_LIMIT = 4  # Current documented C2C per-message maximum.
MAX_TEXT = 1800
MAX_DOWNLOAD = 20 * 1024 * 1024
MAX_UPLOAD = 3_700_000  # Leave headroom for base64 and JSON within 5 MB.
MAX_ATTACHMENTS = 8
MAX_RESPONSE = 1024 * 1024
SEEN_WINDOW = 3600
INTENTS = 1 << 25
TLS = ssl.create_default_context(cafile=certifi.where())
logger = logging.getLogger("orca.qq.transport")


def safe_id(value: str) -> str:
    return f"{value[:4]}…{value[-4:]}" if OPEN_ID.fullmatch(value) else "<invalid>"


def read_json(path: Path):
    try:
        with path.open(encoding="utf-8") as stream:
            return json.load(stream)
    except FileNotFoundError:
        return None


def atomic_json_write(path: Path, data) -> None:
    atomic(path, json.dumps(data, ensure_ascii=False, indent=2).encode())


def require_private(path: Path, mode: int, kind) -> None:
    _require_private_stat(path.lstat(), mode, kind)


def _require_private_stat(info: os.stat_result, mode: int, kind) -> None:
    if not kind(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != mode:
        raise ValueError("QQ bridge path has unsafe ownership, type or permissions")


def load_config(path: Path) -> dict:
    require_private(path.parent, 0o700, stat.S_ISDIR)
    require_private(path, 0o600, stat.S_ISREG)
    data = read_json(path)
    if not isinstance(data, dict):
        raise ValueError("Invalid QQ bridge config")
    return validate(data)


def validate(data):
    allowed = data.get("allow_from")
    owner = data.get("home_peer")
    binding = data.get("auto_bind_first_dm", False)
    if binding is True:
        valid = allowed == [] and owner == "" and data.get("allowed_openid") == ""
    else:
        valid = (
            binding is False
            and isinstance(owner, str)
            and OPEN_ID.fullmatch(owner)
            and allowed == [owner]
            and data.get("allowed_openid", owner) == owner
        )
    if (
        data.get("dm_policy") != "allowlist"
        or data.get("group_policy") != "disabled"
        or not valid
        or not isinstance(data.get("app_id"), str)
        or not data["app_id"].isdigit()
        or not isinstance(data.get("client_secret"), str)
        or len(data["client_secret"]) != 32
    ):
        raise ValueError("Invalid QQ bridge config or access policy")
    return data


class QQError(RuntimeError):
    """Only locally defined labels and numeric protocol fields cross this boundary."""

    def __init__(self, route: str, *, status: int = 0, code: int = 0, network: bool = False):
        self.status = status
        self.code = code
        self.network = network
        super().__init__(f"{route}: HTTP {status}, QQ code {code}" + (" (network)" if network else ""))


class AttachmentError(QQError):
    def __init__(
        self,
        reason: str,
        *,
        host: str | None = None,
        status: int = 0,
        content_type: str | None = None,
        redirect_host: str | None = None,
    ):
        self.reason = reason
        self.host = host
        self.content_type = content_type
        self.redirect_host = redirect_host
        label = "attachment URL refused" if reason == "url_refused" else f"attachment {reason}"
        super().__init__(label, status=status)


class AttachmentAddressBlocked(OSError):
    """A DNS answer did not pass attachment address policy."""


def _numeric_code(value) -> int:
    if (
        type(value) is int
        or isinstance(value, str)
        and value.isascii()
        and 0 < len(value) <= 9
        and value.isdigit()
    ):
        parsed = int(value)
        if 0 <= parsed <= 999_999_999:
            return parsed
    return 0


@dataclasses.dataclass(frozen=True)
class InboundQQMessage:
    chat_id: str
    msg_id: str
    text: str
    media_paths: tuple[str, ...] = ()
    media_types: tuple[str, ...] = ()


@dataclasses.dataclass
class PassiveReply:
    msg_id: str
    observed_at: float
    expires_at: float
    seq: int = 0


class PublicResolver(aiohttp.abc.AbstractResolver):
    """Check the resolved addresses used by the connector itself."""

    def __init__(self):
        self.resolver = aiohttp.DefaultResolver()

    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_UNSPEC):
        addresses = await self.resolver.resolve(host, port, family)
        for row in addresses:
            addr = ipaddress.ip_address(row["host"])
            if addr not in CLASH_FAKE_IP and (not addr.is_global or addr.is_multicast or addr.is_reserved):
                raise AttachmentAddressBlocked(
                    "QQ attachment host resolved outside public and Clash Fake-IP ranges"
                )
        return addresses

    async def close(self):
        await self.resolver.close()


def chunk_text(text: str):
    while len(text) > MAX_TEXT:
        cut = max(text.rfind("\n", MAX_TEXT // 2, MAX_TEXT), text.rfind(" ", MAX_TEXT // 2, MAX_TEXT))
        cut = cut + 1 if cut >= 0 else MAX_TEXT
        yield text[:cut]
        text = text[cut:]
    if text:
        yield text


def _attachment_url(raw: str | None, *, base: URL | None = None) -> URL:
    if (
        not isinstance(raw, str)
        or not raw
        or raw[0].isspace()
        or "#" in raw
        or any(ord(char) < 32 or ord(char) == 127 for char in raw)
    ):
        raise AttachmentError("url_refused")
    host = None
    try:
        if base is None and not URL_SCHEME.match(raw):
            raw = f"https:{raw}" if raw.startswith("//") else f"https://{raw}"
        url = URL(raw, encoded=True)
        if base is not None and not url.scheme:
            url = base.with_query(None) if raw == "?" else base.join(url)
        if url.raw_host is not None:
            candidate = url.raw_host.lower()
            host = candidate if candidate in ATTACHMENT_HOSTS else "<unlisted>"
        if (
            url.scheme == "https"
            and host in ATTACHMENT_HOSTS
            and url.raw_authority.lower() in {host, f"{host}:443"}
        ):
            # Keep signed ASCII, including escapes, delimiters and ordering, as received.
            def escape(match: re.Match) -> str:
                return quote(match[0], safe="")

            return URL.build(
                scheme="https",
                host=host,
                encoded=True,
                path=UNESCAPED_URL_TEXT.sub(escape, url.raw_path),
                query_string=UNESCAPED_URL_TEXT.sub(escape, url.raw_query_string),
            )
    except (ValueError, UnicodeError):
        pass
    raise AttachmentError("url_refused", host=host)


def _attachment_content_type(raw) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str) or len(raw) > 256 or any(ord(char) < 32 or ord(char) == 127 for char in raw):
        return "<invalid>"
    mime = raw.partition(";")[0].strip().lower()
    return mime if mime in ATTACHMENT_LOG_TYPES else "<other>"


def _log_attachment_failure(peer: str, error: AttachmentError) -> None:
    logger.warning(
        "QQ attachment unavailable for %s reason=%s host=%s status=%s content_type=%s redirect_host=%s",
        safe_id(peer),
        error.reason,
        error.host or "-",
        error.status or "-",
        error.content_type or "-",
        error.redirect_host or "-",
    )


def _filename(value: str) -> str:
    basename = re.sub(r"[^\w. -]", "_", re.split(r"[/\\]", value)[-1]).strip(". ")
    if not basename:
        return "attachment"
    path = Path(basename)
    return path.stem[:42] + path.suffix[:12]


def _file_identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


@contextlib.contextmanager
def _cache_attachment(cache_dir: Path, name: str):
    day = dt.date.today().isoformat()
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with contextlib.ExitStack() as cleanup:
        cache_fd = os.open(cache_dir, directory_flags)
        cleanup.callback(os.close, cache_fd)
        cache_info = os.fstat(cache_fd)
        _require_private_stat(cache_info, 0o700, stat.S_ISDIR)
        with contextlib.suppress(FileExistsError):
            os.mkdir(day, mode=0o700, dir_fd=cache_fd)
        day_fd = os.open(day, directory_flags, dir_fd=cache_fd)
        cleanup.callback(os.close, day_fd)
        day_info = os.fstat(day_fd)
        _require_private_stat(day_info, 0o700, stat.S_ISDIR)
        basename = f"{uuid.uuid4().hex}-{_filename(name)}"
        fd = os.open(basename, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=day_fd)
        complete = False
        try:
            with os.fdopen(fd, "wb") as stream:
                yield cache_dir / day / basename, stream
            if _file_identity(cache_info) != _file_identity(cache_dir.lstat()) or _file_identity(
                day_info
            ) != _file_identity(os.stat(day, dir_fd=cache_fd, follow_symlinks=False)):
                raise OSError("attachment cache directory changed")
            complete = True
        finally:
            if not complete:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(basename, dir_fd=day_fd)


def _read_attachment(state_dir: Path, path: str) -> tuple[bytes, str]:
    try:
        return read_attachment(state_dir, path, MAX_UPLOAD), _filename(Path(path).name)
    except UnsafeAttachment as exc:
        raise QQError(str(exc)) from None


def _file_type(name: str) -> int:
    ext = Path(name).suffix.lower()
    if ext in {".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"}:
        return 1
    if ext == ".mp4":
        return 2
    if ext == ".silk":
        return 3
    return 4


class QQBot:
    def __init__(
        self,
        config: dict,
        cache_dir: Path,
        state_dir: Path,
        on_message: Callable[[InboundQQMessage], Awaitable[None]],
        *,
        token_url: str = TOKEN_URL,
        api_base: str = API_BASE,
        clock: Callable[[], float] = time.monotonic,
    ):
        validate(config)
        self._binding = config.get("auto_bind_first_dm", False)
        self._app_id = config["app_id"]
        self._secret = config["client_secret"]
        self.allow_from = frozenset(config["allow_from"])
        self.home_peer = config["home_peer"]
        self.cache_dir = cache_dir
        self.state_dir = state_dir
        self.on_message = on_message
        self._token_url = token_url
        self._api_base = api_base
        self._clock = clock
        self._http: aiohttp.ClientSession | None = None
        self._cdn: aiohttp.ClientSession | None = None
        self._resolver: PublicResolver | None = None
        self._token = ""
        self._expires = 0.0
        self._refresh_at = 0.0
        self._token_lock = asyncio.Lock()
        self._send_locks: dict[str, asyncio.Lock] = {}
        self._reply: dict[str, PassiveReply] = {}
        self._seen: dict[tuple[str, str], float] = {}
        self._events: asyncio.Queue[tuple[str, str, dict]] = asyncio.Queue(maxsize=128)
        self._runner: asyncio.Task | None = None
        self._consumer: asyncio.Task | None = None
        self._session_id = ""
        self._sequence: int | None = None
        self._resume_rejected = False
        self._ready = False
        self.connected = False

    def allowed(self, peer_id: str) -> bool:
        return isinstance(peer_id, str) and peer_id in self.allow_from

    async def _guard_websocket(self, request, handler):
        if request.headers.get("Upgrade", "").lower() == "websocket":
            self._gateway_url({"url": str(request.url)})
            response = await handler(request)
            if 300 <= response.status < 400:
                error = QQError("gateway redirect refused", status=response.status)
                response.close()
                raise error
            return response
        return await handler(request)

    async def open(self):
        if self._http is None:
            timeout = aiohttp.ClientTimeout(total=20, connect=8, sock_read=12)
            self._http = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(ssl=TLS),
                timeout=timeout,
                cookie_jar=aiohttp.DummyCookieJar(),
                middlewares=(self._guard_websocket,),
            )
            self._resolver = PublicResolver()
            self._cdn = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(
                    ssl=TLS,
                    resolver=self._resolver,
                    use_dns_cache=False,
                    force_close=True,
                ),
                timeout=timeout,
                cookie_jar=aiohttp.DummyCookieJar(),
                trust_env=False,
            )

    async def start(self):
        await self.open()
        self._consumer = asyncio.create_task(self._consume(), name="qq-inbound")
        self._runner = asyncio.create_task(self.run(), name="qq-gateway")

    async def stop(self):
        tasks = [task for task in (self._runner, self._consumer) if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for session in (self._http, self._cdn, self._resolver):
            if session is not None:
                await session.close()
        self._runner = self._consumer = None
        self._http = self._cdn = self._resolver = None

    async def _request(self, method, url, route, *, body=None, token="", timeout=None):
        headers = {"Authorization": f"QQBot {token}"} if token else {}
        kwargs = {"timeout": timeout} if timeout is not None else {}
        try:
            async with self._http.request(
                method,
                url,
                json=body,
                headers=headers,
                allow_redirects=False,
                **kwargs,
            ) as response:
                raw = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    raw.extend(chunk)
                    if len(raw) > MAX_RESPONSE:
                        raise QQError(route, status=response.status)
                try:
                    data = json.loads(raw)
                except (ValueError, UnicodeError, RecursionError):
                    data = None
                code = _numeric_code(data.get("code")) if isinstance(data, dict) else 0
                if not 200 <= response.status < 300 or code or not isinstance(data, dict):
                    raise QQError(route, status=response.status, code=code)
                return response.status, data
        except (aiohttp.ClientError, TimeoutError, OSError):
            raise QQError(route, network=True) from None

    async def _refresh(self) -> tuple[int, int]:
        acquired_at = self._clock()
        status, data = await self._request(
            "POST",
            self._token_url,
            "token",
            body={"appId": self._app_id, "clientSecret": self._secret},
        )
        token = data.get("access_token")
        ttl = _numeric_code(data.get("expires_in"))
        if (
            not isinstance(token, str)
            or not token.isascii()
            or not token.isprintable()
            or not 0 < len(token) <= 8192
            or any(char.isspace() for char in token)
            or not ttl
        ):
            raise QQError("token response invalid", status=status)
        self._token = token
        self._expires = acquired_at + ttl
        self._refresh_at = self._expires - min(300, ttl / 2)
        return status, ttl

    async def token(self, rejected: str | None = None) -> str:
        async with self._token_lock:
            if rejected is not None and self._token == rejected:
                self._token = ""
            if self._token and self._clock() < self._refresh_at:
                return self._token
            try:
                await self._refresh()
            except QQError:
                if not self._token or self._clock() >= self._expires:
                    raise
                self._refresh_at = min(self._expires, self._clock() + 15)
                logger.warning("QQ token refresh deferred while cached token remains valid")
            return self._token

    @staticmethod
    def _auth_rejected(error: QQError) -> bool:
        return error.status == 401 or error.code in AUTH_ERRORS

    async def _api(self, method, path, route, *, body=None):
        token = await self.token()
        timeout = aiohttp.ClientTimeout(total=45, connect=8, sock_read=35) if route == "upload" else None
        try:
            return await self._request(
                method,
                self._api_base + path,
                route,
                body=body,
                token=token,
                timeout=timeout,
            )
        except QQError as error:
            if not self._auth_rejected(error):
                raise
        token = await self.token(rejected=token)
        return await self._request(
            method,
            self._api_base + path,
            route,
            body=body,
            token=token,
            timeout=timeout,
        )

    @staticmethod
    def _gateway_url(data: dict) -> URL:
        try:
            raw = data.get("url")
            if isinstance(raw, str):
                url = URL(raw)
                if (
                    url.scheme == "wss"
                    and url.host in GATEWAY_HOSTS
                    and url.port == 443
                    and url.user is None
                    and url.password is None
                    and not url.fragment
                ):
                    return url
        except (ValueError, UnicodeError):
            pass
        raise QQError("gateway URL refused")

    async def probe(self) -> dict:
        """Exactly one token call and one gateway GET, with no WS or retries."""
        async with self._token_lock:
            token_status, ttl = await self._refresh()
            status, data = await self._request(
                "GET",
                self._api_base + "/gateway",
                "gateway",
                token=self._token,
            )
            url = self._gateway_url(data)
            return {
                "token_http": token_status,
                "token_length": len(self._token),
                "expires_in_seconds": ttl,
                "gateway_http": status,
                "gateway_host": url.host,
            }

    def _reset_resume(self):
        self._session_id = ""
        self._sequence = None
        self._resume_rejected = False

    async def run(self):
        backoff = 1.0
        while True:
            self._ready = False
            try:
                _, data = await self._api("GET", "/gateway", "gateway")
                if not await self._connect(self._gateway_url(data)):
                    logger.error("QQ gateway rejected configuration or bot status; reconnect stopped")
                    return
            except (QQError, aiohttp.ClientError, TimeoutError, OSError, ValueError) as error:
                # aiohttp exceptions can embed the WS URL and headers.
                logger.warning(
                    "QQ gateway disconnected: %s",
                    error if isinstance(error, QQError) else type(error).__name__,
                )
            if self._ready:
                backoff = 1.0
            await asyncio.sleep(backoff * random.uniform(0.8, 1.2))
            backoff = min(backoff * 2, 60.0)

    @staticmethod
    async def _receive(ws):
        message = await ws.receive()
        if message.type is not aiohttp.WSMsgType.TEXT:
            return None
        try:
            packet = json.loads(message.data)
        except (ValueError, RecursionError):
            raise QQError("gateway invalid packet") from None
        if not isinstance(packet, dict):
            raise QQError("gateway invalid packet")
        return packet

    async def _connect(self, url: URL) -> bool:
        token = await self.token()
        resuming = bool(self._session_id and self._sequence is not None)
        try:
            async with self._http.ws_connect(
                url,
                max_msg_size=MAX_RESPONSE,
                timeout=aiohttp.ClientWSTimeout(ws_close=5),
            ) as ws:
                reconnect = await self._gateway_session(ws, token, resuming)
            if ws.close_code == 4004:
                self._ready = False  # Repeated auth rejection must retain reconnect backoff.
                self._reset_resume()
                await self.token(rejected=token)
            return reconnect
        except aiohttp.WSServerHandshakeError as error:
            if error.status == 401:
                await self.token(rejected=token)
            raise QQError("gateway handshake", status=error.status) from None
        except (TimeoutError, QQError):
            if resuming and not self._ready:
                self._reset_resume()
            raise

    async def _gateway_session(self, ws, token: str, resuming: bool) -> bool:
        async with timeout_scope(12):
            hello = await self._receive(ws)
        if hello is None and ws.close_code == 4004:
            return True
        data = hello.get("d") if hello and hello.get("op") == 10 else None
        interval = data.get("heartbeat_interval") if isinstance(data, dict) else None
        if type(interval) not in {int, float} or not math.isfinite(interval) or not 1 <= interval <= 180_000:
            raise QQError("gateway missing valid Hello")
        auth = {"token": f"QQBot {token}"}
        if resuming:
            auth.update(session_id=self._session_id, seq=self._sequence)
        else:
            self._reset_resume()
            auth.update(intents=INTENTS, shard=[0, 1])
        await ws.send_json({"op": 6 if resuming else 2, "d": auth})
        ack = asyncio.Event()
        ack.set()
        heartbeat = asyncio.create_task(self._heartbeat(ws, interval / 1000, ack), name="qq-heartbeat")
        deadline = self._clock() + 35
        self.connected = False
        try:
            while True:
                if self.connected:
                    packet = await self._receive(ws)
                else:
                    async with timeout_scope(max(0, deadline - self._clock())):
                        packet = await self._receive(ws)
                if packet is None:
                    if ws.close_code in {4001, 4002, 4010, 4011, 4012, 4013, 4014, 4914, 4915}:
                        self._reset_resume()
                        return False
                    if ws.close_code in {4006, 4007}:
                        self._reset_resume()
                    elif resuming and not self.connected and ws.close_code != 4009:
                        self._reset_resume()
                    return True

                op, event, data = packet.get("op"), packet.get("t"), packet.get("d")
                if op == 11:
                    ack.set()
                elif op == 1:
                    await ws.send_json({"op": 1, "d": self._sequence})
                elif op == 7:
                    return True
                elif op == 9:
                    if data is True and self._session_id and not self._resume_rejected:
                        self._resume_rejected = True
                    else:
                        self._reset_resume()
                    return True
                elif op == 0:
                    seq = packet.get("s")
                    if (
                        event == "READY"
                        and isinstance(data, dict)
                        and isinstance(data.get("session_id"), str)
                        and data["session_id"]
                    ):
                        self._session_id = data["session_id"]
                        self.connected = self._ready = True
                    elif event == "RESUMED" and resuming:
                        self.connected = self._ready = True
                        self._resume_rejected = False
                    elif self.connected or resuming:
                        self._admit(event, data)
                    if type(seq) is int and seq >= 0 and (self._sequence is None or seq >= self._sequence):
                        self._sequence = seq
        finally:
            self.connected = False
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)

    async def _heartbeat(self, ws, interval: float, ack: asyncio.Event):
        try:
            while True:
                await asyncio.sleep(interval)
                if not ack.is_set():
                    logger.warning("QQ gateway missed heartbeat ACK")
                    break
                ack.clear()
                async with timeout_scope(5):
                    await ws.send_json({"op": 1, "d": self._sequence})
        except (aiohttp.ClientError, OSError, TimeoutError):
            logger.warning("QQ gateway heartbeat failed")
        await ws.close()

    def _bind_first(self, peer):
        # Synchronous under the daemon's exclusive bridge.lock. Re-read so a
        # stale gateway can never overwrite a binding committed before restart.
        path = self.state_dir.parent / "config.json"
        current = load_config(path)
        if current["app_id"] != self._app_id:
            raise QQError("QQ app changed; restart required")
        if current.get("auto_bind_first_dm"):
            current.update(home_peer=peer, allowed_openid=peer, allow_from=[peer], auto_bind_first_dm=False)
            atomic_json_write(path, current)
        self.home_peer = current["home_peer"]
        self.allow_from = frozenset(current["allow_from"])
        self._binding = False

    def _admit(self, event, data):
        if event != "C2C_MESSAGE_CREATE":
            return
        if not isinstance(data, dict) or not isinstance(data.get("author"), dict):
            return
        peer = data["author"].get("user_openid")
        msg_id = data.get("id")
        if not isinstance(msg_id, str) or not 0 < len(msg_id) <= 256:
            return
        if self._binding and isinstance(peer, str) and OPEN_ID.fullmatch(peer):
            self._bind_first(peer)
        if not self.allowed(peer):
            logger.info("QQ DM rejected for %s", safe_id(peer if isinstance(peer, str) else ""))
            return
        now = self._clock()
        key = (peer, msg_id)
        while self._seen:
            first = next(iter(self._seen))
            if self._seen[first] > now:
                break
            del self._seen[first]
        if key in self._seen:
            return
        if len(self._seen) >= 16384:
            self._seen.pop(next(iter(self._seen)))

        try:
            self._events.put_nowait((peer, msg_id, data))
        except asyncio.QueueFull:
            raise QQError("gateway inbound queue full") from None
        self._seen[key] = now + SEEN_WINDOW

        event_time = now
        timestamp = data.get("timestamp")
        if isinstance(timestamp, str):
            try:
                received = dt.datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
                if received.tzinfo is not None:
                    age = (dt.datetime.now(dt.timezone.utc) - received).total_seconds()
                    event_time -= max(0, age)
            except (ValueError, OverflowError):
                pass
        former = self._reply.get(peer)
        if former is None or former.observed_at <= event_time:
            self._reply[peer] = PassiveReply(msg_id, event_time, event_time + PASSIVE_WINDOW)

    async def _consume(self):
        while True:
            peer, msg_id, data = await self._events.get()
            try:
                await self._process_event(peer, msg_id, data)
            except Exception as error:
                logger.warning("QQ inbound handling failed for %s (%s)", safe_id(peer), type(error).__name__)
            finally:
                self._events.task_done()

    async def _process_event(self, peer: str, msg_id: str, data: dict):
        if not self.allowed(peer):
            return
        raw = data.get("attachments")
        paths, types = [], []
        failures = 0
        if isinstance(raw, list):
            failures = max(0, len(raw) - MAX_ATTACHMENTS)
            if failures:
                _log_attachment_failure(peer, AttachmentError("attachment_limit"))
            for item in raw[:MAX_ATTACHMENTS]:
                try:
                    path = await self._download(item)
                    paths.append(str(path))
                    types.append("QQ 附件")
                except AttachmentError as error:
                    failures += 1
                    _log_attachment_failure(peer, error)
        elif raw is not None:
            failures = 1
            _log_attachment_failure(peer, AttachmentError("invalid_metadata"))
        text = data.get("content")
        text = text if isinstance(text, str) else ""
        if failures:
            text = f"{text}\n\n[有 {failures} 个 QQ 附件未能下载]".strip()
        if text.strip() or paths:
            await self.on_message(InboundQQMessage(peer, msg_id, text, tuple(paths), tuple(types)))

    async def _download(self, item: object) -> Path:
        if not isinstance(item, dict):
            raise AttachmentError("invalid_metadata")
        raw = item.get("url")
        event_type = _attachment_content_type(item.get("content_type"))
        if raw is None or isinstance(raw, str) and not raw.strip():
            raise AttachmentError("missing_url", content_type=event_type)
        if not isinstance(raw, str):
            raise AttachmentError("invalid_metadata", content_type=event_type)
        try:
            url = _attachment_url(raw)
        except AttachmentError as error:
            error.content_type = event_type
            raise
        if type(item.get("size")) is int and item["size"] > MAX_DOWNLOAD:
            raise AttachmentError("size_exceeded", host=url.raw_host, content_type=event_type)

        visited = {url}
        redirect_host = None
        status = 0
        content_type = event_type
        try:
            async with timeout_scope(ATTACHMENT_TIMEOUT):
                while True:
                    status = 0
                    content_type = event_type
                    async with self._cdn.get(url, allow_redirects=False) as response:
                        status = response.status
                        content_type = (
                            _attachment_content_type(response.headers.get("Content-Type")) or event_type
                        )
                        if status in ATTACHMENT_REDIRECTS:
                            try:
                                destination = _attachment_url(response.headers.get("Location"), base=url)
                            except AttachmentError as error:
                                raise AttachmentError("redirect_refused", redirect_host=error.host) from None
                            if destination in visited or len(visited) > MAX_ATTACHMENT_REDIRECTS:
                                raise AttachmentError("redirect_refused", redirect_host=destination.raw_host)
                            visited.add(destination)
                            redirect_host = destination.raw_host
                            url = destination
                            continue
                        if status != 200:
                            raise AttachmentError("http_status")
                        if (response.content_length or 0) > MAX_DOWNLOAD:
                            raise AttachmentError("size_exceeded")
                        name = item.get("filename")
                        if not isinstance(name, str) or not name.strip():
                            name = url.path.rsplit("/", 1)[-1]
                            suffix = DOCUMENT_SUFFIXES.get(content_type) or DOCUMENT_SUFFIXES.get(event_type)
                            if suffix and not Path(_filename(name)).suffix:
                                name = "attachment" + suffix
                        try:
                            with _cache_attachment(self.cache_dir, name) as (path, stream):
                                size = 0
                                async for chunk in response.content.iter_chunked(65536):
                                    size += len(chunk)
                                    if size > MAX_DOWNLOAD:
                                        raise AttachmentError("size_exceeded")
                                    stream.write(chunk)
                        except ValueError:
                            raise AttachmentError("cache_error") from None
                        return path
        except (AttachmentError, aiohttp.ClientError, TimeoutError, OSError) as error:
            if isinstance(error, AttachmentError):
                reason = error.reason
                if reason == "redirect_refused":
                    redirect_host = error.redirect_host
            elif isinstance(error, AttachmentAddressBlocked) or (
                isinstance(error, aiohttp.ClientConnectorError)
                and isinstance(error.os_error, AttachmentAddressBlocked)
            ):
                reason = "ssrf_blocked"
            elif isinstance(error, (aiohttp.ClientError, TimeoutError)):
                reason = "network_error"
            else:
                reason = "cache_error"
            raise AttachmentError(
                reason,
                host=url.raw_host,
                status=status,
                content_type=content_type,
                redirect_host=redirect_host,
            ) from None

    async def _post_message(self, peer: str, body: dict) -> str:
        if not self.allowed(peer):
            raise QQError("destination refused")
        path = f"/v2/users/{peer}/messages"
        reply = self._reply.get(peer)
        passive = reply is not None and self._clock() < reply.expires_at and reply.seq < PASSIVE_LIMIT
        body = dict(body)
        if passive:
            # Reserve before I/O. Network ambiguity must not cause sequence reuse.
            reply.seq += 1
            body.update(msg_id=reply.msg_id, msg_seq=reply.seq)
        try:
            try:
                _, data = await self._api("POST", path, "message", body=body)
            except QQError as error:
                content = body.get("content", "")
                if error.code not in URL_ERRORS or not HTTPS_LINK.search(content):
                    raise
                # Explicit platform rejection leaves the same reservation usable.
                body["content"] = HTTPS_LINK.sub(lambda m: m[0][:-3] + "：//", content)
                _, data = await self._api("POST", path, "message", body=body)
        except QQError as error:
            logger.warning(
                "QQ %s message failed for %s: %s", "passive" if passive else "active", safe_id(peer), error
            )
            raise
        msg_id = data.get("id")
        if not isinstance(msg_id, str) or not msg_id:
            raise QQError("message receipt missing ID")
        return msg_id

    async def send_text(
        self,
        peer: str,
        text: str,
        *,
        should_send: Callable[[], bool] | None = None,
    ) -> list[str]:
        if not self.allowed(peer):
            raise QQError("destination refused")
        ids = []
        first_error = None
        async with self._send_locks.setdefault(peer, asyncio.Lock()):
            for part in chunk_text(text):
                if should_send is not None and not should_send():
                    break
                try:
                    ids.append(await self._post_message(peer, {"msg_type": 0, "content": part}))
                except QQError as error:
                    if first_error is None:
                        first_error = error
        if first_error:
            raise first_error
        return ids

    async def send_file(
        self,
        peer: str,
        path: str,
        *,
        should_send: Callable[[], bool] | None = None,
    ) -> str:
        if not self.allowed(peer):
            raise QQError("destination refused")
        try:
            data, name = await asyncio.to_thread(_read_attachment, self.state_dir, path)
        except (OSError, ValueError):
            raise QQError("attachment path unavailable") from None
        if should_send is not None and not should_send():
            return ""
        _, receipt = await self._api(
            "POST",
            f"/v2/users/{peer}/files",
            "upload",
            body={
                "file_type": _file_type(name),
                "file_name": name,
                "file_data": base64.b64encode(data).decode("ascii"),
                "srv_send_msg": False,
            },
        )
        info = receipt.get("file_info")
        if not isinstance(info, str) or not info:
            raise QQError("upload receipt missing file_info")
        async with self._send_locks.setdefault(peer, asyncio.Lock()):
            if should_send is not None and not should_send():
                return ""
            return await self._post_message(peer, {"msg_type": 7, "media": {"file_info": info}})
