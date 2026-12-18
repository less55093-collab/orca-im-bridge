"""WeChat iLink client."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import hashlib
import io
import json
import logging
import mimetypes
import os
import re
import secrets
import ssl
import subprocess
import sys
import textwrap
import time
import uuid
from functools import partial
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote, unquote, urlparse

import aiohttp
import certifi
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from ..attachments import cache_attachment, read_attachment
from ..config import TIMEOUT_ERRORS, atomic, private_dir
from ..delivery import Progress, require_current
from ..filelock import FileLock

logger = logging.getLogger("orca.weixin.ilink")

ILINK_BASE_URL = "https://ilinkai.weixin.qq.com"
WEIXIN_CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"
ILINK_APP_ID = "bot"
CHANNEL_VERSION = "2.2.0"
ILINK_APP_CLIENT_VERSION = (2 << 16) | (2 << 8) | 0

EP_GET_UPDATES = "ilink/bot/getupdates"
EP_SEND_MESSAGE = "ilink/bot/sendmessage"
EP_SEND_TYPING = "ilink/bot/sendtyping"
EP_GET_CONFIG = "ilink/bot/getconfig"
EP_GET_UPLOAD_URL = "ilink/bot/getuploadurl"
EP_GET_BOT_QR = "ilink/bot/get_bot_qrcode"
EP_GET_QR_STATUS = "ilink/bot/get_qrcode_status"

LONG_POLL_TIMEOUT_MS = 35_000
API_TIMEOUT_MS = 15_000
CONFIG_TIMEOUT_MS = 10_000
QR_TIMEOUT_MS = 35_000

MAX_CONSECUTIVE_FAILURES = 3
RETRY_DELAY_SECONDS = 2.0
BACKOFF_DELAY_SECONDS = 30.0
SESSION_EXPIRED_ERRCODE = -14
RATE_LIMIT_ERRCODE = -2
MESSAGE_DEDUP_TTL_SECONDS = 300
MAX_QUOTE_DEPTH = 5
QUOTE_TTL_SECONDS = 30 * 60
QUOTE_LIMIT = 100
QUOTE_HEADER = "[微信引用，仅作上下文]"

MEDIA_IMAGE, MEDIA_VIDEO, MEDIA_FILE, MEDIA_VOICE = 1, 2, 3, 4
ITEM_TEXT, ITEM_IMAGE, ITEM_VOICE, ITEM_FILE, ITEM_VIDEO = 1, 2, 3, 4, 5
MEDIA_ITEM_TYPES = (ITEM_IMAGE, ITEM_VOICE, ITEM_FILE, ITEM_VIDEO)
MSG_TYPE_BOT, MSG_STATE_FINISH = 2, 2
TYPING_START, TYPING_STOP = 1, 2

WEIXIN_COPY_LINE_WIDTH = 120
MAX_MESSAGE_LENGTH = 2000

_HEADER_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
_TABLE_RULE_RE = re.compile(r"^\s*\|?(?:\s*:?-{3,}:?\s*\|)+\s*:?-{3,}:?\s*\|?\s*$")
_FENCE_RE = re.compile(r"^```([^\n`]*)\s*$")
_FILE_LINK_RE = re.compile(r"\[([^\]]+)\]\(file://([^)]+)\)")

_WEIXIN_CDN_ALLOWLIST: frozenset[str] = frozenset(
    {
        "novac2c.cdn.weixin.qq.com",
        "ilinkai.weixin.qq.com",
        "wx.qlogo.cn",
        "thirdwx.qlogo.cn",
        "res.wx.qq.com",
        "mmbiz.qpic.cn",
        "mmbiz.qlogo.cn",
    }
)


@dataclasses.dataclass
class InboundWeixinMessage:
    sender_id: str
    chat_id: str
    chat_type: str  # "dm" | "group"
    message_id: str
    text: str
    media_paths: List[str]
    media_types: List[str]
    timestamp: float
    pinned: tuple | None = None
    arrival: object | None = dataclasses.field(default=None, repr=False, compare=False)


def safe_id(value: Optional[str], keep: int = 10) -> str:
    raw = str(value or "").strip()
    return raw[:keep] if raw else "?"


def atomic_json_write(path: Path, data: Any, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    atomic(path, payload.encode(), mode)


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8-sig")) if path.exists() else None
    except Exception:
        return None


class MessageDeduplicator:
    def __init__(self, ttl_seconds: float = MESSAGE_DEDUP_TTL_SECONDS):
        self._ttl = ttl_seconds
        self._seen: Dict[str, float] = {}

    def is_duplicate(self, key: str) -> bool:
        now = time.monotonic()
        if len(self._seen) > 2048:
            cutoff = now - self._ttl
            self._seen = {k: ts for k, ts in self._seen.items() if ts >= cutoff}
        prev = self._seen.get(key)
        if prev is not None and (now - prev) < self._ttl:
            return True
        self._seen[key] = now
        return False


class ContextTokenStore:
    """Disk-backed context_token cache keyed by account_id + peer user_id."""

    def __init__(self, accounts_dir: Path):
        self._root = accounts_dir
        private_dir(self._root)
        self._cache: Dict[str, str] = {}
        self._persist_lock = asyncio.Lock()

    @staticmethod
    def _key(account_id: str, user_id: str) -> str:
        return f"{account_id}:{user_id}"

    def restore(self, account_id: str) -> None:
        path = self._root / f"{account_id}.context-tokens.json"
        data = read_json(path)
        if not isinstance(data, dict):
            return
        restored = {self._key(account_id, u): t for u, t in data.items() if isinstance(t, str) and t}
        self._cache.update(restored)
        if restored:
            logger.info("Restored %d context token(s) for %s", len(restored), safe_id(account_id))

    def get(self, account_id: str, user_id: str) -> Optional[str]:
        return self._cache.get(self._key(account_id, user_id))

    def pop(self, account_id: str, user_id: str) -> None:
        self._cache.pop(self._key(account_id, user_id), None)

    async def set(self, account_id: str, user_id: str, token: str) -> None:
        self._cache[self._key(account_id, user_id)] = token
        async with self._persist_lock:
            prefix = f"{account_id}:"
            payload = {k[len(prefix) :]: v for k, v in self._cache.items() if k.startswith(prefix)}
            await asyncio.to_thread(
                atomic_json_write, self._root / f"{account_id}.context-tokens.json", payload
            )


class TypingTicketCache:
    def __init__(self, ttl_seconds: float = 600.0):
        self._ttl = ttl_seconds
        self._cache: Dict[str, Tuple[str, float]] = {}

    def get(self, user_id: str) -> Optional[str]:
        entry = self._cache.get(user_id)
        if entry and (time.time() - entry[1]) < self._ttl:
            return entry[0]
        self._cache.pop(user_id, None)
        return None

    def set(self, user_id: str, ticket: str) -> None:
        self._cache[user_id] = (ticket, time.time())


def _pkcs7_pad(data: bytes, block_size: int = 16) -> bytes:
    pad_len = block_size - (len(data) % block_size)
    return data + bytes([pad_len] * pad_len)


def _aes128_ecb_encrypt(plaintext: bytes, key: bytes) -> bytes:
    encryptor = Cipher(algorithms.AES(key), modes.ECB(), backend=default_backend()).encryptor()
    return encryptor.update(_pkcs7_pad(plaintext)) + encryptor.finalize()


def _aes128_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    decryptor = Cipher(algorithms.AES(key), modes.ECB(), backend=default_backend()).decryptor()
    padded = decryptor.update(ciphertext) + decryptor.finalize()
    pad_len = padded[-1] if padded else 0
    if 1 <= pad_len <= 16 and padded.endswith(bytes([pad_len]) * pad_len):
        return padded[:-pad_len]
    return padded


def _parse_aes_key(aes_key_b64: str) -> bytes:
    decoded = base64.b64decode(aes_key_b64)
    if len(decoded) == 16:
        return decoded
    text = decoded.decode("ascii", errors="ignore") if len(decoded) == 32 else ""
    if text and all(ch in "0123456789abcdefABCDEF" for ch in text):
        return bytes.fromhex(text)
    raise ValueError(f"unexpected aes_key format ({len(decoded)} decoded bytes)")


def _make_ssl_connector() -> aiohttp.TCPConnector:
    ctx = ssl.create_default_context(cafile=certifi.where())
    return aiohttp.TCPConnector(ssl=ctx, keepalive_timeout=2)


def _new_session(**kwargs: Any) -> aiohttp.ClientSession:
    return aiohttp.ClientSession(trust_env=False, connector=_make_ssl_connector(), **kwargs)


def _headers(token: Optional[str], body: str) -> Dict[str, str]:
    uin = base64.b64encode(str(int.from_bytes(secrets.token_bytes(4), "big")).encode("utf-8")).decode("ascii")
    hdrs = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "Content-Length": str(len(body.encode("utf-8"))),
        "X-WECHAT-UIN": uin,
        "iLink-App-Id": ILINK_APP_ID,
        "iLink-App-ClientVersion": str(ILINK_APP_CLIENT_VERSION),
    }
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    return hdrs


async def _api_request(
    session: aiohttp.ClientSession,
    method: str,
    *,
    base_url: str,
    endpoint: str,
    headers: Dict[str, str],
    timeout_ms: int,
    body: Optional[str] = None,
) -> Dict[str, Any]:
    async def _do() -> Dict[str, Any]:
        require_current()
        kwargs = {"data": body} if body is not None else {}
        async with getattr(session, method.lower())(
            f"{base_url.rstrip('/')}/{endpoint}", headers=headers, allow_redirects=False, **kwargs
        ) as response:
            raw = await response.text()
            if not 200 <= response.status < 300:
                raise RuntimeError(f"iLink {method} HTTP {response.status}")
            return json.loads(raw)

    return await asyncio.wait_for(_do(), timeout=timeout_ms / 1000.0)


async def _api_post(
    session: aiohttp.ClientSession,
    *,
    base_url: str,
    endpoint: str,
    payload: Dict[str, Any],
    token: Optional[str],
    timeout_ms: int,
) -> Dict[str, Any]:
    body = json.dumps(
        {**payload, "base_info": {"channel_version": CHANNEL_VERSION}},
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return await _api_request(
        session,
        "POST",
        base_url=base_url,
        endpoint=endpoint,
        headers=_headers(token, body),
        timeout_ms=timeout_ms,
        body=body,
    )


async def _api_get(
    session: aiohttp.ClientSession, *, base_url: str, endpoint: str, timeout_ms: int
) -> Dict[str, Any]:
    headers = {
        "iLink-App-Id": ILINK_APP_ID,
        "iLink-App-ClientVersion": str(ILINK_APP_CLIENT_VERSION),
    }
    return await _api_request(
        session, "GET", base_url=base_url, endpoint=endpoint, headers=headers, timeout_ms=timeout_ms
    )


def _is_stale_session_ret(ret: Any, errcode: Any, errmsg: Optional[str]) -> bool:
    return (ret == RATE_LIMIT_ERRCODE or errcode == RATE_LIMIT_ERRCODE) and (errmsg or "").lower() in {
        "unknown error",
        "prepare failed",
    }


def _is_session_expired(resp: Dict[str, Any], ret: Any, errcode: Any) -> bool:
    return SESSION_EXPIRED_ERRCODE in (ret, errcode) or _is_stale_session_ret(
        ret, errcode, resp.get("errmsg") or resp.get("msg")
    )


def _assert_weixin_cdn_url(url: str) -> None:
    parsed = urlparse(url)
    scheme, host = parsed.scheme.lower(), parsed.hostname or ""
    if scheme != "https" or parsed.username is not None or parsed.port not in (None, 443):
        raise ValueError(f"Media URL has disallowed scheme {scheme!r}")
    if host not in _WEIXIN_CDN_ALLOWLIST:
        raise ValueError(f"Media URL host {host!r} not in WeChat CDN allowlist")


async def _download_bytes(
    session: aiohttp.ClientSession, *, url: str, timeout_seconds: float = 60.0
) -> bytes:
    async def _do() -> bytes:
        async with session.get(url, allow_redirects=False) as response:
            if response.status != 200:
                raise RuntimeError(f"Media download HTTP {response.status}")
            payload = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                payload.extend(chunk)
                if len(payload) > 101 * 1024 * 1024:
                    raise ValueError("WeChat attachment exceeds size limit")
            return bytes(payload)

    return await asyncio.wait_for(_do(), timeout=timeout_seconds)


async def _download_and_decrypt_media(
    session: aiohttp.ClientSession,
    *,
    cdn_base_url: str,
    encrypted_query_param: Optional[str],
    aes_key_b64: Optional[str],
    full_url: Optional[str],
    timeout_seconds: float,
) -> bytes:
    if encrypted_query_param:
        url = f"{cdn_base_url.rstrip('/')}/download?encrypted_query_param={quote(encrypted_query_param, safe='')}"
    elif full_url:
        _assert_weixin_cdn_url(full_url)
        url = full_url
    else:
        raise RuntimeError("media item had neither encrypt_query_param nor full_url")
    raw = await _download_bytes(session, url=url, timeout_seconds=timeout_seconds)
    return _aes128_ecb_decrypt(raw, _parse_aes_key(aes_key_b64)) if aes_key_b64 else raw


async def _upload_ciphertext(session: aiohttp.ClientSession, *, ciphertext: bytes, upload_url: str) -> str:
    async def _do() -> str:
        require_current()
        async with session.post(
            upload_url,
            allow_redirects=False,
            data=ciphertext,
            headers={"Content-Type": "application/octet-stream"},
        ) as response:
            encrypted_param = response.headers.get("x-encrypted-param") if response.status == 200 else None
            if encrypted_param:
                await response.read()
                return encrypted_param
            raw = (await response.text())[:200]
            raise RuntimeError(
                f"CDN upload missing x-encrypted-param header: {raw}"
                if response.status == 200
                else f"CDN upload HTTP {response.status}: {raw}"
            )

    return await asyncio.wait_for(_do(), timeout=120)


# --- Markdown & Chunking Helpers ---


def _clean_file_links_for_weixin(content: str) -> str:
    """Convert [label](file:///abs/path) -> `label` so mobile WeChat doesn't render broken links."""

    def _repl(match: re.Match[str]) -> str:
        label = match.group(1).strip()
        raw_path = unquote(match.group(2).strip())
        if label.startswith("`") and label.endswith("`"):
            return label
        if label == Path(raw_path).name or "/" in label:
            return f"`{label}`"
        return f"{label}（`{Path(raw_path).name}`）"

    return _FILE_LINK_RE.sub(_repl, content)


def _walk_markdown_lines(content: str):
    in_code_block = False
    for raw_line in content.splitlines():
        line = raw_line.rstrip()
        is_fence = bool(_FENCE_RE.match(line.strip()))
        yield line, is_fence, in_code_block
        if is_fence:
            in_code_block = not in_code_block


def normalize_markdown_for_weixin(content: str) -> str:
    content = _clean_file_links_for_weixin(content or "")
    result: List[str] = []
    blank_run = 0
    for line, is_fence, in_code_block in _walk_markdown_lines(content):
        if not is_fence and not in_code_block and not line.strip():
            blank_run += 1
            if blank_run <= 1:
                result.append("")
            continue
        if is_fence or not in_code_block:
            blank_run = 0
        result.append(line)
    normalized = "\n".join(result).strip()
    if not normalized:
        return ""
    wrapped: List[str] = []
    for line, is_fence, in_code_block in _walk_markdown_lines(normalized):
        stripped = line.strip()
        keep = (
            is_fence
            or in_code_block
            or len(line) <= WEIXIN_COPY_LINE_WIDTH
            or not stripped
            or stripped.startswith("|")
            or bool(_TABLE_RULE_RE.match(stripped))
        )
        if keep:
            wrapped.append(line)
        else:
            wrapped.extend(
                textwrap.wrap(
                    line,
                    width=WEIXIN_COPY_LINE_WIDTH,
                    break_long_words=False,
                    break_on_hyphens=False,
                    replace_whitespace=False,
                    drop_whitespace=True,
                )
                or [line]
            )
    return "\n".join(wrapped).strip()


def _split_markdown_blocks(content: str) -> List[str]:
    blocks: List[str] = []
    current: List[str] = []

    def flush() -> None:
        if current:
            blocks.append("\n".join(current).strip())
            current.clear()

    for line, is_fence, in_code_block in _walk_markdown_lines(content):
        if is_fence and not in_code_block:
            flush()
        if is_fence or in_code_block or line.strip():
            current.append(line)
        else:
            flush()
        if is_fence and in_code_block:
            flush()
    flush()
    return [b for b in blocks if b]


def split_weixin_chunks(content: str, max_length: int = MAX_MESSAGE_LENGTH) -> List[str]:
    formatted = normalize_markdown_for_weixin(content)
    if not formatted:
        return []
    if len(formatted) <= max_length:
        return [formatted]
    blocks = _split_markdown_blocks(formatted)
    chunks: List[str] = []
    current = ""
    for block in blocks:
        candidate = f"{current}\n\n{block}" if current else block
        if len(candidate) <= max_length:
            current = candidate
            continue
        if current:
            chunks.append(current)
            current = ""
        if len(block) <= max_length:
            current = block
        else:
            # Split oversized single block safely by lines, else slice
            lines = block.splitlines()
            buf: List[str] = []
            buf_len = 0
            for ln in lines:
                add_len = len(ln) + (1 if buf else 0)
                if buf and (buf_len + add_len) > max_length:
                    chunks.append("\n".join(buf))
                    buf = [ln]
                    buf_len = len(ln)
                elif len(ln) > max_length:
                    if buf:
                        chunks.append("\n".join(buf))
                        buf, buf_len = [], 0
                    for i in range(0, len(ln), max_length):
                        chunks.append(ln[i : i + max_length])
                else:
                    buf.append(ln)
                    buf_len += add_len
            if buf:
                current = "\n".join(buf)
    if current:
        chunks.append(current)
    return [c for c in chunks if c.strip()]


# --- Outbound Media Item Builders ---

_ITEM_SHAPES: Dict[int, Tuple[str, Callable[[Dict[str, Any]], Dict[str, Any]]]] = {
    ITEM_FILE: ("file_item", lambda kw: {"file_name": kw["filename"], "len": str(kw["plaintext_size"])}),
    ITEM_IMAGE: ("image_item", lambda kw: {"mid_size": kw["ciphertext_size"]}),
    ITEM_VIDEO: (
        "video_item",
        lambda kw: {
            "video_size": kw["ciphertext_size"],
            "play_length": kw.get("play_length", 0),
            "video_md5": kw.get("rawfilemd5", ""),
        },
    ),
    ITEM_VOICE: (
        "voice_item",
        lambda kw: {
            "encode_type": kw.get("encode_type"),
            "bits_per_sample": kw.get("bits_per_sample"),
            "sample_rate": kw.get("sample_rate"),
            "playtime": kw.get("playtime", 0),
        },
    ),
}


def _media_item(item_type: int, **kw: Any) -> Dict[str, Any]:
    key, fields = _ITEM_SHAPES[item_type]
    media = {
        "encrypt_query_param": kw["encrypt_query_param"],
        "aes_key": kw["aes_key_for_api"],
        "encrypt_type": 1,
    }
    return {"type": item_type, key: {"media": media, **fields(kw)}}


_file_item = partial(_media_item, ITEM_FILE)
_image_item = partial(_media_item, ITEM_IMAGE)
_video_item = partial(_media_item, ITEM_VIDEO)
_voice_item = partial(_media_item, ITEM_VOICE)


def _server_ids(*values: Any) -> Tuple[str, ...]:
    """Keep distinct wire IDs in order. Reject the set if any supplied ID is invalid."""
    result = []
    for value in values:
        if value is None or value == "":
            continue
        if type(value) is int and 0 < value < 2**64:
            value = str(value)
        if not isinstance(value, str) or not value.isprintable() or re.search(r"\s", value):
            return ()
        if value.startswith("orca-wx-") or value.strip("0") == "" or re.fullmatch(r"-[0-9]+", value):
            return ()
        if value not in result:
            result.append(value)
    return tuple(result)


def _inbound_text_record(message, items) -> Tuple[Tuple[str, ...], str]:
    """Only a unique text item can bind its own ID and its parent message ID."""
    record = ((), "")
    for item in items:
        payload = item.get("text_item")
        if item.get("type") != ITEM_TEXT or not isinstance(payload, dict):
            continue
        raw = payload.get("text")
        if not isinstance(raw, str) or not raw.strip():
            continue
        if record[1]:
            return (), ""
        record = (_server_ids(message.get("message_id"), item.get("msg_id")), raw)
    return record


# A switch command may be rejected long after gateway admission. Neither
# inline references nor the ID cache should replay its arguments as context.
_SWITCH = re.compile(r"^\s*/(?:m|models?|new|reset|b|bot)(?:\s|$)", re.I)

_QuoteScope = Tuple[str, str]  # account, chat
_QuoteKey = Tuple[bool, Tuple[str, ...]]  # outbound, ordered server IDs


class _QuoteCache:
    """Process-local text only, in arrival order within each (account, chat)."""

    def __init__(self):
        self._entries: Dict[_QuoteScope, Dict[_QuoteKey, Tuple[str, asyncio.TimerHandle]]] = {}
        self._index: Dict[Tuple[_QuoteScope, str], Optional[_QuoteKey]] = {}

    def _remove(self, scope: _QuoteScope, key: _QuoteKey) -> None:
        bucket = self._entries[scope]
        _, timer = bucket.pop(key)
        timer.cancel()
        for mid in key[1]:
            # Never resurrect a disputed ID as its older claimant ages out.
            if self._index[scope, mid] is not None or not any(mid in ids for _, ids in bucket):
                del self._index[scope, mid]
        if not bucket:
            del self._entries[scope]

    def get(self, scope: _QuoteScope, mid: str, *other_ids: str) -> Optional[str]:
        key = self._index.get((scope, mid))
        if key is None or any(self._index.get((scope, other)) != key for other in other_ids):
            return None
        text, timer = self._entries[scope][key]
        if timer.when() <= asyncio.get_running_loop().time():
            self._remove(scope, key)
            return None
        return text

    def block(self, scope: _QuoteScope, ids: Tuple[str, ...]) -> None:
        for mid in ids:
            if (scope, mid) in self._index:
                self._index[scope, mid] = None

    def put(
        self,
        scope: _QuoteScope,
        ids: str | Tuple[str, ...],
        text: str,
        *,
        duplicate: bool = False,
        outbound: bool = False,
    ) -> None:
        if not ids or not text or not all(scope):
            return
        if isinstance(ids, str):
            ids = (ids,)
        key = (outbound, ids)
        bucket = self._entries.get(scope, {})
        if key in bucket and bucket[key][0] == text:
            return
        if duplicate or key in bucket:
            # A replay cannot add a new alias or refresh the original lifetime.
            self.block(scope, ids)
            return
        timer = asyncio.get_running_loop().call_later(QUOTE_TTL_SECONDS, lambda: self._remove(scope, key))
        bucket = self._entries.setdefault(scope, {})
        bucket[key] = (text, timer)
        for mid in ids:
            self._index[scope, mid] = None if (scope, mid) in self._index else key
        if len(bucket) > QUOTE_LIMIT:
            self._remove(scope, next(iter(bucket)))

    def clear(self) -> None:
        for bucket in self._entries.values():
            for _, timer in bucket.values():
                timer.cancel()
        self._entries.clear()
        self._index.clear()


def _quote_lines(
    item_list: List[Dict[str, Any]], lookup: Optional[Callable[..., Optional[str]]] = None
) -> List[str]:
    quotes = []
    covered_titles = set()
    for root in item_list:
        item = root
        for depth in range(1, MAX_QUOTE_DEPTH + 1):
            ref = item.get("ref_msg")
            if not isinstance(ref, dict):
                break
            title = ref.get("title")
            title = title.strip() if isinstance(title, str) else ""
            item = ref.get("message_item")
            if not isinstance(item, dict):
                item = {}
            payload = item.get("text_item")
            original = payload.get("text") if isinstance(payload, dict) else None
            if _SWITCH.match(title) or (isinstance(original, str) and _SWITCH.match(original)):
                quotes.append((depth, "引用原文不可用", ""))
                break
            if item.get("type") in MEDIA_ITEM_TYPES:
                quotes.append((depth, "媒体", title))
                covered_titles.add(title)
                continue
            if not isinstance(original, str) or not original.strip():
                ids = _server_ids(ref.get("svr_id"), item.get("msg_id"))
                original = lookup(*ids) if ids and lookup else None
            if original:
                quotes.append((depth, "原文", original.strip()))
                covered_titles.update((title, original.strip()))
            elif title:
                quotes.append((depth, "摘要", title))
            elif "svr_id" in ref or "msg_id" in item:
                quotes.append((depth, "引用原文不可用", ""))

    # A later item can provide the full text for an earlier title-only reference.
    lines = []
    seen = set()
    for depth, kind, value in quotes:
        if (kind, value) in seen or (kind == "摘要" and value in covered_titles):
            continue
        seen.add((kind, value))
        # Keep each line inside the quote and make echoed attachment tags inert.
        value = value.replace("[WX_FILE:", "［WX_FILE:")
        prefix = ">" * depth + " "
        label = f"{kind}：{value}" if value else kind
        lines.extend(prefix + line for line in label.splitlines())
    return lines


def _message_text(item_list: List[Dict[str, Any]]) -> str:
    for item in item_list:
        if item.get("type") == ITEM_TEXT:
            text = str((item.get("text_item") or {}).get("text") or "")
            if text.strip():
                return text
    for item in item_list:
        if item.get("type") == ITEM_VOICE:
            voice_item = item.get("voice_item") or {}
            voice_text = str(voice_item.get("text") or "").strip()
            if voice_text:
                return f"[微信语音转文字]: {voice_text}"
    return ""


def _extract_text(
    item_list: List[Dict[str, Any]], lookup: Optional[Callable[..., Optional[str]]] = None
) -> str:
    text = _message_text(item_list)
    # The bridge parses commands and their arguments from this same string.
    if re.match(r"^/[a-zA-Z][a-zA-Z0-9_-]*(?:\s|$)", text.lstrip()):
        return text
    if not text and not any(item.get("type") in MEDIA_ITEM_TYPES for item in item_list):
        return text
    quotes = _quote_lines(item_list, lookup)
    if not quotes:
        return text
    return "\n".join([QUOTE_HEADER, *quotes, "", "[本次消息]", text]).strip()


def _guess_chat_type(message: Dict[str, Any], account_id: str) -> Tuple[str, str]:
    room_id = str(message.get("room_id") or message.get("chat_room_id") or message.get("group_id") or "").strip()
    to_user_id = str(message.get("to_user_id") or "").strip()
    if room_id or (to_user_id and account_id and to_user_id != account_id and message.get("msg_type") == 1):
        return "group", room_id or to_user_id or str(message.get("from_user_id") or "")
    return "dm", str(message.get("from_user_id") or "")


class WeixinILinkClient:
    """Self-contained Weixin iLink long-polling + outbound client."""

    def __init__(
        self,
        *,
        accounts_dir: Path,
        cache_dir: Path,
        account_id: str,
        token: str = "",
        base_url: str = ILINK_BASE_URL,
        cdn_base_url: str = WEIXIN_CDN_BASE_URL,
        dm_policy: str = "open",
        allow_from: Optional[List[str]] = None,
        group_policy: str = "disabled",
        group_allow_from: Optional[List[str]] = None,
        on_message: Optional[Callable[[InboundWeixinMessage], Awaitable[None]]] = None,
    ):
        self.accounts_dir = accounts_dir
        self.cache_dir = cache_dir
        self.account_id = account_id.strip()
        persisted = read_json(accounts_dir / f"{self.account_id}.json") or {}
        self.token = (token or str(persisted.get("token") or "")).strip()
        self.owner_user_id = str(persisted.get("user_id") or "").strip()
        self.base_url = ilink_host((str(persisted.get("base_url") or base_url) or ILINK_BASE_URL).rstrip("/"))
        self.cdn_base_url = (cdn_base_url or WEIXIN_CDN_BASE_URL).rstrip("/")

        self.dm_policy = dm_policy.lower()
        self.allow_from = [u.strip() for u in (allow_from or []) if u.strip()]
        self.group_policy = group_policy.lower()
        self.group_allow_from = [g.strip() for g in (group_allow_from or []) if g.strip()]
        self.on_message = on_message

        self.token_store = ContextTokenStore(accounts_dir)
        self.typing_cache = TypingTicketCache()
        self._quotes = _QuoteCache()
        self._scoped_quotes = False
        self.inbound_gate = None
        self.dedup = MessageDeduplicator()
        self._fallback = MessageDeduplicator(7)
        self._incoming = asyncio.Lock()
        self._inbound_tasks = set()
        self._progress = Progress()
        self._outgoing = asyncio.Lock()
        self._lock = FileLock(accounts_dir / f"{self.account_id}.poll.lock")

        self._running = False
        self._poll_session: Optional[aiohttp.ClientSession] = None
        self._send_session: Optional[aiohttp.ClientSession] = None
        self._poll_task: Optional[asyncio.Task[None]] = None
        self._send_text_gate = asyncio.Lock()
        self._send_chunk_delay_seconds = 1.2
        self._send_chunk_retries = 4
        self._send_chunk_retry_delay_seconds = 1.0
        self._rate_limit_until = 0.0

    def _sync_path(self) -> Path:
        return self.accounts_dir / f"{self.account_id}.sync.json"

    def _load_sync_buf(self) -> str:
        data = read_json(self._sync_path())
        return str(data.get("get_updates_buf") or "") if isinstance(data, dict) else ""

    def _save_sync_buf(self, sync_buf: str) -> None:
        atomic_json_write(self._sync_path(), {"get_updates_buf": sync_buf})

    def _is_dm_allowed(self, sender_id: str) -> bool:
        return (
            self.dm_policy == "allowlist"
            and self.allow_from == [sender_id]
            and sender_id == self.owner_user_id
        )

    def _is_group_allowed(self, group_id: str) -> bool:
        return False

    async def start(self) -> None:
        if not self.account_id or not self.token:
            raise RuntimeError("Weixin account_id and token are required")
        if not self._lock.acquire():
            raise RuntimeError(
                f"Another process already holds the poll lock for {self.account_id} "
                f"({self.accounts_dir / f'{self.account_id}.poll.lock'})"
            )
        self._running = True
        self._poll_session = _new_session()
        self._send_session = _new_session(
            timeout=aiohttp.ClientTimeout(total=None, connect=None, sock_connect=None, sock_read=None)
        )
        self.token_store.restore(self.account_id)
        self._poll_task = asyncio.create_task(self._poll_loop(), name="weixin-ilink-poll")
        logger.info("Connected Weixin iLink")

    async def stop(self) -> None:
        self._running = False
        if self._poll_task and not self._poll_task.done():
            self._poll_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._poll_task
        self._poll_task = None
        for pending in self._inbound_tasks:
            pending.cancel()
        await asyncio.gather(*self._inbound_tasks, return_exceptions=True)
        self._quotes.clear()
        for attr in ("_poll_session", "_send_session"):
            sess = getattr(self, attr)
            if sess and not sess.closed:
                await sess.close()
            setattr(self, attr, None)
        self._lock.release()
        logger.info("Disconnected Weixin iLink")

    async def _recycle_poll_session(self) -> None:
        if not self._running:
            return
        old, self._poll_session = self._poll_session, _new_session()
        if old and not old.closed:
            with contextlib.suppress(Exception):
                await old.close()

    async def _poll_loop(self) -> None:
        assert self._poll_session is not None
        sync_buf = self._load_sync_buf()
        timeout_ms = LONG_POLL_TIMEOUT_MS
        consecutive_failures = 0

        async def backoff() -> int:
            streak_done = consecutive_failures >= MAX_CONSECUTIVE_FAILURES
            await asyncio.sleep(BACKOFF_DELAY_SECONDS if streak_done else RETRY_DELAY_SECONDS)
            return 0 if streak_done else consecutive_failures

        while self._running:
            try:
                try:
                    response = await _api_post(
                        self._poll_session,
                        base_url=self.base_url,
                        endpoint=EP_GET_UPDATES,
                        payload={"get_updates_buf": sync_buf},
                        token=self.token,
                        timeout_ms=timeout_ms,
                    )
                except TIMEOUT_ERRORS:
                    response = {"ret": 0, "msgs": [], "get_updates_buf": sync_buf}

                suggested_timeout = response.get("longpolling_timeout_ms")
                if isinstance(suggested_timeout, int) and suggested_timeout > 0:
                    timeout_ms = suggested_timeout

                ret, errcode = response.get("ret", 0), response.get("errcode", 0)
                if ret not in {0, None} or errcode not in {0, None}:
                    if _is_session_expired(response, ret, errcode):
                        logger.error(
                            "Weixin iLink session expired (ret=%s errcode=%s); stop service, run wx-ctl login, then start service; pausing 10m",
                            ret,
                            errcode,
                        )
                        await asyncio.sleep(600)
                        consecutive_failures = 0
                        continue
                    consecutive_failures += 1
                    logger.warning(
                        "getUpdates failed ret=%s errcode=%s errmsg=%s (%d/%d)",
                        ret,
                        errcode,
                        response.get("errmsg", ""),
                        consecutive_failures,
                        MAX_CONSECUTIVE_FAILURES,
                    )
                    consecutive_failures = await backoff()
                    continue

                consecutive_failures = 0
                # A whole poll result has already arrived, including rows
                # delayed below by the in-flight task limit.
                stamp = self.inbound_gate.arrival(self.owner_user_id) if self.inbound_gate else None
                for message in response.get("msgs") or []:
                    # Keep fetching while a previous media download holds the ordered lock.
                    if len(self._inbound_tasks) >= 128:
                        await asyncio.wait(self._inbound_tasks, return_when=asyncio.FIRST_COMPLETED)
                    task = asyncio.create_task(self._handle_raw_message(message, stamp))
                    self._inbound_tasks.add(task)
                    task.add_done_callback(self._inbound_tasks.discard)

                new_buf = str(response.get("get_updates_buf") or "")
                if new_buf and new_buf != sync_buf:
                    sync_buf = new_buf
                    await asyncio.to_thread(self._save_sync_buf, sync_buf)

            except asyncio.CancelledError:
                break
            except Exception as exc:
                consecutive_failures += 1
                logger.error(
                    "poll loop error (%d/%d): %s", consecutive_failures, MAX_CONSECUTIVE_FAILURES, exc
                )
                consecutive_failures = await backoff()
                if consecutive_failures == 0:
                    await self._recycle_poll_session()

    async def _save_media_bytes(self, data: bytes, filename: str) -> str:
        def write():
            clean = Path(re.sub(r"[^\w.-]+", "_", Path(filename).name) or "media.bin")
            name = clean.stem[:48] + clean.suffix[:16]
            with cache_attachment(self.cache_dir, name) as (dest, stream):
                stream.write(data)
            return str(dest)

        return await asyncio.to_thread(write)

    async def _download_item_media(self, item: Dict[str, Any]) -> Tuple[Optional[str], str]:
        assert self._poll_session is not None
        itype = item.get("type")
        spec_map = {
            ITEM_IMAGE: ("image_item", 30.0, "image.jpg", "image/jpeg"),
            ITEM_VIDEO: ("video_item", 120.0, "video.mp4", "video/mp4"),
            ITEM_FILE: ("file_item", 60.0, None, None),
            ITEM_VOICE: ("voice_item", 60.0, "voice.silk", "audio/silk"),
        }
        if itype not in spec_map:
            return None, ""
        item_key, timeout_s, default_name, fixed_mime = spec_map[itype]
        payload = item.get(item_key) or {}
        media = payload.get("media") or {}
        if not media.get("encrypt_query_param") and not media.get("full_url"):
            return None, ""
        filename = str(payload.get("file_name") or default_name or "document.bin")
        mime = fixed_mime or mimetypes.guess_type(filename)[0] or "application/octet-stream"
        try:
            aes_key_b64 = media.get("aes_key")
            if item_key == "image_item" and payload.get("aeskey"):
                aes_key_b64 = (
                    base64.b64encode(bytes.fromhex(str(payload.get("aeskey")))).decode("ascii") or aes_key_b64
                )
            data = await _download_and_decrypt_media(
                self._poll_session,
                cdn_base_url=self.cdn_base_url,
                encrypted_query_param=media.get("encrypt_query_param"),
                aes_key_b64=aes_key_b64,
                full_url=media.get("full_url"),
                timeout_seconds=timeout_s,
            )
            saved = await self._save_media_bytes(data, filename)
            return saved, mime
        except Exception as exc:
            logger.warning("Failed to download inbound %s: %s", item_key, exc)
            return None, mime

    def isolate_quotes(self):
        # After a Bot change the phone may still quote a message from any
        # previous Bot. Only IDs observed since the switch can supply context.
        self._quotes.clear()
        self._scoped_quotes = True

    async def _handle_raw_message(self, message, stamp=None):
        if self.inbound_gate and stamp is None:
            stamp = self.inbound_gate.arrival(self.owner_user_id)
        # One allowed sender. Preserve arrival order across slow CDN downloads.
        async with self._incoming:
            await self._process_message(message, stamp)

    async def _process_message(self, message, stamp=None):
        try:
            sender_id = str(message.get("from_user_id") or "").strip()
            message_id = str(message.get("message_id") or "").strip()
            if not sender_id or sender_id == self.account_id:
                return
            chat_type, chat_id = _guess_chat_type(message, self.account_id)
            if chat_type == "group":
                if not self._is_group_allowed(chat_id):
                    return
            elif not self._is_dm_allowed(sender_id):
                logger.warning("Blocked unauthorized DM from %s", safe_id(sender_id))
                return

            if self.inbound_gate and stamp is None:
                stamp = self.inbound_gate.arrival(chat_id)
            item_list = message.get("item_list") or []
            scope = (self.account_id, chat_id)
            ids, raw = _inbound_text_record(message, item_list)
            if not ids:
                # Even an unindexable message can make a previously seen ID ambiguous.
                self._quotes.block(scope, _server_ids(message.get("message_id")))
                for item in item_list:
                    self._quotes.block(scope, _server_ids(item.get("msg_id")))
            dedup_id = message_id or (ids[0] if ids else "")
            if dedup_id and self.dedup.is_duplicate(dedup_id):
                self._quotes.put(scope, ids, raw, duplicate=True)
                return

            context_token = str(message.get("context_token") or "").strip()
            if context_token:
                await self.token_store.set(self.account_id, sender_id, context_token)
            if self.inbound_gate:
                attached = False
                for item in item_list:
                    ref = item.get("ref_msg")
                    source = ref.get("message_item") if isinstance(ref, dict) else None
                    if item.get("type") in MEDIA_ITEM_TYPES or (
                        isinstance(source, dict) and source.get("type") in MEDIA_ITEM_TYPES
                    ):
                        attached = True
                        break
                if reason := self.inbound_gate.refusal(chat_id, _message_text(item_list), attached, stamp):
                    self._quotes.block(scope, ids)
                    await self.send_text(chat_id, reason)
                    return

            def lookup(*reference_ids: str) -> Optional[str]:
                # A reference cannot identify the message currently being received.
                if any(mid in ids for mid in reference_ids):
                    return None
                return self._quotes.get(scope, *reference_ids)

            if self._scoped_quotes:
                # Drop unverified inline titles, nested text and referenced
                # media before either quote extraction or CDN download.
                scoped = []
                for item in item_list:
                    ref = item.get("ref_msg")
                    if isinstance(ref, dict):
                        source = ref.get("message_item")
                        mid = source.get("msg_id") if isinstance(source, dict) else None
                        item = dict(item, ref_msg={"svr_id": ref.get("svr_id"), "message_item": {"msg_id": mid}})
                    scoped.append(item)
                item_list = scoped
            text = _extract_text(item_list, lookup)
            if text and not dedup_id and not any(it.get("type") in MEDIA_ITEM_TYPES for it in item_list):
                if self._fallback.is_duplicate(f"content:{sender_id}:{hashlib.md5(text.encode()).hexdigest()}"):
                    return
            # Resolve first, then retain only the new text, before any batching.
            if self.inbound_gate and _SWITCH.match(raw):
                self._quotes.block(scope, ids)
            else:
                self._quotes.put(scope, ids, raw)

            if self._poll_session and not self.typing_cache.get(sender_id):
                asyncio.create_task(
                    self._fetch_typing_ticket(self._poll_session, sender_id, context_token or None)
                )

            media_paths: List[str] = []
            media_types: List[str] = []
            for item in item_list:
                ref = item.get("ref_msg")
                ref_item = ref.get("message_item") if isinstance(ref, dict) else None
                candidates = (item, ref_item) if isinstance(ref_item, dict) else (item,)
                for cand in candidates:
                    if cand.get("type") not in MEDIA_ITEM_TYPES:
                        continue
                    path, mime = await self._download_item_media(cand)
                    if path:
                        media_paths.append(path)
                        media_types.append(mime)

            if not text and not media_paths:
                return

            event = InboundWeixinMessage(
                sender_id=sender_id,
                chat_id=chat_id,
                chat_type=chat_type,
                message_id=message_id,
                text=text,
                media_paths=media_paths,
                media_types=media_types,
                timestamp=time.time(),
                arrival=stamp,
            )
            logger.info(
                "Inbound Weixin %s from=%s text_len=%d media=%d",
                chat_type,
                safe_id(sender_id),
                len(text),
                len(media_paths),
            )
            if self.on_message:
                await self.on_message(event)
        except Exception as exc:
            logger.error("Unhandled error processing inbound Weixin message: %s", exc, exc_info=True)

    async def _fetch_typing_ticket(
        self, session: aiohttp.ClientSession, user_id: str, context_token: Optional[str]
    ) -> Optional[str]:
        try:
            payload: Dict[str, Any] = {"ilink_user_id": user_id}
            if context_token:
                payload["context_token"] = context_token
            resp = await _api_post(
                session,
                base_url=self.base_url,
                endpoint=EP_GET_CONFIG,
                payload=payload,
                token=self.token,
                timeout_ms=CONFIG_TIMEOUT_MS,
            )
            ticket = str(resp.get("typing_ticket") or "")
            if ticket:
                self.typing_cache.set(user_id, ticket)
                return ticket
        except Exception as exc:
            logger.debug("getConfig failed for %s: %s", safe_id(user_id), exc)
        return None

    async def set_typing(self, chat_id: str, start: bool = True) -> None:
        if not self._send_session or not self.token:
            return
        ticket = self.typing_cache.get(chat_id)
        if not ticket:
            ticket = await self._fetch_typing_ticket(
                self._send_session, chat_id, self.token_store.get(self.account_id, chat_id)
            )
        if not ticket:
            return
        with contextlib.suppress(Exception):
            await _api_post(
                self._send_session,
                base_url=self.base_url,
                endpoint=EP_SEND_TYPING,
                token=self.token,
                timeout_ms=CONFIG_TIMEOUT_MS,
                payload={
                    "ilink_user_id": chat_id,
                    "typing_ticket": ticket,
                    "status": TYPING_START if start else TYPING_STOP,
                },
            )

    async def _send_items_raw(
        self,
        *,
        to: str,
        item_list: List[Dict[str, Any]],
        context_token: Optional[str],
        client_id: str,
    ) -> Dict[str, Any]:
        assert self._send_session is not None
        message: Dict[str, Any] = {
            "from_user_id": "",
            "to_user_id": to,
            "client_id": client_id,
            "message_type": MSG_TYPE_BOT,
            "message_state": MSG_STATE_FINISH,
            "item_list": item_list,
        }
        if context_token:
            message["context_token"] = context_token
        return await _api_post(
            self._send_session,
            base_url=self.base_url,
            endpoint=EP_SEND_MESSAGE,
            payload={"msg": message},
            token=self.token,
            timeout_ms=API_TIMEOUT_MS,
        )

    async def _send_text_chunk(
        self, *, chat_id: str, chunk: str, context_token: Optional[str], client_id: str
    ) -> None:
        async with self._send_text_gate:
            retried_without_token = False
            attempt = 0
            last_error: Optional[Exception] = None
            while True:
                cooldown = self._rate_limit_until - time.monotonic()
                if cooldown > 0:
                    await asyncio.sleep(min(cooldown, 10.0))
                require_current()
                try:
                    resp = await self._send_items_raw(
                        to=chat_id,
                        item_list=[{"type": ITEM_TEXT, "text_item": {"text": chunk}}],
                        context_token=context_token,
                        client_id=client_id,
                    )
                    ret, errcode = resp.get("ret"), resp.get("errcode")
                    if (ret is not None and ret != 0) or (errcode is not None and errcode != 0):
                        errmsg = resp.get("errmsg") or resp.get("msg")
                        if (
                            _is_session_expired(resp, ret, errcode)
                            and not retried_without_token
                            and context_token
                        ):
                            retried_without_token = True
                            context_token = None
                            self.token_store.pop(self.account_id, chat_id)
                            logger.warning(
                                "Context token expired for %s; retrying tokenless", safe_id(chat_id)
                            )
                            continue
                        if _is_stale_session_ret(ret, errcode, errmsg):
                            last_error = RuntimeError(
                                f"iLink session not ready (ret={ret} errcode={errcode} errmsg={errmsg}); user must message bot first"
                            )
                            break
                        if ret == RATE_LIMIT_ERRCODE or errcode == RATE_LIMIT_ERRCODE:
                            self._rate_limit_until = time.monotonic() + 5.0
                            if attempt >= self._send_chunk_retries:
                                last_error = RuntimeError(f"iLink rate limited: {errmsg}")
                                break
                            attempt += 1
                            await asyncio.sleep(3.0 * attempt)
                            continue
                        raise RuntimeError(
                            f"iLink sendmessage error: ret={ret} errcode={errcode} errmsg={errmsg}"
                        )
                except Exception as exc:
                    require_current()
                    last_error = exc
                    if attempt >= self._send_chunk_retries:
                        break
                    attempt += 1
                    await asyncio.sleep(self._send_chunk_retry_delay_seconds * attempt)
                else:
                    # Index outside the retry handler. A cache error must never resend a chunk.
                    ids = _server_ids(resp.get("message_id"))
                    valid_status = all(type(resp.get(k, 0)) is int for k in ("ret", "errcode"))
                    if ids and ids[0] != client_id and valid_status:
                        with contextlib.suppress(Exception):
                            self._quotes.put((self.account_id, chat_id), ids, chunk, outbound=True)
                    return
            assert last_error is not None
            raise last_error

    async def send_text(self, chat_id: str, text: str) -> List[str]:
        if not self._is_dm_allowed(chat_id):
            raise ValueError("Destination refused")
        chunks = split_weixin_chunks(text, MAX_MESSAGE_LENGTH)
        if not chunks:
            return []
        async with self._outgoing:
            context_token = self.token_store.get(self.account_id, chat_id)
            key, ids = self._progress.begin(chat_id, text)
            for idx, chunk in enumerate(chunks):
                require_current()
                if idx < len(ids):
                    continue
                cid = f"orca-wx-{uuid.uuid4().hex}"
                await self._send_text_chunk(
                    chat_id=chat_id, chunk=chunk, context_token=context_token, client_id=cid
                )
                ids.append(cid)
                if idx + 1 < len(chunks):
                    await asyncio.sleep(self._send_chunk_delay_seconds)
            self._progress.finish(key)
            return ids

    async def send_file(self, chat_id: str, file_path: str, caption: str = "") -> str:
        assert self._send_session is not None
        if not self._is_dm_allowed(chat_id):
            raise ValueError("Destination refused")
        p = Path(file_path).expanduser()
        plaintext = await asyncio.to_thread(
            read_attachment, self.accounts_dir.parent.parent, str(p), 100 * 1024 * 1024
        )
        mime = mimetypes.guess_type(p.name)[0] or "application/octet-stream"
        if mime.startswith("image/"):
            media_type, builder = MEDIA_IMAGE, _image_item
        elif mime.startswith("video/"):
            media_type, builder = MEDIA_VIDEO, _video_item
        else:
            media_type, builder = MEDIA_FILE, _file_item

        filekey = secrets.token_hex(16)
        aes_key = secrets.token_bytes(16)
        rawsize = len(plaintext)
        rawfilemd5 = hashlib.md5(plaintext).hexdigest()
        ciphertext = _aes128_ecb_encrypt(plaintext, aes_key)

        require_current()
        upload_resp = await _api_post(
            self._send_session,
            base_url=self.base_url,
            endpoint=EP_GET_UPLOAD_URL,
            token=self.token,
            timeout_ms=API_TIMEOUT_MS,
            payload={
                "filekey": filekey,
                "media_type": media_type,
                "to_user_id": chat_id,
                "rawsize": rawsize,
                "rawfilemd5": rawfilemd5,
                "filesize": len(ciphertext),
                "no_need_thumb": True,
                "aeskey": aes_key.hex(),
            },
        )
        upload_param = str(upload_resp.get("upload_param") or "")
        upload_url = str(upload_resp.get("upload_full_url") or "") or (
            upload_param
            and f"{self.cdn_base_url}/upload?encrypted_query_param={quote(upload_param, safe='')}&filekey={quote(filekey, safe='')}"
        )
        if not upload_url:
            raise RuntimeError(f"getUploadUrl failed: {upload_resp}")

        _assert_weixin_cdn_url(upload_url)
        require_current()
        encrypted_query_param = await _upload_ciphertext(
            self._send_session, ciphertext=ciphertext, upload_url=upload_url
        )
        item = builder(
            encrypt_query_param=encrypted_query_param,
            aes_key_for_api=base64.b64encode(aes_key.hex().encode("ascii")).decode("ascii"),
            ciphertext_size=len(ciphertext),
            plaintext_size=rawsize,
            filename=p.name,
            rawfilemd5=rawfilemd5,
        )
        if caption.strip():
            await self.send_text(chat_id, caption.strip())

        context_token = self.token_store.get(self.account_id, chat_id)
        cid = f"orca-wx-media-{uuid.uuid4().hex}"
        retried_without_token = False
        while True:
            require_current()
            resp = await self._send_items_raw(
                to=chat_id, item_list=[item], context_token=context_token, client_id=cid
            )
            ret, errcode = resp.get("ret"), resp.get("errcode")
            if (ret is None or ret == 0) and (errcode is None or errcode == 0):
                return cid
            if _is_session_expired(resp, ret, errcode) and not retried_without_token and context_token:
                retried_without_token = True
                context_token = None
                self.token_store.pop(self.account_id, chat_id)
                continue
            errmsg = resp.get("errmsg") or resp.get("msg")
            raise RuntimeError(f"iLink media send failed: ret={ret} errcode={errcode} errmsg={errmsg}")


def render_qr(value, path, open_qr=False, print_link=False):
    import qrcode

    if not value:
        raise ValueError("Missing QR content")
    qr = qrcode.QRCode(box_size=16, border=4)
    qr.add_data(value)
    qr.make(fit=True)
    png = io.BytesIO()
    qr.make_image().save(png, format="PNG")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic(path, png.getvalue())
    print(f"PNG: {path}", flush=True)
    if open_qr:
        if sys.platform == "darwin":
            subprocess.run(["/usr/bin/open", str(path)], check=False)
        elif os.name == "nt":
            os.startfile(str(path))
    if print_link or (
        not open_qr and sys.stdout and sys.stdout.isatty() and not os.getenv("ORCA_AGENT_SESSION_ID")
    ):
        print(f"扫码链接（请勿转发）: {value}")
        with contextlib.suppress(UnicodeError, OSError):
            qr.print_ascii(invert=True)


def ilink_host(value):
    parsed = urlparse(value)
    if (
        parsed.scheme != "https"
        or parsed.port not in (None, 443)
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.params
        or parsed.query
        or parsed.fragment
        or not re.fullmatch(
            r"https://(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+weixin\.qq\.com(?::443)?", value, re.I
        )
    ):
        raise ValueError("Unexpected iLink host")
    return value


async def qr_login(
    accounts_dir: Path,
    *,
    qr_out=None,
    print_link=False,
    open_qr=False,
    expected_owner=None,
    bot_type: str = "3",
    timeout_seconds: int = 480,
) -> Optional[Dict[str, str]]:
    """Interactive WeChat QR code login that saves credentials to accounts_dir."""
    private_dir(accounts_dir)
    qr_out = qr_out or accounts_dir.parent.parent / "login-qr.png"
    async with _new_session() as session:
        qr_resp = await _api_get(
            session,
            base_url=ILINK_BASE_URL,
            endpoint=f"{EP_GET_BOT_QR}?bot_type={bot_type}",
            timeout_ms=QR_TIMEOUT_MS,
        )
        qrcode_value = str(qr_resp.get("qrcode") or "")
        qrcode_url = str(qr_resp.get("qrcode_img_content") or "")
        if not qrcode_value:
            raise RuntimeError("Missing iLink QR code")

        print("\n请使用手机微信扫描下方二维码登录 iLink 网关：")
        render_qr(qrcode_url or qrcode_value, qr_out, open_qr, print_link)

        deadline = time.monotonic() + timeout_seconds
        current_base_url = ILINK_BASE_URL
        refresh_count = 0
        while time.monotonic() < deadline:
            try:
                status_resp = await _api_get(
                    session,
                    base_url=current_base_url,
                    endpoint=f"{EP_GET_QR_STATUS}?qrcode={qrcode_value}",
                    timeout_ms=QR_TIMEOUT_MS,
                )
            except TIMEOUT_ERRORS:
                continue
            except Exception as exc:
                logger.warning("QR poll failed (%s)", type(exc).__name__)
                await asyncio.sleep(1)
                continue

            status = str(status_resp.get("status") or "wait")
            if status == "wait":
                print(".", end="", flush=True)
            elif status == "scaned":
                print("\n已扫码，请在手机微信上点击确认...")
            elif status == "scaned_but_redirect" and status_resp.get("redirect_host"):
                current_base_url = ilink_host(f"https://{status_resp['redirect_host']}")
                print("切换登录区域…")
            elif status == "expired":
                current_base_url = ILINK_BASE_URL
                refresh_count += 1
                if refresh_count > 3:
                    print("\n二维码多次过期，已退出。")
                    return None
                print(f"\n二维码已过期，正在自动刷新 ({refresh_count}/3)...")
                qr_resp = await _api_get(
                    session,
                    base_url=ILINK_BASE_URL,
                    endpoint=f"{EP_GET_BOT_QR}?bot_type={bot_type}",
                    timeout_ms=QR_TIMEOUT_MS,
                )
                qrcode_value = str(qr_resp.get("qrcode") or "")
                qrcode_url = str(qr_resp.get("qrcode_img_content") or "")
                render_qr(qrcode_url or qrcode_value, qr_out, open_qr, print_link)
            elif status == "confirmed":
                account_id = str(status_resp.get("ilink_bot_id") or "")
                token = str(status_resp.get("bot_token") or "")
                base_url = str(status_resp.get("baseurl") or ILINK_BASE_URL).rstrip("/")
                user_id = str(status_resp.get("ilink_user_id") or "")
                ilink_host(base_url)
                if not user_id.strip() or (expected_owner and expected_owner != user_id):
                    raise ValueError("Missing or mismatched WeChat owner")
                if not account_id or any(c in account_id for c in "/\\:") or not token:
                    raise RuntimeError("QR confirmed but missing ilink_bot_id or bot_token")
                saved_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                atomic_json_write(
                    accounts_dir / f"{account_id}.json",
                    {"token": token, "base_url": base_url, "user_id": user_id, "saved_at": saved_at},
                )
                print("\n微信连接成功，已绑定主人。")
                return {"account_id": account_id, "token": token, "base_url": base_url, "user_id": user_id}
            await asyncio.sleep(1)
    return None
