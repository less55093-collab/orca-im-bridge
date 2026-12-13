"""Private one-request IPC for both channels."""

import asyncio
import contextlib
import hmac
import json
import os
import secrets
import stat
import tempfile
from pathlib import Path

from .config import TIMEOUT_ERRORS, atomic
from .privacy import check

LIMIT = 256 * 1024
LOOPBACK = "127.0.0.1"


def endpoint(state):
    return state / ("bridge.endpoint.json" if os.name == "nt" else "bridge.sock")


def authenticate(req, token):
    if not isinstance(req, dict):
        raise ValueError("Invalid request")
    if token is not None:
        supplied = req.pop("token", None)
        if not isinstance(supplied, str) or not hmac.compare_digest(supplied.encode(), token.encode()):
            raise ValueError("Unauthorized")
    return req


@contextlib.contextmanager
def short_socket(path):
    """AF_UNIX has only 104 bytes on macOS. Keep the actual node in private state."""
    if len(os.fsencode(path)) < 104:
        yield str(path)
        return
    with tempfile.TemporaryDirectory(prefix="im-", dir="/tmp") as tmp:
        alias = Path(tmp) / "s"
        alias.symlink_to(path.parent.resolve(), target_is_directory=True)
        yield str(alias / path.name)


async def start(owner, path, *, tcp=None):
    tcp = os.name == "nt" if tcp is None else tcp
    check(path.parent.lstat(), 0o700, stat.S_ISDIR)
    owner._ipc_token = None
    if tcp:
        owner._ipc_token = secrets.token_hex(32)
        server = await asyncio.start_server(
            owner._handle_ipc_client, LOOPBACK, 0, limit=LIMIT, start_serving=False
        )
    else:
        try:
            check(path.lstat(), 0o600, stat.S_ISSOCK)
            path.unlink()
        except FileNotFoundError:
            pass
        with short_socket(path) as address:
            server = await asyncio.start_unix_server(
                owner._handle_ipc_client, path=address, limit=LIMIT, start_serving=False
            )
    try:
        if not tcp:
            path.chmod(0o600)
            check(path.lstat(), 0o600, stat.S_ISSOCK)
        await server.start_serving()
        if tcp:
            data = dict(host=LOOPBACK, port=server.sockets[0].getsockname()[1], token=owner._ipc_token)
            atomic(path, json.dumps(data).encode())
        return server
    except BaseException:
        server.close()
        await server.wait_closed()
        raise


async def call(path, payload, timeout=60, *, tcp=None):
    tcp = os.name == "nt" if tcp is None else tcp
    try:
        check(path.parent.lstat(), 0o700, stat.S_ISDIR)
        check(path.lstat(), 0o600, stat.S_ISREG if tcp else stat.S_ISSOCK)
        if tcp:
            ep = json.loads(path.read_bytes())
            if ep["host"] != LOOPBACK or type(ep["port"]) != int or not 0 < ep["port"] < 65536:
                raise ValueError("Invalid local endpoint")
            payload = dict(payload, token=ep["token"])
    except FileNotFoundError:
        raise RuntimeError("Bridge is not running (missing control socket)") from None
    data = (json.dumps(payload, ensure_ascii=False) + "\n").encode()
    if len(data) >= LIMIT:
        raise ValueError("Control request exceeds 256 KiB")
    address_context = contextlib.nullcontext() if tcp else short_socket(path)
    with address_context as address:
        connect = (
            asyncio.open_connection(LOOPBACK, ep["port"], limit=LIMIT)
            if tcp
            else asyncio.open_unix_connection(address, limit=LIMIT)
        )
        reader, writer = await asyncio.wait_for(connect, 5)
    try:
        writer.write(data)
        await asyncio.wait_for(writer.drain(), 5)
        line = await asyncio.wait_for(reader.readline(), timeout)
        return json.loads(line) if line else {"ok": False, "error": "Empty bridge response"}
    finally:
        writer.close()
        with contextlib.suppress(OSError, *TIMEOUT_ERRORS):
            await asyncio.wait_for(writer.wait_closed(), 2)
