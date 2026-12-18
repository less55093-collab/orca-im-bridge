"""Orca runtime adapter shared by the two independent daemon processes."""

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from .delivery import require_current

logger = logging.getLogger("orca.im")
ORCA_PIPE_DRAIN_TIMEOUT_SECONDS = 3.0
ORCA_PROCESS_EXIT_TIMEOUT_SECONDS = 1.0


class NotSubmitted(RuntimeError):
    """The send client was never given the request on stdin."""


def check_native_start(method):
    try:
        require_current()
    except Exception:
        if method == "agentSession.send":
            raise NotSubmitted() from None
        raise


def creation_flags():
    if sys.platform == "win32":
        return subprocess.CREATE_NO_WINDOW if hasattr(subprocess, "CREATE_NO_WINDOW") else 0x08000000
    return 0


async def native_call(
    binary, home, method: str, params: Dict[str, Any], *, timeout: float = 15.0
) -> Dict[str, Any]:
    # agent send submits plain text. Use the installed app's own authenticated
    # runtime client to call the same structured RPC as the chat composer.
    resolved = Path(binary).resolve()
    if len(resolved.parents) < 3:
        raise NotSubmitted("Expected Orca application CLI path")
    contents = resolved.parents[2]
    electron = contents / "Orca.exe" if sys.platform == "win32" else contents / "MacOS/Orca"
    client = (
        contents
        / ("resources" if sys.platform == "win32" else "Resources")
        / "app.asar.unpacked/out/cli/runtime/client.js"
    )
    if not electron.is_file() or not client.is_file():
        raise NotSubmitted("当前 Orca 安装中找不到原生会话命令客户端。")
    script = """
const { readFileSync } = require('node:fs');
const { RuntimeClient } = require(process.argv[1]);
const { method, params, timeoutMs } = JSON.parse(readFileSync(0, 'utf8'));
new RuntimeClient().call(method, params, { timeoutMs }).then(
    response => process.stdout.write(JSON.stringify(response)),
    error => process.stdout.write(JSON.stringify({
        ok: false, error: { code: error.code, message: error.message }
    }))
);
"""
    request = json.dumps({"method": method, "params": params, "timeoutMs": int(timeout * 1000)}).encode()
    response = await run_process(
        home,
        (str(electron), "-e", script, str(client)),
        method,
        timeout + 5,
        input_bytes=request,
    )
    if response.get("ok") is not True or not isinstance(response.get("result"), dict):
        raise RuntimeError(f"Orca 未返回有效的 {method} 结果。")
    return response["result"]


async def run_process(
    home,
    argv: Tuple[str, ...],
    label: str,
    timeout: float,
    *,
    input_bytes: Optional[bytes] = None,
    allow_error_json: bool = False,
) -> Dict[str, Any]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("ORCA_") or k == "ORCA_CLI_COMMAND"}
    if input_bytes is not None:
        env.pop("NODE_OPTIONS", None)
        env["ELECTRON_RUN_AS_NODE"] = "1"

    async def launch():
        if input_bytes is not None:
            check_native_start(label)
        return await asyncio.create_subprocess_exec(
            *argv,
            cwd=str(home),
            creationflags=creation_flags(),
            env=env,
            stdin=asyncio.subprocess.PIPE if input_bytes is not None else None,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

    spawn = asyncio.create_task(launch())
    try:
        proc = await asyncio.shield(spawn)
    except OSError:
        if label == "agentSession.send":
            raise NotSubmitted() from None
        raise
    except asyncio.CancelledError:
        # Creation can finish after the caller is cancelled, with a child already running.
        with contextlib.suppress(Exception):
            await _kill_orca_process(await spawn)
        if label == "agentSession.send":
            raise NotSubmitted() from None
        raise

    input_started = False

    async def communicate():
        nonlocal input_started
        # Both spawn and wait_for can yield. The native client waits for
        # stdin before making its RPC, so a stale request is still avoidable.
        try:
            if input_bytes is not None:
                check_native_start(label)
        except Exception:
            await _kill_orca_process(proc)
            raise
        if input_bytes is not None:
            # communicate(input) schedules a separate stdin feeder. Place
            # the first write in this same event-loop turn as the check.
            input_started = True
            try:
                proc.stdin.write(input_bytes)
                proc.stdin.close()
            except Exception:
                await _kill_orca_process(proc)
                raise
        return await proc.communicate()

    try:
        stdout_b, _ = await asyncio.wait_for(communicate(), timeout=timeout)
    except (asyncio.TimeoutError, asyncio.CancelledError) as exc:
        await _kill_orca_process(proc)
        if label == "agentSession.send" and not input_started:
            raise NotSubmitted() from None
        if isinstance(exc, asyncio.CancelledError):
            raise
        raise RuntimeError(f"{label} timed out after {timeout}s") from exc
    if proc.returncode != 0:
        if allow_error_json:
            try:
                failure = json.loads(stdout_b.decode("utf-8"))
            except (ValueError, RecursionError):
                failure = None
            if _orca_error_code(failure):
                return failure
        raise RuntimeError(f"{label} exited {proc.returncode}")
    stdout_s = stdout_b.decode("utf-8", errors="replace").strip()
    try:
        return json.loads(stdout_s) if stdout_s else {}
    except ValueError:
        raise RuntimeError(f"{label} returned invalid JSON") from None


ORCA_MISSING_AGENT_CODES = {"agent_unknown", "target_not_found", "orca_target_not_found", "agent_not_found"}


def _orca_error_code(response: Any) -> str:
    if not isinstance(response, dict) or response.get("ok") is not False:
        return ""
    error = response.get("error")
    code = error.get("code") if isinstance(error, dict) else None
    return code if isinstance(code, str) and code.strip() else ""


async def _kill_orca_process(proc: asyncio.subprocess.Process) -> None:
    with contextlib.suppress(ProcessLookupError):
        proc.kill()
    try:
        await asyncio.wait_for(proc.communicate(), timeout=ORCA_PIPE_DRAIN_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        # A descendant can still own a write end after this child has exited.
        # Process has no public API for closing its individual read transports.
        for fd in (0, 1, 2):
            transport = proc._transport.get_pipe_transport(fd)
            if transport is not None:
                transport.close()
        try:
            await asyncio.wait_for(proc.wait(), timeout=ORCA_PROCESS_EXIT_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Orca process %s did not exit after cancellation", proc.pid)


def _native_mutation(
    method: str,
    session_id: str,
    fence: Any,
    fields: Dict[str, Any],
) -> Dict[str, Any]:
    if not isinstance(fence, int) or isinstance(fence, bool) or fence <= 0:
        raise RuntimeError("无法确认当前 Orca 会话的运行版本。")
    fingerprint = json.dumps(
        {"method": method, "sessionId": session_id, "fields": fields},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return {
        "envelope": {
            "sessionId": session_id,
            "clientOperationId": f"{int(time.time() * 1000)}-{uuid.uuid4().hex}",
            "expectedRuntimeFence": fence,
            "payloadFingerprint": hashlib.sha256(fingerprint).hexdigest(),
        },
        **fields,
    }


def _journal_text(item: Dict[str, Any], role: str) -> str:
    body = item.get("body") or {}
    if body.get("kind") != "message" or body.get("role") != role:
        return ""
    return "\n".join(
        block["text"]
        for block in body.get("blocks") or []
        if block.get("type") == "text" and block.get("text")
    ).strip()


def _journal_turn(item: Dict[str, Any]) -> Dict[str, Any]:
    body = item.get("body") or {}
    if body.get("kind") == "turn":
        return body
    return body.get("turnLifecycle") or {}


def _is_assistant_item(item: Dict[str, Any]) -> bool:
    body = item.get("body") or {}
    return body.get("kind") == "message" and body.get("role") == "assistant"
