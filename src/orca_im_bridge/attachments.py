"""Shared no-follow local attachment reader."""

import contextlib
import os
import stat
import sys
from pathlib import Path


class UnsafeAttachment(ValueError):
    pass


def _file_identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _check_attachment(info: os.stat_result, limit) -> None:
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
        or not 0 < info.st_size <= limit
    ):
        raise UnsafeAttachment("attachment type, owner or size refused")


def read_attachment(state_dir: Path, path: str, limit: int) -> bytes:
    """Read the explicitly named file through pinned, no-follow descriptors."""
    if (
        not isinstance(path, str)
        or not path.startswith("/")
        or len(path) > 4096
        or any(ord(char) < 32 for char in path)
    ):
        raise UnsafeAttachment("attachment path refused")
    parts = path[1:].split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise UnsafeAttachment("attachment path refused")
    blocked = {
        ".ssh",
        ".gnupg",
        ".aws",
        "state",
        "bot.json",
        "config.json",
        ".env",
        "login-qr.png",
        "keychains",
    }
    if any(part.casefold() in blocked for part in parts):
        raise UnsafeAttachment("sensitive attachment refused")
    if sys.platform == "darwin" and parts[0] in {"tmp", "var"}:
        # Use Apple's fixed system paths. Do not resolve arbitrary symlinks.
        parts.insert(0, "private")

    protected = _file_identity(state_dir.stat(follow_symlinks=False))
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with contextlib.ExitStack() as cleanup:
        directory = os.open("/", directory_flags)
        cleanup.callback(os.close, directory)
        for part in parts[:-1]:
            directory = os.open(part, directory_flags, dir_fd=directory)
            cleanup.callback(os.close, directory)
            if _file_identity(os.fstat(directory)) == protected:
                raise UnsafeAttachment("attachment path refused")
        name = parts[-1]
        before = os.stat(name, dir_fd=directory, follow_symlinks=False)
        _check_attachment(before, limit)
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            _check_attachment(info, limit)
            if _file_identity(info) != _file_identity(before):
                raise UnsafeAttachment("attachment changed before reading")
            data = stream.read(limit + 1)
            after = os.fstat(stream.fileno())
            _check_attachment(after, limit)
            if (
                len(data) != info.st_size
                or after.st_size != info.st_size
                or after.st_mtime_ns != info.st_mtime_ns
                or after.st_ctime_ns != info.st_ctime_ns
            ):
                raise UnsafeAttachment("attachment changed while reading")
    return data
