"""Shared no-follow local attachment reader."""

import contextlib
import datetime as dt
import os
import re
import stat
import sys
import uuid
from pathlib import Path

from .config import private_dir
from .privacy import check, linked, windows_owned


class UnsafeAttachment(ValueError):
    pass


def _file_identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _check_attachment(info: os.stat_result, limit) -> None:
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or (os.name != "nt" and info.st_uid != os.getuid())
        or not 0 < info.st_size <= limit
    ):
        raise UnsafeAttachment("attachment type, owner or size refused")


def read_attachment(state_dir, path, limit):
    try:
        return _read(state_dir, path, limit)
    except UnsafeAttachment:
        raise
    except (ValueError, OSError, RuntimeError):
        raise UnsafeAttachment("attachment path unavailable") from None


def _read(state_dir: Path, path: str, limit: int) -> bytes:
    """Read the explicitly named file through pinned, no-follow descriptors."""
    if (
        not isinstance(path, str)
        or not Path(path).is_absolute()
        or len(path) > 4096
        or any(ord(char) < 32 for char in path)
    ):
        raise UnsafeAttachment("attachment path refused")
    source = Path(path)
    win = os.name == "nt"
    parts = re.split(r"[\\/]", path[3:]) if win else path[1:].split("/")
    if not parts or any(p in {"", ".", ".."} for p in parts):
        raise UnsafeAttachment("attachment path refused")
    lower = [p.casefold() for p in parts]
    if (
        set(lower) & {".ssh", ".gnupg", ".aws", ".azure", ".kube", "keychains"}
        or lower[-1] in {".env", "login-qr.png"}
        or (".orca" in lower and lower[-1] == "bot.json")
    ):
        raise UnsafeAttachment("sensitive attachment refused")
    if win:
        if not re.fullmatch("[a-zA-Z]:", source.drive) or any(":" in p or p.rstrip(" .") != p for p in parts):
            raise UnsafeAttachment("invalid local path")
        if any(linked(p.lstat()) for p in (source, *source.parents)):
            raise UnsafeAttachment("linked attachment refused")
    real = source.resolve(strict=True)
    root = state_dir.resolve().parent
    if (
        real.is_relative_to(root / "state")
        or real == root / "config.json"
        or real.is_relative_to(root / "logs")
    ):
        raise UnsafeAttachment("sensitive attachment refused")
    if any(
        parent.name in {"weixin", "qq"}
        and (parent / "config.json").is_file()
        and (parent / "state").is_dir()
        and (real.is_relative_to(parent / "state") or real == parent / "config.json")
        for parent in real.parents
    ):
        raise UnsafeAttachment("bridge credentials refused")
    if win:
        if not windows_owned(source):
            raise UnsafeAttachment("attachment owner refused")
        before = source.stat()
        _check_attachment(before, limit)
        with os.fdopen(os.open(source, os.O_RDONLY | os.O_BINARY), "rb") as stream:
            info = os.fstat(stream.fileno())
            _check_attachment(info, limit)
            if _file_identity(before) != _file_identity(info):
                raise UnsafeAttachment("attachment changed before reading")
            data = stream.read(limit + 1)
            after = os.fstat(stream.fileno())
            if (
                any(
                    _file_identity(obj) != _file_identity(before)
                    or obj.st_mtime_ns != before.st_mtime_ns
                    or obj.st_size != len(data)
                    or obj.st_nlink != 1
                    for obj in (info, after, source.stat())
                )
                or source.resolve() != real
            ):
                raise UnsafeAttachment("attachment changed while reading")
        return data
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


@contextlib.contextmanager
def cache_attachment(cache_dir: Path, name: str):
    day = dt.date.today().isoformat()
    if not name or Path(name).name != name or ":" in name:
        raise ValueError("Unsafe media name")
    if os.name == "nt":
        check(cache_dir.lstat(), 0o700, stat.S_ISDIR)
        private_dir(cache_dir / day)
        path = cache_dir / day / f"{uuid.uuid4().hex}-{name}"
        with path.open("xb") as stream:
            try:
                yield path, stream
            except BaseException:
                stream.close()
                path.unlink(missing_ok=True)
                raise
        return
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with contextlib.ExitStack() as cleanup:
        cache_fd = os.open(cache_dir, directory_flags)
        cleanup.callback(os.close, cache_fd)
        cache_info = os.fstat(cache_fd)
        check(cache_info, 0o700, stat.S_ISDIR)
        with contextlib.suppress(FileExistsError):
            os.mkdir(day, mode=0o700, dir_fd=cache_fd)
        day_fd = os.open(day, directory_flags, dir_fd=cache_fd)
        cleanup.callback(os.close, day_fd)
        day_info = os.fstat(day_fd)
        check(day_info, 0o700, stat.S_ISDIR)
        basename = f"{uuid.uuid4().hex}-{name}"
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
