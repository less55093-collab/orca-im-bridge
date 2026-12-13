"""Bound local logs and downloaded media retention."""

import asyncio
import contextlib
import logging
import re
import stat
import time
from collections import deque
from logging.handlers import RotatingFileHandler

from .privacy import check, linked


@contextlib.contextmanager
def setup_logging(root, verbose=False):
    logger = logging.getLogger("orca")
    old_level, old_propagate = logger.level, logger.propagate
    handlers = []
    try:
        for name, level in [("bridge.log", logging.DEBUG), ("bridge.error.log", logging.WARNING)]:
            path = root / name
            if path.exists() or path.is_symlink():
                info = path.lstat()
                if linked(info) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError("Unsafe log file")
            handler = RotatingFileHandler(path, maxBytes=2 * 1024**2, backupCount=3, encoding="utf-8")
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
            handler.setLevel(level)
            handlers.append(handler)
            logger.addHandler(handler)
        logger.setLevel(logging.DEBUG if verbose else logging.INFO)
        logger.propagate = False
        yield
    finally:
        for handler in handlers:
            logger.removeHandler(handler)
            handler.close()
        logger.setLevel(old_level)
        logger.propagate = old_propagate


def log_startup_failure(root, error):
    check(root.lstat(), 0o700, stat.S_ISDIR)
    (root / "logs").mkdir(mode=0o700, exist_ok=True)
    check((root / "logs").lstat(), 0o700, stat.S_ISDIR)
    with setup_logging(root / "logs"):
        logging.getLogger("orca").error("Bridge startup failed: %s", error)


def purge(cache, days=7):
    cutoff = time.time() - max(1, int(days)) * 86400
    for folder in cache.iterdir():
        if not re.fullmatch(r"\d{4}-\d\d-\d\d", folder.name) or linked(folder.lstat()) or not folder.is_dir():
            continue
        for media in folder.iterdir():
            if not linked(media.lstat()) and media.is_file() and media.stat().st_mtime < cutoff:
                media.unlink()
        with contextlib.suppress(OSError):
            folder.rmdir()


async def maintain(cache, days):
    while True:
        try:
            await asyncio.to_thread(purge, cache, days)
        except (OSError, ValueError):
            logging.getLogger("orca").warning("Media cleanup incomplete")
        await asyncio.sleep(86400)


def tail(path, lines, follow):
    with path.open(encoding="utf-8", errors="replace") as stream:
        print("".join(deque(stream, maxlen=lines)), end="", flush=True)
        while follow:
            line = stream.readline()
            if line:
                print(line, end="", flush=True)
            else:
                time.sleep(0.25)
    return 0
