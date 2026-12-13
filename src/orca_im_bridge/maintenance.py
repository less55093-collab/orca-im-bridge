"""Bound local logs and downloaded media retention."""

import asyncio
import contextlib
import logging
import re
import time
from collections import deque
from logging.handlers import RotatingFileHandler

from .privacy import linked


def setup_logging(root, verbose):
    handlers = []
    for name, level in [("bridge.log", logging.DEBUG), ("bridge.error.log", logging.WARNING)]:
        handler = RotatingFileHandler(root / name, maxBytes=2 * 1024**2, backupCount=3, encoding="utf-8")
        handler.setLevel(level)
        handlers.append(handler)
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
        force=True,
    )
    for name in ("asyncio", "aiohttp"):
        logging.getLogger(name).setLevel(logging.WARNING)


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
            logging.warning("Media cleanup incomplete")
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
