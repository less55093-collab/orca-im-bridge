"""Keep per-item progress while retrying a partially delivered response."""

import contextvars
import hashlib
from collections import OrderedDict

item = contextvars.ContextVar("delivery_item", default=None)


async def deliver(key, send, *args, **kwargs):
    token = item.set(key)
    try:
        return await send(*args, **kwargs)
    finally:
        item.reset(token)


async def deliver_menu(send, peer, text):
    # Each refresh must start at chunk one, even when a previous attempt at
    # the exact same text failed halfway through. Ordinary reply retries resume.
    ids = await deliver(object(), send, peer, text)
    if not isinstance(ids, list) or not ids or not all(isinstance(i, str) and i.strip() for i in ids):
        raise RuntimeError("Menu delivery not confirmed")


class Progress:
    def __init__(self):
        self.pending = OrderedDict()

    def begin(self, peer, text):
        key = (peer, item.get(), hashlib.sha256(text.encode()).digest())
        if key not in self.pending and len(self.pending) >= 200:
            self.pending.popitem(last=False)
        return key, self.pending.setdefault(key, [])

    def finish(self, key):
        self.pending.pop(key, None)
