"""User-session services. All mutations target one Bot and one channel."""

import sys

from . import launchd, winservice


def backend():
    if sys.platform == "win32":
        return winservice
    if sys.platform == "darwin":
        return launchd
    raise RuntimeError("Use foreground run on this platform")


def preflight(cfg):
    backend().inspect_service(cfg)


def service(action, cfg):
    return backend().service(action, cfg)
