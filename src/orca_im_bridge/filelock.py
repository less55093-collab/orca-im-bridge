"""Nonblocking exclusive process lock on a single byte."""

import os
import stat

from .privacy import linked


class FileLock:
    def __init__(self, path):
        self.path = path
        self.fd = None

    def acquire(self):
        if self.fd is not None:
            return False
        try:
            if linked(self.path.lstat()):
                raise ValueError("Refusing linked lock")
        except FileNotFoundError:
            pass
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError("Unsafe lock file")
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.fd = fd
            return True
        except OSError:
            return False
        finally:
            if self.fd is None:
                os.close(fd)

    def release(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None

    def __enter__(self):
        if not self.acquire():
            raise RuntimeError("Bridge or setup already running. Stop the service before reconfiguring.")
        return self

    def __exit__(self, *args):
        self.release()
