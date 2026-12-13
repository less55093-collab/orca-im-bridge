"""Filesystem permissions and reparse point checks."""

import ctypes as c
import os
import stat
from ctypes import wintypes as w
from functools import lru_cache


@lru_cache(maxsize=1)
def _apis():
    # Bind lazily so POSIX imports never resolve Windows symbols.
    adv = c.WinDLL("advapi32", use_last_error=True)
    kernel = c.WinDLL("kernel32", use_last_error=True)
    ptr = c.c_void_p
    out = c.POINTER(ptr)
    size = c.POINTER(w.DWORD)
    signatures = (
        (adv.OpenProcessToken, w.BOOL, [w.HANDLE, w.DWORD, c.POINTER(w.HANDLE)]),
        (adv.GetTokenInformation, w.BOOL, [w.HANDLE, c.c_int, ptr, w.DWORD, size]),
        (adv.ConvertSidToStringSidW, w.BOOL, [ptr, c.POINTER(w.LPWSTR)]),
        (adv.ConvertStringSecurityDescriptorToSecurityDescriptorW, w.BOOL, [w.LPCWSTR, w.DWORD, out, size]),
        (adv.SetFileSecurityW, w.BOOL, [w.LPCWSTR, w.DWORD, ptr]),
        (adv.GetNamedSecurityInfoW, w.DWORD, [w.LPCWSTR, c.c_int, w.DWORD, out, out, out, out, out]),
        (kernel.LocalFree, ptr, [ptr]),
        (kernel.CloseHandle, w.BOOL, [w.HANDLE]),
    )
    for fn, result, params in signatures:
        fn.restype = result
        fn.argtypes = params
    return adv, kernel


def linked(info):
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def check(info, mode, kind):
    if (
        linked(info)
        or not kind(info.st_mode)
        or (os.name != "nt" and (info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != mode))
    ):
        raise ValueError("unsafe file ownership, type or permissions")


def restrict(path, mode):
    """Use a protected current-user DACL on Windows, fail closed if it cannot be installed."""
    if os.name != "nt":
        path.chmod(mode)
        if stat.S_IMODE(path.stat().st_mode) != mode:
            raise ValueError("Cannot secure path")
        return
    adv, kernel = _apis()
    flags = "OICI" if path.is_dir() else ""
    sddl = f"D:P(A;{flags};FA;;;{current_sid()})"
    desc = c.c_void_p()
    if not adv.ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl, 1, c.byref(desc), None):
        raise c.WinError(c.get_last_error())
    try:
        if not adv.SetFileSecurityW(str(path), w.DWORD(0x80000004), desc):
            raise c.WinError(c.get_last_error())
    finally:
        kernel.LocalFree(desc)


def current_sid(token_class=1):
    adv, kernel = _apis()
    token = w.HANDLE()
    if not adv.OpenProcessToken(w.HANDLE(-1), 8, c.byref(token)):
        raise c.WinError(c.get_last_error())
    try:
        buf = c.create_string_buffer(512)
        size = w.DWORD()
        if not adv.GetTokenInformation(token, token_class, buf, len(buf), c.byref(size)):
            raise c.WinError(c.get_last_error())
        sid = w.LPWSTR()
        if not adv.ConvertSidToStringSidW(c.c_void_p.from_buffer(buf), c.byref(sid)):
            raise c.WinError(c.get_last_error())
        try:
            return sid.value
        finally:
            kernel.LocalFree(sid)
    finally:
        kernel.CloseHandle(token)


def windows_owned(path):
    adv, kernel = _apis()
    owner = c.c_void_p()
    desc = c.c_void_p()
    error = adv.GetNamedSecurityInfoW(str(path), 1, 1, c.byref(owner), None, None, None, c.byref(desc))
    if error:
        raise c.WinError(error)
    try:
        sid = w.LPWSTR()
        if not adv.ConvertSidToStringSidW(owner, c.byref(sid)):
            raise c.WinError(c.get_last_error())
        try:
            # TokenOwner (4) may differ from TokenUser (1) in elevated sessions.
            return sid.value == current_sid() or sid.value == current_sid(4)
        finally:
            kernel.LocalFree(sid)
    finally:
        kernel.LocalFree(desc)
