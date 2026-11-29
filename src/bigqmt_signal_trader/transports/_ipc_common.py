"""Shared pure-Python local IPC naming, console logger, and Win32 ctypes binding helpers.

Kept free of OS-specific DLL loads and transport classes so both transport wrappers
(pipe_transport, copydata_transport) and Win32 drivers (_win_pipe, _win_copydata,
_win_shm) can depend on this module without circular imports.
"""

import re


DEFAULT_PIPE_NAME = r"\\.\pipe\qmt_bridge"
_PIPE_PREFIX = "\\\\.\\pipe\\"

DEFAULT_WINDOW_NAME = "qmt_bridge"
DEFAULT_SEND_TIMEOUT_MS = 2000
WINDOW_TITLE_PREFIX = "BigQmtCopyData:"

_IPC_NAME_RE = re.compile(r"[A-Za-z0-9_.-]{1,128}\Z")


def local_pipe_name(name):
    """Accept a simple name or its explicit local Win32 pipe path only."""
    if not isinstance(name, str):
        raise ValueError("pipe name must be text")
    suffix = name[len(_PIPE_PREFIX):] if name.lower().startswith(_PIPE_PREFIX) else name
    if suffix in (".", "..") or not _IPC_NAME_RE.fullmatch(suffix):
        raise ValueError("expected a simple local pipe name or a \\\\.\\pipe\\ path")
    return _PIPE_PREFIX + suffix


def local_window_name(name):
    """Validate a local WM_COPYDATA channel name and return its short form."""
    if not isinstance(name, str):
        raise ValueError("copydata window name must be text")
    suffix = name[len(WINDOW_TITLE_PREFIX):] if name.startswith(WINDOW_TITLE_PREFIX) else name
    if suffix in (".", "..") or not _IPC_NAME_RE.fullmatch(suffix):
        raise ValueError("expected a simple local copydata window name or BigQmtCopyData: title")
    return suffix


def local_window_title(name):
    """Return the discoverable Win32 hidden window title for ``name``."""
    return WINDOW_TITLE_PREFIX + local_window_name(name)


def bind_win32_func(library, name, result, *args):
    """Configure restype/argtypes on a ctypes WinDLL function and return it."""
    fn = getattr(library, name)
    fn.restype = result
    fn.argtypes = args
    return fn


class ConsoleLogger:
    """Minimal stdout logger for QMT-side local IPC transports (zero file I/O)."""

    def __init__(self, prefix):
        self._prefix = prefix

    def warning(self, message, *args):
        print(f"{self._prefix} {message % args if args else message}")

    error = warning
