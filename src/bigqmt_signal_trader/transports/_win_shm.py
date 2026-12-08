"""Windows session-local IPC handles for the pagefile-backed SHM transport.

Imported only when a Windows endpoint opens, so other transports do not
require ctypes or load the Win32 functions.
"""

import ctypes as ct
from contextlib import contextmanager
from ctypes import wintypes as wt

from ._ipc_common import bind_win32_func
from .base import TransportError


_kernel = ct.WinDLL("kernel32", use_last_error=True)


def _bind(name, result, *arguments):
    return bind_win32_func(_kernel, name, result, *arguments)


_HANDLE, _DWORD, _TEXT, _BOOL, _PTR = wt.HANDLE, wt.DWORD, wt.LPCWSTR, wt.BOOL, ct.c_void_p
_close_handle = _bind("CloseHandle", _BOOL, _HANDLE)
_unmap = _bind("UnmapViewOfFile", _BOOL, _PTR)
_wait = _bind("WaitForSingleObject", _DWORD, _HANDLE, _DWORD)
_release = _bind("ReleaseMutex", _BOOL, _HANDLE)
_signal = _bind("SetEvent", _BOOL, _HANDLE)
_map_view = _bind("MapViewOfFile", _PTR, _HANDLE, _DWORD, _DWORD, _DWORD, ct.c_size_t)
_create_mutex = _bind("CreateMutexW", _HANDLE, _PTR, _BOOL, _TEXT)
_create_event = _bind("CreateEventW", _HANDLE, _PTR, _BOOL, _BOOL, _TEXT)
_create_mapping = _bind("CreateFileMappingW", _HANDLE, _HANDLE, _PTR, _DWORD, _DWORD, _DWORD, _TEXT)
_open_mutex = _bind("OpenMutexW", _HANDLE, _DWORD, _BOOL, _TEXT)
_open_event = _bind("OpenEventW", _HANDLE, _DWORD, _BOOL, _TEXT)
_open_mapping = _bind("OpenFileMappingW", _HANDLE, _DWORD, _BOOL, _TEXT)
_get_current_process = _bind("GetCurrentProcess", _HANDLE)
_global_memory_status_ex = _bind("GlobalMemoryStatusEx", _BOOL, _PTR)
_set_working_set_size = _bind("SetProcessWorkingSetSize", _BOOL, _HANDLE, ct.c_size_t, ct.c_size_t)
try:
    _get_process_memory_info = _bind("K32GetProcessMemoryInfo", _BOOL, _HANDLE, _PTR, _DWORD)
except AttributeError:
    try:
        _psapi = ct.WinDLL("psapi", use_last_error=True)
        _get_process_memory_info = bind_win32_func(
            _psapi, "GetProcessMemoryInfo", _BOOL, _HANDLE, _PTR, _DWORD)
    except Exception:
        _get_process_memory_info = None

_MAP_ACCESS = 0x0006  # FILE_MAP_READ | FILE_MAP_WRITE
_MUTEX_ACCESS = 0x100001  # SYNCHRONIZE | MUTEX_MODIFY_STATE
_EVENT_ACCESS = 0x100002  # SYNCHRONIZE | EVENT_MODIFY_STATE
_SIZE_T_MAX = ct.c_size_t(-1).value


class _MemoryStatusEx(ct.Structure):
    _fields_ = [
        ("dwLength", _DWORD),
        ("dwMemoryLoad", _DWORD),
        ("ullTotalPhys", ct.c_uint64),
        ("ullAvailPhys", ct.c_uint64),
        ("ullTotalPageFile", ct.c_uint64),
        ("ullAvailPageFile", ct.c_uint64),
        ("ullTotalVirtual", ct.c_uint64),
        ("ullAvailVirtual", ct.c_uint64),
        ("ullAvailExtendedVirtual", ct.c_uint64),
    ]


class _ProcessMemoryCountersEx(ct.Structure):
    _fields_ = [
        ("cb", _DWORD),
        ("PageFaultCount", _DWORD),
        ("PeakWorkingSetSize", ct.c_size_t),
        ("WorkingSetSize", ct.c_size_t),
        ("QuotaPeakPagedPoolUsage", ct.c_size_t),
        ("QuotaPagedPoolUsage", ct.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ct.c_size_t),
        ("QuotaNonPagedPoolUsage", ct.c_size_t),
        ("PagefileUsage", ct.c_size_t),
        ("PeakPagefileUsage", ct.c_size_t),
        ("PrivateUsage", ct.c_size_t),
    ]


def query_memory_status():
    """Return system physical and commit (RAM + pagefile) memory stats via kernel32."""
    status = _MemoryStatusEx()
    status.dwLength = ct.sizeof(status)
    try:
        if not _global_memory_status_ex(ct.byref(status)):
            return None
    except Exception:
        return None
    total_virtual = int(status.ullTotalPageFile)
    avail_virtual = int(status.ullAvailPageFile)
    return {
        "memory_load_pct": int(status.dwMemoryLoad),
        "total_phys_bytes": int(status.ullTotalPhys),
        "avail_phys_bytes": int(status.ullAvailPhys),
        "total_virtual_bytes": total_virtual,
        "avail_virtual_bytes": avail_virtual,
        "used_virtual_bytes": max(0, total_virtual - avail_virtual),
    }


def query_process_commit_bytes():
    """Return current process PrivateUsage (commit charge) in bytes, or 0 if unavailable."""
    if _get_process_memory_info is None:
        return 0
    counters = _ProcessMemoryCountersEx()
    counters.cb = ct.sizeof(counters)
    try:
        if not _get_process_memory_info(_get_current_process(), ct.byref(counters), counters.cb):
            return 0
    except Exception:
        return 0
    return int(counters.PrivateUsage or counters.PagefileUsage or 0)


def trim_process_working_set():
    """Ask Windows to reclaim unused pages from the current process working set."""
    try:
        return bool(_set_working_set_size(_get_current_process(), _SIZE_T_MAX, _SIZE_T_MAX))
    except Exception:
        return False


class WindowsShm:
    def __init__(self, name, size, *, create, map_size=None):
        self._handles = []
        self._section = None
        self._section_size = int(size)
        self._mapped_size = 0
        self._address = None
        self._buffer = None
        initial_map = self._section_size if (create or map_size is None) else min(self._section_size, int(map_size))
        try:
            if create:
                self.guard = self._create_handle(_create_mutex, None, True, name + ".guard")
                try:
                    self.caller = self._create_handle(_create_mutex, None, False, name + ".caller")
                    self.ready = self._create_handle(_create_event, None, False, False, name + ".reply")
                    # INVALID_HANDLE_VALUE + PAGE_READWRITE: no backing file is opened.
                    self._section = self._create_handle(
                        _create_mapping, _PTR(-1), None, 0x04, 0, self._section_size, name + ".section")
                    self._map(self._section, initial_map)
                except BaseException:
                    _release(self.guard)
                    raise
                # The caller initializes the header while still owning guard.
            else:
                self._section = self._open_handle(_open_mapping, _MAP_ACCESS, False, name + ".section")
                self.guard = self._open_handle(_open_mutex, _MUTEX_ACCESS, False, name + ".guard")
                self.caller = self._open_handle(_open_mutex, _MUTEX_ACCESS, False, name + ".caller")
                self.ready = self._open_handle(_open_event, _EVENT_ACCESS, False, name + ".reply")
                self._map(self._section, initial_map)
        except BaseException:
            self.close()
            raise

    def _create_handle(self, create, *args):
        ct.set_last_error(0)
        return self._take_handle(create(*args), create=True)

    def _open_handle(self, opener, *args):
        ct.set_last_error(0)
        return self._take_handle(opener(*args), create=False)

    def _take_handle(self, handle, *, create=False):
        error = ct.get_last_error()
        if not handle:
            if not create and error == 2:  # ERROR_FILE_NOT_FOUND
                raise TransportError("SHM server is not running in this Windows session")
            raise ct.WinError(error)
        self._handles.append(handle)
        if create and error == 183:  # ERROR_ALREADY_EXISTS
            raise TransportError("SHM endpoint already exists; stop the other server and clients")
        return handle

    def _map(self, handle, size):
        size = int(size)
        address = _map_view(handle, _MAP_ACCESS, 0, 0, size)
        if not address:
            raise TransportError("Cannot map SHM view; check both endpoints' sizes") from ct.WinError(
                ct.get_last_error())
        self._address = address
        self._mapped_size = size
        self._buffer = None

    def ensure_mapped(self, min_size):
        """Expand a header-only mapping to ``min_size`` once the caller lock is held."""
        min_size = int(min_size)
        if self._mapped_size >= min_size:
            return
        if not self._section:
            raise TransportError("SHM section is closed")
        self._buffer = None
        if self._address:
            _unmap(self._address)
            self._address = None
            self._mapped_size = 0
        self._map(self._section, min_size)

    @property
    def buffer(self):
        if self._buffer is None and self._address and self._mapped_size:
            self._buffer = (ct.c_char * self._mapped_size).from_address(self._address)
        return self._buffer

    def read_bytes(self, offset, length):
        offset, length = int(offset), int(length)
        if offset < 0 or length < 0 or offset + length > self._mapped_size:
            raise TransportError("SHM read out of mapped bounds")
        if length == 0:
            return b""
        return ct.string_at(self._address + offset, length)

    def write_bytes(self, offset, data):
        offset = int(offset)
        length = len(data)
        if offset < 0 or offset + length > self._mapped_size:
            raise TransportError("SHM write out of mapped bounds")
        if length:
            ct.memmove(self._address + offset, data, length)

    def release_initial_guard(self):
        if not _release(self.guard):
            raise ct.WinError(ct.get_last_error())

    def wait(self, handle, millis):
        result = _wait(handle, millis)
        if result in (0, 0x80, 0x102):  # signaled, abandoned mutex, timeout
            return result
        raise ct.WinError(ct.get_last_error())

    @contextmanager
    def locked(self, handle, millis):
        result = self.wait(handle, millis)
        try:
            yield result
        finally:
            if result != 0x102 and not _release(handle):
                raise ct.WinError(ct.get_last_error())

    def notify_reply(self):
        if not _signal(self.ready):
            raise ct.WinError(ct.get_last_error())

    def close(self):
        self._buffer = None
        self._mapped_size = 0
        if self._address:
            _unmap(self._address)
            self._address = None
        self._section = None
        while self._handles:
            _close_handle(self._handles.pop())

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
