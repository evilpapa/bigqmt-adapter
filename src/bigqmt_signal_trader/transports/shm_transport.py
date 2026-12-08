"""Same-session Windows RPC over two bounded shared-memory mailboxes.

One call per endpoint is in flight. The caller mutex serializes clients; the
short-lived guard mutex protects the header and both slots. The strategy never
waits for the guard during adjust. Only the response event wakes a waiter;
checking the header and ticket under the guard is the source of truth.
"""

import gc
import hashlib
import json
import math
import struct
import sys
import threading
import time
import uuid

from .base import RpcTransport, TransportError, TransportTimeout


_MAGIC = b"BQSHM\x01\x00\x00"
# Magic/version, slot capacities, per-call ticket, monotonic deadline, lengths.
_HEADER = struct.Struct("<8sII16sdII")
_EMPTY_TICKET = bytes(16)
_TIMEOUT = 0x102
_ABANDONED = 0x80
_MIN_BYTES = 4096
_MAX_BYTES = 256 * 1024 * 1024
_MAX_MEMORY_LIMIT_MB = 1024 * 1024
_MIB = 1024 * 1024
DEFAULT_SHM_NAMESPACE = "qmt_shm"
DEFAULT_SHM_MAX_REQUEST_BYTES = 1024 * 1024
DEFAULT_SHM_MAX_RESPONSE_BYTES = 32 * 1024 * 1024
DEFAULT_SHM_MAX_MEMORY_MB = 512
DEFAULT_SHM_MIN_FREE_VIRTUAL_MB = 1024
_LARGE_PAYLOAD_GC_BYTES = 1024 * 1024
_GC_COOLDOWN_SECONDS = 2.0
_PRESSURE_GC_COOLDOWN_SECONDS = 1.0
_ENVELOPE_SCAN_BYTES = 4096
# 内存紧张时优先拦下会触发海量对象分配的行情/历史重读取，保留下单/撤单/查资产通道。
_HEAVY_MEMORY_GATED_METHODS = frozenset((
    "get_full_tick",
    "get_ticks",
    "get_market_data",
    "get_market_data_ex",
    "get_local_data",
    "get_financial_data",
    "download_history_data",
    "download_history_data2",
    "down_history_data",
))


def _slot_size(value):
    value = int(value)
    if not _MIN_BYTES <= value <= _MAX_BYTES:
        raise ValueError("SHM slot size must be between 4096 and 268435456 bytes")
    return value


def _memory_limit_mb(value, name):
    parsed = int(value)
    if not 0 <= parsed <= _MAX_MEMORY_LIMIT_MB:
        raise ValueError("%s must be between 0 and %d MB" % (name, _MAX_MEMORY_LIMIT_MB))
    return parsed


def _encode(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _decode(data):
    message = json.loads(data.decode("utf-8"))
    if not isinstance(message, dict):
        raise ValueError("SHM frame must be a JSON object")
    return message


def _remaining_ms(deadline):
    return max(0, math.ceil((deadline - time.monotonic()) * 1000))


def _wire_read(wire, offset, length):
    reader = getattr(wire, "read_bytes", None)
    if callable(reader):
        return reader(offset, length)
    return bytes(wire.buffer[offset:offset + length])


def _wire_write(wire, offset, data):
    writer = getattr(wire, "write_bytes", None)
    if callable(writer):
        writer(offset, data)
        return
    wire.buffer[offset:offset + len(data)] = data


def _envelope_pair_present(window, key, expected_value):
    encoded_val = _encode(expected_value)
    key_bytes = ('"%s":' % key).encode("ascii")
    return (key_bytes + encoded_val) in window or (key_bytes + b" " + encoded_val) in window


class SharedMemoryTransport(RpcTransport):
    name = "shm"

    def __init__(self, account_id="", print_prefix="[bigqmt_rpc]", namespace="qmt_shm",
                 max_request_bytes=DEFAULT_SHM_MAX_REQUEST_BYTES,
                 max_response_bytes=DEFAULT_SHM_MAX_RESPONSE_BYTES,
                 max_memory_mb=0,
                 min_free_virtual_mb=DEFAULT_SHM_MIN_FREE_VIRTUAL_MB):
        super().__init__(account_id, print_prefix)
        if not self.account_id.strip() or len(self.account_id) > 128:
            raise ValueError("SHM requires an account_id of 1–128 characters")
        if not isinstance(namespace, str) or not namespace.strip() or len(namespace) > 128:
            raise ValueError("SHM namespace must be 1–128 characters")
        digest = hashlib.sha256(_encode([namespace, self.account_id])).hexdigest()
        self._name = "Local\\bigqmt.shm." + digest
        self.max_request_bytes = _slot_size(max_request_bytes)
        self.max_response_bytes = _slot_size(max_response_bytes)
        self.max_memory_mb = _memory_limit_mb(max_memory_mb, "max_memory_mb")
        self.max_memory_bytes = self.max_memory_mb * _MIB
        self.min_free_virtual_mb = _memory_limit_mb(min_free_virtual_mb, "min_free_virtual_mb")
        self.min_free_virtual_bytes = self.min_free_virtual_mb * _MIB
        self._response_at = _HEADER.size + self.max_request_bytes
        self._size = self._response_at + self.max_response_bytes
        self._server = None
        self._server_lock = threading.RLock()
        self._active_ticket = None
        self._pending_response = None
        self._published_count = 0
        self._last_gc_at = 0.0
        self._gc_lock = threading.Lock()

    def _open(self, *, create, map_size=None):
        if sys.platform != "win32":
            raise TransportError("SHM transport requires Windows")
        try:
            from ._win_shm import WindowsShm

            return WindowsShm(self._name, self._size, create=create, map_size=map_size)
        except (ImportError, OSError) as exc:
            raise TransportError("Cannot open Windows SHM IPC: %s" % exc) from exc

    def _memory_snapshot(self):
        if sys.platform != "win32":
            return None
        try:
            from ._win_shm import query_memory_status, query_process_commit_bytes

            status = query_memory_status() or {}
            process_commit = query_process_commit_bytes()
            if not status and not process_commit:
                return None
            status["process_commit_bytes"] = int(process_commit or 0)
            return status
        except Exception:
            return None

    def _trim_working_set(self):
        if sys.platform != "win32":
            return
        try:
            from ._win_shm import trim_process_working_set

            trim_process_working_set()
        except Exception:
            pass

    def _reclaim_memory(self, payload_bytes=0, *, force=False):
        if not force and payload_bytes < _LARGE_PAYLOAD_GC_BYTES:
            return False
        cooldown = _PRESSURE_GC_COOLDOWN_SECONDS if force else _GC_COOLDOWN_SECONDS
        now = time.monotonic()
        with self._gc_lock:
            if now - self._last_gc_at < cooldown:
                return False
            self._last_gc_at = now
        gc.collect()
        self._trim_working_set()
        return True

    def _memory_violation(self, snapshot):
        if not snapshot:
            return ""
        if self.max_memory_bytes > 0:
            used = int(snapshot.get("process_commit_bytes") or 0)
            if used > self.max_memory_bytes:
                return "进程虚拟内存已达 %.0f MB（上限 %d MB）" % (
                    used / _MIB, self.max_memory_mb)
        if self.min_free_virtual_bytes > 0:
            avail = snapshot.get("avail_virtual_bytes")
            total = snapshot.get("total_virtual_bytes")
            if avail is not None and int(avail) < self.min_free_virtual_bytes:
                total_mb = (int(total) / _MIB) if total else 0.0
                return "系统剩余虚拟内存仅 %.0f MB（安全下限 %d MB，总提交上限 %.0f MB）" % (
                    int(avail) / _MIB, self.min_free_virtual_mb, total_mb)
        return ""

    def check_memory_pressure(self):
        """Return an empty string if within memory limits, or the limit violation reason."""
        if self.max_memory_bytes <= 0 and self.min_free_virtual_bytes <= 0:
            return ""
        reason = self._memory_violation(self._memory_snapshot())
        if not reason:
            return ""
        # 触发阈值时先回收一次 Python 堆并修剪工作集，再二次确认。
        self._reclaim_memory(force=True)
        return self._memory_violation(self._memory_snapshot())

    def _write_header(self, wire, ticket, deadline, request_size, response_size):
        header = _HEADER.pack(
            _MAGIC, self.max_request_bytes, self.max_response_bytes,
            ticket, deadline, request_size, response_size,
        )
        _wire_write(wire, 0, header)

    def _read_header(self, wire, lock_result):
        if lock_result == _ABANDONED:
            # A peer died inside the critical section. Never read partial data.
            _wire_write(wire, 0, bytes(len(_MAGIC)))
            wire.notify_reply()
            raise TransportError("SHM guard was abandoned; restart the SHM server")
        header = _wire_read(wire, 0, _HEADER.size)
        magic, req_cap, resp_cap, ticket, deadline, req_len, resp_len = _HEADER.unpack(header)
        if magic != _MAGIC or (req_cap, resp_cap) != (self.max_request_bytes, self.max_response_bytes):
            raise TransportError("SHM server stopped or protocol/slot sizes do not match")
        if req_len > req_cap or resp_len > resp_cap or not math.isfinite(deadline):
            raise TransportError("Invalid SHM header; restart the SHM server")
        return ticket, deadline, req_len, resp_len

    def probe_server(self, timeout_ms=0):
        """Non-intrusively check whether the SHM server endpoint is alive and matches slot sizes.

        Maps only the 48-byte header and immediately closes the kernel handles so
        periodic probes never reserve multi-MB views or block QMT restarts.
        """
        try:
            with self._open(create=False, map_size=_HEADER.size) as wire:
                with wire.locked(wire.guard, max(0, int(timeout_ms))) as state:
                    if state == _TIMEOUT:
                        return True
                    self._read_header(wire, state)
                    return True
        except TransportError:
            raise
        except OSError as exc:
            raise TransportError("SHM IPC probe failed: %s" % exc) from exc

    def start_receiving(self, on_request, background_threads=False):
        if background_threads:
            raise ValueError("SHM handlers must be drained on the strategy thread")
        with self._server_lock:
            if self._server is not None:
                raise TransportError("SHM server is already running")
            wire = self._open(create=True)
            try:
                try:
                    self._write_header(wire, _EMPTY_TICKET, 0.0, 0, 0)
                finally:
                    wire.release_initial_guard()
            except BaseException:
                wire.close()
                raise
            self._server = wire
            super().start_receiving(on_request)

    def _validate_raw_response_envelope(self, raw, request_id, method):
        if len(raw) <= 65536:
            self._decode_response(raw, request_id, method)
            return
        stripped_head = raw[:_ENVELOPE_SCAN_BYTES].lstrip()
        stripped_tail = raw[-_ENVELOPE_SCAN_BYTES:].rstrip()
        if not stripped_head.startswith(b"{") or not stripped_tail.endswith(b"}"):
            raise TransportError("Invalid SHM response")
        window = stripped_head + b"\n" + stripped_tail
        if (
            _envelope_pair_present(window, "request_id", request_id)
            and _envelope_pair_present(window, "account_id", self.account_id)
            and _envelope_pair_present(window, "method", method)
        ):
            return
        # 非常规键顺序时回退完整校验，确保绝不错配应答。
        self._decode_response(raw, request_id, method)

    def send_request_raw(self, request, timeout_seconds):
        """Send an RPC request over SHM and return validated raw UTF-8 JSON bytes."""
        wait = float(timeout_seconds)
        if not math.isfinite(wait) or not 0 < wait <= 86400:
            raise ValueError("SHM timeout must be positive and at most 86400 seconds")
        if request.get("account_id") != self.account_id:
            raise TransportError("SHM request account_id does not match the endpoint")
        request_id, method = request.get("request_id"), request.get("method")
        if not all(isinstance(value, str) and 0 < len(value) <= 128 for value in (request_id, method)):
            raise TransportError("SHM requires request_id and method of 1–128 characters")
        if pressure := self.check_memory_pressure():
            raise TransportError(
                "SHM memory limit exceeded (not dispatched): %s" % pressure)
        deadline = time.monotonic() + wait
        try:
            payload = _encode(request)
        except (ValueError, TypeError, RecursionError) as exc:
            raise TransportError("Cannot encode SHM request") from exc
        if len(payload) > self.max_request_bytes:
            raise TransportError("SHM request exceeds max_request_bytes; not dispatched")
        ticket = uuid.uuid4().bytes
        try:
            # 仅映射 48 字节头部等 caller 锁，拿到锁后再按需扩展映射，避免并发等待线程重复占视图。
            with self._open(create=False, map_size=_HEADER.size) as wire:
                with wire.locked(wire.caller, _remaining_ms(deadline)) as caller_state:
                    if caller_state == _TIMEOUT:
                        raise TransportTimeout("SHM endpoint busy; request not dispatched")
                    ensure = getattr(wire, "ensure_mapped", None)
                    if callable(ensure):
                        ensure(self._size)
                    with wire.locked(wire.guard, _remaining_ms(deadline)) as state:
                        if state == _TIMEOUT:
                            raise TransportTimeout("SHM deadline elapsed; request not dispatched")
                        self._read_header(wire, state)
                        if time.monotonic() >= deadline:
                            raise TransportTimeout("SHM deadline elapsed; request not dispatched")
                        _wire_write(wire, _HEADER.size, payload)
                        self._write_header(wire, ticket, deadline, len(payload), 0)
                    raw = self._wait_response(wire, ticket, deadline)
        except TransportTimeout:
            raise
        except OSError as exc:
            # No retry: an I/O error can follow a successful dispatch.
            raise TransportError("SHM IPC failed: %s" % exc) from exc
        self._validate_raw_response_envelope(raw, request_id, method)
        self._reclaim_memory(len(raw))
        return raw

    def send_request(self, request, timeout_seconds):
        raw = self.send_request_raw(request, timeout_seconds)
        response = self._decode_response(raw, request.get("request_id"), request.get("method"))
        return response

    def _wait_response(self, wire, ticket, deadline):
        notified = False
        while (wait_ms := _remaining_ms(deadline)) > 0:
            # Windows wait resolution can report timeout before the shared QPC
            # deadline. Do not let the caller give up while dispatch is still valid.
            if not notified:
                notified = wire.wait(wire.ready, wait_ms) != _TIMEOUT
                if not notified:
                    continue
            with wire.locked(wire.guard, _remaining_ms(deadline)) as state:
                if state == _TIMEOUT:
                    continue  # We consumed the event; retry the guard, not the event.
                current, _, _, size = self._read_header(wire, state)
                # An earlier call can leave the auto-reset event signaled.
                if current == ticket and size:
                    return _wire_read(wire, self._response_at, size)
                notified = False
        raise TransportTimeout("SHM RPC timed out after submission; outcome may be unknown")

    def _decode_response(self, raw, request_id, method):
        try:
            from ..rpc_codec import loads_rpc_response

            response = loads_rpc_response(raw.decode("utf-8"))
        except (ValueError, TypeError, AttributeError, RecursionError) as exc:
            raise TransportError("Invalid SHM response") from exc
        if (not isinstance(response, dict) or response.get("request_id") != request_id
                or response.get("account_id") != self.account_id or response.get("method") != method):
            raise TransportError("SHM response envelope does not match the request")
        return response

    def drain_request_queue(self, max_items=20):
        if int(max_items) <= 0:
            return 0
        with self._server_lock:
            wire = self._server
            if wire is None:
                return 0
            try:
                with wire.locked(wire.guard, 0) as state:
                    if state == _TIMEOUT:
                        return 0
                    ticket, deadline, size, _ = self._read_header(wire, state)
                    self._flush_response(wire, ticket, deadline)
                    if not size:
                        return 0
                    self._write_header(wire, ticket, deadline, 0, 0)
                    if time.monotonic() >= deadline:
                        return 0
                    raw = _wire_read(wire, _HEADER.size, size)
            except (OSError, TransportError) as exc:
                self._fail(exc)
                return 0
            try:
                request = _decode(raw)
                if (request.get("account_id") != self.account_id
                        or not all(isinstance(request.get(key), str) and 0 < len(request[key]) <= 128
                                   for key in ("request_id", "method"))):
                    raise ValueError("invalid SHM envelope")
            except (ValueError, RecursionError):
                print("%s SHM discarded an invalid request" % self.print_prefix)
                return 0
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return 0
            self._active_ticket = ticket
            # Do not trust client-supplied RPC expiry or reply-routing fields.
            request.update(_shm_ticket=ticket, _shm_deadline=deadline,
                           _received_at=time.time(), timeout_seconds=remaining)
            method = request["method"]
        if method in _HEAVY_MEMORY_GATED_METHODS:
            pressure = self.check_memory_pressure()
            if pressure:
                print("%s SHM 内存保护拒绝重读取 method=%s：%s"
                      % (self.print_prefix, method, pressure))
                self.send_response(request, {
                    "schema_version": 1,
                    "request_id": request["request_id"],
                    "account_id": self.account_id,
                    "method": method,
                    "ok": False,
                    "data": None,
                    "error": (
                        "SHM memory limit exceeded: %s; 暂停重读取以保护系统虚拟内存，"
                        "请降低全量快照频率或缩小查询标的" % pressure
                    ),
                })
                return 1
        self.deliver(request)
        return 1

    def _flush_response(self, wire, current, deadline):
        pending = self._pending_response
        self._pending_response = None
        if pending is None:
            return
        ticket, payload = pending
        if ticket != current or time.monotonic() >= deadline:
            return
        _wire_write(wire, self._response_at, payload)
        self._write_header(wire, ticket, deadline, 0, len(payload))
        wire.notify_reply()
        self._published_count += 1

    def send_response(self, request, response):
        payload_len = 0
        with self._server_lock:
            ticket = request.get("_shm_ticket")
            wire = self._server
            if wire is None or not ticket or ticket != self._active_ticket:
                return
            deadline = request.get("_shm_deadline")
            if deadline is not None and time.monotonic() >= deadline:
                return
            try:
                payload = _encode(response)
            except (ValueError, TypeError, RecursionError):
                payload = None
            if payload is None or len(payload) > self.max_response_bytes:
                error = {key: request[key] for key in ("request_id", "account_id", "method")}
                payload = _encode(dict(error, schema_version=1, ok=False, data=None, error=(
                    "SHM response exceeds max_response_bytes or could not be encoded; "
                    "RPC was already handled")))
            payload_len = len(payload)
            self._pending_response = (ticket, payload)
            payload = None
            try:
                with wire.locked(wire.guard, 0) as state:
                    if state != _TIMEOUT:
                        current, cur_deadline, _, _ = self._read_header(wire, state)
                        self._flush_response(wire, current, cur_deadline)
                    elif deadline is not None and time.monotonic() >= deadline:
                        self._pending_response = None
            except (OSError, TransportError) as exc:
                self._fail(exc)
        self._reclaim_memory(payload_len)

    def _fail(self, exc):
        print("%s SHM IPC stopped: %s" % (self.print_prefix, exc))
        self.stop()

    def stop(self):
        with self._server_lock:
            super().stop()
            wire, self._server = self._server, None
            self._active_ticket = self._pending_response = None
            if wire is None:
                return
            try:
                with wire.locked(wire.guard, 0) as state:
                    if state != _TIMEOUT:
                        _wire_write(wire, 0, bytes(len(_MAGIC)))
                wire.notify_reply()
            except OSError as exc:
                print("%s SHM shutdown notification failed: %s" % (self.print_prefix, exc))
            finally:
                wire.close()
