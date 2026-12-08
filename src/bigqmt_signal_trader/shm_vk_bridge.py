"""Windows 外部桥接：在本机共享内存（SHM）与 VK 之间转发大 QMT RPC。

QMT 策略侧仍作为共享内存服务端（``transport="shm"``），不读写文件、不建 Socket；
本桥接作为共享内存客户端周期探测端点并转发 VK 队列请求，同时兼容同机 Windows
本地 Python 客户端以 ``transport="shm"`` 直接调用同一 QMT 端点。
"""

import argparse
import logging
import math
import os
import sys
import time
import uuid
from collections import OrderedDict
from urllib.parse import parse_qsl, urlencode, urlsplit

from .adapters.vk_common import normalize_vk_url
from .local_env import read_local_env
from .serial_bridge_features import DOWNLOAD_METHODS, SerialBridgeFeatures
from .serial_vk_bridge import (
    DEFAULT_VK_TIMEOUT,
    _REQUEST_ID,
    _VK_LINK_LOG_INTERVAL,
    _VK_RETRY_INITIAL,
    _VK_RETRY_MAX,
    _describe,
    _is_vk_error,
    _preview,
    _vk_endpoint,
)
from .transports.base import TransportError, TransportTimeout
from .transports.shm_transport import (
    DEFAULT_SHM_MAX_MEMORY_MB,
    DEFAULT_SHM_MAX_REQUEST_BYTES,
    DEFAULT_SHM_MAX_RESPONSE_BYTES,
    DEFAULT_SHM_MIN_FREE_VIRTUAL_MB,
    DEFAULT_SHM_NAMESPACE,
    SharedMemoryTransport,
)
from .transports.vk_transport import VkTransport, _loads
from .vk_rpc import METHOD_ALIASES, ORDER_METHODS


_log = logging.getLogger(__name__)
_SHM_PROBE_INTERVAL = 0.5
_SHM_ERROR_LOG_INTERVAL = 30.0


def _definitely_not_dispatched(exc):
    """Return True only when the SHM error guarantees QMT never received the call."""
    text = str(exc).lower()
    return any(marker in text for marker in (
        "not dispatched",
        "not running",
        "account_id",
        "cannot encode shm request",
        "cannot map shm view",
        "slot sizes do not match",
        "protocol/slot sizes do not match",
        "requires windows",
    ))


def _indicates_server_unavailable(exc):
    text = str(exc).lower()
    return any(marker in text for marker in (
        "not running",
        "server stopped",
        "abandoned",
        "cannot map shm view",
        "invalid shm header",
    ))


class ShmVkBridge:
    """用 Windows 本机共享内存连接 QMT，并将 VK RPC 队列请求转发至 QMT。"""

    link_label = "共享内存"
    link_name = "SHM"
    vk_env_var = "BIGQMT_SHM_VK_URL"

    def __init__(self, vk_client, shm_transport, account_id, vk_endpoint="VK",
                 probe_interval=_SHM_PROBE_INTERVAL):
        self.vk = vk_client
        self.shm = shm_transport
        self.account_id = str(account_id or "").strip()
        if not self.account_id or len(self.account_id) > 128:
            raise ValueError("a valid account_id is required")
        self.vk_endpoint = vk_endpoint or "VK"
        self.probe_interval = max(0.01, float(probe_interval))
        self.replies = VkTransport(vk_client, account_id=self.account_id)
        self.features = SerialBridgeFeatures(vk_client, self.account_id)
        self._uncertain_writes = OrderedDict()
        self._shm_ready = False
        self._next_probe = 0.0
        self._last_shm_error = ""
        self._last_shm_error_log = 0.0
        self._last_mem_pressure_log = 0.0
        self._vk_cooldown_until = 0.0
        self._vk_retry_delay = 0.0
        self._vk_down_since = None
        self._vk_last_log = 0.0
        self._vk_dropped = 0

    # ---- VK 短暂故障的退避与恢复 -------------------------------------------
    def _vk_ready(self, now):
        return now >= self._vk_cooldown_until

    def _vk_failed(self, exc, now):
        described = _describe(exc)
        if self._vk_down_since is None:
            self._vk_down_since = now
            self._vk_retry_delay = _VK_RETRY_INITIAL
            self._vk_last_log = now
            _log.warning(
                "VK %s 暂时不可用（%s）；桥接保持运行，等待 %.1f 秒后重试",
                self.vk_endpoint, described, self._vk_retry_delay)
        else:
            self._vk_retry_delay = min(_VK_RETRY_MAX,
                                       max(_VK_RETRY_INITIAL, self._vk_retry_delay * 2))
            if now - self._vk_last_log >= _VK_LINK_LOG_INTERVAL:
                self._vk_last_log = now
                _log.warning(
                    "VK %s 仍不可用（%s）；已暂停转发 RPC 请求",
                    self.vk_endpoint, described)
        self._vk_cooldown_until = now + self._vk_retry_delay

    def _vk_recovered(self):
        if self._vk_down_since is not None:
            _log.info("VK %s 已恢复，继续转发 RPC 请求", self.vk_endpoint)
        self._vk_down_since = None
        self._vk_retry_delay = 0.0
        self._vk_cooldown_until = 0.0

    def _dispatch(self, action, now, what):
        """发布一条 VK 消息；遇到 VK 故障时退避并丢弃这一条，不中断桥接循环。"""
        if self._vk_ready(now):
            try:
                action()
                self._vk_recovered()
                return True
            except Exception as exc:
                if not _is_vk_error(exc):
                    raise
                self._vk_failed(exc, now)
        self._vk_dropped += 1
        if self._vk_dropped <= 3 or self._vk_dropped % 100 == 0:
            _log.warning(
                "VK 不可用，放弃发布%s（累计 %d 条；相关客户端会超时，"
                "按需查询委托和成交）", what, self._vk_dropped)
        return False

    # ---- SHM 端点探测与恢复 ------------------------------------------------
    def _mark_shm_unavailable(self, exc, now):
        detail = str(exc)
        was_ready = self._shm_ready
        self._shm_ready = False
        self._next_probe = now + self.probe_interval
        if was_ready:
            self._last_shm_error = detail
            self._last_shm_error_log = now
            _log.warning(
                "QMT 共享内存服务端已断开（%s），等待策略重新启动；已转发的请求不会重放",
                detail)
            return
        if "not running" in detail.lower():
            return
        if detail != self._last_shm_error or now - self._last_shm_error_log >= _SHM_ERROR_LOG_INTERVAL:
            self._last_shm_error = detail
            self._last_shm_error_log = now
            _log.warning("共享内存端点暂不可用（%s），请核对两端命名空间与槽位大小", detail)

    def _check_shm_ready(self, now):
        if now < self._next_probe:
            return self._shm_ready
        try:
            self.shm.probe_server()
        except TransportError as exc:
            self._mark_shm_unavailable(exc, now)
            return False
        self._next_probe = now + self.probe_interval
        if not self._shm_ready:
            self._shm_ready = True
            self._last_shm_error = ""
            _log.info("QMT 共享内存会话已就绪")
        return True

    # ---- 请求校验与转发 ----------------------------------------------------
    def _record_uncertain_write(self, request_id, method, exc, now):
        self._uncertain_writes[request_id] = now + 600
        if len(self._uncertain_writes) > 512:
            self._uncertain_writes.popitem(last=False)
        _log.warning("未收到 %s 的共享内存应答（%s），桥接不会重放该请求", method, exc)

    def _reply_route(self, request_id, ttl):
        fields = {"account_id": self.account_id, "request_id": request_id}
        return dict(fields, ttl_seconds=ttl,
                    reply_list=self.replies.response_list_template.format(**fields))

    def _reply(self, route, method, data=None, error=None):
        self.replies.send_response(route, {
            "schema_version": 1, "request_id": route["request_id"],
            "account_id": self.account_id, "method": method, "ok": error is None,
            "data": data, "error": error or "",
        })

    def _refuse(self, route, method, reason):
        self._dispatch(lambda: self._reply(route, method, error=reason),
                       time.monotonic(), "共享内存拒绝应答")

    def _account_matches(self, params):
        account = params.get("account")
        if isinstance(account, dict):
            account = account.get("account_id") or account.get("accountID") or account.get("id")
        return str(params.get("account_id") or account or self.account_id) == self.account_id

    def _send_background(self, method, params, timeout, reply):
        request = {
            "schema_version": 1, "request_id": uuid.uuid4().hex, "account_id": self.account_id,
            "method": method, "params": params, "timeout_seconds": timeout, "_received_at": time.time(),
        }
        try:
            response = self.shm.send_request(request, timeout)
        except (TransportTimeout, TransportError) as exc:
            now = time.monotonic()
            if _indicates_server_unavailable(exc):
                self._mark_shm_unavailable(exc, now)
            self._dispatch(lambda: reply({"ok": False, "error": str(exc)}),
                           now, "下载任务应答")
            return
        self._dispatch(lambda: reply(response), time.monotonic(), "后台任务应答")

    def _forward_request(self, raw):
        try:
            if len(raw) > self.shm.max_request_bytes * 2:
                raise ValueError("request exceeds shm size limit")
            request = _loads(raw)
            request_id = request.get("request_id")
            if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
                raise ValueError("invalid request_id")
        except (ValueError, TypeError, RecursionError) as exc:
            _log.warning("已丢弃格式无效的 VK RPC 请求（%s）：%s", type(exc).__name__, _preview(raw))
            return
        method = str(request.get("method") or "").strip()
        params = request.get("params")
        if params is None:
            params = {}
        _log.info("收到 RPC 请求 %s：method=%s params=%s",
                  request_id, method or "<missing>", _preview(params))
        try:
            ttl = max(1, min(600, int(request.get("ttl_seconds") or 60)))
        except (TypeError, ValueError, OverflowError):
            ttl = 60
        route = self._reply_route(request_id, ttl)
        canonical = METHOD_ALIASES.get(method, method)
        if (str(request.get("account_id") or "") != self.account_id
                or not isinstance(params, dict) or not self._account_matches(params)):
            self._refuse(route, method, "SHM bridge account mismatch or invalid params")
            return
        outcome_request = params.get("request_id") if method == "get_request_outcome" else None
        uncertain_id = outcome_request if isinstance(outcome_request, str) else request_id
        if self._uncertain_writes.get(uncertain_id, 0) > time.monotonic():
            self._refuse(
                route, method,
                "SHM link lost the order response; query orders and trades before retrying")
            return
        batch_key = {"submit_orders_batch": "orders", "cancel_orders_batch": "items"}.get(canonical)
        batch = params.get(batch_key) if batch_key else None
        if isinstance(batch, list) and any(isinstance(item, dict) and not self._account_matches(item)
                                           for item in batch):
            self._refuse(route, method, "SHM bridge batch contains a different account")
            return
        now = time.time()
        try:
            timeout = float(request.get("timeout_seconds", 3))
            if not math.isfinite(timeout) or not 0 < timeout <= 600:
                raise ValueError("timeout out of range")
            sent_at = float(request.get("_sent_at", 0))
        except (TypeError, ValueError, OverflowError):
            self._refuse(route, method, "SHM bridge received invalid request timing")
            return
        valid_timestamp = math.isfinite(sent_at) and 0 < sent_at <= now + 1
        if canonical in ORDER_METHODS and not valid_timestamp:
            self._refuse(
                route, method,
                "SHM order requires a fresh VK RPC client timestamp; check client version and clock")
            return
        submitted_at = min(now, sent_at) if valid_timestamp else now
        remaining = submitted_at + timeout - now
        if remaining <= 0:
            self._refuse(route, method, "RequestExpired: queued in VK past the client timeout; NOT dispatched")
            return
        if canonical in DOWNLOAD_METHODS:
            try:
                self.features.handle_download(
                    canonical, params, request_id, remaining,
                    lambda data: self._dispatch(
                        lambda: self._reply(route, method, data=data),
                        time.monotonic(), "下载任务应答"),
                )
            except (KeyError, ValueError, TypeError, OverflowError) as exc:
                self._refuse(route, method, str(exc))
            return
        shm_request = {
            "schema_version": request.get("schema_version", 1),
            "request_id": request_id, "account_id": self.account_id,
            "method": method, "params": params, "timeout_seconds": remaining,
            "_received_at": submitted_at,
        }
        send_raw = getattr(self.shm, "send_request_raw", None)
        publish_raw = getattr(self.replies, "send_raw_response", None)
        try:
            if callable(send_raw) and callable(publish_raw):
                # 零反序列化直通：SHM 内已是完整 UTF-8 JSON 字节，避免桥接进程为全量快照
                # 分配数百 MB Python 对象后再重新 json.dumps。
                raw_response = send_raw(shm_request, remaining)
                self._dispatch(
                    lambda: publish_raw(
                        route, raw_response, request_id=request_id, account_id=self.account_id),
                    time.monotonic(), "共享内存应答",
                )
                return
            response = self.shm.send_request(shm_request, remaining)
        except (TransportTimeout, TransportError) as exc:
            mono = time.monotonic()
            if _indicates_server_unavailable(exc):
                self._mark_shm_unavailable(exc, mono)
            if canonical in ORDER_METHODS and not _definitely_not_dispatched(exc):
                self._record_uncertain_write(request_id, method, exc, mono)
            self._refuse(route, method, str(exc))
            return
        self._dispatch(lambda: self.replies.send_response(route, response),
                       time.monotonic(), "共享内存应答")

    def _memory_pressure(self, now):
        checker = getattr(self.shm, "check_memory_pressure", None)
        if not callable(checker):
            return ""
        reason = checker()
        if reason and now - self._last_mem_pressure_log >= _SHM_ERROR_LOG_INTERVAL:
            self._last_mem_pressure_log = now
            _log.warning("共享内存桥接触发内存保护，暂停后台全量快照刷新：%s", reason)
        return reason

    def step(self, pubsub=None):
        now = time.monotonic()
        shm_ready = self._check_shm_ready(now)
        raw = None
        background = False
        if self._vk_ready(now):
            self._dispatch(lambda: self.features.poll_waiters(now), now, "下载任务状态")
            try:
                if shm_ready:
                    if pubsub is not None:
                        message = pubsub.get_message(timeout=0)
                        if message and message.get("type") == "message":
                            raw = message.get("data")
                    if raw is None:
                        raw = self.vk.lpop(self.replies.request_queue)
                    if raw is not None:
                        self._forward_request(raw)
                    elif not self._memory_pressure(now):
                        background = self.features.step(now, self._send_background)
                self._vk_recovered()
            except Exception as exc:
                if not _is_vk_error(exc):
                    raise
                self._vk_failed(exc, now)
                raw = None
        return bool(raw is not None or background)

    def run(self, vk_pubsub=False):
        pubsub = None
        try:
            if vk_pubsub:
                pubsub = self.vk.pubsub(ignore_subscribe_messages=True)
                pubsub.subscribe(self.replies.request_channel)
            while True:
                try:
                    worked = self.step(pubsub)
                except Exception as exc:
                    if not _is_vk_error(exc):
                        raise
                    self._vk_failed(exc, time.monotonic())
                    worked = True
                if not worked:
                    time.sleep(0.002)
        finally:
            if pubsub is not None:
                pubsub.close()


def _parse_int_setting(cli_value, local_env, env_key, default, parser):
    raw = cli_value if cli_value is not None else (
        local_env.get(env_key) or os.environ.get(env_key))
    if raw in (None, ""):
        return default
    try:
        return int(str(raw).strip())
    except ValueError:
        parser.error(f"{env_key} 不是有效整数：{raw!r}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account-id", help="资金账号，默认读取本地 .env 或 BIGQMT_ACCOUNT_ID 环境变量")
    parser.add_argument("--shm-namespace", default="",
                        help="共享内存命名空间，默认读取 BIGQMT_SHM_NAMESPACE 或 %s" % DEFAULT_SHM_NAMESPACE)
    parser.add_argument("--shm-max-request-bytes", type=int, default=None,
                        help="请求槽大小（字节），默认 %s" % DEFAULT_SHM_MAX_REQUEST_BYTES)
    parser.add_argument("--shm-max-response-bytes", type=int, default=None,
                        help="应答槽大小（字节），默认 %s" % DEFAULT_SHM_MAX_RESPONSE_BYTES)
    parser.add_argument("--shm-max-memory-mb", type=int, default=None,
                        help="桥接进程虚拟内存上限（MB，0=不限制），默认 %s" % DEFAULT_SHM_MAX_MEMORY_MB)
    parser.add_argument("--shm-min-free-virtual-mb", type=int, default=None,
                        help="系统剩余虚拟内存安全下限（MB，0=不限制），默认 %s"
                        % DEFAULT_SHM_MIN_FREE_VIRTUAL_MB)
    parser.add_argument("--vk-url", help="VK 连接串，默认读取 BIGQMT_SHM_VK_URL 或 BIGQMT_VK_URL")
    parser.add_argument("--vk-timeout", type=float,
                        help="VK 单条命令的 socket 超时（秒），默认 %s" % DEFAULT_VK_TIMEOUT)
    parser.add_argument("--vk-pubsub", action="store_true")
    args = parser.parse_args(argv)

    if sys.platform != "win32":
        parser.error("共享内存桥接需要 Windows")

    vk_timeout = DEFAULT_VK_TIMEOUT if args.vk_timeout is None else args.vk_timeout
    if not 0 < vk_timeout <= 60:
        parser.error("--vk-timeout 必须在 0 到 60 秒之间")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    local_env = read_local_env()
    account_id = ((args.account_id or "").strip()
                  or local_env.get("BIGQMT_ACCOUNT_ID", "").strip()
                  or os.environ.get("BIGQMT_ACCOUNT_ID", "").strip())
    if not account_id:
        _log.warning("未配置资金账号。请在 .env 中设置 BIGQMT_ACCOUNT_ID，或传入 --account-id。")
        return 2

    namespace = ((args.shm_namespace or "").strip()
                 or local_env.get("BIGQMT_SHM_NAMESPACE", "").strip()
                 or os.environ.get("BIGQMT_SHM_NAMESPACE", "").strip()
                 or DEFAULT_SHM_NAMESPACE)
    max_request_bytes = _parse_int_setting(
        args.shm_max_request_bytes, local_env, "BIGQMT_SHM_MAX_REQUEST_BYTES",
        DEFAULT_SHM_MAX_REQUEST_BYTES, parser)
    max_response_bytes = _parse_int_setting(
        args.shm_max_response_bytes, local_env, "BIGQMT_SHM_MAX_RESPONSE_BYTES",
        DEFAULT_SHM_MAX_RESPONSE_BYTES, parser)
    max_memory_mb = _parse_int_setting(
        args.shm_max_memory_mb, local_env, "BIGQMT_SHM_MAX_MEMORY_MB",
        DEFAULT_SHM_MAX_MEMORY_MB, parser)
    min_free_virtual_mb = _parse_int_setting(
        args.shm_min_free_virtual_mb, local_env, "BIGQMT_SHM_MIN_FREE_VIRTUAL_MB",
        DEFAULT_SHM_MIN_FREE_VIRTUAL_MB, parser)

    vk_url = (args.vk_url
              or local_env.get(ShmVkBridge.vk_env_var)
              or local_env.get("BIGQMT_VK_URL")
              or os.environ.get(ShmVkBridge.vk_env_var)
              or os.environ.get("BIGQMT_VK_URL")
              or "valkey://127.0.0.1:6379/5")

    try:
        shm = SharedMemoryTransport(
            account_id=account_id,
            namespace=namespace,
            max_request_bytes=max_request_bytes,
            max_response_bytes=max_response_bytes,
            max_memory_mb=max_memory_mb,
            min_free_virtual_mb=min_free_virtual_mb,
        )
    except ValueError as exc:
        parser.error(str(exc))

    try:
        from valkey import Valkey
        from valkey.backoff import NoBackoff
        from valkey.retry import Retry
    except ImportError:
        parser.exit(1, "请在桥接进程的 Python 环境中安装 bigqmt-adapter[valkey]。\n")

    client = None
    endpoint = _vk_endpoint(vk_url)
    try:
        url = normalize_vk_url(vk_url)
        if args.vk_timeout is not None:
            parts = urlsplit(url)
            params = parse_qsl(parts.query, keep_blank_values=True)
            remaining = [(key, value) for key, value in params if key != "socket_timeout"]
            if len(remaining) != len(params):
                url = parts._replace(query=urlencode(remaining)).geturl()
    except ValueError as exc:
        parser.error(str(exc))

    def describe(exc):
        return _describe(exc).replace(vk_url, endpoint).replace(url, endpoint)

    try:
        client = Valkey.from_url(url, socket_timeout=vk_timeout,
                                 socket_connect_timeout=min(2.0, vk_timeout),
                                 retry=Retry(NoBackoff(), 0))
        try:
            client.ping()
        except Exception as exc:
            _log.error(
                "无法连接 VK %s（%s）。桥接从该实例读取 RPC 请求，请通过 --vk-url "
                "或 %s 指定实际发送请求的 VK 实例及数据库。",
                endpoint, describe(exc), ShmVkBridge.vk_env_var)
            return 1
        bridge = ShmVkBridge(client, shm, account_id, vk_endpoint=endpoint)
        _log.info(
            "VK 共享内存桥接已启动，命名空间 %s（请求 %s / 应答 %s 字节，内存上限 %s MB / 系统剩余虚拟内存下限 %s MB），"
            "VK %s，账号 %s，VK 超时 %s 秒",
            namespace, max_request_bytes, max_response_bytes,
            max_memory_mb, min_free_virtual_mb, endpoint, account_id, vk_timeout)
        bridge.run(vk_pubsub=args.vk_pubsub)
    except KeyboardInterrupt:
        return 0
    except Exception as exc:
        _log.error(
            "桥接已停止（%s）。桥接不会重放已转发的请求，请先查询委托和成交再决定是否重试。",
            describe(exc))
        return 1
    finally:
        if client is not None:
            client.close()


if __name__ == "__main__":
    raise SystemExit(main())
