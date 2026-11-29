"""通过大 QMT RPC 提供 MiniQMT 兼容接口（公开门面与 BigQmtRpcClient）。

架构分层：
- ``client_config.py``：客户端配置加载与环境优先级
- ``compat/models.py``：兼容对象、回调、账号/两融委托类型映射与版本告警
- ``compat/market_data.py``：K 线/除权 DataFrame 规范化、FormulaServer 鲜度检测与轮询器
- ``compat/xtdata.py``：``BigQmtXtData``
- ``compat/xttrader.py``：``BigQmtXtTrader``
- 本模块：``BigQmtRpcClient``、``configure()`` 与全量向后兼容重导出
"""

import datetime as _dt
import json
import os
import queue as _queue
import threading
import time
import uuid

from xtquant import xtconstant as _xtconstant
from xtquant.xtconstant import ORDER_UNKNOWN, STOCK_BUY, STOCK_SELL
from xtquant.xttype import StockAccount

from ._coerce import as_row_list as _as_list, env_bool as _env_bool, parse_bool as _bool_value
from .adapters.vk_common import (
    local_vk_config,
    normalize_vk_url,
    vk_client_class,
    vk_connection_options,
)
from .client_config import (
    CLIENT_CONFIG_MODULE_ENV,
    DEFAULT_CLIENT_CONFIG_MODULES,
    ClientSetting as _ClientSetting,
    build_quote_push_channel as _build_quote_push_channel,
    client_local_env as _client_local_env_impl,
    env_float as _env_float,
    env_int as _env_int,
    first_set as _first_set,
    import_optional_module as _import_optional_module,
    load_client_config,
    missing_account_id_message as _missing_account_id_message_impl,
    quote_client_id as _quote_client_id_impl,
)
from .compat.market_data import (
    BATCH_TIMEOUT_FLOOR_SECONDS,
    BATCH_TIMEOUT_PER_ITEM_SECONDS,
    DEFAULT_BAR_POLL_INTERVAL_SECONDS,
    DEFAULT_DOWNLOAD_FIELDS,
    DEFAULT_FALLBACK_TYPES,
    DEFAULT_MARKET_DATA_CHUNK,
    DEFAULT_RPC_TIMEOUT_SECONDS,
    DIRECT_PATH_FIELDS,
    DIVID_FACTOR_COLUMNS,
    DIVID_FRAME_COLUMNS,
    LARGE_CODE_LIST,
    MARKET_TOKENS,
    PARTIAL_MARKER_ATTR,
    PRE_CLOSE_BACKFILL_PERIODS,
    RESYNTH_ONGOING_PERIODS,
    RESYNTH_PERIOD_STARTS,
    _BarPoller,
    _DAILY_RESCUE_NOTICE,
    _EPOCH_PLACEHOLDER_FLOOR,
    _FIELD_LIST_NOTICE,
    _FORMULA_STALE_COOLDOWN_SECONDS,
    _FORMULA_STALE_INTRADAY_PERIODS,
    _FORMULA_STALE_WARN_LAG_SECONDS,
    _KNOWN_BAR_FIELDS,
    _ORDER_ID_MEMORY,
    _PRE_CLOSE_NOTICE,
    _PRE_CLOSE_PERIOD_STARTS,
    _PRIME_TYPES_BY_PREFIX,
    _RESYNTH_NOTICE,
    _SHANGHAI_OFFSET_S,
    _TIME_COL_NAMES,
    _attach_partial_marker,
    _bar_float,
    _digits_only,
    _divid_day_key,
    _divid_factors_frame,
    _ensure_kline_columns,
    _ensure_preclose_from_lag,
    _ensure_suspend_flag_column,
    _formula_bars_stale,
    _formula_stale_active,
    _formula_stale_until,
    _formula_stale_warned,
    _frame_bar_labels,
    _full_tick_params,
    _halfyear_start_label,
    _in_trading_session,
    _is_epoch_placeholder_label,
    _iso_week_start_label,
    _markets_of,
    _month_start_label,
    _normalize_market_data_frame,
    _normalize_market_data_result,
    _notice_field_list_cost,
    _parse_qmt_stime,
    _partial_marker,
    _partial_warned,
    _period_end_label,
    _prime_tick_types,
    _qmt_datetime_to_epoch_ms,
    _qmt_stime_index,
    _quarter_start_label,
    _restore_jsonable,
    _time_compare_digits,
    _to_documented_market_data_shape,
    _warn_partial_market_data,
    _warn_stale_formula_bars as _warn_stale_formula_bars_impl,
    _year_start_label,
)
from .compat.models import (
    CompatObject,
    CompatRow,
    RpcServerRepliedError,
    XtQuantTraderCallback,
    _CREDIT_ORDER_TYPE_BY_ENTRUST,
    _CREDIT_ORDER_TYPE_BY_OP,
    _CREDIT_SPECIAL_UPGRADE,
    _IPO_BJ_PREFIXES,
    _IPO_SH_PREFIXES,
    _IPO_SZ_PREFIXES,
    _VERSION_WARNED,
    _account_id,
    _account_type_code,
    _account_type_name,
    _account_type_param,
    _action_of_row,
    _action_to_order_type,
    _as_compat_row,
    _credit_order_type_for_row,
    _credit_order_type_from_entrust,
    _credit_order_type_from_op,
    _full_a_share_code,
    _is_hs_a_share,
    _market_of,
    _normalize_code_for_filter,
    _safe_float,
    _safe_int,
    _to_unix_seconds,
    _with_account_type,
    auto_sync_enabled,
    ipo_market_of,
    warn_on_version_mismatch,
)
from .compat.xtdata import BigQmtXtData
from .compat.xttrader import BigQmtXtTrader
from .local_cache import LocalMarketCache
from .logging_setup import get_logger
from .rpc_codec import TYPED_PAYLOAD_FLAG
from .rpc_service import call_vk_rpc

log = get_logger("xtquant_compat")

# 逐项暴露 xtconstant 的公开常量，保留 xtquant_compat.FIX_PRICE 等调用。
# 单文件构建曾在函数作用域加载模块，使用 import * 会触发语法错误（#76）。
for _const_name in dir(_xtconstant):
    if not _const_name.startswith("_"):
        globals().setdefault(_const_name, getattr(_xtconstant, _const_name))
del _const_name


def _client_local_env():
    return _client_local_env_impl(globals())


def _quote_client_id():
    return _quote_client_id_impl(
        env_loader=_client_local_env,
        config_loader=load_client_config,
    )


def _missing_account_id_message():
    return _missing_account_id_message_impl(config_loader=load_client_config)


def _warn_stale_formula_bars(data, params, hit=None):
    return _warn_stale_formula_bars_impl(data, params, hit=hit, logger=log)



def _now():
    return _dt.datetime.now()



class BigQmtRpcClient:
    def __init__(
        self,
        account_id=None,
        vk_client=None,
        vk_config=None,
        timeout_seconds=None,
        transport=None,
    ):
        local_env = _client_local_env()
        client_config = load_client_config(local_env.get(CLIENT_CONFIG_MODULE_ENV))
        vk_config = vk_config or {}
        module_vk_config = client_config.get("vk_config") or {}
        local_vk_config = {
            key: local_env[variable]
            for key in ("host", "port", "db", "username", "password", "protocol", "url")
            if (variable := "BIGQMT_VK_" + key.upper()) in local_env
        }
        merged_vk_config = dict(module_vk_config)
        merged_vk_config.update(local_vk_config)
        merged_vk_config.update(vk_config)
        # 默认使用 VK RPC，其余传输交给传输工厂。
        self.transport_name = str(
            transport
            or vk_config.get("transport")
            or local_env.get("BIGQMT_RPC_TRANSPORT")
            or module_vk_config.get("transport")
            or os.environ.get("BIGQMT_RPC_TRANSPORT")
            or "valkey"
        ).lower()
        self.account_id = str(
            account_id
            or vk_config.get("account_id")
            or local_env.get("BIGQMT_ACCOUNT_ID", "").strip()
            or module_vk_config.get("account_id")
            or client_config.get("account_id")
            or os.environ.get("BIGQMT_ACCOUNT_ID")
            or ""
        )
        self.vk_client = vk_client
        db = merged_vk_config.get("db")
        if db is None or db == "":
            db = os.environ.get("BIGQMT_VK_DB") or 5
        # 「用户显式配了 VK」和「默认填充」要分得开：非 VK 传输的客户端
        # 默认没有 VK 可连，事件线程每轮开头那次 ping 会照
        # 127.0.0.1:6379 拨——在外连即杀的沙箱里一次探测就死（2026-09-24
        # 实盘逐行核对）。显式信号：合并后的配置或环境变量里给了 host /
        # username / password 任何一个。
        self._vk_explicit = bool(
            merged_vk_config.get("host")
            or merged_vk_config.get("username")
            or merged_vk_config.get("password")
            or merged_vk_config.get("url")
            or os.environ.get("BIGQMT_VK_HOST")
            or os.environ.get("BIGQMT_VK_USERNAME")
            or os.environ.get("BIGQMT_VK_PASSWORD")
            or os.environ.get("BIGQMT_VK_URL")
        )
        self.vk_config = {} if self.transport_name == "shm" else {
            "host": merged_vk_config.get("host") or os.environ.get("BIGQMT_VK_HOST", "127.0.0.1"),
            "port": int(merged_vk_config.get("port") or os.environ.get("BIGQMT_VK_PORT") or 6379),
            "db": int(db),
            "username": merged_vk_config.get("username", os.environ.get("BIGQMT_VK_USERNAME") or ""),
            "password": merged_vk_config.get("password", os.environ.get("BIGQMT_VK_PASSWORD") or ""),
            "protocol": merged_vk_config.get("protocol") or os.environ.get("BIGQMT_VK_PROTOCOL") or 2,
        }
        self._vk_url = merged_vk_config.get("url") or os.environ.get("BIGQMT_VK_URL")
        if local_vk_config:
            for settings in (vk_config, local_vk_config):
                if settings.get("url") or any(
                    settings.get(key) not in (None, "") for key in ("host", "port", "db")
                ):
                    self._vk_url = settings.get("url")
                    break
        config_timeout = _first_set(
            local_env.get("BIGQMT_RPC_TIMEOUT_SECONDS") or None, client_config.get("timeout_seconds"))
        self.timeout_seconds = float(
            timeout_seconds
            if timeout_seconds is not None
            else config_timeout
            if config_timeout is not None
            else _env_float("BIGQMT_RPC_TIMEOUT_SECONDS", DEFAULT_RPC_TIMEOUT_SECONDS)
        )
        config_download_wait = _first_set(
            local_env.get("BIGQMT_DOWNLOAD_WAIT_SECONDS") or None, client_config.get("download_wait_seconds"))
        self.download_wait_seconds = float(
            config_download_wait
            if config_download_wait is not None
            else _env_float("BIGQMT_DOWNLOAD_WAIT_SECONDS", 1800.0)
        )
        config_download_poll = _first_set(
            local_env.get("BIGQMT_DOWNLOAD_POLL_INTERVAL_SECONDS") or None,
            client_config.get("download_poll_interval_seconds"))
        self.download_poll_interval_seconds = float(
            config_download_poll
            if config_download_poll is not None
            else _env_float("BIGQMT_DOWNLOAD_POLL_INTERVAL_SECONDS", 0.5)
        )
        # 功能配置沿用连接配置的优先级（#289）：显式参数、本地 .env、
        # 配置模块、进程环境、默认值。
        full_tick = _ClientSetting(vk_config, client_config.get("full_tick_cache_config"), local_env)
        self.full_tick_cache_config = {
            "enabled": _bool_value(
                full_tick.get("full_tick_cache_enabled", "enabled"),
                _env_bool("BIGQMT_FULL_TICK_CACHE_ENABLED", False),
            ),
            "demand_ttl_seconds": float(_first_set(
                full_tick.get("full_tick_demand_ttl_seconds", "demand_ttl_seconds"),
                _env_float("BIGQMT_FULL_TICK_DEMAND_TTL_SECONDS", 10.0))),
            "cache_ttl_seconds": float(_first_set(
                full_tick.get("full_tick_cache_ttl_seconds", "cache_ttl_seconds"),
                _env_float("BIGQMT_FULL_TICK_CACHE_TTL_SECONDS", 10.0))),
            "wait_seconds": float(_first_set(
                full_tick.get("full_tick_wait_seconds", "wait_seconds"),
                _env_float("BIGQMT_FULL_TICK_WAIT_SECONDS", 3.5))),
            "poll_interval_seconds": float(_first_set(
                full_tick.get("full_tick_poll_interval_seconds", "poll_interval_seconds"),
                _env_float("BIGQMT_FULL_TICK_POLL_INTERVAL_SECONDS", 0.2))),
        }
        # get_market_data_ex 将结果写入本地缓存。get_local_data 默认通过
        # RPC 补齐缓存，支持下载原始数据后按其他复权方式读取。
        local_cache = _ClientSetting(vk_config, client_config.get("local_cache_config"), local_env)
        self.local_cache_config = {
            "enabled": _bool_value(
                local_cache.get("local_cache_enabled", "enabled"),
                _env_bool("BIGQMT_LOCAL_CACHE_ENABLED", True),
            ),
            "dir": (
                local_cache.get("local_cache_dir", "dir")
                or os.environ.get("BIGQMT_LOCAL_CACHE_DIR")
                or None
            ),
            "fallback_rpc": _bool_value(
                local_cache.get("local_cache_fallback_rpc", "fallback_rpc"),
                _env_bool("BIGQMT_LOCAL_CACHE_FALLBACK_RPC", True),
            ),
            "format": str(
                local_cache.get("local_cache_format", "format")
                or os.environ.get("BIGQMT_LOCAL_CACHE_FORMAT")
                or "auto"  # 有 pyarrow 时用 Parquet，否则用 pickle
            ),
        }
        self._transport_instance = None  # 由 _transport() 按需创建
        if self.transport_name == "shm":
            self._shm_config = dict(module_vk_config.get("shm") or {})
            self._shm_config.update(vk_config.get("shm") or {})
            self._vk_explicit = False
            self.full_tick_cache_config["enabled"] = False
        # FormulaServer（默认 58600 端口）直读历史和参考数据，失败时回退到 RPC。
        # 按字段合并模块配置、本地 .env 和显式参数（#289）。
        formula_config = dict(client_config.get("formula_server_config") or {})
        if local_env.get("BIGQMT_FORMULA_ENABLED"):
            formula_config["enabled"] = _bool_value(local_env["BIGQMT_FORMULA_ENABLED"])
        formula_config.update(vk_config.get("formula_server") or {})
        if "enabled" not in formula_config:
            formula_config["enabled"] = _env_bool("BIGQMT_FORMULA_ENABLED", True)
        self.formula_server_config = formula_config
        self._formula_router_instance = None  # 由 _formula_router() 按需创建

    def _vk(self):
        if self.transport_name == "shm":
            raise RuntimeError("VK is not available in SHM mode")
        if self.vk_client is None:
            client_class = vk_client_class()
            cfg = dict(self.vk_config)
            options = vk_connection_options(cfg.pop("protocol"))
            if self._vk_url:
                url = normalize_vk_url(self._vk_url)
                self.vk_client = client_class.from_url(url, **options)
            else:
                cfg["username"] = cfg["username"] or None
                cfg["password"] = cfg["password"] or None
                self.vk_client = client_class(**cfg, **options)
        return self.vk_client

    def _transport(self):
        if self._transport_instance is None:
            if self.transport_name in ("valkey", "", "default"):
                # VK 路径由 call_vk_rpc 构造请求。
                return None
            from .transports.factory import build_transport

            self._transport_instance = build_transport(
                self.transport_name,
                {"shm": self._shm_config} if self.transport_name == "shm" else {},
                account_id=self.account_id,
                print_prefix="[bigqmt_client]",
            )
        return self._transport_instance

    def close(self):
        """释放可替换 transport 的连接（若已构造）。

        由 ``BigQmtXtTrader.stop()`` 调用。可重复调用；客户端再次使用时
        transport 会惰性重建。
        """
        transport = self._transport_instance
        self._transport_instance = None
        if transport is not None:
            try:
                transport.stop()
            except Exception:
                pass

    def _formula_router(self):
        """惰性构造 FormulaServer 路由器。从不抛异常——构造不出路由器只意味着
        所有读取都走 RPC。"""
        if self._formula_router_instance is None:
            try:
                from .formula_server import build_router

                self._formula_router_instance = build_router(
                    self.formula_server_config, print_prefix="[bigqmt_formula]"
                )
            except Exception as exc:
                print("[bigqmt_formula] 已禁用（%s：%s）"
                      % (exc.__class__.__name__, exc))

                class _Disabled(object):
                    def supports(self, method):
                        return False

                self._formula_router_instance = _Disabled()
        return self._formula_router_instance

    def call_tracked(self, method, params=None, account_id=None, request_id=None,
                     timeout_seconds=None):
        """用调用方指定的 request_id 执行 ``call``，以便在超时后向服务端
        追问该请求的结果（#303）。"""
        return self.call(method, params, account_id=account_id,
                         timeout_seconds=timeout_seconds, request_id=request_id)

    def call(self, method, params=None, account_id=None, timeout_seconds=None, use_formula=True,
             request_id=None):
        target_account = str(account_id or self.account_id or "")
        if not target_account:
            raise ValueError(_missing_account_id_message())
        wait_seconds = self.timeout_seconds if timeout_seconds is None else timeout_seconds
        # 参考和历史数据优先从 FormulaServer 直读。方法、参数或服务不可用时，
        # 捕获 Unroutable，继续走 RPC 桥。
        # use_formula=False 用于必须拿到最新数据的调用（如 subscribe_quote 的
        # 盘中形成 bar 轮询）——FormulaServer 的快照可能滞后数小时（实测盘中
        # 11:30 后冻结），形成 bar 只能走 RPC 桥读 QMT 实时数据。
        router = self._formula_router() if use_formula and self.transport_name != "shm" else None
        # 冷却期（公式数据刚被检出滞后）只对 get_market_data_ex 跳过直连——
        # 其他方法是静态参考数据，不受时间序列滞后影响，照常走快速路径。
        skip_formula = (
            router is not None
            and method in ("get_market_data_ex", "get_market_data")
            and _formula_stale_active()
        )
        if router is not None and router.supports(method) and not skip_formula:
            from .formula_server import Unroutable

            try:
                result = _restore_jsonable(router.call(method, params or {}))
                if method in ("get_market_data_ex", "get_market_data"):
                    # 直连快照可能滞后（实测冻结数小时）——滞后即告警、
                    # 本次调用自动回落 RPC 桥拿实时数据，并进入冷却期
                    # 让后续调用直接跳过直连（到期重新探测，自愈）。
                    hit = _formula_bars_stale(result, params or {})
                    if hit is not None:
                        _warn_stale_formula_bars(result, params or {}, hit=hit)
                        _formula_stale_until["ts"] = time.time() + _FORMULA_STALE_COOLDOWN_SECONDS
                        return self.call(method, params, account_id=account_id,
                                         timeout_seconds=timeout_seconds, use_formula=False)
                return result
            except Unroutable:
                pass
        transport = self._transport()
        if transport is not None:
            # 与 call_vk_rpc 使用相同的请求结构。
            request = {
                "schema_version": 1,
                "request_id": str(request_id or uuid.uuid4().hex),
                "account_id": target_account,
                "method": method,
                "params": params or {},
                "ttl_seconds": 60,
                # 客户端的等待时长，供服务端拒绝过期请求（#303）。
                "timeout_seconds": float(wait_seconds),
            }
            response = transport.send_request(request, wait_seconds)
        else:
            response = call_vk_rpc(
                self._vk(),
                account_id=target_account,
                method=method,
                params=params or {},
                timeout_seconds=wait_seconds,
                request_id=request_id,
            )
        if not response.get("ok"):
            raise RpcServerRepliedError(
                response.get("error") or "大 QMT RPC 调用失败: %s" % method)
        # server_error 携带 QMT 端诊断（如 passorder 提交但委托没进系统）。
        # 只在交易类方法上设置（读取类恒为空），转成异常让调用方看到真实原因，
        # 而不是把「无委托号」误判为 -1 失败（issue #38）。
        server_error = str(response.get("server_error") or "")
        if server_error:
            raise RpcServerRepliedError(
                "大 QMT %s server_error: %s" % (method, server_error))
        # 传输层确认没有类型标记时，跳过递归还原。
        # 未检查原文（如进程内调用）时，仍遍历数据。
        if response.pop(TYPED_PAYLOAD_FLAG, None) is False:
            return response.get("data")
        return _restore_jsonable(response.get("data"))

    # ------------------------------------------------------------------
    # call_async 立即返回 Future，允许客户端并发等待应答。
    # 下单 RPC 仍由 QMT 主线程串行执行（#63）。
    _ASYNC_RPC_MAX_IN_FLIGHT = 64

    def _async_rpc_pool(self):
        pool = getattr(self, "_rpc_async_pool", None)
        if pool is None:
            from concurrent.futures import ThreadPoolExecutor

            pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="bigqmt-rpc-async")
            self._rpc_async_pool = pool
            self._rpc_async_slots = threading.Semaphore(self._ASYNC_RPC_MAX_IN_FLIGHT)
            self._rpc_async_dispatcher = None
        return pool

    def call_async(self, method, params=None, account_id=None, timeout_seconds=None, callback=None):
        """提交 RPC 但不阻塞；返回 concurrent.futures.Future。

        ``callback``（可选）在单个分发线程上收到结果——回调按完成顺序串行
        触发，绝不并发。在途请求数有上限；达到上限时直接抛异常，而不是
        无限制排队。
        """
        pool = self._async_rpc_pool()
        if not self._rpc_async_slots.acquire(timeout=30.0):
            raise RuntimeError(
                "在途 RPC 过多（上限 %d）" % self._ASYNC_RPC_MAX_IN_FLIGHT
            )

        def _run():
            try:
                return self.call(method, params, account_id=account_id,
                                 timeout_seconds=timeout_seconds)
            finally:
                self._rpc_async_slots.release()

        future = pool.submit(_run)
        if callback is not None:
            if self._rpc_async_dispatcher is None:
                from concurrent.futures import ThreadPoolExecutor

                self._rpc_async_dispatcher = ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="bigqmt-rpc-dispatch"
                )
            dispatcher = self._rpc_async_dispatcher

            def _deliver(fut):
                try:
                    result = fut.result()
                except Exception as exc:
                    log.warning("call_async 调用 %s 失败：%s", method, exc)
                    return
                try:
                    callback(result)
                except Exception:
                    log.exception("call_async 回调执行失败 method=%s", method)

            future.add_done_callback(lambda fut: dispatcher.submit(_deliver, fut))
        return future

    def publish_event(self, event_type, payload, stream_template="bigqmt:quote_events:{account_id}"):
        account_id = str(self.account_id or "")
        event = {
            "event_type": str(event_type),
            "account_id": account_id,
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "payload": payload or {},
        }
        raw = json.dumps(event, ensure_ascii=False, default=str)
        stream_key = stream_template.format(account_id=account_id)
        vk_client = self._vk()
        try:
            vk_client.xadd(stream_key, {"payload": raw}, maxlen=1000, approximate=True)
            # 客户端侧写的流同样要能自己消失（#213）。
            from .adapters.vk_common import touch_stream_ttl

            touch_stream_ttl(vk_client, stream_key)
        except Exception:
            pass
        try:
            vk_client.publish(stream_key, raw)
        except Exception:
            pass
        return event

    def save_quote_subscription(self, seq, payload, active=True):
        account_id = str(self.account_id or "")
        key = "bigqmt:quote_subscriptions:%s" % account_id
        vk_client = self._vk()
        if active:
            value = json.dumps(payload or {}, ensure_ascii=False, default=str)
            try:
                vk_client.hset(key, str(seq), value)
            except Exception:
                pass
        else:
            try:
                vk_client.hdel(key, str(seq))
            except Exception:
                pass


# 新股申购代码是独立编号，与上市股票的代码不同。分类是 FAIL-CLOSED：
# 无法识别的代码返回 None，由调用方跳过。被替换掉的旧版本以 `return True`
# 结尾（「默认放行」），即它按有利于下单的方向猜测——而这条路径的职责恰恰
# 是把会冻结资金的北交所申购挡在外面。


# Dependency-inversion hooks: keep compat/* free of back-imports into xtquant_compat
# while honoring test monkeypatches on xtquant_compat._now / load_client_config / _quote_client_id.
BigQmtXtData._clock_provider = staticmethod(lambda: _now())
BigQmtXtData._in_trading_session_provider = staticmethod(lambda now: _in_trading_session(now))
BigQmtXtData._bar_poller_provider = staticmethod(lambda: _BarPoller)
BigQmtXtData._quote_client_id_provider = staticmethod(lambda: _quote_client_id())
BigQmtXtTrader._default_client_cls = BigQmtRpcClient
BigQmtXtTrader._load_client_config = staticmethod(lambda module_name=None: load_client_config(module_name))
BigQmtXtTrader._log_provider = staticmethod(lambda: log)

XtQuantTrader = BigQmtXtTrader


_default_client = None
xt_trader = None
xtdata = None


def configure(account_id=None, vk_client=None, vk_config=None, timeout_seconds=None):
    global _default_client, xt_trader, xtdata
    _default_client = BigQmtRpcClient(
        account_id=account_id,
        vk_client=vk_client,
        vk_config=vk_config,
        timeout_seconds=timeout_seconds,
    )
    if xt_trader is None:
        xt_trader = BigQmtXtTrader(account_id=_default_client.account_id, vk_client=_default_client.vk_client)
    xt_trader.client = _default_client
    if xtdata is None:
        xtdata = BigQmtXtData(_default_client)
    else:
        xtdata.client = _default_client
    return xt_trader, xtdata


def get_default_client():
    global _default_client
    if _default_client is None:
        configure()
    return _default_client


configure()


__all__ = [
    "BigQmtRpcClient",
    "BigQmtXtData",
    "BigQmtXtTrader",
    "CompatObject",
    "StockAccount",
    "XtQuantTrader",
    "XtQuantTraderCallback",
    "configure",
    "get_default_client",
    "load_client_config",
    "xt_trader",
    "xtdata",
]
