# coding: utf-8
"""大 QMT VK Pub/Sub RPC 策略入口。

此入口不消费交易信号。RPC 下单接口默认关闭，只读接口和持仓同步默认开启。
"""

import os
import sys


# QMT 通过 exec 加载策略，__file__ 可能未定义。检查脚本目录和工作目录等候选位置，
# 将包含 bigqmt_signal_trader_strategy.py 的目录加到 sys.path 开头，供导入策略和配置。
if "__bigqmt_load_local_module" not in globals():
    _CANDIDATE_DIRS = []
    try:
        _CANDIDATE_DIRS.append(os.path.dirname(os.path.abspath(__file__)))
    except Exception:
        pass
    _CANDIDATE_DIRS.append(os.getcwd())
    for _up in (".", ".."):
        _CANDIDATE_DIRS.append(os.path.abspath(os.path.join(os.getcwd(), _up)))
    for _dir in _CANDIDATE_DIRS:
        if os.path.exists(os.path.join(_dir, "bigqmt_signal_trader_strategy.py")):
            if _dir not in sys.path:
                sys.path.insert(0, _dir)
            break


from bigqmt_signal_trader.adapters.vk_common import local_vk_config


try:
    _load_bridge_module = __bigqmt_load_local_module
except NameError:
    _load_bridge_module = None

if _load_bridge_module is not None:
    _strategy_module = _load_bridge_module("bigqmt_signal_trader_strategy")
    adjust = _strategy_module.adjust
    bind_qmt_api = _strategy_module.bind_qmt_api
    capture_qmt_injected_funcs = _strategy_module.capture_qmt_injected_funcs
    configure = _strategy_module.configure
    # 信用账户查柜台的回调；QMT 只往被挂载的文件回调，所以这里必须再导出一次，
    # 和 order_callback / deal_callback 同理 (#202)。
    credit_account_callback = _strategy_module.credit_account_callback
    deal_callback = _strategy_module.deal_callback
    handlebar = _strategy_module.handlebar
    init = _strategy_module.init
    order_callback = _strategy_module.order_callback
    reset_app = _strategy_module.reset_app
    set_account_id = _strategy_module.set_account_id
    stop = _strategy_module.stop
    sync_positions = _strategy_module.sync_positions
else:
    from bigqmt_signal_trader_strategy import (  # noqa: E402
        adjust,
        bind_qmt_api,
        capture_qmt_injected_funcs,
        configure,
        credit_account_callback,
        deal_callback,
        handlebar,
        init,
        order_callback,
        reset_app,
        set_account_id,
        stop,
        sync_positions,
    )

# QMT 通过 exec 把交易、下载和查询函数注入当前入口的全局命名空间。
# 策略模块看不到这些名字，因此用 capture_qmt_injected_funcs 统一收集。
# 普通导入时没有这些全局函数，由 DRYRUN 入口通过 bind_runtime_api 显式绑定。

# QMT 重跑本文件时，策略模块仍可能缓存在 sys.modules 中。
# 先停止旧 RPC 服务并清理订阅，避免重复运行时遗留资源。
try:
    reset_app()
except NameError:
    pass

_qmt_injected = capture_qmt_injected_funcs(globals())
if _qmt_injected:
    bind_qmt_api(extra_funcs=_qmt_injected)
    print("[bigqmt_runtime] 已绑定 QMT 注入的全局函数：%s" % sorted(_qmt_injected))


ACCOUNT_ID                                = ""
ACCOUNT_TYPE                              = "STOCK" # 账号类型：STOCK(股票) / CREDIT(信用/两融) / FUTURE(期货) / OPTION(期权) 对应 xtconstant 枚举：SECURITY_ACCOUNT=2 / CREDIT_ACCOUNT=3 / FUTURE_ACCOUNT=1
VK_ENABLED                                = True # 本机 VK 可用。默认 True 只是为了不改变既有部署的行为； 设成 False 时 configure_runtime 不发 VK 块，config["valkey"] 为空，五个使用方（委托身份库、异步下载任务、全推快照缓存、exec 事件、身份回填）各自的 `if not vk_config: return None` 自然生效，一次都不会去连。 用在 QMT 无法加载 RESP 客户端的环境（issue#145），transport=valkey 时这个开关被忽略 —— 那种部署没有 VK 就没有 RPC。
VK_HOST                                   = os.environ.get("BIGQMT_VK_HOST") or "127.0.0.1"
VK_PORT                                   = os.environ.get("BIGQMT_VK_PORT") or 6379
VK_DB                                     = os.environ.get("BIGQMT_VK_DB") or 5
VK_USERNAME                               = os.environ.get("BIGQMT_VK_USERNAME") or ""
VK_PASSWORD                               = os.environ.get("BIGQMT_VK_PASSWORD") or ""
VK_URL                                    = os.environ.get("BIGQMT_VK_URL")
VK_PROTOCOL                               = os.environ.get("BIGQMT_VK_PROTOCOL") or 2
RPC_ALLOW_ORDER_METHODS                   = False
SIM_ENABLED                               = False
SIM_CONFIG                                = {}
RPC_DEFAULT_STRATEGY_NAME                 = None # 未指定策略名时委托带的 投资备注。QMT 会把它显示在 委托 列表的 报单来源 列 （issue #154），所以这不是内部字段。设为 "" 可让该列留空，和手动下单一样。
RPC_PROCESS_IN_LISTENER                   = True
RPC_BACKGROUND_THREADS                    = False
RPC_LISTENER_METHODS                      = ("*",)  # "*" 展开为只读 RPC 方法。委托、撤单和持仓同步走队列，由 adjust 处理。
RPC_TRANSPORT                             = "valkey" # 将所选传输方式和对应配置传给传输工厂。
RPC_SERIAL_CONFIG                         = {}
RPC_PIPE_CONFIG                           = {}
RPC_COPYDATA_CONFIG                       = {}
RPC_SHM_CONFIG                            = {}
RPC_NATIVE_XTDATA_ENABLED                 = None # None 表示采用默认启用行为，也可显式传 True 或 False。
QUOTE_PUSH_CONFIG                         = {}
SCHEDULE_ADJUST_ENABLED                   = True
SCHEDULE_ADJUST_INTERVAL                  = "500nMilliSecond"  # 主策略线程通过 adjust 处理 RPC 队列的间隔。缩短间隔可减少排队等待。设为 3 秒以下时，用调度日志确认目标终端的 run_time 确实按该间隔触发。
ADJUST_LOG_ENABLED                        = None
ADJUST_LOG_INTERVAL_SECONDS               = None
RPC_DRAIN_BUDGET_SECONDS                  = None # 每次 adjust 处理 RPC 的时间上限（#303）。 None 表示取调度间隔且至少 0.5 秒，0 表示不设上限。
RPC_ORDER_SETTLE_TIMEOUT_SECONDS          = None # 提交或撤单后等待委托确认的时间（#396）。未设置时由处理器使用默认的 3 秒。 显式设置 order_settle_timeout_seconds 才覆盖默认值。
RPC_HEAVY_OFFLOAD                         = True # 队列模式可把符合条件的大型读取交给单独线程（#351），例如财务数据、全市场快照、逐笔或区间行情，以及超过标的数阈值的查询。这可减少 adjust 被占用的时间，重读取应答约多等 1～2 个调度周期。
RPC_HEAVY_CODES_THRESHOLD                 = 20
FULL_TICK_CACHE_ENABLED                   = False
FULL_TICK_DEMAND_TTL_SECONDS              = 10
FULL_TICK_CACHE_TTL_SECONDS               = 10
FULL_TICK_REFRESH_INTERVAL_SECONDS        = 0.5 # 标的列表刷新较快，全市场（SH/SZ/BJ/HK）刷新较慢，避免频繁读取约 5 万行行情。
FULL_TICK_MARKET_REFRESH_INTERVAL_SECONDS = 3.0
FULL_TICK_REFRESH_MAX_WALL_SECONDS        = 0.3 # 限制单轮刷新耗时，避免长时间占用策略线程。
FULL_TICK_MAX_REQUESTS                    = 8
DOWNLOAD_JOBS_ENABLED                     = False # 异步下载按标的分批推进，单轮受耗时预算限制。若单个标的下载较慢，应调小批量。默认关闭。完整大 QMT 内置的 xtdata SDK 可能无法连接行情服务，可通过终端的「数据管理 / 补充数据」准备历史数据，再用 get_market_data_ex 或 get_local_data 读取。
DOWNLOAD_JOB_CHUNK_SIZE                   = 10
DOWNLOAD_JOB_MAX_WALL_SECONDS             = 0.5
DOWNLOAD_JOB_TTL_SECONDS                  = 3600
EXEC_EVENTS_ENABLED                       = True # 推送委托与成交回报，让客户端实时触发 MiniQMT 风格的回调。
EXEC_EVENTS_DEBUG_RAW_FIELDS              = False # 将委托或成交原始字段打印到 QMT 面板，并随事件附上 raw_fields。每次回调都会输出，仅在排查 m_nDirection、m_nOffsetFlag 等字段时开启。
EXEC_EVENTS_HOLD_PRESYSID_SECONDS         = 0.8 # QMT 分别在委托号生成前后触发回调，客户端可能收到两条「已报」事件（#161）。暂存无委托号事件并等待后续回调。设为 0 时立即发布每条事件。

try:
    # 兼容未设置 BIGQMT_ACCOUNT_TYPE 的旧配置，仍读取账号和 VK 参数。
    import bigqmt_signal_trader_qmt_config as _local_config

    BIGQMT_ACCOUNT_ID = getattr(_local_config, "BIGQMT_ACCOUNT_ID", "")
    BIGQMT_CONFIG     = local_vk_config(_local_config)
except Exception:
    BIGQMT_ACCOUNT_ID = ""
    BIGQMT_CONFIG     = {}
try:
    from bigqmt_signal_trader_qmt_config import BIGQMT_ACCOUNT_TYPE
except Exception:
    BIGQMT_ACCOUNT_TYPE = ""

ACCOUNT_ID = str(BIGQMT_ACCOUNT_ID or ACCOUNT_ID or "")

# 信用账户按 STOCK 查询可能悄悄返回全零资产（#92），因此启动时打印实际类型和来源。
# 按下列顺序取第一个有效值。本文件原有的 STOCK 默认值不算显式配置。
_ACCOUNT_TYPE_EDITED_HERE = ACCOUNT_TYPE if ACCOUNT_TYPE != "STOCK" else ""
_account_type_sources = [
    ("BIGQMT_ACCOUNT_TYPE", BIGQMT_ACCOUNT_TYPE),
    ("BIGQMT_CONFIG['account_type']", BIGQMT_CONFIG.get("account_type")),
    ("ACCOUNT_TYPE in bigqmt_signal_trader_vk_rpc_runtime.py",
     _ACCOUNT_TYPE_EDITED_HERE),
]
ACCOUNT_TYPE_SOURCE = "default"
ACCOUNT_TYPE        = "STOCK"
for _source_name, _source_value in _account_type_sources:
    if _source_value:
        # 列表列出账号可用的全部类型，例如港股通。第一项作默认值，其余按请求选择。
        if isinstance(_source_value, (list, tuple)):
            _source_value = next((v for v in _source_value if str(v or "").strip()), "")
            if not _source_value:
                continue
        ACCOUNT_TYPE        = str(_source_value).strip().upper()
        ACCOUNT_TYPE_SOURCE = _source_name
        break


def _report_deployment():
    """打印实际运行的版本和路径，便于识别重新运行时仍被 QMT 缓存的旧模块。"""
    try:
        # QMT 中根包的 __init__.py 可能不执行，因此从子模块读取版本。
        from bigqmt_signal_trader.version import deployment_report

        version, directory = deployment_report()
        print("[bigqmt_shell] bigqmt_signal_trader %s 已从 %s 加载"
              % (version, directory))
    except Exception as exc:
        print("[bigqmt_shell] 无法获取版本信息：%s" % exc)


def _report_account_type():
    """Say which account type won and where it came from."""
    extra = ""
    if isinstance(BIGQMT_ACCOUNT_TYPE, (list, tuple)) and len(BIGQMT_ACCOUNT_TYPE) > 1:
        extra = " also answers as %s per request" % "/".join(
            str(v).strip().upper() for v in BIGQMT_ACCOUNT_TYPE[1:] if str(v or "").strip())
    print("[bigqmt_shell] account_type=%s（来源：%s）%s"
          % (ACCOUNT_TYPE, ACCOUNT_TYPE_SOURCE, extra))

    def _first(value):
        if isinstance(value, (list, tuple)):
            value = next((v for v in value if str(v or "").strip()), "")
        return str(value or "").strip().upper()

    conflicting = [
        name for name, value in _account_type_sources
        if _first(value) and _first(value) != ACCOUNT_TYPE
    ]
    if conflicting:
        print("[bigqmt_shell] 已忽略以下来源中冲突的 account_type：%s"
              % ", ".join(conflicting))


_report_deployment()
_report_account_type()

# Keep direct runtime configuration in sync with the selected transport.
_LOCAL_IPC_TRANSPORTS = ("serial", "pipe", "shm", "copydata")
VK_ENABLED_EXPLICIT = False
RPC_BACKGROUND_THREADS_EXPLICIT = False

# Single source of truth for parsing BIGQMT_CONFIG into module-level runtime globals.
_RUNTIME_SIMPLE_FIELDS = (
    ("VK_HOST",                                  "host",                                  None),
    ("VK_PORT",                                  "port",                                  None),
    ("VK_DB",                                    "db",                                    None),
    ("VK_USERNAME",                              "username",                              None),
    ("VK_PASSWORD",                              "password",                              None),
    ("VK_URL",                                   "url",                                   None),
    ("VK_PROTOCOL",                              "protocol",                              None),
    ("RPC_ALLOW_ORDER_METHODS",                  "rpc_allow_order_methods",               bool),
    ("SIM_ENABLED",                              "sim_enabled",                           bool),
    ("RPC_DEFAULT_STRATEGY_NAME",                "rpc_default_strategy_name",             None),
    ("RPC_BACKGROUND_THREADS",                   "rpc_background_threads",                bool),
    ("RPC_LISTENER_METHODS",                     "rpc_listener_methods",                  tuple),
    ("QUOTE_PUSH_CONFIG",                        "quote_push",                            dict),
    ("SCHEDULE_ADJUST_INTERVAL",                 "schedule_adjust_interval",              str),
    ("RPC_DRAIN_BUDGET_SECONDS",                 "drain_budget_seconds",                  None),
    ("RPC_ORDER_SETTLE_TIMEOUT_SECONDS",         "order_settle_timeout_seconds",          None),
    ("RPC_HEAVY_OFFLOAD",                        "rpc_heavy_offload",                     bool),
    ("RPC_HEAVY_CODES_THRESHOLD",                "rpc_heavy_codes_threshold",             int),
    ("FULL_TICK_CACHE_ENABLED",                  "full_tick_cache_enabled",               bool),
    ("FULL_TICK_DEMAND_TTL_SECONDS",             "full_tick_demand_ttl_seconds",          float),
    ("FULL_TICK_CACHE_TTL_SECONDS",              "full_tick_cache_ttl_seconds",           float),
    ("FULL_TICK_REFRESH_INTERVAL_SECONDS",       "full_tick_refresh_interval_seconds",    float),
    ("FULL_TICK_MARKET_REFRESH_INTERVAL_SECONDS","full_tick_market_refresh_interval_seconds", float),
    ("FULL_TICK_REFRESH_MAX_WALL_SECONDS",       "full_tick_refresh_max_wall_seconds",    float),
    ("FULL_TICK_MAX_REQUESTS",                   "full_tick_max_requests",                int),
    ("DOWNLOAD_JOBS_ENABLED",                    "download_jobs_enabled",                 bool),
    ("DOWNLOAD_JOB_CHUNK_SIZE",                  "download_job_chunk_size",               int),
    ("DOWNLOAD_JOB_MAX_WALL_SECONDS",            "download_job_max_wall_seconds",         float),
    ("DOWNLOAD_JOB_TTL_SECONDS",                 "download_job_ttl_seconds",              int),
    ("EXEC_EVENTS_ENABLED",                      "exec_events_enabled",                   bool),
    ("EXEC_EVENTS_DEBUG_RAW_FIELDS",             "exec_events_debug_raw_fields",          bool),
    ("EXEC_EVENTS_HOLD_PRESYSID_SECONDS",        "exec_events_hold_presysid_seconds",     float),
)

_RUNTIME_SUBCONFIG_FIELDS = (
    ("RPC_SERIAL_CONFIG",   "serial"),
    ("RPC_PIPE_CONFIG",     "pipe"),
    ("RPC_COPYDATA_CONFIG", "copydata"),
    ("RPC_SHM_CONFIG",      "shm"),
    ("SIM_CONFIG",          "sim"),
)


def _update_runtime_globals(cfg):
    """Apply a BIGQMT_CONFIG dict onto module globals (used at import and reconfiguration)."""
    cfg = cfg or {}
    ns = globals()
    for attr, key in _RUNTIME_SUBCONFIG_FIELDS:
        ns[attr] = dict(cfg.get(key) or {})
    ns["VK_ENABLED"] = bool(cfg.get("vk_enabled", cfg.get("valkey_enabled", ns["VK_ENABLED"])))
    ns["VK_ENABLED_EXPLICIT"] = "vk_enabled" in cfg or "valkey_enabled" in cfg
    ns["RPC_BACKGROUND_THREADS_EXPLICIT"] = "rpc_background_threads" in cfg
    ns["RPC_TRANSPORT"] = str(cfg.get("transport", ns["RPC_TRANSPORT"])).lower()
    if cfg.get("native_xtdata_enabled") is not None:
        ns["RPC_NATIVE_XTDATA_ENABLED"] = bool(cfg.get("native_xtdata_enabled"))
    for attr, key, coercer in _RUNTIME_SIMPLE_FIELDS:
        raw = cfg.get(key, ns[attr])
        ns[attr] = coercer(raw) if coercer is not None else raw
    # Process-in-listener defaults off when order methods are enabled unless explicitly set.
    ns["RPC_PROCESS_IN_LISTENER"] = bool(
        cfg.get("rpc_process_in_listener", ns["RPC_PROCESS_IN_LISTENER"] and not ns["RPC_ALLOW_ORDER_METHODS"])
    )
    # Non-background (drain) mode requires scheduled adjust so QMT pumps the queue.
    sched = bool(cfg.get("schedule_adjust", ns["SCHEDULE_ADJUST_ENABLED"]))
    ns["SCHEDULE_ADJUST_ENABLED"] = True if not ns["RPC_BACKGROUND_THREADS"] else sched
    ns["ADJUST_LOG_ENABLED"] = cfg.get("adjust_log_enabled")
    ns["ADJUST_LOG_INTERVAL_SECONDS"] = cfg.get("adjust_log_interval_seconds")


_update_runtime_globals(BIGQMT_CONFIG)


def _vk_block():
    """本地 IPC 模式不下发 VK 配置。"""
    if RPC_TRANSPORT in _LOCAL_IPC_TRANSPORTS or (not VK_ENABLED and RPC_TRANSPORT not in ("valkey", "", "default")):
        return {}
    return {
        "host": VK_HOST,
        "port": int(VK_PORT),
        "db": int(VK_DB),
        "username": VK_USERNAME,
        "password": VK_PASSWORD,
        "url": VK_URL,
        "protocol": VK_PROTOCOL,
        "position_key_template": "bigqmt:positions:{account_id}",
        "position_event_stream_template": "bigqmt:position_events:{account_id}",
    }


def _apply_config(account_id):
    account_id = str(account_id or "")
    if account_id:
        set_account_id(account_id)
    rpc_block = {
        "enabled": True,
        "account_id": account_id,
        "allow_order_methods": RPC_ALLOW_ORDER_METHODS,
        "default_strategy_name": RPC_DEFAULT_STRATEGY_NAME,
        "request_channel_template": "bigqmt:rpc:req:{account_id}",
        "response_channel_template": "bigqmt:rpc:resp:{account_id}:{request_id}",
        "response_key_template": "bigqmt:rpc:resp:{account_id}:{request_id}",
        "response_ttl_seconds": 60,
        "drain_max_items": 20,
        "drain_budget_seconds": RPC_DRAIN_BUDGET_SECONDS,
        "heavy_offload": RPC_HEAVY_OFFLOAD,
        "heavy_codes_threshold": RPC_HEAVY_CODES_THRESHOLD,
        "process_in_listener": RPC_PROCESS_IN_LISTENER,
        "listener_methods": RPC_LISTENER_METHODS,
        # Transport selection (default "valkey"). Forwarded from the local
        # config for the transport factory.
        "transport": RPC_TRANSPORT,
        # Native xtdata can be explicitly disabled.
        "native_xtdata_enabled": (RPC_TRANSPORT not in _LOCAL_IPC_TRANSPORTS
                                  and RPC_NATIVE_XTDATA_ENABLED is not False),
    }
    if RPC_TRANSPORT == "serial":
        rpc_block["serial"] = dict(RPC_SERIAL_CONFIG)
    elif RPC_TRANSPORT == "pipe":
        rpc_block["pipe"] = dict(RPC_PIPE_CONFIG)
    elif RPC_TRANSPORT == "copydata":
        rpc_block["copydata"] = dict(RPC_COPYDATA_CONFIG)
    elif RPC_TRANSPORT == "shm":
        rpc_block["shm"] = dict(RPC_SHM_CONFIG)
    # 只转发显式配置的等待时间，避免把 None 传给处理器的 float()（#396）。
    if RPC_ORDER_SETTLE_TIMEOUT_SECONDS is not None:
        rpc_block["order_settle_timeout_seconds"] = float(RPC_ORDER_SETTLE_TIMEOUT_SECONDS)
    # 只转发显式配置的 background_threads，保留适配器对缺省值的判断（#104）。
    if RPC_BACKGROUND_THREADS_EXPLICIT:
        rpc_block["background_threads"] = RPC_BACKGROUND_THREADS
    configure(
        mode="bigqmt",
        account_id=account_id,
        account_type=ACCOUNT_TYPE,
        position_sync_type="valkey" if RPC_TRANSPORT in ("valkey", "", "default") else "",
        enable_rpc=True,
        schedule_adjust=SCHEDULE_ADJUST_ENABLED or RPC_TRANSPORT in _LOCAL_IPC_TRANSPORTS,
        schedule_adjust_interval=SCHEDULE_ADJUST_INTERVAL,
        adjust_log_enabled=ADJUST_LOG_ENABLED,
        adjust_log_interval_seconds=ADJUST_LOG_INTERVAL_SECONDS,
        valkey=_vk_block(),
        rpc=rpc_block,
        sim_enabled=bool(SIM_ENABLED or (SIM_CONFIG or {}).get("enabled")),
        sim=dict(SIM_CONFIG or {}, enabled=bool(SIM_ENABLED or (SIM_CONFIG or {}).get("enabled"))),
        quote_push=QUOTE_PUSH_CONFIG,
        full_tick_cache={
            "enabled": FULL_TICK_CACHE_ENABLED,
            "account_id": account_id,
            "demand_ttl_seconds": FULL_TICK_DEMAND_TTL_SECONDS,
            "cache_ttl_seconds": FULL_TICK_CACHE_TTL_SECONDS,
            "refresh_interval_seconds": FULL_TICK_REFRESH_INTERVAL_SECONDS,
            "market_refresh_interval_seconds": FULL_TICK_MARKET_REFRESH_INTERVAL_SECONDS,
            "refresh_max_wall_seconds": FULL_TICK_REFRESH_MAX_WALL_SECONDS,
            "max_requests": FULL_TICK_MAX_REQUESTS,
        },
        download_jobs={
            "enabled": DOWNLOAD_JOBS_ENABLED,
            "account_id": account_id,
            "chunk_size": DOWNLOAD_JOB_CHUNK_SIZE,
            "max_wall_seconds": DOWNLOAD_JOB_MAX_WALL_SECONDS,
            "job_ttl_seconds": DOWNLOAD_JOB_TTL_SECONDS,
        },
        exec_events={
            "enabled": EXEC_EVENTS_ENABLED,
            "account_id": account_id,
            "debug_raw_fields": EXEC_EVENTS_DEBUG_RAW_FIELDS,
            "hold_presysid_order_seconds": EXEC_EVENTS_HOLD_PRESYSID_SECONDS,
        },
    )


def configure_runtime_account(account_id):
    _apply_config(account_id)


def configure_runtime_vk(vk_config):
    _update_runtime_globals(vk_config)
    _apply_config(ACCOUNT_ID)


def bind_runtime_api(passorder_func=None, cancel_func=None, get_trade_detail_data_func=None, extra_funcs=None):
    bind_qmt_api(
        passorder_func=passorder_func,
        cancel_func=cancel_func,
        get_trade_detail_data_func=get_trade_detail_data_func,
        extra_funcs=extra_funcs,
    )


_apply_config(ACCOUNT_ID)
