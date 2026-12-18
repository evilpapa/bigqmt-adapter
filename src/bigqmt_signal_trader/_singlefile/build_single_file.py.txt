# -*- coding: utf-8 -*-
"""生成 BIGQMT_VK_DRYRUN_ALL_IN_ONE.py。

将策略入口依赖的项目模块以 Base64 内嵌，供策略从内存加载。
"""
import base64
import os
import runpy
from datetime import datetime

# 源码仓库在 scripts/ 提供构建器，安装包在 bigqmt_signal_trader/_singlefile/
# 附带发行版构建器，供 bigqmt-init 生成单文件策略。
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_PATH = os.environ.get(
    "BIGQMT_BUILD_OUT", os.path.join(ROOT, "src", "BIGQMT_VK_DRYRUN_ALL_IN_ONE.py"))


def resolve_source_dirs(root=ROOT):
    """查找策略源码根目录和包目录，优先使用仓库的 src/，其次使用安装包。"""
    repo_src = os.path.join(root, "src")
    if os.path.isdir(os.path.join(repo_src, "bigqmt_signal_trader")):
        return repo_src, os.path.join(repo_src, "bigqmt_signal_trader")
    try:
        import bigqmt_signal_trader as _pkg
        package_dir = os.path.dirname(os.path.abspath(_pkg.__file__))
    except Exception:
        package_dir = ""
    top_dir = os.path.dirname(package_dir) if package_dir else ""
    if (top_dir
            and os.path.isfile(os.path.join(top_dir, "bigqmt_signal_trader_strategy.py"))
            and os.path.isfile(os.path.join(top_dir, "bigqmt_signal_trader_vk_rpc_runtime.py"))):
        return top_dir, package_dir
    raise SystemExit(
        "找不到 bigqmt_signal_trader 源码。请使用带 src/ 的源码仓库，"
        "或安装包含顶层策略模块的 bigqmt-adapter。")


# 配置向导只在部署时运行，包含 QMT 策略不需要的 subprocess 和 getpass 依赖。
EXCLUDED_MODULES = ("init_config.py",)

SUPPORTED_TRANSPORTS = ("pipe", "serial", "copydata", "shm", "valkey")
DEFAULT_TRANSPORT = "pipe"
DEFAULT_QMT_SERIAL_PORT = "COM10"
DEFAULT_SERIAL_BAUDRATE = 921600
DEFAULT_PIPE_NAME = "qmt_bridge"
DEFAULT_COPYDATA_WINDOW = "qmt_bridge"
DEFAULT_SHM_NAMESPACE = "qmt_shm"
SUPPORTED_SIM_MATCH_MODES = ("limit_or_market", "instant", "pending")
DEFAULT_SIM_INITIAL_CASH = 1000000.0
DEFAULT_SIM_MATCH_MODE = "limit_or_market"
DEFAULT_SIM_COMMISSION_RATE = 0.00025
DEFAULT_SIM_MIN_COMMISSION = 5.0
DEFAULT_SIM_STAMP_TAX_RATE = 0.0005
DEFAULT_SIM_SLIPPAGE_BPS = 0.0


def _parse_bool_flag(values, key, default=False):
    raw = (values.get(key) or "").strip().lower()
    if not raw:
        return bool(default)
    return raw in ("1", "true", "yes", "y", "on")


def _parse_non_negative_float(values, key, default):
    raw = (values.get(key) or "").strip()
    if not raw:
        return float(default)
    try:
        parsed = float(raw)
    except ValueError as exc:
        raise SystemExit("%s 需要数字，当前为 %r" % (key, raw)) from exc
    if parsed < 0:
        raise SystemExit("%s 不能为负数，当前为 %r" % (key, raw))
    return parsed


def resolve_sim_config(values):
    """从 .env 读取单文件策略的仿真环境配置，默认关闭。"""
    sim_enabled = _parse_bool_flag(values, "BIGQMT_SIM_ENABLED", False)
    match_mode = (values.get("BIGQMT_SIM_MATCH_MODE") or "").strip().lower() or DEFAULT_SIM_MATCH_MODE
    if match_mode not in SUPPORTED_SIM_MATCH_MODES:
        raise SystemExit(
            "不支持的 BIGQMT_SIM_MATCH_MODE=%r，可选值：%s"
            % (match_mode, " / ".join(SUPPORTED_SIM_MATCH_MODES))
        )
    sim_cfg = {
        "initial_cash": _parse_non_negative_float(
            values, "BIGQMT_SIM_INITIAL_CASH", DEFAULT_SIM_INITIAL_CASH
        ),
        "match_mode": match_mode,
        "t_plus_one": _parse_bool_flag(values, "BIGQMT_SIM_T_PLUS_ONE", False),
        "init_from_qmt": _parse_bool_flag(values, "BIGQMT_SIM_INIT_FROM_QMT", False),
        "commission_rate": _parse_non_negative_float(
            values, "BIGQMT_SIM_COMMISSION_RATE", DEFAULT_SIM_COMMISSION_RATE
        ),
        "min_commission": _parse_non_negative_float(
            values, "BIGQMT_SIM_MIN_COMMISSION", DEFAULT_SIM_MIN_COMMISSION
        ),
        "stamp_tax_rate": _parse_non_negative_float(
            values, "BIGQMT_SIM_STAMP_TAX_RATE", DEFAULT_SIM_STAMP_TAX_RATE
        ),
        "slippage_bps": _parse_non_negative_float(
            values, "BIGQMT_SIM_SLIPPAGE_BPS", DEFAULT_SIM_SLIPPAGE_BPS
        ),
    }
    return sim_enabled, sim_cfg


def _parse_positive_int(values, key, default=None):
    raw = (values.get(key) or "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError as exc:
        raise SystemExit("%s 需要整数，当前为 %r" % (key, raw)) from exc
    if parsed <= 0:
        raise SystemExit("%s 需要正整数，当前为 %r" % (key, raw))
    return parsed


def _parse_non_negative_int(values, key, default=None):
    raw = (values.get(key) or "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError as exc:
        raise SystemExit("%s 需要整数，当前为 %r" % (key, raw)) from exc
    if parsed < 0:
        raise SystemExit("%s 不能为负数，当前为 %r" % (key, raw))
    return parsed


def _format_inline_dict(mapping):
    items = ['"%s": %s' % (key, ascii(value)) for key, value in mapping.items()]
    return "{%s}" % ", ".join(items)


def resolve_transport_config(values):
    """从 .env 读取单文件策略的 transport 及对应端点配置，未配置时默认 pipe。"""
    transport = (values.get("BIGQMT_ADAPTER") or "").strip().lower() or DEFAULT_TRANSPORT
    if transport not in SUPPORTED_TRANSPORTS:
        raise SystemExit(
            "不支持的 BIGQMT_ADAPTER=%r，可选值：%s"
            % (transport, " / ".join(SUPPORTED_TRANSPORTS))
        )

    endpoints = {
        "pipe": {"name": DEFAULT_PIPE_NAME},
        "serial": {"port": DEFAULT_QMT_SERIAL_PORT, "baudrate": DEFAULT_SERIAL_BAUDRATE},
        "copydata": {"window_name": DEFAULT_COPYDATA_WINDOW},
        "shm": {"namespace": DEFAULT_SHM_NAMESPACE},
    }

    if transport == "pipe":
        endpoints["pipe"]["name"] = (values.get("BIGQMT_PIPE_NAME") or "").strip() or DEFAULT_PIPE_NAME
        max_frame = _parse_positive_int(values, "BIGQMT_SERIAL_MAX_FRAME_BYTES")
        if max_frame is not None:
            endpoints["pipe"]["max_frame_bytes"] = max_frame
    elif transport == "serial":
        endpoints["serial"]["port"] = (
            (values.get("BIGQMT_QMT_SERIAL_PORT") or "").strip() or DEFAULT_QMT_SERIAL_PORT
        )
        endpoints["serial"]["baudrate"] = _parse_positive_int(
            values, "BIGQMT_SERIAL_BAUDRATE", DEFAULT_SERIAL_BAUDRATE
        )
        max_frame = _parse_positive_int(values, "BIGQMT_SERIAL_MAX_FRAME_BYTES")
        if max_frame is not None:
            endpoints["serial"]["max_frame_bytes"] = max_frame
    elif transport == "copydata":
        endpoints["copydata"]["window_name"] = (
            (values.get("BIGQMT_COPYDATA_WINDOW") or "").strip() or DEFAULT_COPYDATA_WINDOW
        )
        max_frame = _parse_positive_int(values, "BIGQMT_SERIAL_MAX_FRAME_BYTES")
        if max_frame is not None:
            endpoints["copydata"]["max_frame_bytes"] = max_frame
    elif transport == "shm":
        endpoints["shm"]["namespace"] = (
            (values.get("BIGQMT_SHM_NAMESPACE") or "").strip() or DEFAULT_SHM_NAMESPACE
        )
        max_req = _parse_positive_int(values, "BIGQMT_SHM_MAX_REQUEST_BYTES")
        max_resp = _parse_positive_int(values, "BIGQMT_SHM_MAX_RESPONSE_BYTES")
        min_free_virtual = _parse_non_negative_int(values, "BIGQMT_SHM_MIN_FREE_VIRTUAL_MB")
        qmt_max_mem = _parse_non_negative_int(values, "BIGQMT_SHM_QMT_MAX_MEMORY_MB")
        if max_req is not None:
            endpoints["shm"]["max_request_bytes"] = max_req
        if max_resp is not None:
            endpoints["shm"]["max_response_bytes"] = max_resp
        if min_free_virtual is not None:
            endpoints["shm"]["min_free_virtual_mb"] = min_free_virtual
        if qmt_max_mem is not None:
            endpoints["shm"]["max_memory_mb"] = qmt_max_mem

    return transport, endpoints


def render_transport_block(transport, endpoints):
    """生成 BIGQMT_CONFIG 的传输配置片段（选中模式生效，其余模式以注释保留）。"""
    sections = (
        (
            "pipe",
            "Windows 本机命名管道，搭配独立 bigqmt-pipe-bridge（仅模拟或获准）：",
            [
                '"transport": "pipe",',
                '"pipe": %s,' % _format_inline_dict(endpoints["pipe"]),
            ],
        ),
        (
            "serial",
            "虚拟串口，搭配独立 bigqmt-serial-bridge：",
            [
                '"transport": "serial",',
                '"serial": %s,' % _format_inline_dict(endpoints["serial"]),
            ],
        ),
        (
            "copydata",
            "Windows 窗口消息（WM_COPYDATA），搭配独立 bigqmt-copydata-bridge（仅模拟或获准）：",
            [
                '"transport": "copydata",',
                '"copydata": %s,' % _format_inline_dict(endpoints["copydata"]),
            ],
        ),
        (
            "shm",
            "Windows 同一登录会话内的本机 IPC（启用前确认部署环境许可）：",
            [
                '"transport": "shm",',
                '"shm": %s,' % _format_inline_dict(endpoints["shm"]),
            ],
        ),
        (
            "valkey",
            "直连 VK（仅模拟或获准，凭据请在部署副本中填写）：",
            [
                '"transport": "valkey",',
                '"host": "127.0.0.1",',
                '"port": 6379,',
                '"db": 5,',
                '"username": "",',
                '"password": "",',
            ],
        ),
    )

    ordered = [s for s in sections if s[0] == transport] + [s for s in sections if s[0] != transport]
    lines = []
    for name, comment, entries in ordered:
        lines.append("    # %s" % comment)
        prefix = "    " if name == transport else "    # "
        for entry in entries:
            lines.append("%s%s" % (prefix, entry))
    return "\n".join(lines).encode("ascii", "backslashreplace").decode("ascii")


def _assert_unused(pkg_dir, excluded):
    """构建时检查待排除的模块是否仍被引用，避免生成无法加载的策略。"""
    stems = [name[:-3] for name in excluded]
    for dirpath, _dirnames, filenames in os.walk(pkg_dir):
        for fn in sorted(filenames):
            if not fn.endswith(".py") or fn in excluded:
                continue
            with open(os.path.join(dirpath, fn), "rb") as f:
                text = f.read().decode("utf-8", "replace")
            for stem in stems:
                if ("import %s" % stem) in text or ("from .%s" % stem) in text:
                    raise SystemExit(
                        "不能排除 %s.py，%s 仍引用该模块" % (stem, fn))


def collect_package(pkg_dir, root, excluded=EXCLUDED_MODULES):
    _assert_unused(pkg_dir, excluded)
    sources = {}
    for dirpath, _dirnames, filenames in os.walk(pkg_dir):
        for fn in sorted(filenames):
            if not fn.endswith(".py") or fn in excluded:
                continue
            full = os.path.join(dirpath, fn)
            rel = os.path.relpath(full, root).replace("\\", "/")
            with open(full, "rb") as f:
                sources[rel] = f.read()
    return sources


def embed_block(sources, extra):
    lines = ["_EMBEDDED_SOURCES = {"]
    all_items = sorted(sources.items())
    all_items += sorted(extra.items())
    for rel, data in all_items:
        b64 = base64.b64encode(data).decode("ascii")
        chunks = [b64[i:i + 100] for i in range(0, len(b64), 100)]
        chunk_lines ="\n".join('    "%s"' % c for c in chunks)
        line = '"%s": (\n%s\n), ' % (rel, chunk_lines)
        lines.append(line)
    lines.append('''"bigqmt_signal_trader_qmt_config.py": _base64.b64encode(
    (
            (
                "# coding: utf-8\\n"
                "BIGQMT_ACCOUNT_ID = %r\\n"
                "BIGQMT_ACCOUNT_TYPE = %r\\n"
                "BIGQMT_CONFIG = %r\\n"
            ) % (BIGQMT_ACCOUNT_ID, BIGQMT_ACCOUNT_TYPE, BIGQMT_CONFIG)
    ).encode("utf-8")
).decode("ascii")}
''')
    return "".join(lines)


def main():
    top_dir, package_dir = resolve_source_dirs()
    local_env = runpy.run_path(os.path.join(package_dir, "local_env.py"))
    values = local_env["read_local_env"]()
    allow_order_methods = local_env["rpc_order_methods_enabled"](values)
    sim_enabled, sim_config = resolve_sim_config(values)
    transport, endpoints = resolve_transport_config(values)
    transport_block = render_transport_block(transport, endpoints)
    sources = collect_package(package_dir, top_dir)
    extra = {}
    for name in ("bigqmt_signal_trader_strategy.py",
                 "bigqmt_signal_trader_vk_rpc_runtime.py"):
        full = os.path.join(top_dir, name)
        with open(full, "rb") as f:
            extra[name] = f.read()

    embedded = embed_block(sources, extra)

    # 模板中的中文字符串以 Unicode 转义写入，兼容 QMT 的 GBK 文件头。
    template = TEMPLATE.encode("ascii", "backslashreplace").decode("ascii")
    generated_at = datetime.now().astimezone().isoformat(sep=" ", timespec="seconds")
    template = template.replace("__GENERATED_AT__", generated_at, 1)
    template = template.replace("__TRANSPORT_CONFIG_BLOCK__", transport_block, 1)
    template = template.replace("__RPC_ALLOW_ORDER_METHODS__", repr(allow_order_methods), 1)
    template = template.replace("__SIM_ENABLED__", repr(sim_enabled), 1)
    template = template.replace("__SIM_CONFIG__", _format_inline_dict(sim_config), 1)
    template = template.replace("__EMBEDDED_SOURCES_BLOCK__", embedded)

    total = sum(len(v) for v in sources.values()) + sum(len(v) for v in extra.values())
    with open(OUT_PATH, "w", encoding="utf-8", newline="\n") as f:
        f.write(template)
    print("已生成 %s" % OUT_PATH)
    print("传输模式：%s" % transport)
    print(
        "仿真模式：%s（initial_cash=%s, match_mode=%s, t_plus_one=%s, init_from_qmt=%s）"
        % (
            "开启" if sim_enabled else "关闭",
            sim_config["initial_cash"],
            sim_config["match_mode"],
            sim_config["t_plus_one"],
            sim_config["init_from_qmt"],
        )
    )
    print("已嵌入 %d 个包内模块和 %d 个顶层模块" % (len(sources), len(extra)))
    print("内嵌源码共 %d 字节" % total)


TEMPLATE = '''#coding:gbk
# Generated at: __GENERATED_AT__
"""大 QMT 单文件桥接策略。

项目模块内嵌并从内存加载。部署前设置 BIGQMT_ACCOUNT_ID 环境变量，
再按部署环境修改下方的 BIGQMT_CONFIG。
"""
import base64 as _base64
import builtins as _builtins
import importlib as _importlib
import os
import sys
import types
import warnings

if sys.version_info[:2] != (3, 12):
    raise RuntimeError("bigqmt-adapter 需要 Python 3.12 系列版本（3.12.x）。")

# =========================== 配置区 ===========================
BIGQMT_ACCOUNT_ID = os.environ.get("BIGQMT_ACCOUNT_ID", "").strip()
if not BIGQMT_ACCOUNT_ID:
    warnings.warn("BIGQMT_ACCOUNT_ID 未设置或为空，当前未配置账户。", RuntimeWarning)

BIGQMT_ACCOUNT_TYPE = "STOCK"

BIGQMT_CONFIG = {
__TRANSPORT_CONFIG_BLOCK__
    "rpc_allow_order_methods": __RPC_ALLOW_ORDER_METHODS__,
    "sim_enabled": __SIM_ENABLED__,
    "sim": __SIM_CONFIG__,
    # 请求通过 QMT 的 run_time("adjust", ...) 回调在主策略线程中排队。
    # get_trade_detail_data 在其他线程中返回 EMPTY，因此
    # 订单/查询方法不得移至后台线程。
    "rpc_process_in_listener": True,
    "rpc_listener_methods": ("*",),
    "rpc_background_threads": False,
    "schedule_adjust": True,
    "schedule_adjust_interval": "100nMilliSecond",
    "adjust_log_enabled": False,
    "adjust_log_interval_seconds": 10.0,
    "full_tick_cache_enabled": False,
    "full_tick_demand_ttl_seconds": 10,
    "full_tick_cache_ttl_seconds": 10,
    "full_tick_refresh_interval_seconds": 0.5,
    "full_tick_market_refresh_interval_seconds": 3,
    "full_tick_refresh_max_wall_seconds": 0.3,
    "full_tick_max_requests": 8,
    "download_jobs_enabled": False,
    "download_job_chunk_size": 10,
    "download_job_max_wall_seconds": 0.5,
    "download_job_ttl_seconds": 3600,
    "exec_events_enabled": True,
    "exec_events_debug_raw_fields": False,
}
# ===================================================================


# ========================= 内嵌源码 ========================
__EMBEDDED_SOURCES_BLOCK__
# bigqmt_signal_trader_qmt_config 从上述配置区生成。
# ===================================================================


_LOCAL_ROOTS = (
    "bigqmt_signal_trader",
    "bigqmt_signal_trader_strategy",
    "bigqmt_signal_trader_vk_rpc_runtime",
    "bigqmt_signal_trader_qmt_config",
)
_ORIGINAL_IMPORT = _builtins.__import__
_ORIGINAL_IMPORT_MODULE = _importlib.import_module
_ORIGINAL_RELOAD = _importlib.reload

# QMT 通过 exec 执行策略，此时可能不存在 __file__；安全地回退处理。
_STRATEGY_FILE_DIR = os.path.dirname(os.path.abspath(globals().get("__file__", os.getcwd())))


def _is_local_module(name):
    return any(name == root or name.startswith(root + ".") for root in _LOCAL_ROOTS)


def _resolve_name(name, module_globals, level):
    if not level:
        return name
    package = (module_globals or {}).get("__package__") or (module_globals or {}).get("__name__", "")
    if not package:
        raise ImportError("相对导入缺少所属包")
    for unused in range(level - 1):
        if "." not in package:
            raise ImportError("相对导入超出顶层包")
        package = package.rsplit(".", 1)[0]
    return package + ("." + name if name else "")


def _find_local_source(name):
    relative = name.replace(".", "/")
    package_init = relative + "/__init__.py"
    if package_init in _EMBEDDED_SOURCES:
        return package_init, True
    module_file = relative + ".py"
    if module_file in _EMBEDDED_SOURCES:
        return module_file, False
    raise ModuleNotFoundError("找不到内嵌模块：%s" % name, name=name)


def _set_parent_attribute(name, module):
    if "." not in name:
        return
    parent_name, child_name = name.rsplit(".", 1)
    parent = _load_local_module(parent_name)
    setattr(parent, child_name, module)


def _load_local_module(name):
    existing = sys.modules.get(name)
    if existing is not None:
        return existing
    source_path, is_package = _find_local_source(name)
    if "." in name:
        _load_local_module(name.rsplit(".", 1)[0])
    module = types.ModuleType(name)
    # 将 __file__ 指向策略文件所在目录，使适配器可以向上查找目录
    # （例如 market_bigqmt 定位原生 xtdata SDK），即使该文件位于
    # QMT 的 Python 目录中也能正常工作。
    module.__file__ = os.path.join(_STRATEGY_FILE_DIR, source_path.replace("/", os.sep))
    module.__package__ = name if is_package else name.rpartition(".")[0]
    if is_package:
        module.__path__ = [os.path.dirname(module.__file__)]
    module_builtins = dict(_builtins.__dict__)
    module_builtins["__import__"] = _local_import
    module.__dict__["__builtins__"] = module_builtins
    module.__dict__["__bigqmt_load_local_module"] = _load_local_module
    sys.modules[name] = module
    # QMT native allowlist rejects the root package eager exports.
    if name == "bigqmt_signal_trader":
        return module
    try:
        source = _base64.b64decode(_EMBEDDED_SOURCES[source_path])
        exec(compile(source, source_path, "exec"), module.__dict__)
    except Exception:
        sys.modules.pop(name, None)
        raise
    _set_parent_attribute(name, module)
    return module


def _local_import(name, module_globals=None, module_locals=None, fromlist=(), level=0):
    absolute_name = _resolve_name(name, module_globals, level)
    if not _is_local_module(absolute_name):
        return _ORIGINAL_IMPORT(name, module_globals, module_locals, fromlist, level)
    module = _load_local_module(absolute_name)
    for child in fromlist or ():
        if child != "*":
            try:
                _load_local_module(absolute_name + "." + child)
            except ModuleNotFoundError:
                pass
    if fromlist:
        return module
    return _load_local_module(absolute_name.split(".", 1)[0])


def _local_import_module(name, package=None):
    if _is_local_module(name):
        return _load_local_module(name)
    return _ORIGINAL_IMPORT_MODULE(name, package)


def _local_reload(module):
    if _is_local_module(getattr(module, "__name__", "")):
        return _load_local_module(module.__name__)
    return _ORIGINAL_RELOAD(module)


def _clear_local_modules():
    for name in list(sys.modules):
        if _is_local_module(name):
            sys.modules.pop(name, None)


def _stop_previous_rpc_service():
    previous = sys.modules.get("bigqmt_signal_trader_strategy")
    reset = getattr(previous, "reset_app", None)
    if not callable(reset):
        return
    try:
        reset()
        print("[bigqmt_shell] 已停止之前的 RPC 服务")
    except Exception as exc:
        print("[bigqmt_shell] 停止之前的 RPC 服务失败：%s" % exc)


_stop_previous_rpc_service()
_clear_local_modules()
_importlib.import_module = _local_import_module
_importlib.reload = _local_reload
print("[bigqmt_shell] 单文件策略已嵌入 %d 个源码模块" % len(_EMBEDDED_SOURCES))


def _fallback_account_id():
    for name in ("BIGQMT_ACCOUNT_ID", "account", "account_id", "accountID"):
        value = globals().get(name)
        if value:
            return str(value)
    return ""


try:
    _local_import("bigqmt_signal_trader.adapters.vk_common", globals(), fromlist=("*",))
    _local_import("bigqmt_signal_trader.vk_rpc", globals(), fromlist=("*",))
    _strategy = _local_import("bigqmt_signal_trader_strategy", globals(), fromlist=("*",))
    _strategy.reset_app()
except Exception as bridge_preload_error:
    print("[bigqmt_shell] 桥接预加载失败：%s" % bridge_preload_error)

_runtime = _local_import("bigqmt_signal_trader_vk_rpc_runtime", globals(), fromlist=("*",))


def _load_local_config():
    return _local_import("bigqmt_signal_trader_qmt_config", globals(), fromlist=("*",))


try:
    _config = _load_local_config()
    BIGQMT_CONFIG = _runtime.local_vk_config(_config)
    print("[bigqmt_shell] 本地 RPC 配置已加载 keys=%s" % sorted((BIGQMT_CONFIG or {}).keys()))
    _runtime.configure_runtime_vk(BIGQMT_CONFIG)
except Exception as vk_config_error:
    print("[bigqmt_shell] 本地 RPC 配置加载失败：%s" % vk_config_error)

try:
    _config = _load_local_config()
    BIGQMT_ACCOUNT_ID = getattr(_config, "BIGQMT_ACCOUNT_ID", "")
    print("[bigqmt_shell] 本地账户配置已加载=%s" % bool(BIGQMT_ACCOUNT_ID))
    _runtime.configure_runtime_account(BIGQMT_ACCOUNT_ID)
except Exception as account_config_error:
    print("[bigqmt_shell] 本地账户配置加载失败：%s" % account_config_error)
    account_id = _fallback_account_id()
    if account_id:
        _runtime.configure_runtime_account(account_id)

try:
    # Same capture every mounted entry uses (#202): the strategy module owns
    # the name list (_QMT_INJECTED_GLOBAL_FUNCS). The hand-copied tuple that
    # used to live here had been stale since 0.2.12 -- it stopped at
    # get_hkt_exchange_rate, so every single-file build silently shipped
    # without the download globals (download_history_data /
    # download_history_data2 / down_history_data), query_credit_account and
    # the formula family.
    qmt_extra = _strategy.capture_qmt_injected_funcs(globals())
    _runtime.bind_runtime_api(
        passorder_func=globals().get("passorder"),
        cancel_func=globals().get("cancel"),
        get_trade_detail_data_func=globals().get("get_trade_detail_data"),
        extra_funcs=qmt_extra or None,
    )
except NameError:
    pass


init = _runtime.init
handlebar = _runtime.handlebar
stop = _runtime.stop
adjust = _runtime.adjust
order_callback = _runtime.order_callback
deal_callback = _runtime.deal_callback
# 信用账户计数器查询回调。QMT 只会回调到其挂载的文件所在的命名空间，因此
# 单文件入口也必须重新导出该回调，否则 query_credit_account 将无法响应（#202）。
credit_account_callback = _runtime.credit_account_callback
'''


if __name__ == "__main__":
    main()
