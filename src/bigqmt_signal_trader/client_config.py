"""External client configuration, environment resolution, and quote-channel setup.

Extracted from ``xtquant_compat`` so client configuration precedence and
diagnostics live in a single cohesive module with clear dependency injection.
"""

import importlib
import os
import uuid

from .adapters.vk_common import local_vk_config


CLIENT_CONFIG_MODULE_ENV = "BIGQMT_CLIENT_CONFIG_MODULE"
DEFAULT_CLIENT_CONFIG_MODULES = (
    "bigqmt_signal_trader_client_config",
    "bigqmt_signal_trader_qmt_config",
)


def env_int(name, default):
    value = os.environ.get(name)
    if value in (None, ""):
        return default
    return int(value)


def env_float(name, default):
    value = os.environ.get(name)
    if value in (None, ""):
        return default
    return float(value)


def first_set(*values):
    """第一个不为 None 的值；全为 None 时返回 None。"""
    for value in values:
        if value is not None:
            return value
    return None


class ClientSetting:
    """单个客户端功能项的取值顺序：显式 ``vk_config`` 优先，其次本地
    .env、配置模块的 section，最后是环境变量 / 内置默认值——与构造函数对
    host/port/password 已经承诺的顺序一致（#289）。
    """

    def __init__(self, explicit, section, local_env):
        self.explicit = dict(explicit or {})
        self.section = dict(section or {})
        self.local_env = local_env

    def get(self, flat_key, section_key):
        return first_set(
            self.explicit.get(flat_key),
            self.local_env.get("BIGQMT_" + flat_key.upper()),
            self.section.get(section_key),
            self.section.get(flat_key),
        )


def import_optional_module(module_name):
    try:
        return importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name == module_name:
            return None
        raise


def client_local_env(module_globals=None):
    """Read local `.env` only when running outside the QMT single-file loader."""
    scope = globals() if module_globals is None else module_globals
    if "__bigqmt_load_local_module" in scope or "__bigqmt_load_local_module" in globals():
        return {}
    from .local_env import read_local_env

    return read_local_env()


def load_client_config(module_name=None):
    """加载本地私有客户端配置，不依赖环境变量。"""
    candidates = []
    selected = module_name or os.environ.get(CLIENT_CONFIG_MODULE_ENV)
    if selected:
        candidates.append(str(selected))
    candidates.extend(name for name in DEFAULT_CLIENT_CONFIG_MODULES if name not in candidates)

    for candidate in candidates:
        module = import_optional_module(candidate)
        if module is None:
            continue
        vk_config = local_vk_config(module)
        account_id = getattr(module, "BIGQMT_ACCOUNT_ID", None) or vk_config.get("account_id")
        timeout_seconds = first_set(
            getattr(module, "BIGQMT_RPC_TIMEOUT_SECONDS", None),
            vk_config.get("rpc_timeout_seconds"),
        )
        download_wait_seconds = first_set(
            getattr(module, "BIGQMT_DOWNLOAD_WAIT_SECONDS", None),
            vk_config.get("download_wait_seconds"),
        )
        download_poll_interval_seconds = first_set(
            getattr(module, "BIGQMT_DOWNLOAD_POLL_INTERVAL_SECONDS", None),
            vk_config.get("download_poll_interval_seconds"),
        )
        full_tick_cache_config = dict(getattr(module, "BIGQMT_FULL_TICK_CACHE_CONFIG", {}) or {})
        for key in (
            "full_tick_cache_enabled",
            "full_tick_demand_ttl_seconds",
            "full_tick_cache_ttl_seconds",
            "full_tick_wait_seconds",
            "full_tick_poll_interval_seconds",
        ):
            if key in vk_config:
                full_tick_cache_config[key] = vk_config[key]
        local_cache_config = dict(getattr(module, "BIGQMT_LOCAL_CACHE_CONFIG", {}) or {})
        for key in ("local_cache_enabled", "local_cache_dir", "local_cache_fallback_rpc", "local_cache_format"):
            if key in vk_config:
                local_cache_config[key.replace("local_cache_", "")] = vk_config[key]
        formula_server_config = dict(getattr(module, "BIGQMT_FORMULA_SERVER_CONFIG", {}) or {})
        formula_server_config.update(dict(vk_config.get("formula_server") or {}))
        return {
            "module": candidate,
            "account_id": account_id,
            "vk_config": vk_config,
            "timeout_seconds": timeout_seconds,
            "download_wait_seconds": download_wait_seconds,
            "download_poll_interval_seconds": download_poll_interval_seconds,
            "full_tick_cache_config": full_tick_cache_config,
            "local_cache_config": local_cache_config,
            "formula_server_config": formula_server_config,
            "quote_client_id": getattr(module, "BIGQMT_QUOTE_CLIENT_ID", None),
        }
    return {}


def quote_client_id(*, env_loader=client_local_env, config_loader=load_client_config):
    """全推订阅用的进程级稳定客户端 id。"""
    local_env = env_loader()
    client_config = config_loader(local_env.get(CLIENT_CONFIG_MODULE_ENV))
    configured = (
        local_env.get("BIGQMT_QUOTE_CLIENT_ID")
        or client_config.get("quote_client_id")
        or os.environ.get("BIGQMT_QUOTE_CLIENT_ID")
    )
    if configured:
        return str(configured)
    cache_path = os.path.join(os.path.expanduser("~"), ".cache", "bigqmt", "quote_client_id")
    try:
        with open(cache_path, "r") as handle:
            existing = handle.read().strip()
            if existing:
                return existing
    except OSError:
        pass
    new_id = uuid.uuid4().hex
    try:
        os.makedirs(os.path.dirname(cache_path), exist_ok=True)
        with open(cache_path, "w") as handle:
            handle.write(new_id)
    except OSError:
        pass
    return new_id


def build_quote_push_channel(client):
    """配置了 VK 时构造 VK 推送订阅者。"""
    from .quote_push_channel import VkQuotePushChannel

    transport_name = str(getattr(client, "transport_name", "valkey") or "valkey").lower()
    if transport_name == "shm":
        raise RuntimeError("SHM does not support quote push; use get_full_tick polling")
    if (
        transport_name not in ("valkey", "", "default")
        and not getattr(client, "_vk_explicit", True)
    ):
        raise RuntimeError(
            "transport=%s 没有全推推送通道（服务端 0.3.58 起也不再发）："
            "请改用 get_full_tick 轮询；或在客户端配置里显式给出 VK 块，"
            "全推才会走 VK pub/sub。" % transport_name
        )
    return VkQuotePushChannel(client._vk(), account_id=client.account_id)


def missing_account_id_message(*, config_loader=load_client_config):
    """说明查了哪些地方、该怎么做，而不只是说缺东西（#90）。"""
    searched = list(DEFAULT_CLIENT_CONFIG_MODULES)
    selected = os.environ.get(CLIENT_CONFIG_MODULE_ENV)
    if selected and selected not in searched:
        searched.insert(0, selected)
    found = None
    try:
        config = config_loader()
        found = (config or {}).get("module")
    except Exception:
        pass

    detail = (
        ("imported %s, but it defines no BIGQMT_ACCOUNT_ID" % found)
        if found
        else ("none of these modules could be imported: %s" % ", ".join(searched))
    )
    lines = [
        "Big QMT account_id is required -- %s." % detail,
        "Fix it in any one of these ways:",
        "  1. put bigqmt_signal_trader_client_config.py somewhere on sys.path"
        " (the current working directory counts), with BIGQMT_ACCOUNT_ID set;",
        "  2. set BIGQMT_ACCOUNT_ID in the current directory's .env or in the environment;",
        "  3. call bigqmt_signal_trader.xtquant_compat.configure(account_id=...)"
        " before use;",
        "  or run `bigqmt-init`, which writes both config files for you.",
        "configure() also runs at import time, so a config put in place after"
        " importing this module needs configure() called again.",
    ]
    return "\n".join(lines)
