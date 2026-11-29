# Architecture Overview

`xtquant-big-convert` bridges external Python clients (using a MiniQMT-compatible `xtquant` interface) to Big QMT's embedded Python strategy runtime over pluggable transports (VK/Valkey, ZMQ, MySQL, Serial, Named Pipe, Shared Memory, WM_COPYDATA).

## Layered Dependency DAG

All modules inside `src/bigqmt_signal_trader/` and `src/xtquant/` form a strict directed acyclic graph (0 circular imports, enforced by [`tests/test_architecture.py`](../tests/test_architecture.py)):

```mermaid
flowchart TD
    L3C["Client Compat Layer<br/>xtquant/*, xtquant_compat.py, compat/*, client_config.py"]
    L3S["QMT Strategy Entry & Runtime<br/>bigqmt_signal_trader_strategy.py, bigqmt_signal_trader_vk_rpc_runtime.py"]
    L2["RPC Service & Dispatch<br/>rpc_service.py, vk_rpc.py, quote_subscription_manager.py, multi_account.py"]
    L1A["QMT Adapters<br/>adapters/market_bigqmt.py, _market_frames.py, _financial_fields.py, order_bigqmt.py, position_bigqmt.py"]
    L1T["Transports<br/>transports/factory.py, *_transport.py, _win_*.py"]
    L0["Layer 0 Foundation (Pure / Zero Upward Deps)<br/>_coerce.py, rpc_codec.py, rpc_methods.py, models.py, contracts.py,<br/>code_utils.py, order_id.py, option_order_type.py, strategy_warmup.py,<br/>transports/base.py, transports/_ipc_common.py"]

    L3C --> L2
    L3C --> L1T
    L3C --> L0
    L3S --> L2
    L3S --> L1A
    L3S --> L1T
    L3S --> L0
    L2 --> L1A
    L2 --> L1T
    L2 --> L0
    L1A --> L0
    L1T --> L0
```

## Single Source of Truth (SSOT) Map

| Domain | Canonical Module | Notes |
|---|---|---|
| Primitive coercion & env booleans | `bigqmt_signal_trader._coerce` | `parse_bool`, `env_bool`, `safe_float_or_none`, `as_list`, `as_row_list`, `read_attr` |
| Wire serialization & typed payloads | `bigqmt_signal_trader.rpc_codec` | `to_jsonable`, `loads_rpc_response`, `encode_rpc_request_payload`, `decode_rpc_request_payload`, `is_vk_timeout` |
| RPC method whitelist & dispatch metadata | `bigqmt_signal_trader.rpc_methods` | `RPC_REVISION`, `READ_METHODS`, `ORDER_METHODS`, `LISTENER_DEFERRED_METHODS`, `METHOD_ALIASES`, `OrderSettlement`, `CancelSettlement` |
| RPC transport loop & client caller | `bigqmt_signal_trader.rpc_service` | `VkPubSubRpcService`, `call_vk_rpc` |
| RPC handler implementations | `bigqmt_signal_trader.vk_rpc` | `BigQmtRpcHandlers` (re-exports codec/methods/service symbols for compatibility) |
| Win32 IPC shared helpers & naming | `bigqmt_signal_trader.transports._ipc_common` | `ConsoleLogger`, `bind_win32_func`, pipe/window naming constants |
| Market DataFrame & financial field translation | `bigqmt_signal_trader.adapters._market_frames`, `_financial_fields` | Pure helpers used by `BigQmtMarketDataProvider` |
| Strategy startup warmup | `bigqmt_signal_trader.strategy_warmup` | Hot-reloadable daemon-thread `ContextInfo` warmup & `NO_RUNTIME_RELOAD_TRANSPORTS` |
| Client config resolution | `bigqmt_signal_trader.client_config` | `load_client_config`, `client_local_env`, `quote_client_id`, `build_quote_push_channel` |
| Client `xtquant` compatibility | `bigqmt_signal_trader.compat.{models,market_data,xtdata,xttrader}` | Facade & `BigQmtRpcClient` in `xtquant_compat.py` (re-exports all public symbols) |
| Runtime entry config parsing | `bigqmt_signal_trader_vk_rpc_runtime.py` | Table-driven `_RUNTIME_SIMPLE_FIELDS` / `_RUNTIME_SUBCONFIG_FIELDS` |

## QMT Runtime & Single-File Invariants

1. **Zero active file or socket I/O inside QMT local-IPC modes (`serial`, `pipe`, `shm`, `copydata`)**:
   - QMT-side logging writes to stdout / the strategy panel only (`logging_setup.use_qmt_stdout()`).
   - File logging, `.env` loading, VK connections, and bridge persistence live strictly outside the QMT process.
2. **Single-file strategy loader compatibility (`tools/build_single_file.py`)**:
   - Single-file builds intentionally skip executing `bigqmt_signal_trader/__init__.py` and exec each submodule inside a function body.
   - Bundled modules under `src/bigqmt_signal_trader/` must **never** use `from ... import *` or import the root `bigqmt_signal_trader` package directly — always use submodule imports.
   - `tools/build_single_file.py` and `src/bigqmt_signal_trader/_singlefile/build_single_file.py.txt` must remain byte-for-byte identical.
3. **Hot-reload boundary (`reload_deployment`)**:
   - Everything inside `bigqmt_signal_trader/` is purged from `sys.modules` and rebound on the next `adjust()` tick.
   - Top-level strategy entry files (`bigqmt_signal_trader_strategy.py`, `BIGQMT_VK_DRYRUN.py`) are exec'd directly by QMT and require a strategy restart to refresh; keep pure/evolving logic inside `bigqmt_signal_trader/` so it stays hot-reloadable.

## Automated Guardrails

Run the architectural guard suite directly:

```bash
python -m pytest tests/test_architecture.py
```

It verifies:
- Zero circular imports (top-level and lazy) across `bigqmt_signal_trader` and `xtquant`.
- Zero root-package imports inside QMT-bundled submodules.
- Strict Layer 0, transport, and server/client isolation boundaries.
- Zero shadowed top-level function or class definitions in `src/`.
- Byte-for-byte parity between `tools/build_single_file.py` and `_singlefile/build_single_file.py.txt`.
- Module size ratchets on previously decomposed god-modules.
