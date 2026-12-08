# bigqmt-adapter

## Domain Constraints & Judgment Calls

- **QMT sandbox (strict)**: Code running inside Big QMT (`src/bigqmt_signal_trader_strategy.py`, `src/bigqmt_signal_trader_vk_rpc_runtime.py`, `src/BIGQMT_VK_DRYRUN.py`, and imported adapters/local-IPC transports) must never perform active file I/O or socket/network I/O — including in error or fallback paths. Local-IPC failures (`serial`, `pipe`, `shm`, `copydata`) must report errors and never fall back to VK.
- **QMT main-thread affinity**: `get_trade_detail_data` and trade-context QMT globals return empty or hollow all-`None` rows off the main `adjust()` thread. Register every trade-context RPC handler in `LISTENER_DEFERRED_METHODS` (and never in `HEAVY_READ_METHODS`).
- **Single-file QMT build**: `scripts/build_single_file.py` embeds every module inside a function body and skips `bigqmt_signal_trader/__init__.py`. Keep `scripts/build_single_file.py` and `src/bigqmt_signal_trader/_singlefile/build_single_file.py.txt` byte-identical.
- **Safety & naming**: Remote order/cancel defaults off (`rpc_allow_order_methods=False`). Use `vk` in identifiers/filenames, `VK` in logs/docs, and lowercase `"valkey"` as the transport config value.

## Verification

Run `.venv/bin/pytest` (Python 3.12+ per `pyproject.toml`). Core guardrail suites:
- `tests/test_architecture.py`
- `tests/test_qmt_runtime_sandbox.py`
- `tests/test_repo_conventions.py`
- `tests/test_single_file_build.py`
- `tests/bigqmt_signal_trader/test_trade_context_deferral_guard.py`
- `tests/bigqmt_signal_trader/test_listener_methods_never_leak_deferred.py`
