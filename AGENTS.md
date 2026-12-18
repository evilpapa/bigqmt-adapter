# bigqmt-adapter

Big QMT RPC bridge and MiniQMT-compatible adapter layer (Python 3.12 series only).

## Verification

Run `.venv/bin/pytest`. Fast invariant guardrail suites:
- `tests/test_architecture.py`
- `tests/test_qmt_runtime_sandbox.py`
- `tests/test_repo_conventions.py`
- `tests/test_single_file_build.py`
- `tests/bigqmt_signal_trader/test_trade_context_deferral_guard.py`
- `tests/bigqmt_signal_trader/test_listener_methods_never_leak_deferred.py`
