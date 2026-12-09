# coding: utf-8
"""Mechanical enforcement of QMT-side runtime sandbox and I/O isolation rules.

Replaces unstructured prose in AGENTS.md / docs about QMT file & socket I/O
restrictions, domain-core isolation, and QMT entry encoding with executable
AST and sys.addaudithook checks.
"""

import ast
import io
import os
import sys
import unittest
from unittest.mock import patch


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)


def _source_path(rel):
    return os.path.join(SRC, *rel.split("/"))


def _parse(rel):
    path = _source_path(rel)
    with io.open(path, encoding="utf-8", errors="strict") as handle:
        source = handle.read()
    return source, ast.parse(source, filename=path)


def _all_imports(tree):
    """Return list of (lineno, module_name) for ALL imports (top-level and lazy)."""
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod:
                found.append((node.lineno, mod))
                for alias in node.names:
                    found.append((node.lineno, "%s.%s" % (mod, alias.name)))
            else:
                for alias in node.names:
                    found.append((node.lineno, alias.name))
    return found


def _matches(mod, prefixes):
    return any(mod == p or mod.startswith(p + ".") for p in prefixes)


# Modules under adapters/ and transports/ explicitly allowed to touch VK/network
# or dispatch to VK. Every other module in those packages is auto-discovered and
# strictly checked for zero network, VK, dotenv, and file I/O.
ADAPTER_NETWORK_ALLOWLIST = frozenset({
    "bigqmt_signal_trader/adapters/vk_common.py",
    "bigqmt_signal_trader/adapters/signal_vk.py",
    "bigqmt_signal_trader/adapters/state_vk.py",
    "bigqmt_signal_trader/adapters/position_sync_vk.py",
})

TRANSPORT_NETWORK_ALLOWLIST = frozenset({
    "bigqmt_signal_trader/transports/vk_transport.py",
    "bigqmt_signal_trader/transports/factory.py",
})


def _discover_qmt_adapter_and_transport_modules(allowlist=frozenset()):
    discovered = []
    for subpkg in ("adapters", "transports"):
        base = os.path.join(SRC, "bigqmt_signal_trader", subpkg)
        for name in sorted(os.listdir(base)):
            if not name.endswith(".py") or name == "__init__.py":
                continue
            rel = "bigqmt_signal_trader/%s/%s" % (subpkg, name)
            if rel not in allowlist:
                discovered.append(rel)
    return tuple(discovered)


# Core QMT-side modules that must never import networking, VK/Redis, or .env/CLI modules
# (neither at top-level nor lazily inside functions). Adapters and local-IPC transports
# (including sim_broker.py and any future modules) are auto-discovered below.
QMT_CORE_NO_NETWORK_OR_ENV_MODULES = (
    "BIGQMT_VK_DRYRUN.py",
    "bigqmt_signal_trader/runner.py",
    "bigqmt_signal_trader/rpc_methods.py",
    "bigqmt_signal_trader/rpc_codec.py",
    "bigqmt_signal_trader/strategy_warmup.py",
    "bigqmt_signal_trader/app.py",
    "bigqmt_signal_trader/price_engine.py",
    "bigqmt_signal_trader/risk_guard.py",
    "bigqmt_signal_trader/models.py",
    "bigqmt_signal_trader/contracts.py",
    "bigqmt_signal_trader/code_utils.py",
    "bigqmt_signal_trader/_coerce.py",
    "bigqmt_signal_trader/account_type_map.py",
    "bigqmt_signal_trader/option_order_type.py",
    "bigqmt_signal_trader/order_audit.py",
    "bigqmt_signal_trader/order_id.py",
    "bigqmt_signal_trader/quote_subscription_manager.py",
    "bigqmt_signal_trader/quote_utils.py",
    "bigqmt_signal_trader/multi_account.py",
    "bigqmt_signal_trader/secondary_exec_poll.py",
    "bigqmt_signal_trader/version.py",
)

QMT_NO_NETWORK_OR_ENV_MODULES = QMT_CORE_NO_NETWORK_OR_ENV_MODULES + _discover_qmt_adapter_and_transport_modules(
    ADAPTER_NETWORK_ALLOWLIST | TRANSPORT_NETWORK_ALLOWLIST
)

FORBIDDEN_NET_AND_ENV_IMPORTS = (
    "socket",
    "http",
    "urllib",
    "requests",
    "aiohttp",
    "httpx",
    "valkey",
    "redis",
    "dotenv",
    "bigqmt_signal_trader.init_config",
    "bigqmt_signal_trader.client_config",
)

FORBIDDEN_FILE_IO_MODULES = (
    "shutil",
    "tempfile",
)

# QMT local-IPC, adapters, and core modules that must never perform direct file I/O.
QMT_CORE_NO_FILE_IO_MODULES = (
    "bigqmt_signal_trader/runner.py",
    "bigqmt_signal_trader/rpc_methods.py",
    "bigqmt_signal_trader/rpc_codec.py",
    "bigqmt_signal_trader/strategy_warmup.py",
    "bigqmt_signal_trader/app.py",
    "bigqmt_signal_trader/price_engine.py",
    "bigqmt_signal_trader/risk_guard.py",
    "bigqmt_signal_trader/models.py",
    "bigqmt_signal_trader/contracts.py",
    "bigqmt_signal_trader/code_utils.py",
    "bigqmt_signal_trader/_coerce.py",
    "bigqmt_signal_trader/account_type_map.py",
    "bigqmt_signal_trader/option_order_type.py",
    "bigqmt_signal_trader/order_audit.py",
    "bigqmt_signal_trader/order_id.py",
    "bigqmt_signal_trader/quote_subscription_manager.py",
    "bigqmt_signal_trader/quote_utils.py",
    "bigqmt_signal_trader/multi_account.py",
    "bigqmt_signal_trader/secondary_exec_poll.py",
    "bigqmt_signal_trader/version.py",
)

QMT_NO_FILE_IO_MODULES = QMT_CORE_NO_FILE_IO_MODULES + _discover_qmt_adapter_and_transport_modules(
    ADAPTER_NETWORK_ALLOWLIST | TRANSPORT_NETWORK_ALLOWLIST
)


class QmtStaticSandboxTest(unittest.TestCase):
    def test_qmt_modules_never_import_network_vk_or_dotenv(self):
        violations = []
        for rel in QMT_NO_NETWORK_OR_ENV_MODULES:
            self.assertTrue(os.path.isfile(_source_path(rel)), "Missing module: %s" % rel)
            _src, tree = _parse(rel)
            for lineno, mod in _all_imports(tree):
                if _matches(mod, FORBIDDEN_NET_AND_ENV_IMPORTS):
                    violations.append("%s:%d imports %s" % (rel, lineno, mod))
        self.assertEqual(
            violations,
            [],
            "Forbidden network/VK/dotenv import in QMT-side module: %r" % (violations,),
        )

    def test_qmt_local_ipc_and_core_modules_have_no_direct_file_io(self):
        path_io_methods = {"read_text", "read_bytes", "write_text", "write_bytes"}
        os_io_funcs = {"open", "mkdir", "makedirs", "remove", "unlink", "replace", "rename", "rmdir"}
        violations = []
        self.assertIn("bigqmt_signal_trader/adapters/sim_broker.py", QMT_NO_FILE_IO_MODULES)
        for rel in QMT_NO_FILE_IO_MODULES:
            _src, tree = _parse(rel)
            for lineno, mod in _all_imports(tree):
                if _matches(mod, FORBIDDEN_FILE_IO_MODULES):
                    violations.append("%s:%d imports %s" % (rel, lineno, mod))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                func = node.func
                if isinstance(func, ast.Name) and func.id == "open":
                    violations.append("%s:%d open()" % (rel, node.lineno))
                elif isinstance(func, ast.Attribute):
                    if isinstance(func.value, ast.Name) and func.value.id == "io" and func.attr == "open":
                        violations.append("%s:%d io.open()" % (rel, node.lineno))
                    elif isinstance(func.value, ast.Name) and func.value.id == "os" and func.attr in os_io_funcs:
                        violations.append("%s:%d os.%s()" % (rel, node.lineno, func.attr))
                    elif func.attr in path_io_methods:
                        violations.append("%s:%d .%s()" % (rel, node.lineno, func.attr))
                    elif func.attr == "open" and isinstance(func.value, ast.Call):
                        if isinstance(func.value.func, ast.Name) and func.value.func.id == "Path":
                            violations.append("%s:%d Path.open()" % (rel, node.lineno))
        self.assertEqual(
            violations,
            [],
            "Direct file I/O found in QMT-side module: %r" % (violations,),
        )

    def test_domain_core_does_not_depend_on_qmt_runtime_or_transports(self):
        core_modules = (
            "bigqmt_signal_trader/app.py",
            "bigqmt_signal_trader/price_engine.py",
            "bigqmt_signal_trader/risk_guard.py",
        )
        forbidden = (
            "xtquant",
            "bigqmt_signal_trader.adapters",
            "bigqmt_signal_trader.transports",
            "bigqmt_signal_trader.vk_rpc",
            "bigqmt_signal_trader.rpc_service",
            "bigqmt_signal_trader_strategy",
            "bigqmt_signal_trader_vk_rpc_runtime",
        )
        violations = []
        for rel in core_modules:
            _src, tree = _parse(rel)
            for lineno, mod in _all_imports(tree):
                if _matches(mod, forbidden):
                    violations.append("%s:%d -> %s" % (rel, lineno, mod))
        self.assertEqual(violations, [], "Domain core coupled to QMT/transport: %r" % (violations,))

    def test_qmt_entry_script_has_explicit_encoding_and_decodes_cleanly(self):
        path = _source_path("BIGQMT_VK_DRYRUN.py")
        with io.open(path, "rb") as handle:
            raw = handle.read()
        first_line = raw.splitlines()[0].decode("ascii").replace(" ", "").lower()
        self.assertTrue(
            "coding:gbk" in first_line or "coding:utf-8" in first_line,
            "Unexpected encoding header: %r" % (first_line,),
        )
        encoding = "gbk" if "gbk" in first_line else "utf-8"
        raw.decode(encoding)


class QmtRuntimeAuditHookTest(unittest.TestCase):
    """Verify QMT stdout logging and local-IPC error paths perform zero file/socket I/O."""

    @classmethod
    def setUpClass(cls):
        cls._recording = False
        cls._events = []

        def _hook(event, args):
            if not cls._recording:
                return
            if event in ("open", "os.mkdir", "os.listdir", "os.remove") or event.startswith("socket."):
                cls._events.append((event, args))

        sys.addaudithook(_hook)

    def _record_events(self):
        class _Ctx:
            def __enter__(_self):
                self.__class__._events = []
                self.__class__._recording = True
                return self.__class__._events

            def __exit__(_self, exc_type, exc, tb):
                self.__class__._recording = False
                return False

        return _Ctx()

    def test_qmt_stdout_logging_emits_zero_file_or_socket_io(self):
        from bigqmt_signal_trader import logging_setup

        prev_flag = logging_setup._qmt_stdout_only
        prev_init = logging_setup._initialized
        try:
            logging_setup.use_qmt_stdout()
            with self._record_events() as events:
                log = logging_setup.get_logger("sandbox_audit_test")
                with patch("builtins.print"):
                    log.info("hello %s", "qmt")
                    log.warning("warn")
                    try:
                        raise RuntimeError("boom")
                    except RuntimeError:
                        log.exception("err")
                self.assertIsNone(logging_setup.log_file_path())
            self.assertEqual(events, [], "QMT stdout logger triggered I/O audit events: %r" % (events,))
        finally:
            logging_setup._qmt_stdout_only = prev_flag
            logging_setup._initialized = prev_init

    def test_local_ipc_transport_errors_never_fall_back_to_vk_or_sockets(self):
        from bigqmt_signal_trader.transports import factory

        def _forbid_vk(*args, **kwargs):
            raise AssertionError("Local IPC failure must never fall back to VK")

        with patch.object(factory, "_build_vk", side_effect=_forbid_vk):
            for mode in ("serial", "pipe", "shm", "copydata"):
                with self.subTest(mode=mode):
                    with self._record_events() as events:
                        try:
                            transport = factory.build_transport(
                                mode,
                                config={
                                    "serial": {"port": "NONEXISTENT_COM_PORT_999"},
                                    "pipe": {"name": "qmt_audit_test_pipe"},
                                    "shm": {"namespace": "qmt_audit_test_shm"},
                                    "copydata": {"window_name": "qmt_audit_test_win"},
                                },
                                account_id="TEST_ACCT",
                            )
                            try:
                                transport.start(lambda req: None)
                            except Exception:
                                pass
                            finally:
                                try:
                                    transport.stop()
                                except Exception:
                                    pass
                        except Exception:
                            pass
                    socket_events = [e for e in events if e[0].startswith("socket.")]
                    self.assertEqual(
                        socket_events,
                        [],
                        "Transport %s touched sockets during start/error: %r" % (mode, socket_events),
                    )


if __name__ == "__main__":
    unittest.main()
