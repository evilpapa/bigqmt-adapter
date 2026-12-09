# coding: utf-8
"""Mechanical enforcement of repository naming, RPC registry, security defaults, and doc links.

Replaces repetitive prose rules in AGENTS.md / docs with deterministic checks.
"""

import ast
import io
import os
import re
import subprocess
import sys
import unittest


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")
SCRIPTS = os.path.join(ROOT, "scripts")
if SRC not in sys.path:
    sys.path.insert(0, SRC)


def _git_tracked_files():
    out = subprocess.check_output(["git", "ls-files"], cwd=ROOT, text=True)
    return [line.strip() for line in out.splitlines() if line.strip()]


def _iter_py_files(*roots):
    tracked = set(_git_tracked_files())
    for base in roots:
        for directory, dirs, files in os.walk(base):
            dirs[:] = sorted(d for d in dirs if d != "__pycache__")
            for name in sorted(files):
                if not name.endswith(".py") or name.endswith("_ALL_IN_ONE.py"):
                    continue
                full = os.path.join(directory, name)
                rel = os.path.relpath(full, ROOT).replace(os.sep, "/")
                if rel in tracked:
                    yield rel, full


class VkNamingConventionTest(unittest.TestCase):
    """Enforce AGENTS.md VK naming convention:
    - identifiers/filenames use `vk`, never `redis`
    - log/doc strings use `VK`, never raw `redis` (except explicit URL/exc compat shims)
    - canonical transport value is lowercase `"valkey"`
    """

    COMPAT_REDIS_STRING_ALLOWLIST = {
        "src/bigqmt_signal_trader/adapters/vk_common.py",
        "src/bigqmt_signal_trader/serial_vk_bridge.py",
    }

    def test_no_redis_in_source_or_tool_filenames(self):
        offenders = [
            rel
            for rel, _full in _iter_py_files(SRC, SCRIPTS)
            if "redis" in rel.lower()
        ]
        self.assertEqual(offenders, [], "Use 'vk' instead of 'redis' in filenames: %r" % (offenders,))

    def test_no_redis_in_python_identifiers(self):
        offenders = []
        for rel, full in _iter_py_files(SRC, SCRIPTS):
            with io.open(full, encoding="utf-8", errors="replace") as handle:
                tree = ast.parse(handle.read(), filename=full)
            for node in ast.walk(tree):
                names = []
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    names.append((node.lineno, node.name))
                elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
                    names.append((node.lineno, node.id))
                elif isinstance(node, ast.arg):
                    names.append((node.lineno, node.arg))
                for lineno, name in names:
                    if "redis" in name.lower():
                        offenders.append("%s:%d %s" % (rel, lineno, name))
        self.assertEqual(offenders, [], "Use 'vk' instead of 'redis' in identifiers: %r" % (offenders,))

    def test_no_new_redis_strings_outside_compat_shims(self):
        offenders = []
        for rel, full in _iter_py_files(SRC, SCRIPTS):
            if rel in self.COMPAT_REDIS_STRING_ALLOWLIST:
                continue
            with io.open(full, encoding="utf-8", errors="replace") as handle:
                tree = ast.parse(handle.read(), filename=full)
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    if "redis" in node.value.lower():
                        offenders.append("%s:%d %r" % (rel, node.lineno, node.value[:60]))
        self.assertEqual(
            offenders,
            [],
            "Use 'VK' or 'valkey' instead of 'redis' in literals/docstrings: %r" % (offenders,),
        )

    def test_canonical_transport_value_is_lowercase_valkey(self):
        from bigqmt_signal_trader.transports import factory

        self.assertIn("valkey", factory.KNOWN_TRANSPORTS)
        self.assertNotIn("vk", factory.KNOWN_TRANSPORTS)
        self.assertNotIn("redis", factory.KNOWN_TRANSPORTS)

        sys.path.insert(0, SCRIPTS)
        import build_single_file

        self.assertIn("valkey", build_single_file.SUPPORTED_TRANSPORTS)
        self.assertNotIn("vk", build_single_file.SUPPORTED_TRANSPORTS)
        self.assertNotIn("redis", build_single_file.SUPPORTED_TRANSPORTS)


class RpcWhitelistIntegrityTest(unittest.TestCase):
    """Every RPC handler, whitelist entry, alias, and deferral set must stay consistent."""

    NON_WHITELIST_HANDLER_HELPERS = {"market_data_method", "query_stock_positions"}
    SERVICE_LEVEL_METHODS = {"get_request_outcome"}

    def test_handlers_and_whitelists_stay_in_sync(self):
        from bigqmt_signal_trader.rpc_methods import (
            HEAVY_READ_METHODS,
            LISTENER_DEFERRED_METHODS,
            MARKET_DATA_METHODS,
            METHOD_ALIASES,
            ORDER_METHODS,
            QUOTE_SUBSCRIPTION_METHODS,
            READ_METHODS,
        )

        vk_rpc_path = os.path.join(SRC, "bigqmt_signal_trader", "vk_rpc.py")
        with io.open(vk_rpc_path, encoding="utf-8") as handle:
            tree = ast.parse(handle.read(), filename=vk_rpc_path)
        handlers = {
            node.name[len("_handle_"):]
            for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name.startswith("_handle_")
        }
        allowed = READ_METHODS | ORDER_METHODS

        unregistered = sorted(handlers - allowed - self.NON_WHITELIST_HANDLER_HELPERS)
        self.assertEqual(unregistered, [], "Handlers missing from READ_METHODS/ORDER_METHODS: %r" % (unregistered,))

        missing_handlers = sorted(
            (allowed - MARKET_DATA_METHODS - QUOTE_SUBSCRIPTION_METHODS)
            - handlers
            - self.SERVICE_LEVEL_METHODS
        )
        self.assertEqual(missing_handlers, [], "Whitelisted methods missing _handle_*: %r" % (missing_handlers,))

        bad_aliases = sorted(k for k, v in METHOD_ALIASES.items() if v not in allowed)
        self.assertEqual(bad_aliases, [], "Aliases targeting unknown RPC method: %r" % (bad_aliases,))

        bad_deferred = sorted(LISTENER_DEFERRED_METHODS - READ_METHODS)
        self.assertEqual(bad_deferred, [], "Deferred methods not in READ_METHODS: %r" % (bad_deferred,))

        heavy_overlap = sorted(HEAVY_READ_METHODS & (LISTENER_DEFERRED_METHODS | ORDER_METHODS))
        self.assertEqual(
            heavy_overlap,
            [],
            "Trade-context or order methods must never be offloaded to heavy-read worker: %r" % (heavy_overlap,),
        )

    def test_no_duplicate_literals_in_rpc_method_sets(self):
        """Recurring ablation failure guard: forbid duplicate string entries in rpc_methods.py sets."""
        rpc_methods_path = os.path.join(SRC, "bigqmt_signal_trader", "rpc_methods.py")
        with io.open(rpc_methods_path, encoding="utf-8") as handle:
            tree = ast.parse(handle.read(), filename=rpc_methods_path)
        target_names = {
            "READ_METHODS",
            "ORDER_METHODS",
            "MARKET_DATA_METHODS",
            "LISTENER_DEFERRED_METHODS",
            "HEAVY_READ_METHODS",
            "QUOTE_SUBSCRIPTION_METHODS",
        }
        duplicates = []
        for stmt in tree.body:
            if not isinstance(stmt, ast.Assign) or len(stmt.targets) != 1:
                continue
            target = stmt.targets[0]
            if not isinstance(target, ast.Name) or target.id not in target_names:
                continue
            val = stmt.value
            elts = None
            if isinstance(val, ast.Set):
                elts = val.elts
            elif (
                isinstance(val, ast.Call)
                and isinstance(val.func, ast.Name)
                and val.func.id == "frozenset"
                and val.args
                and isinstance(val.args[0], (ast.List, ast.Tuple, ast.Set))
            ):
                elts = val.args[0].elts
            if elts is None:
                continue
            seen = set()
            for elem in elts:
                if isinstance(elem, ast.Constant) and isinstance(elem.value, str):
                    if elem.value in seen:
                        duplicates.append("%s:%d duplicate %r" % (target.id, elem.lineno, elem.value))
                    seen.add(elem.value)
        self.assertEqual(duplicates, [], "Duplicate entries in rpc_methods.py sets: %r" % (duplicates,))


class SecurityAndConfigDefaultsTest(unittest.TestCase):
    """Remote orders default off everywhere; no real account IDs or credential logging."""

    def test_order_rpc_defaults_off_across_all_config_surfaces(self):
        with io.open(os.path.join(ROOT, ".env.example"), encoding="utf-8") as handle:
            env_example = handle.read()
        self.assertIn("BIGQMT_RPC_ALLOW_ORDER_METHODS=0", env_example)

        with io.open(os.path.join(SRC, "bigqmt_signal_trader_qmt_config.example.py"), encoding="utf-8") as handle:
            qmt_example = handle.read()
        self.assertIn('"rpc_allow_order_methods": False', qmt_example)
        self.assertNotIn('"rpc_allow_order_methods": True', qmt_example)

        from bigqmt_signal_trader import init_config
        self.assertIs(init_config.DEFAULTS["allow_order_methods"], False)

        from bigqmt_signal_trader.local_env import rpc_order_methods_enabled
        self.assertIs(rpc_order_methods_enabled({}), False)

        from bigqmt_signal_trader.vk_rpc import BigQmtRpcHandlers
        import inspect
        sig = inspect.signature(BigQmtRpcHandlers.__init__)
        self.assertIs(sig.parameters["allow_order_methods"].default, False)

    def test_rpc_background_threads_defaults_false_across_config_surfaces(self):
        """Drain mode (rpc_background_threads=False) must remain default across all QMT config generators."""
        with io.open(os.path.join(SRC, "bigqmt_signal_trader_qmt_config.example.py"), encoding="utf-8") as handle:
            qmt_example = handle.read()
        self.assertRegex(qmt_example, r'"rpc_background_threads":\s*False')
        self.assertNotRegex(qmt_example, r'"rpc_background_threads":\s*True')

        from bigqmt_signal_trader import init_config
        for transport in ("valkey", "serial", "pipe", "shm", "copydata"):
            self.assertIs(init_config._background_threads_for(transport), False, transport)

        with io.open(os.path.join(SCRIPTS, "build_single_file.py"), encoding="utf-8") as handle:
            builder = handle.read()
        self.assertIn('"rpc_background_threads": False,', builder)

    def test_sim_enabled_defaults_false_across_config_surfaces(self):
        """In-memory simulation mode must default off everywhere."""
        with io.open(os.path.join(ROOT, ".env.example"), encoding="utf-8") as handle:
            env_example = handle.read()
        self.assertIn("BIGQMT_SIM_ENABLED=0", env_example)

        from bigqmt_signal_trader.adapters.sim_broker import normalize_sim_config
        self.assertIs(normalize_sim_config({})["enabled"], False)

        sys.path.insert(0, SCRIPTS)
        import build_single_file
        sim_enabled, _sim_cfg = build_single_file.resolve_sim_config({})
        self.assertIs(sim_enabled, False)

    def test_no_leaked_real_account_ids_or_passwords_in_tracked_examples_and_docs(self):
        patterns = [
            (re.compile(r'BIGQMT_ACCOUNT_ID\s*=\s*["\']?\d{5,}["\']?'), "bare numeric BIGQMT_ACCOUNT_ID"),
            (re.compile(r'user_id\s*=\s*["\']\d{5,}["\']'), "unmasked QMT user_id"),
            (re.compile(r'^BIGQMT_VK_PASSWORD=(?!\s*$)(?!YOUR_)(?!<)\S+', re.M), "non-placeholder BIGQMT_VK_PASSWORD"),
        ]
        offenders = []
        for rel in _git_tracked_files():
            if not (rel.endswith(".md") or ".example" in rel):
                continue
            full = os.path.join(ROOT, rel)
            if not os.path.isfile(full):
                continue
            with io.open(full, encoding="utf-8", errors="replace") as handle:
                text = handle.read()
            for regex, desc in patterns:
                for match in regex.finditer(text):
                    lineno = text[: match.start()].count("\n") + 1
                    offenders.append("%s:%d %s (%s)" % (rel, lineno, desc, match.group(0)))
        self.assertEqual(offenders, [], "Potential real account/credential leak in tracked file: %r" % (offenders,))

    def test_no_password_variables_passed_directly_to_log_or_print(self):
        checked = (
            "src/bigqmt_signal_trader/rpc_service.py",
            "src/bigqmt_signal_trader/transports/vk_transport.py",
            "src/bigqmt_signal_trader/adapters/vk_common.py",
            "src/bigqmt_signal_trader/client_config.py",
            "src/bigqmt_signal_trader_strategy.py",
        )
        log_funcs = {"print", "debug", "info", "warning", "error", "exception", "critical"}
        offenders = []
        for rel in checked:
            full = os.path.join(ROOT, rel)
            with io.open(full, encoding="utf-8") as handle:
                tree = ast.parse(handle.read(), filename=full)
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                fname = None
                if isinstance(node.func, ast.Name):
                    fname = node.func.id
                elif isinstance(node.func, ast.Attribute):
                    fname = node.func.attr
                if fname not in log_funcs:
                    continue
                for arg in node.args:
                    for sub in ast.walk(arg):
                        if isinstance(sub, ast.Name) and "password" in sub.id.lower():
                            offenders.append("%s:%d logs %s" % (rel, node.lineno, sub.id))
        self.assertEqual(offenders, [], "Credential variable passed to log/print: %r" % (offenders,))


class MarkdownLinkIntegrityTest(unittest.TestCase):
    """Every relative file link in tracked markdown files must point to an existing file."""

    LINK_RE = re.compile(r'!?\[[^\]]*\]\(([^)]+)\)')

    def test_all_relative_markdown_links_resolve(self):
        broken = []
        for rel in _git_tracked_files():
            if not rel.endswith(".md"):
                continue
            full = os.path.join(ROOT, rel)
            if not os.path.isfile(full):
                continue
            with io.open(full, encoding="utf-8", errors="replace") as handle:
                text = handle.read()
            # Strip fenced code blocks and inline code spans so snippets aren't misread as links.
            cleaned = re.sub(r"```.*?```", "", text, flags=re.S)
            cleaned = re.sub(r"`[^`\n]+`", "", cleaned)
            base_dir = os.path.dirname(full)
            for match in self.LINK_RE.finditer(cleaned):
                target = match.group(1).strip().split()[0]
                if not target or target.startswith(("#", "http://", "https://", "mailto:", "file://")):
                    continue
                file_part = target.split("#", 1)[0]
                if not file_part:
                    continue
                resolved = os.path.normpath(os.path.join(base_dir, file_part))
                if not os.path.exists(resolved):
                    broken.append("%s -> %s" % (rel, target))
        self.assertEqual(broken, [], "Broken relative markdown links: %r" % (broken,))

    def test_no_stale_moved_script_paths_in_tracked_markdown(self):
        """Prevent stale script paths from drifting after scripts/ consolidation."""
        stale_tokens = (
            "tools/build_single_file.py",
            "start_serial_bridge.ps1",
        )
        offenders = []
        for rel in _git_tracked_files():
            if not rel.endswith(".md"):
                continue
            full = os.path.join(ROOT, rel)
            if not os.path.isfile(full):
                continue
            with io.open(full, encoding="utf-8", errors="replace") as handle:
                text = handle.read()
            for token in stale_tokens:
                if token in text:
                    offenders.append("%s references moved path %s" % (rel, token))
        self.assertEqual(offenders, [], "Stale script paths in markdown: %r" % (offenders,))

    def test_agents_md_size_ratchet(self):
        """Prevent AGENTS.md from bloating back with rules that belong in executable tests/linters."""
        agents_path = os.path.join(ROOT, "AGENTS.md")
        self.assertTrue(os.path.isfile(agents_path), "AGENTS.md missing")
        size = os.path.getsize(agents_path)
        self.assertLessEqual(
            size,
            600,
            "AGENTS.md grew to %d bytes (>600); encode constraints as tests/linters instead of prose" % size,
        )


class TestStructureHygieneTest(unittest.TestCase):
    """Recurring ablation failure guard: forbid appending new test defs after unittest.main() guard."""

    LEGACY_AFTER_MAIN_ALLOWLIST = {
        ("tests/test_version_stamp.py", "SandboxVisibilityTest"),
        ("tests/bigqmt_signal_trader/test_batch_unsubscribe.py", "ReportContractTest"),
        ("tests/bigqmt_signal_trader/test_batch_unsubscribe.py", "ReplayRaceTest"),
        ("tests/bigqmt_signal_trader/test_bigqmt_market_raw_bridge.py", "DateWindowPaddingTest"),
        ("tests/bigqmt_signal_trader/test_cash_repay_without_action.py", "AmountSlotTest"),
        ("tests/bigqmt_signal_trader/test_download_failed_and_pull_empty.py", "PollBudgetDefaultTest"),
        ("tests/bigqmt_signal_trader/test_full_tick_subscription_warmup.py", "AdjustLoopPruneHookTest"),
        ("tests/bigqmt_signal_trader/test_full_tick_types.py", "WholeQuotePrimeScopeTest"),
        ("tests/bigqmt_signal_trader/test_ipo_subscribe.py", "MappingShapeTest"),
        ("tests/bigqmt_signal_trader/test_native_negative_cache.py", "BothPathsErrorChainingTest"),
        ("tests/bigqmt_signal_trader/test_native_negative_cache.py", "EmptyNativeCalendarCrossCheckTest"),
        ("tests/bigqmt_signal_trader/test_subscribe_quote.py", "NoDataDiagnosticTest"),
        ("tests/bigqmt_signal_trader/test_transports.py", "VkPipelineErrorSlimTest"),
        ("tests/bigqmt_signal_trader/test_whole_quote_client.py", "SubIdsAreUniqueAcrossProcessesTest"),
    }

    def test_no_test_definitions_after_unittest_main_guard(self):
        tests_dir = os.path.join(ROOT, "tests")
        offenders = []
        for directory, dirs, files in os.walk(tests_dir):
            dirs[:] = sorted(d for d in dirs if d != "__pycache__")
            for name in sorted(files):
                if not name.endswith(".py"):
                    continue
                full = os.path.join(directory, name)
                with io.open(full, encoding="utf-8", errors="replace") as handle:
                    tree = ast.parse(handle.read(), filename=full)
                main_lineno = None
                for stmt in tree.body:
                    if isinstance(stmt, ast.If) and isinstance(stmt.test, ast.Compare):
                        left = stmt.test.left
                        comps = stmt.test.comparators
                        if (
                            isinstance(left, ast.Name)
                            and left.id == "__name__"
                            and len(comps) == 1
                            and isinstance(comps[0], ast.Constant)
                            and comps[0].value == "__main__"
                        ):
                            main_lineno = stmt.lineno
                            continue
                    if main_lineno is not None and isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                        if stmt.name.startswith("test_") or stmt.name.endswith("Test"):
                            rel = os.path.relpath(full, ROOT).replace(os.sep, "/")
                            if (rel, stmt.name) not in self.LEGACY_AFTER_MAIN_ALLOWLIST:
                                offenders.append("%s:%d %s defined after __main__ guard (line %d)" % (rel, stmt.lineno, stmt.name, main_lineno))
        self.assertEqual(offenders, [], "New tests placed after if __name__ == '__main__' guard: %r" % (offenders,))


if __name__ == "__main__":
    unittest.main()
