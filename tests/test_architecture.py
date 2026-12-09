# coding: utf-8
"""Automated architectural regression tests.

Enforces the layered DAG, QMT single-file loader compatibility, server/client
isolation, SSOT template parity, and god-module size ratchets using AST
inspection (zero runtime side effects, zero third-party dependencies).
"""

import ast
import io
import os
import unittest


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")


def _iter_source_py_files():
    for directory, dirs, files in os.walk(SRC):
        dirs[:] = sorted(d for d in dirs if d != "__pycache__")
        for filename in sorted(files):
            if not filename.endswith(".py") or filename.endswith("_ALL_IN_ONE.py"):
                continue
            yield os.path.join(directory, filename)


def _module_name(path):
    rel = os.path.relpath(path, SRC)[:-3].replace(os.sep, ".")
    if rel.endswith(".__init__"):
        return rel[:-9]
    return rel


def _parse_module(path):
    with io.open(path, encoding="utf-8") as handle:
        source = handle.read()
    return source, ast.parse(source, filename=path)


def _extract_imports(tree, cur_mod, is_pkg):
    """Return (all_imports, top_level_imports) as normalized module prefixes."""
    all_imports = set()
    top_imports = set()

    def _collect(node, is_top):
        targets = []
        if isinstance(node, ast.Import):
            for alias in node.names:
                targets.append(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                base = cur_mod.split(".")
                if not is_pkg:
                    base = base[:-1]
                up = node.level - 1
                prefix = base[:-up] if up else base
                if node.module:
                    targets.append(".".join(prefix + [node.module]))
                else:
                    for alias in node.names:
                        targets.append(".".join(prefix + [alias.name]))
            elif node.module:
                targets.append(node.module)
                for alias in node.names:
                    targets.append(node.module + "." + alias.name)
        for target in targets:
            all_imports.add(target)
            if is_top:
                top_imports.add(target)

    for stmt in tree.body:
        if isinstance(stmt, (ast.Import, ast.ImportFrom)):
            _collect(stmt, True)
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            _collect(node, False)
    return all_imports, top_imports


def _load_module_graph():
    modules = {}
    all_edges = {}
    top_edges = {}
    for path in _iter_source_py_files():
        mod = _module_name(path)
        source, tree = _parse_module(path)
        is_pkg = os.path.basename(path) == "__init__.py"
        all_imp, top_imp = _extract_imports(tree, mod, is_pkg)
        modules[mod] = (path, source, tree)
        all_edges[mod] = all_imp
        top_edges[mod] = top_imp
    return modules, all_edges, top_edges


def _find_sccs(graph):
    """Return sorted strongly connected components with >= 2 nodes (cycles)."""
    index = {}
    lowlink = {}
    stack = []
    on_stack = set()
    counter = [0]
    sccs = []

    def _strongconnect(vertex):
        index[vertex] = lowlink[vertex] = counter[0]
        counter[0] += 1
        stack.append(vertex)
        on_stack.add(vertex)

        for neighbor in graph.get(vertex, ()):
            if neighbor not in index:
                _strongconnect(neighbor)
                lowlink[vertex] = min(lowlink[vertex], lowlink[neighbor])
            elif neighbor in on_stack:
                lowlink[vertex] = min(lowlink[vertex], index[neighbor])

        if lowlink[vertex] == index[vertex]:
            component = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == vertex:
                    break
            if len(component) > 1:
                sccs.append(sorted(component))

    for node in sorted(graph):
        if node not in index:
            _strongconnect(node)
    return sccs


def _matches_any(target, prefixes):
    for prefix in prefixes:
        if target == prefix or target.startswith(prefix + "."):
            return True
    return False


class ArchitectureBoundaryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.modules, cls.all_edges, cls.top_edges = _load_module_graph()

    def test_no_circular_imports_in_core_packages(self):
        """Both top-level and lazy imports inside bigqmt_signal_trader & xtquant must form a DAG."""
        known = set(self.modules)
        graph = {}
        for mod, imports in self.all_edges.items():
            if not (
                mod == "bigqmt_signal_trader"
                or mod.startswith("bigqmt_signal_trader.")
                or mod == "xtquant"
                or mod.startswith("xtquant.")
            ):
                continue
            graph[mod] = sorted(
                imp
                for imp in imports
                if imp in known
                and imp != mod
                and (
                    imp == "bigqmt_signal_trader"
                    or imp.startswith("bigqmt_signal_trader.")
                    or imp == "xtquant"
                    or imp.startswith("xtquant.")
                )
            )
        cycles = _find_sccs(graph)
        self.assertEqual(cycles, [], "Circular imports detected: %r" % (cycles,))

    def test_no_root_package_imports_in_qmt_bundled_modules(self):
        """Single-file QMT builds skip bigqmt_signal_trader/__init__.py execution.

        Submodules bundled into QMT must therefore use submodule imports rather
        than importing the root bigqmt_signal_trader package.
        """
        # init_config is a host-side CLI wizard explicitly excluded by build_single_file.py.
        exempt = {"bigqmt_signal_trader.init_config"}
        violations = []
        for mod, (path, _source, tree) in sorted(self.modules.items()):
            if not mod.startswith("bigqmt_signal_trader.") or mod in exempt:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name == "bigqmt_signal_trader":
                            violations.append("%s:%d import bigqmt_signal_trader" % (mod, node.lineno))
                elif (
                    isinstance(node, ast.ImportFrom)
                    and node.level == 0
                    and node.module == "bigqmt_signal_trader"
                ):
                    violations.append(
                        "%s:%d from bigqmt_signal_trader import ..." % (mod, node.lineno)
                    )
        self.assertEqual(violations, [], "Root package imports break single-file QMT loader: %r" % (violations,))

    def test_no_star_imports_in_qmt_bundled_modules(self):
        """Single-file builds exec every module inside a function body, where star imports are SyntaxError."""
        exempt = {"bigqmt_signal_trader.init_config"}
        violations = []
        for mod, (_path, _source, tree) in sorted(self.modules.items()):
            if not (
                mod.startswith("bigqmt_signal_trader.")
                or mod in ("bigqmt_signal_trader_strategy", "bigqmt_signal_trader_vk_rpc_runtime", "BIGQMT_VK_DRYRUN")
            ):
                continue
            if mod in exempt:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names):
                    violations.append("%s:%d from %s import *" % (mod, node.lineno, node.module or "."))
        self.assertEqual(violations, [], "Star imports break single-file QMT function-body compilation: %r" % (violations,))

    def test_qmt_entries_never_export_legacy_duplicate_callbacks(self):
        """QMT entry scripts must only expose order_callback/deal_callback, never on_order/on_trade aliases."""
        entries = (
            "bigqmt_signal_trader_strategy",
            "bigqmt_signal_trader_vk_rpc_runtime",
            "BIGQMT_VK_DRYRUN",
        )
        forbidden = {"on_order", "on_trade"}
        violations = []
        for mod in entries:
            self.assertIn(mod, self.modules)
            tree = self.modules[mod][2]
            for stmt in tree.body:
                if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)) and stmt.name in forbidden:
                    violations.append("%s:%d def %s" % (mod, stmt.lineno, stmt.name))
                elif isinstance(stmt, ast.Assign):
                    for target in stmt.targets:
                        if isinstance(target, ast.Name) and target.id in forbidden:
                            violations.append("%s:%d %s = ..." % (mod, stmt.lineno, target.id))
                elif isinstance(stmt, ast.ImportFrom):
                    for alias in stmt.names:
                        bound = alias.asname or alias.name
                        if bound in forbidden:
                            violations.append("%s:%d imports %s" % (mod, stmt.lineno, bound))
        self.assertEqual(
            violations,
            [],
            "Legacy on_order/on_trade aliases cause duplicate execution callbacks in QMT: %r" % (violations,),
        )

    def test_layer0_foundation_modules_do_not_depend_on_upper_layers(self):
        """Layer 0 modules must stay pure and free of service/adapter/compat/transport-impl imports."""
        layer0 = (
            "bigqmt_signal_trader._coerce",
            "bigqmt_signal_trader.rpc_codec",
            "bigqmt_signal_trader.rpc_methods",
            "bigqmt_signal_trader.code_utils",
            "bigqmt_signal_trader.models",
            "bigqmt_signal_trader.contracts",
            "bigqmt_signal_trader.version",
            "bigqmt_signal_trader.order_id",
            "bigqmt_signal_trader.option_order_type",
            "bigqmt_signal_trader.strategy_warmup",
            "bigqmt_signal_trader.transports.base",
            "bigqmt_signal_trader.transports._ipc_common",
        )
        forbidden = (
            "bigqmt_signal_trader.vk_rpc",
            "bigqmt_signal_trader.rpc_service",
            "bigqmt_signal_trader.xtquant_compat",
            "bigqmt_signal_trader.compat",
            "bigqmt_signal_trader.adapters",
            "bigqmt_signal_trader.runner",
            "bigqmt_signal_trader.adapter_factory",
            "bigqmt_signal_trader.transports.vk_transport",
            "bigqmt_signal_trader.transports.zmq_transport",
            "bigqmt_signal_trader.transports.mysql_transport",
            "bigqmt_signal_trader.transports.serial_transport",
            "bigqmt_signal_trader.transports.pipe_transport",
            "bigqmt_signal_trader.transports.shm_transport",
            "bigqmt_signal_trader.transports.copydata_transport",
            "bigqmt_signal_trader.transports.factory",
        )
        violations = []
        for mod in layer0:
            self.assertIn(mod, self.modules, "Missing expected Layer 0 module: %s" % mod)
            for imp in sorted(self.all_edges[mod]):
                if _matches_any(imp, forbidden):
                    violations.append("%s -> %s" % (mod, imp))
        self.assertEqual(violations, [], "Layer 0 upward dependency detected: %r" % (violations,))

    def test_transport_layer_isolation(self):
        """Transports must not depend on RPC handlers/service or compat; _win_* must not import transports."""
        forbidden_for_all_transports = (
            "bigqmt_signal_trader.vk_rpc",
            "bigqmt_signal_trader.rpc_service",
            "bigqmt_signal_trader.xtquant_compat",
            "bigqmt_signal_trader.compat",
        )
        forbidden_for_win_helpers = (
            "bigqmt_signal_trader.transports.pipe_transport",
            "bigqmt_signal_trader.transports.copydata_transport",
            "bigqmt_signal_trader.transports.shm_transport",
            "bigqmt_signal_trader.transports.vk_transport",
            "bigqmt_signal_trader.transports.serial_transport",
            "bigqmt_signal_trader.transports.zmq_transport",
            "bigqmt_signal_trader.transports.mysql_transport",
            "bigqmt_signal_trader.transports.factory",
        )
        violations = []
        for mod in sorted(self.modules):
            if not mod.startswith("bigqmt_signal_trader.transports."):
                continue
            for imp in sorted(self.all_edges[mod]):
                if _matches_any(imp, forbidden_for_all_transports):
                    violations.append("%s -> %s" % (mod, imp))
                if mod.startswith("bigqmt_signal_trader.transports._win_") and _matches_any(
                    imp, forbidden_for_win_helpers
                ):
                    violations.append("%s -> %s" % (mod, imp))
        self.assertEqual(violations, [], "Transport layer isolation violation: %r" % (violations,))

    def test_server_and_adapters_never_import_client_compat(self):
        """QMT server, adapters, and transports must not depend on client compat layers."""
        client_side = (
            "bigqmt_signal_trader",
            "bigqmt_signal_trader.xtquant_compat",
            "bigqmt_signal_trader.compat",
            "bigqmt_signal_trader.option_analytics_client",
            "bigqmt_signal_trader.init_config",
            "bigqmt_signal_trader.client_config",
            "bigqmt_signal_trader.qmt_launcher",
        )
        forbidden = (
            "bigqmt_signal_trader.xtquant_compat",
            "bigqmt_signal_trader.compat",
        )
        violations = []
        for mod in sorted(self.modules):
            if not mod.startswith("bigqmt_signal_trader."):
                continue
            if _matches_any(mod, client_side):
                continue
            for imp in sorted(self.all_edges[mod]):
                if _matches_any(imp, forbidden):
                    violations.append("%s -> %s" % (mod, imp))
        self.assertEqual(violations, [], "Server-to-client compat dependency detected: %r" % (violations,))

    def test_qmt_side_modules_do_not_import_dotenv_or_init_config_at_top_level(self):
        """QMT-side runtime/strategy/adapter/transport modules must not import .env loaders or CLI wizards."""
        qmt_prefixes = (
            "bigqmt_signal_trader_strategy",
            "bigqmt_signal_trader_vk_rpc_runtime",
            "bigqmt_signal_trader.adapters",
            "bigqmt_signal_trader.transports",
            "bigqmt_signal_trader.vk_rpc",
            "bigqmt_signal_trader.rpc_service",
            "bigqmt_signal_trader.rpc_codec",
            "bigqmt_signal_trader.rpc_methods",
            "bigqmt_signal_trader.runner",
            "bigqmt_signal_trader.runtime_bigqmt",
            "bigqmt_signal_trader.strategy_warmup",
        )
        forbidden = ("dotenv", "bigqmt_signal_trader.init_config")
        violations = []
        for mod in sorted(self.modules):
            if not _matches_any(mod, qmt_prefixes):
                continue
            for imp in sorted(self.top_edges[mod]):
                if _matches_any(imp, forbidden):
                    violations.append("%s -> %s" % (mod, imp))
        self.assertEqual(violations, [], "Disallowed QMT-side top-level import: %r" % (violations,))

    def test_no_shadowed_top_level_definitions(self):
        """No tracked module in src/, scripts/, or tests/ may silently shadow an earlier top-level def or class.

        Recurring ablation failure guard: 4/9 Task-2 runs introduced duplicate top-level
        helpers (F811) in scripts/build_single_file.py that slipped past src/-only checks.
        """
        shadows = []
        for base in ("src", "scripts", "tests"):
            base_dir = os.path.join(ROOT, base)
            if not os.path.isdir(base_dir):
                continue
            for directory, dirs, files in os.walk(base_dir):
                dirs[:] = sorted(d for d in dirs if d != "__pycache__")
                for filename in sorted(files):
                    if not filename.endswith(".py") or filename.endswith("_ALL_IN_ONE.py"):
                        continue
                    path = os.path.join(directory, filename)
                    rel = os.path.relpath(path, ROOT).replace(os.sep, "/")
                    _source, tree = _parse_module(path)
                    seen = {}
                    for stmt in tree.body:
                        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                            if stmt.name in seen:
                                shadows.append(
                                    "%s:%s (lines %d and %d)" % (rel, stmt.name, seen[stmt.name], stmt.lineno)
                                )
                            seen[stmt.name] = stmt.lineno
        self.assertEqual(shadows, [], "Shadowed top-level definitions found: %r" % (shadows,))

    def test_no_shadowed_class_methods(self):
        """No class in src/ or scripts/ may silently redefine an earlier method (excluding property setters)."""
        shadows = []
        for base in ("src", "scripts"):
            base_dir = os.path.join(ROOT, base)
            if not os.path.isdir(base_dir):
                continue
            for directory, dirs, files in os.walk(base_dir):
                dirs[:] = sorted(d for d in dirs if d != "__pycache__")
                for filename in sorted(files):
                    if not filename.endswith(".py") or filename.endswith("_ALL_IN_ONE.py"):
                        continue
                    path = os.path.join(directory, filename)
                    rel = os.path.relpath(path, ROOT).replace(os.sep, "/")
                    _source, tree = _parse_module(path)
                    for node in ast.walk(tree):
                        if not isinstance(node, ast.ClassDef):
                            continue
                        seen = {}
                        for stmt in node.body:
                            if not isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                                continue
                            is_setter = any(
                                isinstance(dec, ast.Attribute) and dec.attr in ("setter", "deleter")
                                for dec in stmt.decorator_list
                            )
                            if is_setter:
                                continue
                            if stmt.name in seen:
                                shadows.append(
                                    "%s:%s.%s (lines %d and %d)" % (rel, node.name, stmt.name, seen[stmt.name], stmt.lineno)
                                )
                            seen[stmt.name] = stmt.lineno
        self.assertEqual(shadows, [], "Shadowed class methods found: %r" % (shadows,))

    def test_single_file_builder_and_packaged_template_are_identical(self):
        """scripts/build_single_file.py and its packaged .txt template must stay byte-identical."""
        builder = os.path.join(ROOT, "scripts", "build_single_file.py")
        packaged = os.path.join(
            SRC, "bigqmt_signal_trader", "_singlefile", "build_single_file.py.txt"
        )
        with io.open(builder, "rb") as handle:
            builder_bytes = handle.read()
        with io.open(packaged, "rb") as handle:
            packaged_bytes = handle.read()
        self.assertEqual(
            builder_bytes,
            packaged_bytes,
            "scripts/build_single_file.py diverged from _singlefile/build_single_file.py.txt",
        )

    def test_decomposed_module_size_ratchets(self):
        """Prevent previously split god-modules from silently growing back."""
        ratchets = {
            "bigqmt_signal_trader.xtquant_compat": 750,
            "bigqmt_signal_trader.vk_rpc": 3100,
            "bigqmt_signal_trader.adapters.market_bigqmt": 2450,
            "bigqmt_signal_trader_vk_rpc_runtime": 450,
        }
        over = []
        for mod, max_lines in ratchets.items():
            self.assertIn(mod, self.modules)
            line_count = len(self.modules[mod][1].splitlines())
            if line_count > max_lines:
                over.append("%s: %d > %d lines" % (mod, line_count, max_lines))
        self.assertEqual(over, [], "Module size ratchet exceeded: %r" % (over,))

    def test_extracted_modules_have_no_undefined_names(self):
        """Static undefined-name check on decomposed modules to catch missing imports."""
        import builtins as _builtins

        builtin_names = set(dir(_builtins)) | {
            "__file__", "__name__", "__doc__", "__package__", "__spec__", "__builtins__",
        }
        checked = (
            "bigqmt_signal_trader._coerce",
            "bigqmt_signal_trader.rpc_codec",
            "bigqmt_signal_trader.rpc_methods",
            "bigqmt_signal_trader.rpc_service",
            "bigqmt_signal_trader.client_config",
            "bigqmt_signal_trader.strategy_warmup",
            "bigqmt_signal_trader.transports._ipc_common",
            "bigqmt_signal_trader.compat.models",
            "bigqmt_signal_trader.compat.market_data",
            "bigqmt_signal_trader.compat.xtdata",
            "bigqmt_signal_trader.compat.xttrader",
            "bigqmt_signal_trader.adapters._market_frames",
            "bigqmt_signal_trader.adapters._financial_fields",
        )

        def _collect_targets(target, scope):
            if isinstance(target, ast.Name):
                scope.add(target.id)
            elif isinstance(target, (ast.Tuple, ast.List)):
                for elem in target.elts:
                    _collect_targets(elem, scope)
            elif isinstance(target, ast.Starred):
                _collect_targets(target.value, scope)

        def _gather_bindings(stmts, scope):
            for st in stmts:
                if isinstance(st, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    scope.add(st.name)
                elif isinstance(st, ast.Import):
                    for a in st.names:
                        scope.add(a.asname or a.name.split(".")[0])
                elif isinstance(st, ast.ImportFrom):
                    for a in st.names:
                        scope.add(a.asname or a.name)
                elif isinstance(st, ast.Assign):
                    for t in st.targets:
                        _collect_targets(t, scope)
                elif isinstance(st, (ast.AugAssign, ast.AnnAssign)):
                    _collect_targets(st.target, scope)
                elif isinstance(st, (ast.For, ast.AsyncFor)):
                    _collect_targets(st.target, scope)
                    _gather_bindings(st.body, scope)
                    _gather_bindings(st.orelse, scope)
                elif isinstance(st, (ast.With, ast.AsyncWith)):
                    for item in st.items:
                        if item.optional_vars is not None:
                            _collect_targets(item.optional_vars, scope)
                    _gather_bindings(st.body, scope)
                elif isinstance(st, ast.Try):
                    _gather_bindings(st.body, scope)
                    _gather_bindings(st.orelse, scope)
                    _gather_bindings(st.finalbody, scope)
                    for h in st.handlers:
                        if h.name:
                            scope.add(h.name)
                        _gather_bindings(h.body, scope)
                elif isinstance(st, (ast.If, ast.While)):
                    _gather_bindings(st.body, scope)
                    _gather_bindings(st.orelse, scope)

        undefined = []
        for mod in checked:
            self.assertIn(mod, self.modules)
            tree = self.modules[mod][2]
            mod_scope = set(builtin_names)
            _gather_bindings(tree.body, mod_scope)

            def _visit_scope(node, parent_scope):
                local = set(parent_scope)
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    for a in node.args.posonlyargs + node.args.args + node.args.kwonlyargs:
                        local.add(a.arg)
                    if node.args.vararg:
                        local.add(node.args.vararg.arg)
                    if node.args.kwarg:
                        local.add(node.args.kwarg.arg)
                _gather_bindings(getattr(node, "body", []), local)

                def _check_expr(expr, scope):
                    if isinstance(expr, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        for d in expr.args.defaults + [x for x in expr.args.kw_defaults if x]:
                            _check_expr(d, scope)
                        _visit_scope(expr, scope)
                        return
                    if isinstance(expr, ast.ClassDef):
                        for b in expr.bases:
                            _check_expr(b, scope)
                        _visit_scope(expr, scope)
                        return
                    if isinstance(expr, ast.Lambda):
                        lscope = set(scope)
                        for a in expr.args.posonlyargs + expr.args.args + expr.args.kwonlyargs:
                            lscope.add(a.arg)
                        if expr.args.vararg:
                            lscope.add(expr.args.vararg.arg)
                        if expr.args.kwarg:
                            lscope.add(expr.args.kwarg.arg)
                        _check_expr(expr.body, lscope)
                        return
                    if isinstance(expr, (ast.ListComp, ast.SetComp, ast.GeneratorExp, ast.DictComp)):
                        cscope = set(scope)
                        for gen in expr.generators:
                            _check_expr(gen.iter, cscope)
                            _collect_targets(gen.target, cscope)
                            for cond in gen.ifs:
                                _check_expr(cond, cscope)
                        if isinstance(expr, ast.DictComp):
                            _check_expr(expr.key, cscope)
                            _check_expr(expr.value, cscope)
                        else:
                            _check_expr(expr.elt, cscope)
                        return
                    if isinstance(expr, ast.NamedExpr):
                        _check_expr(expr.value, scope)
                        scope.add(expr.target.id)
                        return
                    if isinstance(expr, ast.Name) and isinstance(expr.ctx, ast.Load):
                        if expr.id not in scope:
                            undefined.append("%s:%d %s" % (mod, expr.lineno, expr.id))
                        return
                    for child in ast.iter_child_nodes(expr):
                        _check_expr(child, scope)

                for st in getattr(node, "body", []):
                    _check_expr(st, local)

            _visit_scope(tree, mod_scope)

        self.assertEqual(undefined, [], "Undefined names detected: %r" % (undefined,))


if __name__ == "__main__":
    unittest.main()
