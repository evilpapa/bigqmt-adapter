"""在本地解释器中运行大 QMT 的串口单文件策略。"""

import argparse
import base64
from contextlib import redirect_stdout
import importlib.util
import json
import linecache
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import ModuleType, SimpleNamespace
from uuid import uuid4


ACCOUNT = "qmt-simulator"
STOCK = "000001.SZ"
BUILDER = Path(__file__).with_name("build_single_file.py").resolve()
ORDER_SCENARIOS = ("success", "reject", "unknown", "timeout", "delayed")


class FakeOrderGateway:
    """Native QMT stand-in. The real gateway still converts orders and trades."""

    source = "QMT_SIM_BRIDGE"

    def __init__(self, observe):
        self.observe = observe
        self.scenario = "success"
        self.calls = 0
        self.orders = []
        self.trades = []
        self.pending = []
        self.events = []

    def passorder(self, op_type, order_type, account, symbol, price_type, price, volume,
                  strategy, quick_trade, remark, context):
        if account != ACCOUNT:
            raise PermissionError("mock account required")
        if op_type not in (23, 24) or order_type != 1101 or "." not in symbol or volume <= 0:
            raise ValueError("mock gateway supports stock buy/sell by share quantity")
        self.calls += 1
        if self.scenario == "timeout":
            raise TimeoutError("simulated native timeout")
        if self.scenario == "unknown":
            return None
        code, exchange = symbol.rsplit(".", 1)
        order = SimpleNamespace(
            m_strAccountID=ACCOUNT, m_strOrderSysID="mock-order-%04d" % self.calls,
            m_strRemark=remark, m_strSource=self.source, m_strInstrumentID=code,
            m_strExchangeID=exchange, m_nOffsetFlag=48 if op_type == 23 else 49,
            m_nOpType=op_type, m_nVolumeTotalOriginal=volume, m_nOrderPriceType=price_type,
            m_dLimitPrice=price, m_strInsertTime=int(time.time()),
            m_nOrderStatus=56, m_nVolumeTraded=volume, m_dTradedPrice=price,
            m_dTradeAmount=round(volume * price, 2),
        )
        if self.scenario == "reject":
            order.m_nOrderStatus = 57
            order.m_nVolumeTraded = 0
            order.m_dTradedPrice = order.m_dTradeAmount = 0
            self._report(order, None)
            return False
        trade = SimpleNamespace(**vars(order), m_strTradeID="mock-deal-%04d" % self.calls,
                                m_strTradeTime=order.m_strInsertTime, m_nVolume=volume, m_dPrice=price)
        if self.scenario == "delayed":
            self.pending.append((order, trade))
            return None
        self._report(order, trade)
        return 0

    def _report(self, order, trade):
        self.orders.append(order)
        self.events.append(self.observe("order", order))
        if trade is not None:
            self.trades.append(trade)
            self.events.append(self.observe("trade", trade))

    def advance(self):
        for order, trade in self.pending:
            self._report(order, trade)
        self.pending.clear()

    def query(self, account, account_type, kind, strategy=""):
        if account != ACCOUNT or account_type != "STOCK" or strategy not in ("", self.source):
            return []
        return list(self.orders if kind == "ORDER" else self.trades if kind == "DEAL" else ())


class MockOrderRpc:
    """In-process RPC harness using the normal gateway, handlers and dedup."""

    def __init__(self):
        src = str(BUILDER.parents[1] / "src")
        if src not in sys.path:
            sys.path.insert(0, src)
        from bigqmt_signal_trader.adapters.order_bigqmt import BigQmtOrderGateway
        from bigqmt_signal_trader.exec_events import (
            audit_broker_observation, normalize_order_event, normalize_trade_event,
        )
        from bigqmt_signal_trader.vk_rpc import BigQmtRpcHandlers, VkPubSubRpcService

        def observe(kind, row):
            normalize = normalize_order_event if kind == "order" else normalize_trade_event
            event = normalize(row, ACCOUNT)
            audit_broker_observation(event, source="mock")
            return event

        class FixedAccountGateway(BigQmtOrderGateway):
            def _resolve_account_type(self, account_id):
                return "STOCK"

        self.fake = FakeOrderGateway(observe)
        gateway = FixedAccountGateway(
            None, passorder_func=self.fake.passorder, get_trade_detail_data_func=self.fake.query,
            account_id=ACCOUNT,
        )
        handlers = BigQmtRpcHandlers(
            ACCOUNT, None, None, order_gateway=gateway, allow_order_methods=True,
            allowed_methods={"ping", "get_request_outcome", "submit_order", "submit_orders_batch",
                             "passorder", "query_orders", "query_trades"},
            order_settle_timeout_seconds=0,
        )
        self.reply = None
        transport = SimpleNamespace(send_response=self._receive)
        self.service = VkPubSubRpcService(None, handlers, account_id=ACCOUNT, transport=transport,
                                         background_threads=False, heavy_offload=False,
                                         slow_request_seconds=0)

    def _receive(self, request, response):
        self.reply = response

    def request(self, request, scenario="success"):
        if scenario not in ORDER_SCENARIOS:
            raise ValueError("unknown mock scenario")
        self.fake.scenario = scenario
        self.reply = None
        result = self.service.process_request(request)
        self.service.settle_pending_orders()
        return self.reply if self.reply is not None else result

    def take_events(self):
        events = self.fake.events[:]
        self.fake.events.clear()
        return events


def run_mock_orders(lines, output):
    rpc = MockOrderRpc()
    for line in lines:
        if not line.strip():
            continue
        item = json.loads(line)
        if not isinstance(item, dict):
            raise ValueError("each mock input line must be a JSON object")
        if item == {"advance": True}:
            rpc.fake.advance()
        else:
            request = dict(item)
            scenario = request.pop("scenario", "success")
            print(json.dumps(rpc.request(request, scenario), ensure_ascii=False), file=output, flush=True)
        for event in rpc.take_events():
            print(json.dumps({"type": "event", "data": event}, ensure_ascii=False), file=output, flush=True)


class MemoryPort:
    def __init__(self):
        self.buffer = bytearray()
        self.lock = threading.Lock()
        self.peer = None
        self.closed = False

    @property
    def in_waiting(self):
        with self.lock:
            return len(self.buffer)

    def read(self, size):
        with self.lock:
            data = bytes(self.buffer[:size])
            del self.buffer[:size]
        return data

    def write(self, data):
        with self.peer.lock:
            self.peer.buffer.extend(data)
        return len(data)

    def close(self):
        self.closed = True


class SimulatedContext:
    stockcode = STOCK
    period = "1m"
    do_back_test = False

    def __init__(self):
        self.account = None
        self.timers = {}
        self.strategy_thread = threading.get_ident()
        self.last_bar = False

    def set_account(self, account):
        self.account = account

    def run_time(self, name, interval, start_time):
        self.timers[name] = (interval, start_time)

    def is_last_bar(self):
        return self.last_bar

    def get_full_tick(self, codes):
        return {STOCK: {"lastPrice": 10.0, "volume": 1000}} if STOCK in codes else {}

    def get_financial_data(self, *args, **kwargs):
        return {}

    def get_trade_detail_data(self, account, account_type, detail_type, strategy_name=""):
        if threading.get_ident() != self.strategy_thread:
            raise RuntimeError("模拟账户数据须在策略线程读取")
        if account != self.account or detail_type.upper() not in ("ACCOUNT", "ASSET"):
            return []
        return [SimpleNamespace(m_dAvailable=9_000.0, m_dBalance=10_000.0,
                                m_dMarketValue=1_000.0, m_dFrozenCash=0.0)]

    def reject_trade(self, *args, **kwargs):
        raise RuntimeError("模拟器禁止调用下单和撤单")


class StrategyIOGuard:
    FILE_EVENTS = frozenset((
        "open", "os.listdir", "os.scandir", "os.mkdir", "os.remove", "os.rename",
        "os.rmdir", "os.chmod", "os.link", "os.symlink", "os.truncate",
        "os.utime", "os.system",
    ))

    def __init__(self):
        self.active = False
        self.attempts = set()
        self.stat = os.stat
        self.lstat = os.lstat
        sys.addaudithook(self.audit)

    def block(self, event, caller):
        self.attempts.add((event, caller.f_code.co_filename, caller.f_lineno))
        raise PermissionError(f"策略尝试外部 I/O ({event})")

    def audit(self, event, args):
        if not self.active or (
            event not in self.FILE_EVENTS and not event.startswith(("socket.", "subprocess."))
        ):
            return
        caller = sys._getframe(1)
        importing = caller.f_code.co_filename == "<frozen importlib._bootstrap_external>"
        if importing and event == "open":
            flags = args[2]
            access_mask = getattr(os, "O_ACCMODE", os.O_WRONLY | os.O_RDWR)
            if not flags & (access_mask | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                return
        if importing and event == "os.listdir":
            return
        self.block(event, caller)

    def check_stat(self, func, path, *args, **kwargs):
        caller = sys._getframe(2)
        if caller.f_code.co_filename != "<frozen importlib._bootstrap_external>":
            self.block(f"os.{func.__name__}", caller)
        return func(path, *args, **kwargs)

    def __enter__(self):
        self.active = True
        os.stat = lambda *args, **kwargs: self.check_stat(self.stat, *args, **kwargs)
        os.lstat = lambda *args, **kwargs: self.check_stat(self.lstat, *args, **kwargs)
        return self

    def __exit__(self, exc_type, exc, traceback):
        os.stat, os.lstat = self.stat, self.lstat
        self.active = False
        if self.attempts:
            details = "\n".join(f"  {event}  {file}:{line}"
                                for event, file, line in sorted(self.attempts))
            raise RuntimeError(f"检测到策略尝试外部 I/O\n{details}") from exc


class SerialSession:
    def __init__(self, wire, tick, timeout):
        self.wire = wire
        self.tick = tick
        self.timeout = timeout
        self.session = self.wait_for(lambda frame: frame["type"] == "hello")["session"]

    def wait_for(self, match):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            for frame in self.wire.read_frames(1):
                if match(frame):
                    return frame
            self.tick()
            time.sleep(0.002)
        raise RuntimeError("等待模拟串口消息超时，请查看上方的策略日志")

    def request(self, method, params=None):
        request_id = uuid4().hex
        request = dict(schema_version=1, request_id=request_id, account_id=ACCOUNT,
                       method=method, params=params or {}, timeout_seconds=self.timeout,
                       _sent_at=time.time())
        self.wire.begin(dict(type="request", session=self.session, request=request))
        while self.wire.writing:
            self.wire.write_step()
        return self.wait_for(
            lambda frame: frame["type"] == "response"
            and frame["response"]["request_id"] == request_id
        )["response"]


def run_demo(session, namespace, context):
    for method, params, matches in (
        ("ping", {}, lambda data: data["pong"] is True),
        ("get_asset", {}, lambda data: data["cash"] == 9_000.0),
        ("get_full_tick", {"codes": [STOCK]}, lambda data: data[STOCK]["lastPrice"] == 10.0),
    ):
        response = session.request(method, params)
        if not response["ok"] or not matches(response["data"]):
            raise RuntimeError(f"{method} 的模拟结果异常 {response}")
        print(f"[simulate_qmt] {method} OK")

    event_fields = dict(m_strAccountID=ACCOUNT, m_strInstrumentID="000001",
                        m_strExchangeID="SZ", m_strOrderSysID="sim-1")
    for callback, event_type, fields in (
        ("order_callback", "order", dict(m_nOrderStatus=50, m_nVolumeTotalOriginal=100,
                                        m_dLimitPrice=10.0)),
        ("deal_callback", "trade", dict(m_strTradeID="sim-deal-1", m_nVolume=100,
                                       m_dPrice=10.0)),
    ):
        namespace[callback](context, SimpleNamespace(**event_fields, **fields))
        frame = session.wait_for(lambda frame: frame["type"] == "event"
                                 and frame["data"].get("event_type") == event_type)
        if frame["data"].get("order_sys_id") != "sim-1":
            raise RuntimeError(f"{callback} 的模拟回报异常 {frame}")
        print(f"[simulate_qmt] {callback} OK")
    return True


def cache_source(path, source):
    entry = (len(source), None, source.splitlines(keepends=True), path)
    linecache.cache[path] = entry
    linecache.cache[os.path.normcase(os.path.abspath(path))] = entry


def compile_strategy(path):
    source = path.read_bytes()
    code = compile(source, str(path), "exec")
    cache_source(str(path), importlib.util.decode_source(source))
    return code


def run_strategy(code, method, params, timeout):
    context = SimulatedContext()
    strategy_port, client_port = MemoryPort(), MemoryPort()
    strategy_port.peer, client_port.peer = client_port, strategy_port
    serial = ModuleType("serial")
    serial.Serial = lambda **options: strategy_port
    sys.modules["serial"] = serial
    namespace = {
        "__name__": "__qmt_strategy__",
        "get_trade_detail_data": context.get_trade_detail_data,
        "passorder": context.reject_trade,
        "cancel": context.reject_trade,
    }

    with StrategyIOGuard():
        try:
            exec(code, namespace)
            config = namespace["BIGQMT_CONFIG"]
            if str(config.get("transport", "")).lower() != "serial":
                raise RuntimeError("模拟器仅支持 transport='serial' 的单文件策略")
            if namespace["BIGQMT_ACCOUNT_ID"] != ACCOUNT:
                raise RuntimeError("单文件策略须从 BIGQMT_ACCOUNT_ID 读取模拟账号")
            for path, encoded in namespace["_EMBEDDED_SOURCES"].items():
                cache_source(path, importlib.util.decode_source(base64.b64decode(encoded)))
            if namespace["init"](context) is None or context.account != ACCOUNT:
                raise RuntimeError("init 未成功初始化模拟账户")
            if "adjust" not in context.timers:
                raise RuntimeError("策略未通过 run_time 注册 adjust")
            namespace["handlebar"](context)
            context.last_bar = True
            namespace["handlebar"](context)

            def tick():
                for callback in context.timers:
                    namespace[callback](context)

            load = namespace["_load_local_module"]
            frames = load("bigqmt_signal_trader.transports.serial_transport").SerialFrames
            session = SerialSession(frames(client_port), tick, timeout)
            if method:
                response = session.request(method, params)
                print(json.dumps(response, ensure_ascii=False, indent=2))
                return response["ok"]
            return run_demo(session, namespace, context)
        finally:
            stop = namespace.get("stop")
            if stop is not None:
                stop(context)
                if "adjust" in context.timers and not strategy_port.closed and sys.exc_info()[0] is None:
                    raise RuntimeError("stop 未关闭模拟串口")


def main():
    # The subprocess test harness and tools consume UTF-8 output on Windows too.
    for stream in (sys.stdout, sys.stderr):
        if not stream.isatty():
            stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("strategy", nargs="?", type=Path, help="已有单文件，省略则从当前源码临时构建")
    parser.add_argument("--rpc", metavar="METHOD", help="运行一个指定的 RPC，省略则执行内置检查")
    parser.add_argument("--params", type=json.loads, default={}, help="RPC 参数，接受 JSON 对象")
    parser.add_argument("--timeout", type=float, default=3.0, help="每条串口消息的等待秒数")
    parser.add_argument("--mock-orders", action="store_true",
                        help="使用进程内模拟委托网关，从标准输入读取 JSON Lines")
    args = parser.parse_args()
    if args.mock_orders and (args.strategy or args.rpc or args.params):
        parser.error("--mock-orders 通过标准输入接收请求，不与策略文件或 --rpc/--params 一起使用")
    if not isinstance(args.params, dict) or (args.params and not args.rpc):
        parser.error("--params 必须为 JSON 对象，并与 --rpc 一起使用")
    if not 0 < args.timeout < float("inf"):
        parser.error("--timeout 必须是有限的正数")

    for name in tuple(os.environ):
        if name.startswith("BIGQMT_"):
            del os.environ[name]
    os.environ["BIGQMT_ACCOUNT_ID"] = ACCOUNT
    sys.dont_write_bytecode = True
    if args.mock_orders:
        output = sys.stdout
        try:
            with redirect_stdout(sys.stderr):
                run_mock_orders(sys.stdin, output)
        except ValueError:
            print("[simulate_qmt] 无效的模拟请求，请检查 JSON Lines 和 scenario", file=sys.stderr)
            return 2
        return 0
    try:
        if args.strategy is None:
            with tempfile.TemporaryDirectory() as build_dir:
                build_path = Path(build_dir)
                (build_path / ".env").write_text("BIGQMT_ADAPTER=serial\n", encoding="utf-8")
                output = build_path / "strategy.py"
                subprocess.run([sys.executable, str(BUILDER)], check=True,
                               cwd=build_dir,
                               env=dict(os.environ, BIGQMT_BUILD_OUT=str(output)))
                code = compile_strategy(output)
        else:
            code = compile_strategy(args.strategy)
        script = Path(__file__).resolve()
        cache_source(str(script), script.read_text(encoding="utf-8"))
        passed = run_strategy(code, args.rpc, args.params, args.timeout)
    except (OSError, RuntimeError, SyntaxError, subprocess.CalledProcessError) as exc:
        print(f"[simulate_qmt] 失败 {exc}", file=sys.stderr)
        return 1
    if passed:
        print("[simulate_qmt] 检查通过，策略已停止")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
