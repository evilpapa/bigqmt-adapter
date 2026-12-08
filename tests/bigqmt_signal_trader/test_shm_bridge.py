"""Exercise ShmVkBridge over real Windows SHM alongside direct local SHM clients."""

import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest

from test_serial_bridge import ACCOUNT, REPLY_PREFIX, REQUEST_QUEUE, MemoryVk, pump_until, request
from bigqmt_signal_trader.shm_vk_bridge import ShmVkBridge
from bigqmt_signal_trader.transports.base import TransportError, TransportTimeout
from bigqmt_signal_trader.transports.shm_transport import SharedMemoryTransport
from bigqmt_signal_trader.vk_rpc import encode_rpc_request_payload


ROOT = Path(__file__).resolve().parents[2]
windows = pytest.mark.skipif(sys.platform != "win32", reason="uses real Windows named SHM")


def _reply(incoming, data=None):
    return {
        "schema_version": 1,
        "request_id": incoming["request_id"],
        "account_id": incoming["account_id"],
        "method": incoming["method"],
        "ok": True,
        "data": data,
        "error": "",
    }


def test_shm_bridge_validation_and_uncertain_order_guard():
    memory = MemoryVk()
    calls = []

    class FakeShm:
        max_request_bytes = 4096
        max_response_bytes = 4096

        def probe_server(self):
            return True

        def send_request(self, req, timeout):
            calls.append((req["request_id"], req["method"], timeout))
            if req["request_id"] == "busy-order":
                raise TransportTimeout("SHM endpoint busy; request not dispatched")
            if req["request_id"] == "lost-order":
                raise TransportTimeout("SHM RPC timed out after submission; outcome may be unknown")
            return _reply(req, {"ok": True})

    bridge = ShmVkBridge(memory, FakeShm(), ACCOUNT, probe_interval=0.01)

    # Wrong batch account is rejected before touching SHM.
    memory.rpush(REQUEST_QUEUE, request("wrong-account", "cancel_order_stock_batch", params={
        "items": [{"account_id": "other-account", "order_id": "1"}],
    }))
    assert bridge.step() is True
    assert "different account" in json.loads(memory.get(REPLY_PREFIX + "wrong-account"))["error"]
    assert not calls

    # Order without fresh _sent_at is rejected before touching SHM.
    stale_order = json.dumps({
        "schema_version": 1, "request_id": "no-ts", "account_id": ACCOUNT,
        "method": "order_stock", "params": {}, "timeout_seconds": 5,
    })
    memory.rpush(REQUEST_QUEUE, stale_order)
    assert bridge.step() is True
    assert "timestamp" in json.loads(memory.get(REPLY_PREFIX + "no-ts"))["error"]
    assert not calls

    # Definitely-not-dispatched busy timeout does NOT mark uncertain write.
    memory.rpush(REQUEST_QUEUE, request("busy-order", "order_stock"))
    assert bridge.step() is True
    assert "not dispatched" in json.loads(memory.get(REPLY_PREFIX + "busy-order"))["error"]
    assert "busy-order" not in bridge._uncertain_writes

    # Timeout after submission marks uncertain write and refuses replay & outcome lookup.
    memory.rpush(REQUEST_QUEUE, request("lost-order", "order_stock"))
    assert bridge.step() is True
    assert "lost-order" in bridge._uncertain_writes

    memory.rpush(REQUEST_QUEUE, request("lost-order", "order_stock"))
    assert bridge.step() is True
    retry_resp = json.loads(memory.get(REPLY_PREFIX + "lost-order"))
    assert retry_resp["ok"] is False and "query orders and trades" in retry_resp["error"]

    memory.rpush(REQUEST_QUEUE, request("check-outcome", "get_request_outcome",
                                        params={"request_id": "lost-order"}))
    assert bridge.step() is True
    outcome_resp = json.loads(memory.get(REPLY_PREFIX + "check-outcome"))
    assert outcome_resp["ok"] is False and "query orders and trades" in outcome_resp["error"]
    assert [item[0] for item in calls] == ["busy-order", "lost-order"]


@windows
def test_shm_bridge_lifecycle_reconnect_and_direct_client_coexistence():
    ns = "test-" + uuid4().hex
    server = SharedMemoryTransport(account_id=ACCOUNT, namespace=ns,
                                   max_request_bytes=8192, max_response_bytes=65536)
    bridge_shm = SharedMemoryTransport(account_id=ACCOUNT, namespace=ns,
                                       max_request_bytes=8192, max_response_bytes=65536)
    direct_client = SharedMemoryTransport(account_id=ACCOUNT, namespace=ns,
                                          max_request_bytes=8192, max_response_bytes=65536)
    memory = MemoryVk()
    bridge = ShmVkBridge(memory, bridge_shm, ACCOUNT, probe_interval=0.01)

    stop_pump = threading.Event()

    def pump_server():
        while not stop_pump.is_set():
            server.drain_request_queue()
            time.sleep(0.001)

    pumper = threading.Thread(target=pump_server, daemon=True)
    pumper.start()
    try:
        # 1. Bridge starts before QMT SHM server: stays not ready, does not pop VK queue.
        memory.rpush(REQUEST_QUEUE, request("before-start", "ping"))
        assert bridge.step() is False
        assert bridge._shm_ready is False
        assert memory.get(REPLY_PREFIX + "before-start") is None

        # 2. QMT SHM server starts: bridge discovers it and forwards queued request.
        server.start_receiving(lambda incoming: _reply(incoming, {"via": incoming["method"], "gen": 1}))
        time.sleep(0.02)
        pump_until(bridge.step, lambda: memory.get(REPLY_PREFIX + "before-start") is not None)
        assert bridge._shm_ready is True
        assert json.loads(memory.get(REPLY_PREFIX + "before-start"))["data"] == {"via": "ping", "gen": 1}

        # 3. Local Windows Python direct client shares the exact same SHM endpoint seamlessly.
        direct_resp = direct_client.send_request(
            {"request_id": "direct-1", "account_id": ACCOUNT, "method": "direct_ping", "params": {}}, 3)
        assert direct_resp["ok"] is True and direct_resp["data"] == {"via": "direct_ping", "gen": 1}

        # 4. QMT stops and restarts: bridge holds no stale handles, reconnects automatically.
        server.stop()
        time.sleep(0.02)
        assert bridge.step() is False
        assert bridge._shm_ready is False

        server.start_receiving(lambda incoming: _reply(incoming, {"via": incoming["method"], "gen": 2}))
        memory.rpush(REQUEST_QUEUE, request("after-restart", "get_asset"))
        time.sleep(0.02)
        pump_until(bridge.step, lambda: memory.get(REPLY_PREFIX + "after-restart") is not None)
        assert bridge._shm_ready is True
        assert json.loads(memory.get(REPLY_PREFIX + "after-restart"))["data"] == {
            "via": "get_asset", "gen": 2,
        }
    finally:
        stop_pump.set()
        pumper.join(timeout=2)
        server.stop()


def _build_shm_strategy(tmp_path, namespace, max_response_bytes=512 * 1024):
    artifact = tmp_path / "shm_strategy.py"
    shm_cfg = {"namespace": namespace, "max_request_bytes": 64 * 1024,
               "max_response_bytes": max_response_bytes}
    (tmp_path / ".env").write_text(
        "BIGQMT_ADAPTER=shm\n"
        f"BIGQMT_SHM_NAMESPACE={namespace}\n"
        f"BIGQMT_SHM_MAX_REQUEST_BYTES={shm_cfg['max_request_bytes']}\n"
        f"BIGQMT_SHM_MAX_RESPONSE_BYTES={shm_cfg['max_response_bytes']}\n",
        encoding="utf-8",
    )
    env = {key: value for key, value in os.environ.items() if not key.startswith("BIGQMT_")}
    env.update(BIGQMT_BUILD_OUT=str(artifact), BIGQMT_ACCOUNT_ID="qmt-simulator",
               BIGQMT_VK_PORT="unused-bad-port", PYTHONIOENCODING="utf-8")
    subprocess.run([sys.executable, str(ROOT / "scripts/build_single_file.py")],
                   cwd=tmp_path, env=env, check=True, capture_output=True, timeout=20)
    return artifact, env, shm_cfg


_SHM_SIMULATOR = """
import sys, time
from pathlib import Path
sys.dont_write_bytecode = True
sys.path.insert(0, sys.argv[1])
from simulate_qmt import SimulatedContext, StrategyIOGuard, compile_strategy
context = SimulatedContext()
base_get_tick = context.get_full_tick

def get_full_tick(codes):
    result = base_get_tick(codes)
    if result:
        result[next(iter(result))]['test_blob'] = 'x' * (256 * 1024)
    return result

context.get_full_tick = get_full_tick
code = compile_strategy(Path(sys.argv[2]))
ns = dict(__name__='shm_bridge_test', get_trade_detail_data=context.get_trade_detail_data,
          passorder=context.reject_trade, cancel=context.reject_trade)
with StrategyIOGuard():
    exec(code, ns)
    strategy = ns['_strategy']
    assert ns['init'](context) is not None
    assert 'adjust' in context.timers
    try:
        service = strategy._rpc_service
        assert service is not None and service.vk is None and not service.background_threads
        assert not service.handlers.market_data.native_xtdata_enabled
        assert not service.handlers.allow_order_methods
        print('QMT shm ready', flush=True)
        end = time.monotonic() + 12
        while time.monotonic() < end and service._transport._published_count < 6:
            ns['adjust'](context)
            time.sleep(0.002)
        assert service._transport._published_count == 6, service._transport._published_count
    finally:
        ns['stop'](context)
print('QMT shm bridge simulation passed', flush=True)
"""


@windows
def test_real_cross_process_shm_bridge_and_local_direct_under_qmt_io_guard(tmp_path):
    ns = "test-" + uuid4().hex
    artifact, env, shm_cfg = _build_shm_strategy(tmp_path, ns)
    account = "qmt-simulator"
    memory = MemoryVk()
    bridge_shm = SharedMemoryTransport(account_id=account, **shm_cfg)
    direct_shm = SharedMemoryTransport(account_id=account, **shm_cfg)
    bridge = ShmVkBridge(memory, bridge_shm, account, probe_interval=0.01)
    queue = "bigqmt:rpc:queue:" + account
    response_prefix = "bigqmt:rpc:resp:" + account + ":"

    with subprocess.Popen(
        [sys.executable, "-c", _SHM_SIMULATOR, str(ROOT / "scripts"), str(artifact)],
        cwd=tmp_path, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        encoding="utf-8",
    ) as process:
        try:
            methods = ("ping", "get_asset", "order_stock", "reload_deployment", "get_full_tick")
            for method in methods:
                params = {"codes": ["000001.SZ"]} if method == "get_full_tick" else {}
                memory.rpush(queue, encode_rpc_request_payload({
                    "schema_version": 1, "request_id": method, "account_id": account,
                    "method": method, "params": params, "timeout_seconds": 9, "_sent_at": time.time(),
                }))
            pump_until(bridge.step, lambda: all(memory.get(response_prefix + name) for name in methods)
                       or process.poll() is not None, timeout=10)
            # 6th call: direct local Windows Python client against the exact same QMT SHM endpoint.
            direct_resp = direct_shm.send_request({
                "schema_version": 1, "request_id": "local-direct", "account_id": account,
                "method": "get_asset", "params": {},
            }, 5)
            output = process.communicate(timeout=5)[0]
            assert process.returncode == 0, output
            assert "QMT shm bridge simulation passed" in output
            respond = lambda name: json.loads(memory.get(response_prefix + name))
            assert respond("ping")["data"]["pong"] is True
            assert respond("get_asset")["data"]["cash"] == 9000
            assert "not allowed" in respond("order_stock")["error"]
            assert respond("reload_deployment")["ok"] is False
            assert respond("get_full_tick")["data"]["000001.SZ"]["test_blob"] == "x" * (256 * 1024)
            assert direct_resp["ok"] is True and direct_resp["data"]["cash"] == 9000
        finally:
            if process.poll() is None:
                process.kill()


def test_shm_bridge_uses_zero_parse_raw_passthrough_and_pauses_snapshots_under_pressure():
    memory = MemoryVk()
    raw_calls = []
    pressure = [""]

    class RawShm:
        max_request_bytes = 65536
        max_response_bytes = 32 * 1024 * 1024

        def probe_server(self):
            return True

        def check_memory_pressure(self):
            return pressure[0]

        def send_request_raw(self, req, timeout):
            raw_calls.append(req["method"])
            if req["request_id"] == "oom-order":
                raise TransportError("SHM memory limit exceeded (not dispatched): 进程虚拟内存已达 600 MB")
            return json.dumps(_reply(req, {"rows": 50000}), separators=(",", ":")).encode("utf-8")

        def send_request(self, req, timeout):
            raise AssertionError("ShmVkBridge should forward raw bytes without full JSON decode/encode")

    bridge = ShmVkBridge(memory, RawShm(), ACCOUNT, probe_interval=0.01)
    bg_steps = []
    bridge.features.step = lambda now, send: bg_steps.append(now) or False

    # 1. Normal request forwards raw UTF-8 bytes directly to VK without send_request().
    memory.rpush(REQUEST_QUEUE, request("snap-1", "get_full_tick", params={"codes": ["SH"]}))
    assert bridge.step() is True
    assert raw_calls == ["get_full_tick"]
    stored = memory.get(REPLY_PREFIX + "snap-1")
    assert isinstance(stored, bytes)
    assert json.loads(stored)["data"] == {"rows": 50000}

    # 2. Idle step under healthy memory polls background snapshot features.
    bridge.step()
    assert len(bg_steps) == 1

    # 3. Under memory pressure, background snapshot refresh is paused.
    pressure[0] = "系统剩余虚拟内存仅 400 MB"
    bridge.step()
    assert len(bg_steps) == 1

    # 4. Memory limit error before dispatch does NOT poison order as uncertain write.
    memory.rpush(REQUEST_QUEUE, request("oom-order", "order_stock"))
    assert bridge.step() is True
    assert "oom-order" not in bridge._uncertain_writes
    err_resp = json.loads(memory.get(REPLY_PREFIX + "oom-order"))
    assert err_resp["ok"] is False and "memory limit exceeded" in err_resp["error"]
