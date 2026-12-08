"""Exercise the local wire entry and the audit around the real order RPC."""

import json
from pathlib import Path
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from bigqmt_signal_trader import order_audit
from scripts.simulate_qmt import ACCOUNT, MockOrderRpc


def order_request(request_id="private-id-1", **params):
    return {
        "schema_version": 1, "method": "order_stock", "account_id": ACCOUNT,
        "request_id": request_id,
        "params": {"stock_code": "000001.SZ", "action": "BUY", "volume": 100,
                   "price": 10, "price_type": "LIMIT", "strategy_name": "grid_demo",
                   "remark": "private-remark-1", "wait_settlement": False, **params},
    }


def audit_rows(text):
    prefix = "[bigqmt_order_audit] "
    return [json.loads(line[len(prefix):]) for line in text.splitlines() if line.startswith(prefix)]


@pytest.mark.parametrize("scenario,native_outcome,rpc_outcome,ok,events", [
    ("success", "native_value_unverified", "bridge_accepted", True, ["order", "trade"]),
    ("reject", "native_refusal_signal", "bridge_accepted", True, ["order"]),
    ("unknown", "native_no_value", "bridge_accepted", True, []),
    ("timeout", "native_timeout", "native_timeout", False, []),
])
def test_audit_preserves_rpc_and_reports_only_available_facts(capsys, scenario, native_outcome,
                                                            rpc_outcome, ok, events):
    rpc = MockOrderRpc()
    request = order_request()
    first = rpc.request(request, scenario)
    assert rpc.request(request, "success") == first
    assert rpc.fake.calls == 1
    assert first["ok"] is ok
    if ok:
        assert first["data"]["status"] == "SUBMITTED"
        assert first["data"]["order_sys_id"] is None
    observations = rpc.take_events()
    assert [event["event_type"] for event in observations] == events
    if scenario == "reject":
        assert observations[0]["status"] == 57
    output = capsys.readouterr().out
    for private in (ACCOUNT, request["request_id"], request["params"]["remark"],
                    "simulated native timeout", "mock-order-0001", "mock-deal-0001"):
        assert private not in output
    rows = audit_rows(output)
    [start] = [row for row in rows if row["stage"] == "rpc_request"]
    [native] = [row for row in rows if row["stage"] == "native_result"]
    [finish] = [row for row in rows if row["stage"] == "rpc_result"]
    assert start["request_ref"] == native["request_ref"] == finish["request_ref"]
    assert start["order_ref"] == native["order_ref"]
    assert native["strategy_name"] == "grid_demo"
    assert (native["stock_code"], native["action"], native["volume"], native["price_type"]) == (
        "000001.SZ", "BUY", 100, 11)
    assert native["outcome"] == native_outcome
    if scenario == "reject":
        assert native["native_value"] is False and native["native_type"] == "bool"
    if scenario == "unknown":
        assert native["native_type"] == "NoneType" and "native_value" not in native
    assert finish["outcome"] == rpc_outcome and finish["rpc_ok"] is ok
    assert native["elapsed_ms"] >= 0 and finish["elapsed_ms"] >= native["elapsed_ms"]
    assert [row["order_ref"] for row in rows if row["stage"] == "broker_observation"] == [
        native["order_ref"] for _ in events]


def test_validation_rejection_and_opaque_native_returns_are_redacted(capsys):
    rpc = MockOrderRpc()
    assert not rpc.request(order_request(volume=0))["ok"]
    assert rpc.fake.calls == 0
    gateway = rpc.service.handlers.order_gateway
    gateway.passorder = lambda *args: {"value": "private-return-token"}
    reply = rpc.request(order_request("private-id-2", strategy_name="valkey://user:password@host"))
    assert reply["ok"] and reply["data"]["order_sys_id"] is None
    output = capsys.readouterr().out
    assert "private-return-token" not in output and "valkey://" not in output
    rows = audit_rows(output)
    assert rows[1]["outcome"] == "validation_rejected" and rows[1]["native_calls"] == 0
    native = rows[3]
    assert native["native_type"] == "dict" and native["native_value_redacted"] is True
    assert "strategy_name" not in native and "strategy_ref" in native


def test_audit_sink_failure_cannot_affect_a_submit_or_deferred_response(monkeypatch):
    def broken_console(*args, **kwargs):
        raise RuntimeError("console unavailable")

    monkeypatch.setattr(order_audit, "print", broken_console, raising=False)
    rpc = MockOrderRpc()
    reply = rpc.request(order_request(wait_settlement=True))
    assert reply["ok"] and reply["data"]["order_sys_id"] == "mock-order-0001"
    assert rpc.fake.calls == 1


def test_waiting_for_an_order_without_native_evidence_remains_unconfirmed(capsys):
    rpc = MockOrderRpc()
    result = rpc.request(order_request(wait_settlement=True), "unknown")
    assert result["ok"] and result["data"]["order_sys_id"] is None
    assert "UNCONFIRMED" in result["data"]["message"]
    assert rpc.take_events() == []
    assert audit_rows(capsys.readouterr().out)[-1]["outcome"] == "unconfirmed"


def test_raw_passorder_expiry_and_later_unknown_callback_are_separate(capsys):
    rpc = MockOrderRpc()
    request = order_request()
    request["method"] = "passorder"
    request["params"].update(opType=23, orderCode="000001.SZ", price_type=11, quickTrade=2)
    expired = {**request, "request_id": "private-expired-id", "timeout_seconds": 1, "_received_at": 1}
    assert "RequestExpired" in rpc.request(expired)["error"]
    assert rpc.fake.calls == 0
    gateway = rpc.service.handlers.order_gateway
    gateway.passorder = lambda *args: 123456789012
    result = rpc.request(request)
    assert result["data"] == {"dry_run": False, "submitted": True, "user_order_id": "private-remark-1"}
    order_audit.audit_broker_observation({"event_type": "order", "account_id": ACCOUNT,
                                          "order_sys_id": "previous-unknown", "status": 50})
    output = capsys.readouterr().out
    assert all(private not in output for private in ("123456789012", "private-expired-id", "previous-unknown"))
    rows = audit_rows(output)
    assert rows[1]["outcome"] == "expired_before_dispatch"
    assert rows[3]["native_type"] == "int" and rows[3]["native_value_redacted"] is True
    assert rows[4]["outcome"] == "bridge_accepted" and "order_sys_ref" not in rows[4]
    assert rows[5]["stage"] == "broker_observation" and "request_ref" not in rows[5]


def test_stdio_mock_preserves_delayed_order_trade_identity_and_strategy_filtering():
    request = {**order_request(), "scenario": "delayed"}
    inputs = [request, request, {"method": "query_stock_orders"}, {"advance": True}]
    for method in ("query_stock_orders", "query_stock_trades"):
        for name in ("grid_demo", "QMT_SIM_BRIDGE", ""):
            inputs.append({"method": method, "params": {"strategy_name": name}})
    completed = subprocess.run(
        [sys.executable, str(ROOT / "scripts/simulate_qmt.py"), "--mock-orders"],
        input="\n".join(map(json.dumps, inputs)), capture_output=True, text=True, check=True,
    )
    initial, dedup, early, order_event, trade_event, *queries = map(json.loads, completed.stdout.splitlines())
    assert initial == dedup and initial["data"]["order_sys_id"] is None
    assert early["data"] == []
    assert order_event["data"]["event_type"] == "order"
    assert trade_event["data"]["event_type"] == "trade"
    assert order_event["data"]["order_sys_id"] == trade_event["data"]["order_sys_id"] == "mock-order-0001"
    order, bridge_orders, all_orders, trade, bridge_trades, all_trades = [reply["data"] for reply in queries]
    assert bridge_orders == bridge_trades == []
    assert order == all_orders and trade == all_trades
    assert order[0]["volume"] == order[0]["traded_volume"] == trade[0]["volume"] == 100
    assert order[0]["order_sys_id"] == trade[0]["order_sys_id"] == "mock-order-0001"
    assert order[0]["strategy_name"] == trade[0]["strategy_name"] == "grid_demo"
    assert len([row for row in audit_rows(completed.stderr) if row["stage"] == "native_result"]) == 1
