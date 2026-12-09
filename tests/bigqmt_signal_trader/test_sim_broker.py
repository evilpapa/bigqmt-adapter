# coding: utf-8
"""QMT 内置内存仿真环境（SimulatedBroker / RPC / 策略装配）单元测试。"""

import pytest

from bigqmt_signal_trader.adapter_factory import build_app
from bigqmt_signal_trader.adapters.sim_broker import (
    SimOrderGateway,
    SimPositionProvider,
    SimulatedBroker,
    normalize_sim_config,
)
from bigqmt_signal_trader.models import AssetSnapshot, OrderRequest, PositionSnapshot
from bigqmt_signal_trader.runtime_bigqmt import BigQmtRuntimeAdapter
from bigqmt_signal_trader.vk_rpc import BigQmtRpcHandlers


class _FakeMarketData:
    def __init__(self, ticks=None, instruments=None):
        self._ticks = dict(ticks or {})
        self._instruments = dict(instruments or {})

    def get_ticks(self, codes, types=None):
        return {code: self._ticks[code] for code in codes if code in self._ticks}

    def get_instrument(self, code):
        return dict(self._instruments.get(code) or {})


class _FakeSeedPositionProvider:
    def __init__(self, cash=500000.0, positions=None, fail=False):
        self._cash = cash
        self._positions = list(positions or [])
        self._fail = fail

    def get_asset(self, account_id):
        if self._fail:
            raise RuntimeError("counter offline")
        return AssetSnapshot(account_id=account_id, cash=self._cash, total_asset=self._cash)

    def list_positions(self, account_id):
        if self._fail:
            raise RuntimeError("counter offline")
        return list(self._positions)


def _make_handlers(sim_cfg=None, ticks=None, seed_provider=None, events=None, allow_orders=True):
    market = _FakeMarketData(
        ticks=ticks or {
            "000001.SZ": {"lastPrice": 10.0, "lastClose": 9.8},
            "600519.SH": {"lastPrice": 1500.0, "lastClose": 1490.0},
        },
        instruments={
            "000001.SZ": {"InstrumentName": "平安银行"},
            "600519.SH": {"InstrumentName": "贵州茅台"},
        },
    )
    recorded = events if events is not None else []
    broker = SimulatedBroker(
        account_id="sim-acc-1",
        config=dict(sim_cfg or {}, enabled=True),
        market_data=market,
        seed_position_provider=seed_provider,
        event_callback=lambda kind, payload: recorded.append((kind, payload)),
    )
    gateway = SimOrderGateway(broker)
    positions = SimPositionProvider(broker)
    handlers = BigQmtRpcHandlers(
        account_id="sim-acc-1",
        market_data=market,
        position_provider=positions,
        order_gateway=gateway,
        allow_order_methods=allow_orders,
    )
    return broker, handlers, recorded


def test_sim_limit_or_market_buy_sell_roundtrip_and_events():
    events = []
    _broker, handlers, _ = _make_handlers(
        sim_cfg={"initial_cash": 100000.0, "t_plus_one": False},
        events=events,
    )

    ping = handlers.handle("ping", {})
    assert ping["sim_enabled"] is True
    assert ping["sim_match_mode"] == "limit_or_market"

    # 限价买入（10.0 >= 行情参考价 10.0）应立即成交
    buy_res = handlers.handle("submit_order", {
        "stock_code": "000001.SZ",
        "action": "BUY",
        "volume": 1000,
        "price": 10.0,
        "price_type": "LIMIT",
        "strategy_name": "sim_strat",
        "remark": "buy-1",
    })
    assert buy_res.status == "FILLED"
    assert buy_res.order_sys_id.isdigit()

    # 校验事件推送（已报 50 -> 已成 56 -> 成交 trade）
    event_seq = [(kind, payload.get("status")) for kind, payload in events]
    assert event_seq == [("order", 50), ("order", 56), ("trade", None)]

    asset = handlers.handle("get_asset", {})
    # 1000 * 10 = 10000，手续费 max(10000*0.00025, 5) = 5.0
    assert asset.cash == pytest.approx(89995.0)
    assert asset.frozen_cash == pytest.approx(0.0)
    assert asset.market_value == pytest.approx(10000.0)
    assert asset.total_asset == pytest.approx(99995.0)

    positions = handlers.handle("query_stock_positions", {})
    assert len(positions) == 1
    assert positions[0].stock_code == "000001.SZ"
    assert positions[0].volume == 1000
    assert positions[0].available == 1000
    assert positions[0].stock_name == "平安银行"

    # t_plus_one=False 时当日可立即卖出
    sell_res = handlers.handle("submit_order", {
        "stock_code": "000001.SZ",
        "action": "SELL",
        "volume": 1000,
        "price": 0,
        "price_type": "LATEST_PRICE",
        "strategy_name": "sim_strat",
        "remark": "sell-1",
    })
    assert sell_res.status == "FILLED"
    assert handlers.handle("query_stock_positions", {}) == []
    # 卖出费用：佣金 5.0 + 印花税 10000 * 0.0005 = 5.0 -> 10.0
    asset_after = handlers.handle("get_asset", {})
    assert asset_after.cash == pytest.approx(99985.0)
    assert len(handlers.handle("query_orders", {})) == 2
    assert len(handlers.handle("query_trades", {})) == 2


def test_sim_resting_limit_order_freeze_cancel_and_manual_match():
    events = []
    _broker, handlers, _ = _make_handlers(
        sim_cfg={"initial_cash": 100000.0, "match_mode": "limit_or_market"},
        events=events,
    )

    # 买价 9.5 < 参考价 10.0 -> 挂单不成交（status=50），资金冻结
    open_buy = handlers.handle("submit_order", {
        "stock_code": "000001.SZ",
        "action": "BUY",
        "volume": 1000,
        "price": 9.5,
        "price_type": "LIMIT",
        "remark": "open-buy",
    })
    assert open_buy.status == "SUBMITTED"
    asset_frozen = handlers.handle("get_asset", {})
    assert asset_frozen.frozen_cash == pytest.approx(9505.0)
    assert asset_frozen.cash == pytest.approx(90495.0)

    cancelable = handlers.handle("query_orders", {"cancelable_only": True})
    assert len(cancelable) == 1
    assert cancelable[0].status == "50"

    # 撤单后解冻资金并转为状态 54
    cancel_res = handlers.handle("cancel_order", {"order_sys_id": open_buy.order_sys_id})
    assert cancel_res.success is True
    assert handlers.handle("get_asset", {}).cash == pytest.approx(100000.0)
    assert handlers.handle("get_asset", {}).frozen_cash == pytest.approx(0.0)
    assert handlers.handle("query_orders", {})[0].status == "54"

    # 重复撤已撤委托 -> 失败
    dup_cancel = handlers.handle("cancel_order", {"order_sys_id": open_buy.order_sys_id})
    assert dup_cancel.success is False

    # pending 模式下手动部分撮合 + 撤余量（55 -> 53）
    handlers.handle("sim_reset", {"initial_cash": 50000.0, "match_mode": "pending"})
    pending_buy = handlers.handle("submit_order", {
        "stock_code": "000001.SZ",
        "action": "BUY",
        "volume": 1000,
        "price": 10.0,
        "price_type": "LIMIT",
        "remark": "partial-test",
    })
    assert pending_buy.status == "SUBMITTED"
    matched = handlers.handle("sim_match_orders", {
        "order_sys_id": pending_buy.order_sys_id,
        "price": 9.9,
        "volume": 400,
    })
    assert len(matched) == 1
    assert matched[0]["status"] == "55"
    assert handlers.handle("query_orders", {})[0].traded_volume == 400

    partial_cancel = handlers.handle("cancel_order", {"order_sys_id": pending_buy.order_sys_id})
    assert partial_cancel.success is True
    assert handlers.handle("query_orders", {})[0].status == "53"
    assert handlers.handle("get_asset", {}).frozen_cash == pytest.approx(0.0)


def test_sim_t_plus_one_and_rejection_rules():
    events = []
    _broker, handlers, _ = _make_handlers(
        sim_cfg={"initial_cash": 5000.0, "t_plus_one": True},
        events=events,
    )

    # 资金不足被拒：返回 status=REJECTED 且 order_sys_id=None，推送 order_error
    rej = handlers.handle("submit_order", {
        "stock_code": "000001.SZ",
        "action": "BUY",
        "volume": 1000,
        "price": 10.0,
        "price_type": "LIMIT",
    })
    assert rej.status == "REJECTED"
    assert rej.order_sys_id is None
    assert "可用资金不足" in handlers._last_server_error
    assert any(kind == "order_error" for kind, _ in events)

    # 买入 200 股成功，但 t_plus_one=True 时当日不可卖
    ok_buy = handlers.handle("submit_order", {
        "stock_code": "000001.SZ",
        "action": "BUY",
        "volume": 200,
        "price": 10.0,
        "price_type": "LIMIT",
    })
    assert ok_buy.status == "FILLED"
    pos = handlers.handle("query_stock_position", {"stock_code": "000001.SZ"})
    assert pos.volume == 200
    assert pos.available == 0

    sell_t1 = handlers.handle("submit_order", {
        "stock_code": "000001.SZ",
        "action": "SELL",
        "volume": 200,
        "price": 10.0,
        "price_type": "LIMIT",
    })
    assert sell_t1.status == "REJECTED"
    assert "可用持仓不足" in sell_t1.message


def test_sim_init_from_qmt_and_fallback():
    seed = _FakeSeedPositionProvider(
        cash=250000.0,
        positions=[
            PositionSnapshot("000001.SZ", volume=500, available=500, cost=9.5, stock_name="平安银行")
        ],
    )
    broker, handlers, _ = _make_handlers(
        sim_cfg={"initial_cash": 1000000.0, "init_from_qmt": True},
        seed_provider=seed,
    )
    assert broker.seeded_from_qmt is True
    assert handlers.handle("get_asset", {}).cash == pytest.approx(250000.0)
    assert handlers.handle("query_stock_position", {"stock_code": "000001.SZ"}).volume == 500

    # QMT 不可用时优雅回退至配置初始资金
    failing_seed = _FakeSeedPositionProvider(fail=True)
    broker_fb, handlers_fb, _ = _make_handlers(
        sim_cfg={"initial_cash": 888888.0, "init_from_qmt": True},
        seed_provider=failing_seed,
    )
    assert broker_fb.seeded_from_qmt is False
    assert handlers_fb.handle("get_asset", {}).cash == pytest.approx(888888.0)


def test_sim_control_rpcs_and_batch_and_passorder():
    _broker, handlers, _ = _make_handlers(sim_cfg={"initial_cash": 200000.0})

    injected = handlers.handle("sim_set_position", {
        "stock_code": "000001.SZ",
        "volume": 350,
        "available": 350,
        "cost": 10.0,
    })
    assert injected.volume == 350

    # 零股全仓清仓允许卖出 350 股
    sell_odd = handlers.handle("passorder", {
        "op_type": 24,
        "order_code": "000001.SZ",
        "price": 10.0,
        "volume": 350,
        "price_type": 11,
        "user_order_id": "po-odd",
    })
    assert sell_odd["ok"] is True
    assert sell_odd["sim"] is True
    assert handlers.handle("query_stock_positions", {}) == []

    # 批量下单：第 1 笔成功，第 2 笔资金不足被拒
    batch = handlers.handle("submit_orders_batch", {
        "orders": [
            {"stock_code": "000001.SZ", "action": "BUY", "volume": 100, "price": 10.0, "remark": "b1"},
            {"stock_code": "600519.SH", "action": "BUY", "volume": 1000, "price": 1500.0, "remark": "b2"},
        ]
    })
    assert batch[0]["success"] is True
    assert batch[0]["confirmed"] is True
    assert batch[0]["order_sys_id"].isdigit()
    assert batch[1]["success"] is False
    assert "可用资金不足" in batch[1]["error"]

    st = handlers.handle("sim_status", {})
    assert st["enabled"] is True
    assert st["position_count"] == 1


def test_sim_control_refuses_when_sim_disabled():
    handlers = BigQmtRpcHandlers(
        account_id="real-acc",
        market_data=_FakeMarketData(),
        position_provider=_FakeSeedPositionProvider(),
        order_gateway=None,
        allow_order_methods=False,
    )
    assert handlers.handle("sim_status", {}) == {"enabled": False, "account_id": "real-acc"}
    with pytest.raises(RuntimeError, match="仿真环境未启用"):
        handlers.handle("sim_reset", {})
    with pytest.raises(RuntimeError, match="仿真环境未启用"):
        handlers.handle("sim_set_position", {"stock_code": "000001.SZ", "volume": 100})
    with pytest.raises(RuntimeError, match="仿真环境未启用"):
        handlers.handle("sim_match_orders", {})


def test_adapter_factory_sim_mode_never_calls_real_passorder_or_cancel():
    called = []

    def forbidden_passorder(*args, **kwargs):
        called.append(("passorder", args, kwargs))
        raise AssertionError("real passorder must never be called in sim mode")

    def forbidden_cancel(*args, **kwargs):
        called.append(("cancel", args, kwargs))
        raise AssertionError("real cancel must never be called in sim mode")

    class _DummyCtx:
        def get_full_tick(self, codes):
            return {c: {"lastPrice": 10.0} for c in codes}

    app = build_app(
        context_info=BigQmtRuntimeAdapter(_DummyCtx()),
        config={
            "mode": "bigqmt",
            "account_id": "sim-test",
            "sim_enabled": True,
            "sim": {"initial_cash": 100000.0, "match_mode": "instant"},
            "qmt_api": {
                "passorder": forbidden_passorder,
                "cancel": forbidden_cancel,
            },
        },
    )
    assert getattr(app.order_gateway, "is_simulated", False) is True
    assert getattr(app.position_provider, "is_simulated", False) is True
    res = app.order_gateway.submit(
        OrderRequest("s1", "sim-test", "BUY", "000001.SZ", 100, 0.0, "LATEST_PRICE", "strat", "r1")
    )
    assert res.status == "FILLED"
    assert app.order_gateway.query_trades("sim-test", "strat")[0].price == 10.0
    assert called == []


def test_normalize_sim_config_defaults_and_invalid_mode():
    cfg = normalize_sim_config({"enabled": "1", "match_mode": "UNKNOWN", "initial_cash": -5})
    assert cfg["enabled"] is True
    assert cfg["match_mode"] == "limit_or_market"
    assert cfg["initial_cash"] == 1_000_000.0
