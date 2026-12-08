# coding: utf-8
"""QMT 进程内内存仿真撮合器（非交易时段委托/成交/撤单/账户查询仿真）。

设计约束（遵守仓库 QMT 沙箱红线）：
- 纯内存运行，不进行任何文件读写、目录探测或 Socket 网络通信；
- 行情参考价复用真实 QMT ``market_data``（如 ``get_ticks`` / ``get_instrument``）；
- 绝不调用真实 ``passorder`` / ``cancel``；可选仅在初始化时一次性从真实 QMT 账户只读
  拷贝资金与持仓快照作为仿真起点。
"""

import threading
import time

from .._coerce import parse_bool as _parse_bool, safe_float_or_none as _safe_float
from ..account_type_map import account_type_for
from ..code_utils import min_lot, normalize_stock_code
from ..models import (
    AssetSnapshot,
    CancelResult,
    OrderRequest,
    OrderSnapshot,
    OrderSubmitResult,
    PositionSnapshot,
    PositionStatisticsSnapshot,
    TradeSnapshot,
)


SIM_MATCH_MODES = ("limit_or_market", "instant", "pending")
DEFAULT_SIM_INITIAL_CASH = 1_000_000.0
DEFAULT_SIM_MATCH_MODE = "limit_or_market"
DEFAULT_SIM_COMMISSION_RATE = 0.00025
DEFAULT_SIM_MIN_COMMISSION = 5.0
DEFAULT_SIM_STAMP_TAX_RATE = 0.0005
DEFAULT_SIM_SLIPPAGE_BPS = 0.0

_MARKET_PRICE_TYPES = frozenset({
    "0",
    "-1",
    "5",
    "42",
    "43",
    "44",
    "45",
    "46",
    "47",
    "LATEST_PRICE",
    "MARKET",
    "MARKET_PEER_PRICE_FIRST",
    "MARKET_MINE_PRICE_FIRST",
    "MARKET_SH_CONVERT_5_LIMIT",
    "MARKET_SH_CONVERT_5_CANCEL",
    "MARKET_SZ_CONVERT_5_CANCEL",
    "MARKET_SZ_FULL_OR_CANCEL",
    "MARKET_SZ_INSTANT_OR_CANCEL",
})

_ACCOUNT_TYPE_CODES = {
    "FUTURE": 1,
    "STOCK": 2,
    "SECURITY": 2,
    "CREDIT": 3,
    "FUTURE_OPTION": 5,
    "STOCK_OPTION": 6,
    "HUGANGTONG": 7,
    "SHENGANGTONG": 11,
}

_PASSORDER_BUY_OPTYPES = frozenset({0, 4, 5, 8, 9, 12, 13, 14, 23, 27, 29, 33, 50, 53, 55, 70, 72})
_PASSORDER_SELL_OPTYPES = frozenset({1, 2, 3, 6, 7, 10, 11, 15, 24, 28, 30, 31, 34, 51, 52, 54, 71, 73, 74})


def _round_money(value):
    return round(float(value), 2)


def _round_price(stock_code, price):
    code = str(stock_code or "").upper()
    pure = code.split(".", 1)[0]
    digits = 3 if pure.startswith(("11", "12", "15", "16", "18", "50", "51", "52", "56", "58")) else 2
    return round(float(price), digits)


def _non_negative_float(value, default):
    parsed = _safe_float(value)
    if parsed is None or parsed < 0:
        return float(default)
    return float(parsed)


def normalize_sim_config(raw=None):
    """规范化仿真配置字典。"""
    cfg = dict(raw or {})
    mode = str(cfg.get("match_mode") or DEFAULT_SIM_MATCH_MODE).strip().lower()
    if mode not in SIM_MATCH_MODES:
        mode = DEFAULT_SIM_MATCH_MODE
    initial_positions = cfg.get("initial_positions")
    if not isinstance(initial_positions, dict):
        initial_positions = {}
    return {
        "enabled": _parse_bool(cfg.get("enabled"), default=False),
        "initial_cash": _non_negative_float(cfg.get("initial_cash"), DEFAULT_SIM_INITIAL_CASH),
        "initial_positions": dict(initial_positions),
        "init_from_qmt": _parse_bool(cfg.get("init_from_qmt"), default=False),
        "match_mode": mode,
        "t_plus_one": _parse_bool(cfg.get("t_plus_one"), default=False),
        "commission_rate": _non_negative_float(cfg.get("commission_rate"), DEFAULT_SIM_COMMISSION_RATE),
        "min_commission": _non_negative_float(cfg.get("min_commission"), DEFAULT_SIM_MIN_COMMISSION),
        "stamp_tax_rate": _non_negative_float(cfg.get("stamp_tax_rate"), DEFAULT_SIM_STAMP_TAX_RATE),
        "slippage_bps": _non_negative_float(cfg.get("slippage_bps"), DEFAULT_SIM_SLIPPAGE_BPS),
        "check_lot_size": _parse_bool(cfg.get("check_lot_size"), default=True),
        "default_price": _non_negative_float(cfg.get("default_price"), 0.0),
    }


def _is_market_price_type(price_type, price):
    text = str(price_type if price_type is not None else "").strip().upper()
    if text in _MARKET_PRICE_TYPES:
        return True
    parsed = _safe_float(price)
    return parsed is None or parsed <= 0.0


def _extract_tick_price(tick, side="BUY"):
    if not isinstance(tick, dict):
        return None
    for key in ("lastPrice", "last_price", "price"):
        val = _safe_float(tick.get(key))
        if val is not None and val > 0:
            return val
    book_keys = ("askPrice", "ask_price", "bidPrice", "bid_price") if side == "BUY" else (
        "bidPrice", "bid_price", "askPrice", "ask_price"
    )
    for key in book_keys:
        levels = tick.get(key)
        if isinstance(levels, (list, tuple)) and levels:
            val = _safe_float(levels[0])
            if val is not None and val > 0:
                return val
    for key in ("lastClose", "last_close", "preClose", "pre_close", "open"):
        val = _safe_float(tick.get(key))
        if val is not None and val > 0:
            return val
    return None


class _SimPosition:
    __slots__ = (
        "stock_code",
        "stock_name",
        "volume",
        "available",
        "frozen_volume",
        "yesterday_volume",
        "cost",
        "last_price",
    )

    def __init__(
        self,
        stock_code,
        volume,
        available=None,
        cost=0.0,
        stock_name="",
        yesterday_volume=None,
        last_price=None,
    ):
        self.stock_code = stock_code
        self.stock_name = str(stock_name or "")
        self.volume = int(volume)
        self.available = self.volume if available is None else max(0, min(self.volume, int(available)))
        self.frozen_volume = 0
        self.yesterday_volume = (
            self.available if yesterday_volume is None else max(0, min(self.volume, int(yesterday_volume)))
        )
        self.cost = float(cost or 0.0)
        self.last_price = float(last_price) if last_price not in (None, "") else self.cost


class _SimOrder:
    __slots__ = (
        "order_sys_id",
        "user_order_id",
        "account_id",
        "account_type",
        "stock_code",
        "instrument_name",
        "action",
        "volume",
        "traded_volume",
        "price",
        "traded_price",
        "trade_amount",
        "price_type",
        "status",
        "status_msg",
        "strategy_name",
        "remark",
        "order_time",
        "op_type",
        "direction",
        "offset_flag",
        "frozen_cash",
        "freeze_price",
    )

    def __init__(self, **kwargs):
        for slot in self.__slots__:
            setattr(self, slot, kwargs.get(slot))

    @property
    def remaining(self):
        return max(0, int(self.volume) - int(self.traded_volume))


class _SimTrade:
    __slots__ = (
        "trade_id",
        "order_sys_id",
        "user_order_id",
        "account_id",
        "account_type",
        "stock_code",
        "instrument_name",
        "action",
        "volume",
        "price",
        "amount",
        "commission",
        "strategy_name",
        "traded_at",
        "traded_time",
        "op_type",
        "direction",
        "offset_flag",
    )

    def __init__(self, **kwargs):
        for slot in self.__slots__:
            setattr(self, slot, kwargs.get(slot))


class SimulatedBroker:
    """单账户（或多账户共享实例）内存仿真撮合器。"""

    def __init__(
        self,
        account_id,
        config=None,
        market_data=None,
        seed_position_provider=None,
        event_callback=None,
        account_type="STOCK",
    ):
        self.account_id = str(account_id or "sim_account")
        self.account_type = str(account_type or "STOCK").strip().upper()
        self.config = normalize_sim_config(config)
        self.market_data = market_data
        self.seed_position_provider = seed_position_provider
        self.event_callback = event_callback
        self._lock = threading.RLock()
        self._order_seq = 90000000
        self._trade_seq = 95000000
        self._stock_name_cache = {}
        self.seeded_from_qmt = False
        self.cash = 0.0
        self.frozen_cash = 0.0
        self.positions = {}
        self.orders = []
        self.trades = []
        self._orders_by_sysid = {}
        self._init_state()

    def _account_type_code(self, account_id=None):
        name = str(account_type_for(account_id or self.account_id, self.account_type) or "STOCK").upper()
        return _ACCOUNT_TYPE_CODES.get(name, 2)

    def _next_order_sys_id(self):
        self._order_seq += 1
        return str(self._order_seq)

    def _next_trade_id(self):
        self._trade_seq += 1
        return str(self._trade_seq)

    def _init_state(self):
        self.cash = _round_money(self.config["initial_cash"])
        self.frozen_cash = 0.0
        self.positions = {}
        self.orders = []
        self.trades = []
        self._orders_by_sysid = {}
        self.seeded_from_qmt = False

        if self.config["init_from_qmt"] and self.seed_position_provider is not None:
            if self._seed_from_qmt():
                self.seeded_from_qmt = True
                return

        for raw_code, payload in self.config["initial_positions"].items():
            if not isinstance(payload, dict):
                continue
            code = normalize_stock_code(raw_code)
            vol = int(payload.get("volume", payload.get("quantity", 0)) or 0)
            if vol <= 0:
                continue
            avail = payload.get("available")
            avail = vol if avail is None else int(avail)
            cost = float(payload.get("cost", payload.get("avg_cost", 0.0)) or 0.0)
            name = str(payload.get("stock_name") or "")
            self.positions[code] = _SimPosition(
                stock_code=code,
                volume=vol,
                available=avail,
                cost=cost,
                stock_name=name,
                yesterday_volume=payload.get("yesterday_volume", avail),
                last_price=payload.get("price", cost),
            )

    def _seed_from_qmt(self):
        try:
            asset = self.seed_position_provider.get_asset(self.account_id)
        except Exception as exc:
            print("[bigqmt_sim] 从 QMT 读取初始资金失败，回退至配置默认值：%s" % exc)
            return False
        raw_cash = getattr(asset, "cash", None)
        if raw_cash is None:
            return False
        try:
            cash_val = float(raw_cash)
        except (TypeError, ValueError):
            return False
        if cash_val < 0:
            return False
        self.cash = _round_money(cash_val)
        try:
            list_fn = getattr(self.seed_position_provider, "list_positions", None)
            raw_positions = (
                list_fn(self.account_id)
                if callable(list_fn)
                else list((self.seed_position_provider.get_positions(self.account_id) or {}).values())
            )
        except Exception as exc:
            print("[bigqmt_sim] 从 QMT 读取初始持仓失败（保留已拷贝资金）：%s" % exc)
            raw_positions = []
        for item in raw_positions or []:
            vol = int(getattr(item, "volume", 0) or 0)
            if vol <= 0:
                continue
            code = normalize_stock_code(getattr(item, "stock_code", ""))
            avail = int(getattr(item, "available", vol) or 0)
            if not self.config["t_plus_one"] and avail < vol:
                avail = vol
            cost = float(getattr(item, "cost", 0.0) or 0.0)
            price = getattr(item, "price", None)
            name = str(getattr(item, "stock_name", "") or "")
            yest = getattr(item, "yesterday_volume", avail)
            self.positions[code] = _SimPosition(
                stock_code=code,
                volume=vol,
                available=avail,
                cost=cost,
                stock_name=name,
                yesterday_volume=yest,
                last_price=price if price not in (None, 0) else cost,
            )
        print(
            "[bigqmt_sim] 已从 QMT 账户 %s 拷贝初始仿真快照：cash=%.2f positions=%d"
            % (self.account_id, self.cash, len(self.positions))
        )
        return True

    def _emit_events(self, events):
        cb = self.event_callback
        if not callable(cb):
            return
        for event_type, payload in events:
            try:
                cb(event_type, payload)
            except Exception as exc:
                print("[bigqmt_sim] 推送仿真回报事件失败（%s）：%s" % (event_type, exc))

    def _order_event_dict(self, order):
        now = time.time()
        return {
            "event_type": "order",
            "account_id": order.account_id,
            "account_type": order.account_type,
            "stock_code": order.stock_code,
            "order_sys_id": order.order_sys_id,
            "order_id": order.order_sys_id,
            "status": int(order.status),
            "action": order.action,
            "direction": order.direction,
            "offset_flag": order.offset_flag,
            "op_type": order.op_type,
            "order_type": order.op_type,
            "price_type": order.price_type,
            "price": float(order.price),
            "order_volume": int(order.volume),
            "volume": int(order.volume),
            "traded_volume": int(order.traded_volume),
            "traded_price": float(order.traded_price),
            "trade_amount": float(order.trade_amount),
            "strategy_name": order.strategy_name,
            "instrument_name": order.instrument_name,
            "remark": order.remark,
            "user_order_id": order.user_order_id,
            "order_remark": order.remark,
            "status_msg": order.status_msg,
            "order_time": int(order.order_time),
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "created_at_ts": now,
            "sim": True,
        }

    def _trade_event_dict(self, trade):
        now = time.time()
        return {
            "event_type": "trade",
            "account_id": trade.account_id,
            "account_type": trade.account_type,
            "stock_code": trade.stock_code,
            "trade_id": trade.trade_id,
            "traded_id": trade.trade_id,
            "order_sys_id": trade.order_sys_id,
            "order_id": trade.order_sys_id,
            "action": trade.action,
            "direction": trade.direction,
            "offset_flag": trade.offset_flag,
            "op_type": trade.op_type,
            "price": float(trade.price),
            "traded_price": float(trade.price),
            "volume": int(trade.volume),
            "traded_volume": int(trade.volume),
            "amount": float(trade.amount),
            "traded_amount": float(trade.amount),
            "commission": float(trade.commission),
            "strategy_name": trade.strategy_name,
            "instrument_name": trade.instrument_name,
            "remark": trade.user_order_id,
            "user_order_id": trade.user_order_id,
            "order_remark": trade.user_order_id,
            "traded_at": trade.traded_at,
            "traded_time": int(trade.traded_time),
            "created_at": trade.traded_at,
            "created_at_ts": now,
            "sim": True,
        }

    def _order_error_event_dict(self, order, reason):
        return {
            "event_type": "order_error",
            "account_id": order.account_id,
            "account_type": order.account_type,
            "stock_code": order.stock_code,
            "order_sys_id": order.order_sys_id,
            "error_id": -1,
            "status": 57,
            "order_remark": order.remark,
            "user_order_id": order.user_order_id,
            "strategy_name": order.strategy_name,
            "error_msg": str(reason or ""),
            "source": "sim_broker",
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "created_at_ts": time.time(),
            "sim": True,
        }

    def _lookup_tick(self, stock_code):
        provider = self.market_data
        if provider is None or not hasattr(provider, "get_ticks"):
            return None
        try:
            ticks = provider.get_ticks([stock_code]) or {}
        except Exception:
            return None
        if isinstance(ticks, dict):
            return ticks.get(stock_code) or ticks.get(stock_code.upper()) or next(iter(ticks.values()), None)
        return None

    def _lookup_ticks_batch(self, codes):
        provider = self.market_data
        if not codes or provider is None or not hasattr(provider, "get_ticks"):
            return {}
        try:
            ticks = provider.get_ticks(list(codes)) or {}
            return ticks if isinstance(ticks, dict) else {}
        except Exception:
            return {}

    def _resolve_stock_name(self, stock_code):
        if stock_code in self._stock_name_cache:
            return self._stock_name_cache[stock_code]
        pos = self.positions.get(stock_code)
        if pos is not None and pos.stock_name:
            self._stock_name_cache[stock_code] = pos.stock_name
            return pos.stock_name
        provider = self.market_data
        if provider is not None and hasattr(provider, "get_instrument"):
            try:
                info = provider.get_instrument(stock_code) or {}
                if isinstance(info, dict):
                    name = str(
                        info.get("InstrumentName")
                        or info.get("instrument_name")
                        or info.get("stock_name")
                        or info.get("name")
                        or ""
                    ).strip()
                    if name:
                        self._stock_name_cache[stock_code] = name
                        return name
            except Exception:
                pass
        return ""

    def _resolve_reference_price(self, stock_code, side="BUY", fallback_price=0.0):
        tick = self._lookup_tick(stock_code)
        tick_price = _extract_tick_price(tick, side=side)
        if tick_price is not None and tick_price > 0:
            return _round_price(stock_code, tick_price)
        fb = _safe_float(fallback_price)
        if fb is not None and fb > 0:
            return _round_price(stock_code, fb)
        pos = self.positions.get(stock_code)
        if pos is not None:
            for candidate in (pos.last_price, pos.cost):
                if candidate and candidate > 0:
                    return _round_price(stock_code, candidate)
        if self.config["default_price"] > 0:
            return _round_price(stock_code, self.config["default_price"])
        return 0.0

    def _calculate_fee(self, side, amount):
        rate = self.config["commission_rate"]
        commission = max(amount * rate, self.config["min_commission"]) if rate > 0 else 0.0
        stamp_tax = amount * self.config["stamp_tax_rate"] if side == "SELL" else 0.0
        return _round_money(commission + stamp_tax)

    def _apply_slippage(self, stock_code, side, price):
        bps = self.config["slippage_bps"]
        if not bps:
            return _round_price(stock_code, price)
        factor = 1.0 + (bps / 10000.0) if side == "BUY" else max(0.0, 1.0 - (bps / 10000.0))
        return _round_price(stock_code, price * factor)

    def _decide_initial_fill(self, stock_code, side, limit_price, is_market, ref_price):
        mode = self.config["match_mode"]
        if mode == "pending":
            return False, 0.0
        if mode == "instant":
            base = ref_price if (is_market or limit_price <= 0) else limit_price
            if base <= 0:
                return False, 0.0
            return True, self._apply_slippage(stock_code, side, base)
        # limit_or_market
        if is_market:
            if ref_price <= 0:
                return False, 0.0
            return True, self._apply_slippage(stock_code, side, ref_price)
        if ref_price <= 0:
            return True, self._apply_slippage(stock_code, side, limit_price)
        if side == "BUY":
            if limit_price + 1e-9 >= ref_price:
                return True, self._apply_slippage(stock_code, side, min(limit_price, ref_price))
            return False, 0.0
        if limit_price <= ref_price + 1e-9:
            return True, self._apply_slippage(stock_code, side, max(limit_price, ref_price))
        return False, 0.0

    def _execute_fill_locked(self, order, fill_volume, fill_price):
        fill_volume = min(int(fill_volume), order.remaining)
        if fill_volume <= 0:
            return []
        fill_price = _round_price(order.stock_code, fill_price)
        amount = _round_money(fill_price * fill_volume)
        fee = self._calculate_fee(order.action, amount)
        now_ts = int(time.time())
        now_str = time.strftime("%Y-%m-%d %H:%M:%S")

        if order.action == "BUY":
            # 按成交占比解冻对应冻结资金，再扣除实际成交额与费用
            if order.remaining == fill_volume:
                release_frozen = order.frozen_cash
            else:
                release_frozen = min(order.frozen_cash, _round_money(order.frozen_cash * (fill_volume / order.remaining)))
            order.frozen_cash = _round_money(max(0.0, order.frozen_cash - release_frozen))
            self.frozen_cash = _round_money(max(0.0, self.frozen_cash - release_frozen))
            self.cash = _round_money(self.cash + release_frozen - amount - fee)

            pos = self.positions.get(order.stock_code)
            if pos is None:
                avail = 0 if self.config["t_plus_one"] else fill_volume
                self.positions[order.stock_code] = _SimPosition(
                    stock_code=order.stock_code,
                    volume=fill_volume,
                    available=avail,
                    cost=fill_price,
                    stock_name=order.instrument_name,
                    yesterday_volume=0,
                    last_price=fill_price,
                )
            else:
                total_cost = pos.cost * pos.volume + amount + fee
                pos.volume += fill_volume
                if not self.config["t_plus_one"]:
                    pos.available += fill_volume
                pos.cost = round(total_cost / pos.volume, 4) if pos.volume > 0 else 0.0
                pos.last_price = fill_price
                if order.instrument_name and not pos.stock_name:
                    pos.stock_name = order.instrument_name
        else:
            pos = self.positions.get(order.stock_code)
            if pos is not None:
                pos.frozen_volume = max(0, pos.frozen_volume - fill_volume)
                pos.volume = max(0, pos.volume - fill_volume)
                pos.yesterday_volume = min(pos.yesterday_volume, pos.volume)
                pos.last_price = fill_price
                if pos.volume <= 0:
                    self.positions.pop(order.stock_code, None)
            self.cash = _round_money(self.cash + amount - fee)

        prev_amount = float(order.trade_amount or 0.0)
        order.traded_volume += fill_volume
        order.trade_amount = _round_money(prev_amount + amount)
        order.traded_price = round(order.trade_amount / order.traded_volume, 4) if order.traded_volume > 0 else 0.0
        order.status = "56" if order.remaining == 0 else "55"
        order.status_msg = "已成" if order.status == "56" else "部成"

        trade = _SimTrade(
            trade_id=self._next_trade_id(),
            order_sys_id=order.order_sys_id,
            user_order_id=order.user_order_id,
            account_id=order.account_id,
            account_type=order.account_type,
            stock_code=order.stock_code,
            instrument_name=order.instrument_name,
            action=order.action,
            volume=fill_volume,
            price=fill_price,
            amount=amount,
            commission=fee,
            strategy_name=order.strategy_name,
            traded_at=now_str,
            traded_time=now_ts,
            op_type=order.op_type,
            direction=order.direction,
            offset_flag=order.offset_flag,
        )
        self.trades.append(trade)
        return [
            ("order", self._order_event_dict(order)),
            ("trade", self._trade_event_dict(trade)),
        ]

    def submit(self, request):
        events = []
        with self._lock:
            account_id = str(request.account_id or self.account_id)
            stock_code = normalize_stock_code(request.stock_code)
            action = str(request.action or "").strip().upper()
            volume = int(request.volume or 0)
            req_price = float(request.price or 0.0)
            is_market = _is_market_price_type(request.price_type, req_price)
            remark = str(request.remark or request.signal_id or "").strip()
            strategy_name = str(request.strategy_name or "")
            order_sys_id = self._next_order_sys_id()
            op_type = request.order_type if request.order_type is not None else (23 if action == "BUY" else 24)
            direction = 48 if action == "BUY" else 49
            offset_flag = 48 if action == "BUY" else 49
            stock_name = self._resolve_stock_name(stock_code)
            now_ts = int(time.time())
            ref_price = self._resolve_reference_price(stock_code, side=action, fallback_price=req_price)
            order_price = ref_price if is_market else _round_price(stock_code, req_price)

            order = _SimOrder(
                order_sys_id=order_sys_id,
                user_order_id=remark,
                account_id=account_id,
                account_type=self._account_type_code(account_id),
                stock_code=stock_code,
                instrument_name=stock_name,
                action=action,
                volume=volume,
                traded_volume=0,
                price=order_price,
                traded_price=0.0,
                trade_amount=0.0,
                price_type=request.price_type,
                status="50",
                status_msg="已报",
                strategy_name=strategy_name,
                remark=remark,
                order_time=now_ts,
                op_type=op_type,
                direction=direction,
                offset_flag=offset_flag,
                frozen_cash=0.0,
                freeze_price=order_price,
            )

            reject_reason = self._validate_order_locked(order, is_market=is_market)
            if reject_reason:
                order.status = "57"
                order.status_msg = reject_reason
                self.orders.append(order)
                self._orders_by_sysid[order_sys_id] = order
                events.append(("order", self._order_event_dict(order)))
                events.append(("order_error", self._order_error_event_dict(order, reject_reason)))
                result = OrderSubmitResult(
                    status="REJECTED",
                    user_order_id=remark,
                    order_sys_id=None,
                    message=reject_reason,
                )
            else:
                if action == "BUY":
                    need = _round_money(order.price * volume + self._calculate_fee("BUY", order.price * volume))
                    self.cash = _round_money(self.cash - need)
                    self.frozen_cash = _round_money(self.frozen_cash + need)
                    order.frozen_cash = need
                else:
                    pos = self.positions[stock_code]
                    pos.available -= volume
                    pos.frozen_volume += volume

                self.orders.append(order)
                self._orders_by_sysid[order_sys_id] = order
                events.append(("order", self._order_event_dict(order)))

                should_fill, fill_price = self._decide_initial_fill(
                    stock_code, action, req_price, is_market, ref_price
                )
                if should_fill and fill_price > 0:
                    events.extend(self._execute_fill_locked(order, volume, fill_price))
                    result = OrderSubmitResult(
                        status="FILLED",
                        user_order_id=remark,
                        order_sys_id=order_sys_id,
                        message="",
                    )
                else:
                    result = OrderSubmitResult(
                        status="SUBMITTED",
                        user_order_id=remark,
                        order_sys_id=order_sys_id,
                        message="",
                    )

        self._emit_events(events)
        return result

    def _validate_order_locked(self, order, is_market=False):
        if order.action not in ("BUY", "SELL"):
            return "[SIM] 不支持的委托方向：%s" % order.action
        if order.volume <= 0:
            return "[SIM] 委托数量必须为正整数：%s" % order.volume
        if order.price <= 0:
            if is_market:
                return "[SIM] 无法获取 %s 的有效行情参考价，市价单被拒" % order.stock_code
            return "[SIM] 委托价格必须大于 0：%s" % order.price

        lot = min_lot(order.stock_code) if self.config["check_lot_size"] else 1
        if order.action == "BUY":
            if lot > 1 and order.volume % lot != 0:
                return "[SIM] 买入数量 %d 不是最小交易单位 %d 的整数倍" % (order.volume, lot)
            need = _round_money(order.price * order.volume + self._calculate_fee("BUY", order.price * order.volume))
            if self.cash + 1e-6 < need:
                return "[SIM] 可用资金不足（可用 %.2f，需要 %.2f）" % (self.cash, need)
        else:
            pos = self.positions.get(order.stock_code)
            available = pos.available if pos is not None else 0
            if available < order.volume:
                return "[SIM] 可用持仓不足（%s 可用 %d，卖出 %d）" % (
                    order.stock_code, available, order.volume
                )
            if lot > 1 and order.volume % lot != 0 and order.volume != available:
                return "[SIM] 卖出数量 %d 不是最小交易单位 %d 的整数倍（仅允许全仓零股清仓）" % (
                    order.volume, lot
                )
        return ""

    def cancel(self, order_ref, account_id=None):
        events = []
        with self._lock:
            target_sysid = str(getattr(order_ref, "order_sys_id", order_ref) or "").strip()
            target_remark = str(getattr(order_ref, "user_order_id", "") or "").strip()
            order = self._orders_by_sysid.get(target_sysid)
            if order is None and target_remark:
                for candidate in reversed(self.orders):
                    if candidate.user_order_id == target_remark:
                        order = candidate
                        break
            if order is None:
                return CancelResult(False, "[SIM] 未找到委托：%s" % (target_sysid or target_remark))
            if order.status not in ("50", "55"):
                return CancelResult(
                    False,
                    "[SIM] 委托 %s 已处终态（status=%s），不可撤销" % (order.order_sys_id, order.status),
                )
            remaining = order.remaining
            if order.action == "BUY":
                refund = order.frozen_cash
                order.frozen_cash = 0.0
                self.frozen_cash = _round_money(max(0.0, self.frozen_cash - refund))
                self.cash = _round_money(self.cash + refund)
            else:
                pos = self.positions.get(order.stock_code)
                if pos is not None and remaining > 0:
                    unfreeze = min(pos.frozen_volume, remaining)
                    pos.frozen_volume -= unfreeze
                    pos.available += unfreeze
            order.status = "53" if order.traded_volume > 0 else "54"
            order.status_msg = "部撤" if order.status == "53" else "已撤"
            events.append(("order", self._order_event_dict(order)))
            result = CancelResult(True, "")

        self._emit_events(events)
        return result

    def match_open_orders(self, order_sys_id=None, price=None, volume=None):
        """手动撮合挂起中的委托（便于测试挂单→部成/全成回调链路）。"""
        events = []
        matched = []
        with self._lock:
            target_id = str(order_sys_id or "").strip()
            candidates = (
                [self._orders_by_sysid[target_id]]
                if target_id and target_id in self._orders_by_sysid
                else [item for item in self.orders if item.status in ("50", "55")]
            )
            for order in candidates:
                if order.status not in ("50", "55") or order.remaining <= 0:
                    continue
                fill_vol = order.remaining if volume in (None, "") else min(int(volume), order.remaining)
                if fill_vol <= 0:
                    continue
                if price not in (None, "") and float(price) > 0:
                    fill_price = float(price)
                else:
                    fill_price = order.price or self._resolve_reference_price(order.stock_code, side=order.action)
                if fill_price <= 0:
                    continue
                events.extend(self._execute_fill_locked(order, fill_vol, fill_price))
                matched.append({
                    "order_sys_id": order.order_sys_id,
                    "stock_code": order.stock_code,
                    "filled_volume": fill_vol,
                    "fill_price": _round_price(order.stock_code, fill_price),
                    "status": order.status,
                })
        self._emit_events(events)
        return matched

    def set_position(self, stock_code, volume, available=None, cost=0.0, stock_name=""):
        """直接写入或清空仿真持仓，便于非交易时段快速测试卖出/调仓。"""
        with self._lock:
            code = normalize_stock_code(stock_code)
            vol = int(volume or 0)
            if vol <= 0:
                self.positions.pop(code, None)
                return None
            avail = vol if available is None else max(0, min(vol, int(available)))
            cost_val = float(cost or 0.0)
            if cost_val <= 0:
                cost_val = self._resolve_reference_price(code, side="BUY", fallback_price=0.0)
            name = str(stock_name or "") or self._resolve_stock_name(code)
            pos = _SimPosition(
                stock_code=code,
                volume=vol,
                available=avail,
                cost=cost_val,
                stock_name=name,
                yesterday_volume=avail,
                last_price=cost_val,
            )
            self.positions[code] = pos
            return self._to_position_snapshot(pos, pos.last_price)

    def reset(self, **overrides):
        """重置仿真账户状态（允许覆盖初始资金/撮合模式/T+1/是否从 QMT 拷贝等参数）。"""
        with self._lock:
            merged = dict(self.config)
            for key, value in overrides.items():
                if value is not None:
                    merged[key] = value
            merged["enabled"] = self.config["enabled"]
            self.config = normalize_sim_config(merged)
            self._init_state()
            return self.status()

    def _to_position_snapshot(self, pos, live_price=None):
        price = live_price if (live_price is not None and live_price > 0) else (pos.last_price or pos.cost)
        mv = _round_money(price * pos.volume) if price and pos.volume else 0.0
        return PositionSnapshot(
            stock_code=pos.stock_code,
            volume=pos.volume,
            available=pos.available,
            cost=pos.cost,
            stock_name=pos.stock_name,
            market_value=mv,
            price=price,
            open_price=pos.cost,
            frozen_volume=pos.frozen_volume,
            on_road_volume=0,
            yesterday_volume=pos.yesterday_volume,
            direction=48,
        )

    def list_positions(self, account_id=None):
        with self._lock:
            codes = list(self.positions.keys())
            ticks = self._lookup_ticks_batch(codes)
            result = []
            for code in codes:
                pos = self.positions[code]
                tick = ticks.get(code) or ticks.get(code.upper())
                live_price = _extract_tick_price(tick, side="SELL")
                if live_price is not None and live_price > 0:
                    pos.last_price = _round_price(code, live_price)
                result.append(self._to_position_snapshot(pos, pos.last_price))
            return result

    def get_positions(self, account_id=None):
        return {pos.stock_code: pos for pos in self.list_positions(account_id)}

    def get_position_statistics(self, account_id=None):
        acct = str(account_id or self.account_id)
        stats = []
        for pos in self.list_positions(acct):
            code_part, _, exchange = pos.stock_code.partition(".")
            price = float(pos.price or pos.cost or 0.0)
            mv = float(pos.market_value or 0.0)
            cost_total = _round_money(pos.cost * pos.volume)
            pnl = _round_money(mv - cost_total)
            stats.append(
                PositionStatisticsSnapshot(
                    account_id=acct,
                    exchange_id=exchange,
                    instrument_id=code_part,
                    instrument_name=pos.stock_name,
                    stock_code=pos.stock_code,
                    direction=48,
                    position=pos.volume,
                    yesterday_position=pos.yesterday_volume or 0,
                    today_position=max(0, pos.volume - (pos.yesterday_volume or 0)),
                    can_close_vol=pos.available,
                    position_cost=cost_total,
                    avg_price=pos.cost,
                    position_profit=pnl,
                    float_profit=pnl,
                    open_price=pos.cost,
                    instrument_value=mv,
                    last_price=price,
                )
            )
        return stats

    def get_asset(self, account_id=None):
        acct = str(account_id or self.account_id)
        positions = self.list_positions(acct)
        with self._lock:
            market_value = _round_money(sum(float(p.market_value or 0.0) for p in positions))
            cash = _round_money(self.cash)
            frozen_cash = _round_money(self.frozen_cash)
            total_asset = _round_money(cash + frozen_cash + market_value)
            return AssetSnapshot(
                account_id=acct,
                cash=cash,
                total_asset=total_asset,
                frozen_cash=frozen_cash,
                market_value=market_value,
                fetch_balance=cash,
            )

    def query_orders(self, account_id=None, strategy_name=""):
        wanted = str(strategy_name or "").strip()
        with self._lock:
            rows = []
            for order in self.orders:
                if wanted and order.strategy_name != wanted:
                    continue
                rows.append(
                    OrderSnapshot(
                        order_sys_id=order.order_sys_id,
                        user_order_id=order.user_order_id,
                        stock_code=order.stock_code,
                        action=order.action,
                        volume=order.volume,
                        traded_volume=order.traded_volume,
                        status=order.status,
                        price=order.price,
                        strategy_name=order.strategy_name,
                        remark=order.remark,
                        order_time=order.order_time,
                        status_msg=order.status_msg,
                        traded_price=order.traded_price,
                        price_type=order.price_type,
                        account_type=order.account_type,
                        instrument_name=order.instrument_name,
                        secu_account=order.account_id,
                        offset_flag=order.offset_flag,
                        direction=order.direction,
                        trade_amount=order.trade_amount,
                        op_type=order.op_type,
                    )
                )
            return rows

    def query_trades(self, account_id=None, strategy_name=""):
        wanted = str(strategy_name or "").strip()
        with self._lock:
            rows = []
            for trade in self.trades:
                if wanted and trade.strategy_name != wanted:
                    continue
                rows.append(
                    TradeSnapshot(
                        trade_id=trade.trade_id,
                        order_sys_id=trade.order_sys_id,
                        stock_code=trade.stock_code,
                        action=trade.action,
                        volume=trade.volume,
                        price=trade.price,
                        traded_at=trade.traded_at,
                        user_order_id=trade.user_order_id,
                        amount=trade.amount,
                        strategy_name=trade.strategy_name,
                        traded_time=trade.traded_time,
                        account_type=trade.account_type,
                        instrument_name=trade.instrument_name,
                        secu_account=trade.account_id,
                        commission=trade.commission,
                        offset_flag=trade.offset_flag,
                        direction=trade.direction,
                        op_type=trade.op_type,
                    )
                )
            return rows

    def status(self):
        asset = self.get_asset(self.account_id)
        with self._lock:
            open_orders = sum(1 for item in self.orders if item.status in ("50", "55"))
            return {
                "enabled": True,
                "account_id": self.account_id,
                "seeded_from_qmt": self.seeded_from_qmt,
                "config": {
                    key: value for key, value in self.config.items() if key != "initial_positions"
                },
                "asset": {
                    "cash": asset.cash,
                    "frozen_cash": asset.frozen_cash,
                    "market_value": asset.market_value,
                    "total_asset": asset.total_asset,
                },
                "position_count": len(self.positions),
                "order_count": len(self.orders),
                "open_order_count": open_orders,
                "trade_count": len(self.trades),
            }


class SimOrderGateway:
    """与 BigQmtOrderGateway 接口兼容的仿真委托网关。"""

    is_simulated = True

    def __init__(self, broker, account_type="STOCK", combo_type=1101, price_type=11, quick_trade=2):
        self.sim_broker = broker
        self.account_type = account_type
        self.combo_type = int(combo_type)
        self.price_type = int(price_type)
        self.quick_trade = int(quick_trade)

    def submit(self, request):
        return self.sim_broker.submit(request)

    def passorder_passthrough(
        self,
        op_type,
        order_type,
        account_id,
        order_code,
        price_type,
        price,
        volume,
        strategy_name="",
        quick_trade=2,
        user_order_id="",
        dry_run=False,
    ):
        op_int = int(op_type)
        if op_int in _PASSORDER_BUY_OPTYPES:
            action = "BUY"
        elif op_int in _PASSORDER_SELL_OPTYPES:
            action = "SELL"
        else:
            raise ValueError("[SIM] 不支持的 passorder op_type：%s" % op_type)
        remark = str(user_order_id or "").strip() or ("sim_po_%d" % int(time.time() * 1000))
        if dry_run:
            return {
                "ok": True,
                "dry_run": True,
                "sim": True,
                "op_type": op_int,
                "order_code": normalize_stock_code(order_code),
                "price_type": price_type,
                "price": float(price or 0.0),
                "volume": int(volume or 0),
                "user_order_id": remark,
            }
        req = OrderRequest(
            signal_id=remark,
            account_id=str(account_id or self.sim_broker.account_id),
            action=action,
            stock_code=str(order_code),
            volume=int(volume),
            price=float(price if price not in (None, "") else 0.0),
            price_type=price_type,
            strategy_name=str(strategy_name or ""),
            remark=remark,
            order_type=op_int,
            account_type=self.account_type,
        )
        res = self.sim_broker.submit(req)
        return {
            "ok": res.status != "REJECTED",
            "sim": True,
            "status": res.status,
            "order_sys_id": res.order_sys_id,
            "user_order_id": res.user_order_id,
            "message": res.message,
        }

    def cancel(self, order_ref, account_id=None):
        return self.sim_broker.cancel(order_ref, account_id=account_id)

    def query_orders(self, account_id, strategy_name=""):
        return self.sim_broker.query_orders(account_id, strategy_name)

    def query_orders_strict(self, account_id, strategy_name=""):
        return self.sim_broker.query_orders(account_id, strategy_name)

    def query_trades(self, account_id, strategy_name=""):
        return self.sim_broker.query_trades(account_id, strategy_name)

    def query_trades_strict(self, account_id, strategy_name=""):
        return self.sim_broker.query_trades(account_id, strategy_name)


class SimPositionProvider:
    """与 BigQmtPositionProvider 接口兼容的仿真持仓与资产查询器。"""

    is_simulated = True

    def __init__(self, broker, account_type="STOCK"):
        self.sim_broker = broker
        self.account_type = account_type

    def list_positions(self, account_id):
        return self.sim_broker.list_positions(account_id)

    def get_positions(self, account_id):
        return self.sim_broker.get_positions(account_id)

    def get_position_statistics(self, account_id):
        return self.sim_broker.get_position_statistics(account_id)

    def get_asset(self, account_id):
        return self.sim_broker.get_asset(account_id)
