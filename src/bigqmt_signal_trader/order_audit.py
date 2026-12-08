"""Console audit for the RPC, passorder and native callback boundaries."""

import hashlib
import hmac
import json
import math
import re
import threading
import time
import uuid
from functools import wraps


SUBMIT_METHODS = frozenset(("submit_order", "submit_orders_batch", "passorder"))
_ref_key = uuid.uuid4().bytes
_active = threading.local()
_SYMBOL = re.compile(r"(?:[A-Za-z0-9-]{1,16}\.(?:SH|SZ|BJ|HK|SF|DF|ZF|IF|INE|GF|"
                     r"SHFE|DCE|CZCE|CFFEX|GFEX)|[0-9]{5,6})\Z", re.I)
_STRATEGY = re.compile(r"[^\W\d][\w.-]{0,47}\Z")
_SECRET = re.compile(r"password|passwd|secret|token|api[_-]?key|bearer|^[a-f0-9]{24,}$", re.I)
_PRICE_TYPES = frozenset(("LIMIT", "FIX_PRICE", "LATEST_PRICE", "MARKET_PEER_PRICE_FIRST",
                         "MARKET_SH_CONVERT_5_LIMIT", "MARKET_SZ_CONVERT_5_CANCEL"))
_RETURN_TYPES = {type(None): "NoneType", bool: "bool", int: "int", float: "float",
                 str: "str", bytes: "bytes", dict: "dict", list: "list", tuple: "tuple"}
_ORDER_STATUSES = {str(code): code for code in range(48, 58)}
_ERROR_TYPES = {cls: cls.__name__ for cls in (TimeoutError, SystemError, RuntimeError,
                ValueError, TypeError, PermissionError, ConnectionError, OSError)}


def audit_error_type(error):
    return _ERROR_TYPES.get(type(error), "other")


def _best_effort(func):
    @wraps(func)
    def guarded(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception:
            return None
    return guarded


def _ref(kind, *values):
    parts = json.dumps((kind,) + tuple(v if type(v) in (str, int) else None for v in values),
                       ensure_ascii=True).encode("ascii")
    return hmac.new(_ref_key, parts, hashlib.sha256).hexdigest()[:24]


def order_ref(account_id, remark):
    if type(remark) is str and remark.strip():
        return _ref("remark", account_id, remark.strip())
    return None


def _number(value):
    if type(value) in (int, float) and -1e12 <= value <= 1e12 and math.isfinite(value):
        return value
    return None


def _fields(account, remark, strategy, symbol, action, volume, price, price_type, op_type):
    private = [value for value in (account, remark) if type(value) is str and value]
    fields = {
        "order_ref": order_ref(account, remark),
        "stock_code": symbol if type(symbol) is str and _SYMBOL.fullmatch(symbol)
        and not _SECRET.search(symbol) and not any(value in symbol for value in private) else None,
        "action": action if type(action) is str and action in ("BUY", "SELL") else None,
        "volume": _number(volume),
        "price": _number(price),
        "price_type": price_type if type(price_type) is str and price_type in _PRICE_TYPES
        else _number(price_type),
        "op_type": _number(op_type),
    }
    if type(strategy) is str:
        if not strategy or (_STRATEGY.fullmatch(strategy) and not _SECRET.search(strategy)
                            and not any(value in strategy for value in private)):
            fields["strategy_name"] = strategy
        else:
            fields["strategy_ref"] = _ref("strategy", strategy)
    return fields


@_best_effort
def _emit(stage, **fields):
    # Console only, including legacy deployments. Audit must never block on
    # a transport, open a log file, or change an RPC result if the sink fails.
    record = {"stage": stage, "at": time.time()}
    record.update((key, value) for key, value in fields.items() if value is not None)
    print("[bigqmt_order_audit] " + json.dumps(record, ensure_ascii=True))


class OrderAudit:
    def __init__(self, method, request_id, account_id, params):
        self.method = method
        self.request_ref = _ref("request", account_id, request_id)
        self.started = time.perf_counter()
        self.native_calls = 0
        self.native_error = None
        self.previous = None
        params = params if isinstance(params, dict) else {}
        account = params.get("account_id") or params.get("account") or account_id
        if isinstance(account, dict):
            account = account.get("account_id") or account.get("accountID") or account.get("id")
        account = account if type(account) is str else account_id
        self.account_id = account
        remark = (params.get("user_order_id") or params.get("userOrderId")
                  or params.get("order_remark") or params.get("remark"))
        orders = params.get("orders")
        _emit("rpc_request", method=method, request_ref=self.request_ref,
              item_count=len(orders) if type(orders) is list else None,
              **_fields(account, remark, params.get("strategy_name", params.get("strategyName")),
                        params.get("stock_code") or params.get("order_code") or params.get("orderCode"),
                        params.get("action"), params.get("volume", params.get("order_volume")),
                        params.get("price"), params.get("price_type", params.get("prType")),
                        params.get("op_type", params.get("opType", params.get("order_type")))))

    def __enter__(self):
        self.previous = getattr(_active, "audit", None)
        _active.audit = self

    def __exit__(self, *exc):
        _active.audit = self.previous
        self.previous = None

    @_best_effort
    def finish(self, response, error=None, expired=False, settled=False, delivery_failed=False):
        ok = response["ok"]
        data = response["data"]
        failed = sum(isinstance(row, dict) and row.get("success") is False
                     for row in data) if type(data) is list else None
        if expired:
            outcome = "expired_before_dispatch"
        elif not ok:
            if self.native_error:
                outcome = self.native_error
            elif isinstance(error, (ValueError, TypeError, PermissionError)):
                outcome = "validation_rejected"
            else:
                outcome = "bridge_error"
        elif type(data) is list:
            outcome = "batch_reply"
        elif type(data) is dict and data.get("dry_run") is True:
            outcome = "dry_run"
        elif settled or response.get("server_error"):
            outcome = "order_id_present_unverified" if type(data) is dict and data.get("order_sys_id") else "unconfirmed"
        else:
            outcome = "bridge_accepted"
        status = data.get("status") if type(data) is dict else None
        remark = data.get("user_order_id") if type(data) is dict else None
        sys_id = data.get("order_sys_id") if type(data) is dict else None
        _emit("rpc_result", method=self.method, request_ref=self.request_ref,
              rpc_ok=ok, outcome=outcome, native_calls=self.native_calls, failed_items=failed,
              delivery_error="publish_exception" if delivery_failed else None,
              bridge_status=status if status in ("SUBMITTED", "DRY_RUN") else None,
              order_ref=order_ref(self.account_id, remark),
              order_sys_ref=_ref("order_sys_id", self.account_id, sys_id) if sys_id else None,
              elapsed_ms=round((time.perf_counter() - self.started) * 1000.0, 3))


@_best_effort
def begin_order_audit(method, request_id, account_id, params):
    if method in SUBMIT_METHODS:
        return OrderAudit(method, request_id, account_id, params)
    return None


def call_passorder(passorder, args, action=None):
    audit = getattr(_active, "audit", None)
    if audit is None:
        return passorder(*args)
    audit.native_calls += 1
    started = time.perf_counter()
    try:
        value = passorder(*args)
    except Exception as exc:
        audit.native_error = "native_timeout" if isinstance(exc, TimeoutError) else "native_exception"
        _audit_native_result(audit, args, action, started, error=audit.native_error)
        raise
    _audit_native_result(audit, args, action, started, value=value)
    return value


@_best_effort
def _audit_native_result(audit, args, action, started, value=None, error=None):
    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
    fields = _fields(args[2], args[9], args[7], args[3], action or {23: "BUY", 24: "SELL",
                      33: "BUY", 34: "SELL"}.get(args[0]), args[6], args[5], args[4], args[0])
    value_type = type(value)
    if error:
        outcome = error
    elif value is None:
        outcome = "native_no_value"
    elif value is False or (value_type is int and value < 0):
        outcome = "native_refusal_signal"
    else:
        outcome = "native_value_unverified"
    disclose = value_type is bool or (value_type is int and -255 <= value <= 0)
    _emit("native_result", request_ref=audit.request_ref, outcome=outcome,
          native_type=_RETURN_TYPES.get(value_type, "opaque") if not error else None,
          native_value=value if disclose else None,
          native_value_redacted=value is not None and not disclose,
          elapsed_ms=elapsed_ms, **fields)


@_best_effort
def audit_broker_observation(event, source="callback"):
    if not isinstance(event, dict) or event.get("event_type") not in ("order", "trade"):
        return
    account = event.get("account_id", "")
    remark = event.get("user_order_id") or event.get("remark")
    sys_id = event.get("order_sys_id")
    trade_id = event.get("trade_id")
    status = event.get("status")
    if type(status) is str:
        status = _ORDER_STATUSES.get(status)
    _emit("broker_observation", source=source, event_type=event["event_type"],
          order_sys_ref=_ref("order_sys_id", account, sys_id) if sys_id else None,
          trade_ref=_ref("trade_id", account, trade_id) if trade_id else None,
          order_status=_number(status), traded_volume=_number(event.get("traded_volume")),
          **_fields(account, remark, event.get("strategy_name"), event.get("stock_code"),
                    event.get("action"), event.get("volume", event.get("order_volume")),
                    event.get("price"), event.get("price_type"), None))
