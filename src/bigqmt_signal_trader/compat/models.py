"""MiniQMT compatibility models, callbacks, account/order-type mappers, and version checks."""

import os
import time

from xtquant import xtconstant as _xtconstant
from xtquant.xtconstant import (
    CREDIT_BUY,
    CREDIT_BUY_SECU_REPAY,
    CREDIT_FIN_BUY,
    CREDIT_SELL,
    CREDIT_SELL_SECU_REPAY,
    CREDIT_SLO_SELL,
    ORDER_UNKNOWN,
    STOCK_BUY,
    STOCK_SELL,
)

from .._coerce import env_bool as _env_bool, parse_bool as _bool_value
from ..code_utils import is_bond_code
from ..logging_setup import get_logger

log = get_logger("xtquant_compat")


class CompatObject:
    """模拟 xtquant 对象式返回值的小型属性对象。"""

    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)

    def __repr__(self):
        items = ", ".join("%s=%r" % (key, value) for key, value in sorted(self.__dict__.items()))
        return "%s(%s)" % (self.__class__.__name__, items)


class CompatRow(dict):
    """兼具属性访问的 dict，键保持不变。

    MiniQMT 的 *同步* 查询返回终端自己的对象。只有推送路径会构造 xttype
    对象 —— ``on_push_AccountStatus`` 是 ``xttrader`` 唯一读取 ``m_nStatus``
    并做转换的地方 —— 而每个 ``query_*`` 都原样返回
    ``common_op_sync_with_seq`` 的结果，所以账户类数据到手时带着 m_ 前缀属性。

    桥接层过去把正确的字段名装在了错误的容器里：一个 dict，``.m_nStatus``
    会抛 AttributeError，只有 ``["m_nStatus"]`` 能用。继承 dict 在不影响下标
    访问的前提下补上属性访问，因此按现有行为编写的调用方继续可用，对行做 json
    编码或用 ``isinstance(.., dict)`` 判断的代码也同样可用。
    """

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name)


def _as_compat_row(row):
    """把原生字段 dict 包装成支持属性访问，其它类型原样返回。"""
    return CompatRow(row) if isinstance(row, dict) else row


def _market_of(stock_code):
    """``XtCancelError.market`` —— xtconstant 的 SH_MARKET (0) / SZ_MARKET (1)。

    代码后缀是桥接层唯一的来源，而撤单路径常常完全不带代码。用 -1 表示
    “未知”，而不是让缺失值冒充上海（默认取 0 就会这样）。
    """
    suffix = str(stock_code or "").rsplit(".", 1)[-1].upper()
    if suffix == "SH":
        return 0
    if suffix == "SZ":
        return 1
    return -1






class XtQuantTraderCallback:
    def on_disconnected(self):
        pass

    def on_stock_order(self, order):
        pass

    def on_stock_trade(self, trade):
        pass

    def on_order_error(self, order_error):
        pass

    def on_cancel_error(self, cancel_error):
        pass

    def on_order_stock_async_response(self, response):
        pass

    def on_cancel_order_stock_async_response(self, response):
        pass

    def on_account_status(self, status):
        pass



def _account_type_param(account):
    """StockAccount 声明的类型名，纯 id 字符串时返回 ""。

    作为每个交易 RPC 的 ``account_type`` 参数发送（股票账户上的港股通：
    StockAccount(id, "HUGANGTONG") 读取 HUGANGTONG 账本）。仅当账户配置为
    该类型时服务端才采纳，否则仍由部署自身的类型作答（见 #92）。
    """
    if account is None or isinstance(account, (str, dict)):
        return ""
    return _account_type_name(getattr(account, "account_type", None))


def _with_account_type(params, account):
    """在 ``params`` 中加入账户声明的类型（若声明了）。"""
    name = _account_type_param(account)
    if name:
        params["account_type"] = name
    return params


def _account_id(account, fallback=""):
    if account is None:
        return str(fallback or "")
    if isinstance(account, str):
        return account
    for name in ("account_id", "m_strAccountID", "id"):
        value = getattr(account, name, None)
        if value:
            return str(value)
    if isinstance(account, dict):
        return str(account.get("account_id") or account.get("id") or fallback or "")
    return str(fallback or "")


def _action_to_order_type(action):
    text = str(action or "").upper()
    if text in ("BUY", str(STOCK_BUY)):
        return STOCK_BUY
    if text in ("SELL", str(STOCK_SELL)):
        return STOCK_SELL
    return 0


def _action_of_row(row):
    """查询到的委托/成交对象的 BUY/SELL 字符串（#372 轮询事件用）。

    方向判据与服务端一致：offset_flag（48 买/49 卖）优先，order_type 兜底。
    """
    offset = _safe_int(getattr(row, "offset_flag", None), -1)
    if offset == 48:
        return "BUY"
    if offset == 49:
        return "SELL"
    order_type = _safe_int(getattr(row, "order_type", None), 0)
    if order_type in (STOCK_BUY, CREDIT_BUY, CREDIT_FIN_BUY, CREDIT_BUY_SECU_REPAY):
        return "BUY"
    if order_type in (STOCK_SELL, CREDIT_SELL, CREDIT_SLO_SELL, CREDIT_SELL_SECU_REPAY):
        return "SELL"
    return ""


def _safe_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _safe_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _to_unix_seconds(value, default=0):
    """把成交/委托时间统一成 Unix 秒（MiniQMT 语义）。

    接受数值时间戳、``YYYY-MM-DD HH:MM:SS[.ffffff]`` 和
    ``YYYYMMDDHHMMSS`` 字符串。其它形式回退到 ``default``。
    """
    if value is None or value == "":
        return default
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y%m%d%H%M%S"):
        try:
            return int(time.mktime(time.strptime(text, fmt)))
        except ValueError:
            continue
    return default


# 大 QMT 的 m_nOpType -> MiniQMT 的两融族 order_type（#330）。27-32
# 两边编号相同；大 QMT 的 33/34（担保品买入/卖出）对应 MiniQMT 的
# CREDIT_BUY/CREDIT_SELL (23/24)；专项族在那边是 70-75，这里是 40-45。
# 80-83（可转债转股/回售）在 MiniQMT 没有对应常量，直接透传。
_CREDIT_ORDER_TYPE_BY_OP = {
    27: 27, 28: 28, 29: 29, 30: 30, 31: 31, 32: 32,
    33: 23, 34: 24,
    70: 40, 71: 41, 72: 42, 73: 43, 74: 44, 75: 45,
    80: 80, 81: 81, 82: 82, 83: 83,
}


def _credit_order_type_from_op(op_type, fallback):
    """行的原生 opType 对应的 MiniQMT order_type，没有则用 ``fallback``。

    过去 query_stock_orders 只按 BUY/SELL 推导 order_type，于是融资买入
    （opType 27）被读成 STOCK_BUY 23（#330）。这里只映射两融族和可转债族；
    普通 23/24 以及期货/期权编号仍沿用方向判据的结果。
    """
    try:
        value = int(op_type)
    except (TypeError, ValueError):
        return fallback
    return _CREDIT_ORDER_TYPE_BY_OP.get(value, fallback)


# enum_EEntrustTypes（迅投知识库）: 54 融资委托 / 55 融券委托 / 57 信用普通委托。
# reporter 实盘数据（#330, 2026-09-23）: 融资买入 m_eEntrustType=54、担保品
# 买入=57，而 m_nOpType 两者没有区别——0.3.52 按 m_nOpType 的判据因此
# 对这批终端永不生效。m_eEntrustType + 开平方向才是可靠判据。
_CREDIT_ORDER_TYPE_BY_ENTRUST = {
    # (entrust_type, is_buy) -> MiniQMT 的 order_type
    (54, True): 27,    # 融资委托 + 买 = 融资买入 CREDIT_FIN_BUY
    (54, False): 31,   # 融资委托 + 卖 = 卖券还款 CREDIT_SELL_SECU_REPAY
    (55, True): 29,    # 融券委托 + 买 = 买券还券 CREDIT_BUY_SECU_REPAY
    (55, False): 28,   # 融券委托 + 卖 = 融券卖出 CREDIT_SLO_SELL
    (57, True): 23,    # 信用普通委托 + 买 = 担保品买入 CREDIT_BUY
    (57, False): 24,   # 信用普通委托 + 卖 = 担保品卖出 CREDIT_SELL
}

# 「专项」名称只从 m_strOptName 拿（entrust 枚举不分专项）。
_CREDIT_SPECIAL_UPGRADE = {27: 40, 28: 41, 29: 42, 31: 44, 32: 45}


def _credit_order_type_from_entrust(entrust_type, offset_flag, opt_name, fallback):
    """由 m_eEntrustType + 方向得到的 MiniQMT order_type，没有则用 ``fallback``。

    ``opt_name`` 含「专项」时升级到专项族（40-45）；56 信用平仓等未列出的
    类别回退给调用方的下一个判据。
    """
    try:
        entrust = int(entrust_type)
    except (TypeError, ValueError):
        return fallback
    try:
        side = int(offset_flag)
    except (TypeError, ValueError):
        return fallback
    if side == 48:
        is_buy = True
    elif side == 49:
        is_buy = False
    else:
        return fallback
    mapped = _CREDIT_ORDER_TYPE_BY_ENTRUST.get((entrust, is_buy))
    if mapped is None:
        return fallback
    if "专项" in str(opt_name or ""):
        mapped = _CREDIT_SPECIAL_UPGRADE.get(mapped, mapped)
    return mapped


def _credit_order_type_for_row(item, fallback):
    """快照 dict 的两融 order_type：先看 entrust，再看 op（#330）。

    0.3.55+ 的服务端在快照里带 m_eEntrustType；老服务端/老终端没有它时
    退回 0.3.52 的 m_nOpType 映射，再不行才用方向推的 23/24。
    """
    order_type = _credit_order_type_from_entrust(
        item.get("entrust_type"),
        item.get("offset_flag", item.get("direction")),
        item.get("opt_name"),
        None)
    if order_type is not None:
        return order_type
    return _credit_order_type_from_op(item.get("op_type"), fallback)



def _account_type_name(value):
    """账户类型的名称，不限定它到达时的形式。

    StockAccount 保存的是数字代码，而不是构造时传入的字符串：
    StockAccount(id, "CREDIT").account_type 是 3。拿它和服务端的 "CREDIT"
    比较，会让每个两融账户都报不匹配。
    """
    text = str("" if value is None else value).strip()
    if not text:
        return ""
    if text.isdigit():
        try:
            from xtquant.xtconstant import ACCOUNT_TYPE_DICT

            return str(ACCOUNT_TYPE_DICT.get(int(text), "")).strip().upper()
        except Exception:
            return ""
    return text.upper()


def _account_type_code(value):
    """账户类型对应的 xtconstant 数字，不限定它到达时的形式。

    _account_type_name 的镜像。XtOrder / XtTrade / XtPosition 都用 int 携带
    account_type（xttype 把它置为 SECURITY_ACCOUNT），所以名称必须在交给
    调用方之前变回数字。0 表示“没有依据”——回退什么由调用方决定。
    """
    text = str("" if value is None else value).strip()
    if not text:
        return 0
    try:
        return int(text)
    except (TypeError, ValueError):
        pass
    upper = text.upper()
    try:
        from xtquant import xtconstant
    except Exception:
        return 0
    # 不能只建 ACCOUNT_TYPE_DICT 上：大 QMT 内部生效的 xtquant 是终端自带的
    # 那份，它只有本兼容层 538 个名字中的 91 个，且不含这个 dict。客户端也可能
    # 落到那份上——把 QMT 的 python 目录追加到 sys.path 是访问配置模块的公开
    # 做法。于是回退到各个 *_ACCOUNT 常量，两份都有。
    table = getattr(xtconstant, "ACCOUNT_TYPE_DICT", None)
    if isinstance(table, dict):
        for code, name in table.items():
            if str(name).strip().upper() == upper:
                try:
                    return int(code)
                except (TypeError, ValueError):
                    break
    for attribute in ("%s_ACCOUNT" % upper,
                      "SECURITY_ACCOUNT" if upper == "STOCK" else ""):
        if not attribute:
            continue
        code = getattr(xtconstant, attribute, None)
        if isinstance(code, int) and not isinstance(code, bool):
            return int(code)
    return 0


#: 服务端“此答案已降级”标记落在重建后的 frame 上的位置。
#: ``DataFrame.attrs`` 需要 pandas >= 1.0；更老的版本会直接丢掉该标记，
#: 因此下游任何逻辑都不能依赖它存在。

def _normalize_code_for_filter(code):
    text = str(code or "").strip().upper()
    if "." not in text:
        return text
    return text.split(".", 1)[0]


def _is_hs_a_share(code):
    text = str(code or "").strip().upper()
    pure = _normalize_code_for_filter(text)
    if not (len(pure) == 6 and pure.isdigit()):
        return False
    if text.endswith(".SH"):
        return pure.startswith(("600", "601", "603", "605", "688", "689"))
    if text.endswith(".SZ"):
        return pure.startswith(("000", "001", "002", "003", "300", "301"))
    return pure.startswith(
        ("000", "001", "002", "003", "300", "301", "600", "601", "603", "605", "688", "689")
    )


def _full_a_share_code(code):
    """确保回调的 stock_code 带交易所后缀。

    原生 MiniQMT 的 XtOrder/XtTrade 携带完整 '600000.SH' 形式。来自旧服务端的
    事件（或回调对象不暴露交易所信息时）可能只带裸 6 位代码；此时按 A 股代码
    区间推断后缀，使消费方可以按完整形式作键。非 6 位或已带后缀的代码
    原样透传。
    """
    text = str(code or "").strip().upper()
    if "." in text or not (len(text) == 6 and text.isdigit()):
        return text
    if text.startswith(("600", "601", "603", "605", "688", "689")):
        return text + ".SH"
    if text.startswith(("000", "001", "002", "003", "300", "301")):
        return text + ".SZ"
    return text



_IPO_SH_PREFIXES = ("730", "732", "780", "787", "789", "707")
_IPO_SZ_PREFIXES = ("00", "30")
_IPO_BJ_PREFIXES = ("920", "889", "8", "4")


def ipo_market_of(code):
    """返回 "SH" / "SZ" / "BJ"，无法识别时返回 None。"""
    text = str(code or "").strip().upper()
    if not text:
        return None
    for suffix, market in ((".SH", "SH"), (".SZ", "SZ"), (".BJ", "BJ")):
        if text.endswith(suffix):
            return market
    if not text.isdigit():
        return None
    # 顺序很重要：否则北交所的 920/889 会先被更宽松的规则命中。
    if text.startswith(_IPO_BJ_PREFIXES):
        return "BJ"
    if text.startswith(_IPO_SH_PREFIXES):
        return "SH"
    if text.startswith(_IPO_SZ_PREFIXES):
        return "SZ"
    return None



class RpcServerRepliedError(RuntimeError):
    """服务端以错误作答——区别于超时/传输失败，后者的请求去向未知。

    这个区分对写入很关键：批量提交处理器只在逐项循环之前抛异常，所以“有回复
    的错误”意味着没有任何一项被执行，重试是安全的。超时则意味着批量可能仍在
    运行，重试会让委托翻倍。"""





_VERSION_WARNED = {"shown": False}


def warn_on_version_mismatch(ping_response):
    """当 QMT 侧的桥接层不是本客户端的版本时告警一次。

    部署到 QMT 只是拷文件，而 QMT 在策略重跑之间会保留模块，于是一个过期的
    服务端表现得像“修了但没生效”。在连接时就说明，而不是留给排查去发现。

    版本一致、服务端太老不报版本、或已经说过时静默。从不抛异常：这里在连接
    路径上。
    """
    if _VERSION_WARNED["shown"]:
        return None
    try:
        server = str((ping_response or {}).get("version") or "")
        if not server:
            return None      # 服务端早于版本上报；无可比较
        from ..version import __version__ as local

        if server == local:
            return None
        _VERSION_WARNED["shown"] = True
        log.warning(
            "版本不一致：客户端为 %s，QMT 端桥接为 %s。"
            "仅复制文件不会生效；QMT 在重复运行策略时会保留已加载模块，"
            "因此策略也必须重启。可设置 BIGQMT_AUTO_SYNC=1"
            "（或调用 xt_trader.sync_deployment()）将客户端包推送到"
            "QMT 的 Python 目录。",
            local, server)
        return (local, server)
    except Exception:
        return None


def auto_sync_enabled():
    """向运行中的交易终端写入需要显式开启，而不是连接带来的副作用。"""
    return _bool_value(os.environ.get("BIGQMT_AUTO_SYNC"), False)


