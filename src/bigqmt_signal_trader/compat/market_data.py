"""Market data normalization, dividend DataFrame builder, staleness checks, and bar poller."""

import datetime as _dt
import math
import threading
import time
import warnings

from .._coerce import as_row_list as _as_list
from ..code_utils import is_bond_code
from ..logging_setup import get_logger

log = get_logger("xtquant_compat")


DEFAULT_DOWNLOAD_FIELDS = [
    "time", "open", "high", "low", "close", "volume", "amount", "openInterest",
    "preClose",
]
# get_market_data_ex 每批的代码数，避免一次请求的股票过多导致整批超时（#47）。
DEFAULT_MARKET_DATA_CHUNK = 100
_TIME_COL_NAMES = ("stime", "time", "index", "date", "datetime", "timetag")



PARTIAL_MARKER_ATTR = "bigqmt_partial"

#: 已经告警过的原因，使轮询调用方只被通知一次，而不是每拉一次 K 线
#: 就通知一次（#139 正是不加节流的逐次日志的代价）。
_partial_warned = set()


def _attach_partial_marker(frame, marker):
    if not isinstance(marker, dict):
        return frame
    try:
        frame.attrs[PARTIAL_MARKER_ATTR] = dict(marker)
    except Exception:
        pass
    return frame


def _partial_marker(frame):
    """frame 上的服务端降级答案标记，没有则为 None。"""
    try:
        marker = frame.attrs.get(PARTIAL_MARKER_ATTR)
    except Exception:
        return None
    return marker if isinstance(marker, dict) else None


def _warn_partial_market_data(markers):
    """每种降级只说明一次：答案不是完整的那个。

    服务端也会记这条日志，但服务端日志在交易机上，调用方看不到——而 #237
    要解决的整个失效模式，正是答案看起来完整、实际并不完整。
    """
    for marker in markers:
        if not isinstance(marker, dict):
            continue
        key = (
            str(marker.get("reason") or ""),
            str(marker.get("period") or ""),
            str(marker.get("source") or ""),
            ",".join(str(name) for name in (marker.get("missing") or [])),
            bool(marker.get("fill_data_dropped")),
        )
        if key in _partial_warned:
            continue
        _partial_warned.add(key)
        message = (
            "bigqmt: %s bars for period=%s were served by %s, not the usual "
            "path: columns served %s%s%s. See DataFrame.attrs[%r]."
            % (marker.get("reason") or "partial",
               marker.get("period") or "?",
               marker.get("source") or "?",
               ",".join(str(name) for name in (marker.get("served") or [])) or "-",
               ("; MISSING %s" % ",".join(str(n) for n in marker["missing"]))
               if marker.get("missing") else "",
               "; fill_data did not reach the terminal"
               if marker.get("fill_data_dropped") else "",
               PARTIAL_MARKER_ATTR))
        warnings.warn(message, stacklevel=2)
        log.warning("%s", message)


def _restore_jsonable(value):
    if isinstance(value, dict):
        marker = value.get("__bigqmt_type__")
        if marker == "DataFrame":
            try:
                import pandas as pd

                frame = pd.DataFrame(value.get("records") or [],
                                     columns=value.get("columns") or None)
            except Exception:
                return value.get("records") or []
            # #237：服务端会标记“这不是所请求的答案”——列少了、参数被丢弃、
            # 换了服务对象。把它带到 frame 上，调用方不用去读终端日志就能看到。
            # 没有这个键的答案按原样重建，因此旧服务端与新客户端仍然一致。
            _attach_partial_marker(frame, value.get("__bigqmt_partial__"))
            return frame
        if marker == "Panel":
            # pandas 1.0 起移除了 Panel，现代客户端无法重建三维对象。它以一种
            # 调用方真正能用的形式返回：{item: DataFrame}（问题 #115）。轴标签
            # 一并带上，供需要知道这个立方体如何切分的人使用。
            return {key: _restore_jsonable(item)
                    for key, item in (value.get("data") or {}).items()}
        if marker == "Series":
            try:
                import pandas as pd

                return pd.Series(value.get("data") or {})
            except Exception:
                return value.get("data") or {}
        return {key: _restore_jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_restore_jsonable(item) for item in value]
    return value


_KNOWN_BAR_FIELDS = {
    "time", "open", "high", "low", "close", "volume", "amount",
    "settle", "openInterest", "preClose", "suspendFlag",
}


def _to_documented_market_data_shape(data, field_list, stock_list, period):
    """MiniQMT 文档化的 get_market_data K 线周期契约：
    ``dict[field] -> pd.DataFrame(index=stock_list, columns=time_list)``。

    大 QMT 对单只股票返回裸的长表 DataFrame，对多只股票返回
    ``dict[stock] -> 长表 DataFrame``——两者都不符合契约（报告方 2026-09-10
    的打印结果）。这里在客户端做透视：服务端仍保留长表形状，因此原生 RPC
    调用方和全零修复路径都不受影响，也不需要在 QMT 侧重部署。

    已符合文档的答案（键为字段名）以及任何不是逐股长表的形状（tick 周期、
    空表、标量）都原样透传。
    """
    if str(period or "").lower() == "tick":
        return data
    try:
        import pandas as pd
    except Exception:
        return data

    if hasattr(data, "columns"):
        # 裸 frame：单只股票，没有 dict 包装。
        code = str((_as_list(stock_list) or [""])[0])
        per_stock = {code: data}
    elif isinstance(data, dict) and data:
        keys = [str(k) for k in data.keys()]
        if all(k in _KNOWN_BAR_FIELDS for k in keys):
            return data  # 已是文档化的 {field: 宽表}
        per_stock = data
    else:
        return data

    fields = [str(f) for f in (field_list or []) if str(f) != "time"]
    wide = {}
    for code, frame in per_stock.items():
        # pandas Index 做真值判断会抛异常——这里不能写 `or []`。
        _cols = getattr(frame, "columns", None)
        columns = list(_cols) if _cols is not None else []
        if not columns:
            continue
        # RPC 路径的长表带 'index'，FormulaServer 构造的带
        # 'stime'。两者都是时间轴。
        time_col = next(
            (c for c in ("time", "index", "stime") if c in columns), None)
        if time_col is None:
            return data  # 不是 K 线长表——原样透传
        wanted = fields or [c for c in columns if c != time_col]
        for field in wanted:
            if field not in columns:
                continue
            wide.setdefault(field, {})[code] = frame.set_index(time_col)[field]
    if not wide:
        return data
    out = {field: pd.DataFrame(series).T for field, series in wide.items()}
    # MiniQMT 的 time_list 是字符串（'20260901'，dtype='str'——在实盘 miniQMT
    # 上打印 data['open'].columns 验证过，而不是靠直接 print，那样两种情况下
    # 都看不到引号）。把所有标签统一成 str，使 frame 的 dtype 与 miniQMT 一致。
    for frame in out.values():
        frame.columns = [str(c) for c in frame.columns]
    return out


# xtdata.get_divid_factors 的七个权息列（dict.thinktrader.net「除权数据」一节），
# 顺序就是大 QMT 原生返回里那个 7 元素列表的位置顺序：
#   dict{毫秒时间戳: [每股红利, 每股送转, 每转赠, 配股, 配股价, 是否股改, 复权系数]}
DIVID_FACTOR_COLUMNS = ("interest", "stockBonus", "stockGift",
                        "allotNum", "allotPrice", "gugai", "dr")
# 官方 frame 的完整列：time（毫秒时间戳）在前，然后是七个权息列，全部 float64。
DIVID_FRAME_COLUMNS = ("time",) + DIVID_FACTOR_COLUMNS

# 大 QMT 给的除权日毫秒戳是上海时间零点（实测三个样本 (ms/1000 + 8h) % 86400 == 0）。
# 用固定 +8h 折成 YYYYMMDD，不依赖客户端机器的时区。
_SHANGHAI_OFFSET_S = 8 * 3600


def _divid_day_key(key):
    """大 QMT 的毫秒时间戳键 -> xtdata 用作索引的 YYYYMMDD 字符串。

    已经是 YYYYMMDD 的键（8 位数字）原样返回；不是纯数字的一律不动，不做猜测。
    """
    import datetime as _dt

    text = str(key).strip()
    if len(text) == 8 and text.isdigit():
        return text
    try:
        number = float(text)
    except (TypeError, ValueError):
        return text
    seconds = number / 1000.0 if number > 1e11 else number
    day = _dt.datetime(1970, 1, 1) + _dt.timedelta(seconds=seconds + _SHANGHAI_OFFSET_S)
    return day.strftime("%Y%m%d")


def _divid_factors_frame(data):
    """``dict{ms: [7 个值]}`` -> ``xtdata.get_divid_factors`` 返回的 DataFrame。

    对照真实 xtdata 实测（在实盘 miniQMT 上 ``df.info()``）：

        Index: 19990823 to 20080707            <- 除权日，YYYYMMDD
        time, interest, stockBonus, stockGift,
        allotNum, allotPrice, gugai, dr        <- 8 列，均为 float64

    链路上传的是大 QMT 的原生形状——以当日毫秒时间戳为键、值为按位置排列的
    7 元素列表——所以这里补上日期索引、``time`` 列（毫秒键，float）、列名和
    float64 类型，做法与 ``get_market_data_ex`` 把链路记录转成 frame 相同。
    直接透传该 dict 会让所有按真实 xtdata 编写的调用方在 ``df["dr"]`` 上
    遇到 KeyError。

    行序保持服务端顺序（终端给出的时间顺序）。已是具名 dict 的值按名字读取。
    不是 dict 的一律原样透传，因此错误信封不会被变成空表。
    """
    if not isinstance(data, dict):
        return data
    import pandas as pd

    columns = list(DIVID_FRAME_COLUMNS)
    if not data:
        return pd.DataFrame(columns=columns, dtype="float64")
    rows = {}
    for key, value in data.items():
        try:
            time_ms = float(key)
        except (TypeError, ValueError):
            time_ms = float("nan")
        if isinstance(value, dict):
            if value.get("time") is not None:
                try:
                    time_ms = float(value["time"])
                except (TypeError, ValueError):
                    pass
            factors = [value.get(name) for name in DIVID_FACTOR_COLUMNS]
        else:
            seq = list(value) if isinstance(value, (list, tuple)) else [value]
            factors = (seq + [None] * len(DIVID_FACTOR_COLUMNS))[:len(DIVID_FACTOR_COLUMNS)]
        rows[_divid_day_key(key)] = [time_ms] + factors
    frame = pd.DataFrame.from_dict(rows, orient="index", columns=columns)
    return frame.astype("float64")


def _digits_only(value):
    return "".join(ch for ch in str(value or "") if ch.isdigit())


def _time_compare_digits(value):
    """14 位数字字符串，使 QMT 时间戳可按时间先后比较。"""
    digits = "".join(ch for ch in str(value or "") if ch.isdigit())
    if not digits:
        return ""
    return digits[:14].ljust(14, "0")


def _parse_qmt_stime(value):
    digits = _digits_only(value)
    if len(digits) >= 14:
        try:
            return _dt.datetime.strptime(digits[:14], "%Y%m%d%H%M%S")
        except ValueError:
            return None
    if len(digits) >= 8:
        try:
            return _dt.datetime.strptime(digits[:8], "%Y%m%d")
        except ValueError:
            return None
    return None


# FormulaServer 快照滞后检测：实测它会把 1m 数据冻结数小时（11:30 后不再
# 更新，收盘后还在发午间数据）。对直连回答的 intraday 数据做时间差检测：
# 滞后即告警 + 本次自动回落 RPC 桥拿实时数据，并在冷却期内跳过直连
# （冷却到期自动重新探测，自愈）。
_FORMULA_STALE_INTRADAY_PERIODS = ("tick", "1m", "3m", "5m", "15m", "30m", "1h")
_FORMULA_STALE_WARN_LAG_SECONDS = 30 * 60
_FORMULA_STALE_COOLDOWN_SECONDS = 120.0
_formula_stale_warned = {}
_formula_stale_until = {"ts": 0.0}


def _formula_bars_stale(data, params):
    """返回 (code, newest_dt, lag_seconds) 或 None。只检测，不告警。"""
    try:
        period = str((params or {}).get("period") or "").lower()
        if period not in _FORMULA_STALE_INTRADAY_PERIODS:
            return None
        now = _dt.datetime.now()
        today = now.date()
        for code, df in (data or {}).items():
            # 公式直连返回的帧时间轴在 stime 列（RangeIndex），
            # 兼容层归一化后的帧在索引上——两种形态都认。
            newest_value = None
            for col in ("stime", "time"):
                if col in list(getattr(df, "columns", [])):
                    newest_value = df[col].iloc[-1]
                    break
            if newest_value is None:
                index = getattr(df, "index", None)
                if index is not None and len(index):
                    newest_value = index[-1]
            newest = _parse_qmt_stime(newest_value)
            if newest is None:
                continue
            lag = (now - newest).total_seconds()
            if (newest.date() < today) or (lag > _FORMULA_STALE_WARN_LAG_SECONDS):
                return (str(code), newest, lag)
    except Exception:
        pass
    return None


def _warn_stale_formula_bars(data, params, hit=None, logger=None):
    try:
        period = str((params or {}).get("period") or "").lower()
        today = _dt.datetime.now().date()
        if hit is None:
            hit = _formula_bars_stale(data, params)
        if hit is None:
            return
        code, newest, lag = hit
        key = (code, period, str(today))
        if _formula_stale_warned.get(key):
            return
        _formula_stale_warned[key] = True
        (logger or log).warning(
            "FormulaServer 返回的 %s %s 数据疑似过期：最新 K 线 %s 落后当前时间 %.0fs。"
            "实时读取将回退到 RPC 桥接（冷却 %.0fs）。",
            code, period, newest, lag, _FORMULA_STALE_COOLDOWN_SECONDS,
        )
    except Exception:
        pass


def _formula_stale_active():
    """冷却期内跳过公式直连（检测到滞后之后的一段时间）。"""
    return time.time() < _formula_stale_until.get("ts", 0.0)


def _qmt_stime_index(value):
    digits = _digits_only(value)
    if len(digits) >= 14:
        return digits[:14]
    if len(digits) >= 8:
        return digits[:8]
    return str(value or "")


_EPOCH_PLACEHOLDER_FLOOR = "19900101"


def _is_epoch_placeholder_label(value):
    """对于早于 A 股市场本身的 K 线标签返回 True（#228）。

    请求一段它没有数据的区间时，大 QMT 不会返回零行——它返回一行盖在纪元上
    的数据（`stime` 为 `19700101`，OHLC 和成交量全为零）。miniQMT 在那里
    返回空表，而那才是本桥接层承诺的契约。

    这一行并非无害：遍历行来推导周期边界的调用方会把它当成真实 K 线，并向
    日历询问 `1969-12-29~1970-01-04`。有一个下游实例就因此在 09:11 盘前挂掉，
    一直空转到有人手动停掉它，而它此前已经落盘了需要人工清理的
    `bar_time=1970-01-01` 行。

    下限取市场自身的起点，不是可调参数：上海证券交易所 1990 年 12 月开市，
    更早的都不可能是真实 K 线。落在 *合理* 日期上的全零行保持原样——停牌日
    成交量确实为零，而且 `fill_data=True` 本来就是故意补空缺。
    """
    digits = _digits_only(value)
    if len(digits) < 8:
        return False
    return digits[:8] < _EPOCH_PLACEHOLDER_FLOOR


def _iso_week_start_label(value):
    """``1w`` K 线标签所属 ISO 周的周一，格式 YYYYMMDD。

    大 QMT 用 ISO 周的 **周日** 标注周线。在实盘终端上实测，19/19 周的周线
    收盘价都等于周一至周日内最后一个交易日的收盘价，其中两周因假期缩短——
    所以该标签是周期结束日，不是周期起始日（#166）。

    从标签本身（而不是上一根 K 线所在位置）倒推周一，才可能为窗口的第一根
    K 线补值。无法解析时返回 None，让调用方什么都不补，而不是靠猜。
    """
    parsed = _parse_qmt_stime(value)
    if parsed is None:
        return None
    day = parsed.date()
    return (day - _dt.timedelta(days=day.weekday())).strftime("%Y%m%d")


def _month_start_label(value):
    """K 线标签所属月份的 1 号，格式 YYYYMMDD。"""
    parsed = _parse_qmt_stime(value)
    if parsed is None:
        return None
    return parsed.strftime("%Y%m") + "01"


def _quarter_start_label(value):
    """K 线标签所属季度第一个月的 1 号。"""
    parsed = _parse_qmt_stime(value)
    if parsed is None:
        return None
    month = ((parsed.month - 1) // 3) * 3 + 1
    return "%04d%02d01" % (parsed.year, month)


def _halfyear_start_label(value):
    """K 线标签所属半年的 1 月 1 日或 7 月 1 日。"""
    parsed = _parse_qmt_stime(value)
    if parsed is None:
        return None
    return "%04d0101" % parsed.year if parsed.month <= 6 else "%04d0701" % parsed.year


def _year_start_label(value):
    """K 线标签所属年份的 1 月 1 日。"""
    parsed = _parse_qmt_stime(value)
    if parsed is None:
        return None
    return "%04d0101" % parsed.year


def _period_end_label(period, value):
    """K 线标签所属自然周期的最后一个日历日。

    仅用于区分进行中的 K 线（周期尚未结束）与已结束的 K 线。
    无法解析时返回 None。
    """
    parsed = _parse_qmt_stime(value)
    if parsed is None:
        return None
    day = parsed.date()
    if period == "1w":
        return (day - _dt.timedelta(days=day.weekday()) + _dt.timedelta(days=6)).strftime("%Y%m%d")
    if period == "1mon":
        year, month = parsed.year, parsed.month
        end = _dt.date(year + month // 12, month % 12 + 1, 1) - _dt.timedelta(days=1)
        return end.strftime("%Y%m%d")
    if period == "1q":
        month = ((parsed.month - 1) // 3) * 3 + 3
        end = _dt.date(parsed.year + month // 12, month % 12 + 1, 1) - _dt.timedelta(days=1)
        return end.strftime("%Y%m%d")
    if period == "1hy":
        return "%04d0630" % parsed.year if parsed.month <= 6 else "%04d1231" % parsed.year
    if period == "1y":
        return "%04d1231" % parsed.year
    return None


def _bar_float(value):
    """K 线单元格转成 float，非数字一律返回 None。

    NaN 有意算作“不是数字”：preClose 整列为 NaN 与整列为 0 含义相同——
    终端没有作答。
    """
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:  # NaN
        return None
    return number


def _frame_bar_labels(frame):
    """按行顺序的 K 线标签，取自规范化后的索引或 stime 列。

    两个来源都先检查是否为日期形状，而不直接信任：没经过
    _normalize_market_data_frame 的 frame 仍带位置索引，否则 0/1/2 会被
    当成 K 线标签。
    """
    for from_index in (True, False):
        try:
            values = list(frame.index) if from_index else list(frame["stime"])
        except Exception:
            continue
        labels = [_qmt_stime_index(value) for value in values]
        if labels and all(len(_digits_only(label)) >= 8 for label in labels):
            return labels
    return []


def _qmt_datetime_to_epoch_ms(dt_value):
    # QMT 的 K 线标签是中国本地时间；MiniQMT 的 time 列是毫秒时间戳。
    china_tz = _dt.timezone(_dt.timedelta(hours=8))
    return int(dt_value.replace(tzinfo=china_tz).timestamp() * 1000)


def _normalize_market_data_frame(df, field_list=None):
    try:
        columns = list(df.columns)
    except Exception:
        return df
    if "stime" not in columns:
        return df

    requested = [str(field) for field in (field_list or [])]
    try:
        out = df.copy()
        stimes = list(out["stime"])
        out.index = [_qmt_stime_index(value) for value in stimes]
        if "time" in out.columns or "time" in requested:
            out["time"] = [
                _qmt_datetime_to_epoch_ms(parsed) if parsed is not None else None
                for parsed in (_parse_qmt_stime(value) for value in stimes)
            ]
        # 丢掉大 QMT “该区间无数据”的占位行（#228）。在派生列生成后按位置
        # 删除，因此保留下来的行仍持有属于自己的数值。
        keep = [
            position for position, value in enumerate(stimes)
            if not _is_epoch_placeholder_label(value)
        ]
        if len(keep) != len(stimes):
            out = out.iloc[keep]
        if requested:
            keep = [field for field in requested if field in out.columns]
            if keep:
                return out[keep]
        if "stime" in out.columns:
            return out.drop(columns=["stime"])
        return out
    except Exception:
        return df


def _ensure_preclose_from_lag(df, field_list=None, period=None):
    """preClose 行级兜底: 该列缺失/为0 且当日 close 有效时, 用前收 lag 补。

    big QMT 对正常股票返回真实 preClose; 但 (a) 早期本地缓存文件缺该列,
    (b) 个别行可能为0。除权除息日 lag(前收) 与官方 preClose 略有偏差, 可接受。

    两条边界（第一版没有，打红了 11 个测试）：

    * **只在调用方要了这列时才补列**——``field_list`` 为空是 MiniQMT 的
      「全字段」，含 preClose；显式给了 ``field_list`` 且没点 preClose 的，
      返回列要和 MiniQMT 一样只有点名的那些，不能多出一列。
    * **有精确来源的周期不用 lag 填 0**：``1w`` 的 preClose 终端恒为 0，
      ``_backfill_pre_close`` 按日线取周首日的真实前收（#166），除权在周首日
      时 lag 是错的；lag 先把 0 盖掉，回填就再也看不到「缺」了。回填关掉或
      没有日线时留 0——沉默的错价比 0 更糟，#166 的测试就是这么钉的。
    """
    try:
        if not hasattr(df, "columns") or "close" not in df.columns:
            return df
        requested = [str(f) for f in (field_list or [])]
        wants_column = not requested or "preClose" in requested
        close = df["close"]
        valid_close = close.notna() & (close > 0)
        lag = close.shift(1)
        fill = lag.where(lag.notna() & (lag > 0), close)
        if "preClose" not in df.columns:
            if not wants_column:
                return df
            # 停牌/无数据帧也保证列存在(填0), 与 MiniQMT 行为一致, 避免下游 KeyError
            out = df.copy()
            out["preClose"] = fill.where(valid_close, 0)
            return out
        if str(period or "") in PRE_CLOSE_BACKFILL_PERIODS:
            return df
        if not bool(valid_close.any()):
            return df
        bad = (df["preClose"].isna() | (df["preClose"] == 0)) & valid_close
        if not bool(bad.any()):
            return df
        out = df.copy()
        out.loc[bad, "preClose"] = fill[bad]
        return out
    except Exception:
        return df


def _ensure_suspend_flag_column(df, field_list=None):
    """suspendFlag 列形状兜底: 空 field_list(=全字段)或点名时, 缺列则补 0。

    合成回落帧(``synth_period_primary_empty``, #237)的 servant
    (ContextInfo.get_market_data)只服务 OHLCV+amount 六列, 实测把
    suspendFlag 混进请求会让整个请求 0 行, 所以服务端给不出这列——
    MiniQMT 的同请求却带全部 11 列。下游按 MiniQMT 习惯读
    ``df["suspendFlag"]`` 会 KeyError; 自己 concat 补列会拿到 NaN,
    对它做整数转换直接 ValueError。

    与 ``_ensure_preclose_from_lag`` 的缺列分支同一条边界: 只在调用方
    要了这列(field_list 为空或点了 suspendFlag)时补列, 显式点名清单
    不多出列。值填 0 与该函数对停牌/无数据帧的处理一致(避免下游
    KeyError); 注意 0 是形状契约的默认值, 不是合成周期的真实停牌
    标志——真值需要按日线聚合(suspendFlag 在日线 RPC 有真值), 可作
    后续增强, 同 preClose 的 #166 精确回填之于 lag 的关系。
    """
    try:
        if not hasattr(df, "columns"):
            return df
        if "suspendFlag" in df.columns:
            return df
        requested = [str(f) for f in (field_list or [])]
        if requested and "suspendFlag" not in requested:
            return df
        out = df.copy()
        out["suspendFlag"] = 0
        return out
    except Exception:
        return df


def _ensure_kline_columns(df, field_list=None, period=None):
    """K 线可选列的形状兜底组合: preClose(lag) 之后补 suspendFlag。"""
    return _ensure_suspend_flag_column(
        _ensure_preclose_from_lag(df, field_list=field_list, period=period),
        field_list=field_list)


def _normalize_market_data_result(data, field_list=None, period=None):
    if not isinstance(data, dict):
        return _ensure_kline_columns(data, field_list=field_list, period=period)
    return {
        code: _ensure_kline_columns(
            _normalize_market_data_frame(frame, field_list=field_list),
            field_list=field_list, period=period)
        for code, frame in data.items()
    }



MARKET_TOKENS = frozenset({"SH", "SZ", "BJ", "HK"})
# 显式代码超过这个数量之后，一次 RPC 的超时就比“读取交易所再过滤”的额外
# 开销更值得关注（问题 #104）。在实盘桥上实测：query_orders 1.5s、
# get_asset 1.4s、get_financial_data 热态 0.8s、全市场 get_full_tick 7.7s。
# 旧的 6s 默认值低于普通 QMT 数据调用的成本，而在这里超时比等待更糟：桥接层
# 仍在继续处理被放弃的请求，于是下一次调用排在它后面，一次超时衍生更多超时。
# 全市场快照路径本来就用了 30s，所以只有一个数字而不是两个。
DEFAULT_RPC_TIMEOUT_SECONDS = 30.0

# 批量超时按规模放大：服务端在 adjust 线程上串行执行批量项。盘中每项成本是
# 毫秒级，但柜台断连时约 300ms——于是 100 项的批量连 30s 默认值都撑不到
# （实盘 2026-09-05：客户端放弃并退回逐笔，而仍在运行的批量也完成了，100 笔
# 委托变成 200 笔）。等待时间随 N 放大，让客户端比服务端活得久。
BATCH_TIMEOUT_FLOOR_SECONDS = 15.0
BATCH_TIMEOUT_PER_ITEM_SECONDS = 0.5



LARGE_CODE_LIST = 1000
# 回退先读什么。股票只占交易所挂牌的 8.7%，所以从窄范围起步是 1.08s 对
# 7.4s；只有它没命中时才扩到 "all"。
DEFAULT_FALLBACK_TYPES = ("stock",)

# 交易进程保留多少组 int -> 合同编号 的映射，使调用方把 id 过一遍 JSON 丢掉
# 字符串之后，撤单仍能解析（问题 #113）。
_ORDER_ID_MEMORY = 4096


def _markets_of(codes):
    """给定带后缀代码所在的行情品种标记；若有代码的后缀无法识别则返回空——
    靠过滤一次交易所读取，救不回一个我们定位不了的代码。"""
    markets = set()
    for code in codes or []:
        _, _, suffix = str(code).rpartition(".")
        suffix = suffix.upper()
        if suffix not in MARKET_TOKENS:
            return set()
        markets.add(suffix)
    return markets


# 每个交易所的行情品种标记要按哪些品种去请求。
#
# 服务端会把行情品种标记收窄到 `types`，默认 ("stock",)——于是 "SH" 变成
# 上证A股板块列表。所以不说明想要什么的品种请求会静默丢掉可转债、基金、ETF
# 和指数：它们仍被订阅并推送，但不在第一帧里（#358）。改要 ["all"] 的代价是
# 整个交易所挂牌（26744 个标的，在 adjust 线程上约 7.5s），而这正是
# #247/#104 去掉的东西。于是从实际请求的代码推断品种。
#
# 前缀是各交易所自己的代码段。可转债不列在这里——code_utils.is_bond_code
# 已经拥有那些前缀，重复一遍正是两份拷贝逐渐漂移的起因。
#
#   SH  600/601/603/605/688/689 股票 · 5xx 基金/ETF · 000xxx 指数
#   SZ  00x/30x 股票 · 15x/16x/18x 基金/ETF · 39xxxx 指数 (980xxx.SZ 也是指数，
#       不在「沪深指数」板块里，所以不认它)
#   北交所 43/83/87/88/92 股票（899050.BJ 北证50 是指数，而沪深指数不包含
#       它，所以有意保持不分类）
#
# 在这里匹配不上的代码不做猜测：它改走逐代码的直连路径，更慢但正确。猜测
# 恰恰是代码当初丢失的原因。
_PRIME_TYPES_BY_PREFIX = {
    "SH": ((("600", "601", "603", "605", "688", "689"), ("stock",)),
           (("5",), ("fund", "etf")),
           (("000",), ("index",))),
    # 用 30 而不是 300/301：深证A股已经挂牌 302132.SZ，而 30x 段是创业板
    # 专属，放宽也不会吞掉别的品种。
    "SZ": ((("000", "001", "002", "003", "30"), ("stock",)),
           (("15", "16", "18"), ("fund", "etf")),
           (("39",), ("index",))),
    "BJ": ((("43", "83", "87", "88", "92"), ("stock",)),),
}


def _prime_tick_types(code):
    """把行情品种标记收窄到 `code` 对应的品种，或返回 ()。

    () 表示“无法可靠分类”——调用方不得代这个代码去收窄。
    """
    text = str(code or "").strip().upper()
    if "." not in text:
        return ()
    pure, _, market = text.partition(".")
    if not pure.isdigit():
        return ()
    if is_bond_code(text):
        return ("convertible",)
    for prefixes, kinds in _PRIME_TYPES_BY_PREFIX.get(market, ()):
        if pure.startswith(prefixes):
            return kinds
    return ()


def _full_tick_params(codes, types=None):
    """get_full_tick 的 RPC 参数。`types` 在请求时就把全市场标记收窄到单一
    品种——对回复做过滤仍要为交易所挂牌的所有标的付 QMT 的逐标的成本
    （问题 #104）。"""
    params = {"codes": codes}
    if types:
        params["types"] = [types] if isinstance(types, str) else list(types)
    return params


_FIELD_LIST_NOTICE = {"shown": False}
DIRECT_PATH_FIELDS = ("open", "high", "low", "close", "volume", "amount")

# preClose 被大 QMT 答成 0.0 的周期，因此改由日线补（#166）。
# 在国金 2.1.19.0 / 0.3.19 上只读实测：1d/1mon/1q/1hy/1y 都带真实 preClose，
# 只有 1w 为 0，且对所有试过的代码、两种 fill_data 设置都如此。往这里加周期
# 必须同样先做实测——各周期的标签语义不同，是验证出来的，不是猜的。
# assumed.
PRE_CLOSE_BACKFILL_PERIODS = ("1w",)
_PRE_CLOSE_PERIOD_STARTS = {"1w": _iso_week_start_label}
_PRE_CLOSE_NOTICE = {"shown": False}

# 进行中的 K 线由 QMT 按请求窗口（而不是本地全部数据）合成的那些周期
# （#226）。像 #172 钉住周期列表那样用集合钉住——新周期必须有实测才进来。
RESYNTH_ONGOING_PERIODS = ("1w", "1mon", "1q", "1hy", "1y")
RESYNTH_PERIOD_STARTS = {
    "1w": _iso_week_start_label,
    "1mon": _month_start_label,
    "1q": _quarter_start_label,
    "1hy": _halfyear_start_label,
    "1y": _year_start_label,
}
_RESYNTH_NOTICE = {"shown": False}
_DAILY_RESCUE_NOTICE = {"shown": False}


def _in_trading_session(now):
    """日盘时段内的工作日（集合竞价开盘至收盘后的结算宽限）。重合成过去从
    09:30 开始，但零成交量的进行中 K 线在 09:26 就测到了（#307）：终端的
    救援在集合竞价撮合之后、连续交易开盘之前就给出合成周期 K 线。收盘之后
    进行中的多日 K 线已定稿，原样透传（#226 的盘后对照）。"""
    if now.weekday() > 4:
        return False
    return _dt.time(9, 15) <= now.time() <= _dt.time(15, 5)



def _notice_field_list_cost(field_list):
    """说明一次：点名字段才是快路径的开关。

    这不是在提示谁犯了错：空的 field_list 正确返回全部 11 列，而那只有 RPC
    做得到。但除非有人告诉你它存在，否则这个提速是看不见的（问题 #104）。
    索要直连路径没有的字段是安全的——它会退回 RPC，而不是返回 NaN。"""
    if field_list or _FIELD_LIST_NOTICE["shown"]:
        return
    _FIELD_LIST_NOTICE["shown"] = True
    try:
        log.info(
            "field_list 为空时，get_market_data_ex 会返回全部 11 列，必须通过 RPC 读取。"
            "如果六个 OHLCV 字段 %s 已足够，请将它们作为 field_list 传入；"
            "该路径由 FormulaServer 直连，实测 0.015s，而 RPC 为 5.8s。"
            "指定 preClose / suspendFlag / settelementPrice / openInterest 时"
            "会回退到 RPC，因此更宽的 field_list 安全但不会更快。",
            ", ".join(DIRECT_PATH_FIELDS))
    except Exception:
        pass


# K 线订阅靠轮询，因为服务端没有针对 K 线的推送：桥接层只暴露
# ContextInfo.subscribe_whole_quote，而它只带 tick。间隔是“K 线最多能有多
# 旧”的下限，而不是新鲜度的承诺。
DEFAULT_BAR_POLL_INTERVAL_SECONDS = 3.0


class _BarPoller(object):
    """最新 K 线变化时发出 K 线回调。

    MiniQMT 的 subscribe_quote 逐根推送 K 线更新。这里通过重读最近几根 K 线、
    仅当最新一根变化时才触发来近似，使按 MiniQMT 编写的调用方继续可用。
    每个回调都被包裹：抛异常的订阅者不能杀掉轮询线程并静默终止订阅。
    """

    def __init__(self, fetch, callback, interval_seconds, on_error=None,
                 on_no_data=None):
        self._fetch = fetch
        self._callback = callback
        self._interval = max(0.2, float(interval_seconds))
        self._on_error = on_error
        self._on_no_data = on_no_data
        self._stop = threading.Event()
        self._last_signature = None
        self._reported_no_data = False
        self._thread = threading.Thread(target=self._loop)
        self._thread.daemon = True

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()

    @staticmethod
    def _signature(data):
        """以低成本识别最新一根 K 线，不假设容器类型。"""
        try:
            for value in (data or {}).values():
                if value is None:
                    continue
                if hasattr(value, "empty"):          # pandas 的 DataFrame
                    if getattr(value, "empty", True):
                        continue
                    return str(value.index[-1]), int(len(value))
                if isinstance(value, (list, tuple)) and value:
                    return repr(value[-1]), len(value)
                if isinstance(value, dict) and value:
                    key = sorted(value.keys())[-1]
                    return repr(key), len(value)
        except Exception:
            return None
        return None

    def _loop(self):
        while not self._stop.is_set():
            try:
                data = self._fetch()
                signature = self._signature(data)
                if signature is None:
                    # 该周期还没有 K 线。订阅是活的，数据出现就会开始触发，
                    # 但在这之前调用方什么都收不到——除非我们明说，否则这与
                    # 订阅已坏无法区分。只报告一次，不按轮询次数重复。
                    if not self._reported_no_data:
                        self._reported_no_data = True
                        if self._on_no_data is not None:
                            self._on_no_data()
                elif signature != self._last_signature:
                    self._reported_no_data = False
                    self._last_signature = signature
                    if self._callback is not None:
                        self._callback(data)
            except Exception as exc:
                if self._on_error is not None:
                    try:
                        self._on_error(exc)
                    except Exception:
                        pass
            self._stop.wait(self._interval)


