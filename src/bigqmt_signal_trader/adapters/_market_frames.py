"""Pure market-data frame inspection, empty-answer detection, and synthetic-bar helpers."""

from .._coerce import safe_float_or_none as _float_or_none


def _int_or_default(value, default):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _bool_flag(value):
    """一个请求标记的布尔值，JSON 的 false 拼写也会被识别。

    ``bool("false")`` 是 True，这就是诊断开关永久开启的原因。
    参数通过 RPC 以 JSON 形式传入，因此调用方写入 ``"false"`` 或 ``"0"`` 必须意味着它。
    """
    if isinstance(value, str):
        return value.strip().lower() not in ("", "0", "false", "no", "none")
    return bool(value)


def _row_day(row):
    """数据条（bar）所属的日期（格式为 YYYYMMDD），该日期取自数据条中包含的任一时间列。

    根据构建版本的不同，返回的数据条可能以 stime、time 或 date 作为索引键；
    其对应的值可能是毫秒级时间戳、'YYYY-MM-DD ...' 格式的字符串，也可能直接就是 YYYYMMDD 格式。
    此处仅关注日期部分（问题 #165 的逻辑是每次处理一天的数据），因此需将其统一标准化为 YYYYMMDD 格式；若遇到其他格式，则直接忽略。
    """
    for key in ("stime", "time", "date", "datetime", "timetag"):
        raw = row.get(key)
        if raw in (None, ""):
            continue
        text = str(raw).strip()
        digits = "".join(ch for ch in text if ch.isdigit())
        if len(digits) >= 13:                      # ms epoch
            try:
                import datetime as _d

                return _d.datetime.fromtimestamp(int(digits[:13]) / 1000.0).strftime("%Y%m%d")
            except Exception:
                continue
        if len(digits) >= 8:                       # YYYYMMDD, possibly with a time tail
            return digits[:8]
    return ""


def _frame_rows(frame):
    """一个行情数据帧，转换为行字典列表，无论其原始形态如何。

    pandas DataFrame，该桥的可序列化标记，字典列表或
    列数组的字典——与 quote_utils 处理的四个形状相同。否
    pandas import：这也在 QMT 的嵌入式 Python 中运行。
    """
    if frame is None:
        return []
    if isinstance(frame, dict) and frame.get("__bigqmt_type__") == "DataFrame":
        return _frame_rows(frame.get("records") or [])
    if hasattr(frame, "columns") and hasattr(frame, "iloc"):
        try:
            columns = list(frame.columns)
            return [{name: frame[name][i] for name in columns}
                    for i in range(len(frame))]
        except Exception:
            return []
    if isinstance(frame, (list, tuple)):
        return [row for row in frame if isinstance(row, dict)]
    if isinstance(frame, dict):
        columns = {k: v for k, v in frame.items() if hasattr(v, "__len__")
                   and not isinstance(v, (str, bytes))}
        if not columns:
            return [dict(frame)]
        length = min(len(v) for v in columns.values())
        return [{k: v[i] for k, v in columns.items()} for i in range(length)]
    return []


def _raw_frame_columns(field_list):
    columns = [str(field) for field in (field_list or [])]
    if columns and "stime" not in columns:
        columns.insert(0, "stime")
    return columns


def _records_have_rows(records):
    """当``records`` 至少带有一个小节时为真。

    ``get_market_data_ex_ori`` 回答两个空形状：

    *行列表 (``[]``)
    *一个由列数组组成的字典，每个数组的长度都为 0

    Python 中的列字典是真的。在Guojin 2.0.8.0上是
    1mon+ 的空答案（12 个键，所有长度为 0，于 2026 年 9 月 11 日测量）。
    “如果记录：”将其视为数据，因此 #237 的救援从未运行：
    Primary 被保留，``synth_fallback_only=True`` （跳过它）仍然
    从``ContextInfo.get_market_data`` 回答了 10 行。
    """
    if records is None:
        return False
    if isinstance(records, dict):
        if records.get("__bigqmt_type__") == "DataFrame":
            return _records_have_rows(records.get("records"))
        for column in records.values():
            try:
                if len(column) > 0:
                    return True
            except TypeError:
                if column not in (None, ""):
                    return True
        return False
    try:
        return len(records) > 0
    except TypeError:
        return bool(records)


def _market_data_answer_empty(answer):
    """当答案中没有代码携带单行时为 true。

    涵盖两种形状 get_market_data_ex 可以返回：原始路径的
    可序列化标记字典（记录列表*或*列数组的字典）
    和普通路径的 pandas 框架（索引长度）。任何东西
    无法识别的算作答案而不是空的——必须重试
    永远不要用空东西替换数据。
    """
    if not isinstance(answer, dict) or not answer:
        return True
    for value in answer.values():
        if isinstance(value, dict) and value.get("__bigqmt_type__") == "DataFrame":
            if _records_have_rows(value.get("records")):
                return False
        elif hasattr(value, "index"):
            try:
                if len(value.index) > 0:
                    return False
            except Exception:
                return False
        elif _records_have_rows(value):
            return False
    return True


def _raw_market_data_payload(payload, field_list, stock_list, partial=None):
    """Serialisable ``{code: DataFrame envelope}``.

    ``partial`` rides along as an extra envelope key when the answer is not
    the one that was asked for -- fewer columns, a dropped argument, a
    different servant. An older client simply ignores the key (skew-safe);
    this repo's client turns it into ``DataFrame.attrs["bigqmt_partial"]`` and
    warns, so a caller learns their answer is degraded without having to read
    the terminal's log.
    """
    if not isinstance(payload, dict):
        return payload
    source = {str(code): records for code, records in payload.items()}
    codes = []
    for code in list(stock_list or []) + list(source):
        text = str(code)
        if text not in codes:
            codes.append(text)
    columns = _raw_frame_columns(field_list)
    frames = {}
    for code in codes:
        frame = {
            "__bigqmt_type__": "DataFrame",
            "columns": columns,
            "records": source.get(code) or [],
        }
        if partial:
            frame["__bigqmt_partial__"] = dict(partial)
        frames[code] = frame
    return frames


# 国金终端的 get_local_data 不接收字段列表，且参数名是 divid_type，
# 因此该回退路径实际由 ContextInfo.get_market_data 应答（#237）。
# 任一个字段不受支持都会使整次查询返回空。settle 在不同版本拼写不同，
# 这里只传逐字段实测可用且名称稳定的六个字段。
_SYNTH_RESCUE_SERVED_FIELDS = ("open", "high", "low", "close", "volume", "amount")


def _single_code_frame(answer, code):
    """The one code's bar frame out of whatever ContextInfo answered.

    Asked for ONE code with a count or a time range, the terminal's
    ``get_market_data`` returns a **bare** ``pandas.DataFrame`` (index = bar
    labels, columns = fields) -- not ``{code: frame}``. Asked for several it
    returns a ``pandas.Panel`` (QMT ships pandas 0.22). The rescue asks one
    code at a time precisely so it lands on the first, predictable branch;
    the other shapes are handled defensively, not relied on.

    Returns None when the answer carries nothing for this code.
    """
    if answer is None:
        return None
    if isinstance(answer, dict):
        if answer.get("__bigqmt_type__") == "DataFrame":
            return answer
        text = str(code)
        for key, value in answer.items():
            if str(key) == text:
                return value
        if len(answer) == 1:
            return list(answer.values())[0]
        return None
    if hasattr(answer, "columns") and hasattr(answer, "index"):
        return answer                      # the single-code DataFrame branch
    try:
        return answer[code]                # pandas Panel: item axis is the code
    except Exception:
        return None


def _frame_axis_rows(frame):
    """``[(axis label, row dict), ...]`` for a market-data frame.

    ``_frame_rows`` above is not enough here: the rescue's frame carries the
    bar date on the frame's *index*, not in a column, and ``_frame_rows``
    reads a pandas frame positionally (``frame[name][i]``), which is label
    lookup on a date-indexed frame and raises. So walk the index explicitly.
    """
    if frame is None:
        return []
    if isinstance(frame, dict) and frame.get("__bigqmt_type__") == "DataFrame":
        columns = [str(name) for name in (frame.get("columns") or [])]
        out = []
        for record in frame.get("records") or []:
            if isinstance(record, dict):
                row = dict(record)
            elif isinstance(record, (list, tuple)) and columns:
                row = dict(zip(columns, record))
            else:
                continue
            out.append((row.get("stime"), row))
        return out
    if hasattr(frame, "columns") and hasattr(frame, "index"):
        try:
            columns = [name for name in frame.columns]
            labels = list(frame.index)
            series = {name: list(frame[name]) for name in columns}
            return [
                (label, {str(name): series[name][i] for name in columns})
                for i, label in enumerate(labels)
            ]
        except Exception:
            return []
    return [(row.get("stime") or row.get("index") or row.get("time"), row)
            for row in _frame_rows(frame)]


def _bar_axis_label(label, row):
    """The bar's ``stime`` spelling, or None when there is no usable one.

    A frame indexed 0..n (positional, no dates) must not be turned into bars
    stamped "0", "1", "2" -- that would be a fabricated time axis, which is
    worse than the empty answer it replaced. None means "abandon".
    """
    for candidate in (row.get("stime"), label, row.get("time")):
        text = str(candidate if candidate is not None else "")
        digits = "".join(ch for ch in text if ch.isdigit())
        if len(digits) >= 8:
            return text
    return None


def _leading_synthetic_bars(rows):
    """How many leading rows are QMT's count-padding rather than real bars.

    Asked for more bars than it has, the rescue's servant does not return
    fewer -- it pads the HEAD to reach ``count`` with rows carrying the first
    real bar's price in all four OHLC slots and zero volume/amount. Measured
    on 600519.SH 1y count=10: seven rows stamped 20171231..20231231, every one
    of them ``open=high=low=close=1524.0, volume=0, amount=0`` -- 1524.0 being
    the close of the first real (2024) bar. Moutai did not trade at 1524 in
    2017.

    Dropping them is what makes the fallback faithful, not a guess: with the
    pad removed the answer is identical row-for-row to what the primary path
    returns on a terminal where the primary works (verified for 600519.SH and
    000001.SZ across 1w/1d/1mon/1q/1hy/1y, and for 1mon count=200 where the
    primary has 26 bars and the rescue padded to 200).

    A genuinely zero-volume monthly/quarterly/yearly bar (a security suspended
    for the whole period) at the HEAD of the window is dropped too. It carries
    no price information -- all four prices are the carried-forward previous
    close -- and this runs only in the rescue path, where the alternative is
    zero rows. The caller narrows it further by only trimming when the answer
    actually reached ``count``: padding exists only to reach it, so a short
    answer was never padded and must not be trimmed.

    Deliberately NOT tightened to "must equal the first real close": under
    ``dividend_type != none`` the pads come back scaled per date, so they stay
    ``o == h == l == c`` while no longer matching any single close. The
    tightened test would let exactly those through.
    """
    count = 0
    for row in rows:
        volume = _float_or_none(row.get("volume"))
        amount = _float_or_none(row.get("amount"))
        open_ = _float_or_none(row.get("open"))
        high = _float_or_none(row.get("high"))
        low = _float_or_none(row.get("low"))
        close = _float_or_none(row.get("close"))
        if None in (volume, amount, open_, high, low, close):
            break
        if volume != 0 or amount != 0:
            break
        if not (open_ == high == low == close):
            break
        count += 1
    return count


