"""MiniQMT-compatible ``xtdata`` client implementation (``BigQmtXtData``)."""

import datetime as _dt
import math
import os
import threading
import time

from .._coerce import as_row_list as _as_list, parse_bool as _bool_value
from ..client_config import (
    build_quote_push_channel as _build_quote_push_channel,
    env_float as _env_float,
    quote_client_id as _quote_client_id,
)
from ..download_jobs import DONE, FAILED
from ..full_tick_cache import request_full_tick_cache, wait_full_tick_cache
from ..local_cache import LocalMarketCache
from ..logging_setup import get_logger
from .market_data import (
    DEFAULT_BAR_POLL_INTERVAL_SECONDS,
    DEFAULT_DOWNLOAD_FIELDS,
    DEFAULT_FALLBACK_TYPES,
    DEFAULT_MARKET_DATA_CHUNK,
    LARGE_CODE_LIST,
    MARKET_TOKENS,
    RESYNTH_ONGOING_PERIODS,
    RESYNTH_PERIOD_STARTS,
    _BarPoller,
    _DAILY_RESCUE_NOTICE,
    _PRE_CLOSE_NOTICE,
    _PRE_CLOSE_PERIOD_STARTS,
    _RESYNTH_NOTICE,
    _TIME_COL_NAMES,
    _attach_partial_marker,
    _bar_float,
    _digits_only,
    _divid_factors_frame,
    _ensure_kline_columns,
    _frame_bar_labels,
    _full_tick_params,
    _in_trading_session,
    _markets_of,
    _normalize_market_data_frame,
    _normalize_market_data_result,
    _notice_field_list_cost,
    _partial_marker,
    _period_end_label,
    _prime_tick_types,
    _time_compare_digits,
    _to_documented_market_data_shape,
    _warn_partial_market_data,
)
from .models import _is_hs_a_share

log = get_logger("xtquant_compat")


class BigQmtXtData:
    _clock_provider = staticmethod(_dt.datetime.now)
    _in_trading_session_provider = staticmethod(_in_trading_session)
    _bar_poller_provider = staticmethod(lambda: _BarPoller)
    _quote_client_id_provider = staticmethod(_quote_client_id)
    def __init__(self, client):
        self.client = client
        self._subscribe_seq = int(time.time() * 1000)
        self._cache_obj = None
        self._quote_session = None          # 惰性构造的 WholeQuoteClientSession
        self._quote_session_factory = None  # 测试钩子：返回类会话对象
        self._bar_pollers = {}              # seq -> _BarPoller，用于 K 线周期
        self._bar_poller_lock = threading.Lock()

    def _next_seq(self):
        self._subscribe_seq += 1
        return self._subscribe_seq

    def _local_cache(self):
        cfg = dict(getattr(self.client, "local_cache_config", {}) or {})
        if not _bool_value(cfg.get("enabled"), True):
            return None
        if self._cache_obj is None:
            self._cache_obj = LocalMarketCache(cache_dir=cfg.get("dir"), fmt=cfg.get("format", "auto"))
        return self._cache_obj

    def _call(self, method, **params):
        return self.client.call(method, params)

    def get_full_tick(self, code_list, timeout_seconds=None, types=None, market_fallback=True):
        """获取一批代码的全推 tick 数据。

        参数:
            code_list: 要查询的股票代码。
            timeout_seconds: 单次请求的 RPC 超时。None = 自动（全市场快照 30s，
                否则用客户端默认值 DEFAULT_RPC_TIMEOUT_SECONDS）。查询大量代码时
                调用方可以传更大的值（例如 1256 个 ETF 期权可能需要 150-180s）。
            market_fallback: True（默认）时，大名单直读不全或失败会扩读交易所
                再过滤（#104 的恢复设计）；False 时**不扩读**——缺票照实返回
                部分结果、原异常原样抛出，且市场重读不再把显式超时硬抬到 60s
                （#373：接受部分行情的调用方要的就是这个）。
        """
        codes = list(code_list or [])
        if not codes:
            return {}
        cache_config = dict(getattr(self.client, "full_tick_cache_config", {}) or {})
        if not types and _bool_value(cache_config.get("enabled"), False):
            vk_client = self.client._vk()
            request_full_tick_cache(
                vk_client,
                self.client.account_id,
                codes,
                demand_ttl_seconds=cache_config.get("demand_ttl_seconds", 10),
                cache_ttl_seconds=cache_config.get("cache_ttl_seconds", 10),
            )
            data = wait_full_tick_cache(
                vk_client,
                self.client.account_id,
                codes,
                max_age_seconds=cache_config.get("cache_ttl_seconds", 10),
                wait_seconds=cache_config.get("wait_seconds", 3.5),
                poll_interval_seconds=cache_config.get("poll_interval_seconds", 0.2),
            )
            if data is not None:
                return data
            upper_codes = {str(code).strip().upper() for code in codes}
            if upper_codes & {"SH", "SZ", "BJ", "HK"}:
                # 全市场快照必须留在按需缓存上。这里走实时 RPC 会在每次未命中
                # 时传约 5 万行，所以直接把超时抛出来。
                raise TimeoutError("全推 tick 的 VK 缓存超时: %s" % ",".join(str(code) for code in codes))
            # 代码清单未命中（冷启动 / 快照过期）：改走实时 RPC，使首次调用约
            # 几毫秒，而不是死等 wait_seconds。
            rpc_timeout = timeout_seconds if timeout_seconds is not None else None
            return self.client.call("get_full_tick", _full_tick_params(codes, types), timeout_seconds=rpc_timeout) or {}
        upper_codes = {str(code).strip().upper() for code in codes}
        # 调用方给的超时优先；否则自动判断是否全市场。
        if timeout_seconds is not None:
            rpc_timeout = timeout_seconds
        else:
            rpc_timeout = 30 if upper_codes & {"SH", "SZ", "BJ", "HK"} else None
        if not market_fallback:
            # #373: 不扩读。直读即终读——部分结果照实返回，异常原样抛出，
            # 显式超时就是唯一的超时。
            return self.client.call(
                "get_full_tick", _full_tick_params(codes, types),
                timeout_seconds=rpc_timeout) or {}
        # 市场重读的超时：调用方显式给了就用它的（#373，不再硬抬 60s）；
        # 没给才按市场读的成本抬到 60s。
        market_timeout = timeout_seconds if timeout_seconds is not None else max(rpc_timeout or 0, 60)
        failure = None
        try:
            data = self.client.call(
                "get_full_tick", _full_tick_params(codes, types),
                timeout_seconds=rpc_timeout) or {}
        except Exception as exc:
            data = None
            failure = exc
            if not self._can_fall_back_to_markets(codes, upper_codes):
                raise
        if self._should_fall_back(codes, upper_codes, data):
            fallback_errors = []
            recovered = self._full_tick_via_markets(
                codes, market_timeout, types, errors=fallback_errors)
            if recovered is not None:
                if data:
                    # #373: 直读已拿到的行不能被空回包顶掉——合并，直读行优先。
                    merged = dict(recovered)
                    merged.update(data)
                    return merged
                return recovered
            if failure is not None:
                # 这里的裸 `raise` 没有活跃异常——上面的 except 块已经退出——
                # 于是它产生 "RuntimeError: No active exception to reraise"，
                # 并把真正的超时埋掉（问题 #104 报告的情况）。改为重新抛出实际
                # 失败，并说明为何恢复没有起作用。
                if fallback_errors:
                    log.warning(
                        "get_full_tick：%d 个代码直接读取失败（%s），"
                        "全市场重新读取也失败（%s：%s）；现在抛出最初捕获的异常。",
                        len(codes), failure,
                        fallback_errors[-1].__class__.__name__,
                        fallback_errors[-1])
                else:
                    log.warning(
                        "get_full_tick：%d 个代码直接读取失败（%s），"
                        "且无法通过全市场读取恢复。",
                        len(codes), failure)
                raise failure
        return data or {}

    def _can_fall_back_to_markets(self, codes, upper_codes):
        """只有显式的带后缀代码列表才能这样恢复。"""
        if upper_codes & MARKET_TOKENS:
            return False          # 本来就是全市场请求
        if len(codes) <= LARGE_CODE_LIST:
            return False          # 小名单：这里的失败就是真失败
        return bool(_markets_of(codes))

    def _should_fall_back(self, codes, upper_codes, data):
        if data is None:
            return True           # 请求抛异常了
        if not self._can_fall_back_to_markets(codes, upper_codes):
            return False
        # 简言之：服务端丢了代码，或被截断。缺的任何东西都值得读一次全市场，
        # 而不是静默返回比要求更少的内容（问题 #104）。
        return len(data) < len(set(str(c) for c in codes))

    def _full_tick_via_markets(self, codes, market_timeout, types=None, errors=None):
        """读取这些代码所在的交易所，再过滤到它们。

        长显式名单就是一次 RPC、一个超时，要么全中要么全丢；而市场标记是单个
        廉价的参数，无法被截断。

        先收窄，只有不够时才用 "all"。交易所挂牌以债券为主——"SH" 有 26744
        个标的，其中 2315 只是股票——所以全读要 7.4s，只读股票 1.08s。要恢复
        的代码是股票时，没理由付这个成本（问题 #104）。

        ``market_timeout`` 由调用方解析好：显式超时原样用（#373），缺省时才
        按市场读的成本抬到 60s。
        """
        markets = _markets_of(codes)
        if not markets:
            return None
        wanted = set(str(code) for code in codes)

        attempts = [list(types) if types else list(DEFAULT_FALLBACK_TYPES)]
        if not any(str(k).lower() == "all" for k in attempts[0]):
            attempts.append(["all"])

        merged = {}
        for attempt in attempts:
            merged = {}
            try:
                for market in sorted(markets):
                    snapshot = self.client.call(
                        "get_full_tick", _full_tick_params([market], attempt),
                        timeout_seconds=market_timeout) or {}
                    for key, value in snapshot.items():
                        if str(key) in wanted:
                            merged[key] = value
            except Exception as exc:
                # 在这里吞掉原因，会让调用方无从报告；把它带回去，让抛出时
                # 能点名（问题 #104）。
                if errors is not None:
                    errors.append(exc)
                return None
            if len(merged) >= len(wanted):
                break          # 全部拿到；无需扩读

        log.warning(
            "get_full_tick：%d 个代码未直接返回；已按 %s 重新读取，"
            "使用 %s 并筛选到 %d 条。与这么长的代码列表相比，"
            "使用带 types= 的市场 token 开销更低。",
            len(wanted), "/".join(sorted(markets)), "/".join(attempts[-1]
                                                             if len(merged) < len(wanted)
                                                             else attempts[0]),
            len(merged))
        return merged

    def get_deployment_info(self):
        """QMT 侧桥接层从哪儿运行，以及是哪个构建版本。

        返回 version / package_dir / qmt_python_dir / strategy_dir /
        python_version。用它先确认部署真的落地，再去追一个其实从未存在过的
        修复——QMT 在策略重跑之间保留模块，忘了拷贝和没重新加载看起来一样。
        """
        return self.client.call("get_deployment_info", {}) or {}

    def get_instrument_detail(self, stock_code):
        return self.client.call("get_instrument_detail", {"code": stock_code}) or {}

    def get_instrumentdetail(self, stock_code):
        return self.get_instrument_detail(stock_code)

    def get_instrument_type(self, stock_code, variety_list=None):
        return self._call("get_instrument_type", code=stock_code, variety_list=variety_list)

    def get_stock_type(self, stock_code, variety_list=None):
        """xtdata.get_stock_type 的同名封装 —— 大 QMT 上答不了，直接报错。

        服务端走的是 ContextInfo.get_stock_type(stock)。这个 stub 在大 QMT 上
        存在（缺失会抛 NotImplementedError），但**对任何代码都返回 0**：实测
        股票 600000.SH、ETF 589820.SH、沪市债券 186511.SH、期权
        10011096.SHO 全部是 0，换代码格式（600000 / SH600000 /
        600000.SSE）也一样。

        返回一个恒为 0 的"类型"比报 AttributeError 更糟：报错看得见，一个
        错的分类看不见。所以这里显式拒绝，并指向真正能用的那个：
        get_instrument_type()，实测能区分 stock / fund / etf / bond / index。
        """
        raise NotImplementedError(
            "get_stock_type 在大 QMT 上不可用：服务端的 "
            "ContextInfo.get_stock_type 桩对每个代码都返回 0 "
            "（已对股票、ETF、债券和期权，以及每种代码格式做过实盘验证）。"
            "请改用 get_instrument_type(stock_code) —— 它返回 "
            "{'stock': ..., 'fund': ..., 'etf': ..., 'bond': ..., 'index': ...}。"
        )

    def subscribe_l2thousand(self, stock_code, gear_num=None, callback=None):
        """千档盘口订阅。

        callback 在 RPC 模型下没有回调通道，服务端会忽略它 —— 想要推送请用
        subscribe_whole_quote。这里保留形参只为和 xtdata 签名一致。
        """
        return self._call(
            "subscribe_l2thousand",
            stock_code=stock_code,
            gear_num=0 if gear_num is None else gear_num,
        )

    def get_stock_list_in_sector(self, sector_name, real_timetag=-1):
        name = str(sector_name or "")
        try:
            return self._call("get_stock_list_in_sector", sector_name=sector_name, real_timetag=real_timetag) or []
        except Exception:
            pass
        if name in ("沪深A股", "沪深A股".encode("utf-8", errors="ignore").decode("utf-8", errors="ignore")):
            ticks = self.get_full_tick(["SH", "SZ"])
            return sorted(code for code in ticks.keys() if _is_hs_a_share(code))
        raise NotImplementedError("大 QMT 兼容层不支持 sector: %s" % sector_name)

    def get_market_data(
        self,
        field_list=None,
        stock_list=None,
        period="1d",
        start_time="",
        end_time="",
        count=-1,
        dividend_type="none",
        fill_data=True,
    ):
        params = dict(
            field_list=list(field_list or []),
            stock_list=list(stock_list or []),
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
            fill_data=fill_data,
        )
        data = self._call("get_market_data", **params)
        # 自愈复权读取（全零 K 线 -> 服务端原始下载后重试）。
        data = self._heal_adjusted("get_market_data", params, data)
        # 文档化的 MiniQMT 形状是 dict[field] -> 以股票为索引、时间为列的
        # DataFrame；大 QMT 发的是长表。要在自愈之后转换，使自愈看到它熟悉的
        # 形状。
        return _to_documented_market_data_shape(data, field_list, stock_list, period)

    def _get_market_data_ex_batch(self, params, timeout_seconds=None, use_formula=True,
                                  heal=True):
        """一次 RPC 取回的 K 线，已修复并规范化。不做缓存。"""
        if use_formula:
            data = self.client.call("get_market_data_ex", params, timeout_seconds=timeout_seconds)
        else:
            # 只在绕路时显式传参——保持既有调用方/桩签名不变。
            data = self.client.call("get_market_data_ex", params, timeout_seconds=timeout_seconds,
                                    use_formula=False)
        # 自愈复权读取（全零 K 线 -> 服务端原始下载后重试）。
        if heal:
            data = self._heal_adjusted("get_market_data_ex", params, data,
                                       timeout_seconds=timeout_seconds)
        # 把大 QMT 以 stime 为索引的 frame 规范成 MiniQMT 形状（以 time 为索引）。
        if isinstance(data, dict):
            # 先取出降级答案标记：规范化会拷贝、切片并删列，而 pandas 只在
            # 尽力而为的程度上传递 ``attrs``——某个标记在这个 pandas 版本上活
            # 下来、下个版本就没了，比没有更糟（#237）。
            markers = {code: _partial_marker(frame)
                       for code, frame in data.items()}
            data = _normalize_market_data_result(
                data, field_list=params.get("field_list"), period=params.get("period"))
            if isinstance(data, dict) and any(markers.values()):
                for code, marker in markers.items():
                    if marker is not None and code in data:
                        _attach_partial_marker(data[code], marker)
                _warn_partial_market_data(
                    [marker for marker in markers.values() if marker])
        return data

    @staticmethod
    def _pre_close_missing(frame):
        """当 frame 有 preClose 列却没有任何可用值时返回 True。

        “列在，但什么也没说”正是 #166 的症状。没有该列的 frame 本来就没要它；
        只有一个真实值的 frame 来自会作答的终端——两者都不需要补。
        """
        try:
            column = list(frame["preClose"])
        except Exception:
            return False
        for value in column:
            number = _bar_float(value)
            if number is not None and number != 0.0:
                return False
        return True

    def _backfill_pre_close(self, data, period, dividend_type,
                            timeout_seconds=None, use_formula=True, subscribe=None):
        """用日线补全零的 preClose（#166）。

        大 QMT 对每根 ``1w`` K 线都答 preClose = 0.0。正确值（也是 MiniQMT
        给出的值）是该周期第一个交易日的日线 preClose——在除权除息日它就是
        调整后的参考价，因此不能和上一根 K 线的收盘价互换，即使大多数周两者
        相同。

        代价是多一次日线请求，而且只在 frame 真的空手而归时才发：会答 preClose
        的终端不用付，从没要过这列的调用方也不用付（#104）。
        """
        period_start = _PRE_CLOSE_PERIOD_STARTS.get(str(period or ""))
        if period_start is None or not isinstance(data, dict):
            return data

        targets = {}
        for code, frame in data.items():
            if not self._pre_close_missing(frame):
                continue
            spans = [(label, period_start(label)) for label in _frame_bar_labels(frame)]
            spans = [(label, start) for label, start in spans if start]
            if spans:
                targets[code] = spans
        if not targets:
            return data

        starts = [start for spans in targets.values() for _, start in spans]
        ends = [label for spans in targets.values() for label, _ in spans]
        try:
            daily = self.get_market_data_ex(
                field_list=["preClose", "stime"], stock_list=sorted(targets),
                period="1d", start_time=min(starts), end_time=max(ends),
                count=-1, dividend_type=dividend_type,
                # 补出来的行没有真实 preClose，若被返回会被当成某周期的
                # “第一个交易日”（#167）。
                fill_data=False, timeout_seconds=timeout_seconds,
                use_formula=use_formula, backfill_pre_close=False, subscribe=subscribe,
            )
        except Exception as exc:
            # 退回到终端的答案。K 线本身是好的；为这次补值把整次读取搞挂
            # 才是更糟的 bug。
            log.warning("period=%s 的 preClose 回填已跳过：%s", period, exc)
            return data

        for code, spans in targets.items():
            rows = self._daily_pre_close_rows(daily.get(code) if isinstance(daily, dict) else None)
            if not rows:
                continue
            frame = data[code]
            try:
                existing = list(frame["preClose"])
            except Exception:
                continue
            filled = list(existing)
            hits = 0
            for position, (label, start) in enumerate(spans):
                if position >= len(filled):
                    break
                for day, pre_close in rows:      # 升序 -> 首个命中即为所需
                    if start <= day <= label:
                        filled[position] = pre_close
                        hits += 1
                        break
            if not hits:
                continue
            try:
                frame["preClose"] = filled
            except Exception:
                continue
            self._notice_pre_close_backfill(period)
        return data

    @staticmethod
    def _daily_pre_close_rows(frame):
        """升序的 [(YYYYMMDD, preClose)]，跳过没有数字的单元格。"""
        labels = _frame_bar_labels(frame) if frame is not None else []
        if not labels:
            return []
        try:
            values = list(frame["preClose"])
        except Exception:
            return []
        rows = []
        for label, value in zip(labels, values):
            number = _bar_float(value)
            if number is not None:
                rows.append((label, number))
        rows.sort()
        return rows

    def _resynth_ongoing_multiday_bars(self, data, period, start_time,
                                       end_time, dividend_type,
                                       timeout_seconds=None, use_formula=True, subscribe=None):
        """用该周期的日线重建进行中的多日 K 线（#226）。

        大 QMT 用 **请求窗口** 内的 K 线合成进行中的 1w/1mon/1q/1hy/1y K 线，
        所以只覆盖今天的窗口会用今天的成交量回答周线，本周前几天的量丢了。
        MiniQMT 的 get_local_data 用 **全部本地基础数据** 合成，start/end 只
        过滤返回的行——本重建就是让桥接层与之一致的东西。

        在 #226 原有窗口判据之上，还有两个由结果驱动的触发条件（都来自 #307，
        在终端 2.0.8.300 上实盘测得）：

        * reconcile —— 最后一根 K 线就是进行中的周期：无论窗口是什么形状，都用
          该周期的日线合计核对它的成交量。零成交量形态在集合竞价撮合之后
          09:26 就测到（救援合成的那根 K 线不带周期累计量），部分天数形态是
          #226 原本的截断；覆盖整个周期的窗口 **不再** 豁免，因为覆盖到的答案
          也被测出是错的。已经对得上的 K 线原样通过，所以在健康终端上唯一成本
          就是多读一次日线。
        * append —— 最后一根 K 线是已定稿的历史，但请求窗口覆盖当前周期
          （start <= 它的起点）且该周期已有日线：把 **缺失的** 进行中 K 线用
          日线合成后追加。盘中实测：盘内答案干脆丢掉了当前周期的 K 线。

        保留的守卫：仅限多日周期、明确的 start_time、时钟在日盘时段内
        （09:15..15:05）、收盘后 K 线已定稿时不做。

        降级方式与 preClose 回填相同（#166）：日线读取失败或为空时保留终端的
        答案并告警一次；不抛异常。
        """
        if str(period or "") not in RESYNTH_ONGOING_PERIODS or not isinstance(data, dict):
            return data
        start_text = str(start_time or "")
        if not start_text:
            return data          # 按根数读取从未出现截断
        now = self._clock_provider()
        if not self._in_trading_session_provider(now):
            return data
        today = now.strftime("%Y%m%d")
        start_day = _digits_only(start_text)[:8]
        end_day = _digits_only(str(end_time or ""))[:8]
        current_start = RESYNTH_PERIOD_STARTS[period](today)
        if current_start is None:
            return data
        # 只有当窗口两端都跨过进行中周期时才说它“覆盖”了该周期：读纯历史
        # （终点落在过去某周期内）从没要求进行中的 K 线，在那里追加等于造数据。
        covers_current = start_day <= current_start and (
            not end_day or end_day >= current_start)

        reconcile, append = {}, {}
        for code, frame in data.items():
            labels = _frame_bar_labels(frame)
            if not labels:
                # 一行都没有：窗口覆盖该周期时追加。
                if covers_current:
                    append[code] = current_start
                continue
            label = labels[-1]
            period_start = RESYNTH_PERIOD_STARTS[period](label)
            period_end = _period_end_label(period, label)
            if period_start is None or period_end is None:
                continue
            if period_start <= today <= period_end:
                # 就是进行中的那根 K 线：无论窗口形状如何，都按日线合计核对
                # （#307）。
                reconcile[code] = period_start
                continue
            if today > period_end and covers_current:
                # 已定稿的历史，而进行中的 K 线本该也在：用该周期的日线追加
                # 一笔（#307 的缺失形态）。
                append[code] = current_start
        if not reconcile and not append:
            return data

        wanted = sorted(set(reconcile) | set(append))
        first = min(reconcile.values()) if reconcile else current_start
        try:
            daily = self.get_market_data_ex(
                field_list=["open", "high", "low", "close", "volume", "amount"],
                stock_list=wanted, period="1d",
                start_time=first, end_time=today, count=-1,
                dividend_type=dividend_type, fill_data=False,
                timeout_seconds=timeout_seconds, use_formula=use_formula,
                backfill_pre_close=False, resynth_ongoing_multiday=False, subscribe=subscribe,
            )
        except Exception as exc:
            # 终端的答案已足够可服务；为这次重建把整次读取搞挂才是更糟的 bug。
            log.warning("正在形成的 %s K 线重建已跳过：%s", period, exc)
            return data

        rebuilt = appended = 0
        for code, period_start in reconcile.items():
            frame = data.get(code)
            daily_frame = daily.get(code) if isinstance(daily, dict) else None
            summary = self._sum_daily_bars(daily_frame, period_start, today)
            if summary is None:
                continue
            if not self._last_bar_disagrees(frame, summary):
                continue          # 已等于日线合计：不动它
            if self._write_last_bar(frame, summary):
                rebuilt += 1
        for code, period_start in append.items():
            frame = data.get(code)
            daily_frame = daily.get(code) if isinstance(daily, dict) else None
            summary = self._sum_daily_bars(daily_frame, period_start, today)
            if summary is None:
                continue          # 该周期还没有日线：无可补充
            label = _period_end_label(period, period_start)
            if label is None:
                continue
            if self._append_ongoing_bar(frame, label, summary):
                appended += 1
        if rebuilt or appended:
            self._notice_resynth_ongoing(period, rebuilt + appended, appended)
        return data

    def _rescue_ongoing_daily_bar(self, data, period, end_time, dividend_type,
                                  timeout_seconds=None):
        """读取止于上一交易日时，补上今天正在形成的 1d K 线
        （#226/#307 系列中的 1d 情形）。

        实盘日线读取在盘中是带今天的部分 K 线的（2.1.33 盘中实测），但有两条
        读取路径会丢掉它：今天开盘前写入的客户端缓存 frame——从
        download_history_data2 到这次读取之间没有任何东西刷新缓存——以及某些
        终端上增量下载后立刻读本地库。守卫与多日重合成相同（工作日且时钟在
        09:15..15:05、请求窗口仍覆盖今天），降级也相同：实时读取失败或为空时
        保留原答案并告警一次。追加的行只存在于返回的 frame 中，绝不写回缓存。
        """
        if str(period or "") != "1d" or not isinstance(data, dict) or not data:
            return data
        now = self._clock_provider()
        if not self._in_trading_session_provider(now):
            return data
        today = now.strftime("%Y%m%d")
        end_day = _digits_only(str(end_time or ""))[:8]
        if end_day and end_day < today:
            return data          # 纯历史窗口从没要求今天
        wanted = []
        for code, frame in data.items():
            labels = _frame_bar_labels(frame) if frame is not None else None
            if not labels or str(labels[-1]) < today:
                wanted.append(code)
        if not wanted:
            return data
        try:
            live = self.get_market_data_ex(
                field_list=["open", "high", "low", "close", "volume", "amount"],
                stock_list=wanted, period="1d",
                start_time=today, end_time=today, count=-1,
                dividend_type=dividend_type, fill_data=False,
                timeout_seconds=timeout_seconds, use_formula=False,
                backfill_pre_close=False, resynth_ongoing_multiday=False,
            )
        except Exception as exc:
            # 本地答案已足够可服务；为追加这一根把整次读取搞挂才是更糟的 bug。
            log.warning("正在形成的 1d K 线补救已跳过：%s", exc)
            return data
        appended = 0
        for code in wanted:
            live_frame = live.get(code) if isinstance(live, dict) else None
            summary = self._sum_daily_bars(live_frame, today, today)
            if summary is None:
                continue          # 还没有实时 K 线（盘前）：无可补充
            if self._append_ongoing_bar(data[code], today, summary):
                appended += 1
        if appended:
            self._notice_1d_rescue(appended)
        return data

    @staticmethod
    def _notice_1d_rescue(appended):
        """说明一次：今天正在形成的日线是在这里追加的。"""
        if _DAILY_RESCUE_NOTICE["shown"]:
            return
        _DAILY_RESCUE_NOTICE["shown"] = True
        try:
            log.info(
                "本地结果缺少 %d 根正在形成的 1d K 线，已从实时日线读取中追加"
                "（#226/#307 同类问题中的 1d 场景）：在开盘前缓存的客户端数据，"
                "或增量下载后立即读取的本地存储，可能只到上一交易日。"
                "如需返回原始结果，请传入 resynth_ongoing_multiday=False。",
                appended)
        except Exception:
            pass

    @staticmethod
    def _last_bar_disagrees(frame, summary):
        """最后一根 K 线的成交量与日线合计不同时返回 True。

        成交量是核对键（#307）：目前测到的每种坏形态——09:26 的零成交量救援
        K 线、#226 的窗口截断、部分天数合成——都体现在这里。没有要求 volume
        列的 frame 无法证明正确；报告不一致可让重建继续作为这些情况的兜底。
        """
        try:
            values = list(frame["volume"])
        except Exception:
            return True          # 没有 volume 列：无法证明一致
        if not values:
            return True
        wanted = summary.get("volume")
        if wanted is None:
            return False         # 没有可核对的对象
        current = _bar_float(values[-1])
        if current is None:
            return True
        return abs(current - wanted) > max(1.0, abs(wanted) * 1e-6)

    @staticmethod
    def _append_ongoing_bar(frame, label, summary):
        """追加缺失的进行中 K 线，只写 frame 已有的列。"""
        row = {name: value for name, value in summary.items()
               if value is not None and name in list(frame.columns)}
        if not row:
            return False
        try:
            frame.loc[label] = row
            return True
        except Exception:
            return False

    @staticmethod
    def _sum_daily_bars(frame, period_start, today):
        """由一个进行中周期的日线算出 open/high/low/close/volume/amount，
        无可合计时返回 None。"""
        labels = _frame_bar_labels(frame) if frame is not None else None
        if not labels:
            return None
        try:
            columns = {name: list(frame[name]) for name in
                       ("open", "high", "low", "close", "volume", "amount")}
        except Exception:
            return None
        rows = []
        for index, label in enumerate(labels):
            day = _digits_only(label)[:8]
            if not day or day < period_start or day > today:
                continue
            rows.append({name: _bar_float(columns[name][index])
                         for name in columns})
        rows = [row for row in rows if row["close"] is not None]
        if not rows:
            return None
        out = {
            "open": next((row["open"] for row in rows if row["open"] is not None), None),
            "high": max((row["high"] for row in rows if row["high"] is not None), default=None),
            "low": min((row["low"] for row in rows if row["low"] is not None), default=None),
            "close": next((row["close"] for row in reversed(rows) if row["close"] is not None), None),
        }
        for name in ("volume", "amount"):
            values = [row[name] for row in rows if row[name] is not None]
            out[name] = sum(values) if values else None
        return out

    @staticmethod
    def _write_last_bar(frame, summary):
        """把重建出的值写入最后一根 K 线，只写调用方真正要过的列。
        有写入时返回 True。"""
        wrote = False
        for name, value in summary.items():
            if value is None:
                continue
            try:
                values = list(frame[name])
            except Exception:
                continue          # 该列从未被要求
            if not values:
                continue
            values[-1] = value
            try:
                frame[name] = values
                wrote = True
            except Exception:
                continue
        return wrote

    @staticmethod
    def _notice_resynth_ongoing(period, count, appended=0):
        """说明一次：进行中的 K 线是在这里重建的，不是 QMT 给的。"""
        if _RESYNTH_NOTICE["shown"]:
            return
        _RESYNTH_NOTICE["shown"] = True
        try:
            log.info(
                "%d 根正在形成的 %s K 线已用该周期的日线核对，"
                "并追加了 %d 根缺失 K 线（问题 #226、#307）："
                "大 QMT 会按请求窗口合成本周期数据，或在盘中丢弃这些 K 线；"
                "miniQMT 则返回该周期的累计数据。"
                "如需返回原始结果，请传入 resynth_ongoing_multiday=False。",
                count - appended, period, appended)
        except Exception:
            pass

    @staticmethod
    def _notice_pre_close_backfill(period):
        """说明一次：这些 preClose 是推导出来的，不是终端给的。"""
        if _PRE_CLOSE_NOTICE["shown"]:
            return
        _PRE_CLOSE_NOTICE["shown"] = True
        try:
            log.info(
                "period=%s 的每根 K 线 preClose 都为 0.0，"
                "因此已按各周期首个交易日的日线 preClose 回填（问题 #166）。"
                "该值与 MiniQMT 的结果一致，除息日也是如此；"
                "但这里是本地计算值，并非终端返回。"
                "如需原始 K 线，请传入 backfill_pre_close=False。",
                period)
        except Exception:
            pass

    def get_market_data_ex(
        self,
        field_list=None,
        stock_list=None,
        period="1d",
        start_time="",
        end_time="",
        count=-1,
        dividend_type="none",
        fill_data=True,
        chunk_size=None,
        timeout_seconds=None,
        use_formula=True,
        backfill_pre_close=True,
        resynth_ongoing_multiday=True,
        heal=True,
        subscribe=None,
    ):
        """通过 RPC 拉 K 线，每批 ``chunk_size`` 个代码。

        ``heal=False`` 跳过自愈——自愈会在原始库未就绪时改用服务端原始下载
        作答。唯一必须关掉它的是 ``download_history_data2`` 的就绪轮询
        （#275）：它在等自己刚提交的下载，而在这里自愈会每 1.5s 一轮重新提交
        同一次下载，把它等待的落地时间一再推后，直到 60s 预算耗尽。

        ``subscribe`` 是 QMT 原生签名的最后一个参数：True（大 QMT 默认）会把
        查过的标的塞进常驻内存订阅池，批量拉分钟线时终端内存单调上涨直到崩溃
        （#361）；False 只读本地已下载数据。缺省 None = 不传、维持原生默认。
        批量历史回补请显式传 ``subscribe=False``。

        缓存贯通：取到的内容都会写入本地缓存（按 dividend_type 分键），因此它
        始终是最新的——这对前复权数据很重要，它的历史会随每次分红重新缩放。

        分批存在的原因是：一个携带全部代码的请求共用一个 RPC 超时（默认 6s），
        于是宽的 stock_list 会超时并丢掉整次拉取，而不是降级（问题 #47）。拆批
        让每个请求小到能回答，仍然失败的批次只损失它自己的代码——其余照常返回。

        ``chunk_size=0`` 恢复旧的单请求行为。

        空的 ``field_list`` 表示“全部字段”，而那只有 RPC 路径能回答：
        FormulaServer 有六个 K 线列加 time，没有那四个日线列
        （settelementPrice、openInterest、preClose、suspendFlag）。点名你真正
        想要的字段，才是打开直连路径的钥匙——实测 0.015s 对 5.8s（问题 #104）。

        向它索要它没有的字段，现在会在路由器处被拒绝并改由 RPC 提供。以前它会
        用一列 NaN 作答，于是点名全部 11 列看起来是免费提速，实际悄悄少给了
        四列（见 formula_server.SERVED_FIELDS）。
        """
        _notice_field_list_cost(field_list)
        codes = list(stock_list or [])
        base = dict(
            field_list=list(field_list or []),
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
            fill_data=fill_data,
        )
        if subscribe is not None:
            # 只在调用方给了才传（#361）：不给 = 大 QMT 原生默认 True，行为不变。
            base["subscribe"] = bool(subscribe)
        step = DEFAULT_MARKET_DATA_CHUNK if chunk_size is None else int(chunk_size)

        if step <= 0 or len(codes) <= step:
            data = self._get_market_data_ex_batch(
                dict(base, stock_list=codes), timeout_seconds=timeout_seconds,
                use_formula=use_formula, heal=heal,
            )
        else:
            data = {}
            failures = []
            for index in range(0, len(codes), step):
                batch = codes[index:index + step]
                try:
                    part = self._get_market_data_ex_batch(
                        dict(base, stock_list=batch), timeout_seconds=timeout_seconds,
                        use_formula=use_formula, heal=heal,
                    )
                except Exception as exc:
                    # 丢掉一批不能连带丢掉其它批：在请求了 500 个代码时，
                    # 部分结果胜过异常。
                    failures.append((batch, exc))
                    continue
                if isinstance(part, dict):
                    data.update(part)
            if failures and not data:
                # 什么都没有回来——抛出第一个原因，而不是静默返回空 dict。
                raise failures[0][1]
            for batch, exc in failures:
                print("[bigqmt_client] get_market_data_ex 批量读取失败"
                      "（codes=%d，first=%s）：%s"
                      % (len(batch), batch[0] if batch else "", exc))

        if backfill_pre_close:
            # 在写缓存之前，这样缓存保留的是修正后的 K 线，而不是全零那份
            # （#166）。
            data = self._backfill_pre_close(
                data, period=period, dividend_type=dividend_type,
                timeout_seconds=timeout_seconds, use_formula=use_formula, subscribe=subscribe,
            )

        if resynth_ongoing_multiday:
            # 与回填同一规则：缓存保留重建后的 K 线，而不是被窗口截断的那根
            # （#226）。
            data = self._resynth_ongoing_multiday_bars(
                data, period=period, start_time=start_time, end_time=end_time,
                dividend_type=dividend_type, timeout_seconds=timeout_seconds,
                use_formula=use_formula, subscribe=subscribe,
            )

        cache = self._local_cache()
        if cache is not None and isinstance(data, dict):
            for code, df in data.items():
                try:
                    cache.write(code, period, df, dividend_type=dividend_type)
                except Exception as exc:
                    log.warning("本地缓存写入失败 code=%s period=%s：%s",
                                code, period, exc)
        return data

    def get_local_data(
        self,
        field_list=None,
        stock_list=None,
        period="1d",
        start_time="",
        end_time="",
        count=-1,
        dividend_type="none",
        fill_data=True,
        data_dir=None,
        resynth_ongoing_multiday=True,
    ):
        """从 **客户端** 本地缓存读取 K 线——不发 RPC 给大 QMT。

        返回 dict {code: DataFrame}。缓存未命中的代码会被省略，除非开启了
        local_cache_fallback_rpc（那时会通过 RPC 取回并缓存）。

        无缓存的 RPC 分支从终端本地文件作答，并做与 get_market_data_ex 相同的
        进行中多日核对（#226/#307）：关掉缓存后，这就是调用方读取可信本地数据
        所用的那个调用，而终端合成的周期答案在那里同样会丢掉或清零进行中的
        K 线。
        """
        codes = [str(c) for c in (stock_list or []) if str(c or "").strip()]
        cache = self._local_cache()
        if cache is None:
            # 缓存已关 -> 行为等同普通 RPC 本地数据读取。
            data = self._call(
                "get_local_data",
                field_list=_as_list(field_list),
                stock_list=codes,
                period=period,
                start_time=start_time,
                end_time=end_time,
                count=count,
                dividend_type=dividend_type,
                fill_data=fill_data,
                data_dir=data_dir,
            )
            if (resynth_ongoing_multiday
                    and str(period or "") in RESYNTH_ONGOING_PERIODS):
                # 原始本地读取对单代码返回裸 frame，对多代码返回 {code: frame}
                # 的 dict（#307 就是通过 dict 形状报告的）；把单代码 frame 包装
                # 起来，使两者走同一套核对，然后再拆包。
                single = None
                payload = data
                if not isinstance(data, dict) and codes:
                    single = codes[0]
                    payload = {single: data}
                if isinstance(payload, dict) and payload:
                    payload = self._resynth_ongoing_multiday_bars(
                        payload, period=period, start_time=start_time,
                        end_time=end_time, dividend_type=dividend_type,
                    )
                data = payload.get(single) if single is not None else payload
            if resynth_ongoing_multiday and str(period or "") == "1d":
                # 上面那段在 1d 上的孪生：本地答案丢掉的正在形成的日线，从
                # 实时读取补上。单代码 frame 同样走一遍包装/拆包。
                single = None
                payload = data
                if not isinstance(data, dict) and codes:
                    single = codes[0]
                    payload = {single: data}
                payload = self._rescue_ongoing_daily_bar(
                    payload, period=period, end_time=end_time,
                    dividend_type=dividend_type)
                data = payload.get(single) if single is not None else payload
            if isinstance(data, dict):
                return {code: _ensure_kline_columns(frame, field_list=field_list, period=period)
                        for code, frame in data.items()}
            return _ensure_kline_columns(data, field_list=field_list, period=period)
        fields = list(field_list or [])
        result = {}
        missing = []
        for code in codes:
            df = cache.read(code, period, start_time, end_time, count, dividend_type=dividend_type)
            if df is not None and getattr(df, "shape", (0,))[0] > 0:
                result[code] = self._select_fields(
                    _normalize_market_data_frame(df, field_list=fields),
                    fields,
                )
            else:
                missing.append(code)
        if missing and _bool_value(self.client.local_cache_config.get("fallback_rpc"), False):
            fetched = self._pull_and_cache(missing, period, start_time, end_time, count, dividend_type)
            for code in missing:
                df = fetched.get(code)
                if df is not None and getattr(df, "shape", (0,))[0] > 0:
                    result[code] = self._select_fields(
                        _ensure_kline_columns(
                            _normalize_market_data_frame(df, field_list=fields),
                            field_list=fields, period=period),
                        fields,
                    )
        if result and resynth_ongoing_multiday and str(period or "") == "1d":
            # 缓存分支才是过期 frame 咬人的地方：今天开盘前写入的文件会用最后
            # 一根停在上一个交易日的 K 线服务一整天，而下载从不刷新它。
            result = self._rescue_ongoing_daily_bar(
                result, period=period, end_time=end_time,
                dividend_type=dividend_type)
        return result

    @staticmethod
    def _select_fields(df, fields):
        if not fields:
            return df
        try:
            keep = [c for c in df.columns if c in fields or (c in _TIME_COL_NAMES and c != "stime")]
            return df[keep] if keep else df
        except Exception:
            return df

    @staticmethod
    def _is_all_zero_any(data):
        """识别复权 K 线全为零的症状（服务端缺原始数据）。

        大 QMT 由原始 K 线 + 分红因子计算前/后复权 K 线；服务端缺这些数据时
        价格列会全为 0.0（只有最后一根可能带实时价）。递归处理 DataFrame、
        {code: DataFrame} 和 {field: {code: [..]}} 三种形状。
        """
        try:
            if data is None:
                return False
            cols = getattr(data, "columns", None)
            if cols is not None:  # pandas 的 DataFrame
                if "close" not in list(cols):
                    return False
                closes = data["close"]
                if len(closes) == 0:
                    return False
                head = closes.iloc[:-1] if len(closes) > 1 else closes
                return bool((head == 0).all())
            if isinstance(data, dict):
                return any(BigQmtXtData._is_all_zero_any(v) for v in data.values())
            if isinstance(data, (list, tuple)) and data and all(
                isinstance(x, (int, float)) for x in data
            ):
                head = data[:-1] if len(data) > 1 else data
                return bool(head) and all(x == 0 for x in head)
            return False
        except Exception:
            return False

    @staticmethod
    def _is_placeholder_frame(frame):
        """单个代码的 frame 是无成交占位：每根 K 线 ``volume == 0`` 且
        ``suspendFlag == 1``。

        对没有本地 K 线的窗口，大 QMT 会用占位 K 线作答而不是空表，填充内容
        还因构建而异。国金终端填 0（即 ``_is_all_zero_any`` 抓到的全零形状）。
        0.3.40 上的一个华泰终端则把前收填进 open/high/low/close（#339，
        @wolfeee：20260918 起 002594.SZ 的 1m 答了 150 根日期为 20260919——
        一个周六——的 K 线，全为 84.3，volume 0，suspendFlag 1）。非零价格会
        绕过全零检测器，于是自愈从未触发，调用方拿到一整天的横盘假 K 线而
        没有任何提示。两列都是必需的：没有 ``suspendFlag`` 的 frame
        （FormulaServer 的六列路径）永远不会命中，而任何一处非零成交量都说明
        有真实成交。
        """
        cols = getattr(frame, "columns", None)
        if cols is None:
            return False
        cols = list(cols)
        if "volume" not in cols or "suspendFlag" not in cols:
            return False
        if len(frame) == 0:
            return False
        try:
            return bool((frame["volume"] == 0).all() and (frame["suspendFlag"] == 1).all())
        except Exception:
            return False

    @staticmethod
    def _is_placeholder_all(data):
        """返回的每个 frame 都是占位（见 ``_is_placeholder_frame``）。

        有意用 ``all`` 而不是 ``any``：真正停牌的股票确实会诚实地答出同样形状，
        而组合读取中出现这样一只，绝不能把整次读取变成每次调用的自愈
        （下载 + 睡眠 + 重读）。所有代码同时走平才是原始库未填充的信号，与非
        复权分支上的多数守卫同理。
        """
        try:
            cols = getattr(data, "columns", None)
            if cols is not None:
                return BigQmtXtData._is_placeholder_frame(data)
            if isinstance(data, dict) and data:
                frames = [v for v in data.values() if getattr(v, "columns", None) is not None]
                if not frames:
                    return False
                return all(BigQmtXtData._is_placeholder_frame(v) for v in frames)
            return False
        except Exception:
            return False

    def _ensure_server_raw(self, codes, period, start_time, end_time):
        """触发服务端原始下载，使复权 K 线可以算出。"""
        try:
            self.client.call(
                "download_history_data2",
                {
                    "stock_list": list(codes),
                    "period": period,
                    "start_time": start_time,
                    "end_time": end_time,
                },
                timeout_seconds=60.0,
            )
        except Exception:
            pass

    @staticmethod
    def _served_codes(data):
        """服务端实际返回的代码，覆盖两种返回形状：
        get_market_data_ex 以代码为键（{code: DataFrame}），get_market_data
        以字段为键（{field: {code: [..]}}）——在错误的层级上读键会让每个代码
        都显得缺失。

        只有携带至少一行（#387）的代码才算数：服务端会为每个被请求、但原生
        读取没有返回的代码填入空信封，而把空信封算作已返回，会让缺失多数自愈
        守计算出 missing=0 从而完全跳过原始下载——17 个原生失败的分钟代码中
        有 14 个以空 frame 返回，自愈从未触发。占位 frame 仍算作已返回：它们
        有行（volume 0 / suspendFlag 1），所以上面的 #339 占位分支仍然管它们。"""
        if not isinstance(data, dict):
            return set()

        def _rows(payload):
            try:
                return len(payload) if payload is not None else 0
            except TypeError:
                return 0

        if any(isinstance(value, dict) for value in data.values()):
            return {code for value in data.values() if isinstance(value, dict)
                    for code, rows in value.items() if _rows(rows) > 0}
        return {code for code, frame in data.items() if _rows(frame) > 0}

    def _heal_adjusted(self, method, params, data, wait_seconds=2.0, timeout_seconds=None):
        """对来自未就绪原始库的读取做自愈：若复权拉取全为零，或非复权拉取缺了
        大部分请求的代码，或每个代码都返回无成交占位 frame（#339），则触发
        服务端原始下载，等待异步落地，重试一次。"""
        dividend_type = str(params.get("dividend_type") or "none").lower()
        codes = list(params.get("stock_list") or params.get("stock_code") or [])
        if not codes:
            return data
        if self._is_placeholder_all(data):
            # 两个分支都适用：占位填充是原始库的答案，不是复权产物，所以非复权
            # 读取也会拿到同样的横盘 K 线——而那些代码算作 *已返回*，这正是下面
            # 的缺失多数守卫看不到它们的原因。
            pass
        elif dividend_type in ("", "none"):
            # 非复权 K 线从不被填零，所以全零检测器不适用——代码 *缺失* 意味着
            # 服务端根本没有它的原始 K 线。大 QMT 的原始库不会全市场自动填充
            # （2026-08-30 一条 --tick 管道只读到 5225 个代码中的 8 个，因为从来
            # 没人下载过原始日线），所以也用同样方式自愈。但全市场读取总有几个
            # 服务端永远给不了的代码（退市、停牌、无行情权限），而在 *任何* 代码
            # 缺失时自愈会让它们变成每次调用的成本——每次都是原始下载 + 睡眠 +
            # 全量重读。只在多数缺失时自愈：那才是原始库未填充的信号。
            served = self._served_codes(data)
            missing = sum(1 for code in codes if code not in served)
            if missing < max(1, len(codes) // 2):
                return data
        elif not self._is_all_zero_any(data):
            return data
        self._ensure_server_raw(
            codes,
            params.get("period", "1d"),
            params.get("start_time", ""),
            params.get("end_time", ""),
        )
        time.sleep(wait_seconds)
        if timeout_seconds is not None:
            healed = self.client.call(method, params, timeout_seconds=timeout_seconds)
        else:
            healed = self._call(method, **params)
        if self._is_placeholder_all(healed):
            # 下载没有改变答案：要么终端这个窗口本就没有数据可下（真停牌，或
            # 报告者那种下载 RPC 本身回 False 的终端，#339）——那就直说，而不是
            # 交回一个读起来像 K 线的横盘 frame。
            log.warning(
                "%s %s %s %s~%s：服务端下载并重试后，每根 K 线仍是"
                "volume=0 / suspendFlag=1。这些是大 QMT 的占位 K 线，并非真实成交；"
                "终端本地没有该窗口的 %s 数据。请检查此终端的 "
                "download_history_data2（probe_capabilities -> qmt_globals），"
                "或先在终端“数据管理”中下载该周期。",
                method, ",".join(codes[:5]) + (",..." if len(codes) > 5 else ""),
                params.get("period", "1d"), params.get("start_time", ""),
                params.get("end_time", ""), params.get("period", "1d"),
            )
        return healed

    def _pull_and_cache(self, codes, period, start_time, end_time, count, dividend_type="none"):
        """通过 RPC 拉取代码（get_market_data_ex 已经会缓存它们）。"""
        data = self.get_market_data_ex(
            field_list=DEFAULT_DOWNLOAD_FIELDS,
            stock_list=list(codes),
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
        )
        out = {}
        for code in codes:
            df = data.get(code) if isinstance(data, dict) else None
            if df is not None and getattr(df, "shape", (0,))[0] > 0:
                out[code] = df
        return out

    def subscribe_quote(self, stock_code, period="1d", start_time="", end_time="", count=0, callback=None):
        """按 MiniQMT 的方式订阅一个标的：回调会持续触发。

        过去它只调用一次回调、之后再无消息——挂着订阅的名字做一次性拉取，比
        没有更糟，因为看起来像是能用的（问题 #95）。

        tick 走全推推送通道；单个代码就是单元素代码列表。K 线没有服务端推送
        ——桥接层只暴露 ContextInfo.subscribe_whole_quote，而它只带 tick——所以
        K 线靠轮询，最新一根变化时才发出。
        """
        payload = {
            "stock_code": stock_code,
            "period": period,
            "start_time": start_time,
            "end_time": end_time,
            "count": count,
        }

        if str(period).lower() in ("tick", "full_tick"):
            session = self._whole_quote_session()
            session.start()
            seq = session.subscribe_whole_quote([stock_code], callback=callback)
            # 全推回调是增量的；先用一次快照给它打底，使订阅者不至于在第一次
            # 变化之前什么都拿不到。
            if callback is not None:
                try:
                    callback(self.get_full_tick([stock_code]))
                except Exception:
                    pass
            self._record_subscription(seq, payload)
            return seq

        seq = self._next_seq()

        def fetch():
            # 盘中形成 bar 必须读 QMT 实时数据——FormulaServer 快照可能滞后数
            # 小时（实测 11:30 后冻结，收盘后还停在午间数据），订阅推送如果走
            # 直连会把"刚完成的 bar"发成数小时前的旧快照（issue #104 实测）。
            return self.get_market_data_ex(
                stock_list=[stock_code], period=period,
                start_time=start_time, end_time=end_time, count=count or 1,
                use_formula=False)

        poller = self._bar_poller_provider()(
            fetch, callback, self._bar_poll_interval_seconds(),
            on_error=lambda exc: log.debug(
                "subscribe_quote 轮询失败 code=%s period=%s：%s",
                stock_code, period, exc),
            on_no_data=lambda: log.warning(
                "subscribe_quote：%s 没有 %s 的 K 线；订阅仍然有效，"
                "但在终端取得该周期数据前不会推送。"
                "请检查该周期是否已下载（get_market_data_ex 对该周期返回空表）。",
                period, stock_code))
        with self._bar_poller_lock:
            self._bar_pollers[seq] = poller
        poller.start()
        self._record_subscription(seq, payload)
        return seq

    def _bar_poll_interval_seconds(self):
        config = dict(getattr(self.client, "full_tick_cache_config", {}) or {})
        value = (config.get("bar_poll_interval_seconds")
                 or os.environ.get("BIGQMT_BAR_POLL_INTERVAL_SECONDS"))
        try:
            return float(value)
        except (TypeError, ValueError):
            return DEFAULT_BAR_POLL_INTERVAL_SECONDS

    def _record_subscription(self, seq, payload, active=True):
        """只是记账——服务端没有任何东西消费它，而且它需要 VK 客户端，
        zmq 部署没有。绝不让它弄坏一个本来可用的订阅。"""
        try:
            self.client.save_quote_subscription(seq, dict(payload, seq=seq), active=active)
            self.client.publish_event(
                "subscribe_quote" if active else "unsubscribe_quote",
                dict(payload, seq=seq))
        except Exception:
            pass

    def subscribe_quote2(self, stock_code, period="1d", start_time="", end_time="", count=0, dividend_type=None, callback=None):
        return self.subscribe_quote(
            stock_code=stock_code,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            callback=callback,
        )

    def _whole_quote_session(self):
        if self._quote_session is None:
            if self._quote_session_factory is not None:
                self._quote_session = self._quote_session_factory()
            else:
                self._quote_session = self._build_quote_session()
        return self._quote_session

    def _build_quote_session(self):
        from ..whole_quote_session import WholeQuoteClientSession

        client = self.client

        def rpc_call(method, params):
            return client.call(method, params)

        return WholeQuoteClientSession(
            rpc_call=rpc_call,
            push_channel=self._build_quote_push_channel(),
            client_id=_quote_client_id(),
            heartbeat_interval_seconds=_env_float("BIGQMT_QUOTE_HEARTBEAT_SECONDS", 3.0),
            sub_id_func=self._next_seq,
        )

    def _build_quote_push_channel(self):
        return _build_quote_push_channel(self.client)

    def quote_subscription_status(self):
        """桥接层认为还活着的全推组合，以及各自的陈旧程度。

        用来诊断“有东西一直在推，但我的 seq 丢了”：一直很新鲜的组合说明有
        LIVE keepalive 在喂它（某个遗留的客户端进程）；超过心跳超时后静默的，
        即将被服务端回收（实盘实测：客户端死后约 30s）。
        """
        return self.client.call("quote_subscription_status", {})

    def quote_unsubscribe_all(self):
        """杀掉桥接层上的所有全推订阅，不需要 seq。

        keepalive 对未知 sub_id 是空操作，所以被强制清掉的组合会一直静默，直到
        有人重新订阅。
        """
        return self.client.call("quote_unsubscribe_all", {})

    _SUBSCRIBE_PRIME_MAX_CODES = 100

    def subscribe_whole_quote(self, code_list, callback=None):
        session = self._whole_quote_session()
        session.start()
        sub_id = session.subscribe_whole_quote(code_list, callback=callback)
        # 大 QMT 的全推回调是增量的（只带变化的标的），所以先用一次完整
        # get_full_tick 快照给回调打底。
        #
        # 有意用 types=["all"]：推送侧是 ContextInfo 自己的
        # subscribe_whole_quote，不做收窄，因此收窄过的快照会先给订阅者 2315
        # 只股票，然后开始推全部 26744 个标的。打底必须覆盖推送覆盖的范围。
        #
        # 巨大的单列代码名单（例如 3000 只股票）会让服务端 adjust 线程通过
        # get_full_tick(上千个代码) 阻塞数秒。改为从代码里取出交易所标记
        # （SH/SZ/...），用这些标记调用 get_full_tick——QMT 把交易所标记当作
        # 全交易所操作（很快）。然后把结果过滤到调用方真正要的代码。
        #
        # 标记路径不能传 ["all"]——那正是 #247 去掉的 26744 个标的的读取——
        # 所以它按请求代码实际所属的品种传（#358）。那里什么都不说，就是 100
        # 个代码以上时可转债从第一帧消失、而推送仍在送它们的原因。
        if callback is not None:
            try:
                # 无条件调用，包括收到空快照时：这是 #247 之前的做法，而一个
                # 等待首次回调的订阅者，不能因为打底恰好为空就挂住。
                callback(self._prime_snapshot(code_list))
            except Exception:
                pass
        return sub_id

    # QMT 确实会为全市场快照作答的交易所标记。
    # 在实盘终端上实测：SH 和 SZ 一起在约 330ms 内返回 5218 行，BJ 返回 343。
    # 期货标记 SF DF ZF IF INE GF 全部返回 **0 行**，所以把期货名单走标记
    # 路径会得到空打底，订阅者静默地永远收不到第一帧。这就是 #95 的形态再现：
    # 订阅看着是活的，只是快照缺了。
    _WHOLE_MARKET_TOKENS = ("SH", "SZ", "BJ")

    def _prime_snapshot(self, code_list):
        """subscribe_whole_quote 的首帧快照。

        逐代码的 get_full_tick 在 QMT 的 adjust 线程上跑，成本随名单增长：
        实盘终端上的中位数是 100 个代码约 170ms、200 个约 500ms、500 个约
        2.5s、1000 个约 9.5s，3000 个直接 TimeoutError——而 adjust 线程在这段
        时间里全程阻塞，使 drain 停滞并把其它 RPC 都排在后面（#247）。
        全市场标记约 330ms 且与规模无关，所以超过阈值后标记路径更优。

        代码 **原样** 传给 QMT；只对交易所后缀做大写化用于路由，且只对大写副本
        做匹配。大 QMT 有 cu2610.SF 而没有 CU2610.SF，所以发送前把代码转大写会
        静默弄死期货订阅（#58/#95）。
        """
        codes = [str(c).strip() for c in (code_list or []) if str(c or "").strip()]
        if not codes:
            return {}
        if len(codes) <= self._SUBSCRIBE_PRIME_MAX_CODES:
            return self.get_full_tick(codes, types=["all"]) or {}

        # 按这个代码的交易所能否整体打底来分流。
        whole, direct = [], []
        for code in codes:
            suffix = code.rsplit(".", 1)[-1].upper() if "." in code else ""
            (whole if suffix in self._WHOLE_MARKET_TOKENS else direct).append(code)

        snapshot = {}
        if whole:
            wanted = set()
            tokens = set()
            kinds = set()
            for code in whole:
                code_kinds = _prime_tick_types(code)
                if not code_kinds:
                    # 未分类：服务端会把标记收窄成股票并丢掉这个代码而不说明
                    # （#358）。改成直接读它——慢胜过静默缺失。
                    direct.append(code)
                    continue
                wanted.add(code.upper())
                tokens.add(code.rsplit(".", 1)[-1].upper())
                kinds.update(code_kinds)
            if tokens:
                # types= 才能让推送侧和打底覆盖同一批标的：推送是 ContextInfo
                # 自己的 subscribe_whole_quote，完全不做收窄。
                full = self.get_full_tick(sorted(tokens), types=sorted(kinds)) or {}
                snapshot.update(
                    (k, v) for k, v in full.items() if str(k).upper() in wanted)
        if direct:
            # 这些没有全市场标记（期货，以及任何新东西）。长名单会慢，但慢而
            # 正确胜过快而空：在 #247 之前这是唯一路径，所以不是退步。
            snapshot.update(self.get_full_tick(direct, types=["all"]) or {})
        return snapshot

    def unsubscribe_quote(self, seq):
        # 现在有三类句柄：推送会话持有的全推/tick 订阅、这里持有的 K 线轮询，
        # 以及只作为 VK 记录存在过的历史 seq。
        with self._bar_poller_lock:
            poller = self._bar_pollers.pop(seq, None)
        if poller is not None:
            poller.stop()
            self._record_subscription(seq, {}, active=False)
            return 0

        session = self._quote_session
        if session is not None and session.has_subscription(seq):
            session.unsubscribe_quote(seq)
            self._record_subscription(seq, {}, active=False)
            return 0

        self._record_subscription(seq, {}, active=False)
        return 0

    def unsubscribe_quotes(self, seqs):
        """批量释放全推句柄：一次 RPC，一次 topic 重同步（#418）。

        逐个句柄调用 ``unsubscribe_quote`` 每次都要一次 RPC 加一次订阅者重建
        ——一次 26 个句柄的退出付了 26 次 RPC 和 25 次重建，耗时数秒。这里只
        在服务端释放 **本** 客户端点名的句柄（共享组合为其它订阅者保留；
        quote_unsubscribe_all 仍是最后手段）。属于 K 线轮询的句柄保留其逐项
        语义（它们是本地线程，完全不发 RPC）。返回服务端的报告：released /
        unknown / native_errors。
        """
        wanted = [s for s in (seqs or [])]
        session_owned = []
        session = self._quote_session
        with self._bar_poller_lock:
            pollers = []
            for seq in wanted:
                poller = self._bar_pollers.pop(seq, None)
                if poller is not None:
                    pollers.append((seq, poller))
                elif session is not None and session.has_subscription(seq):
                    session_owned.append(seq)
        for seq, poller in pollers:
            poller.stop()
            self._record_subscription(seq, {}, active=False)
        report = None
        if session_owned and session is not None:
            report = session.unsubscribe_quotes(session_owned)
            for seq in session_owned:
                self._record_subscription(seq, {}, active=False)
        for seq in wanted:
            if seq not in session_owned:
                self._record_subscription(seq, {}, active=False)
        if report is None:
            report = {"released": [], "unknown": [], "native_errors": []}
        return report

    def stop_all_subscriptions(self):
        """停掉本对象持有的所有 K 线轮询。守护线程本来会随进程退出而死；
        这是给测试和回收客户端但不退出进程的调用方用的。"""
        with self._bar_poller_lock:
            pollers = list(self._bar_pollers.values())
            self._bar_pollers.clear()
        for poller in pollers:
            poller.stop()
        return len(pollers)

    def run(self):
        while True:
            time.sleep(3600)

    def get_divid_factors(self, stock_code, start_time="", end_time=""):
        """除权除息因子，返回 DataFrame，对齐 ``xtdata.get_divid_factors``。

        行是除权日（毫秒时间戳，同官方保留原始键），列是 ``interest`` /
        ``stockBonus`` / ``stockGift`` / ``allotNum`` / ``allotPrice`` /
        ``gugai`` / ``dr``。线上仍是大 QMT 原生的 ``dict{时间戳: [7 个数]}``，
        走原始 RPC（含 ``getDividFactors`` 别名）拿到的还是那个 dict。
        """
        data = self._call("get_divid_factors", stock_code=stock_code,
                          start_time=start_time, end_time=end_time)
        return _divid_factors_frame(data)

    def submit_download_history_data(self, stock_code, period, start_time="", end_time="", incrementally=None):
        return self._call(
            "submit_download_history_data", stock_code=stock_code, period=period,
            start_time=start_time, end_time=end_time, incrementally=incrementally,
        )

    def submit_download_history_data2(self, stock_list, period, start_time="", end_time="", incrementally=None):
        return self._call(
            "submit_download_history_data2", stock_list=_as_list(stock_list), period=period,
            start_time=start_time, end_time=end_time, incrementally=incrementally,
        )

    def get_download_status(self, job_id):
        return self._call("get_download_status", job_id=job_id)

    def wait_download(self, job_id, timeout=None, poll_interval=None, callback=None):
        """Poll from the client and return the terminal or last known job status."""
        timeout = float(timeout if timeout is not None else self.client.download_wait_seconds)
        interval = float(poll_interval if poll_interval is not None else self.client.download_poll_interval_seconds)
        if not math.isfinite(timeout) or not math.isfinite(interval):
            raise ValueError("invalid download wait timing")
        deadline = time.monotonic() + max(0, timeout)
        previous = None
        while True:
            status = self.get_download_status(job_id)
            if callback is not None and status != previous:
                callback(dict(status))
            if status["state"] in (DONE, FAILED):
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return status
            previous = status
            time.sleep(min(remaining, max(0.05, interval)))

    def download_history_data2(self, stock_list, period, start_time="", end_time="", callback=None, incrementally=None, dividend_type="none", chunk_size=None, download_timeout_seconds=180.0, data_wait_seconds=10.0):
        """通过 RPC 从大 QMT 拉 K 线并缓存到本地，分批进行。

        与 xtdata.download_history_data2 对应：此后 get_local_data(..., 同一
        dividend_type) 就地读本地数据、不再发 RPC。每批都会重新实时拉取，
        所以重跑能让缓存保持最新——前复权数据需要这一点。``callback``（可选）
        每只股票调用一次，参数 {finished, total, stockcode}——xtdata 风格。
        返回 {finished, total}。

        服务端下载对 **每个** dividend_type 都会执行，与 xtdata 语义一致
        （“填充本地 QMT 库”）。过去非复权拉取会跳过它，使非复权下载变成空操作
        却仍报告进度（问题 #47）。

        复权数据（dividend_type != none）还额外依赖它：大 QMT 由 **原始** 历史
        + 分红因子计算复权 K 线，两者都不存在时
        get_market_data_ex(dividend_type='front') 返回全零收盘价（实盘验证）。

        ``download_timeout_seconds`` 只覆盖服务端下载；给得宽是因为冷代码配宽
        窗口可能要几分钟。

        ``data_wait_seconds`` 是每批对首拉为空的代码继续轮询的时长。服务端下载
        在数据落地后才返回（实测：20,726 根 1m K 线在 0.6-1.4s 下载结束后 0.3s
        可读），所以首拉为空几乎总意味着终端对该代码没有数据（停牌、新股、
        退市），等也不会来。旧的 60s 默认值会让这样一个代码拖住整批一分钟
        （#339：300 个合约上“每个合约 12s”）。10s 是几次轮询，够覆盖数据落地
        偏晚的终端。

        服务端下载是尽力而为的，前提是客户端拉取仍能补救它（缓存开启）；本地
        缓存关闭时它就是全部工作——它失败会抛异常，而不是报告
        {finished: total}，那正是问题 #47 的虚假进度。缓存开启时，一旦某个代码
        拉取回来为空也同样适用：没有任何东西替代的失败下载会抛异常并点名代码
        （#339）。
        """
        codes = [str(c) for c in (stock_list or []) if str(c or "").strip()]
        if not codes:
            return {"finished": 0, "total": 0}

        # 先做服务端下载，对每一个 dividend_type。
        #
        # 过去只在请求复权时才跑，理由是未复权拉取可以直接由
        # get_market_data_ex 服务。可它读的是大 QMT 已有的东西——并不去取任何
        # 数据。于是未复权的“下载”没碰 QMT 侧库，却仍通过回调报告
        # {finished: N}：给一件从未发生的工作画进度条（问题 #47，也是 #39 的
        # 真正原因，那个 issue 基于对本函数不完整的解读被关掉了）。
        #
        # xtdata.download_history_data 的意思是“填充本地 QMT 库”，调用方依赖
        # 这一点：FormulaServer 和 get_local_data 都读它，而这样“下载”过的代码
        # 在那里是零根 K 线。
        #
        # 复权数据还额外 **需要** 它：QMT 由原始 K 线 + 分红因子计算前/后复权
        # K 线，两者都必须在服务端存在，否则结果全为零。
        server_download_error = None
        try:
            download_reply = self.client.call(
                "download_history_data2",
                {
                    "stock_list": codes,
                    "period": period,
                    "start_time": start_time,
                    "end_time": end_time,
                },
                timeout_seconds=float(download_timeout_seconds),
            )
            if not download_reply:
                # 服务端显式回 False = 下载任务没被受理（#339：恒 False 曾经
                # 从这里漏过去，下面的空拉被当成「停牌/退市」容忍掉，最终报出
                # finished==total 的假进度）。失败必须响（#47 契约）。
                server_download_error = RuntimeError(
                    "服务端报告 download_history_data2 = %r：终端没有受理这次下载任务"
                    "（codes=%d period=%s）" % (
                        download_reply, len(codes), period))
        except Exception as exc:
            # 只有在下面的拉取还能补救下载时才尽力而为（数据已在服务端）。
            # 本地缓存关闭时就没有拉取——服务端下载就是全部工作，失败之后仍报
            # {finished: total} 就是问题 #47 的虚假进度。
            server_download_error = exc

        if self._local_cache() is None:
            # 本地缓存关闭：只做服务端下载（步骤 1）。数据落在服务端 DAT 文件
            # 里，所以这是真工作——不是问题 #47 的假进度下载。对所有周期（tick
            # 和 K 线一样）统一跳过客户端拉取，进度按代码报告而无需任何拉取。
            if server_download_error is not None:
                raise server_download_error
            total = len(codes)
            for index, code in enumerate(codes, 1):
                if callback is not None:
                    try:
                        callback({"finished": index, "total": total, "stockcode": code})
                    except Exception:
                        pass
            return {"finished": total, "total": total}

        total = len(codes)
        step = int(chunk_size or 300)
        if step <= 0:
            step = 300
        finished = 0
        skipped_all = []
        for i in range(0, total, step):
            batch = codes[i:i + step]
            # QMT 的下载全局是「提交任务即返回」，数据在服务端异步落地
            # （秒~分钟级）。下载后立刻读只能看到旧数据——issue #66 里
            #「tick 只能获得最近 1 天」的真正原因就是这个竞态：数据还没落地
            # 就已经被读走并缓存了空结果。这里分批轮询，直到批内每个代码都
            # 出现真实数据行或超时（超时容忍停牌/退市等确实无数据的代码）。
            deadline = time.time() + float(data_wait_seconds)
            while True:
                # get_market_data_ex 是 cache-through：每次轮询都会写入缓存，
                # 最后一次（数据齐或超时）的结果即最终缓存内容。
                data = self.get_market_data_ex(
                    field_list=DEFAULT_DOWNLOAD_FIELDS,
                    stock_list=batch,
                    period=period,
                    start_time=start_time,
                    end_time=end_time,
                    count=-1,
                    dividend_type=dividend_type,
                    fill_data=False,  # fill 会用全 0 占位行冒充数据，轮询判定必须关掉
                    # 单次拉取的 RPC 超时不是轮询预算：300 个代码 x 2 万根
                    # K 线的批次是多秒级的回复。
                    timeout_seconds=max(float(data_wait_seconds), 60.0),
                    subscribe=False,  # 填充缓存不得占用原生订阅。
                    # 等的就是刚提交的那笔下载。heal 看到「还没落地」会把它原样
                    # 再提交一遍、睡 2 秒、再读——每轮如此，等待目标被反复推后，
                    # 单票冷启动必然打满 60 秒（#275）。轮询里的读不参与 heal。
                    heal=False,
                )
                ready = 0
                for code in batch:
                    df = (data or {}).get(code)
                    if df is not None and getattr(df, "shape", (0,))[0] > 0:
                        ready += 1
                if ready >= len(batch) or time.time() >= deadline:
                    break
                time.sleep(1.5)
            if server_download_error is not None and ready < len(batch):
                # 服务端下载失败，且对批次中部分代码拉取也没找到可补救的内容：
                # 下载没有发生，也没有任何东西替代它。在这里报告
                # {finished: total} 就是 #47 的虚假进度换个分支再现（#339）。
                # 下载失败但 K 线本来就在服务端的，仍会在上面完成
                # （ready == len(batch)）；下载 **没有** 失败之后的空代码保留
                # 宽容超时（停牌/退市代码没有 K 线可等）。
                missing = [code for code in batch
                           if getattr((data or {}).get(code), "shape", (0,))[0] == 0]
                raise RuntimeError(
                    "download_history_data2 %s %s~%s: 服务端下载失败（%s），"
                    "且拉取对 %s 没有取到任何行——这些代码什么都没下载" % (
                        period, start_time, end_time, server_download_error,
                        ",".join(missing)))
            skipped = []
            if start_time and ready < len(batch):
                no_data = [code for code in batch
                           if getattr((data or {}).get(code), "shape", (0,))[0] == 0]
                skipped = self._download_skipped_dead_zone(
                    no_data, period, start_time, end_time)
                if skipped:
                    skipped_all.extend(skipped)
                    # #397：终端注入式下载只从本地最后一根 K 线往后追加——这些
                    # 窗口在它之前结束，所以即使任务被接受也没写入。要点名它们，
                    # 而不是报告虚假进度。
                    log.warning(
                        "download_history_data2 %s %s~%s：%d 个代码位于"
                        "仅追加下载的死区（窗口结束时间早于终端本地最后一根 K 线，"
                        "因此没有写入任何数据）。它们被归入 'skipped'，"
                        "而不是 'finished'：%s",
                        period, start_time, end_time, len(skipped),
                        ",".join(skipped[:5]))
            for code in batch:
                if code in skipped:
                    continue
                finished += 1
                if callback is not None:
                    try:
                        callback({"finished": finished, "total": total, "stockcode": code})
                    except Exception:
                        pass
        result = {"finished": finished, "total": total}
        if skipped_all:
            result["skipped"] = skipped_all
        return result

    def _download_skipped_dead_zone(self, codes, period, start_time, end_time):
        """轮询为空的代码属于只追加的死区，而不是真的没有数据。

        #397：终端注入式下载只从本地最后一根 K 线往后追加；终点早于那根 K 线
        的窗口会被静默地不写入。要把它和真正没有数据的代码（停牌/退市/从未
        下载——也就是上面那套宽容处理针对的情形）区分开，需要一次尾部读取：
        有更晚数据的代码在死区里；没有的则不在。批量、count=1、关闭 heal——
        便宜，而且只读。
        """
        if not codes or not start_time:
            return []
        try:
            tails = self.get_market_data_ex(
                field_list=["close"], stock_list=list(codes), period=period,
                count=1, dividend_type="none", fill_data=False,
                heal=False, subscribe=False, timeout_seconds=60.0)
        except Exception:
            return []   # 无法判断：沿用旧的宽容收尾
        end_digits = _time_compare_digits(end_time)
        if not end_digits:
            return []
        skipped = []
        for code in codes:
            frame = (tails or {}).get(code)
            if frame is None or getattr(frame, "shape", (0,))[0] == 0:
                continue
            try:
                last_stamp = str(list(frame.index)[-1])
            except Exception:
                continue
            if _time_compare_digits(last_stamp) > end_digits:
                skipped.append(code)
        return skipped

    def download_history_data(self, stock_code, period, start_time="", end_time="", incrementally=None, dividend_type="none"):
        return self.download_history_data2([stock_code], period, start_time, end_time, dividend_type=dividend_type)

    def local_cache_stats(self):
        """返回客户端本地缓存的（缓存文件, 周期）。"""
        cache = self._local_cache()
        return cache.stats() if cache is not None else (0, [])

    def get_trading_dates(self, market, start_time="", end_time="", count=-1):
        return self._call("get_trading_dates", market=market, start_time=start_time, end_time=end_time, count=count)

    def get_holidays(self):
        return self._call("get_holidays")

    def download_holiday_data(self, incrementally=True):
        return self._call("download_holiday_data", incrementally=incrementally)

    def download_his_st_data(self, incrementally=True):
        return self._call("download_his_st_data", incrementally=incrementally)

    def get_ipo_info(self, start_time="", end_time=""):
        return self._call("get_ipo_info", start_time=start_time, end_time=end_time)

    def get_etf_info(self):
        return self._call("get_etf_info")

    def download_etf_info(self):
        return self._call("download_etf_info")

    # 下面四个的服务端实现和 RPC 白名单一直都在（market_bigqmt 的
    # download_* 方法 + vk_rpc 的 MARKET_DATA_METHODS），只是客户端漏了这层
    # 包装，于是外部调用直接撞 AttributeError（issue #130）。
    def download_sector_data(self):
        return self._call("download_sector_data")

    def download_cb_data(self):
        return self._call("download_cb_data")

    def download_index_weight(self):
        return self._call("download_index_weight")

    def download_history_contracts(self, incrementally=True):
        # 形参保留是为了和 xtdata.download_history_contracts(incrementally=True)
        # 签名一致；大 QMT 那边这个调用没有增量参数，服务端按全量下载处理。
        return self._call("download_history_contracts")

    def get_option_list(
        self,
        undl_code,
        dedate,
        opttype="",
        isavailavle=None,
        available=None, # 修正拼写错误
    ):
        if (
            available is not None
            and isavailavle is not None
            and bool(isavailavle) != bool(available)
        ):
            raise ValueError("isavailavle 与 available 不能同时提供")
        selected_available = (
            bool(available)
            if available is not None
            else bool(isavailavle) if isavailavle is not None else False
        )
        return self._call(
            "get_option_list",
            undl_code=undl_code,
            dedate=dedate,
            opttype=opttype,
            isavailavle=selected_available,
        )

    def get_his_option_list(self, undl_code, dedate):
        return self._call("get_his_option_list", undl_code=undl_code, dedate=dedate)

    def get_his_option_list_batch(self, undl_code, start_time="", end_time=""):
        return self._call("get_his_option_list_batch", undl_code=undl_code, start_time=start_time, end_time=end_time)

    def get_financial_data(self, stock_list, table_list=None, start_time="", end_time="", report_type="report_time"):
        return self._call(
            "get_financial_data",
            stock_list=list(stock_list or []),
            table_list=list(table_list or []),
            start_time=start_time,
            end_time=end_time,
            report_type=report_type,
        )

    def download_financial_data(self, stock_list, table_list=None, start_time="", end_time="", incrementally=None):
        return self._call(
            "download_financial_data",
            stock_list=list(stock_list or []),
            table_list=list(table_list or []),
            start_time=start_time,
            end_time=end_time,
            incrementally=incrementally,
        )

    def download_financial_data2(self, stock_list, table_list=None, start_time="", end_time="", callback=None):
        result = self._call(
            "download_financial_data2",
            stock_list=list(stock_list or []),
            table_list=list(table_list or []),
            start_time=start_time,
            end_time=end_time,
        )
        if callback is not None:
            callback(result)
        return result

    def get_sector_list(self, allow_fallback=False):
        """板块名称，或说明终端无法列出板块的错误。

        ``allow_fallback=True`` 显式选择那 13 个内置知名板块，它们仍会驱动
        ``get_stock_list_in_sector``。大 QMT 根本无法枚举真实板块，而未经要求
        就交回内置列表，会让假答案和真答案无法区分（#143）。
        """
        return self._call("get_sector_list", allow_fallback=bool(allow_fallback))

    def get_sector_info(self, sector_name=""):
        return self._call("get_sector_info", sector_name=sector_name)

    def get_markets(self):
        return self._call("get_markets")

    def get_market_last_trade_date(self, market):
        return self._call("get_market_last_trade_date", market=market)

    def call_formula(self, formula_name, stock_code, period, start_time="", end_time="", count=-1, dividend_type=None, extend_param=None):
        return self._call(
            "call_formula",
            formula_name=formula_name,
            stock_code=stock_code,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
            extend_param=extend_param or {},
        )

    def subscribe_formula(self, formula_name, stock_code, period, start_time="", end_time="", count=-1, dividend_type=None, extend_param=None, callback=None):
        result = self._call(
            "subscribe_formula",
            formula_name=formula_name,
            stock_code=stock_code,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
            extend_param=extend_param or {},
        )
        if callback is not None:
            callback(result)
        return result

    def unsubscribe_formula(self, request_id):
        return self._call("unsubscribe_formula", request_id=request_id)

    def get_formula_result(self, request_id, start_time="", end_time="", count=-1, timeout_second=-1):
        return self._call(
            "get_formula_result",
            request_id=request_id,
            start_time=start_time,
            end_time=end_time,
            count=count,
            timeout_second=timeout_second,
        )

    def gen_factor_index(self, data_name, formula_name, vars, sector_list, start_time="", end_time="", period="1d", dividend_type="none"):
        return self._call(
            "gen_factor_index",
            data_name=data_name,
            formula_name=formula_name,
            vars=vars,
            sector_list=list(sector_list or []),
            start_time=start_time,
            end_time=end_time,
            period=period,
            dividend_type=dividend_type,
        )

    # ------------------------------------------------------------------
    # 扩展行情/基本面方法（对应 ContextInfo 方法，走 RPC 白名单）。
    # 仅对最常用的显式声明签名；其余通过 __getattr__ 自动转发。
    # ------------------------------------------------------------------

    def get_longhubang(self, stock_list=None, start_time="", end_time="", count=-1):
        return self._call(
            "get_longhubang",
            stock_list=list(stock_list or []),
            start_time=start_time,
            end_time=end_time,
            count=count,
        )

    def get_top10_share_holder(self, stock_list, data_name, start_time, end_time, report_type="report_time"):
        return self._call(
            "get_top10_share_holder",
            stock_list=list(stock_list or []),
            data_name=data_name,
            start_time=start_time,
            end_time=end_time,
            report_type=report_type,
        )

    def get_holder_num(self, stock_list=None, start_time="", end_time="", report_type="report_time"):
        return self._call(
            "get_holder_num",
            stock_list=list(stock_list or []),
            start_time=start_time,
            end_time=end_time,
            report_type=report_type,
        )

    def get_turnover_rate(self, stock_code=None, start_time="19720101", end_time="22010101"):
        return self._call(
            "get_turnover_rate",
            stock_code=list(stock_code or []),
            start_time=start_time,
            end_time=end_time,
        )

    def get_industry(self, industry_name):
        return self._call("get_industry", industry_name=industry_name)

    def bsm_price(self, opt_type, target_price, strike_price, risk_free, sigma, days, dividend=0):
        return self._call(
            "bsm_price",
            opt_type=opt_type,
            target_price=target_price,
            strike_price=strike_price,
            risk_free=risk_free,
            sigma=sigma,
            days=days,
            dividend=dividend,
        )

    def bsm_iv(self, opt_type, target_price, strike_price, option_price, risk_free, days, dividend=0):
        return self._call(
            "bsm_iv",
            opt_type=opt_type,
            target_price=target_price,
            strike_price=strike_price,
            option_price=option_price,
            risk_free=risk_free,
            days=days,
            dividend=dividend,
        )

    def get_option_iv(self, opt_code):
        return self._call("get_option_iv", opt_code=opt_code)

    def get_option_analytics(
        self,
        opt_code,
        option_price=None,
        underlying_price=None,
        as_of=None,
        risk_free_rate=None,
        dividend_yield=None,
        price_period="1m",
        include_native_iv=False,
    ):
        """返回单个期权合约的客户端 IV 和希腊字母。"""
        from ..option_analytics_client import get_option_analytics

        return get_option_analytics(
            self,
            opt_code,
            option_price=option_price,
            underlying_price=underlying_price,
            as_of=as_of,
            risk_free_rate=risk_free_rate,
            dividend_yield=dividend_yield,
            price_period=price_period,
            include_native_iv=include_native_iv,
        )

    def get_option_chain_analytics(
        self,
        undl_code,
        dedate,
        opttype="",
        isavailavle=False,
        underlying_price=None,
        as_of=None,
        risk_free_rate=None,
        dividend_yield=None,
        price_period="1m",
    ):
        """返回某个期权到期日的批量客户端 IV 和希腊字母。"""
        from ..option_analytics_client import get_option_chain_analytics

        return get_option_chain_analytics(
            self,
            undl_code,
            dedate,
            opttype=opttype,
            isavailavle=isavailavle,
            underlying_price=underlying_price,
            as_of=as_of,
            risk_free_rate=risk_free_rate,
            dividend_yield=dividend_yield,
            price_period=price_period,
        )

    def get_option_detail_data(self, stockcode):
        return self._call("get_option_detail_data", stockcode=stockcode)

    def get_option_detail_data_batch(self, stockcodes, timeout_seconds=300.0):
        """用一次 RPC 取回多个期权详情；QMT 内部按代码循环。"""
        return self.client.call(
            "get_option_detail_data_batch",
            {"stockcodes": list(stockcodes)},
            timeout_seconds=timeout_seconds,
        ) or {}

    def get_option_undl_data(self, undl_code_ref=""):
        return self._call("get_option_undl_data", undl_code_ref=undl_code_ref)

    def get_option_undl(self, opt_code):
        return self._call("get_option_undl", opt_code=opt_code)

    def get_raw_financial_data(self, field_list, stock_list, start_time, end_time, report_type="report_time", data_type="dict"):
        return self._call(
            "get_raw_financial_data",
            field_list=list(field_list or []),
            stock_list=list(stock_list or []),
            start_time=start_time,
            end_time=end_time,
            report_type=report_type,
            data_type=data_type,
        )

    def get_factor_data(self, field_list, stock_list, start_date, end_date):
        return self._call(
            "get_factor_data",
            field_list=list(field_list or []),
            stock_list=list(stock_list or []),
            start_date=start_date,
            end_date=end_date,
        )

    def get_north_finance_change(self, period):
        return self._call("get_north_finance_change", period=period)

    def get_hkt_statistics(self, stock_code):
        return self._call("get_hkt_statistics", stock_code=stock_code)

    def get_hkt_details(self, stock_code):
        return self._call("get_hkt_details", stock_code=stock_code)

    # 自定义板块写入（issue #143）。每一个都在服务端写入后回读校验，所以
    # 「没报错」现在真的代表写进去了 —— 以前 create_sector 是静默空操作。
    def create_sector(self, sector_name, stock_list):
        return self._call("create_sector", sector_name=sector_name, stock_list=list(stock_list or []))

    def create_sector_folder(self, parent_node, folder_name, overwrite=False):
        return self._call("create_sector_folder", parent_node=parent_node,
                          folder_name=folder_name, overwrite=overwrite)

    def reset_sector_stock_list(self, sector, stock_list):
        return self._call("reset_sector_stock_list", sector=sector,
                          stock_list=list(stock_list or []))

    def add_stock_to_sector(self, sector, stock_code):
        return self._call("add_stock_to_sector", sector=sector, stock_code=stock_code)

    def remove_stock_from_sector(self, sector, stock_code):
        return self._call("remove_stock_from_sector", sector=sector, stock_code=stock_code)

    def get_stock_name(self, stock):
        return self._call("get_stock_name", stock=stock)

    # ------------------------------------------------------------------
    # 合约/品种基础查询（ContextInfo 扩展，大 QMT 独有）—— issue #262
    #
    # README「RPC 接口」表的「合约/品种」一行按名字列了这些方法，服务端
    # 白名单和适配器也一直有，缺的只是这层同名包装 —— 于是
    # `xtdata.get_open_date("600519.SH")` 抛 AttributeError，而报错信息里
    # 没有任何东西告诉你其实可以走 call_method（#262，和 #130 同一类缺口）。
    #
    # 下面每一个的取舍都来自 2026-09-09 对实盘桥（国金大 QMT）的逐个实测，
    # 结果见 docs/RPC_API_REFERENCE.md 3.12。**凡是对任何代码都答同一个
    # 空值的，这里不给假答案**：一个恒为 0/None 的返回值看不见，
    # AttributeError 看得见（get_stock_type 就是这么定的）。
    #
    # 「恒为空」这个判据本身要小心用：get_bvol 一度被判成「对任何代码都答
    # 0」而拒绝转发，实际是取样全是收盘后只剩 15:00 集合竞价的股票 —— 换
    # 逆回购（204001.SH 1506858 / 131810.SZ 2404676）和 511990.SH（22883）
    # 立刻有值。分母取错就会把一个能用的方法判死，所以现在它照常转发。
    # ------------------------------------------------------------------

    def get_instrument(self, stock_code):
        """RPC 侧的方法名。`get_instrument_detail` / `get_instrumentdetail`
        是它的别名，三个名字回同一份合约详情。"""
        return self.get_instrument_detail(stock_code)

    def get_ticks(self, code_list, timeout_seconds=None, types=None):
        """RPC 侧的方法名；MiniQMT 那边叫 `get_full_tick`，二者等价。"""
        return self.get_full_tick(code_list, timeout_seconds=timeout_seconds,
                                  types=types)

    def get_last_close(self, stock):
        """昨收价。实测 600519.SH -> 1309.3，与 get_instrument_detail 的
        PreClose 一致。"""
        return self._call("get_last_close", stock=stock)

    def get_last_volume(self, stock):
        """最新**流通股本**，不是「昨天的成交量」。

        官方释义就是「获取最新流通股本」，名字具有误导性。实测
        600519.SH -> 1250081601.0、601398.SH -> 269612212539.0，与
        get_instrument_detail 的 FloatVolume 逐位相同；同一天 601398.SH 的
        成交量是 2154432 手，差了五个数量级。要成交量请读 get_ticks()。
        """
        return self._call("get_last_volume", stock=stock)

    def get_open_date(self, stock):
        """上市日期，int yyyymmdd。

        实测 600519.SH -> 20010827、510300.SH -> 20120528，与
        get_instrument_detail 的 OpenDate 一致。
        """
        return self._call("get_open_date", stock=stock)

    def get_contract_expire_date(self, stock):
        """到期日。**返回字符串**，不是 int。

        实测股票/ETF -> '99999999'（无到期日），终端里没有的合约 -> '0'。
        get_instrument_detail 的 ExpireDate 是同一个值的 int 版，需要数字
        比较时用那个。
        """
        return self._call("get_contract_expire_date", stock=stock)

    def get_float_caps(self, stockcode):
        """流通**股本**（股数），不是流通市值。

        实测和 get_last_volume 逐位相同（601398.SH -> 269612212539，
        = get_instrument_detail 的 FloatVolume）。同一天该股昨收 7.94 元，
        流通市值应是 2 万亿量级 —— 按「市值」用会差一个价格的倍数。
        """
        return self._call("get_float_caps", stockcode=stockcode)

    def get_total_share(self, stockcode):
        """总股本。实测 601398.SH -> 356406257089，确实和流通股本
        （269612212539）不同，= get_instrument_detail 的 TotalVolume。"""
        return self._call("get_total_share", stockcode=stockcode)

    def get_weight_in_index(self, mtkindexcode, stockcode):
        """某只股票在某指数中的绝对权重，**单位是 %**。

        实测 ('000300.SH','600519.SH') -> 5.801、('000016.SH','600519.SH')
        -> 16.232、('000905.SH','600519.SH') -> 0.0（不是成分股）—— 会随
        指数和个股变化，不是常数。
        """
        return self._call("get_weight_in_index", mtkindexcode=mtkindexcode,
                          stockcode=stockcode)

    def get_risk_free_rate(self, index=-1):
        """无风险利率（官方说是十年期国债收益率 CGB10Y），单位 %。

        实测这台终端恒返回 3.5，`index`（K 线索引号）传 -1/0/1/100/5000
        都一样 —— 也就是说它给的是终端里的一个设置值，不是随 K 线走的
        CGB10Y 序列。拿来做期权定价的常数可以，当历史利率序列用不行。
        """
        return self._call("get_risk_free_rate", index=index)

    def get_svol(self, stock):
        """内盘成交量 —— **盘中窗口量，不是当日累计内盘**。

        和配对的 get_bvol 一起看才读得懂（2026-09-09 收盘后实测）：

        - 尾盘只剩 15:00 收盘集合竞价的代码上，`svol + bvol` **恰好等于最后
          一根 1 分钟 K 线的成交量**：601398.SH 32586+0、510300.SH 59408+0、
          000001.SZ 5177+0、511990.SH 0+22883，逐位等于
          get_market_data_ex(['volume'], period='1m') 的末根。集合竞价一个
          价位撮合、没有主动方，所以整根落进单侧、另一侧为 0 —— 落哪一侧
          不固定（511990.SH 落在外盘）。
        - 连续交易到 15:30 的逆回购上，两侧都非零，但 `svol + bvol` 既不是
          末根 1 分钟 K 线也不是当日成交量：204001.SH 43226876+1506858
          =44733734，末根 5565745，当日 2093850077 —— 大约是尾盘几分钟的量，
          **具体窗口没能定死**。

        所以：`svol + bvol ≠ 日成交量`，两个都不是当日内外盘。要当日口径请
        自己按 tick 或 K 线累计。
        """
        return self._call("get_svol", stock=stock)

    def get_bvol(self, stock):
        """外盘成交量 —— 语义同 get_svol，见那边的实测记录。

        它**不是**恒 0：实测 204001.SH -> 1506858、131810.SZ -> 2404676、
        511990.SH -> 22883。股票在收盘后答 0，是因为那时最后一根 K 线是
        15:00 集合竞价、整根都落进内盘，不是这个方法答不了。
        """
        return self._call("get_bvol", stock=stock)

    def get_turn_over_rate(self, stockcode):
        """换手率（单值版）—— 这台终端上答不了，直接报错。

        实测对 600519.SH / 000001.SZ / 510300.SH / 000300.SH / 601398.SH
        全部返回 None，换代码格式（600519 / SH600519）也一样，收盘后重测
        仍是 None（不是「非交易时段才空」）。区间版 get_turnover_rate 在同
        一次运行里返回空 DataFrame —— 而它按官方文档需要先下载财务数据
        （股本）与日线数据，本终端两样都没下过，所以没能区分「stub 坏了」
        和「缺基础数据」。
        """
        raise NotImplementedError(
            "get_turn_over_rate 在这台大 QMT 终端上不可用：服务端的 "
            "ContextInfo.get_turn_over_rate 桩对每个代码都返回 None "
            "（收盘后已对股票、ETF、指数和多种代码格式做过实盘验证）。同一次"
            "运行里区间版 get_turnover_rate 返回的是空 DataFrame，而它要求一个"
            "本终端未满足的前置条件：必须先下载财务数据（股本）和日线"
            "（download_financial_data / download_history_data）。如果你的终端"
            "有这些数据，可以显式调用 "
            "xtdata.call_method(\"get_turn_over_rate\", stockcode=...)。否则自行"
            "推导：get_ticks()[code]['pvolume'] / get_last_volume(code)——"
            "pvolume 的单位是股，与流通股本一致；而 ['volume'] 的单位是手，"
            "算出来会小 100 倍。"
        )

    # int32 最大值。合约乘数不可能是这个数，它是「没有值」的哨兵。
    CONTRACT_MULTIPLIER_SENTINEL = 2147483647

    def get_contract_multiplier(self, stockcode):
        """合约乘数。**答案是哨兵值时报错，不往外递。**

        实测这台终端对股票 / ETF / 期权 / 期货代码一律返回 2147483647
        （int32 上限，即「没有值」），而它自己也没有期货行情：
        get_instrument('IF2612.IF') / ('cu2610.SF') 都是 {}，
        get_his_contract_list('IF') 是 0 条。

        把 2147483647 当乘数用会把下单金额算错 20 亿倍，所以这里回读结果、
        对上哨兵就报错。有期货数据的终端能正常返回时照常放行。
        """
        answer = self._call("get_contract_multiplier", stockcode=stockcode)
        try:
            is_sentinel = int(answer) == self.CONTRACT_MULTIPLIER_SENTINEL
        except (TypeError, ValueError):
            is_sentinel = False
        if is_sentinel:
            raise NotImplementedError(
                "get_contract_multiplier(%r) 返回了 %s —— 这是本终端在没有该代码"
                "乘数时返回的 int32 哨兵值（已实盘验证：股票、ETF、期权、期货"
                "代码都这样，而同一台终端根本没有期货数据："
                "get_instrument('IF2612.IF') 是 {}，get_his_contract_list"
                "('IF') 为空）。把它当乘数用会让下单价错 2e9 倍，所以不返回它。"
                "请检查期货行情是否已订阅，或改读 "
                "get_instrument_detail(code)['VolumeMultiple']。"
                % (stockcode, self.CONTRACT_MULTIPLIER_SENTINEL))
        return answer

    def get_close_price(self, market, stock_code, real_timetag, period=86400000, divid_type=0):
        return self._call(
            "get_close_price",
            market=market,
            stock_code=stock_code,
            real_timetag=real_timetag,
            period=period,
            divid_type=divid_type,
        )

    def get_main_contract(self, code_market):
        return self._call("get_main_contract", code_market=code_market)

    def get_his_contract_list(self, market):
        return self._call("get_his_contract_list", market=market)

    def get_date_location(self, date):
        return self._call("get_date_location", date=date)

    def get_his_st_data(self, stock_code):
        return self._call("get_his_st_data", stock_code=stock_code)

    def get_his_index_data(self, stock_code):
        return self._call("get_his_index_data", stock_code=stock_code)

    def call_method(self, method, **params):
        """通用逃生口：按名字调用任何 RPC 行情方法。

        用于上面没有显式封装的 ContextInfo 方法（例如
        ``xtdata.call_method("get_last_close", stock="000001.SZ")``、
        ``xtdata.call_method("get_float_caps", stockcode="000001.SZ")``）。
        可调用方法的完整列表见 ``MARKET_DATA_METHODS``。
        """
        return self._call(method, **params)

    # ------------------------------------------------------------------
    # L2 行情（需 L2 权限 + 原生 xtdata SDK 行情服务）
    # ------------------------------------------------------------------

    def get_l2_quote(self, field_list=None, stock_code="", start_time="", end_time="", count=-1):
        return self._call("get_l2_quote", field_list=list(field_list or []),
                          stock_code=stock_code, start_time=start_time, end_time=end_time, count=count)

    def get_l2_order(self, field_list=None, stock_code="", start_time="", end_time="", count=-1):
        return self._call("get_l2_order", field_list=list(field_list or []),
                          stock_code=stock_code, start_time=start_time, end_time=end_time, count=count)

    def get_l2_transaction(self, field_list=None, stock_code="", start_time="", end_time="", count=-1):
        return self._call("get_l2_transaction", field_list=list(field_list or []),
                          stock_code=stock_code, start_time=start_time, end_time=end_time, count=count)

    # ------------------------------------------------------------------
    # 指数权重 / 交易日历 / 交易时段 / 可转债 / 品种判断
    # ------------------------------------------------------------------

    def get_index_weight(self, index_code):
        return self._call("get_index_weight", index_code=index_code)

    def get_trading_calendar(self, market, start_time="", end_time="", tradetimes=False):
        return self._call("get_trading_calendar", market=market, start_time=start_time,
                          end_time=end_time, tradetimes=tradetimes)

    def get_trade_times(self, stockcode):
        return self._call("get_trade_times", stockcode=stockcode)

    def get_cb_info(self, stockcode):
        return self._call("get_cb_info", stockcode=stockcode)

    def is_stock_type(self, stock, tag):
        return self._call("is_stock_type", stock=stock, tag=tag)

    # ------------------------------------------------------------------
    # 板块增删
    # ------------------------------------------------------------------

    def add_sector(self, sector_name, stock_list):
        return self._call("add_sector", sector_name=sector_name, stock_list=list(stock_list or []))

    def remove_sector(self, sector_name):
        return self._call("remove_sector", sector_name=sector_name)

    # ------------------------------------------------------------------
    # 时间戳转换（纯计算）
    # ------------------------------------------------------------------

    @staticmethod
    def datetime_to_timetag(datetime_str, format="%Y%m%d%H%M%S"):
        import datetime as _dt
        try:
            return int(_dt.datetime.strptime(str(datetime_str), format).timestamp() * 1000)
        except Exception:
            return 0

    @staticmethod
    def timetag_to_datetime(timetag, format):
        import datetime as _dt
        try:
            return _dt.datetime.fromtimestamp(int(timetag) / 1000.0).strftime(format)
        except Exception:
            return ""

    @staticmethod
    def timetagToDateTime(timetag, format):
        return BigQmtXtData.timetag_to_datetime(timetag, format)


