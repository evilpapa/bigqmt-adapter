# coding: utf-8
"""Startup ContextInfo warmup for Big QMT strategy entry.

ContextInfo families whose FIRST call after a restart can cost minutes:
``get_financial_data`` was measured at 346 seconds on its first call after a
terminal restart while every later call that day took under a second. Running
that one-time probe on a daemon thread at startup moves the wait off the RPC
listener thread without blocking ``init()``.
"""

import datetime
import threading
import time


# Transports running inside a strict single-file / local-IPC QMT deployment
# that must not perform runtime disk reloads or startup probes.
NO_RUNTIME_RELOAD_TRANSPORTS = ("pipe", "shm", "copydata")


def warm_financial_data(context_info):
    """Fetch a real slice, not an empty one.

    An empty date range is accepted by QMT and returns None instantly without
    exercising the cold path. A 365-day slice forces the one-time initialization
    to complete on the warmup thread.
    """
    end = datetime.date.today()
    start = end - datetime.timedelta(days=365)
    return context_info.get_financial_data(
        ["CAPITALSTRUCTURE.total_capital"],
        ["000001.SZ"],
        start.strftime("%Y%m%d"),
        end.strftime("%Y%m%d"),
        "report_time",
    )


CONTEXT_WARMUP_PROBES = (
    ("get_financial_data", warm_financial_data),
)


def warmup_row_count(result):
    """Return how many rows a probe brought back, or -1 when unknown."""
    if result is None:
        return 0
    try:
        return len(result)
    except Exception:
        return -1


def context_warmup_loop(context_info):
    for name, probe in CONTEXT_WARMUP_PROBES:
        started = time.time()
        print(
            "[bigqmt_warmup] %s：重启后的首次调用可能耗时数分钟；"
            "现在提前执行，以免调用方等待" % name
        )
        try:
            result = probe(context_info)
            elapsed = time.time() - started
        except Exception as exc:
            print(
                "[bigqmt_warmup] %s 在 %.1fs 后失败：%s"
                % (name, time.time() - started, str(exc)[:120])
            )
            continue
        rows = warmup_row_count(result)
        if rows == 0:
            print(
                "[bigqmt_warmup] %s 在 %.2fs 内没有返回数据；"
                "预热请求未走到预期路径，首个真实调用仍需等待"
                % (name, elapsed)
            )
        elif elapsed > 10.0:
            print(
                "[bigqmt_warmup] %s 已在 %.1fs 后预热完成（%s 行）；"
                "本次等待已结束，后续调用应在亚秒级返回"
                % (name, elapsed, rows)
            )
        else:
            print(
                "[bigqmt_warmup] %s 预热完成，耗时 %.2fs（%s 行）"
                % (name, elapsed, rows)
            )


def start_context_warmup(context_info, config):
    """Kick the warmup onto a daemon thread. Never blocks init."""
    rpc = (config or {}).get("rpc") or {}
    if str(rpc.get("transport") or "").lower() in NO_RUNTIME_RELOAD_TRANSPORTS:
        return
    flag = rpc.get("warm_context_data", True)
    if isinstance(flag, str):
        flag = flag.strip().lower() not in ("0", "false", "no", "off", "")
    if not flag:
        return
    thread = threading.Thread(
        target=context_warmup_loop,
        args=(context_info,),
        name="bigqmt-context-warmup",
        daemon=True,
    )
    thread.start()


# Legacy private aliases preserved for strategy re-exports and tests.
_warm_financial_data = warm_financial_data
_warmup_row_count = warmup_row_count
_context_warmup_loop = context_warmup_loop
_start_context_warmup = start_context_warmup
