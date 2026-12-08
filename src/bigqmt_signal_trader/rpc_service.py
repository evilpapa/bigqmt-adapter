"""Transport-agnostic RPC service pump, drain scheduler, heavy offload, and client caller.

Extracted from ``vk_rpc.py`` so request transport/scheduling logic is cleanly
separated from ``BigQmtRpcHandlers`` business dispatch.
"""

import collections
import datetime as _dt
import json
import queue
import threading
import time
import traceback
import uuid

from .adapters.vk_common import decode_text
from .order_audit import SUBMIT_METHODS, begin_order_audit
from .rpc_codec import (
    decode_rpc_request_payload,
    encode_rpc_request_payload,
    is_vk_timeout as _is_vk_timeout,
    loads_rpc_response,
    to_jsonable,
)
from .rpc_methods import (
    CancelSettlement,
    HEAVY_READ_CODES_THRESHOLD,
    HEAVY_READ_CODE_METHODS,
    HEAVY_READ_METHODS,
    LISTENER_DEFERRED_METHODS,
    ORDER_METHODS,
    OrderSettlement,
    READ_METHODS,
)

_monotonic = time.monotonic


class VkPubSubRpcService:
    """通过配置的传输层接收 RPC 请求和发送应答。"""

    def __init__(
        self,
        vk_client,
        handlers,
        account_id="",
        response_vk_client=None,
        request_channel_template="bigqmt:rpc:req:{account_id}",
        request_queue_template="bigqmt:rpc:queue:{account_id}",
        response_channel_template="bigqmt:rpc:resp:{account_id}:{request_id}",
        response_list_template="bigqmt:rpc:respq:{account_id}:{request_id}",
        response_key_template="bigqmt:rpc:resp:{account_id}:{request_id}",
        response_ttl_seconds=60,
        max_queue_size=200,
        process_in_listener=False,
        listener_methods=None,
        background_threads=True,
        queue_poll_interval_seconds=0.02,
        debug_log_limit=0,
        print_prefix="[bigqmt_rpc]",
        transport=None,
        expire_margin_seconds=1.0,
        settle_interval_seconds=0.25,
        slow_request_seconds=1.0,
        heavy_offload=True,
        heavy_codes_threshold=HEAVY_READ_CODES_THRESHOLD,
    ):
        self.listen_vk = vk_client
        # adjust 处理队列时，大查询可交给一个工作线程（#351）。
        # 启用后台接收线程时，这些查询直接在该线程执行。
        self.heavy_offload = bool(heavy_offload)
        self.heavy_codes_threshold = max(1, int(heavy_codes_threshold))
        self._heavy_queue = queue.Queue()
        # 工作线程的结果在下一轮 adjust 发送。
        self._heavy_replies = queue.Queue()
        self._heavy_thread = None
        self._heavy_count = 0
        # 超过此阈值时记录具体方法和线程，定位拖慢 adjust 的请求（#342）。
        self.slow_request_seconds = float(slow_request_seconds)
        # 收到请求后计时，按客户端传入的等待时长判断是否过期（#303）。
        # 留出传输和一次 passorder 的余量，避免执行调用方已超时的委托。
        self.expire_margin_seconds = max(0.0, float(expire_margin_seconds))
        # 批量处理时定期暂停队列，先确认并应答已提交的委托。
        self.settle_interval_seconds = max(0.0, float(settle_interval_seconds))
        self._expired_request_count = 0
        self.vk = response_vk_client or vk_client
        self.handlers = handlers
        self.account_id = str(account_id or "")
        self.request_channel_template = request_channel_template
        self.request_queue_template = request_queue_template
        self.response_channel_template = response_channel_template
        self.response_list_template = response_list_template
        self.response_key_template = response_key_template
        self.response_ttl_seconds = int(response_ttl_seconds)
        self.process_in_listener = bool(process_in_listener)
        self.background_threads = bool(background_threads)
        if listener_methods is None:
            listener_methods = ("ping",)
        self.listener_methods = self._expand_listener_methods(listener_methods)
        self.queue_poll_interval_seconds = max(0.001, float(queue_poll_interval_seconds))
        self.debug_log_limit = int(debug_log_limit)
        self._received_count = 0
        self._processed_count = 0
        # 按 (account_id, request_id) 缓存写请求应答，防止 RPUSH 重试重复下单（#245）。
        self._order_requests = collections.OrderedDict()
        self._duplicate_order_requests = 0
        self._published_count = 0
        self._deferred_count = 0
        self.print_prefix = print_prefix
        self.pending = queue.Queue(maxsize=int(max_queue_size))
        # 等待主线程委托快照的下单和撤单请求。队列不设上限，确保待确认委托有应答。
        self._pending_settlements = queue.Queue()
        # 单独跟踪已应答的异步委托，识别终端落单前的拒绝（#345）。
        self._shadow_settlements = queue.Queue()
        self._running = threading.Event()
        self._thread = None
        self._queue_thread = None
        self._pubsub = None
        # 通信由传输层负责。未指定 transport 时沿用传入的客户端和模板构造 VK 传输。
        if transport is None:
            from .transports.vk_transport import VkTransport

            transport = VkTransport(
                vk_client,
                account_id=self.account_id,
                response_vk_client=response_vk_client,
                request_channel_template=request_channel_template,
                request_queue_template=request_queue_template,
                response_channel_template=response_channel_template,
                response_list_template=response_list_template,
                response_key_template=response_key_template,
                response_ttl_seconds=response_ttl_seconds,
                queue_poll_interval_seconds=queue_poll_interval_seconds,
                debug_log_limit=debug_log_limit,
                print_prefix=print_prefix,
            )
        self._transport = transport
        # 供处理器读取传输层的诊断信息，如应答在队列中的停留时间（#104）。
        try:
            self.handlers.rpc_transport = transport
        except Exception:
            pass
        # 同理，让 handlers 能报出「这个方法会跑在哪条线程上」。#204 查了半天
        # 才发现症结是线程路由，而远端报告里恰恰看不到这个 —— 一个只能远程
        # 诊断的部署，把决定行为的开关藏起来就等于让人猜。
        try:
            self.handlers.rpc_service = self
        except Exception:
            pass
        # 原始载荷交给 RPC 服务，统一判断直接执行还是排队。
        self._transport.on_raw_payload = self._handle_received_payload

    @property
    def request_channel(self):
        return self.request_channel_template.format(account_id=self.account_id)

    @property
    def request_queue(self):
        return self.request_queue_template.format(account_id=self.account_id)

    def start(self):
        self._running.set()
        # 传输层管理接收线程。enqueue_payload 分发已解码的请求并负责应答，
        # 返回 None 以避免传输层重复发送。VK 的接收循环也可上交原始载荷。
        self._transport.start_receiving(
            self.enqueue_payload,
            background_threads=self.background_threads,
        )
        # 记录传输线程，供停止操作及诊断使用。
        self._thread = getattr(self._transport, "_thread", None)
        self._queue_thread = getattr(self._transport, "_queue_thread", None)
        if not self.background_threads:
            self._start_heavy_worker()
            print("%s 已启动 queue=%s background_threads=False heavy_offload=%s"
                  % (self.print_prefix, self.request_queue,
                     self._heavy_thread is not None))
            return
        print("%s 已启动 channel=%s queue=%s" % (self.print_prefix, self.request_channel, self.request_queue))

    def stop(self):
        self._running.clear()
        try:
            self._transport.stop()
        except Exception:
            pass
        heavy = self._heavy_thread
        self._heavy_thread = None
        if heavy is not None and heavy.is_alive():
            heavy.join(1.0)
        # 线程由传输层管理，保留属性以兼容已有调用。
        self._thread = None
        self._queue_thread = None
        self._pubsub = None

    # -- 把重读取移出 adjust 线程（#351） ------------------------------
    def _start_heavy_worker(self):
        if not self.heavy_offload or self._heavy_thread is not None:
            return
        thread = threading.Thread(
            target=self._heavy_loop, name="bigqmt-rpc-heavy", daemon=True)
        thread.start()
        self._heavy_thread = thread

    def _heavy_loop(self):
        while self._running.is_set():
            try:
                request = self._heavy_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                self.process_request(request)
            except Exception:
                print("%s 重任务工作线程失败：\n%s"
                      % (self.print_prefix, traceback.format_exc()))

    def _on_heavy_worker(self):
        thread = self._heavy_thread
        return thread is not None and threading.current_thread() is thread

    def _should_offload(self, payload):
        """重读取，且有工作线程可以承接它。"""
        thread = self._heavy_thread
        if thread is None or not thread.is_alive():
            return False
        method = str((payload or {}).get("method") or "")
        return self.is_heavy_read(method, (payload or {}).get("params"))

    def is_heavy_read(self, method, params=None):
        canonical = self._canonical(method)
        if canonical in LISTENER_DEFERRED_METHODS or canonical in ORDER_METHODS:
            return False
        if canonical in HEAVY_READ_METHODS:
            return True
        if canonical in HEAVY_READ_CODE_METHODS:
            return self._heavy_by_size(canonical, params)
        return False

    def _heavy_by_size(self, canonical, params):
        params = params if isinstance(params, dict) else {}
        codes = params.get("stock_list")
        if codes is None:
            codes = params.get("codes")
        if codes is None:
            codes = params.get("stock_code", params.get("code"))
        if isinstance(codes, str):
            codes = [codes]
        try:
            codes = list(codes or [])
        except TypeError:
            codes = []
        if len(codes) > self.heavy_codes_threshold:
            return True
        # 市场标记（"SH"、"SZ"、"SHO" 等）代表数千个标的。
        for code in codes:
            if isinstance(code, str) and code and "." not in code:
                return True
        if canonical == "get_ticks":
            # types= 只在带标记时有意义；传它的调用方要的就是整个市场。
            return bool(params.get("types"))
        period = str(params.get("period") or "").lower()
        if period in ("tick", "l2quote", "l2order", "l2transaction"):
            return True
        # 用日期窗口（count 为 -1 且带 start），而不是最近 N 根 K 线。
        try:
            count = int(params.get("count", -1))
        except (TypeError, ValueError):
            count = -1
        if count < 0 and (params.get("start_time") or params.get("end_time")):
            return True
        return False

    def heavy_queue_depth(self):
        return self._heavy_queue.qsize()

    def flush_heavy_replies(self, max_items=100):
        """发送工作线程已完成的回复。adjust 线程。"""
        sent = 0
        for _ in range(int(max_items)):
            try:
                request, response = self._heavy_replies.get_nowait()
            except queue.Empty:
                break
            try:
                self._publish_response(request, response)
            except Exception:
                try:
                    from .logging_setup import get_logger
                    get_logger("rpc").error(
                        "发布重任务应答失败 method=%s：\n%s",
                        (request or {}).get("method"), traceback.format_exc())
                except Exception:
                    pass
            sent += 1
        return sent

    def _listen_loop(self):
        while self._running.is_set():
            try:
                pubsub = self.listen_vk.pubsub(ignore_subscribe_messages=True)
                self._pubsub = pubsub
                pubsub.subscribe(self.request_channel)
                if self.debug_log_limit > 0:
                    print("%s 已订阅 channel=%s"
                          % (self.print_prefix, self.request_channel))
                while self._running.is_set():
                    message = pubsub.get_message(timeout=1.0)
                    if not self._running.is_set():
                        break
                    if not message or message.get("type") != "message":
                        continue
                    self._handle_received_payload(message.get("data"), "pubsub")
            except Exception:
                print("%s 监听器失败：\n%s"
                      % (self.print_prefix, traceback.format_exc()))
                time.sleep(1.0)
            finally:
                try:
                    if self._pubsub is not None:
                        self._pubsub.close()
                except Exception:
                    pass
                self._pubsub = None

    def _queue_loop(self):
        while self._running.is_set():
            try:
                if self.debug_log_limit > 0:
                    print("%s 队列轮询 key=%s"
                          % (self.print_prefix, self.request_queue))
                while self._running.is_set():
                    # brpop 在服务端阻塞直到有元素到达（或短超时触发），所以请求
                    # 被推入后约 1ms 内就被取走，而不是等满
                    # queue_poll_interval_seconds。1s 的上限让我们能重新检查
                    # _running 以干净退出。
                    item = self.listen_vk.brpop(self.request_queue, timeout=1)
                    if not self._running.is_set():
                        break
                    if not item:
                        continue
                    raw = item[1] if isinstance(item, (list, tuple)) and len(item) >= 2 else item
                    self._handle_received_payload(raw, "queue")
            except Exception:
                print("%s 队列监听器失败：\n%s"
                      % (self.print_prefix, traceback.format_exc()))
                time.sleep(1.0)

    def _handle_received_payload(self, raw_payload, source):
        self._received_count += 1
        if self._received_count <= self.debug_log_limit:
            try:
                preview = self._loads(raw_payload)
                method = str(preview.get("method") or "")
                print(
                    "%s 已收到请求 source=%s method=%s inline=%s"
                    % (self.print_prefix, source, method, self._should_process_in_listener(preview))
                )
                self.enqueue_payload(preview)
                return
            except Exception:
                print("%s 请求预览失败：\n%s"
                      % (self.print_prefix, traceback.format_exc()))
        self.enqueue_payload(raw_payload)

    def enqueue_payload(self, raw_payload):
        payload = self._loads(raw_payload)
        # 服务端时钟，在收到时取。请求最终被 adjust 线程取走时的积压年龄从
        # 这里起算。
        payload.setdefault("_received_at", time.time())
        if self._should_offload(payload):
            self._heavy_count += 1
            if self._heavy_count <= self.debug_log_limit:
                print("%s 重读取已转交工作线程 method=%s queued=%s"
                      % (self.print_prefix, payload.get("method"), self._heavy_queue.qsize()))
            self._heavy_queue.put(payload)
            return
        if self._should_process_in_listener(payload):
            self.process_request(payload)
            return
        self._deferred_count += 1
        if self._deferred_count <= self.debug_log_limit:
            print(
                "%s 已延迟处理 method=%s pending_before=%s"
                % (self.print_prefix, payload.get("method"), self.pending.qsize())
            )
        try:
            self.pending.put_nowait(payload)
        except queue.Full:
            # 待处理队列满（客户端轮询风暴）时不能把异常抛进 adjust 线程——QMT 在
            # 回调抛异常时会停掉策略。丢掉最旧的请求并保留最新的，而不是崩掉。
            try:
                self.pending.get_nowait()
            except Exception:
                pass
            try:
                self.pending.put_nowait(payload)
            except Exception:
                pass

    def _should_process_in_listener(self, payload):
        if not self.process_in_listener:
            return False
        method = str((payload or {}).get("method") or "")
        canonical = getattr(self.handlers, "_canonical_method", lambda value: value)(method)
        # 第二道闸，在按请求的路径上而不是配置路径上：交易上下文方法绝不在接收
        # 线程上运行，无论 listener_methods 里恰好有什么（#252）。下面的展开是
        # 构造时一次性的；这里对每个请求都跑，所以没人想到的某种拼写也无法把
        # get_trade_detail_data 路由到主策略线程之外——在那里它答出的行数是对的、
        # 每个字段都是 None，而客户端会把那读成“没钱”，不是“调用失败”。
        if method in LISTENER_DEFERRED_METHODS or canonical in LISTENER_DEFERRED_METHODS:
            return False
        if method in self.listener_methods:
            return True
        return canonical in self.listener_methods

    def _expand_listener_methods(self, listener_methods):
        """哪些方法可以在接收线程上就地运行。

        延后集合是 **最后** 减去的，作用于整个结果，而不只在 ``"*"`` 分支里。过去
        显式点名一个方法会完全跳过这次减法，于是
        ``rpc_listener_methods=("get_asset",)`` 把交易上下文方法又放回了接收线程。
        当接收线程 **就是** adjust 线程时（rpc_background_threads False）这无害，
        而一旦不是就静默出错：在主策略线程之外，它们答出的行数是对的、每个字段都
        是 None——读起来像“这个账户没钱”，而不是调用失败。

        让它依赖两个不相关的键相互一致，正是过去把 rpc_background_threads 一律钉
        在 False 的原因。改为在这里强制：任何配置都无法把交易上下文方法路由到
        后台线程，于是那个开关可以自由地按延迟来选。
        """
        resolve = getattr(self.handlers, "_canonical_method", lambda value: value)
        methods = set()
        for method in listener_methods or ():
            method = str(method)
            if method in ("*", "all", "read", "readonly"):
                methods.update(READ_METHODS)
            else:
                methods.add(method)
                methods.add(resolve(method))
        # 按 **规范名** 而不是字面拼写做减法。上面的循环把调用方的别名与规范名
        # 并存，所以朴素的 `methods - LISTENER_DEFERRED_METHODS` 会移掉
        # `get_positions` 却把 `query_stock_positions` 留在旁边——而
        # `_should_process_in_listener` 先匹配原始方法名，于是别名胜出（#252）。
        # `("get_positions",)` 和 `("*",)` 一直是正确的，这正是它读起来像“配置里
        # 的拼写改变了答案”而不是分发 bug 的原因。
        return set(m for m in methods if resolve(m) not in LISTENER_DEFERRED_METHODS)

    def _loads(self, raw_payload):
        if isinstance(raw_payload, dict):
            return dict(raw_payload)
        text = decode_text(raw_payload)
        text = decode_rpc_request_payload(text)
        payload = json.loads(text)
        if not isinstance(payload, dict):
            raise ValueError("rpc 载荷必须是 JSON 对象")
        return payload

    def settle_pending_orders(self, max_items=100):
        """在 adjust 线程上重试已排队的提交/撤单查找。

        用队列而不是列表，因为 rpc_listener_methods 是可配置的：如果 submit_order
        被放进去，生产者就变成监听线程，而消费者仍在 adjust 上。

        未结算的条目会回到队列，所以每笔委托每个 adjust tick 花一次查找，直到结清
        或过了截止时间。

        像请求那样计时（#342 的慢请求日志）：一次错过回调快路径的遍历会扫描终端的
        ORDER 列表，每趟一次，而 drain_pending 每个 tick 最多跑三趟。#345 之后每笔
        order_stock_async 也要盯 order_settle_timeout_seconds，所以在有数百笔委托
        的日子里，这是唯一增长了的 adjust 线程成本，而日志就是它显现的地方。
        """
        pending = self._pending_settlements.qsize()
        shadow = self._shadow_settlements.qsize()
        if not pending and not shadow:
            return 0
        _t0 = time.perf_counter()
        try:
            return self._settle_pending_orders(max_items)
        finally:
            self._note_slow_request(
                "settle_pending_orders[pending=%d shadow=%d]" % (pending, shadow),
                time.perf_counter() - _t0)

    def _settle_pending_orders(self, max_items=100):
        settled = 0
        # 先快照队列大小。未结算条目会回到同一个队列，所以“排到空”会不断重新取
        # 到它们，把一个 adjust tick 变成每笔委托的许多次查找。
        batch = min(int(max_items), self._pending_settlements.qsize())
        # 每个账户每趟一份 ORDER 快照，由第一个错过回调快路径的结算去取、其余的
        # 复用。过去是每个待结算委托每个 tick 一次 get_trade_detail_data：在一天有
        # 数百行的日子里，一次 20 笔的突发每 100ms 就要完整转换 20 次当天的列表
        # （#303）。
        orders_cache = {}
        for _ in range(batch):
            try:
                settlement = self._pending_settlements.get_nowait()
            except queue.Empty:
                break
            expired = _monotonic() >= settlement.deadline
            try:
                if isinstance(settlement, CancelSettlement):
                    done = self.handlers._apply_cancel_lookup(settlement, final=expired)
                else:
                    done = self.handlers._apply_order_lookup(
                        settlement, final=expired, orders_cache=orders_cache)
            except Exception:
                done = True  # 绝不把已提交的委托搁在队列里
            if not done:
                self._pending_settlements.put(settlement)
                continue
            response = settlement.response
            response["data"] = to_jsonable(settlement.result)
            response["ok"] = True
            if getattr(settlement, "server_error", ""):
                response["server_error"] = settlement.server_error
            response["handled_at"] = _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            try:
                request = settlement.request or {}
                self._remember_order_response(
                    (str(request.get("account_id") or self.account_id or ""),
                     str(request.get("request_id") or "")),
                    response, state="settled")
            except Exception:
                pass
            delivery_failed = False
            try:
                self._publish_response(settlement.request, response)
            except Exception:
                delivery_failed = True
            audit = getattr(settlement, "audit", None)
            if audit is not None:
                audit.finish(response, settled=True, delivery_failed=delivery_failed)
            settled += 1
            if (getattr(settlement, "shadow", False)
                    and not isinstance(settlement, CancelSettlement)):
                # 在它的截止时间转换（#360）：回复当时答的是“未确认”；继续在影子
                # 队列上盯着，使迟到的回调能静默结清它，只有真正的拒单才会在延长
                # 后的截止时间推 order_error。
                self._shadow_settlements.put(settlement)
        settled += self._settle_shadow_orders(orders_cache, max_items)
        return settled

    def _settle_shadow_orders(self, orders_cache, max_items=100):
        """盯着已回复过的异步委托；被拒时推 order_error（#345）。"""
        settled = 0
        batch = min(int(max_items), self._shadow_settlements.qsize())
        for _ in range(batch):
            try:
                settlement = self._shadow_settlements.get_nowait()
            except queue.Empty:
                break
            expired = _monotonic() >= settlement.deadline
            try:
                done = self.handlers._apply_order_lookup(
                    settlement, final=expired, orders_cache=orders_cache)
            except Exception:
                done = True
            if not done:
                self._shadow_settlements.put(settlement)
                continue
            if getattr(settlement, "server_error", ""):
                self._push_shadow_order_error(settlement)
            settled += 1
        return settled

    def shadow_settlement_count(self):
        return self._shadow_settlements.qsize()

    def pending_settlement_count(self):
        return self._pending_settlements.qsize()

    def _push_shadow_order_error(self, settlement):
        """终端从未记录过的异步委托的 order_error（#345）。

        与废单回调路径相同的通道：有 VK 客户端时走 VK 执行事件通道，否则
        走行情推送通道的 exec:* 主题。两个通道都没有的部署无法承载它——客户端在
        那里退回到同步结算。
        """
        request = settlement.order_request
        publish = getattr(self.handlers, "publish_order_error", None)
        if not callable(publish):
            return
        try:
            publish(request, str(settlement.server_error or ""))
        except Exception:
            print("%s 影子 order_error 推送失败" % self.print_prefix)

    def drain_pending(self, max_items=20, budget_seconds=None):
        """在 adjust 线程上运行已排队的请求，然后结算。

        ``budget_seconds`` 限定这个 tick 占住策略线程多久（#303）。20 笔各约
        200ms 的委托把它占了 4s：QMT 自己的回调落不下来，于是每次结算都退到慢
        查询，而第一笔 0.2s 就该发的回复跟着第二十笔一起走。放不下的继续排队等
        下一个 tick；至少总会运行一个请求。None 保留旧的无限批量。每干
        ``settle_interval_seconds`` 的活，批量就暂停去结算并回复，使早的委托在
        后面的仍在跑时就已经作答。
        """
        # 自上个 tick 以来重读取工作线程已完成的回复先发出去：它们单是读取本身
        # 就已经晚了。
        self.flush_heavy_replies()
        # 先结算上一个 tick 遗留的条目，再接新活。
        self.settle_pending_orders()
        processed = 0
        started = _monotonic()
        last_settle = started
        budget = None if budget_seconds is None else max(0.0, float(budget_seconds))
        for _ in range(int(max_items)):
            if budget is not None and processed and _monotonic() - started >= budget:
                break
            try:
                request = self.pending.get_nowait()
            except queue.Empty:
                break
            if self._processed_count < self.debug_log_limit:
                print(
                    "%s 正在 drain method=%s pending_after=%s"
                    % (self.print_prefix, request.get("method"), self.pending.qsize())
                )
            self.process_request(request)
            processed += 1
            if (self.settle_interval_seconds
                    and self._pending_settlements.qsize()
                    and _monotonic() - last_settle >= self.settle_interval_seconds):
                self.settle_pending_orders()
                last_settle = _monotonic()
        # 再次结算，使 **本次** 排空中提交的委托仍能在本 tick 回复。一次查找、不
        # 睡眠——QMT 还没分配 id 就下一个 tick 重试，而不是占住线程（问题 #44）。
        self.settle_pending_orders()
        return processed

    def drain_request_queue(self, max_items=20):
        # 由 transport 直接拥有链路时交给它；对 VK 来说，transport 的排空驱动
        # _handle_received_payload（它遵守就地/延后的分叉），与原始语义一致。
        transport_drain = getattr(self._transport, "drain_request_queue", None)
        if transport_drain is not None and not isinstance(self._transport, type(None)):
            return transport_drain(max_items=max_items)
        processed = 0
        for _ in range(int(max_items)):
            item = self.listen_vk.lpop(self.request_queue)
            if not item:
                break
            self.process_request(self._loads(item))
            processed += 1
        return processed

    ORDER_DEDUP_MAX = 512
    ORDER_DEDUP_TTL_SECONDS = 600

    def _canonical(self, method):
        resolve = getattr(self.handlers, "_canonical_method", None)
        return resolve(method) if callable(resolve) else method

    def _claim_order_request(self, key):
        """为一次写操作认领 (account_id, request_id)。None == 首次。

        该 id 已见过时返回既有条目，使调用方无需再派发一次原生委托就能作答。
        """
        store = getattr(self, "_order_requests", None)
        if store is None:
            store = self._order_requests = collections.OrderedDict()
        now = time.time()
        # 先按年龄、再按数量裁剪。两者都有意有界：这在 adjust 线程上运行，不能
        # 随运行时长增长。
        for stale in [k for k, v in store.items()
                      if now - v.get("at", now) > self.ORDER_DEDUP_TTL_SECONDS]:
            store.pop(stale, None)
        while len(store) > self.ORDER_DEDUP_MAX:
            store.popitem(last=False)
        existing = store.get(key)
        if existing is not None:
            return existing
        store[key] = {"at": now, "response": None, "state": "dispatching"}
        return None

    def _remember_order_response(self, key, response, state=None):
        store = getattr(self, "_order_requests", None)
        if store is not None and key in store:
            store[key]["response"] = response
            if state:
                store[key]["state"] = state

    # 撤单无论多晚到达都执行：迟到的撤单无害，而且正是已放弃它的调用方仍想要的。
    # 迟到的提交相反——调用方已经认定它没有发生。
    _EXPIRY_EXEMPT_METHODS = frozenset(["cancel_order", "cancel_orders_batch"])

    def _client_deadline(self, request):
        """本请求的调用方何时不再等待，按服务端时钟。

        信封没有说明时（早于 #303 的客户端）为 None——这样的请求永不被拒，与以前
        完全一致。
        """
        try:
            timeout = float(request.get("timeout_seconds") or 0)
            received_at = float(request.get("_received_at") or 0)
        except (TypeError, ValueError):
            return None
        if timeout <= 0 or received_at <= 0:
            return None
        margin = min(self.expire_margin_seconds, timeout * 0.25)
        return received_at + timeout - margin

    def _expired_before_dispatch(self, request, method):
        # 同机单调时钟把 adjust 与后续排队的时间都计入客户端期限。
        deadline = request.get("_shm_deadline")
        if deadline is not None and getattr(getattr(self, "_transport", None), "name", None) == "shm":
            if _monotonic() >= deadline:
                return max(0.0, time.time() - request["_received_at"])
        if self._canonical(method) in self._EXPIRY_EXEMPT_METHODS:
            return None
        deadline = self._client_deadline(request)
        if deadline is None:
            return None
        now = time.time()
        if now < deadline:
            return None
        return now - float(request.get("_received_at") or now)

    def _refuse_expired(self, request, response, method, waited, order_key, audit=None):
        """不派发，直接回复 RequestExpired（#303）。

        委托在 QMT 策略线程上一笔一笔执行，每笔约 200ms。32 个并发 order_stock 配
        6s 超时：前 20 个填满第一次排空，其余等下一个 tick，在 6s 超时——然后仍然
        被下出去了，在调用方记下失败之后几分钟。调用方的超时必须说到做到：超时
        之后，它所请求的任何事情都不该发生。
        """
        self._expired_request_count += 1
        response["error"] = (
            "RequestExpired: queued %.1fs on the server, past the client's "
            "%.1fs timeout; NOT dispatched (no order was placed). Orders run "
            "serially on the QMT strategy thread -- lower the concurrency "
            "or raise timeout_seconds." % (waited, float(request.get("timeout_seconds") or 0)))
        response["_t_reply"] = time.time()
        if order_key is not None:
            self._remember_order_response(order_key, response, state="refused")
        if self._canonical(method) not in SUBMIT_METHODS and (
                self._expired_request_count <= 5 or self._expired_request_count % 100 == 0):
            print("%s 已拒绝过期请求 method=%s request_id=%s waited=%.1fs（累计 %d）"
                  % (self.print_prefix, method, response.get("request_id"), waited,
                     self._expired_request_count))
        delivery_failed = False
        try:
            self._publish_response(request, response)
        except Exception:
            delivery_failed = True
        if audit is not None:
            audit.finish(response, expired=True, delivery_failed=delivery_failed)
        return response

    def _request_outcome(self, params, account_id=None):
        """某笔委托请求的结果，按 request_id 查询（#303）。

        给 order_stock 超时的调用方用。在监听线程上读取，所以即使 adjust 线程正深
        陷某个批量也能作答。

            unknown      从未被取出（仍在队列——取出时因已过期会被拒——或被丢弃）
            dispatching  passorder 正在运行
            dispatched   passorder 已返回；正在查订单号
            settled      已回复；``response`` 就是调用方错过的那条
            refused      分派前已过期；什么都没下
        """
        request_id = str((params or {}).get("request_id") or "").strip()
        if not request_id:
            raise ValueError("request_id 是必需的")
        account_id = str(account_id or (params or {}).get("account_id") or self.account_id or "")
        store = getattr(self, "_order_requests", None) or {}
        entry = store.get((account_id, request_id))
        if entry is None:
            return {"request_id": request_id, "state": "unknown", "response": None}
        return {"request_id": request_id, "state": entry.get("state") or "dispatching",
                "response": entry.get("response")}

    def process_request(self, request):
        request = dict(request or {})
        request_id = str(request.get("request_id") or request.get("id") or uuid.uuid4().hex)
        account_id = str(request.get("account_id") or self.account_id or "")
        method = str(request.get("method") or "")
        canonical = self._canonical(method)

        # 写操作的至多一次（#245）。客户端的 valkey-py 连接在
        # ConnectionError/TimeoutError 上会透明重试，而重试会重发整条命令——
        # conn.retry 包住 send 和 parse，所以服务器已接受的 RPUSH 在回复丢失时会
        # 被再发一次。下游没有任何去重：order_stock / order_stock_async 都别名到
        # submit_order，而 _handle_submit_order 没有幂等检查（只有
        # submit_orders_batch 有）。于是一次 client.call 可能派发两次原生 passorder。
        #
        # 重试会重发完全相同的载荷（含 request_id），这正是可以在这里修的原因：
        # 第二份是可识别的。用第一份的回复作答，而不是再派发一次——两份指向同一个
        # 回复键，所以它会落在客户端已经等待的地方。
        order_key = None
        if request_id and canonical in ORDER_METHODS:
            order_key = (account_id, request_id)
            seen = self._claim_order_request(order_key)
            if seen is not None:
                self._duplicate_order_requests += 1
                remembered = seen.get("response")
                if canonical not in SUBMIT_METHODS:
                    print("%s 已抑制重复委托请求 method=%s request_id=%s"
                          % (self.print_prefix, method, request_id))
                if remembered is None:
                    # 仍在途：第一份结算时会发布到同一个回复键。除了不派发，无事
                    # 可做。
                    return None
                try:
                    self._publish_response(request, remembered)
                except Exception:
                    pass
                return remembered
        response = {
            "schema_version": 1,
            "request_id": request_id,
            "account_id": account_id,
            "method": method,
            "ok": False,
            "data": None,
            "error": "",
            # server_error 携带 QMT 侧诊断（例如 passorder 已提交但委托不在系统里、
            # get_trade_detail_data 返回空），它们不抛异常但表明出了问题。让客户端
            # 能看到操作为何静默失败。
            "server_error": "",
            "handled_at": _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            # 墙钟而不是 perf_counter：客户端是同机上的独立进程，所以这些时间可以
            # 直接与它自己的 time.time() 比较，并把往返分解成 排队等待 / 处理 / 返回，
            # 无需猜测（#104）。
            "_t_recv": time.time(),
        }
        params = request.get("params") or {}
        audit = begin_order_audit(canonical, request_id, account_id, params)
        waited = self._expired_before_dispatch(request, method)
        if waited is not None:
            return self._refuse_expired(request, response, method, waited, order_key, audit)
        _t0 = _t1 = _t_json1 = None
        error = None
        try:
            if self.account_id and account_id and account_id != self.account_id:
                raise PermissionError("account_id 不匹配")
            _t0 = time.perf_counter()
            try:
                if method == "get_request_outcome":
                    result = self._request_outcome(params, account_id)
                elif audit is not None:
                    with audit:
                        result = self.handlers.handle(method, params)
                else:
                    result = self.handlers.handle(method, params)
            finally:
                _t1 = time.perf_counter()
                self._note_slow_request(method, _t1 - _t0)
            response["data"] = to_jsonable(result)
            # 转换完成后立即释放原始返回对象，避免全量快照等大响应在序列化与传输期间双倍占内存。
            result = None
            # to_jsonable 是大答案烧时间的地方（#386：12.7MB 的 5m K 线在服务侧
            # 这里花了约 11s，而处理器本身很快，且没有任何东西记录——慢请求记录只
            # 覆盖处理器那一段）。
            _t_json1 = time.perf_counter()
            response["ok"] = True
            # 处理器记录了服务端诊断时把它暴露出来。
            server_error = getattr(self.handlers, "_last_server_error", None)
            if server_error:
                response["server_error"] = str(server_error)
            # passorder 可能仍在等它异步分配的 id；返回假的原生撤单可能仍在等一个
            # 可靠的终端状态（#148）。把任一回复挂起，而不是在这个线程上睡；之后的
            # adjust tick 会结算并发布它（#44）。
            take_shadows = getattr(self.handlers, "take_shadow_settlements", None)
            for shadow in (take_shadows() if callable(take_shadows) else []):
                shadow.request = request
                self._shadow_settlements.put(shadow)
            take = getattr(self.handlers, "take_pending_settlement", None)
            settlement = take() if callable(take) else None
            if settlement is not None:
                settlement.request = request
                settlement.response = response
                if audit is not None and isinstance(settlement, OrderSettlement):
                    settlement.audit = audit
                self._pending_settlements.put(settlement)
                self._deferred_count += 1
                if order_key is not None:
                    self._remember_order_response(order_key, response, state="dispatched")
                return response
        except Exception as exc:
            error = exc
            response["error"] = "%s: %s" % (exc.__class__.__name__, exc)
        response["_t_reply"] = time.time()
        if order_key is not None:
            self._remember_order_response(order_key, response, state="settled")
        _t_pub0 = time.perf_counter()
        delivery_failed = False
        try:
            self._publish_response(request, response)
        except Exception:
            delivery_failed = True
            # 响应发布失败（例如 VK 故障）不能传播到 adjust 线程——QMT 在回调抛
            # 异常时会停掉策略。请求已经执行；客户端只会看到超时。
            if canonical not in SUBMIT_METHODS:
                try:
                    from .logging_setup import get_logger
                    get_logger("rpc").exception("发布应答失败 method=%s", method)
                except Exception:
                    pass
        _t_pub1 = time.perf_counter()
        if audit is not None:
            audit.finish(response, error=error, delivery_failed=delivery_failed)
        self._note_slow_response(method, _t0, _t1, _t_json1, _t_pub0, _t_pub1)
        if method == "ping":
            # 在发布 **之后** 记录：这条 print 会写到 QMT 输出面板，在服务线程上要花
            # 约 1 个 adjust tick 的 GIL 等待——夹在处理器与发送之间时，它把 ping 的
            # 往返放大约 100ms，并让分解数据撒谎（#104）。
            try:
                from .logging_setup import get_logger
                get_logger("rpc").info(
                    "ping 耗时明细 handle=%.1fms jsonable=%.1fms publish=%.1fms",
                    (_t1 - _t0) * 1000.0,
                    (_t_pub0 - _t1) * 1000.0,
                    (time.perf_counter() - _t_pub0) * 1000.0)
            except Exception:
                pass
        self._processed_count += 1
        if self._processed_count <= self.debug_log_limit:
            print("%s 已应答 method=%s ok=%s"
                  % (self.print_prefix, method, response["ok"]))
        return response

    def _note_slow_request(self, method, seconds):
        """点名一个占住线程 ``slow_request_seconds`` 的处理器。

        在处理器返回（或抛异常）之后记录，所以它不会给本来很快的请求增加 GIL 等待。
        从不抛异常：这也在 adjust 线程上运行，而那里抛异常会停掉策略。
        """
        try:
            threshold = float(self.slow_request_seconds)
        except Exception:
            threshold = 1.0
        if threshold <= 0 or seconds < threshold:
            return
        try:
            thread_name = threading.current_thread().name
        except Exception:
            thread_name = "?"
        try:
            from .logging_setup import get_logger
            get_logger("rpc").warning(
                "请求处理缓慢 method=%s 耗时 %.1fs thread=%s（#342："
                "同规模的 [adjust_phase] drain 就运行在这段时间内）",
                method, seconds, thread_name)
        except Exception:
            pass

    def _note_slow_response(self, method, t_handle0, t_handle1, t_json_done,
                            t_pub0, t_pub1):
        """针对处理器 **之外** 时间（#386）的分段慢日志。

        上面的处理器级记录只覆盖 ``handlers.handle``；一个大答案随后把真正的耗时
        花在 ``to_jsonable`` 和发布上，而没有任何日志点名它们——一次 60 个代码、
        40 天、5m 的读取在服务端花了约 11.5s，却没有一行慢日志。只有当 **总耗时**
        超过 ``slow_request_seconds`` 而处理器段单独没有超过时才触发（否则处理器
        记录已经点名了）。从不抛异常：这也在 adjust 线程上运行。
        """
        if t_handle0 is None or t_handle1 is None:
            return
        try:
            threshold = float(self.slow_request_seconds)
        except Exception:
            threshold = 1.0
        if threshold <= 0:
            return
        handle = t_handle1 - t_handle0
        total = t_pub1 - t_handle0
        if total < threshold or handle >= threshold:
            return
        jsonable = (t_json_done - t_handle1) if t_json_done is not None else -1.0
        publish = t_pub1 - t_pub0
        try:
            thread_name = threading.current_thread().name
        except Exception:
            thread_name = "?"
        try:
            from .logging_setup import get_logger
            get_logger("rpc").warning(
                "应答发送缓慢 method=%s total=%.1fs handle=%.1fs "
                "to_jsonable=%.1fs publish=%.1fs thread=%s（#386："
                "瓶颈在应答转换和发送，不在处理函数；"
                "可考虑调整 chunk_size 或缩小查询窗口）",
                method, total, handle, jsonable, publish, thread_name)
        except Exception:
            pass

    def _format_response_target(self, template, account_id, request_id):
        if not template:
            return ""
        return template.format(account_id=account_id, request_id=request_id)

    def _publish_response(self, request, response):
        if self._on_heavy_worker():
            # 在工作线程上构建，由 adjust 线程发送（见 _heavy_replies）。工作线程
            # 到达的每次发布——正常回复、RequestExpired 拒绝——都挂在这里。
            self._heavy_replies.put((request, response))
            return
        # 交给 transport（VkTransport 分发到 key/list/channel；ZMQ/MySQL
        # transport 走它们自己的回复路径）。
        self._transport.send_response(request, response)
        self._published_count = getattr(self._transport, "_published_count", self._published_count)

    def _response_clients(self):
        clients = [self.vk]
        if self.listen_vk is not self.vk:
            clients.append(self.listen_vk)
        return clients

    def _write_response_key(self, response_key, ttl_seconds, payload):
        first_error = None
        wrote = 0
        for client in self._response_clients():
            try:
                if ttl_seconds > 0:
                    client.setex(response_key, ttl_seconds, payload)
                else:
                    client.set(response_key, payload)
                wrote += 1
            except Exception as exc:
                if first_error is None:
                    first_error = exc
        if wrote <= 0 and first_error is not None:
            raise first_error
        return wrote

    def _push_response_list(self, response_list, ttl_seconds, payload):
        first_error = None
        pushed = 0
        for client in self._response_clients():
            try:
                client.rpush(response_list, payload)
                if ttl_seconds > 0:
                    client.expire(response_list, ttl_seconds)
                pushed += 1
            except Exception as exc:
                if first_error is None:
                    first_error = exc
        if pushed <= 0 and first_error is not None:
            raise first_error
        return pushed

    def _publish_response_channel(self, response_channel, payload):
        first_error = None
        receivers = 0
        published = 0
        for client in self._response_clients():
            try:
                receivers += int(client.publish(response_channel, payload) or 0)
                published += 1
            except Exception as exc:
                if first_error is None:
                    first_error = exc
        if published <= 0 and first_error is not None:
            raise first_error
        self._published_count += 1
        if self._published_count <= self.debug_log_limit:
            print("%s 已发布应答 receivers=%s" % (self.print_prefix, receivers))
        return receivers


def call_rpc(
    vk_client,
    account_id,
    method,
    params=None,
    request_channel_template="bigqmt:rpc:req:{account_id}",
    request_queue_template="bigqmt:rpc:queue:{account_id}",
    response_channel_template="bigqmt:rpc:resp:{account_id}:{request_id}",
    response_list_template="bigqmt:rpc:respq:{account_id}:{request_id}",
    response_key_template="bigqmt:rpc:resp:{account_id}:{request_id}",
    timeout_seconds=3.0,
    ttl_seconds=60,
    transport="queue",
    request_id=None,
):
    """供测试和管理脚本使用的小型外部客户端助手。"""

    request_id = str(request_id or uuid.uuid4().hex)
    request_channel = request_channel_template.format(account_id=account_id)
    request_queue = request_queue_template.format(account_id=account_id)
    response_channel = response_channel_template.format(account_id=account_id, request_id=request_id)
    response_list = response_list_template.format(account_id=account_id, request_id=request_id)
    response_key = response_key_template.format(account_id=account_id, request_id=request_id)
    request = {
        "schema_version": 1,
        "request_id": request_id,
        "account_id": account_id,
        "method": method,
        "params": params or {},
        "reply_channel": response_channel,
        "reply_list": response_list,
        "reply_key": response_key,
        "ttl_seconds": ttl_seconds,
        # 本调用方等多久。超过这个时间之后才轮到执行的委托，服务端会直接拒绝而
        # 不是执行它（#303）。
        "timeout_seconds": float(timeout_seconds),
        "_sent_at": time.time(),
    }
    payload = encode_rpc_request_payload(request)
    if str(transport or "queue").lower() in ("queue", "list", "blpop"):
        vk_client.rpush(request_queue, payload)
        vk_client.expire(request_queue, max(60, int(ttl_seconds)))
        deadline = time.time() + float(timeout_seconds)
        while True:
            raw_response = vk_client.get(response_key)
            if raw_response:
                return loads_rpc_response(raw_response)
            remaining = deadline - time.time()
            if remaining <= 0:
                break
            wait_timeout = max(1, int(min(remaining, 1.0) + 0.999))
            try:
                item = vk_client.blpop(response_list, timeout=wait_timeout)
            except Exception as exc:
                if _is_vk_timeout(exc):
                    continue
                raise
            if item:
                raw_response = item[1] if isinstance(item, (list, tuple)) and len(item) >= 2 else item
                for key in (response_list, response_key):
                    try:
                        vk_client.delete(key)
                    except Exception:
                        pass
                return loads_rpc_response(raw_response)
        raw_response = vk_client.get(response_key)
        if raw_response:
            try:
                vk_client.delete(response_key)
            except Exception:
                pass
            return loads_rpc_response(raw_response)
        raise TimeoutError(
            "VK rpc 超时: %s account_id=%s request_queue=%s" % (method, account_id, request_queue)
        )

    pubsub = vk_client.pubsub(ignore_subscribe_messages=True)
    try:
        pubsub.subscribe(response_channel)
        vk_client.publish(request_channel, payload)
        deadline = time.time() + float(timeout_seconds)
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                break
            message = pubsub.get_message(timeout=remaining)
            if not message or message.get("type") != "message":
                continue
            response = loads_rpc_response(message.get("data"))
            if response.get("request_id") == request_id:
                return response
        raw_response = vk_client.get(response_key)
        if raw_response:
            return loads_rpc_response(raw_response)
        raise TimeoutError("VK rpc 超时: %s" % method)
    finally:
        try:
            pubsub.close()
        except Exception:
            pass
