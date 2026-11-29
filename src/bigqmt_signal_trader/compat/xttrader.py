"""MiniQMT-compatible ``xttrader`` client implementation (``BigQmtXtTrader``)."""

from collections import OrderedDict as _OrderedDict
import datetime as _dt
import json
import os
import queue as _queue
import threading
import time
import uuid

from xtquant.xtconstant import FIX_PRICE, ORDER_UNKNOWN, STOCK_BUY

from .._coerce import as_row_list as _as_list, env_bool as _env_bool, parse_bool as _bool_value
from ..client_config import env_float as _env_float, load_client_config
from ..logging_setup import get_logger
from ..option_order_type import option_order_type
from ..order_id import OrderId, order_sys_id_of
from .market_data import (
    BATCH_TIMEOUT_FLOOR_SECONDS,
    BATCH_TIMEOUT_PER_ITEM_SECONDS,
    DEFAULT_RPC_TIMEOUT_SECONDS,
    _ORDER_ID_MEMORY,
    _restore_jsonable,
)
from .models import (
    CompatObject,
    RpcServerRepliedError,
    _account_id,
    _account_type_code,
    _account_type_name,
    _account_type_param,
    _action_of_row,
    _action_to_order_type,
    _as_compat_row,
    _credit_order_type_for_row,
    _full_a_share_code,
    _market_of,
    _safe_float,
    _safe_int,
    _to_unix_seconds,
    _with_account_type,
    auto_sync_enabled,
    ipo_market_of,
    warn_on_version_mismatch,
)

log = get_logger("xtquant_compat")


class BigQmtXtTrader:
    _default_client_cls = None
    _load_client_config = staticmethod(load_client_config)
    _log_provider = staticmethod(lambda: log)
    def __init__(
        self,
        path=None,
        session_id=None,
        account_id=None,
        vk_client=None,
        vk_config=None,
        timeout_seconds=None,
    ):
        self.path = path
        self.session_id = session_id
        self.client = self._default_client_cls(
            account_id=account_id,
            vk_client=vk_client,
            vk_config=vk_config,
            timeout_seconds=timeout_seconds,
        )
        self.callback = None
        self._event_thread = None
        self._event_running = False
        # 异步下单提交（问题 #50）。一个工作线程，首次使用时启动，因此从不调用
        # order_stock_async 的客户端不付任何代价。
        self._async_order_queue = _queue.Queue()
        self._async_order_thread = None
        self._async_order_lock = threading.Lock()
        # 结果（回复/错误 + #51 的屏障释放）在这个第二线程上触发，所以慢的用户
        # 回调——或等待迟到订单号的有限等待——永远不会挡住下一次提交
        # （问题 #181）。
        self._async_callback_queue = _queue.Queue()
        self._async_callback_thread = None
        # 异步撤单提交——与异步下单相同的“工作队列”模式。
        # cancel_order_stock_async 过去就地调用阻塞 RPC，使 15 次撤单耗时约
        # 30s。现在撤单在工作线程上运行，并把积压合并成一次 RPC。
        self._async_cancel_queue = _queue.Queue()
        self._async_cancel_thread = None
        # 复用 _async_order_lock 做启动串行化。
        # int -> 合同编号，用于以 OrderId 形式发出的 id（问题 #113）。
        self._order_sys_ids = _OrderedDict()
        # on_account_status 过去即使对两融部署也硬编码报 "STOCK"（问题 #103）。
        # 服务端才是权威——客户端的 StockAccount(..., "CREDIT") 从不上传——所以
        # 优先用 ping 报告的，其次用调用方声明的。
        self._server_account_type = ""
        self._server_account_types = []
        self._declared_account_type = ""
        # 执行事件监听器真正订阅成功后置位；start() 等它而不是盲睡。重连轮次
        # 从不清除它——start() 只等一次，重新订阅不会让它回到未启动状态。
        self._event_ready = threading.Event()
        try:
            self.event_listener_ready_timeout = float(
                os.environ.get("BIGQMT_EVENT_READY_TIMEOUT") or 1.0)
        except (TypeError, ValueError):
            self.event_listener_ready_timeout = 1.0
        # 账户查询缓存兜底（#243）。默认关闭：失败的 POSITION/ASSET 查询必须
        # 传到调用方，就像它在所有非 VK 传输上已经做到的那样。改用最近的
        # VK 快照作答，会把“查询失败”变成“这是你持仓”，而那是策略绝不能
        # 拿到的错误答案。
        #
        # 有意 **不** 绑定 local_cache_enabled：那个键是客户端的 *行情* 缓存。
        # 两个不同的缓存，两个开关——把它们混为一谈，正是
        # local_cache_enabled=False 看起来应该关掉这里却没关的原因。
        # 按交给我们的配置读：BigQmtRpcClient 会规范化自己的副本并丢掉不认识的
        # 键，所以这里不能用 self.client.vk_config 作来源。
        cache_config = dict((self._load_client_config() or {}).get("vk_config") or {})
        cache_config.update(dict(vk_config or {}))
        self.account_cache_fallback = _bool_value(
            cache_config.get("account_cache_fallback"),
            _env_bool("BIGQMT_ACCOUNT_CACHE_FALLBACK", False),
        )
        try:
            self.account_cache_max_age_seconds = float(
                cache_config.get("account_cache_max_age_seconds")
                or os.environ.get("BIGQMT_ACCOUNT_CACHE_MAX_AGE") or 30.0)
        except (TypeError, ValueError):
            self.account_cache_max_age_seconds = 30.0

    def _snapshot_age_seconds(self, snapshot):
        """缓存快照有多旧；快照没说时返回 None。

        不带 ``updated_at`` 的快照按不可用处理，而不是当作新鲜：设这个上下限的
        全部意义，就是拒绝用无法确定时间的“事实”作答。
        """
        stamp = (snapshot or {}).get("updated_at")
        if not stamp:
            return None
        text = str(stamp).strip()
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
            try:
                parsed = _dt.datetime.strptime(text.split("+")[0].strip(), fmt)
            except ValueError:
                continue
            return max(0.0, (_dt.datetime.now() - parsed).total_seconds())
        try:  # Unix 秒
            return max(0.0, time.time() - float(text))
        except (TypeError, ValueError):
            return None

    def _account_cache_usable(self, account_id, what):
        """到底能否用缓存快照回答 `what`？

        当兜底开关开启、数据带时间、且未超过时效上限时返回该快照。其它情况
        返回 None，由调用方重新抛出原始错误。
        """
        if not self.account_cache_fallback:
            return None
        if not self._vk_cache_enabled():
            return None
        snapshot = self._cached_position_snapshot(account_id)
        if not snapshot:
            return None
        age = self._snapshot_age_seconds(snapshot)
        if age is None:
            log.warning(
                "%s: 拒绝用缓存回答 —— 快照没有 updated_at，无法判断新旧", what)
            return None
        if age > self.account_cache_max_age_seconds:
            log.warning(
                "%s: 拒绝用缓存回答 —— 快照已 %.1fs 前（上限 %.1fs）",
                what, age, self.account_cache_max_age_seconds)
            return None
        log.warning(
            "%s: 原生查询失败，改用 %.1fs 前的 VK 缓存作答（"
            "account_cache_fallback=True 打开的行为）", what, age)
        return snapshot

    def _cached_position_snapshot(self, account_id):
        key = "bigqmt:positions:%s" % str(account_id or self.client.account_id or "")
        try:
            raw = self.client._vk().get(key)
        except Exception:
            return {}
        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw))
        except Exception:
            return {}

    def _cached_positions(self, account_id):
        snapshot = self._cached_position_snapshot(account_id)
        positions = snapshot.get("positions") if isinstance(snapshot, dict) else None
        if isinstance(positions, dict):
            return positions
        if isinstance(positions, list):
            return {str(item.get("stock_code") or idx): item for idx, item in enumerate(positions)}
        return {}

    def _cached_asset(self, account_id):
        snapshot = self._cached_position_snapshot(account_id)
        asset = snapshot.get("asset") if isinstance(snapshot, dict) else None
        return asset if isinstance(asset, dict) else {}

    def _vk_cache_enabled(self):
        return str(getattr(self.client, "transport_name", "valkey") or "valkey").lower() in (
            "valkey",
            "",
            "default",
        )

    def register_callback(self, callback):
        self.callback = callback
        return 0

    def start(self):
        # 启动实时执行事件监听器，使注册过的回调的 on_stock_order /
        # on_stock_trade 在大 QMT 推送时立刻触发。
        self._start_event_listener()
        return 0

    def connect(self):
        try:
            if self.client.account_id:
                pong = self.client.call("ping")
                self._note_server_account_type(pong)
                mismatch = warn_on_version_mismatch(pong)
                if mismatch and auto_sync_enabled():
                    self.sync_deployment()
            self._fire_account_status()
            return 0
        except Exception:
            # connect 失败必须拆掉 start() 拉起的事件监听线程。否则它持有的
            # VK pubsub 订阅(每实例 4 个 exec 事件频道)随丢弃的实例永久
            # 留在服务端: 调用方重连风暴每次重试泄漏一个, 实测单日 8000+ 个
            # subscribe 连接, 逼近 maxclients 后整个 VK 拒绝新连接。
            try:
                self.stop()
            except Exception:
                log.exception("连接失败，且事件监听器清理失败")
            raise

    def sync_deployment(self, dry_run=False):
        """把本客户端的包推入 QMT 的 python 目录。

        拷贝在这里执行，不在 QMT 内部：交易进程在盘中重写自己的代码，会把
        源码树里当时的内容（包括改到一半的编辑）直接搬上实盘终端。

        绝不写配置文件。之后策略仍须重启——QMT 在重跑之间把模块留在
        sys.modules 里，所以只拷贝本身不改变任何东西。
        """
        from ..sync import sync_deployment as _sync

        # get_deployment_info 在 BigQmtXtData 上；本类从来没有它，所以
        # xt_trader.sync_deployment() 死于 AttributeError。直接调用 RPC——
        # 交易端用的客户端是同一个。
        info = self.client.call("get_deployment_info", {}) or {}
        target = info.get("qmt_python_dir") or ""
        if not target:
            log.warning("sync_deployment：桥接端未返回 qmt_python_dir"
                        "（服务端版本可能过旧？），未复制任何文件")
            return {"updated": [], "error": "no qmt_python_dir reported"}

        result = _sync(target, dry_run=dry_run)
        if result.get("error"):
            log.warning("sync_deployment：%s", result["error"])
        elif result["updated"]:
            log.warning(
                "sync_deployment：%d 个文件已%s，目录=%s。"
                "请重启策略；QMT 在重复运行时会保留已加载模块，"
                "重启前本次更新不会生效。配置文件未改动：%s",
                len(result["updated"]),
                "准备更新" if dry_run else "更新",
                target, ", ".join(result["skipped_config"]) or "无")
        else:
            log.info("sync_deployment：已是最新版本（%d 个文件内容相同）",
                     result["identical"])
        return result

    def subscribe(self, account):
        declared = _account_type_name(getattr(account, "account_type", None))
        if declared:
            self._declared_account_type = declared
            self._warn_on_account_type_mismatch()
        if not self.client.account_id:
            self.client.account_id = _account_id(account)
        # 既然账户已知，就（重新）启动监听器；账户变化时循环在约 1s 内重新
        # 订阅该账户的频道。
        self._start_event_listener()
        self._fire_account_status()
        # 等执行事件监听器真正订阅上，而不是固定睡一秒然后祈祷（#247 当时
        # 在这里发了 time.sleep(1) 并标注“原因不明”）。竞态是真实的：
        # _start_event_listener 启动一个守护线程就返回，所以在 subscribe() 与
        # 那个线程内部 pubsub.subscribe() 之间发布的事件会丢——订阅后立刻下单的
        # 调用方可能错过自己的成交回调。start() 形状相同，但 MiniQMT 调用方是
        # 通过 subscribe() 拿到事件的，而睡眠就在那里。
        # 上限与原睡眠的 1s 相同，所以最坏情况不变差，而常规情况（几毫秒就订阅
        # 上）不再付这个成本。BIGQMT_EVENT_READY_TIMEOUT=0 关闭该等待。
        self._await_event_listener()
        return 0

    def _await_event_listener(self):
        timeout = self.event_listener_ready_timeout
        if timeout <= 0:
            return False
        return self._event_ready.wait(timeout)

    def stop(self):
        # 先排空：已排队的委托必须在拆除之前发出去。队列为空时无成本
        # （问题 #156）。
        self._drain_async_orders_on_exit()
        self._event_running = False
        thread = self._event_thread
        if thread is not None and thread.is_alive():
            thread.join(1.0)
        self._event_thread = None
        # 交易端在 __init__ 里构造了自己的客户端，所以它同时拥有 transport，
        # 由它释放 transport 连接。
        try:
            self.client.close()
        except Exception:
            pass
        return 0

    def _start_event_listener(self):
        if self._event_thread is not None and self._event_thread.is_alive():
            return
        self._event_running = True
        self._event_thread = threading.Thread(
            target=self._event_loop, name="bigqmt-exec-events", daemon=True
        )
        self._event_thread.start()

    def _note_server_account_type(self, pong):
        """记住部署声明的交易账户类型。"""
        try:
            reported = str((pong or {}).get("account_type") or "").strip().upper()
            listed = [str(t or "").strip().upper()
                      for t in ((pong or {}).get("account_types") or [])]
        except Exception:
            return
        if reported:
            self._server_account_type = reported
            self._server_account_types = [t for t in listed if t]
            self._warn_on_account_type_mismatch()

    def _warn_on_account_type_mismatch(self):
        """调用方与部署不一致时说出来。

        客户端要 CREDIT 而部署是 STOCK 时，会拿到全零的资产行且完全没有错误
        ——那就是问题 #92，它让报告者花了很久，因为没有任何地方说过两者不一致。
        """
        server = self._server_account_type
        declared = self._declared_account_type
        if not server or not declared or server == declared:
            return
        # 配置了多个类型的部署（股票账户上的港股通）按 StockAccount 声明的
        # 类型回答每个请求。
        if declared in (getattr(self, "_server_account_types", None) or []):
            return
        self._log_provider().warning(
            "account_type 不匹配：客户端请求 %s，但 QMT 端部署配置为 %s。"
            "客户端 StockAccount 的类型不会传到服务端；请在 QMT 端本地配置中"
            "设置 BIGQMT_ACCOUNT_TYPE = %r，然后重启策略。"
            "在此之前查询会按 %s 应答（信用账户按 STOCK 读取时，"
            "资产行会全部返回 0）。",
            declared, server, declared, server)

    def _fire_account_status(self):
        """连接/订阅之后触发 on_account_status（与 MiniQMT 对齐）。

        大 QMT 没有按策略的账户状态推送；RPC 链路连通后我们合成一次 CONNECTED
        状态，使那些先等 on_account_status 再交易的客户端代码继续可用。
        """
        callback = self.callback
        if callback is None:
            return
        try:
            callback.on_account_status(
                CompatObject(
                    account_id=str(self.client.account_id or ""),
                    account_type=(self._server_account_type
                                  or self._declared_account_type or "STOCK"),
                    status=1,  # ACCOUNT_STATUS_ONLINE（MiniQMT 的 XtAccountStatus）
                )
            )
        except Exception:
            log.exception("用户回调执行失败：on_account_status")

    def _event_loop_poll(self):
        """一轮轮询：通过对比查询结果合成执行事件（#372）。

        没有推送通道、VK 也不可达时，查询 RPC 仍然通——按
        「服务端给副账号做的 #320 轮询」同一个模式，在客户端按 sysid+status
        diff，合成与推送完全同形的 on_stock_order / on_stock_trade /
        on_order_error。首轮只建状态不补发（已有委托不是「新事件」）；回调
        延迟 = 轮询间隔（BIGQMT_EXEC_POLL_SECONDS，默认 1s）。查询连续失败
        （比如 VK 传输的 VK 宕了）时退回外层重新选通道。
        """
        from ..exec_events import normalize_order_error_event

        interval = _env_float("BIGQMT_EXEC_POLL_SECONDS", 1.0)
        account_id = str(self.client.account_id or "")
        order_state = None    # sysid -> status；None = 还没打首轮底
        seen_trades = set()
        failures = 0
        while self._event_running:
            if str(self.client.account_id or "") != account_id:
                return       # 账户变了 -> 外层循环重新选通道
            try:
                orders = self.query_stock_orders(account_id) or []
                trades = self.query_stock_trades(account_id) or []
            except Exception as exc:
                failures += 1
                if failures == 1 or failures % 20 == 0:
                    log.warning("成交回报轮询本轮失败，已连续 %d 次：%s：%s",
                                failures, exc.__class__.__name__, exc)
                if failures >= 5:
                    return   # 通道可能整体坏了（比如 VK 宕了）-> 外层重选
                time.sleep(interval)
                continue
            failures = 0
            if order_state is None:
                # 首轮打底，不补发既有委托/成交。
                order_state = {}
                for order in orders:
                    sysid = str(getattr(order, "order_sysid", "") or "")
                    if sysid:
                        order_state[sysid] = str(getattr(order, "order_status", "") or "")
                for trade in trades:
                    tid = str(getattr(trade, "trade_id", "") or "")
                    if tid:
                        seen_trades.add(tid)
                self._event_ready.set()      # 见 VK 路径（#247）
                time.sleep(interval)
                continue
            for order in orders:
                sysid = str(getattr(order, "order_sysid", "") or "")
                if not sysid:
                    continue
                status = str(getattr(order, "order_status", "") or "")
                prev = order_state.get(sysid)
                order_state[sysid] = status
                if prev == status:
                    continue
                event = {
                    "event_type": "order",
                    "account_id": account_id,
                    "order_sys_id": sysid,
                    "stock_code": str(getattr(order, "stock_code", "") or ""),
                    "action": _action_of_row(order),
                    "status": status,
                    "price": getattr(order, "price", 0.0),
                    "volume": getattr(order, "order_volume", getattr(order, "volume", 0)),
                    "traded_volume": getattr(order, "traded_volume", 0),
                    "order_remark": str(getattr(order, "order_remark", "") or ""),
                    "strategy_name": str(getattr(order, "strategy_name", "") or ""),
                    # 过 _order_from_dict 重算 order_type 需要的原生字段：
                    # 信用判据（entrust/op/offset）一并带，和推送同形。
                    "offset_flag": getattr(order, "offset_flag", None),
                    "direction": getattr(order, "direction", None),
                    "op_type": getattr(order, "op_type", None),
                    "entrust_type": getattr(order, "entrust_type", None),
                    "opt_name": getattr(order, "opt_name", ""),
                    "source": "poll",
                    "created_at_ts": time.time(),
                }
                try:
                    self._dispatch_event(event)
                except Exception:
                    pass
                if status == "57":
                    # 废单/拒单同推 order_error（normalize 读的就是
                    # m_strCancelInfo / status_msg 这一族字段）。
                    try:
                        self._dispatch_event(normalize_order_error_event(order, account_id))
                    except Exception:
                        pass
            for trade in trades:
                tid = str(getattr(trade, "trade_id", "") or "")
                if not tid or tid in seen_trades:
                    continue
                seen_trades.add(tid)
                event = {
                    "event_type": "trade",
                    "account_id": account_id,
                    "trade_id": tid,
                    "order_sys_id": str(getattr(trade, "order_sysid", "") or ""),
                    "stock_code": str(getattr(trade, "stock_code", "") or ""),
                    "action": _action_of_row(trade),
                    "volume": getattr(trade, "traded_volume", getattr(trade, "volume", 0)),
                    "price": getattr(trade, "traded_price", getattr(trade, "price", 0.0)),
                    "offset_flag": getattr(trade, "offset_flag", None),
                    "direction": getattr(trade, "direction", None),
                    "op_type": getattr(trade, "op_type", None),
                    "entrust_type": getattr(trade, "entrust_type", None),
                    "opt_name": getattr(trade, "opt_name", ""),
                    "source": "poll",
                    "created_at_ts": time.time(),
                }
                try:
                    self._dispatch_event(event)
                except Exception:
                    pass
            time.sleep(interval)

    def _on_push_exec_event(self, topic, data):
        """推送通道回调。载荷已经是解码后的 dict，不像 VK 路径交来的是原始
        bytes。"""
        try:
            self._dispatch_event(data)
        except Exception:
            pass

    def _event_loop(self):
        """接收执行事件，镜像服务端的 sink 选择。

        服务端只要能构造出 VK 客户端就 **优先** 发布到 VK（它的频道带
        stream，可做短时回放），即使 RPC 传输是 zmq；只有在 VK 发布反复
        失败之后才落到行情推送通道（策略 _exec_event_sink，问题 #145）。这个
        循环过去却按传输来选——zmq 就只走推送通道——于是一个 VK 可用的 zmq
        部署把每个委托/成交事件都发布到 VK，而客户端在推送通道上收听：回调
        从不触发（问题 #144；2026-09-02 复现，当天的事件积在 VK stream 里，
        而 zmq 传输的监听器什么也没看到）。

        每轮重连都重新选择，使客户端能跟随一个在盘中降级 VK 的服务端（它
        的 VK 发布失败，通常也意味着我们的 VK 读取会失败）。
        """
        while self._event_running:
            vk_client = self._exec_events_vk_or_none()
            if vk_client is not None:
                self._event_loop_vk(vk_client)
            else:
                # mysql 没有推送通道（VK 传输的 VK 宕了也是）——
                # 查询 RPC 还通，就轮询合成回调（#372）；查询也连续失败时
                # 它会自己退回来，外层重新探测 VK。
                self._event_loop_poll()

    def _exec_events_vk_or_none(self):
        """执行事件频道可用的 VK 客户端，或 None。

        _vk() 只构造客户端对象；连接是惰性的，所以不可达的服务端也会返回
        一个。要 ping 它——频道选择必须反映可达性，而不是配置。

        非 VK 传输且没有显式 VK 配置时整步跳过（不建 client、不 ping），
        避免连接未配置的 VK 服务。
        """
        transport_name = str(getattr(self.client, "transport_name", "valkey") or "valkey").lower()
        if (transport_name not in ("valkey", "", "default")
                and not getattr(self.client, "_vk_explicit", True)):
            return None
        try:
            client = self.client._vk()
            if client is None:
                return None
            client.ping()
            return client
        except Exception:
            return None

    def _event_loop_vk(self, vk_client):
        """订阅按账户划分的 VK 频道，直到账户变化或连接断开，然后
        返回以便重新选择。"""
        from ..exec_events import (
            order_channel,
            trade_channel,
            order_error_channel,
            cancel_error_channel,
        )

        account_id = str(self.client.account_id or "")
        pubsub = None
        try:
            pubsub = vk_client.pubsub(ignore_subscribe_messages=True)
            pubsub.subscribe(
                order_channel(account_id),
                trade_channel(account_id),
                order_error_channel(account_id),
                cancel_error_channel(account_id),
            )
            # 真正订阅上了——释放 start() 的有限等待（#247）。
            self._event_ready.set()
            while self._event_running:
                if str(self.client.account_id or "") != account_id:
                    return  # 账户变了 -> 重连并重新订阅
                message = pubsub.get_message(timeout=1.0)
                if not message or message.get("type") != "message":
                    continue
                self._dispatch_event(message.get("data"))
        except Exception:
            time.sleep(1.0)
        finally:
            try:
                if pubsub is not None:
                    pubsub.close()
            except Exception:
                pass

    def _dispatch_event(self, raw):
        """接受原始 bytes/str（VK 发布/订阅）或已解码的 dict。

        推送通道自己完成 msgpack/json 解码，所以交过来的是 dict——str(dict)
        不是合法 JSON，会在这里被静默丢弃。
        """
        callback = self.callback
        if callback is None:
            return
        if isinstance(raw, dict):
            event = raw
        else:
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                event = json.loads(text)
            except Exception:
                return
        if not isinstance(event, dict):
            return
        # 放行超时的屏障, 再决定这条事件是直通还是暂存 (issue #51)。
        try:
            self._sweep_order_barriers()
            if event.get("event_type") in ("order", "trade", "order_error", "cancel_error") and self._hold_if_pending(event):
                return
        except Exception:
            pass  # 屏障故障绝不能吞掉事件
        self._deliver_event(event)

    def _deliver_event(self, event):
        callback = self.callback
        if callback is None:
            return
        account_id = str(event.get("account_id") or self.client.account_id or "")
        try:
            event_type = event.get("event_type")
            if event_type == "trade":
                callback.on_stock_trade(self._trade_from_dict(account_id, event))
            elif event_type == "order":
                callback.on_stock_order(self._order_from_dict(account_id, event))
            elif event_type == "order_error":
                _sysid = str(event.get("order_sys_id") or "")
                callback.on_order_error(
                    CompatObject(
                        # xttype.XtOrderError 同时点名两者，而 account_id 在本
                        # 方法开头已经解析过了。
                        account_id=account_id,
                        account_type=self._account_type_value(event),
                        error_id=event.get("error_id"),
                        error_msg=event.get("error_msg") or "",
                        order_sysid=_sysid,       # MiniQMT 规范名 (issue #65)
                        order_sys_id=_sysid,      # 兼容别名
                        # order_id 必须和 on_stock_order/order_stock 同型
                        # (OrderId int 子类)，否则调用方拿到的废单号对不上
                        # 下单返回值，也没法拿它撤单 (#363)。
                        order_id=self._order_object_id(_sysid),
                        stock_code=event.get("stock_code") or "",
                        order_remark=str(
                            event.get("order_remark") or event.get("remark")
                            or event.get("user_order_id") or ""
                        ),
                        strategy_name=str(event.get("strategy_name") or ""),
                        status=_safe_int(event.get("status", event.get("order_status")), 0),
                    )
                )
            elif event_type == "cancel_error":
                _sysid = str(event.get("order_sys_id") or "")
                callback.on_cancel_error(
                    CompatObject(
                        account_id=account_id,
                        account_type=self._account_type_value(event),
                        market=_market_of(event.get("stock_code")),
                        error_id=event.get("error_id"),
                        error_msg=event.get("error_msg") or "",
                        order_sysid=_sysid,       # MiniQMT 规范名 (issue #65)
                        order_sys_id=_sysid,
                        order_id=self._order_object_id(_sysid),  # 同 #363
                        stock_code=event.get("stock_code") or "",
                        order_remark=str(
                            event.get("order_remark") or event.get("remark")
                            or event.get("user_order_id") or ""
                        ),
                    )
                )
        except Exception:
            # 业务回调异常不能打崩事件线程，但必须留痕（issue: 静默吞错）。
            log.exception(
                "用户回调执行失败 event_type=%s account=%s",
                event.get("event_type"),
                account_id,
            )

    def run_forever(self):
        while True:
            time.sleep(3600)

    def query_stock_asset(self, account):
        account_id = _account_id(account, self.client.account_id)
        try:
            data = self.client.call("query_stock_asset", _with_account_type({"account_id": account_id}, account),
                                    account_id=account_id) or {}
        except Exception:
            # #243：默认让失败透出。只有显式开启 account_cache_fallback，并且
            # 快照带时间且足够新时，才从缓存作答——届时日志里会说明这一点。
            if self._account_cache_usable(account_id, "query_stock_asset") is None:
                raise
            data = self._cached_asset(account_id)
            if not data:
                raise
        if (
            data.get("cash") is None
            and data.get("total_asset") is None
            and self._account_cache_usable(account_id, "query_stock_asset(empty)") is not None
        ):
            data = self._cached_asset(account_id) or data
        fetch_balance = _safe_float(data.get("fetch_balance"), None)
        cash = data.get("cash")
        total_asset = data.get("total_asset")
        frozen_cash = data.get("frozen_cash")
        market_value = data.get("market_value")
        if market_value is None and cash is not None and total_asset is not None:
            # total_asset = cash(可用) + frozen_cash + market_value。旧服务端
            # 既不发 frozen_cash 也不发 market_value；不扣 frozen_cash 去推导会
            # 把市值高估一个冻结金额，所以只要服务端给了就减掉它。
            market_value = _safe_float(total_asset) - _safe_float(cash)
            if frozen_cash is not None:
                market_value -= _safe_float(frozen_cash)
        return CompatObject(
            account_id=account_id,
            # xttype.XtAsset 携带它。#133 给 order/trade/position 加了
            # account_type；资产对象被漏掉了。
            account_type=self._account_type_value(),
            cash=_safe_float(cash, 0.0) if cash is not None else None,
            available_cash=_safe_float(cash, 0.0) if cash is not None else None,
            fetch_balance=fetch_balance,
            m_dFetchBalance=fetch_balance,
            # MiniQMT 的 XtAsset 总是暴露 frozen_cash，所以默认 0.0 而不是
            # None：调用方会拿它做算术。
            frozen_cash=_safe_float(frozen_cash, 0.0) if frozen_cash is not None else 0.0,
            total_asset=_safe_float(total_asset, 0.0) if total_asset is not None else None,
            market_value=_safe_float(market_value, 0.0) if market_value is not None else 0.0,
            # ===== 原生 xtquant 字段名别名（兼容 m_ 前缀访问）=====
            m_strAccountID=account_id,
            m_nAccountType=self._account_type_value(),
            m_dCash=_safe_float(cash, 0.0) if cash is not None else None,
            m_dAvailableCash=_safe_float(cash, 0.0) if cash is not None else None,
            m_dFrozenCash=_safe_float(frozen_cash, 0.0) if frozen_cash is not None else 0.0,
            m_dTotalAsset=_safe_float(total_asset, 0.0) if total_asset is not None else None,
            m_dMarketValue=_safe_float(market_value, 0.0) if market_value is not None else 0.0,
        )

    def query_secu_account(self, account):
        """query_stock_asset 的别名（#406）。

        不在 xtquant 公开文档里，但光大 2.1.29 终端在下单校验与账户会话探测
        链上会按属性名回调 trader 对象的 query_secu_account；缺这个属性时
        AttributeError 直接把当前操作打断（实盘下单被迫人工兜底、清算后每
        5 分钟一条报错）。账户信息探针要的就是这份资产答案
        （cash / frozen / market_value / total_asset）。
        """
        return self.query_stock_asset(account)

    def query_secu_account_async(self, account, callback=None):
        return self._async_query(self.query_secu_account, account, callback)

    def _position_object(self, account_id, item):
        volume = _safe_int(item.get("volume"))
        available = _safe_int(item.get("available", item.get("can_use_volume")))
        cost = _safe_float(item.get("cost", item.get("avg_price")))
        price = _safe_float(item.get("price", item.get("last_price")), cost)
        stock_code = str(item.get("stock_code") or "")
        stock_name = str(item.get("stock_name") or "")
        market_value = item.get("market_value")
        if market_value is None:
            market_value = price * volume
        return CompatObject(
            # 以前硬编码 2（SECURITY_ACCOUNT），信用账户上就是错的 —— 和 #103
            # 报的 on_account_status 同一类。现在跟服务端说的走。
            account_type=self._account_type_value(item),
            account_id=account_id,
            stock_code=stock_code,
            stock_name=stock_name,
            volume=volume,
            can_use_volume=available,
            enable_amount=available,
            available_amount=available,
            avg_price=cost,
            price=price,
            open_price=_safe_float(item.get("open_price"), cost),
            cost_price=cost,
            market_value=_safe_float(market_value, 0.0),
            frozen_volume=_safe_int(item.get("frozen_volume")),
            on_road_volume=_safe_int(item.get("on_road_volume")),
            yesterday_volume=_safe_int(item.get("yesterday_volume"), volume),
            direction=_safe_int(item.get("direction"), 48),
            # ===== 原生 xtquant 字段名别名（兼容 m_ 前缀访问）=====
            m_strAccountID=account_id,
            m_strStockCode=stock_code,
            m_strStockName=stock_name,
            m_nVolume=volume,
            m_nCanUseVolume=available,
            m_nCanUseVol=available,
            m_nEnableAmount=available,
            m_dOpenPrice=_safe_float(item.get("open_price"), cost),
            m_dAvgPrice=cost,
            m_dLastPrice=price,
            m_dMarketValue=_safe_float(market_value, 0.0),
            m_nFrozenVolume=_safe_int(item.get("frozen_volume")),
            m_nOnRoadVolume=_safe_int(item.get("on_road_volume")),
            m_nYesterdayVolume=_safe_int(item.get("yesterday_volume"), volume),
            m_nDirection=_safe_int(item.get("direction"), 48),
        )

    @staticmethod
    def _position_items(data):
        if isinstance(data, dict):
            return list(data.values())
        return _as_list(data)

    def query_stock_positions(self, account):
        account_id = _account_id(account, self.client.account_id)
        try:
            data = self.client.call("query_stock_positions", _with_account_type({"account_id": account_id}, account),
                                    account_id=account_id) or {}
        except Exception:
            if self._account_cache_usable(account_id, "query_stock_positions") is None:
                raise
            data = self._cached_positions(account_id)
            if not data:
                raise
        return [self._position_object(account_id, item) for item in self._position_items(data)]

    def query_position_statistics(self, account):
        """日内持仓统计（期货），对应 MiniQMT 的 ``query_position_statistics``。

        返回 :class:`XtPositionStatistics` 风格的 :class:`CompatObject` 列表。
        服务端通过 ``get_trade_detail_data(..., "POSITION_STATISTICS")`` 查询。
        """
        account_id = _account_id(account, self.client.account_id)
        data = self.client.call(
            "query_position_statistics",
            _with_account_type({"account_id": account_id}, account),
            account_id=account_id,
        ) or {}
        return [self._position_statistics_object(account_id, item) for item in _as_list(data)]

    def _position_statistics_object(self, account_id, item):
        return CompatObject(
            account_id=account_id,
            exchange_id=str(item.get("exchange_id") or ""),
            exchange_name=str(item.get("exchange_name") or ""),
            product_id=str(item.get("product_id") or ""),
            instrument_id=str(item.get("instrument_id") or ""),
            instrument_name=str(item.get("instrument_name") or ""),
            stock_code=str(item.get("stock_code") or ""),
            direction=_safe_int(item.get("direction"), 0),
            hedge_flag=_safe_int(item.get("hedge_flag"), 0),
            position=_safe_int(item.get("position"), 0),
            yesterday_position=_safe_int(item.get("yesterday_position"), 0),
            today_position=_safe_int(item.get("today_position"), 0),
            can_close_vol=_safe_int(item.get("can_close_vol"), 0),
            position_cost=_safe_float(item.get("position_cost"), None),
            avg_price=_safe_float(item.get("avg_price"), None),
            position_profit=_safe_float(item.get("position_profit"), None),
            float_profit=_safe_float(item.get("float_profit"), None),
            open_price=_safe_float(item.get("open_price"), None),
            used_margin=_safe_float(item.get("used_margin"), None),
            used_commission=_safe_float(item.get("used_commission"), None),
            frozen_margin=_safe_float(item.get("frozen_margin"), None),
            frozen_commission=_safe_float(item.get("frozen_commission"), None),
            instrument_value=_safe_float(item.get("instrument_value"), None),
            open_times=_safe_int(item.get("open_times"), 0),
            open_volume=_safe_int(item.get("open_volume"), 0),
            cancel_times=_safe_int(item.get("cancel_times"), 0),
            last_price=_safe_float(item.get("last_price"), None),
            rise_ratio=_safe_float(item.get("rise_ratio"), None),
            product_name=str(item.get("product_name") or ""),
            royalty=_safe_float(item.get("royalty"), None),
            expire_date=str(item.get("expire_date") or ""),
            assest_weight=_safe_float(item.get("assest_weight"), None),
            increase_by_settlement=_safe_float(item.get("increase_by_settlement"), None),
            margin_ratio=_safe_float(item.get("margin_ratio"), None),
            float_profit_divide_by_used_margin=_safe_float(
                item.get("float_profit_divide_by_used_margin"), None
            ),
            float_profit_divide_by_balance=_safe_float(
                item.get("float_profit_divide_by_balance"), None
            ),
            today_profit_loss=_safe_float(item.get("today_profit_loss"), None),
            yesterday_init_position=_safe_int(item.get("yesterday_init_position"), 0),
            frozen_royalty=_safe_float(item.get("frozen_royalty"), None),
            today_close_profit_loss=_safe_float(item.get("today_close_profit_loss"), None),
            close_profit=_safe_float(item.get("close_profit"), None),
            ft_product_name=str(item.get("ft_product_name") or ""),
            open_cost=_safe_float(item.get("open_cost"), None),
            # ===== 原生 xtquant 字段名别名（m_ 前缀访问）=====
            m_strAccountID=account_id,
            m_strStockCode=str(item.get("stock_code") or ""),
            m_strExchangeID=str(item.get("exchange_id") or ""),
            m_strExchangeName=str(item.get("exchange_name") or ""),
            m_strProductID=str(item.get("product_id") or ""),
            m_strInstrumentID=str(item.get("instrument_id") or ""),
            m_strInstrumentName=str(item.get("instrument_name") or ""),
            m_nDirection=_safe_int(item.get("direction"), 0),
            m_nHedgeFlag=_safe_int(item.get("hedge_flag"), 0),
            m_nPosition=_safe_int(item.get("position"), 0),
            m_nYestodayPosition=_safe_int(item.get("yesterday_position"), 0),
            m_nTodayPosition=_safe_int(item.get("today_position"), 0),
            m_nCanCloseVol=_safe_int(item.get("can_close_vol"), 0),
            m_dPositionCost=_safe_float(item.get("position_cost"), None),
            m_dAvgPrice=_safe_float(item.get("avg_price"), None),
            m_dPositionProfit=_safe_float(item.get("position_profit"), None),
            m_dFloatProfit=_safe_float(item.get("float_profit"), None),
            m_dOpenPrice=_safe_float(item.get("open_price"), None),
            m_dUsedMargin=_safe_float(item.get("used_margin"), None),
            m_dUsedCommission=_safe_float(item.get("used_commission"), None),
            m_dFrozenMargin=_safe_float(item.get("frozen_margin"), None),
            m_dFrozenCommission=_safe_float(item.get("frozen_commission"), None),
            m_dInstrumentValue=_safe_float(item.get("instrument_value"), None),
            m_nOpenTimes=_safe_int(item.get("open_times"), 0),
            m_nOpenVolume=_safe_int(item.get("open_volume"), 0),
            m_nCancelTimes=_safe_int(item.get("cancel_times"), 0),
            m_dLastPrice=_safe_float(item.get("last_price"), None),
            m_dRiseRatio=_safe_float(item.get("rise_ratio"), None),
            m_strProductName=str(item.get("product_name") or ""),
            m_dRoyalty=_safe_float(item.get("royalty"), None),
            m_strExpireDate=str(item.get("expire_date") or ""),
            m_dAssestWeight=_safe_float(item.get("assest_weight"), None),
            m_dIncreaseBySettlement=_safe_float(item.get("increase_by_settlement"), None),
            m_dMarginRatio=_safe_float(item.get("margin_ratio"), None),
            m_dFloatProfitDivideByUsedMargin=_safe_float(
                item.get("float_profit_divide_by_used_margin"), None
            ),
            m_dFloatProfitDivideByBalance=_safe_float(
                item.get("float_profit_divide_by_balance"), None
            ),
            m_dTodayProfitLoss=_safe_float(item.get("today_profit_loss"), None),
            m_nYestodayInitPosition=_safe_int(item.get("yesterday_init_position"), 0),
            m_dFrozenRoyalty=_safe_float(item.get("frozen_royalty"), None),
            m_dTodayCloseProfitLoss=_safe_float(item.get("today_close_profit_loss"), None),
            m_dCloseProfit=_safe_float(item.get("close_profit"), None),
            m_strFtProductName=str(item.get("ft_product_name") or ""),
            m_dOpenCost=_safe_float(item.get("open_cost"), None),
        )

    def query_stock_position(self, account, stock_code):
        account_id = _account_id(account, self.client.account_id)
        try:
            data = self.client.call(
                "query_stock_position",
                _with_account_type({"account_id": account_id, "stock_code": stock_code}, account),
                account_id=account_id,
            )
        except Exception:
            if self._account_cache_usable(account_id, "query_stock_position") is None:
                raise
            normalized = str(stock_code or "").strip().upper()
            data = None
            for code, item in self._cached_positions(account_id).items():
                if str(code).upper() == normalized or str(code).split(".", 1)[0].upper() == normalized:
                    data = item
                    break
            if data is None:
                raise
        if not data:
            return None
        return [
            self._position_object(account_id, item)
            for item in [data]
        ][0]

    def query_stock_orders(self, account, cancelable_only=False, strategy_name=""):
        # strategy_name 默认 ""（返回全部）：与服务端一致，避免下单用的策略名
        # 与查询默认值不匹配导致委托查不到（strategy_name 陷阱）。
        account_id = _account_id(account, self.client.account_id)
        data = self.client.call(
            "query_stock_orders",
            _with_account_type({
                "account_id": account_id,
                "cancelable_only": bool(cancelable_only),
                "strategy_name": strategy_name,
            }, account),
            account_id=account_id,
        ) or []
        return [self._order_from_dict(account_id, item) for item in _as_list(data)]

    def query_stock_order(self, account, order_id):
        order_id = str(order_id or "")
        for order in self.query_stock_orders(account, cancelable_only=False):
            if str(order.order_id) == order_id or str(order.order_sysid) == order_id:
                return order
        return None

    def query_stock_trades(self, account, strategy_name=""):
        # 默认 "" = 查询账户全部成交 (与服务端 _handle_query_trades 一致)。
        # 旧默认 "bigqmt_signal_trader" 会过滤掉其他策略名的成交;
        # 按策略过滤时由调用方显式传入。
        account_id = _account_id(account, self.client.account_id)
        data = self.client.call(
            "query_stock_trades",
            _with_account_type({"account_id": account_id, "strategy_name": strategy_name}, account),
            account_id=account_id,
        ) or []
        return [self._trade_from_dict(account_id, item) for item in _as_list(data)]

    def describe_trade_detail_fields(self, account, detail_types=None):
        """QMT 自己的 ORDER / DEAL 行携带哪些属性。只有名字。

        调试辅助，不属于 MiniQMT：当某个字段返回为空时，它说明是终端没提供，
        还是桥接层没有转发。这两者从客户端看完全一样，而每次排查都要部署加重启
        （#113、#130、#133）。

            xt_trader.describe_trade_detail_fields(account)
            -> {'ORDER': {'rows': 15, 'attributes': [...], 'error': ''}, ...}
        """
        account_id = _account_id(account, self.client.account_id)
        params = _with_account_type({"account_id": account_id}, account)
        if detail_types:
            params["detail_types"] = list(detail_types)
        return self.client.call("describe_trade_detail_fields", params,
                                account_id=account_id) or {}

    def reload_deployment(self, reason="", account=None):
        """重新导入已部署的包并重跑 init，无需重启。

        重载 **排期** 完成就立即返回——它在下一个 adjust tick 执行，因为执行重载
        会让 RPC 服务停止应答本请求。结果请轮询 reload_status()（或
        get_deployment_info()）。

        会刷新 bigqmt_signal_trader/ 下的所有内容。它无法刷新
        bigqmt_signal_trader_strategy.py 或 BIGQMT_VK_DRYRUN 入口——那些由
        QMT 执行，而模块无法重载自己正在其中运行的那一个。那边的改动仍需重启
        策略。
        """
        account_id = _account_id(account, self.client.account_id)
        return self.client.call("reload_deployment", {"reason": str(reason or "")},
                                account_id=account_id) or {}

    def reload_status(self, account=None):
        """最近一次 reload_deployment 的结果，或仍在等待中的部分。"""
        account_id = _account_id(account, self.client.account_id)
        return self.client.call("reload_status", {},
                                account_id=account_id) or {}

    def query_execution_snapshot(
        self,
        account,
        order_strategy_name="bigqmt_signal_trader",
        trade_strategy_name="",
    ):
        """用一次 RPC 往返查询委托与账户级成交。"""
        account_id = _account_id(account, self.client.account_id)
        data = self.client.call(
            "query_execution_snapshot",
            _with_account_type({
                "account_id": account_id,
                "order_strategy_name": order_strategy_name,
                "trade_strategy_name": trade_strategy_name,
            }, account),
            account_id=account_id,
        ) or {}
        result = dict(data) if isinstance(data, dict) else {}
        result["orders"] = [
            self._order_from_dict(account_id, item)
            for item in _as_list(result.get("orders"))
        ]
        result["trades"] = [
            self._trade_from_dict(account_id, item)
            for item in _as_list(result.get("trades"))
        ]
        return result

    def order_stock(
        self,
        account,
        stock_code,
        order_type,
        order_volume,
        price_type,
        price,
        strategy_name,
        order_remark,
    ):
        data = self.order_stock_result(
            account, stock_code, order_type, order_volume, price_type,
            price, strategy_name, order_remark,
        )
        return self._order_id(data.get("order_sys_id"))

    def _order_id(self, order_sys_id):
        """MiniQMT 的返回约定：正整数，失败时 -1。

        大 QMT 只有券商的合同编号字符串，所以 OrderId 两者都带（问题 #113）。
        提交本身失败时服务端发来的是 **字符串** "-1"，而它过去会被原样返回
        ——为真、且永远不等于 -1，于是被拒的委托读成了成功。
        """
        text = str(order_sys_id or "").strip()
        if not text or text == "-1":
            return -1
        order_id = OrderId(text)
        self._remember_order_id(order_id)
        return order_id

    def _order_object_id(self, order_sys_id):
        """XtOrder / XtTrade 的 ``order_id``：int，空的保持为空。

        与 order_stock 的返回值不同，这里没有 -1——查询结果要么有 id，要么没有。
        """
        text = str(order_sys_id or "").strip()
        if not text:
            return OrderId("")
        order_id = OrderId(text)
        self._remember_order_id(order_id)
        return order_id

    def _remember_order_id(self, order_id):
        """保留 int -> 合同编号，使往返一趟之后撤单仍可用。

        把 id 存进 JSON 或数据库的调用方拿回来的是纯 int，丢了字符串那一半。
        有界：这是便利，不是账本。
        """
        sys_id = getattr(order_id, "order_sys_id", "")
        if not sys_id or str(int(order_id)) == sys_id:
            return                       # 无需记忆：两者一致
        table = self._order_sys_ids
        table[int(order_id)] = sys_id
        while len(table) > _ORDER_ID_MEMORY:
            table.popitem(last=False)

    def _resolve_order_sys_id(self, value):
        """调用方传给撤单的那个东西对应的券商字符串。"""
        carried = getattr(value, "order_sys_id", None)
        if carried:
            return str(carried)
        if isinstance(value, int) and not isinstance(value, bool):
            remembered = self._order_sys_ids.get(int(value))
            if remembered:
                return remembered
        return order_sys_id_of(value)

    def order_stock_result(
        self, account, stock_code, order_type, order_volume, price_type,
        price, strategy_name, order_remark, wait_settlement=True,
    ):
        """通过 RPC 提交一笔委托。

        ``wait_settlement=False`` 告诉服务端在 passorder 返回时就回复，而不是
        压着回复等 QMT 分配订单号。异步路径用它；订单号随后通过 order_callback
        到达（问题 #50）。
        """
        account_id = _account_id(account, self.client.account_id)
        user_order_id = str(order_remark or "").strip()
        if not user_order_id:
            user_order_id = "bqrpc:%s:%s" % (int(time.time() * 1000), uuid.uuid4().hex[:10])
        payload = _with_account_type({
            "account_id": account_id,
            "stock_code": stock_code,
            "order_type": order_type,
            "order_volume": order_volume,
            "price_type": price_type,
            "price": price,
            "strategy_name": strategy_name,
            "order_remark": user_order_id,
        }, account)
        if not wait_settlement:
            payload["wait_settlement"] = False
        tracked = getattr(self.client, "call_tracked", None)
        if tracked is None:
            # 无法自报请求的客户端（测试替身）：#303 之前的契约，超时确实未知。
            try:
                return self.client.call("order_stock", payload, account_id=account_id) or {}
            except TimeoutError as exc:
                raise TimeoutError(
                    "order_stock RPC 超时；user_order_id=%s。重试前请先查询委托/成交，避免重复下单。%s"
                    % (user_order_id, exc)
                )
        request_id = uuid.uuid4().hex
        try:
            return tracked("order_stock", payload, account_id=account_id,
                           request_id=request_id) or {}
        except TimeoutError as exc:
            return self._order_stock_after_timeout(request_id, account_id, user_order_id, exc)

    # order_stock 超时之后：继续向服务端追问结果的时长与频率。覆盖服务端自己的
    # 结算等待（order_settle_timeout_seconds，3s）并留有余量。
    ORDER_TIMEOUT_FOLLOWUP_SECONDS = 5.0
    ORDER_TIMEOUT_FOLLOWUP_INTERVAL_SECONDS = 0.5

    def _order_stock_after_timeout(self, request_id, account_id, user_order_id, exc):
        """把“超时、状态未知”变成一个答案（#303）。

        突发时桥接层逐笔执行委托，所以一个请求可能超出调用方的耐心。服务端把每个
        委托请求的结果保留十分钟，``get_request_outcome`` 在监听线程上读取它——
        即使 adjust 线程忙也能到达。

            settled     我们错过的回复：当作它已到达一样返回
            refused     分派前已过期：**没有** 下单
            unknown     从未被取出：取出时会被拒绝（已过期），所以同样
                        **没有** 下单
            dispatched  passorder 已执行，订单号仍在查：再追问几秒，然后如实说明

        没有该方法（早于 #303）的服务端会让查询失败；那就落到旧消息，它对
        “不知道”是诚实的。
        """
        deadline = time.time() + float(self.ORDER_TIMEOUT_FOLLOWUP_SECONDS)
        last_state = None
        while True:
            try:
                outcome = self.client.call(
                    "get_request_outcome", {"request_id": request_id},
                    account_id=account_id, timeout_seconds=2.0) or {}
            except Exception:
                outcome = None
            if not isinstance(outcome, dict) or "state" not in outcome:
                break
            last_state = str(outcome.get("state") or "")
            if last_state == "settled":
                response = outcome.get("response") or {}
                if not response.get("ok"):
                    raise RpcServerRepliedError(
                        response.get("error") or "大 QMT RPC 调用失败: order_stock")
                server_error = str(response.get("server_error") or "")
                if server_error:
                    raise RpcServerRepliedError(
                        "大 QMT order_stock server_error: %s" % server_error)
                return _restore_jsonable(response.get("data")) or {}
            if last_state in ("refused", "unknown"):
                raise TimeoutError(
                    "order_stock RPC 超时；user_order_id=%s。桥接层未下出"
                    "这笔委托（分派前%s）：可以安全重试，最好降低并发或加长超时"
                    "——委托在 QMT 策略线程上逐笔执行。%s"
                    % (user_order_id,
                       "已过期被拒" if last_state == "refused" else "从未被取出",
                       exc))
            if time.time() >= deadline:
                break
            time.sleep(self.ORDER_TIMEOUT_FOLLOWUP_INTERVAL_SECONDS)
        if last_state in ("dispatched", "dispatching"):
            raise TimeoutError(
                "order_stock RPC 超时；user_order_id=%s。这笔委托的 passorder "
                "已执行，但我们停止等待时 QMT 还没分配订单号：它是活的。"
                "重试前请按备注找到它，否则重试就是重复下单。%s"
                % (user_order_id, exc))
        raise TimeoutError(
            "order_stock RPC 超时；user_order_id=%s。重试前请先查询委托/成交，避免重复下单。%s"
            % (user_order_id, exc)
        )

    def _async_order_worker(self):
        """排空已排队的异步委托；自身从不触发用户回调。

        单个工作线程而不是线程池：服务端本来就在 QMT 的 adjust 线程上串行处理
        委托 RPC，这里的并发收益很小，而串行化能让结果单元按提交顺序入队。
        回调在回调工作线程上运行，所以慢的用户回调——或等待迟到订单号的有限
        等待——永远不会挡住下一次提交（问题 #181）。单笔委托时可省下回调的
        成本；有积压时下面的批量路径还能省下往返。
        """
        while True:
            job = self._async_order_queue.get()
            if job is None:          # 关闭哨兵
                self._async_order_queue.task_done()
                return
            jobs = [job]
            stopping = False
            # 把已经在等的都取走。N 笔委托一次 RPC 而不是 N 次：否则积压会在
            # 往返上串行化（问题 #181）。这里不做任何等待——队列里只有一个任务
            # 时仍走单笔路径。
            while len(jobs) < self.ASYNC_BATCH_MAX:
                try:
                    extra = self._async_order_queue.get_nowait()
                except _queue.Empty:
                    break
                if extra is None:
                    stopping = True      # 本批之后再停，而不是改为现在停
                    self._async_order_queue.task_done()
                    break
                jobs.append(extra)
            try:
                self._submit_async_jobs(jobs)
            except Exception:
                # 工作线程一死，之后所有异步委托都会跟着丢。
                log.exception("异步委托提交失败 jobs=%d", len(jobs))
            finally:
                for _ in jobs:
                    self._async_order_queue.task_done()
            if stopping:
                return

    def _async_callback_worker(self):
        """按入队（= 提交）顺序串行触发结果单元。

        用户回调在这里运行，而不是在提交工作线程上。#51 的屏障释放在同一个单元
        里随行，所以顺序契约——一笔委托的 async_response 先于它的 order/trade
        事件——与全部在单线程上运行时完全一致。
        """
        while True:
            unit = self._async_callback_queue.get()
            try:
                if unit is None:      # 关闭哨兵
                    return
                self._fire_async_outcome(unit)
            except Exception:
                # 分发线程若死掉，之后每个回调和每个已布防的屏障都会被搁浅，
                # 所以它绝不能死。
                log.exception("异步回调分发失败 seq=%s",
                              unit.get("seq") if isinstance(unit, dict) else "?")
            finally:
                self._async_callback_queue.task_done()

    def _ensure_async_order_worker(self):
        with self._async_order_lock:
            if self._async_callback_thread is None or not self._async_callback_thread.is_alive():
                self._async_callback_thread = threading.Thread(
                    target=self._async_callback_worker,
                    name="bigqmt-async-callback", daemon=True,
                )
                self._async_callback_thread.start()
            if self._async_order_thread is not None and self._async_order_thread.is_alive():
                return
            thread = threading.Thread(
                target=self._async_order_worker, name="bigqmt-async-order", daemon=True
            )
            self._async_order_thread = thread
            thread.start()

    def _register_exit_drain(self):
        """atexit 钩子，只注册一次：一个入队后立刻退出的“发了就不管”脚本，
        不能静默丢掉已排队的委托（问题 #156）。"""
        with self._async_order_lock:
            if getattr(self, "_exit_drain_registered", False):
                return
            self._exit_drain_registered = True
        import atexit
        atexit.register(self._drain_async_orders_on_exit)

    def _drain_async_orders_on_exit(self):
        """在 stop()/进程退出时尽力冲刷已排队的异步委托。

        异步工作线程是守护线程：入队后立刻退出的脚本会把它在队列中途杀掉，第一
        笔之后的所有委托无声丢失（问题 #156：“循环下单只有第一条成功，加 sleep
        才正常”——sleep 的作用是让进程活着；实盘复现为 1/3 对 3/3 到达 QMT）。
        先排空队列，再给已布防的屏障一个有界时刻，使在途回复能触发回调。
        从不抛异常：它在解释器退出和 stop() 内部运行。
        """
        try:
            self.wait_async_orders(timeout=self.ASYNC_EXIT_DRAIN_SECONDS)
        except Exception:
            pass
        barrier_lock = getattr(self, "_async_barrier_lock", None)
        if barrier_lock is None:
            return
        deadline = time.time() + self.ASYNC_EXIT_CALLBACK_GRACE_SECONDS
        try:
            while time.time() < deadline:
                with barrier_lock:
                    if not getattr(self, "_async_barrier", None):
                        return
                time.sleep(0.05)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # 异步撤单——镜像异步委托的工作队列模式。
    # cancel_order_stock_async 过去每笔撤单都阻塞在 RPC 上；现在它入队后立即
    # 返回。工作线程排空队列，并把积压合并成一次 cancel_orders_batch RPC。
    # ------------------------------------------------------------------

    def _async_cancel_worker(self):
        """排空已排队的异步撤单；有积压时合并成批。"""
        while True:
            job = self._async_cancel_queue.get()
            if job is None:
                self._async_cancel_queue.task_done()
                return
            jobs = [job]
            stopping = False
            while len(jobs) < self.ASYNC_CANCEL_BATCH_MAX:
                try:
                    extra = self._async_cancel_queue.get_nowait()
                except _queue.Empty:
                    break
                if extra is None:
                    stopping = True
                    self._async_cancel_queue.task_done()
                    break
                jobs.append(extra)
            try:
                self._submit_async_cancel_jobs(jobs)
            except Exception:
                log.exception("异步撤单提交失败 jobs=%d", len(jobs))
            finally:
                for _ in jobs:
                    self._async_cancel_queue.task_done()
            if stopping:
                return

    def _ensure_async_cancel_worker(self):
        with self._async_order_lock:
            if self._async_callback_thread is None or not self._async_callback_thread.is_alive():
                self._async_callback_thread = threading.Thread(
                    target=self._async_callback_worker,
                    name="bigqmt-async-callback", daemon=True,
                )
                self._async_callback_thread.start()
            if self._async_cancel_thread is not None and self._async_cancel_thread.is_alive():
                return
            thread = threading.Thread(
                target=self._async_cancel_worker,
                name="bigqmt-async-cancel", daemon=True,
            )
            self._async_cancel_thread = thread
            thread.start()

    def _submit_async_cancel_jobs(self, jobs):
        """逐笔提交撤单，或按账户合并成批。"""
        if len(jobs) < self.ASYNC_CANCEL_BATCH_MIN:
            self._submit_async_cancel_single(jobs[0])
            return
        groups = {}
        for job in jobs:
            seq, args, kwargs = job
            account_id = _account_id(args[0], self.client.account_id)
            # 按 id 和类型：同一股票账户下 STOCK 与 HUGANGTONG 的撤单在服务端
            # 是两本不同的账。
            groups.setdefault((account_id, _account_type_param(args[0])), []).append(job)
        for (account_id, _type), group in groups.items():
            if len(group) < self.ASYNC_CANCEL_BATCH_MIN:
                for job in group:
                    self._submit_async_cancel_single(job)
            else:
                self._submit_async_cancel_batch(account_id, group)

    def _submit_async_cancel_single(self, job):
        """在工作线程上执行一次撤单；把它的回调入队。"""
        seq, args, kwargs = job
        account = args[0]
        order_id = args[1] if len(args) > 1 else kwargs.get("order_id", "")
        market = args[2] if len(args) > 2 else kwargs.get("market", "")
        account_id = _account_id(account, self.client.account_id)
        try:
            data = self.client.call(
                "cancel_order_stock_sysid",
                _with_account_type({
                    "account_id": account_id,
                    "market": market,
                    "order_sysid": self._resolve_order_sys_id(order_id),
                }, account),
                account_id=account_id,
            ) or {}
            ok = bool(data.get("success", data))
        except Exception as exc:
            self._enqueue_async_outcome({
                "kind": "cancel_error", "seq": seq,
                "order_id": order_id, "market": market,
                "error_id": getattr(exc, "errno", 0),
                "error_msg": str(exc),
            })
            return
        self._enqueue_async_outcome({
            "kind": "cancel_response", "seq": seq,
            "order_id": order_id, "market": market,
            "success": ok,
        })

    def _submit_async_cancel_batch(self, account_id, group):
        """一次 RPC 撤 N 笔；每项一个回调。

        失败分类与委托批量相同（#195）：服务端 **拒绝** 的批量（以错误作答——
        处理器在逐项循环之前就抛异常，所以什么都没跑）或答空的批量，可以安全
        地退回逐笔重试；超时/传输失败意味着撤单可能正在执行，重试会造成重复
        撤单——此时按项报告“结果未知”。"""
        payload = []
        account = group[0][1][0] if group and group[0][1] else None
        for seq, args, kwargs in group:
            order_id = args[1] if len(args) > 1 else kwargs.get("order_id", "")
            market = args[2] if len(args) > 2 else kwargs.get("market", "")
            payload.append({
                "account_id": account_id,
                "order_sysid": self._resolve_order_sys_id(order_id),
                "market": market,
            })
        try:
            results = self.client.call(
                "cancel_order_stock_batch",
                _with_account_type({"account_id": account_id, "items": payload}, account),
                account_id=account_id,
            ) or []
        except RpcServerRepliedError as exc:
            log.warning("服务端拒绝批量撤销 %d 笔（%s）；正在逐笔提交",
                        len(group), exc)
            for job in group:
                try:
                    self._submit_async_cancel_single(job)
                except Exception:
                    log.exception("批量撤销被拒后，异步撤单仍然失败")
            return
        except Exception as exc:
            log.exception("批量撤销 %d 笔的结果未知；不会重新提交",
                          len(group))
            for seq, args, kwargs in group:
                order_id = args[1] if len(args) > 1 else kwargs.get("order_id", "")
                market = args[2] if len(args) > 2 else kwargs.get("market", "")
                self._enqueue_async_outcome({
                    "kind": "cancel_error", "seq": seq,
                    "order_id": order_id, "market": market,
                    "error_id": -4,
                    "error_msg": ("cancel batch outcome unknown (%s: %s); the "
                                  "cancels MAY BE RUNNING -- check the order "
                                  "status before retrying"
                                  % (exc.__class__.__name__, exc)),
                })
            return
        if not results:
            # 服务端为每项追加一条结果，所以什么都没回来意味着批量从未执行
            # ——而不是每笔撤单都失败了。退回逐笔，那本来也是会发生的结果。
            log.warning("批量撤销 %d 笔未返回结果；正在逐笔提交", len(group))
            for job in group:
                try:
                    self._submit_async_cancel_single(job)
                except Exception:
                    log.exception("批量撤销返回空结果后，异步撤单仍然失败")
            return
        by_index = {}
        for position, entry in enumerate(results):
            if isinstance(entry, dict):
                by_index[int(entry.get("index", position))] = entry
        for index, (seq, args, kwargs) in enumerate(group):
            order_id = args[1] if len(args) > 1 else kwargs.get("order_id", "")
            market = args[2] if len(args) > 2 else kwargs.get("market", "")
            entry = by_index.get(index) or {}
            if entry.get("success", False):
                self._enqueue_async_outcome({
                    "kind": "cancel_response", "seq": seq,
                    "order_id": order_id, "market": market,
                    "success": True,
                })
            else:
                self._enqueue_async_outcome({
                    "kind": "cancel_error", "seq": seq,
                    "order_id": order_id, "market": market,
                    "error_id": int(entry.get("code") or -1),
                    "error_msg": str(entry.get("error")
                                     or entry.get("message")
                                     or "cancel batch item failed"),
                })

    def cancel_order_stock_batch(self, account, cancels, timeout_seconds=None):
        """一次 RPC 撤 N 笔委托。

        *cancels* 里每一项是带 ``order_sysid``（或 ``order_sys_id`` /
        ``order_id``）以及可选 ``market`` 的 dict。返回逐项结果 dict 的列表。
        """
        account_id = _account_id(account, self.client.account_id)
        payload = []
        for item in cancels or []:
            entry = dict(item or {})
            entry.setdefault("account_id", account_id)
            payload.append(entry)
        params = _with_account_type({"account_id": account_id, "items": payload}, account)
        if timeout_seconds is None:
            timeout_seconds = max(
                float(getattr(self.client, "timeout_seconds",
                              DEFAULT_RPC_TIMEOUT_SECONDS)),
                2.0 + 0.5 * len(payload),
            )
        return self.client.call(
            "cancel_order_stock_batch",
            params,
            account_id=account_id,
            timeout_seconds=timeout_seconds,
        ) or []

    # ------------------------------------------------------------------
    # issue #51 A: 同一笔委托的 async_response 必须先于它的 order/trade 到达。
    #
    # 两条回调走的是不同线程和不同通道: async_response 在异步下单的工作线程上
    # 触发, order/trade 来自 VK pub/sub 监听线程。服务端在 order_callback
    # 里先推事件再回 RPC, 所以顺序颠倒是常态而非偶发。
    #
    # 做法是给「已提交但尚未收到 async_response」的委托设一道屏障: 它的
    # order/trade 事件先暂存, 等 response 触发后按到达顺序放行。延迟只加在
    # 异步下单这一条路径上——手工下单、同步下单、以及任何未登记的委托一律直通。
    # ------------------------------------------------------------------
    ASYNC_BARRIER_TIMEOUT_SECONDS = 10.0
    # response 触发前等屏障从暂存的委托事件里学到委托号的上限（issue #72）。
    # 委托号异步分配：推送通常比 RPC 应答快，几百毫秒内就能学到；超时则按
    # 原样发 response（order_id 回落 remark），不拖住回调。
    ASYNC_SYSID_WAIT_SECONDS = 2.0

    # 工作线程醒来时，只合并 **已经** 排队的任务（问题 #181）。绝不为凑批而等：
    # 单独一笔不能因为别的业务繁忙而变慢。2 是一次往返优于两次的最小积压量，
    # 500 是服务端对 submit_orders_batch 自己的上限。
    ASYNC_BATCH_MIN = 2
    ASYNC_BATCH_MAX = 500
    # stop()/进程退出时：等队列里已排队的 async 委托发完的上限，以及给
    # 在途 response 触发回调的宽限（issue #156）。
    ASYNC_EXIT_DRAIN_SECONDS = 5.0
    ASYNC_EXIT_CALLBACK_GRACE_SECONDS = 3.0
    # 异步撤单：与异步委托相同的入队并合批模式（问题 #50 应用于
    # cancel_order_stock_async）。一次 RPC 撤 N 笔而不是 N 次往返：15 笔撤单
    # 从约 30s 降到约 2s。
    ASYNC_CANCEL_BATCH_MIN = 2
    ASYNC_CANCEL_BATCH_MAX = 500

    def _order_barrier(self):
        barrier = getattr(self, "_async_barrier", None)
        if barrier is None:
            barrier = {}
            self._async_barrier = barrier
            self._async_barrier_lock = threading.Lock()
        return barrier

    @staticmethod
    def _async_remark(args, kwargs):
        """下单调用里的 order_remark —— 拿到 order_sys_id 之前唯一的关联键。"""
        return str(kwargs.get("order_remark") or (args[7] if len(args) > 7 else "") or "")

    def _arm_order_barrier(self, remark, seq):
        """登记一笔待响应的委托。remark 为空则不设屏障(无从关联)。"""
        if not remark:
            return
        self._order_barrier()
        with self._async_barrier_lock:
            # remark 不强制唯一(网格类策略常复用同一 remark)。同 remark 的上一笔
            # 可能还扣着暂存事件, 直接覆盖会把它们永久丢掉——丢事件比顺序错乱
            # 更糟, 所以接管旧 entry 并在锁外放行它的事件。
            superseded = self._async_barrier.pop(remark, None)
            self._async_barrier[remark] = {
                "seq": seq,
                "sys_ids": set(),
                "events": [],
                "deadline": time.time() + self.ASYNC_BARRIER_TIMEOUT_SECONDS,
            }
        for event in (superseded or {}).get("events", []):
            self._deliver_event(event)

    def _release_order_barrier(self, remark, seq=None):
        """response 已触发, 按到达顺序放行暂存的事件。"""
        if not remark:
            return
        self._order_barrier()
        with self._async_barrier_lock:
            entry = self._async_barrier.get(remark)
            if entry is None:
                return
            if seq is not None and entry["seq"] != seq:
                # 同 remark 的后一笔委托已接管屏障; 前一笔的 response 不该放它。
                return
            entry = self._async_barrier.pop(remark, None)
        for event in (entry or {}).get("events", []):
            self._deliver_event(event)

    def _sweep_order_barriers(self):
        """放行超时未收到 response 的委托。

        没有这一步, 一次失败的提交会把它的事件永久扣住——丢事件比顺序错乱更糟。
        """
        now = time.time()
        expired = []
        with self._async_barrier_lock:
            for remark, entry in list(self._async_barrier.items()):
                if now >= entry["deadline"]:
                    expired.append(self._async_barrier.pop(remark))
        for entry in expired:
            for event in entry.get("events", []):
                self._deliver_event(event)

    def _hold_if_pending(self, event):
        """属于待响应委托则暂存并返回 True, 否则返回 False 直通。"""
        barrier = self._order_barrier()
        if not barrier:
            return False
        remark = str(event.get("remark") or event.get("user_order_id") or "")
        sys_id = str(event.get("order_sys_id") or "")
        with self._async_barrier_lock:
            entry = barrier.get(remark) if remark else None
            if entry is None and sys_id:
                # 成交事件可能没有 remark; 用委托事件里学到的 order_sys_id 关联。
                for candidate in barrier.values():
                    if sys_id in candidate["sys_ids"]:
                        entry = candidate
                        break
            if entry is None:
                return False
            if sys_id:
                entry["sys_ids"].add(sys_id)
            entry["events"].append(event)
            return True

    @staticmethod
    def _async_job_fields(args, kwargs):
        """从两种调用约定之一取出 (account, stock_code, ...)。

        order_stock_async 原样转发 *args/**kwargs，所以一个任务可能带其中任一种。
        批量载荷需要把它们具名。
        """
        names = ("account", "stock_code", "order_type", "order_volume",
                 "price_type", "price", "strategy_name", "order_remark")
        out = {}
        for index, name in enumerate(names):
            if name in kwargs:
                out[name] = kwargs[name]
            elif len(args) > index:
                out[name] = args[index]
        return out

    def _submit_async_jobs(self, jobs):
        """提交单个任务或已排队的积压，按账户保持 seq 顺序。"""
        if len(jobs) < self.ASYNC_BATCH_MIN:
            seq, args, kwargs = jobs[0]
            self._submit_async_single(seq, args, kwargs)
            return
        # order_stock_batch 只接受一个 account_id，所以混合积压按账户拆开——把
        # 其余任务用第一个任务的账户提交，会把委托下到错误的账户上。账户内保持
        # seq 顺序；跨账户的顺序从来不是契约。
        groups = {}
        for job in jobs:
            fields = self._async_job_fields(job[1], job[2])
            account_id = _account_id(fields.get("account"), self.client.account_id)
            # 按 id 和类型（股票账户 id 上的港股通委托在服务端是另一本账）。
            key = (account_id, _account_type_param(fields.get("account")))
            groups.setdefault(key, []).append((job, fields))
        for (account_id, _type), group in groups.items():
            if len(group) < self.ASYNC_BATCH_MIN:
                for (seq, args, kwargs), _fields in group:
                    self._submit_async_single(seq, args, kwargs)
            else:
                self._submit_async_batch(account_id, group)

    def _submit_async_batch(self, account_id, group):
        """用一次 RPC 提交同一账户的积压，每个任务一个结果。

        每个任务都有意置 wait_settlement=False。这本来就是异步契约要求的
        （#69），同时也绕开批量处理器里一个潜在 bug：_handle_submit_order 把该
        标志默认为 True，并把每项的结算寄存在唯一的 _pending_settlement 槽位里，
        于是批量中只有最后一项能拿回它的订单号。

        回退，以及何时允许回退：结果为 **未知** 的批量（超时、连接断开）绝不能
        重新提交——服务端可能仍在执行它，重交会让委托翻倍（实盘：100 项的批量
        超过了 30s 超时，回退重交，最终落地 200 笔）。只有两种失败形态可以退回
        逐笔：服务端 **以错误作答**（处理器在逐项循环之前抛异常，所以什么都没
        跑）以及结果列表为空（处理器为每项追加一条，所以空意味着它从未执行）。
        """
        payload = []
        for (seq, args, kwargs), fields in group:
            item = {name: value for name, value in fields.items()
                    if name != "account" and value is not None}
            item["wait_settlement"] = False
            # 每项唯一的 signal_id，理由与单笔路径自行造一个相同（#190）。它
            # 还让“无备注”情形对早于幂等标志的服务端安全：批量标签回退到
            # signal_id，因此不同 id 不会在去重中相撞。显式 order_remark 仍然
            # 优先，并且仍以用户写的样子到达 QMT。
            # "rpc-<hex>"，字符级与 _handle_submit_order 造的一致，所以无备注的
            # 异步委托在 QMT 上显示的备注仍是 0.3.20 时的 "bqrpc:rpc-<hex>"——
            # 那个字符串在备注里可见，也是结算查找所匹配的东西（#152），因此它
            # 的形状不能随意漂移。
            item.setdefault("signal_id", "rpc-%s" % uuid.uuid4().hex)
            payload.append(item)
        try:
            # 用第一个任务的 StockAccount，而不是裸 id：order_stock_batch 会把
            # 它声明的类型一起发过去（港股通）。
            batch_account = (group[0][1] or {}).get("account") or account_id
            results = self.order_stock_batch(batch_account, payload,
                                             idempotent=False) or []
        except RpcServerRepliedError as exc:
            log.warning("服务端拒绝异步批量委托 %d 笔（%s）；正在逐笔提交",
                        len(group), exc)
            results = None
        except Exception as exc:
            # 超时 / 传输失败：批量去向未知。**不要** 重新提交——改为把每项报告
            # 为结果未知。消息必须说明委托可能是活的，因为它们确实可能是：失败
            # 就重试的调用方会重复下单。
            log.exception("异步批量委托 %d 笔的结果未知；不会重新提交",
                          len(group))
            for (seq, args, kwargs), fields in group:
                self._enqueue_batch_outcome(seq, fields, {
                    "success": False, "code": -4,
                    "error": ("batch outcome unknown (%s: %s); the orders MAY "
                              "BE LIVE -- query orders before retrying"
                              % (exc.__class__.__name__, exc)),
                })
            return
        if not results:
            if results is not None:
                # 服务端为每项追加一条结果，所以什么都没回来意味着批量从未执行
                # ——而不是每笔都失败了。在这里报告 N 个失败是最危险的读法：失败
                # 就重试的调用方会把它们全部再下一次。
                log.warning("异步批量委托 %d 笔未返回结果；正在逐笔提交",
                            len(group))
            for (seq, args, kwargs), _fields in group:
                try:
                    self._submit_async_single(seq, args, kwargs)
                except Exception:
                    log.exception("批量回退后，异步委托仍然失败 seq=%s", seq)
            return
        by_index = {}
        for position, entry in enumerate(results):
            if isinstance(entry, dict):
                by_index[int(entry.get("index", position))] = entry
        for index, ((seq, args, kwargs), fields) in enumerate(group):
            self._enqueue_batch_outcome(seq, fields, by_index.get(index))

    def _enqueue_batch_outcome(self, seq, fields, entry):
        """把批量结果中的一项转换成该任务的结果单元。

        批量项 **不做** 等待迟到订单号。对 N 项逐个串行等
        ASYNC_SYSID_WAIT_SECONDS 会抵消批量的意义：300 笔委托将花 600s 等待，
        而不是 0.6s 提交。订单号还没回来的项用备注作答，真正的 id 仍会像其它
        情况一样通过 order_callback 推送到达。
        """
        remark = str(fields.get("order_remark") or "")
        stock_code = str(fields.get("stock_code") or "")
        entry = entry if isinstance(entry, dict) else {}
        if not entry or not entry.get("success", False):
            self._enqueue_async_outcome({
                "kind": "error", "seq": seq, "remark": remark,
                "stock_code": stock_code,
                "order_remark": remark,
                "error_id": int(entry.get("code") or -1),
                "error_msg": str(entry.get("error")
                                 or "order missing from batch result"),
            })
            return
        order_sys_id = str(entry.get("order_sys_id") or "")
        user_order_id = str(entry.get("user_order_id") or remark or "")
        self._enqueue_async_outcome({
            "kind": "response", "seq": seq, "remark": remark,
            "stock_code": stock_code,
            "strategy_name": str(fields.get("strategy_name") or ""),
            "order_remark": remark,
            "order_sys_id": order_sys_id,
            "user_order_id": user_order_id,
            "wait_for_sysid": False,
        })

    def _has_push_channel(self):
        """执行事件到底能否到达本客户端（#345）。

        VK 通过发布/订阅承载它们；没有推送路径的传输无法送达回复之后产生的
        事件。
        """
        transport_name = str(getattr(self.client, "transport_name", "valkey") or "valkey").lower()
        return transport_name in ("valkey", "", "default")

    def _submit_async_single(self, seq, args, kwargs):
        """提交一个任务并把结果入队。在委托工作线程上运行。"""
        stock_code = str(kwargs.get("stock_code") or (args[1] if len(args) > 1 else ""))
        remark = self._async_remark(args, kwargs)
        order_remark = str(kwargs.get("order_remark") or (args[7] if len(args) > 7 else "") or "")
        try:
            # wait_settlement=False：passorder 一返回就应答，不在 worker 里等
            # 服务端结算（那是 #69 要的吞吐）。委托号从推送事件学——屏障暂存的
            # 委托事件里会带上（触发 response 前至多等 2s，学不到就回落 remark）。
            #
            # 没有推送通道的传输学不到任何事件，服务端为拒单
            # 推的 order_error 也到不了（#345）。那里让 worker 等服务端结算：
            # 调用方本来就不阻塞，而 server_error 会走下面的 except 变成
            # on_order_error，否则一张资金不足被终端拦下的单永远没有回音。
            result = self.order_stock_result(
                *args, wait_settlement=not self._has_push_channel(), **kwargs)
        except Exception as exc:
            self._enqueue_async_outcome({
                "kind": "error", "seq": seq, "remark": remark,
                "stock_code": stock_code, "order_remark": order_remark,
                "error_id": getattr(exc, "errno", 0), "error_msg": str(exc),
            })
            return

        order_sys_id = ""
        user_order_id = ""
        if isinstance(result, dict):
            order_sys_id = str(result.get("order_sys_id") or result.get("order_sysid") or "")
            user_order_id = str(result.get("user_order_id") or "")
        elif result is not None:
            order_sys_id = str(result)

        # 提交本身失败时 order_stock 返回 -1。服务端还会为废单推一条
        # order_error；两者携带的信息不同（RPC 提交失败 vs QMT 拒单细节），所以
        # 都保留可用。
        if order_sys_id == "-1" or result == -1:
            self._enqueue_async_outcome({
                "kind": "error", "seq": seq, "remark": remark,
                "stock_code": stock_code, "order_remark": order_remark,
                "error_id": -1,
                "error_msg": "order submit failed (order_stock returned -1)",
            })
            return

        self._enqueue_async_outcome({
            "kind": "response", "seq": seq, "remark": remark,
            "stock_code": stock_code,
            "strategy_name": str(kwargs.get("strategy_name") or (args[6] if len(args) > 6 else "")),
            "order_remark": order_remark,
            "order_sys_id": order_sys_id,
            "user_order_id": user_order_id,
            "wait_for_sysid": True,
        })

    def _enqueue_async_outcome(self, unit):
        self._async_callback_queue.put(unit)

    def _fire_async_outcome(self, unit):
        """单个任务的回调，在分发线程上。

        屏障释放在同一个单元里、位于用户回调 **之后**，所以 #51 契约——一笔委托
        的 async_response 先于被它扣住的 order/trade 事件——与全部在单线程上
        运行时保持不变。
        """
        kind = unit.get("kind", "")
        if kind in ("cancel_response", "cancel_error"):
            self._fire_async_cancel_outcome(unit)
            return
        callback = self.callback
        seq = unit["seq"]
        remark = unit["remark"]
        try:
            if unit["kind"] == "error":
                if callback is not None:
                    callback.on_order_error(
                        CompatObject(
                            account_id=self.client.account_id,
                            account_type=self._account_type_value(),
                            strategy_name=unit.get("strategy_name", ""),
                            error_id=unit["error_id"],
                            error_msg=unit["error_msg"],
                            order_sysid="",          # MiniQMT 规范名 (issue #65)
                            order_sys_id="",
                            order_id=self._order_object_id(""),   # int (#113)
                            stock_code=unit["stock_code"],
                            seq=seq,
                            order_remark=unit["order_remark"],
                        )
                    )
            elif callback is not None:
                # 原生 XtOrderResponse 形状：一个参数携带
                # account_id/order_id/seq/error_msg。
                #
                # 委托号异步分配（#50）：服务端应答时通常还没有。触发 response 前
                # 先等屏障从暂存的委托事件里学到委托号（事件推送一般比 RPC 应答
                # 快，bounded 2s），否则 order_id 只能回落成 remark（issue #72）。
                # 这个等如今在回调线程上——它拖住的只是后续回调，不再是后续下单。
                order_sys_id = unit["order_sys_id"]
                if unit.get("wait_for_sysid") and not order_sys_id and remark:
                    wait_deadline = time.time() + self.ASYNC_SYSID_WAIT_SECONDS
                    while time.time() < wait_deadline:
                        learned = ""
                        with self._async_barrier_lock:
                            entry = self._async_barrier.get(remark)
                            if entry and entry["sys_ids"]:
                                learned = sorted(entry["sys_ids"])[0]
                        if learned:
                            order_sys_id = learned
                            break
                        time.sleep(0.05)
                callback.on_order_stock_async_response(
                    CompatObject(
                        account_id=self.client.account_id,
                        account_type=self._account_type_value(),
                        seq=seq,
                        order_id=self._order_object_id(order_sys_id or unit["user_order_id"]),
                        order_sysid=order_sys_id,    # MiniQMT 规范名 (issue #65)
                        order_sys_id=order_sys_id,
                        stock_code=unit["stock_code"],
                        strategy_name=unit["strategy_name"],
                        order_remark=unit["order_remark"],
                        error_msg="",
                    ),
                )
        except Exception:
            log.exception("用户回调执行失败 async outcome seq=%s kind=%s",
                          seq, unit.get("kind"))
        finally:
            # response/error 已触发 -> 放行这笔委托暂存的 order/trade (issue #51)。
            self._release_order_barrier(remark, seq)

    def _fire_async_cancel_outcome(self, unit):
        """触发 on_cancel_order_stock_async_response / on_cancel_error。"""
        callback = self.callback
        seq = unit["seq"]
        order_id = unit.get("order_id", "")
        try:
            if unit["kind"] == "cancel_error":
                if callback is not None:
                    callback.on_cancel_error(
                        CompatObject(
                            account_id=self.client.account_id,
                            account_type=self._account_type_value(),
                            # 没有任何代码会走到这条路径（stock_code 就在下方
                            # 设为 ""），所以市场未知。
                            market=-1,
                            error_id=unit["error_id"],
                            error_msg=unit["error_msg"],
                            # 这里曾缺 seq，而响应路径有——一个无法关联的错误，
                            # 正是“哪一笔撤单失败了？”无从回答的原因。
                            seq=seq,
                            order_sysid=str(order_id or ""),
                            order_sys_id=str(order_id or ""),
                            order_id=self._order_object_id(order_id),
                            stock_code="",
                        )
                    )
            elif callback is not None:
                ok = unit.get("success", False)
                callback.on_cancel_order_stock_async_response(
                    CompatObject(
                        account_id=self.client.account_id,
                        account_type=self._account_type_value(),
                        seq=seq,
                        success=bool(ok),
                        cancel_result=0 if ok else -1,
                        # 原生撤单返回值表达的是“请求已发出”，不是“委托已撤销”
                        # ——它在撤单已落地时曾为假（#148），在处理不存在的委托时
                        # 为真（#151）。绝不能把它说成拒单；委托状态推送（54）或
                        # 一次查询才是确认。
                        error_msg="" if ok else (
                            "cancel not confirmed by the counter; the order may "
                            "still get cancelled -- check the order-status push "
                            "or query before assuming either way"),
                        order_sysid=str(order_id or ""),
                        order_sys_id=str(order_id or ""),
                        order_id=self._order_object_id(order_id),
                    ),
                )
        except Exception:
            log.exception(
                "用户回调执行失败 async cancel outcome seq=%s kind=%s",
                seq, unit.get("kind"),
            )

    def order_stock_async(self, *args, **kwargs):
        """把委托入队并立刻返回其 seq（MiniQMT 语义）。

        过去这里就地调用 order_stock，于是它要阻塞整个 RPC 往返，外加——#44 那次
        改动之后——服务端等 QMT 分配订单号的全部时间。每笔 0.5-1s，正好抵消了
        异步 API 的意义（问题 #50）。

        现在提交在工作线程上运行，结果通过 on_order_stock_async_response /
        on_order_error 到达，两者都带 seq 以便调用方关联。返回 seq 而不碰网络。

        工作线程是守护线程：主线程在入队后立刻退出的脚本会在队列中途杀掉它，
        丢掉每一笔还没提交的委托（问题 #156）。stop() 和 atexit 钩子都会排空队列
        （有界）；回调仍要求进程活着——进程没了它们无法到达。长跑策略不受影响。
        """
        seq = self._next_async_seq()
        # 屏障要在入队之前设好: 委托可能在本函数返回之前就被推送出来。
        self._arm_order_barrier(self._async_remark(args, kwargs), seq)
        self._ensure_async_order_worker()
        self._register_exit_drain()
        self._async_order_queue.put((seq, args, kwargs))
        return seq

    def wait_async_orders(self, timeout=10.0):
        """阻塞直到所有已排队的异步委托都已提交 **且** 其回调已触发。

        用于测试和关闭流程；API 本身是“发了就不管”。超时时返回 False 而不是
        挂住。两个队列都用 task_done 记账，所以它覆盖在途提交和在途回调，而不
        只是排空的队列。
        """
        deadline = time.time() + float(timeout)
        for name in ("_async_order_queue", "_async_cancel_queue",
                      "_async_callback_queue"):
            queue_obj = getattr(self, name, None)
            if queue_obj is None:
                continue
            while queue_obj.unfinished_tasks:
                if time.time() > deadline:
                    return False
                time.sleep(0.005)
        return True

    def order_stock_batch(self, account, orders, batch_id="", idempotent=True,
                          timeout_seconds=None):
        """用一次 RPC 提交 N 笔委托。

        ``idempotent``（默认 True，未改变）是批量契约：每一项都需要标签，已经
        提交过的标签会答成功而不再下单，因此重试的批量不会重复下单。对从未同意
        这一点的调用方请传 False——order_stock_async 把积压路由到这里（#181）
        曾因此丢单（#190）。

        未指定时等待时间随 N 放大：服务端逐项串行执行，而每项成本从毫秒级
        （盘中）摆动到约 300ms（柜台断连），所以固定默认值会把一个慢但活着的
        批量变成客户端超时——而重试的批量会让委托翻倍。
        """
        account_id = _account_id(account, self.client.account_id)
        payload = []
        for item in orders or []:
            entry = dict(item or {})
            entry.setdefault("account_id", account_id)
            payload.append(entry)
        params = _with_account_type({"account_id": account_id, "orders": payload}, account)
        if not idempotent:
            params["idempotent"] = False
        if batch_id:
            params["batch_id"] = str(batch_id)
        if timeout_seconds is None:
            timeout_seconds = max(
                float(getattr(self.client, "timeout_seconds",
                              DEFAULT_RPC_TIMEOUT_SECONDS)),
                BATCH_TIMEOUT_FLOOR_SECONDS
                + BATCH_TIMEOUT_PER_ITEM_SECONDS * len(payload),
            )
        return self.client.call(
            "order_stock_batch",
            params,
            account_id=account_id,
            timeout_seconds=timeout_seconds,
        ) or []

    def passorder(self, op_type, order_type, account, order_code, price_type,
                  price, volume, strategy_name="", quick_trade=None,
                  user_order_id="", dry_run=False):
        """原样直通 QMT 的原生 passorder（路线 2）。

        参数顺序与 QMT 自己的签名一致——opType、orderType、accountid、
        orderCode、prType、price、volume、strategyName、quickTrade、
        userOrderId——ContextInfo 由服务端提供（它只存在于 QMT 内部）。与
        order_stock 不同，它暴露 orderType 和 quickTrade，并且 **不跑**
        order_stock 的任何安全网：不做 opType 校验、不做代码大小写归一（#95）、
        不做结算回读。原生契约由你自己负责。

        order_type / quick_trade 留空时取服务端配置（1101 / 2），所以常见情形
        读起来仍像 order_stock。

        passorder 是异步的，不返回订单号（QMT 稍后在 order_callback 推送里分配
        合同编号），与 order_stock_async 相同。本方法返回服务端的 ack dict。

        dry_run=True 返回服务端 **将要** 传给 passorder 的 11 元组而不下单——
        用它核对你的映射。
        """
        account_id = _account_id(account, self.client.account_id)
        params = _with_account_type({
            "account_id": account_id,
            "op_type": op_type,
            "order_code": order_code,
            "price_type": price_type,
            "price": price,
            "volume": volume,
            "strategy_name": strategy_name,
            "user_order_id": user_order_id,
        }, account)
        if order_type is not None:
            params["order_type"] = order_type
        if quick_trade is not None:
            params["quick_trade"] = quick_trade
        if dry_run:
            params["dry_run"] = True
        return self.client.call("passorder", params, account_id=account_id)

    def cancel_order_stock_sysid(self, account, market, order_sysid):
        """MiniQMT 契约：成功返回 0，失败返回 -1（问题 #113）。

        这里过去返回 bool，那比类型不匹配更糟——它把含义反了过来。
        ``if trader.cancel_order_stock(...) == 0`` 是 MiniQMT 代码检查成功的方式，
        而 ``False == 0`` 为真，于是 *失败* 的撤单读成成功，成功读成失败。
        """
        account_id = _account_id(account, self.client.account_id)
        data = self.client.call(
            "cancel_order_stock_sysid",
            _with_account_type({
                "account_id": account_id,
                "market": market,
                # 发送券商自己的合同编号，而不是我们由它推导出的 int。
                "order_sysid": self._resolve_order_sys_id(order_sysid),
            }, account),
            account_id=account_id,
        ) or {}
        return 0 if bool(data.get("success", data)) else -1

    def cancel_order_stock(self, account, order_id):
        return self.cancel_order_stock_sysid(account, "", order_id)

    def unsubscribe(self, account):
        # MiniQMT xttrader.unsubscribe(account) — 取消账户订阅。
        # Big QMT RPC 模式下账户是被动响应，unsubscribe 为 no-op。
        return 0

    # ------------------------------------------------------------------
    # 账户 / 融资融券扩展查询
    # 这些在 MiniQMT 走 XtQuantServer RPC；Big QMT 经
    # get_trade_detail_data 查询，需相应账户权限（两融账户等）。
    # 无权限/上下文未绑定时服务端降级为 []。
    # ------------------------------------------------------------------

    def _query_account_list(self, account, method):
        account_id = _account_id(account, self.client.account_id)
        try:
            rows = self.client.call(method, _with_account_type({"account_id": account_id}, account),
                                    account_id=account_id) or []
        except Exception:
            return []
        # MiniQMT 用属性访问这些（见 CompatRow）。服务端已经转发了终端自己的
        # m_ 名字，所以错的只是容器。
        if isinstance(rows, list):
            return [_as_compat_row(row) for row in rows]
        return _as_compat_row(rows)

    def query_account_infos(self, account=None):
        return self._query_account_list(account, "query_account_infos")

    def query_account_status(self, account=None):
        return self._query_account_list(account, "query_account_status")

    # -- 可转债 转股 / 回售（大 QMT 有、MiniQMT 没有）-----------------------
    def convert_bond(self, account, stock_code, volume, strategy_name="", order_remark=""):
        """可转债转股：把 ``volume`` 张转债转成正股（大 QMT passorder opType 80 / 82）。

        MiniQMT 没有这个操作。账户类型决定编号：普通户 80，信用户 82，按
        ``account.account_type``（StockAccount 的第二个参数）选。返回和
        ``order_stock`` 一样的 order_id；没有买卖方向，`price` 送 0。
        转股不可撤销，请先核对代码是转债代码、数量是张数。
        """
        return self._convertible_op("convert", account, stock_code, volume,
                                    strategy_name, order_remark)

    def sell_back_bond(self, account, stock_code, volume, strategy_name="", order_remark=""):
        """可转债回售：把 ``volume`` 张转债按回售条款卖回发行人（opType 81 / 83）。

        同 ``convert_bond``：普通户 81，信用户 83，按账户类型选；只在回售
        申报期内有效，其余时间柜台会拒。
        """
        return self._convertible_op("sell_back", account, stock_code, volume,
                                    strategy_name, order_remark)

    def _convertible_op(self, action, account, stock_code, volume, strategy_name, order_remark):
        from ..adapters.order_bigqmt import convertible_optype_for

        account_type = _account_type_name(getattr(account, "account_type", None)) \
            or getattr(self, "_declared_account_type", "") or "STOCK"
        op_type = convertible_optype_for(action, account_type)
        data = self.order_stock_result(
            account, stock_code, op_type, int(volume), 11, 0.0,
            strategy_name, order_remark,
        )
        return self._order_id(data.get("order_sys_id"))

    def query_credit_detail(self, account):
        """信用账户明细，读终端缓存的信用账号对象（同步）。

        大 QMT 走 get_trade_detail_data(accId, 'CREDIT', 'ACCOUNT')。这份是
        「非查柜台」的本地缓存（官方参考 3.14），券商没推就是空的 —— 空列表
        时用 query_credit_account() 问柜台那一份（#201 / #202）。
        """
        return self._query_account_list(account, "query_credit_detail")

    def query_credit_account(self, account=None, wait_seconds=None,
                             max_age_seconds=None):
        """信用账户明细，查柜台的那一份（官方参考 6.13）。

        大 QMT 那边是异步的：query_credit_account 立刻返回，结果从
        credit_account_callback 出来。桥这边替你发查询、等回调、缓存结果，
        所以这个调用本身是同步的。

        **返回的是最近一次柜台答案，不是这一次查询的结果。** 回调实测投递在
        MainThread 上（handler 也在那条线程），所以这一次的新答案只可能在本次
        调用返回之后才落进缓存 —— 想要它，隔一会儿再调一次。看 fresh /
        age_seconds 判断新旧，不要只看 rows（#202）。

        缓存**不会自己刷新**：没人调就永远不刷。所以默认超过 120 秒的数据
        直接不给（`dropped_stale`），免得有人拿几小时前的维持担保比例去做
        决策还毫无察觉。传 max_age_seconds=0 显式放弃这层保护。

        **要实时的维持担保比例 / 可用额度，请用 query_credit_detail** ——
        同步、读终端本地缓存、没有陈旧问题。这条查柜台的路是对账用的。

        Args:
            wait_seconds: 等回调的秒数。默认 0（不等）—— 回调若与 handler 同在
                一条线程，等待永远等不到，只会白占 adjust 主线程。
            max_age_seconds: 缓存超过这个年龄就不返回 rows。默认 120，0 = 不限。

        Returns:
            dict: rows / count / fresh / stale / age_seconds / max_age_seconds /
                dropped_stale / dropped_stale_reason / query_issued /
                not_issued_reason / callbacks_seen / callback_thread / seq /
                error / callback_bound
        """
        account_id = _account_id(account, self.client.account_id)
        params = _with_account_type({"account_id": account_id}, account)
        if wait_seconds is not None:
            params["wait_seconds"] = float(wait_seconds)
        if max_age_seconds is not None:
            params["max_age_seconds"] = float(max_age_seconds)
        answer = self.client.call("query_credit_account", params, account_id=account_id)
        # 信封仍是 dict；它的行就是 query_credit_detail 返回的同一种原生两融行，
        # 而 #271 让那些行可属性访问（CompatRow）。这条路径绕过了
        # _query_account_list 因此被漏掉，于是 ``r["rows"][0].m_dAssureAsset``
        # 会抛异常，而详情路径能作答。同样的容器改动，同样的理由。
        if isinstance(answer, dict) and isinstance(answer.get("rows"), list):
            answer = dict(answer)
            answer["rows"] = [_as_compat_row(row) for row in answer["rows"]]
        return answer

    def query_stk_compacts(self, account):
        return self._query_account_list(account, "query_stk_compacts")

    def query_credit_subjects(self, account):
        return self._query_account_list(account, "query_credit_subjects")

    def query_credit_slo_code(self, account):
        return self._query_account_list(account, "query_credit_slo_code")

    def query_credit_assure(self, account):
        return self._query_account_list(account, "query_credit_assure")

    def query_appointment_info(self, account):
        return self._query_account_list(account, "query_appointment_info")

    def query_smt_secu_info(self, account):
        return self._query_account_list(account, "query_smt_secu_info")

    def query_smt_secu_rate(self, account, stock_code, max_term, fare_way, credit_type, trade_type):
        account_id = _account_id(account, self.client.account_id)
        try:
            return self.client.call(
                "query_smt_secu_rate",
                _with_account_type({"account_id": account_id, "stock_code": stock_code, "max_term": max_term,
                                    "fare_way": fare_way, "credit_type": credit_type,
                                    "trade_type": trade_type}, account),
                account_id=account_id,
            ) or []
        except Exception:
            return []

    def query_ipo_data(self, account=None, stock_type=""):
        """新股申购信息 (大 QMT get_ipo_data).
        stock_type: "" 全部, "STOCK" 新股, "BOND" 新债.
        8-28 修复: 直接调 get_ipo_data 带 type 参数 (原走 query_appointment_info
        传 account_id 导致返回空)."""
        account_id = _account_id(account, self.client.account_id)
        try:
            data = self.client.call(
                "get_ipo_data",
                {"type": stock_type},
                account_id=account_id,
            )
            # get_ipo_data 以申购代码为键的 dict 作答。
            if isinstance(data, dict):
                return data
            if data:
                # 非空且不是 dict：旧服务端仍在把它交给明细行规范化器，而那个
                # 规范化器按键遍历 dict 并丢弃每个值——真实的新股以 [{}, {}]
                # 形式到达。把它强转成 {} 会静默报告“今天没有新股”，所以这里
                # 直接说明，而不是吞掉。
                log.warning(
                    "query_ipo_data：服务端返回 %s，而不是映射对象；"
                    "QMT 端桥接版本过旧，无法保持 get_ipo_data 的返回结构，"
                    "因此结果为空。请更新服务端。",
                    type(data).__name__)
            return {}
        except Exception:
            return {}

    def query_new_purchase_limit(self, account):
        """新股申购额度 (大 QMT get_new_purchase_limit).
        返回 {板块: 额度} 或 {} (失败/无权限)."""
        account_id = _account_id(account, self.client.account_id)
        try:
            data = self.client.call(
                "get_new_purchase_limit",
                _with_account_type({"account_id": account_id}, account),
                account_id=account_id,
            ) or {}
            if isinstance(data, dict):
                return data
            return {}
        except Exception:
            return {}

    def ipo_subscribe_all(self, account=None, stock_type="STOCK",
                          markets=("SH", "SZ"), dry_run=False,
                          strategy_name="ipo"):
        """订阅今天的新股。这里没有任何东西跑在定时器上。

        这有意是一个你去发起的调用，而不是桥接层自己承担的行为：它下真实委托，
        所以必须是操作者在那天要求的。它还会走 order_stock，因此遵守
        rpc_allow_order_methods 并继承网关的 passorder 设置（orderType 1101、
        prType 11 指定价、quickTrade 2——2 是 API 参考对非 K 线上下文要求的值）。

        markets: 要订阅的交易所。SH/SZ 申购由市值支撑、不冻结资金；北交所冻结
            资金，所以默认排除。无法识别所属市场的代码会被 **跳过**，绝不在猜测
            下订阅。
        dry_run: 只返回计划，不下任何单。

        每个候选返回一个 dict：stock_code、name、price、volume、
        action（"subscribed" / "skipped" / "failed"）和 reason。
        """
        allowed = set(str(m).upper() for m in (markets or ()))
        results = []
        for code, info in (self.query_ipo_data(account, stock_type=stock_type) or {}).items():
            info = info or {}
            entry = {
                "stock_code": code,
                "name": str(info.get("name") or ""),
                "price": _safe_float(info.get("issuePrice"), 0.0),
                "volume": _safe_int(info.get("maxPurchaseNum"), 0),
                "action": "skipped",
                "reason": "",
            }
            market = ipo_market_of(code)
            if market is None:
                entry["reason"] = "market not identified"
            elif market not in allowed:
                entry["reason"] = "%s not in %s" % (market, sorted(allowed))
            elif entry["price"] <= 0 or entry["volume"] <= 0:
                entry["reason"] = "issuePrice/maxPurchaseNum missing or non-positive"
            elif dry_run:
                entry["action"] = "planned"
            else:
                try:
                    entry["result"] = self.ipo_subscribe(
                        account, code, entry["volume"], entry["price"],
                        strategy_name=strategy_name,
                        order_remark="ipo:%s" % code)
                    entry["action"] = "subscribed"
                except Exception as exc:
                    entry["action"] = "failed"
                    entry["reason"] = "%s: %s" % (exc.__class__.__name__, exc)
            results.append(entry)
        return results

    def ipo_subscribe(self, account, stock_code, volume, price, strategy_name="ipo",
                      order_remark="ipo_sub"):
        """新股申购 (打新). 复用现有 order_stock RPC (passorder opType=23 指定价).
        stock_code 应为 get_ipo_data 返回的申购代码 (带后缀), price=发行价.
        返回 {order_sys_id} 或 {} (失败)."""
        return self.order_stock_result(
            account, stock_code, STOCK_BUY, int(volume),
            FIX_PRICE, float(price), strategy_name, order_remark,
        )

    # ------------------------------------------------------------------
    # async 变体：MiniQMT 的 *_async 方法返回 seq 后异步回调。
    # 在 RPC 模型里请求-响应本就是同步的，这里直接转发到同步实现并
    # 返回一个递增 seq，让旧代码 ``xt_trader.query_stock_positions_async(acc)``
    # 不报错（回调仍由 register_callback 注册的回调在事件来时触发）。
    # ------------------------------------------------------------------

    _async_seq = 0

    def _next_async_seq(self):
        BigQmtXtTrader._async_seq += 1
        return BigQmtXtTrader._async_seq

    def _async_query(self, sync_call, account, callback, *args, **kwargs):
        """共享的异步查询辅助函数。

        MiniQMT 的 *_async 查询方法接受一个回调并把结果交给它（返回 None）。为
        兼容起见我们接受一个 **可选** 回调：给了就同步调用 callback(result)
        （我们的 RPC 本来就是同步的）并像 MiniQMT 一样返回 None；没给就保留我们
        返回 seq 的扩展，使既有调用方不受影响。
        """
        result = sync_call(account, *args, **kwargs)
        if callback is not None:
            try:
                callback(result)
            except Exception:
                log.exception(
                    "用户回调执行失败：%s",
                    getattr(sync_call, "__name__", "async_query_callback"),
                )
            return None
        return self._next_async_seq()

    def query_stock_asset_async(self, account, callback=None):
        return self._async_query(self.query_stock_asset, account, callback)

    def query_stock_positions_async(self, account, callback=None):
        return self._async_query(self.query_stock_positions, account, callback)

    def query_stock_orders_async(self, account, cancelable_only=False, callback=None):
        if callback is not None:
            result = self.query_stock_orders(account, cancelable_only)
            try:
                callback(result)
            except Exception:
                pass
            return None
        return self._next_async_seq()

    def query_stock_trades_async(self, account, callback=None):
        return self._async_query(self.query_stock_trades, account, callback)

    def query_account_infos_async(self, account=None, callback=None):
        if callback is not None:
            result = self.query_account_infos(account)
            try:
                callback(result)
            except Exception:
                pass
            return None
        return self._next_async_seq()

    def query_account_status_async(self, account=None, callback=None):
        if callback is not None:
            result = self.query_account_status(account)
            try:
                callback(result)
            except Exception:
                pass
            return None
        return self._next_async_seq()

    def query_credit_detail_async(self, account, callback=None):
        return self._async_query(self.query_credit_detail, account, callback)

    def query_stk_compacts_async(self, account, callback=None):
        return self._async_query(self.query_stk_compacts, account, callback)

    def query_credit_subjects_async(self, account, callback=None):
        return self._async_query(self.query_credit_subjects, account, callback)

    def query_credit_slo_code_async(self, account, callback=None):
        return self._async_query(self.query_credit_slo_code, account, callback)

    def query_credit_assure_async(self, account, callback=None):
        return self._async_query(self.query_credit_assure, account, callback)

    def query_ipo_data_async(self, account=None, callback=None):
        if callback is not None:
            result = self.query_ipo_data(account)
            try:
                callback(result)
            except Exception:
                log.exception("用户回调执行失败：query_ipo_data_async")
            return None
        return self._next_async_seq()

    def query_new_purchase_limit_async(self, account, callback=None):
        return self._async_query(self.query_new_purchase_limit, account, callback)

    def query_appointment_info_async(self, account, callback=None):
        return self._async_query(self.query_appointment_info, account, callback)

    def cancel_order_stock_async(self, account, order_id):
        """把撤单入队并立刻返回其 seq（不阻塞）。

        过去这里就地调用 cancel_order_stock，每笔撤单都要阻塞整个 RPC 往返。
        15 笔撤单各约 2s 串行 = 30s。现在撤单在工作线程上运行，积压会合并成
        一次 RPC（cancel_orders_batch），所以 15 笔撤单总共约 2s。

        结果通过 on_cancel_order_stock_async_response 或 on_cancel_error 在回调
        工作线程上到达。
        """
        seq = self._next_async_seq()
        self._ensure_async_cancel_worker()
        self._register_exit_drain()
        self._async_cancel_queue.put((seq, (account, order_id), {}))
        return seq

    def cancel_order_stock_sysid_async(self, account, market, order_sysid):
        """按 sysid 撤单入队并立刻返回其 seq。"""
        seq = self._next_async_seq()
        self._ensure_async_cancel_worker()
        self._register_exit_drain()
        self._async_cancel_queue.put(
            (seq, (account, order_sysid, market), {})
        )
        return seq

    def set_relaxed_response_order_enabled(self, enabled=True):
        # 内部行为开关，RPC 模式下无意义，no-op。
        return 0

    def smt_appointment_async(self, account, stock_code, apt_days, apt_volume,
                              fare_ratio, sub_rare_ratio, fine_ratio, begin_date):
        # SMB/预约打新走独立通道，RPC 桥不支持；返回 -1 表示失败（对齐 MiniQMT
        # 语义：seq 为 -1 表示委托失败）。
        return -1

    def _account_type_value(self, item=None):
        """XtOrder / XtTrade / XtPosition 的 account_type，int 形式。

        先问服务端（它才知道这个部署交易的是什么类型——#103），其次是调用方
        声明的，最后是 SECURITY_ACCOUNT，使该字段永不缺失。持仓过去硬编码为 2，
        而委托和成交则完全不带它（#133）。
        """
        code = _account_type_code((item or {}).get("account_type"))
        if code:
            return code
        code = _account_type_code(self._server_account_type
                                 or self._declared_account_type)
        if code:
            return code
        try:
            from xtquant.xtconstant import SECURITY_ACCOUNT

            return int(SECURITY_ACCOUNT)
        except Exception:
            return 2

    def _order_from_dict(self, account_id, item):
        action = item.get("action")
        order_type = (option_order_type(item.get("direction"), item.get("offset_flag"), action)
                      if self._account_type_value(item) == 6 else _action_to_order_type(action))
        # #330 跟修：entrust 判据优先，op 判据兜底
        order_type = _credit_order_type_for_row(item, order_type)
        order_sysid = str(item.get("order_sys_id") or item.get("order_sysid") or item.get("order_id") or "")
        return CompatObject(
            account_id=account_id,
            stock_code=_full_a_share_code(item.get("stock_code")),
            order_type=order_type,
            order_status=_safe_int(item.get("status", item.get("order_status")), ORDER_UNKNOWN),
            order_volume=_safe_int(item.get("volume", item.get("order_volume"))),
            traded_volume=_safe_int(item.get("traded_volume")),
            price=_safe_float(item.get("price")),
            traded_price=_safe_float(
                item.get("traded_price", item.get("avg_traded_price", item.get("m_dTradedPrice")))
            ),
            # 柜台的精确成交金额 (issue #173) -- ccxt 适配层的
            # order["cost"]。旧部署不发这个键，那就是 0.0；不在这里
            # 拿 traded_price × traded_volume 兑，因为那是估算值，让它
            # 冒充柜台金额正好是这个 issue 要避开的事。
            trade_amount=_safe_float(
                item.get("trade_amount", item.get("m_dTradeAmount"))
            ),
            order_sysid=order_sysid,
            # MiniQMT 里 order_id 是 int 形式的委托编号，order_sysid 是字符串
            # 形式的柜台编号。两者都由同一个合同编号得到（问题 #113）。
            order_id=self._order_object_id(
                order_sysid or str(item.get("user_order_id") or "")),
            strategy_name=str(item.get("strategy_name") or ""),
            order_remark=str(item.get("remark") or item.get("user_order_id") or ""),
            # MiniQMT XtOrder.order_time 是 Unix 秒。服务端订单事件只发
            # created_at_ts 不发 order_time，所以没有显式 order_time 时
            # 用 created_at_ts 兜底；两者都没有才落到 0（不要当成 1970 年）。
            order_time=_safe_int(item.get("order_time") or item.get("created_at_ts"), 0),
            # MiniQMT XtOrder.status_msg —— 废单时柜台给的原因 (issue #60)。
            status_msg=str(item.get("status_msg") or ""),
            price_type=item.get("price_type"),
            # xttype.XtOrder 契约里有、以前没发的字段 (issue #133)。旧部署不发
            # 这些键，所以每个都要能在缺失时给出 MiniQMT 语义的默认值，而不是
            # 让调用方撞 AttributeError —— 那正是这个 issue 报的现象。
            account_type=self._account_type_value(item),
            instrument_name=str(item.get("instrument_name") or ""),
            secu_account=str(item.get("secu_account") or ""),
            offset_flag=item.get("offset_flag"),
            direction=item.get("direction"),
        )

    def _trade_from_dict(self, account_id, item):
        action = item.get("action")
        order_type = (option_order_type(item.get("direction"), item.get("offset_flag"), action)
                      if self._account_type_value(item) == 6 else _action_to_order_type(action))
        order_type = _credit_order_type_for_row(item, order_type)
        order_sysid = str(item.get("order_sys_id") or item.get("order_sysid") or "")
        trade_id = str(item.get("trade_id") or "")
        traded_volume = _safe_int(item.get("volume", item.get("traded_volume")))
        traded_price = _safe_float(item.get("price", item.get("traded_price")))
        amount = item.get("amount")
        if not amount:
            # 服务端未取到金额（缺失或 0）时按 价格 * 数量 估算，保证盈亏统计不为 0。
            amount = traded_price * traded_volume
        return CompatObject(
            account_id=account_id,
            stock_code=_full_a_share_code(item.get("stock_code")),
            order_type=order_type,
            order_sysid=order_sysid,
            order_id=self._order_object_id(order_sysid),
            trade_id=trade_id,
            # MiniQMT 字段契约: traded_id/traded_time 是业务代码读取的名字。
            traded_id=trade_id,
            traded_volume=traded_volume,
            traded_price=traded_price,
            # 优先级: 服务端真实成交时间(traded_time) -> 事件到达时间(created_at_ts)
            # -> traded_at 字符串解析。
            traded_time=_to_unix_seconds(
                item.get("traded_time") or item.get("created_at_ts") or item.get("traded_at")
            ),
            traded_amount=_safe_float(amount, 0.0),
            traded_at=str(item.get("traded_at") or ""),
            strategy_name=str(item.get("strategy_name") or ""),
            order_remark=str(item.get("user_order_id") or item.get("remark") or ""),
            # 同 _order_from_dict：xttype.XtTrade 契约里有而以前没发的 (issue #133)。
            account_type=self._account_type_value(item),
            instrument_name=str(item.get("instrument_name") or ""),
            secu_account=str(item.get("secu_account") or ""),
            commission=_safe_float(item.get("commission"), 0.0),
            offset_flag=item.get("offset_flag"),
            direction=item.get("direction"),
        )


