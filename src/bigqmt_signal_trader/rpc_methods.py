"""Single Source of Truth for RPC method registries, aliases, and settlement models.

Layer-0 module with zero internal dependencies, shared by ``vk_rpc`` handlers
and ``rpc_service`` without circular imports.
"""

import time


RPC_REVISION = "20260715-execution-snapshot-v1"


READ_METHODS = {
    "ping",
    "get_deployment_info",
    "get_request_outcome",
    "probe_capabilities",
    "probe_order_identity",
    "get_ticks",
    "get_instrument",
    "get_instrument_type",
    "get_market_data",
    "get_market_data_ex",
    "get_local_data",
    "get_stock_list_in_sector",
    "get_sector_list",
    "get_sector_info",
    "get_markets",
    "get_market_last_trade_date",
    "get_divid_factors",
    "download_history_data",
    "download_history_data2",
    "get_trading_dates",
    "get_holidays",
    "download_holiday_data",
    "download_his_st_data",
    "get_ipo_info",
    "get_etf_info",
    "download_etf_info",
    "get_option_list",
    "get_his_option_list",
    "get_his_option_list_batch",
    "get_financial_data",
    "download_financial_data",
    "download_financial_data2",
    "call_formula",
    "subscribe_formula",
    "unsubscribe_formula",
    "get_formula_result",
    "gen_factor_index",
    "get_positions",
    "get_position_statistics",
    "get_asset",
    "query_orders",
    "query_trades",
    "query_execution_snapshot",
    "describe_trade_detail_fields",
    "reload_deployment",
    "reload_status",
    "query_stock_position",
    "sync_positions",
    "submit_download_history_data",
    "submit_download_history_data2",
    "get_download_status",
    "wait_download",
    # 账户 / 融资融券 / 交易扩展查询（官方全局函数 + detail types）
    "query_account_infos",
    "query_account_status",
    "query_credit_detail",
    "query_credit_account",
    "query_stk_compacts",
    "query_credit_subjects",
    "query_credit_slo_code",
    "query_credit_assure",
    "query_appointment_info",
    "query_smt_secu_info",
    "query_smt_secu_rate",
    "smt_appointment",
    # 官方交易查询函数（直接暴露，运行时注入的全局函数）
    "get_value_by_order_id",
    "get_last_order_id",
    "get_ipo_data",
    "get_new_purchase_limit",
    "quote_subscription_status",
    "get_history_trade_detail_data",
    "get_assure_contract",
    "get_enable_short_contract",
    "get_unclosed_compacts",
    "get_closed_compacts",
    "get_debt_contract",
    "get_option_subject_position",
    "get_comb_option",
    "get_hkt_exchange_rate",
    # 仿真环境状态与控制（非交易时段内存撮合；仅在 sim_enabled=True 时允许变更操作）
    "sim_status",
    "sim_reset",
    "sim_set_position",
    "sim_match_orders",
}

ORDER_METHODS = {
    "submit_order",
    "submit_orders_batch",
    "cancel_order",
    "cancel_orders_batch",
    # 直接透传原生 passorder，受 allow_order_methods 控制，由 adjust 执行。
    "passorder",
}

# 全推订阅控制方法交给 QuoteSubscriptionManager 按引用计数管理。
# 行情数据通过独立推送通道发送。
QUOTE_SUBSCRIPTION_METHODS = {
    "subscribe_whole_quote",
    "unsubscribe_whole_quote",
    "unsubscribe_whole_quote_batch",
    "quote_keepalive",
    "quote_unsubscribe_all",
}

LISTENER_DEFERRED_METHODS = {
    "sync_positions",
    # get_trade_detail_data 在后台线程返回空结果，资产和其他交易查询
    # 都交给主策略线程的 adjust 执行。
    "get_asset",
    "get_positions",
    "get_position_statistics",
    "query_stock_position",
    "query_orders",
    "query_trades",
    "query_execution_snapshot",
    "describe_trade_detail_fields",
    "reload_deployment",
    "query_account_infos",
    "query_account_status",
    "query_credit_detail",
    "query_credit_account",
    "query_stk_compacts",
    "query_credit_subjects",
    "query_credit_slo_code",
    "query_credit_assure",
    "query_appointment_info",
    "get_ipo_data",   # 8-28: 交易类查询, 需主线程上下文 (后台线程返回空)
    # get_ipo_data 上面那条注释适用于所有走 QMT 交易类全局函数的查询，当时只
    # 修了它一个。真两融账户的体检报告把漏网的挑了出来：同一次运行里
    # query_stk_compacts -> 52 行、query_credit_subjects -> 71002 行、
    # query_credit_slo_code -> 50 行，而调同一个 QMT 函数的直连 get_* 全是 0 行。
    # 两边 handler 逐字节相同、账号相同，唯一差别就是 query_* 在这张表里、
    # 直连的不在，于是后者跑在后台 listener 线程上 —— 正是 get_ipo_data 当年
    # 踩的那个坑。孪生方法必须待在同一条线程路径上（#204）。
    "get_assure_contract",
    "get_enable_short_contract",
    "get_unclosed_compacts",
    "get_closed_compacts",
    "get_debt_contract",
    "get_option_subject_position",
    "get_comb_option",
    "get_new_purchase_limit",
    "get_hkt_exchange_rate",
    "query_smt_secu_info",
    "query_smt_secu_rate",
    "get_value_by_order_id",
    "get_last_order_id",
    "get_history_trade_detail_data",
    "sim_status",
    "sim_reset",
    "sim_set_position",
    "sim_match_orders",
}

# READ_METHODS 中的行情查询可以在监听线程执行。仅将上列依赖交易上下文的
# 查询交给策略线程，以免缺少队列轮询的传输方式无法处理普通查询。


METHOD_ALIASES = {
    "get_full_tick": "get_ticks",
    "get_instrument_detail": "get_instrument",
    "get_instrumentdetail": "get_instrument",
    "getDividFactors": "get_divid_factors",
    "query_stock_asset": "get_asset",
    "query_stock_positions": "get_positions",
    "query_position_statistics": "get_position_statistics",
    "query_stock_orders": "query_orders",
    "query_stock_trades": "query_trades",
    "order_stock": "submit_order",
    "order_stock_async": "submit_order",
    "order_stock_batch": "submit_orders_batch",
    "cancel_order_stock": "cancel_order",
    "cancel_order_stock_sysid": "cancel_order",
    "cancel_order_stock_batch": "cancel_orders_batch",
}

BUY_ORDER_TYPES = {"23", "STOCK_BUY", "BUY", "B"}
SELL_ORDER_TYPES = {"24", "STOCK_SELL", "SELL", "S"}
CANCELABLE_ORDER_STATUSES = {"50", "55"}
CANCELED_ORDER_STATUSES = {"53", "54"}

# 默认投资备注显示在 QMT 委托列表的「报单来源」列（#154）。
# 可通过单次调用的 strategy_name 或配置 rpc_default_strategy_name 覆盖，空字符串留空。
DEFAULT_ORDER_STRATEGY_NAME = "bigqmt_rpc"
# query_credit_account 是查柜台的，官方参考 6.13 原话：「本函数只能有一个查询，
# 如果前面的查询正在进行中，后面的查询将会提前返回。本函数从服务器查询数据，
# 建议平均查询时间间隔 30s 一次，不可频繁调用。」所以桥这边自己限流，客户端
# 想怎么轮询都不会把柜台打爆（#202）。
# hollow 告警的最小间隔。跑错线程时每一次查询都会 hollow，不节流日志会被刷爆。
HOLLOW_WARNING_INTERVAL_SECONDS = 60.0
CREDIT_ACCOUNT_MIN_INTERVAL_SECONDS = 30.0
# 缓存超过这个年龄就不再交出去。
#
# 这条通道的缓存**从不自己刷新** —— 没人调就永远不刷，age_seconds 可以是 44
# 秒，也可以是三小时。真正的风险不是「30 秒 vs 0 秒」，而是一个只读 rows、
# 不看 age_seconds 的调用方，拿三小时前的**维持担保比例**去做决策还毫无察觉。
# 维持担保比例是强平线，读错方向是真损失。
#
# 120 秒：官方最小间隔是 30 秒，留够几次调用的余量，又不至于让陈数据在盘中
# 蒙混过关。要实时的维持担保比例请走 query_credit_detail（同步、读终端本地
# 缓存、无此问题）。传 0 表示不限制，那是显式放弃这层保护。
CREDIT_ACCOUNT_MAX_AGE_SECONDS = 120.0
# 一次 RPC 里最多等回调多久。**默认 0：不等。**
#
# handler 跑在 adjust 主线程上（它在 LISTENER_DEFERRED_METHODS 里，必须如此，
# 否则拿不到交易上下文）。原来这里 sleep 轮询等回调，实盘上（真两融账户、
# 已确认在大 QMT 里回调能触发）表现是：query_issued=true、等满 8 秒、
# callbacks_seen=0、无任何报错。
#
# 最可能的解释：QMT 把 credit_account_callback 投递到主线程上，而我正用等待
# 堵着这条线程 —— 用等待堵死了唯一能送达的那条路，回调只可能在 handler 返回
# 之后才进来。order_callback 走 C++ 线程，这个不一定同理，不能照搬。
#
# 所以默认改成「发出去就返回」：这一次拿到的是缓存（或空），回调随后自己落下，
# 下一次调用就能取到。在两种假设下都安全 —— 如果回调其实走的是 C++ 线程，
# 代价也只是多一次调用。想等的人显式传 wait_seconds 即可。
CREDIT_ACCOUNT_DEFAULT_WAIT_SECONDS = 0.0
CREDIT_ACCOUNT_MAX_WAIT_SECONDS = 10.0
TERMINAL_NON_CANCEL_ORDER_STATUSES = {"56", "57"}
# 51 已报待撤 / 52 部成待撤：交易所已 **接受** 撤单、正在途中。既不是已撤也
# 不是失败——继续等待，到截止时间时报“已受理”，而不是报“仍为状态 51”的失败
# （问题 #151；#148 假阴性的窄窗口孪生）。
CANCEL_IN_FLIGHT_STATUSES = {"51", "52"}
MARKET_DATA_METHODS = {
    "get_instrument_type",
    "get_market_data",
    "get_market_data_ex",
    "get_local_data",
    "get_stock_list_in_sector",
    "get_sector_list",
    "get_sector_info",
    "get_markets",
    "get_market_last_trade_date",
    "get_divid_factors",
    "download_history_data",
    "download_history_data2",
    "get_trading_dates",
    "get_holidays",
    "download_holiday_data",
    "download_his_st_data",
    "get_ipo_info",
    "get_etf_info",
    "download_etf_info",
    "get_option_list",
    "get_his_option_list",
    "get_his_option_list_batch",
    "get_financial_data",
    "download_financial_data",
    "download_financial_data2",
    "call_formula",
    "subscribe_formula",
    "unsubscribe_formula",
    "get_formula_result",
    "gen_factor_index",
    # 龙虎榜 / 股东 / 换手率 / 行业 / 收盘价
    "get_longhubang",
    "get_top10_share_holder",
    "get_holder_num",
    "get_turnover_rate",
    "get_industry",
    "get_close_price",
    # 期权定价 / 隐含波动率
    "bsm_price",
    "bsm_iv",
    "get_option_iv",
    "get_option_detail_data",
    "get_option_detail_data_batch",
    "get_option_undl_data",
    "get_option_undl",
    # 财务扩展 / 因子
    "get_raw_financial_data",
    "get_factor_data",
    # 历史 ST / 指数权重
    "get_his_st_data",
    "get_his_index_data",
    # 期货 / 合约
    "get_main_contract",
    "get_his_contract_list",
    "get_date_location",
    "get_ETF_list",
    # 北向资金 / 港股通
    "get_north_finance_change",
    "get_hkt_statistics",
    "get_hkt_details",
    # 自定义板块（写）。issue #143：这一族以前只有 create_sector，而它在大 QMT
    # 上是静默空操作；其余几个在白名单里有名字却没实现，调用报「未实现」。
    "create_sector",
    "create_sector_folder",
    "add_stock_to_sector",
    "remove_stock_from_sector",
    "reset_sector_stock_list",
    # 基础查询辅助
    "get_stock_name",
    "get_stock_type",
    "get_last_close",
    "get_last_volume",
    "get_open_date",
    "get_contract_expire_date",
    "get_contract_multiplier",
    "get_float_caps",
    "get_total_share",
    "get_turn_over_rate",
    "get_weight_in_index",
    "get_svol",
    "get_bvol",
    "get_risk_free_rate",
    # L2 行情（需 L2 权限 + 原生 xtdata SDK 行情服务）
    "get_l2_quote",
    "get_l2_order",
    "get_l2_transaction",
    "subscribe_l2thousand",
    # 指数权重 / 交易日历 / 交易时段 / 可转债 / 品种判断
    "get_index_weight",
    "get_trading_calendar",
    "get_trade_times",
    "get_cb_info",
    "is_stock_type",
    # 板块增删
    "add_sector",
    "remove_sector",
    # 数据下载扩展
    "download_cb_data",
    "download_history_contracts",
    "download_index_weight",
    "download_sector_data",
    # 时间戳转换（纯计算，服务端本地）
    "datetime_to_timetag",
    "timetag_to_datetime",
}

# 保持 READ_METHODS 与 MARKET_DATA_METHODS 同步：每个转发给适配器的行情方法
# 也都能通过 RPC 调用。（create_sector 是写操作——创建/更新自定义板块——但暴露
# 它无害；交易类写操作仍受 ORDER_METHODS + allow_order_methods 约束。）
READ_METHODS |= MARKET_DATA_METHODS
READ_METHODS |= QUOTE_SUBSCRIPTION_METHODS

# 无论参数如何都很重的读取（#351）：财务读取热态 0.8s、冷态数分钟（#104），
# 公式求值和因子生成会跑到结束。在 adjust 排空（rpc_background_threads False）
# 时，这些每一个都在 **策略线程** 上跑，而一次 1.8s 的 get_market_data_ex 就是
# 策略自己的 tick_app 停 1.8s——这正是 #321 把 LPOP 移出 adjust 线程的原因。
# 重读取改为交给一个工作线程：它们的回复要付跨线程 GIL 交接成本（每次获取约
# 一 tick）。
#
# 工作线程能带来多少收益，取决于 QMT 在这次调用中有多少时间释放了 GIL。
# 实盘实测（2026-09-22，100ms tick，每次读取都反复打回工作线程，「adjust
# 节奏」为 10s 窗口内的均值 / 最大值）：
#
#     get_full_tick ["SH","SZ"]      读取 ~200ms      节奏 0.100 / 0.25-0.33s
#     get_market_data_ex 3 x 4mo 1m   ~500ms          节奏 0.100 / 0.27-0.29s
#     get_financial_data 10 x 3 表    ~2.1s           节奏 0.100 / ~0.5s
#     download_history_data2 5 代码   ~1.2s           节奏 0.56-0.63 / 1.3-1.5s
#
# 前三个在读取的大部分时间里释放 GIL：tick 保持其均值，最坏情况从整次读取
# 缩短到其中一部分。下载在全程持有 GIL——工作线程对 tick 没有任何改善，还要给
# 回复增加一两个 tick——所以 download_* 保持就地执行。交易上下文方法
# （LISTENER_DEFERRED_METHODS）永远不在这个集合里：get_trade_detail_data 在
# 非主线程上答空。
HEAVY_READ_METHODS = frozenset([
    "get_financial_data",
    "get_raw_financial_data",
    "get_factor_data",
    "gen_factor_index",
    "call_formula",
    "get_formula_result",
    "get_his_option_list_batch",
    "get_option_detail_data_batch",
    "get_his_index_data",
    "get_longhubang",
])

# 因 **规模** 而重的读取：一个代码是毫秒级，市场标记或长名单是秒级
# （get_full_tick：每标的 0.29ms，"SH" 要 1.1s，
# 全部读要 7.4s；get_market_data_ex 每个代码 tick 周期 3.9s，1m K 线的日期
# 窗口 0.3-1.4s）。由 _heavy_by_size 按请求判定。
HEAVY_READ_CODE_METHODS = frozenset([
    "get_ticks",            # get_full_tick
    "get_market_data",
    "get_market_data_ex",
    "get_local_data",
])
HEAVY_READ_CODES_THRESHOLD = 20



class OrderSettlement(object):
    """一笔等待 order_sys_id 的委托。

    为什么不能简单地放到后台线程：get_trade_detail_data 在非主策略线程上返回空
    （见 LISTENER_DEFERRED_METHODS），所以后台轮询什么也找不到，并把每笔委托都
    报成静默拒单。重试必须发生在 adjust 线程上——只是不要占着它。

    server_error 放在这里，而不是 handlers._last_server_error：那个槽位属于当时
    在途的任意请求，而结算写它的时候本请求早已离开处理器（问题 #43）。
    """

    __slots__ = ("order_request", "result", "deadline", "attempts", "server_error",
                 "request", "response", "submitted_at", "shadow", "audit")

    def __init__(self, order_request, result, deadline, submitted_at=None, shadow=False):
        self.order_request = order_request
        self.result = result
        self.deadline = deadline
        self.attempts = 0
        self.server_error = ""
        self.request = None
        self.response = None
        self.audit = None
        # 影子结算（#345）属于回复已经发出去的那种委托（order_stock_async，
        # wait_settlement=False）。它不会被作答；它只盯住这笔委托是否出现，并在
        # 截止时间已过仍无踪影时推一条 order_error，使调用方的 on_order_error 因
        # 终端在创建任何委托记录之前就做的拒单而触发（资金不足：QMT 屏幕上弹窗、
        # 无回调、链路上什么都没有）。
        self.shadow = bool(shadow)
        # 在 passorder 执行 **之前** 取的墙钟时刻（#299）。查找发现的、记录时间
        # 早于此刻的任何东西——盯盘表条目、委托行——都属于恰好带同一备注的上一笔
        # 委托，绝不属于本笔。
        self.submitted_at = time.time() if submitted_at is None else float(submitted_at)


class CancelSettlement(object):
    """一份等待委托实际状态的原生撤单结果。

    大 QMT 注入的 ``cancel`` 返回值在不同终端构建之间都不可靠——两个方向都是。
    在国金 2.1.19.0 上，即使券商已确认请求、委托在 67ms 内进入状态 54，它也返回
    假（问题 #148）；而对根本不存在的委托却返回真（问题 #151）。与订单号结算
    一样，状态回读必须留在 adjust 线程上，因为 get_trade_detail_data 在工作线程
    上为空。
    """

    __slots__ = ("order_ref", "account_id", "result", "deadline", "attempts",
                 "request", "response", "account_type")

    def __init__(self, order_ref, account_id, result, deadline, account_type=None):
        self.order_ref = order_ref
        # 撤单请求声明的类型（港股通），在该类型下回读。
        self.account_type = account_type
        self.account_id = account_id
        self.result = result
        self.deadline = deadline
        self.attempts = 0
        self.request = None
        self.response = None

