# 非交易时段仿真环境与 Linux 远程部署指南

本文档说明三项能力：
1. 在 QMT 策略内通过配置开启**内存仿真交易环境**（突破非交易时段无法委托/撮合/撤单的限制）；
2. 在 Windows GUI 控制台同步设置仿真参数并自动生成单文件策略；
3. 在 Linux 开发环境生成单文件（明文或加密 `BIGQMT.py`）、拷贝至远程 Windows QMT，并远程启停/重启 QMT 软件完成策略重启。

---

## 1. QMT 内存仿真环境

### 运行机制与安全边界
- **纯内存运行，遵守 QMT 沙箱红线**：不进行主动文件读写与 Socket 网络连接。
- **物理隔离真实交易**：启用 `sim_enabled=True` 后，策略不会实例化 `BigQmtOrderGateway`，绝不调用真实 `passorder` / `cancel`，同时忽略真实 QMT `order_callback` / `deal_callback`。
- **真实行情 + 仿真交易**：行情查询（`get_full_tick`、`get_market_data_ex`、`get_instrument` 等）仍走 QMT 真实行情数据；委托、撤单、持仓、资金、成交查询与执行事件推送全部由 `SimulatedBroker` 接管。
- **客户端完全透明**：外部 MiniQMT 兼容客户端（`BigQmtXtTrader` / `XtQuantTraderCallback`）无需修改代码，即可正常调用 `order_stock` / `order_stock_async` / `cancel_order_stock` / `query_stock_asset` / `query_stock_positions` / `query_stock_orders` / `query_stock_trades`，并实时收到 `on_stock_order` / `on_stock_trade` / `on_order_error` / `on_cancel_error` 回调。

### 配置项（`.env` 与 `BIGQMT_CONFIG`）

| `.env` 变量 | `BIGQMT_CONFIG` 键 | 默认值 | 说明 |
|---|---|---|---|
| `BIGQMT_SIM_ENABLED` | `sim_enabled` | `0` (`False`) | 仿真环境总开关 |
| `BIGQMT_RPC_ALLOW_ORDER_METHODS` | `rpc_allow_order_methods` | `0` (`False`) | 允许远程下单/撤单（仿真测试需开启） |
| `BIGQMT_SIM_INITIAL_CASH` | `sim.initial_cash` | `1000000.0` | 虚拟初始资金 |
| `BIGQMT_SIM_MATCH_MODE` | `sim.match_mode` | `limit_or_market` | 撮合模式：`limit_or_market` / `instant` / `pending` |
| `BIGQMT_SIM_T_PLUS_ONE` | `sim.t_plus_one` | `0` (`False`) | 是否开启 A 股 T+1（关闭便于当日买后即卖） |
| `BIGQMT_SIM_INIT_FROM_QMT` | `sim.init_from_qmt` | `0` (`False`) | 启动时是否从当前 QMT 账户一次性只读拷贝资金和持仓 |
| `BIGQMT_SIM_COMMISSION_RATE` | `sim.commission_rate` | `0.00025` | 佣金费率 |
| `BIGQMT_SIM_MIN_COMMISSION` | `sim.min_commission` | `5.0` | 最低单笔佣金 |
| `BIGQMT_SIM_STAMP_TAX_RATE` | `sim.stamp_tax_rate` | `0.0005` | 卖出印花税率 |
| `BIGQMT_SIM_SLIPPAGE_BPS` | `sim.slippage_bps` | `0.0` | 滑点（bps） |

#### 撮合模式说明
- **`limit_or_market`（默认）**：市价单按最新价/昨收立即成交；限价买单价格 ≥ 参考价立即成交，否则挂单（状态 `50`）冻结资金，可测撤单（变 `54`）；限价卖单价格 ≤ 参考价立即成交，否则挂单冻结持仓。
- **`instant`**：所有合法委托立即全额成交。
- **`pending`**：所有合法委托先挂单（状态 `50`），可通过 `cancel_order` 撤单或 `sim_match_orders` 手动触发全部/部分成交（`55`/`56`）。

### 仿真控制 RPC 方法

可通过 `call_rpc` / `xtdata.call_method` 调用（`sim_enabled=False` 时写操作会被拒绝）：
- `sim_status`：查看仿真开关、当前参数、资产汇总与持仓/委托/成交计数（`ping` 与 `get_deployment_info` 亦携带 `sim_enabled` 字段）。
- `sim_reset`：重置仿真账户，可传入 `initial_cash`、`initial_positions`、`init_from_qmt`、`match_mode`、`t_plus_one` 临时覆写。
- `sim_set_position`：直接写入或清空某只股票的仿真持仓（参数：`stock_code`、`volume`、`available`、`cost`、`stock_name`），便于直接测试卖出/调仓。
- `sim_match_orders`：手动撮合挂起中的委托（可选参数：`order_sys_id`、`price`、`volume`），支持测试部分成交（`55`）与部撤（`53`）。

---

## 2. GUI 同步设置

在 `scripts/bridge_gui.py` 中点击 **「设置…」**，切换到 **「仿真与交易」** 选项卡：
- 勾选 **「启用 QMT 内存仿真环境」**（首次勾选时会自动勾选「允许 RPC 远程下单 / 撤单」，可按需手动调整）；
- 配置初始资金、撮合模式、T+1 开关及是否从 QMT 账户拷贝初始快照；
- 点击 **「保存」** 后自动写入 `.env` 并重新生成 `<QMT目录>/python/<单文件目标文件名>`；
- 主窗口状态栏会明确展示 `交易模式：仿真（...）` 或 `交易模式：原生 QMT`。

---

## 3. Linux 远程生成单文件与 QMT 启停

前置条件：
- Linux 已配置免密 SSH 到远程 Windows（默认别名 `win`，见 `BIGQMT_REMOTE_SSH_HOST`），且该 SSH 账户具备管理员权限；
- Windows 侧已按 [BIGQMT_AUTOLOGIN.md](BIGQMT_AUTOLOGIN.md) 开启 QMT 自动登录与策略自动运行；
- 拷贝优先使用已挂载的 CIFS 目录（默认 `/mnt/gjzq_qmt_ceshi_new/python`），未挂载时自动回退或指定 `--transport scp`。

### 统一命令：`scripts/remote_qmt.py`

```bash
# 1. 查看远程 Windows QMT 进程与端口状态
python3 scripts/remote_qmt.py status

# 2. 单独启停 / 重启远程 QMT（精准限定目标 bin.x64 目录，不误杀同机其他 QMT）
python3 scripts/remote_qmt.py stop
python3 scripts/remote_qmt.py start
python3 scripts/remote_qmt.py restart

# 3. 构建开启仿真模式的加密单文件 BIGQMT.py，拷贝至远程并重启 QMT
python3 scripts/remote_qmt.py deploy --sim --allow-orders --restart

# 4. 恢复原生模式（关闭仿真）并重启 QMT
python3 scripts/remote_qmt.py deploy --no-sim --restart

# 5. 生成明文单文件并通过 SCP 拷贝（不依赖 CIFS 挂载）
python3 scripts/remote_qmt.py deploy --plain --sim --allow-orders --transport scp --restart
```

### 兼容脚本：`scripts/build_encrypt_bigqmt.sh`

```bash
# 构建仿真加密单文件并拷贝后远程重启 QMT
bash scripts/build_encrypt_bigqmt.sh --sim --allow-orders --restart-qmt

# 仅构建明文单文件并拷贝
bash scripts/build_encrypt_bigqmt.sh --plain --sim --allow-orders
```
