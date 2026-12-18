# Changelog

本项目遵循 [Keep a Changelog](https://keepachangelog.com/) 和 [语义化版本](https://semver.org/)。

## [Unreleased]

### 变更

- 项目只支持 Python 3.12 系列：`requires-python` 由 `==3.12.15` 改为 `>=3.12,<3.13`，去掉 `Python :: 3.13` 分类器，运行时版本守卫也改为拒绝 3.12 之外的系列，并同步 `uv.lock`。
- Windows 控制台可分别配置桥接侧串口和 QMT 策略侧串口，默认分别为 `COM11` 和 `COM10`。串口模式下保存设置会拒绝两端使用同一端口。QMT 策略端口可通过 `--qmt-serial-port` 覆盖，并写入 `BIGQMT_QMT_SERIAL_PORT` 和生成的单文件策略。提交 `aee0655`。

### 移除

- 删除实验用 Windows 命名管道延迟探针 `scripts/pip_server.py`。提交 `aee0655`。

### 文档与验证

- 记录 QMT 保存密码、自动登录和终端启动后自动运行策略的设置。提交 `8fb1533`。
- 增加控制台串口设置校验、配置保存和单文件生成的回归测试。提交 `aee0655`。
- 归档大 QMT 模拟模式下共享内存与窗口消息独立桥的在线复测结果。

## [0.7.0] - 2026-12-01

### 新增

- Windows 新增共享内存独立桥 `bigqmt-shm-bridge`，可将 QMT 的 SHM 端点接回 VK，供跨机客户端调用。Windows 本机 Python 直连可以与独立桥共用同一个 QMT 端点。
- 新增 QMT 策略加解密工具和 `scripts/build_encrypt_bigqmt.sh`，可构建单文件策略、生成加密产物，并按需复制到部署目录。

### 变更

- Windows 控制台支持通过当前配置生成单文件策略，可选择 `serial`、`pipe`、`copydata` 或 `shm`。共享内存模式可在独立桥接与仅本机直连之间切换。
- 补充共享内存独立桥的配置说明和 Windows Python 环境指南，并增加覆盖真实 Windows SHM、桥接恢复和本机直连共存的回归测试。

## [0.5.3] - 2026-11-29

### 新增

- **架构治理与自动化防回归守卫**：
  - 抽取 Layer 0 基础模块 `_coerce.py`、`rpc_codec.py`、`rpc_methods.py`、`strategy_warmup.py`、`transports/_ipc_common.py`，实现核心包零循环依赖与单文件加载器兼容。
  - 将 `xtquant_compat.py` 拆分为 `client_config.py` 与 `compat/` 子包（`models` / `market_data` / `xtdata` / `xttrader`），保留原门面全部对外契约与兼容导出。
  - 从 `vk_rpc.py` 拆出 `rpc_methods.py` 与 `rpc_service.py`，从 `adapters/market_bigqmt.py` 拆出 `_market_frames.py` 与 `_financial_fields.py`。
  - 新增 `tests/test_architecture.py`（AST 依赖边界、零循环依赖、单文件构建模板同步、模块行数棘轮与静态未定义符号检查）及 `docs/ARCHITECTURE.md`。
- **同机零依赖传输与独立客户端**：支持 Named Pipe、`WM_COPYDATA`、共享内存（SHM）与串口桥接，支持在 `.env` 中配置串口号与 `rpc_allow_order_methods`，并提供 Windows 桥接控制端。
- **QMT 侧本地模拟运行**：新增 `scripts/simulate_qmt.py` 与单文件策略生成时间戳支持，提供 `adjust` 节拍日志开关（默认关闭）。

### 变更

- 统一 VK 命名规范（代码中采用 `vk`，文档与日志使用 `VK `，传输值使用 `"valkey"`）。
- 将 `bigqmt_signal_trader_vk_rpc_runtime.py` 配置解析重构为表驱动，消除重复配置解析逻辑。
- 精简 `docs/USER_GUIDE.md` 及核心项目文档，保留所有技术契约与版本约束说明。

### 修复

- 修复 `test_context_warmup.py` 对策略入口源码切片执行导致的预热测试失败，将启动预热迁入支持热重载的 `bigqmt_signal_trader.strategy_warmup`。
- 修复串口写超时后的桥接异常处理及 VK 超时导致桥接中断的问题，并支持控制台配置 VK 超时。
- 修复 QMT 侧在限制文件读写环境下日志写文件报错的问题，以及 `logging_setup.py` 在缺少标准库 `logging` 环境下的独立加载回退。
