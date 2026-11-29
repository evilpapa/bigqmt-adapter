# Changelog

本项目遵循 [Keep a Changelog](https://keepachangelog.com/) 和 [语义化版本](https://semver.org/)。

## [0.5.3] - 2026-11-29

### 新增

- **架构治理与自动化防回归守卫**：
  - 抽取 Layer 0 基础模块 `_coerce.py`、`rpc_codec.py`、`rpc_methods.py`、`strategy_warmup.py`、`transports/_ipc_common.py`，实现核心包零循环依赖与单文件加载器兼容。
  - 将 `xtquant_compat.py` 拆分为 `client_config.py` 与 `compat/` 子包（`models` / `market_data` / `xtdata` / `xttrader`），保留原门面全部对外契约与兼容导出。
  - 从 `vk_rpc.py` 拆出 `rpc_methods.py` 与 `rpc_service.py`，从 `adapters/market_bigqmt.py` 拆出 `_market_frames.py` 与 `_financial_fields.py`。
  - 新增 `tests/test_architecture.py`（AST 依赖边界、零循环依赖、单文件构建模板同步、模块行数棘轮与静态未定义符号检查）及 `docs/ARCHITECTURE.md`。
- **同机零依赖传输与独立客户端**：支持 Named Pipe、`WM_COPYDATA`、共享内存（SHM）与串口桥接，支持在 `.env` 中配置串口号与 `rpc_allow_order_methods`，并提供 Windows 桥接控制端。
- **QMT 侧本地模拟运行**：新增 `tools/simulate_qmt.py` 与单文件策略生成时间戳支持，提供 `adjust` 节拍日志开关（默认关闭）。

### 变更

- 统一 VK 命名规范（代码中采用 `vk`，文档与日志使用 `VK `，传输值使用 `"valkey"`）。
- 将 `bigqmt_signal_trader_vk_rpc_runtime.py` 配置解析重构为表驱动，消除重复配置解析逻辑。
- 精简 `docs/USER_GUIDE.md` 及核心项目文档，保留所有技术契约与版本约束说明。

### 修复

- 修复 `test_context_warmup.py` 对策略入口源码切片执行导致的预热测试失败，将启动预热迁入支持热重载的 `bigqmt_signal_trader.strategy_warmup`。
- 修复串口写超时后的桥接异常处理及 VK 超时导致桥接中断的问题，并支持控制台配置 VK 超时。
- 修复 QMT 侧在限制文件读写环境下日志写文件报错的问题，以及 `logging_setup.py` 在缺少标准库 `logging` 环境下的独立加载回退。
