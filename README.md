# bigqmt-adapter

本项目是个人学习与技术研究的产物，不是面向公众的产品。

项目 fork 自 [litaolemo/xtquant_big_convert](https://github.com/litaolemo/xtquant_big_convert)，由于在其基础之上改动了太多，遂重新起名 bigqmt-adapter。

## 项目状态

> ***券商 QMT 环境是禁止使用文件读写和 SOCKET 连接。*** 本项目不改变这一限制。仓库中的相关代码与文档仅供研究。请在模拟或明确获准的环境中使用。

## 免责声明

- 本项目仅供学习与技术研究使用。**请在法律法规允许的范围内使用本项目**；使用前请自行确认你的使用行为符合所在国家/地区的法律法规、证券交易所规则以及券商客户协议的要求。
- 本项目不构成任何投资建议，不提供投资咨询服务。基于本项目进行的任何交易操作，其风险与后果由使用者本人承担，与作者无关。
- 本项目按"现状"（AS IS）提供，不附带任何明示或默示的保证。因使用或无法使用本项目导致的任何直接或间接损失（包括但不限于资金损失、数据错误、交易故障、账户异常），作者不承担任何责任。
- **任何人对本项目进行修改、二次开发或再分发的行为及其后果，均与原作者无关**，由行为人自行承担全部责任。
- 接入真实交易账户前，请充分了解程序化交易的风险，自行做好权限控制与风控措施。远程下单能力默认关闭（`rpc_allow_order_methods=False`），显式开启即视为你已知晓并接受上述条款。

使用本项目即表示你已阅读、理解并接受以上全部条款。

## 项目架构

```mermaid

flowchart LR
    subgraph Windows["Windows"]
        direction LR
        BigQMT("BigQMT") -->|"shm / pipe / wm_copydata / serial"| Bridge("bridge<br/>Windows app")
    end

    Bridge --> Valkey("valkey[redis]")
    Client("Client Python") -->|rpc| Valkey

    style Windows fill:none,stroke:#888,stroke-width:2px,stroke-dasharray:6 5

```

## 安装

项目不提供 pypi 包，请使用源码安装，并自行安装 Valkey 客户端和其依赖：

```bash
pip install "."
```

项目仅支持 **Python 3.12 系列版本**（3.12.x，不接受 3.13 及以上），适用于客户端、QMT 策略和独立串口桥接。直连 Valkey 的 QMT 策略需在实际运行的解释器中安装 `valkey`。客户端和策略可连接同一个 Valkey 服务。

外部客户端、CLI 和串口桥接会读取启动目录中的 `.env`。可参照 [`.env.example`](.env.example) 设置 `BIGQMT_ACCOUNT_ID` 和 Valkey 连接参数。显式传入的参数优先，其次是 `.env`，再按各入口原有顺序读取其他配置。QMT 策略沿用部署配置和进程环境，`bigqmt-init` 可在 QMT 外读取 `.env` 的账号和 Valkey 分项值，作为生成部署配置的默认值。

Windows 客户端，用于控制串口 / 命名管道 / 窗口消息 / 共享内存四种本机适配器经独立桥接接入 VK（共享内存亦支持关闭桥接、仅保留 Windows 本机 Python 直连），以及 QMT 终端的启停。

![demo](docs/images/serial_bridge.png)

## 契约与验证

- 实现细节、架构边界与行为契约以 `src/` 和 `tests/` 为准（参见 [AGENTS.md](AGENTS.md) 中的守护测试集）。
- 版本变更记录见 [CHANGELOG.md](CHANGELOG.md)。

## License

MIT，见 [LICENSE](LICENSE)。
