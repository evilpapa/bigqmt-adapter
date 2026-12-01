# Windows 多版本 Python 环境配置指南（pyenv-win + QMT 依赖拷贝）

本文说明如何在 Windows 上使用 **pyenv-win** 同时管理 **Python 3.6** 与 **Python 3.12**，并将 QMT 客户端下载的第三方包依赖安全拷贝到 `pyenv-win` 管理的 `Lib\site-packages` 目录中。

- **适用背景**：传统 QMT 客户端内置 Python 多为 **3.6**（常见 `3.6.8`）；新版 QMT 及本项目（`bigqmt-adapter` 客户端、QMT 策略、独立串口桥接）要求 **Python 3.12+**（见 [README](../README.md) 与 [使用指南](USER_GUIDE.md)）。
- **核心优势**：多个 Python 版本独立安装、互不污染系统 `PATH`，可按目录或终端会话一键切换。

> **拷贝前务必牢记两条硬约束**
> 1. **主次版本必须严格对齐**：QMT 的 Python 3.6 依赖（含 `cp36` 编译扩展 `.pyd`）**只能**拷贝到 `pyenv` 的 `3.6.x` 目录；QMT 的 Python 3.12 依赖（含 `cp312` 编译扩展 `.pyd`）**只能**拷贝到 `pyenv` 的 `3.12.x` 目录。跨版本混拷必然导致 `ImportError` 或进程崩溃。
> 2. **位数必须一致**：QMT 的 `bin.x64` 对应 **64 位** Python。`pyenv-win` 在 64 位 Windows 上默认安装 64 位（`amd64`）版本，切勿误装 `-win32` 版本。

---

## 一、安装与配置 `pyenv-win`

### 1.1 通过 PowerShell 安装（推荐）

以普通用户身份打开 **PowerShell**，若首次运行本地/远程脚本，先放行当前用户的脚本执行策略：

```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```

下载并执行 `pyenv-win` 官方安装脚本：

```powershell
Invoke-WebRequest -UseBasicParsing -Uri "https://raw.githubusercontent.com/pyenv-win/pyenv-win/master/pyenv-win/install-pyenv-win.ps1" -OutFile "./install-pyenv-win.ps1"
& "./install-pyenv-win.ps1"
```

安装完成后可删除当前目录生成的 `./install-pyenv-win.ps1`。

> **备选方式（Git 克隆）**：如果脚本下载受限，可直接将仓库克隆到用户目录：
> ```powershell
> git clone https://github.com/pyenv-win/pyenv-win.git "$env:USERPROFILE\.pyenv"
> ```
> 然后按 1.2 节手动补齐环境变量。

### 1.2 检查环境变量与关闭 Windows 应用别名

官方脚本会自动写入用户环境变量；如手动安装或命令未生效，请确认「系统属性 → 环境变量 → 用户变量」包含以下配置：

| 变量名 | 值 |
| --- | --- |
| `PYENV` | `%USERPROFILE%\.pyenv\pyenv-win\` |
| `PYENV_ROOT` | `%USERPROFILE%\.pyenv\pyenv-win\` |
| `PYENV_HOME` | `%USERPROFILE%\.pyenv\pyenv-win\` |
| `PATH`（**置于其他 Python 路径之前**） | `%USERPROFILE%\.pyenv\pyenv-win\bin` 与 `%USERPROFILE%\.pyenv\pyenv-win\shims` |

**关闭 Windows 应用执行别名（重要）**：

Windows 10/11 默认会用 Microsoft Store 占位程序拦截 `python` 命令。打开 **系统设置 → 应用 → 高级应用设置 → 应用执行别名**，关闭以下两项：
- `应用安装程序 python.exe`
- `应用安装程序 python3.exe`

### 1.3 验证 `pyenv-win`

**关闭并重新打开 PowerShell 窗口**（使新环境变量生效），执行：

```powershell
pyenv --version
```

正常输出类似 `pyenv 3.1.1` 即表示安装成功。

---

## 二、安装并管理 Python 3.6 与 Python 3.12

### 2.1 可选：配置国内镜像加速下载

`pyenv-win` 默认从 `python.org` 下载官方 Windows 安装包，国内网络较慢时可通过环境变量 `PYTHON_BUILD_MIRROR_URL` 指定镜像源（目录结构与官方 FTP 一致）：

```powershell
# 仅当前 PowerShell 会话生效（华为云镜像示例）
$env:PYTHON_BUILD_MIRROR_URL = "https://mirrors.huaweicloud.com/python/"

# 如需长期生效，可写入用户环境变量（重开终端生效）
# [Environment]::SetEnvironmentVariable("PYTHON_BUILD_MIRROR_URL", "https://mirrors.huaweicloud.com/python/", "User")
```

也可替换为阿里云（`https://mirrors.aliyun.com/python/`）或清华源（`https://mirrors.tuna.tsinghua.edu.cn/python/`）。

### 2.2 更新版本列表并查看可装版本

先更新 `pyenv-win` 的本地版本索引，再筛选 `3.6` 与 `3.12` 可用版本：

```powershell
pyenv update
pyenv install -l | Select-String "^3\.(6|12)\."
```

版本选择说明：
- **Python 3.6**：选择 **`3.6.8`**（Python 3.6 官方最后一个提供 Windows `.exe` 安装包的发行版，3.6.9–3.6.15 仅提供源码发布）。
- **Python 3.12**：推荐选择 **`3.12.10`**（或从上述列表中选择与你本地 QMT 一致的 `3.12.x` 补丁版本）。

### 2.3 执行安装

```powershell
pyenv install 3.6.8
pyenv install 3.12.10
pyenv rehash
```

查看已安装版本列表：

```powershell
pyenv versions
```

每个版本在磁盘上完全独立，其 `Lib\site-packages` 路径分别为：

```text
%USERPROFILE%\.pyenv\pyenv-win\versions\3.6.8\Lib\site-packages
%USERPROFILE%\.pyenv\pyenv-win\versions\3.12.10\Lib\site-packages
```

### 2.4 常用版本切换命令

| 命令 | 作用域 | 说明 |
| --- | --- | --- |
| `pyenv global 3.12.10` | 全局默认 | 未指定局部/会话版本时的默认 Python（推荐设为 3.12 以匹配本项目） |
| `pyenv local 3.6.8` | 当前目录及子目录 | 在当前目录生成 `.python-version` 文件，优先级高于 `global` |
| `pyenv shell 3.6.8` | 当前终端会话 | 通过环境变量临时切换，关闭窗口后失效，优先级最高 |
| `pyenv which python` | 查询 | 显示当前生效的 `python.exe` 真实路径 |
| `pyenv rehash` | 维护 | 安装新包或新命令后刷新 `shims` 代理 |
| `pyenv uninstall <版本>` | 卸载 | 卸载指定版本 |

验证切换效果：

```powershell
pyenv global 3.12.10
python --version
pyenv which python
```

---

## 三、在 QMT 中下载包依赖并确认路径

### 3.1 在 QMT 客户端下载 Python 库

1. 登录券商 QMT 客户端（使用常规完整界面，非极简登录模式）。
2. 打开 **设置 → 交易设置 → 模型设置**（不同券商定制版入口名称略有差异，也可能位于「系统设置 → 模型设置」或策略编辑器工具栏）。
3. 点击 **下载 Python 库**（若客户端支持多版本选择，请按需分别下载对应版本的 Python 库），等待下载并解压完成。

### 3.2 定位 QMT 的 `site-packages` 并核对版本

右键点击桌面 QMT 快捷方式 → **打开文件所在位置**，即可定位到安装根目录（例如 `D:\QMT交易端`）。QMT 下载的第三方库通常位于：

```text
<QMT安装目录>\bin.x64\Lib\site-packages
```

> **提示**：部分新版或多版本 QMT 客户端可能在 `bin.x64` 下有独立版本子目录，拷贝前请务必按下方命令核实实际路径与 Python 版本。

在 PowerShell 中执行以下检查命令（将示例路径 `D:\QMT交易端` 替换为你本机的 QMT 安装目录）：

```powershell
$QmtRoot = "D:\QMT交易端"
$QmtBin = Join-Path $QmtRoot "bin.x64"
$QmtSite = Join-Path $QmtBin "Lib\site-packages"

# 1. 查看 QMT 内置 Python DLL 版本（python36.dll -> 3.6，python312.dll -> 3.12）
Get-ChildItem $QmtBin -Filter "python3*.dll" | Select-Object Name, Length

# 2. 抽样查看 site-packages 中的 .pyd 编译标签（cp36-win_amd64 -> 3.6，cp312-win_amd64 -> 3.12）
Get-ChildItem $QmtSite -Recurse -Filter "*.pyd" -ErrorAction SilentlyContinue |
    Select-Object -First 10 -ExpandProperty Name

# 3. 若目录中存在控制台版 python.exe，可直接打印精确版本和 site-packages 列表
$QmtPy = Join-Path $QmtBin "python.exe"
if (Test-Path $QmtPy) {
    & $QmtPy -c "import sys, site; print(sys.version); print(site.getsitepackages())"
}
```

核对结果对照：

| QMT 检查特征 | 对应 `pyenv-win` 目标目录 |
| --- | --- |
| `python36.dll` / `cp36-win_amd64.pyd` | `%USERPROFILE%\.pyenv\pyenv-win\versions\3.6.8\Lib\site-packages` |
| `python312.dll` / `cp312-win_amd64.pyd` | `%USERPROFILE%\.pyenv\pyenv-win\versions\3.12.10\Lib\site-packages` |

---

## 四、将 QMT 依赖拷贝到 `pyenv-win` 的 `Lib\site-packages`

> **为什么不要直接拖拽覆盖整个 `site-packages`？**
> QMT 的 `site-packages` 中可能包含旧版或不完整的 `pip` / `setuptools` / `wheel`，直接无差别覆盖极易破坏 `pyenv-win` 原本正常的 `pip` 工具链。

下面提供两种方案：需要完整复用 QMT 全部依赖时选 **方案 A**；只需引入 QMT 专有包（如 `xtquant`、`qmt_api`）而其余依赖希望用 `pip` 自行管理时选 **方案 B**。

### 方案 A：全量同步 QMT 依赖并保护 pyenv 的 `pip`（推荐）

在 PowerShell 中按需修改 `$QmtSitePackages` 与 `$PyVer`（`3.6.8` 或 `3.12.10`，必须与第三节核对出的 QMT 版本一致）：

```powershell
# 1. 配置源目录与目标 pyenv 版本（请按本机实际路径和核对后的版本修改）
$QmtSitePackages = "D:\QMT交易端\bin.x64\Lib\site-packages"
$PyVer = "3.12.10"   # 若 QMT 为 Python 3.6，请改为 "3.6.8"

$PyenvVersionDir = Join-Path $env:USERPROFILE ".pyenv\pyenv-win\versions\$PyVer"
$PyenvSitePackages = Join-Path $PyenvVersionDir "Lib\site-packages"

if (-not (Test-Path $QmtSitePackages)) { throw "未找到 QMT 源目录: $QmtSitePackages" }
if (-not (Test-Path $PyenvSitePackages)) { throw "未找到 pyenv 目标目录: $PyenvSitePackages" }

# 2. 拷贝前备份 pyenv 原始 site-packages（若尚无备份）
$BackupDir = "$PyenvSitePackages.bak"
if (-not (Test-Path $BackupDir)) {
    Copy-Item -Path $PyenvSitePackages -Destination $BackupDir -Recurse
    Write-Host "已备份原始目录至: $BackupDir"
}

# 3. 使用 robocopy 同步依赖，排除 pip/setuptools/wheel 与缓存目录
robocopy $QmtSitePackages $PyenvSitePackages /E `
    /XD pip "pip-*.dist-info" setuptools "setuptools-*.dist-info" wheel "wheel-*.dist-info" _distutils_hack pkg_resources __pycache__ `
    /XF "distutils-precedence.pth"

# robocopy 退出码 0~7 表示成功，>=8 表示发生错误
if ($LASTEXITCODE -ge 8) {
    throw "robocopy 复制失败，退出码: $LASTEXITCODE"
}

# 4. 刷新 pyenv shims
pyenv rehash
Write-Host "拷贝完成: $QmtSitePackages -> $PyenvSitePackages"
```

> **仅补充缺失包而不覆盖已有包**：如果你希望保留 `pyenv` 中已通过 `pip` 安装的新版包、只把 QMT 里缺失的包补进去，可以在上面的 `robocopy` 命令末尾追加 `/XC /XN /XO` 参数。

### 方案 B：仅按需拷贝指定包（如 `xtquant` / `qmt_api`）

如果你希望保持 `pyenv` 全局环境干净，仅将 QMT 专有包拷入对应版本的 `Lib\site-packages`，其余通用依赖通过 `pip` 或虚拟环境安装：

```powershell
$QmtSitePackages = "D:\QMT交易端\bin.x64\Lib\site-packages"
$PyVer = "3.12.10"   # 与 QMT 实际 Python 版本保持一致
$PyenvSitePackages = Join-Path $env:USERPROFILE ".pyenv\pyenv-win\versions\$PyVer\Lib\site-packages"

# 按需列出要拷贝的包名（同时复制对应的 .dist-info 元数据目录，如存在）
$Packages = @("xtquant", "qmt_api")

foreach ($pkg in $Packages) {
    $srcPkg = Join-Path $QmtSitePackages $pkg
    if (Test-Path $srcPkg) {
        Copy-Item -Path $srcPkg -Destination $PyenvSitePackages -Recurse -Force
        Write-Host "已拷贝: $pkg"
    } else {
        Write-Warning "源目录中未找到: $srcPkg"
    }

    Get-ChildItem -Path $QmtSitePackages -Directory -Filter "$pkg-*.dist-info" -ErrorAction SilentlyContinue |
        ForEach-Object {
            Copy-Item -Path $_.FullName -Destination $PyenvSitePackages -Recurse -Force
        }
}
```

> **与 `bigqmt-adapter` 同名 `xtquant` shim 共存提示**：本仓库自带 `src/xtquant/` 兼容层。如果同时把官方 `xtquant` 拷入了 `site-packages`，导入顺序取决于 `sys.path`。请用 `python -c "import importlib.util; print(importlib.util.find_spec('xtquant').origin)"` 确认实际命中的包，共存方式见 [使用指南](USER_GUIDE.md#保留原-xtquant-写法与共存)。

---

## 五、验证环境与结合本项目使用

### 5.1 验证 `pyenv` 环境与已拷贝依赖

以 `3.12.10` 为例（检查 `3.6.8` 时将版本号替换为 `3.6.8`）：

```powershell
pyenv shell 3.12.10

# 1. 确认解释器路径、版本与 site-packages 目录
python -c "import sys, site; print(sys.version); print(sys.executable); print(site.getsitepackages())"

# 2. 确认 pip 仍然可用
python -m pip --version
python -m pip list

# 3. 验证拷贝过来的典型依赖能否正常导入（按实际拷贝的包调整）
python -c "import numpy, pandas; print('numpy:', numpy.__version__, 'pandas:', pandas.__version__)"
```

如果拷贝了 `xtquant` 或 `qmt_api`，继续验证其导入路径确实位于 `pyenv` 目录内：

```powershell
python -c "import xtquant; print(xtquant.__file__)"
```

### 5.2 在 `bigqmt-adapter` 仓库中绑定 Python 3.12

本项目要求 **Python 3.12+**。在仓库根目录固定局部 Python 版本并安装依赖：

```powershell
cd D:\bigqmt-adapter
pyenv local 3.12.10
python --version

# 安装本项目及 VK 客户端依赖（需要串口桥接时可加 serial）
python -m pip install ".[valkey]"
# 或：python -m pip install ".[valkey,serial]"
```

后续部署步骤见 [部署快速开始](DEPLOY_QUICKSTART.md) 与 [使用指南](USER_GUIDE.md)。

> **注意**：本文拷贝方向是 **QMT → `pyenv-win`**。如果反向需要给 QMT 自身目录补充依赖，切勿升级 QMT 自带的 `numpy`/`pandas` 等基础库，操作前务必备份 QMT 的 `bin.x64\Lib` 目录。

---

## 六、常见问题排查

| 现象 | 常见原因 | 处理方式 |
| --- | --- | --- |
| 安装后提示 `pyenv: 无法将“pyenv”项识别为...` | 环境变量未生效或 `PATH` 缺少 `bin` / `shims` | 关闭并重开 PowerShell；按 1.2 节核对 `PYENV_ROOT` 与用户 `PATH` |
| 执行 `python` 弹出 Microsoft Store | Windows 应用执行别名拦截 | 在系统「应用执行别名」中关闭 `python.exe` 和 `python3.exe` |
| 运行 `install-pyenv-win.ps1` 报策略禁止脚本执行 | PowerShell 默认 `Restricted` 策略 | 执行 `Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser` 后重试 |
| `pyenv install` 下载极慢或报网络/SSL 错误 | 直连 `python.org` 网络不稳定或索引过旧 | 先运行 `pyenv update`，再按 2.1 节设置 `PYTHON_BUILD_MIRROR_URL` 国内镜像 |
| 拷贝后导入报 `ImportError: DLL load failed` 或找不到模块 | ① 3.6 与 3.12 跨版本混拷；② 32/64 位不一致；③ 部分包依赖 `bin.x64` 下的 C/C++ 运行时 DLL | 核对 `.pyd` 的 `cp36`/`cp312` 标签与 64 位架构；必要时安装最新 Microsoft Visual C++ Redistributable（x64） |
| 拷贝后 `pip` 报错或无法执行 | QMT 中的旧 `pip`/`setuptools` 覆盖了 `pyenv` 原生文件 | 执行 `python -m ensurepip --upgrade` 修复，或删除当前 `site-packages` 后用 `site-packages.bak` 还原再按方案 A 重新拷贝 |
| `import xtquant` 命中了非预期目录 | `PYTHONPATH`、当前工作目录或 `site-packages` 存在多个 `xtquant` | 执行 `python -c "import importlib.util; print(importlib.util.find_spec('xtquant').origin)"` 排查并调整 `sys.path` |
