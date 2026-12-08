#!/usr/bin/env python3
# coding: utf-8
"""Linux 侧单文件策略构建、部署到远程 Windows 及远程 QMT 启停工具。

典型用法：
  # 查看远程 Windows QMT 状态
  python scripts/remote_qmt.py status

  # 仅启停 / 重启远程 QMT（自动登录 + 策略自动运行即完成策略重启）
  python scripts/remote_qmt.py stop
  python scripts/remote_qmt.py start
  python scripts/remote_qmt.py restart

  # 构建开启仿真模式的加密单文件 BIGQMT.py，拷贝到远程并重启 QMT
  python scripts/remote_qmt.py deploy --sim --allow-orders --restart

  # 构建明文单文件并通过 SCP 拷贝（未挂载 CIFS 时）
  python scripts/remote_qmt.py deploy --plain --transport scp --restart
"""

import argparse
import base64
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
TOOLS_DIR = ROOT_DIR / "tools"
SCRIPTS_DIR = ROOT_DIR / "scripts"
BUILD_SCRIPT = TOOLS_DIR / "build_single_file.py"
CRYPTO_SCRIPT = SCRIPTS_DIR / "qmt_crypto.py"

DEFAULT_SSH_HOST = "win"
DEFAULT_WIN_QMT_DIR = r"D:\gjzq_qmt_ceshi_new"
DEFAULT_WIN_EXE = "XtItClient.exe"
DEFAULT_DEPLOY_DIR = "/mnt/gjzq_qmt_ceshi_new/python"
DEFAULT_ENCRYPTED_NAME = "BIGQMT.py"
DEFAULT_PLAIN_NAME = "BIGQMT_VK_DRYRUN_ALL_IN_ONE.py"
DEFAULT_READY_PORT = 58600
QMT_PROCESS_NAMES = (
    "XtItClient.exe",
    "XtMiniQmt.exe",
    "miniquote.exe",
    "BrokerProxy.exe",
    "minibroker.exe",
)
SIM_MATCH_MODES = ("limit_or_market", "instant", "pending")
_ENV_LINE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$")
_SECRET_KEYS = frozenset({
    "BIGQMT_LOGIN_PASSWORD",
    "BIGQMT_VK_PASSWORD",
    "BIGQMT_VK_URL",
    "BIGQMT_SERIAL_VK_URL",
    "BIGQMT_PIPE_VK_URL",
    "BIGQMT_COPYDATA_VK_URL",
    "BIGQMT_SHM_VK_URL",
})


class RemoteQmtError(RuntimeError):
    """远程部署或 QMT 控制操作失败。"""


def parse_env_file(path):
    """读取 .env 文件中的键值（不展开变量，忽略注释）。"""
    values = {}
    if not path or not os.path.isfile(path):
        return values
    with open(path, encoding="utf-8-sig") as handle:
        for line in handle:
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            match = _ENV_LINE.match(line)
            if not match:
                continue
            key = match.group(1)
            raw = match.group(2).strip()
            if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in ("'", '"'):
                raw = raw[1:-1]
            elif " #" in raw:
                raw = raw.split(" #", 1)[0].rstrip()
            values[key] = raw
    return values


def format_env_line(key, value):
    text = "" if value is None else str(value)
    if any(ch in text for ch in (" ", "\t", "#", '"', "'", "\\")):
        escaped = text.replace("\\", "\\\\").replace('"', '\\"')
        return f'{key}="{escaped}"'
    return f"{key}={text}"


def normalize_win_qmt_dir(raw_path):
    """把 D:/gjzq_qmt_ceshi_new 或 bin.x64 路径规范化为 Windows 安装根目录。"""
    text = str(raw_path or "").strip().strip('"').strip("'")
    if not text:
        raise RemoteQmtError("远程 Windows QMT 目录不能为空（--win-qmt-dir 或 BIGQMT_REMOTE_QMT_DIR）")
    text = text.replace("/", "\\").rstrip("\\")
    lower = text.lower()
    if lower.endswith(".exe"):
        text = text.rsplit("\\", 1)[0]
        lower = text.lower()
    if lower.endswith("\\bin.x64"):
        text = text[:-len("\\bin.x64")]
    return text


def win_scp_path(win_dir, filename):
    """将 Windows 目录和文件名转为 OpenSSH scp 兼容目标路径（正斜杠）。"""
    base = normalize_win_qmt_dir(win_dir).replace("\\", "/")
    return f"{base}/python/{filename}"


def encode_powershell(script):
    """将 PowerShell 脚本编码为 UTF-16LE Base64，彻底避免 SSH/cmd 转义与编码问题。"""
    return base64.b64encode(script.encode("utf-16-le")).decode("ascii")


def _ps_quote(text):
    return "'" + str(text).replace("'", "''") + "'"


def build_status_ps(win_qmt_dir, ready_port=DEFAULT_READY_PORT):
    bin_dir = normalize_win_qmt_dir(win_qmt_dir) + r"\bin.x64"
    names_ps = "@(" + ",".join(_ps_quote(n.lower()) for n in QMT_PROCESS_NAMES) + ")"
    return f"""
$ErrorActionPreference = 'Stop'
$target = {_ps_quote(bin_dir.lower())}
$wanted = {names_ps}
$procs = @(Get-CimInstance Win32_Process | Where-Object {{
    $_.ExecutablePath -and ($wanted -contains $_.Name.ToLower()) -and
    ([System.IO.Path]::GetDirectoryName($_.ExecutablePath).ToLower() -eq $target)
}} | Select-Object ProcessId, Name, SessionId, ExecutablePath)
$portOpen = $false
try {{
    $client = New-Object System.Net.Sockets.TcpClient
    $iar = $client.BeginConnect('127.0.0.1', {int(ready_port)}, $null, $null)
    if ($iar.AsyncWaitHandle.WaitOne(800, $false)) {{
        $client.EndConnect($iar)
        $portOpen = $true
    }}
    $client.Close()
}} catch {{
    $portOpen = $false
}}
[PSCustomObject]@{{
    bin_dir = {_ps_quote(bin_dir)}
    running = ($procs.Count -gt 0)
    port = {int(ready_port)}
    port_listening = $portOpen
    processes = $procs
}} | ConvertTo-Json -Depth 4 -Compress
""".strip()


def build_stop_ps(win_qmt_dir, grace_seconds=5.0, timeout_seconds=60.0):
    bin_dir = normalize_win_qmt_dir(win_qmt_dir) + r"\bin.x64"
    names_ps = "@(" + ",".join(_ps_quote(n.lower()) for n in QMT_PROCESS_NAMES) + ")"
    return f"""
$ErrorActionPreference = 'Stop'
$target = {_ps_quote(bin_dir.lower())}
$wanted = {names_ps}
function Get-ScopedProcs {{
    @(Get-CimInstance Win32_Process | Where-Object {{
        $_.ExecutablePath -and ($wanted -contains $_.Name.ToLower()) -and
        ([System.IO.Path]::GetDirectoryName($_.ExecutablePath).ToLower() -eq $target)
    }})
}}
$initial = Get-ScopedProcs
if ($initial.Count -eq 0) {{
    [PSCustomObject]@{{ stopped = $true; already_stopped = $true; killed_pids = @() }} | ConvertTo-Json -Compress
    exit 0
}}
$pids = @($initial | ForEach-Object {{ [int]$_.ProcessId }})
foreach ($p in $initial) {{
    if ($p.Name.ToLower() -in @('xtitclient.exe', 'xtminiqmt.exe')) {{
        try {{
            $procObj = Get-Process -Id $p.ProcessId -ErrorAction SilentlyContinue
            if ($procObj) {{ $null = $procObj.CloseMainWindow() }}
        }} catch {{}}
    }}
}}
$graceDeadline = (Get-Date).AddSeconds({float(grace_seconds)})
while ((Get-Date) -lt $graceDeadline) {{
    if ((Get-ScopedProcs).Count -eq 0) {{ break }}
    Start-Sleep -Milliseconds 400
}}
$remaining = Get-ScopedProcs
foreach ($p in $remaining) {{
    try {{ Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }} catch {{}}
}}
$deadline = (Get-Date).AddSeconds({float(timeout_seconds)})
while ((Get-Date) -lt $deadline) {{
    $left = Get-ScopedProcs
    if ($left.Count -eq 0) {{
        [PSCustomObject]@{{ stopped = $true; already_stopped = $false; killed_pids = $pids }} | ConvertTo-Json -Compress
        exit 0
    }}
    Start-Sleep -Milliseconds 500
}}
$leftPids = @((Get-ScopedProcs) | ForEach-Object {{ [int]$_.ProcessId }})
[PSCustomObject]@{{ stopped = $false; already_stopped = $false; killed_pids = $pids; remaining_pids = $leftPids }} | ConvertTo-Json -Compress
exit 1
""".strip()


def build_start_ps(win_qmt_dir, win_exe=DEFAULT_WIN_EXE, win_user="", force=False):
    root = normalize_win_qmt_dir(win_qmt_dir)
    bin_dir = root + r"\bin.x64"
    exe_path = bin_dir + "\\" + str(win_exe or DEFAULT_WIN_EXE)
    exe_name = os.path.basename(str(win_exe or DEFAULT_WIN_EXE)).lower()
    force_literal = "$true" if force else "$false"
    return f"""
$ErrorActionPreference = 'Stop'
$binDir = {_ps_quote(bin_dir)}
$exePath = {_ps_quote(exe_path)}
$exeName = {_ps_quote(exe_name)}
if (-not (Test-Path -LiteralPath $exePath)) {{
    throw "找不到 QMT 可执行文件: $exePath"
}}
$existing = @(Get-CimInstance Win32_Process | Where-Object {{
    $_.ExecutablePath -and ($_.Name.ToLower() -eq $exeName) -and
    ([System.IO.Path]::GetDirectoryName($_.ExecutablePath).ToLower() -eq $binDir.ToLower())
}} | Select-Object ProcessId, Name, SessionId, ExecutablePath)
if ($existing.Count -gt 0 -and -not {force_literal}) {{
    [PSCustomObject]@{{
        started = $false
        already_running = $true
        exe_path = $exePath
        processes = $existing
    }} | ConvertTo-Json -Depth 4 -Compress
    exit 0
}}
$runUser = {_ps_quote(win_user)}
if (-not $runUser) {{
    try {{
        $cs = Get-CimInstance Win32_ComputerSystem
        if ($cs -and $cs.UserName) {{ $runUser = $cs.UserName }}
    }} catch {{}}
}}
if (-not $runUser) {{
    $runUser = "$env:USERDOMAIN\\$env:USERNAME"
}}
$taskName = "BigQmtRemoteLaunch_" + ([guid]::NewGuid().ToString("N").Substring(0, 10))
try {{
    $action = New-ScheduledTaskAction -Execute $exePath -WorkingDirectory $binDir
    $principal = New-ScheduledTaskPrincipal -UserId $runUser -LogonType Interactive -RunLevel Highest
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    $null = Register-ScheduledTask -TaskName $taskName -Action $action -Principal $principal -Settings $settings -Force
    Start-ScheduledTask -TaskName $taskName
    $deadline = (Get-Date).AddSeconds(20)
    $launched = @()
    while ((Get-Date) -lt $deadline) {{
        $launched = @(Get-CimInstance Win32_Process | Where-Object {{
            $_.ExecutablePath -and ($_.Name.ToLower() -eq $exeName) -and
            ([System.IO.Path]::GetDirectoryName($_.ExecutablePath).ToLower() -eq $binDir.ToLower())
        }} | Select-Object ProcessId, Name, SessionId, ExecutablePath)
        if ($launched.Count -gt 0) {{ break }}
        Start-Sleep -Milliseconds 500
    }}
    if ($launched.Count -eq 0) {{
        throw "已通过计划任务触发启动（用户 $runUser），但 20 秒内未检测到 $exePath 进程（请确认 Windows 已登录交互桌面）"
    }}
    [PSCustomObject]@{{
        started = $true
        already_running = $false
        user = $runUser
        exe_path = $exePath
        processes = $launched
    }} | ConvertTo-Json -Depth 4 -Compress
}} finally {{
    try {{ Unregister-ScheduledTask -TaskName $taskName -Confirm:$false -ErrorAction SilentlyContinue }} catch {{}}
}}
""".strip()


def run_remote_powershell(ssh_host, script, timeout=120, runner=subprocess.run):
    """通过 SSH 执行 Base64 编码的 PowerShell 脚本并解析末尾 JSON。"""
    encoded = encode_powershell(script)
    cmd = [
        "ssh",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=10",
        str(ssh_host),
        "powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded,
    ]
    completed = runner(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    stdout = (completed.stdout or b"").decode("utf-8", errors="replace").strip()
    stderr = (completed.stderr or b"").decode("utf-8", errors="replace").strip()
    if completed.returncode != 0:
        detail = stderr or stdout or f"exit={completed.returncode}"
        raise RemoteQmtError(f"远程命令执行失败（ssh {ssh_host}, exit={completed.returncode}）：{detail}")
    # 提取最后一行 JSON（忽略 SSH banner / 警告信息）
    for line in reversed(stdout.splitlines()):
        candidate = line.strip()
        if candidate.startswith("{") and candidate.endswith("}"):
            try:
                return json.loads(candidate)
            except json.JSONDecodeError:
                pass
    raise RemoteQmtError(f"远程 PowerShell 未返回有效 JSON：{stdout or stderr}")


def remote_status(ssh_host, win_qmt_dir, ready_port=DEFAULT_READY_PORT, runner=subprocess.run):
    return run_remote_powershell(
        ssh_host,
        build_status_ps(win_qmt_dir, ready_port=ready_port),
        timeout=30,
        runner=runner,
    )


def remote_stop(ssh_host, win_qmt_dir, grace_seconds=5.0, timeout_seconds=60.0, runner=subprocess.run):
    return run_remote_powershell(
        ssh_host,
        build_stop_ps(win_qmt_dir, grace_seconds=grace_seconds, timeout_seconds=timeout_seconds),
        timeout=max(30, int(timeout_seconds) + 20),
        runner=runner,
    )


def remote_start(
    ssh_host,
    win_qmt_dir,
    win_exe=DEFAULT_WIN_EXE,
    win_user="",
    ready_port=DEFAULT_READY_PORT,
    wait_ready=True,
    ready_timeout=180.0,
    force=False,
    runner=subprocess.run,
):
    result = run_remote_powershell(
        ssh_host,
        build_start_ps(win_qmt_dir, win_exe=win_exe, win_user=win_user, force=force),
        timeout=60,
        runner=runner,
    )
    if wait_ready and ready_port and int(ready_port) > 0:
        deadline = time.monotonic() + float(ready_timeout)
        started_at = time.monotonic()
        ready = False
        while time.monotonic() < deadline:
            st = remote_status(ssh_host, win_qmt_dir, ready_port=ready_port, runner=runner)
            if st.get("port_listening"):
                ready = True
                result["ready"] = True
                result["ready_seconds"] = round(time.monotonic() - started_at, 1)
                result["processes"] = st.get("processes", result.get("processes"))
                break
            time.sleep(2.0)
        if not ready:
            result["ready"] = False
            raise RemoteQmtError(
                f"QMT 进程已启动，但在 {int(ready_timeout)}s 内未检测到 FormulaServer 端口 {ready_port} 就绪"
            )
    return result


def remote_restart(
    ssh_host,
    win_qmt_dir,
    win_exe=DEFAULT_WIN_EXE,
    win_user="",
    ready_port=DEFAULT_READY_PORT,
    wait_ready=True,
    ready_timeout=180.0,
    grace_seconds=5.0,
    runner=subprocess.run,
):
    stop_res = remote_stop(
        ssh_host, win_qmt_dir, grace_seconds=grace_seconds, runner=runner
    )
    time.sleep(1.0)
    start_res = remote_start(
        ssh_host,
        win_qmt_dir,
        win_exe=win_exe,
        win_user=win_user,
        ready_port=ready_port,
        wait_ready=wait_ready,
        ready_timeout=ready_timeout,
        runner=runner,
    )
    return {"stop": stop_res, "start": start_res}


def resolve_python_bin():
    explicit = os.environ.get("PYTHON_BIN", "").strip()
    if explicit:
        return explicit
    venv_py = ROOT_DIR / ".venv" / "bin" / "python"
    if venv_py.is_file() and os.access(venv_py, os.X_OK):
        return str(venv_py)
    return sys.executable


def build_deploy_env(base_env_file=None, overrides=None):
    """合并仓库 .env 与命令行覆写参数，剥离凭据键。"""
    values = {}
    env_path = base_env_file or str(ROOT_DIR / ".env")
    for key, val in parse_env_file(env_path).items():
        if key.startswith("BIGQMT_") and key not in _SECRET_KEYS:
            values[key] = val
    for key, val in dict(overrides or {}).items():
        if val is not None and key not in _SECRET_KEYS:
            values[key] = str(val)
    return values


def build_and_deploy_single_file(
    *,
    python_bin=None,
    env_file=None,
    env_overrides=None,
    build_out=None,
    encrypt=True,
    encrypted_out=None,
    crypto_password="",
    target_name="",
    deploy_dir=DEFAULT_DEPLOY_DIR,
    ssh_host=DEFAULT_SSH_HOST,
    win_qmt_dir=DEFAULT_WIN_QMT_DIR,
    transport="auto",
    no_copy=False,
    runner=subprocess.run,
):
    """在 Linux 侧生成单文件策略（可选加密）并拷贝到远程 Windows QMT 目录。"""
    py = python_bin or resolve_python_bin()
    if not BUILD_SCRIPT.is_file():
        raise RemoteQmtError(f"找不到构建脚本：{BUILD_SCRIPT}")
    if encrypt and not CRYPTO_SCRIPT.is_file():
        raise RemoteQmtError(f"找不到加密脚本：{CRYPTO_SCRIPT}")

    build_out_path = Path(build_out or (ROOT_DIR / "src" / DEFAULT_PLAIN_NAME)).resolve()
    build_out_path.parent.mkdir(parents=True, exist_ok=True)
    merged_env = build_deploy_env(env_file, env_overrides)

    with tempfile.TemporaryDirectory(prefix="bigqmt-remote-build-") as tmp_dir:
        tmp_dotenv = Path(tmp_dir) / ".env"
        tmp_dotenv.write_text(
            "\n".join(format_env_line(k, v) for k, v in sorted(merged_env.items())) + "\n",
            encoding="utf-8",
        )
        run_env = os.environ.copy()
        run_env["BIGQMT_BUILD_OUT"] = str(build_out_path)
        completed = runner(
            [py, str(BUILD_SCRIPT)],
            cwd=tmp_dir,
            env=run_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        build_output = (completed.stdout or b"").decode("utf-8", errors="replace").strip()
        if completed.returncode != 0:
            raise RemoteQmtError(f"单文件构建失败（exit={completed.returncode}）：\n{build_output}")

    artifact_path = build_out_path
    if encrypt:
        enc_path = Path(encrypted_out or (ROOT_DIR / "dist" / DEFAULT_ENCRYPTED_NAME)).resolve()
        enc_path.parent.mkdir(parents=True, exist_ok=True)
        crypto_cmd = [
            py, str(CRYPTO_SCRIPT),
            "encrypt", "-f", str(build_out_path), "-o", str(enc_path), "--force",
        ]
        if crypto_password:
            crypto_cmd += ["--password", str(crypto_password)]
        completed = runner(
            crypto_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        crypto_output = (completed.stdout or b"").decode("utf-8", errors="replace").strip()
        if completed.returncode != 0:
            raise RemoteQmtError(f"策略加密失败（exit={completed.returncode}）：\n{crypto_output}")
        artifact_path = enc_path

    final_name = (target_name or "").strip() or (
        artifact_path.name if encrypt else (merged_env.get("BIGQMT_SINGLE_FILE_NAME") or DEFAULT_PLAIN_NAME)
    )
    result = {
        "build_out": str(build_out_path),
        "artifact": str(artifact_path),
        "encrypted": bool(encrypt),
        "target_name": final_name,
        "build_output": build_output,
        "copied": False,
        "transport": "",
        "destination": "",
    }
    if no_copy:
        return result

    chosen = str(transport or "auto").strip().lower()
    if chosen not in ("auto", "cifs", "scp"):
        raise RemoteQmtError(f"不支持的拷贝方式：{transport}（可选 auto / cifs / scp）")
    deploy_dir_path = Path(deploy_dir) if deploy_dir else None
    use_cifs = chosen == "cifs" or (chosen == "auto" and deploy_dir_path is not None and deploy_dir_path.is_dir())

    if use_cifs:
        if deploy_dir_path is None or not deploy_dir_path.is_dir():
            raise RemoteQmtError(f"目标 CIFS 挂载目录不存在或未挂载：{deploy_dir}")
        dest_file = deploy_dir_path / final_name
        shutil.copy2(str(artifact_path), str(dest_file))
        result.update({
            "copied": True,
            "transport": "cifs",
            "destination": str(dest_file),
            "bytes": dest_file.stat().st_size,
        })
    else:
        remote_target = f"{ssh_host}:{win_scp_path(win_qmt_dir, final_name)}"
        completed = runner(
            ["scp", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", str(artifact_path), remote_target],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        scp_out = (completed.stdout or b"").decode("utf-8", errors="replace").strip()
        if completed.returncode != 0:
            raise RemoteQmtError(f"SCP 拷贝失败（{remote_target}, exit={completed.returncode}）：{scp_out}")
        result.update({
            "copied": True,
            "transport": "scp",
            "destination": remote_target,
            "bytes": artifact_path.stat().st_size,
        })
    return result


def _defaults_from_env(env_file=None):
    dotenv = parse_env_file(env_file or str(ROOT_DIR / ".env"))

    def pick(key, default):
        return (os.environ.get(key) or dotenv.get(key) or default).strip()

    return {
        "ssh_host": pick("BIGQMT_REMOTE_SSH_HOST", DEFAULT_SSH_HOST),
        "win_qmt_dir": pick("BIGQMT_REMOTE_QMT_DIR", DEFAULT_WIN_QMT_DIR),
        "win_exe": pick("BIGQMT_REMOTE_QMT_EXE", DEFAULT_WIN_EXE),
        "win_user": pick("BIGQMT_REMOTE_USER", ""),
        "deploy_dir": pick("BIGQMT_DEPLOY_DIR", DEFAULT_DEPLOY_DIR),
        "ready_port": int(pick("BIGQMT_REMOTE_READY_PORT", "0") or 0),
    }


def _add_common_remote_args(parser, defaults):
    parser.add_argument("--ssh-host", default=defaults["ssh_host"],
                        help=f"远程 Windows SSH 主机别名/地址（默认: {defaults['ssh_host']}）")
    parser.add_argument("--win-qmt-dir", default=defaults["win_qmt_dir"],
                        help=f"远程 Windows QMT 安装目录（默认: {defaults['win_qmt_dir']}）")
    parser.add_argument("--win-exe", default=defaults["win_exe"],
                        help=f"QMT 可执行文件名（默认: {defaults['win_exe']}）")
    parser.add_argument("--win-user", default=defaults["win_user"],
                        help="拉起 QMT 的交互桌面 Windows 用户名（留空自动探测当前登录桌面用户）")
    parser.add_argument("--ready-port", type=int, default=defaults["ready_port"],
                        help="可选 FormulaServer 就绪探测端口（默认: 0 仅验证进程启动；传 58600 则额外等待端口就绪）")
    parser.add_argument("--json", action="store_true", help="以 JSON 格式输出结果")


def build_parser(defaults=None):
    defaults = defaults or _defaults_from_env()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", default="", help="指定读取的 .env 文件路径（默认仓库根目录 .env）")
    sub = parser.add_subparsers(dest="command", required=True)

    p_status = sub.add_parser("status", help="检查远程 Windows QMT 进程和端口就绪状态")
    _add_common_remote_args(p_status, defaults)

    p_stop = sub.add_parser("stop", help="精准关闭远程指定目录下的 QMT 进程")
    _add_common_remote_args(p_stop, defaults)
    p_stop.add_argument("--grace-seconds", type=float, default=5.0, help="优雅关闭等待秒数（默认 5）")
    p_stop.add_argument("--timeout", type=float, default=60.0, help="停止超时秒数（默认 60）")

    p_start = sub.add_parser("start", help="在远程 Windows 交互桌面以管理员权限启动 QMT")
    _add_common_remote_args(p_start, defaults)
    p_start.add_argument("--no-wait", action="store_true", help="启动进程后不等待 FormulaServer 端口就绪")
    p_start.add_argument("--timeout", type=float, default=180.0, help="等待端口就绪超时秒数（默认 180）")
    p_start.add_argument("--force", action="store_true", help="即使已在运行仍触发启动")

    p_restart = sub.add_parser("restart", help="重启远程 QMT 软件以重新加载策略")
    _add_common_remote_args(p_restart, defaults)
    p_restart.add_argument("--no-wait", action="store_true", help="重启后不等待 FormulaServer 端口就绪")
    p_restart.add_argument("--grace-seconds", type=float, default=5.0, help="优雅关闭等待秒数（默认 5）")
    p_restart.add_argument("--timeout", type=float, default=180.0, help="等待端口就绪超时秒数（默认 180）")

    p_deploy = sub.add_parser("deploy", help="在 Linux 生成单文件策略（可选加密）、拷贝到远程 Windows 并按需重启 QMT")
    _add_common_remote_args(p_deploy, defaults)
    p_deploy.add_argument("--build-out", default="", help="本地单文件输出路径")
    p_deploy.add_argument("-o", "--output", default="", help="本地加密输出路径（默认 dist/BIGQMT.py）")
    p_deploy.add_argument("-d", "--deploy-dir", default=defaults["deploy_dir"],
                          help=f"CIFS 挂载目标目录（默认: {defaults['deploy_dir']}）")
    p_deploy.add_argument("--target-name", default="", help="拷贝到 Windows python/ 目录的目标文件名")
    p_deploy.add_argument("--transport", choices=("auto", "cifs", "scp"), default="auto",
                          help="拷贝方式：auto（优先 CIFS 挂载，缺失时回退 SCP）/ cifs / scp")
    enc_group = p_deploy.add_mutually_exclusive_group()
    enc_group.add_argument("--encrypt", dest="encrypt", action="store_true", default=True,
                           help="加密生成 BIGQMT.py（默认）")
    enc_group.add_argument("--plain", dest="encrypt", action="store_false",
                           help="不加密，直接部署明文单文件策略")
    p_deploy.add_argument("--password", default="", help="可选自定义加密参数")
    p_deploy.add_argument("--no-copy", action="store_true", help="仅本地构建，不拷贝到远程")

    sim_group = p_deploy.add_mutually_exclusive_group()
    sim_group.add_argument("--sim", dest="sim_enabled", action="store_const", const="1", default=None,
                           help="覆写开启仿真环境（BIGQMT_SIM_ENABLED=1）")
    sim_group.add_argument("--no-sim", dest="sim_enabled", action="store_const", const="0",
                           help="覆写关闭仿真环境（BIGQMT_SIM_ENABLED=0）")
    p_deploy.add_argument("--sim-cash", type=float, default=None, help="覆写仿真初始资金")
    p_deploy.add_argument("--sim-match-mode", choices=SIM_MATCH_MODES, default=None,
                          help="覆写仿真撮合模式")
    t1_group = p_deploy.add_mutually_exclusive_group()
    t1_group.add_argument("--sim-t-plus-one", dest="sim_t_plus_one", action="store_const", const="1", default=None,
                          help="覆写开启仿真 T+1 限制")
    t1_group.add_argument("--no-sim-t-plus-one", dest="sim_t_plus_one", action="store_const", const="0",
                          help="覆写关闭仿真 T+1 限制")
    qmt_init_group = p_deploy.add_mutually_exclusive_group()
    qmt_init_group.add_argument("--sim-init-from-qmt", dest="sim_init_from_qmt", action="store_const",
                                const="1", default=None, help="启动时从 QMT 账户一次性拷贝初始资金与持仓")
    qmt_init_group.add_argument("--no-sim-init-from-qmt", dest="sim_init_from_qmt", action="store_const",
                                const="0", help="使用纯虚拟初始资金与持仓")
    order_group = p_deploy.add_mutually_exclusive_group()
    order_group.add_argument("--allow-orders", dest="allow_orders", action="store_const", const="1", default=None,
                             help="覆写开启远程下单/撤单（BIGQMT_RPC_ALLOW_ORDER_METHODS=1）")
    order_group.add_argument("--no-allow-orders", dest="allow_orders", action="store_const", const="0",
                             help="覆写关闭远程下单/撤单")
    p_deploy.add_argument("--adapter", choices=("pipe", "serial", "copydata", "shm", "valkey"), default=None,
                          help="覆写单文件策略传输模式")
    p_deploy.add_argument("--restart", "--restart-qmt", dest="restart_qmt", action="store_true",
                          help="拷贝完成后自动重启远程 QMT 使新策略立即生效")
    p_deploy.add_argument("--no-wait", action="store_true", help="重启后不等待 FormulaServer 端口就绪")
    p_deploy.add_argument("--timeout", type=float, default=180.0, help="等待端口就绪超时秒数（默认 180）")
    return parser


def main(argv=None):
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--env-file", default="")
    pre_args, _ = pre.parse_known_args(argv)
    defaults = _defaults_from_env(pre_args.env_file or None)
    parser = build_parser(defaults)
    args = parser.parse_args(argv)

    try:
        if args.command == "status":
            probe_port = args.ready_port or DEFAULT_READY_PORT
            res = remote_status(args.ssh_host, args.win_qmt_dir, ready_port=probe_port)
        elif args.command == "stop":
            res = remote_stop(
                args.ssh_host, args.win_qmt_dir,
                grace_seconds=args.grace_seconds, timeout_seconds=args.timeout,
            )
        elif args.command == "start":
            res = remote_start(
                args.ssh_host, args.win_qmt_dir,
                win_exe=args.win_exe, win_user=args.win_user,
                ready_port=args.ready_port, wait_ready=not args.no_wait,
                ready_timeout=args.timeout, force=args.force,
            )
        elif args.command == "restart":
            res = remote_restart(
                args.ssh_host, args.win_qmt_dir,
                win_exe=args.win_exe, win_user=args.win_user,
                ready_port=args.ready_port, wait_ready=not args.no_wait,
                ready_timeout=args.timeout, grace_seconds=args.grace_seconds,
            )
        elif args.command == "deploy":
            overrides = {}
            if args.sim_enabled is not None:
                overrides["BIGQMT_SIM_ENABLED"] = args.sim_enabled
            if args.sim_cash is not None:
                overrides["BIGQMT_SIM_INITIAL_CASH"] = str(args.sim_cash)
            if args.sim_match_mode is not None:
                overrides["BIGQMT_SIM_MATCH_MODE"] = args.sim_match_mode
            if args.sim_t_plus_one is not None:
                overrides["BIGQMT_SIM_T_PLUS_ONE"] = args.sim_t_plus_one
            if args.sim_init_from_qmt is not None:
                overrides["BIGQMT_SIM_INIT_FROM_QMT"] = args.sim_init_from_qmt
            if args.allow_orders is not None:
                overrides["BIGQMT_RPC_ALLOW_ORDER_METHODS"] = args.allow_orders
            if args.adapter is not None:
                overrides["BIGQMT_ADAPTER"] = args.adapter
            deploy_res = build_and_deploy_single_file(
                env_file=args.env_file or None,
                env_overrides=overrides,
                build_out=args.build_out or None,
                encrypt=args.encrypt,
                encrypted_out=args.output or None,
                crypto_password=args.password,
                target_name=args.target_name,
                deploy_dir=args.deploy_dir,
                ssh_host=args.ssh_host,
                win_qmt_dir=args.win_qmt_dir,
                transport=args.transport,
                no_copy=args.no_copy,
            )
            res = {"deploy": deploy_res}
            if args.restart_qmt:
                res["restart"] = remote_restart(
                    args.ssh_host, args.win_qmt_dir,
                    win_exe=args.win_exe, win_user=args.win_user,
                    ready_port=args.ready_port, wait_ready=not args.no_wait,
                    ready_timeout=args.timeout,
                )
        else:
            parser.error(f"未知命令：{args.command}")
            return 2
    except RemoteQmtError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1

    if getattr(args, "json", False):
        print(json.dumps(res, ensure_ascii=False, indent=2))
    else:
        if args.command == "status":
            procs = res.get("processes") or []
            print(
                f"目录: {res.get('bin_dir')} | 运行中: {res.get('running')} "
                f"| 端口 {res.get('port')} 就绪: {res.get('port_listening')}"
            )
            for p in procs:
                print(f"  PID={p.get('ProcessId')} Session={p.get('SessionId')} {p.get('Name')} ({p.get('ExecutablePath')})")
        elif args.command == "stop":
            if res.get("already_stopped"):
                print("远程 QMT 已处于停止状态。")
            else:
                print(f"远程 QMT 已停止（PID: {res.get('killed_pids')}）。")
        elif args.command == "start":
            if res.get("already_running"):
                print(f"远程 QMT 已在运行：{res.get('processes')}")
            else:
                extra = f"，端口就绪耗时 {res['ready_seconds']}s" if "ready_seconds" in res else ""
                print(f"远程 QMT 已启动（用户 {res.get('user')}{extra}）：{res.get('processes')}")
        elif args.command == "restart":
            st = res["start"]
            extra = f"，端口就绪耗时 {st['ready_seconds']}s" if "ready_seconds" in st else ""
            print(f"远程 QMT 重启完成{extra}：{st.get('processes')}")
        elif args.command == "deploy":
            dep = res["deploy"]
            if dep.get("build_output"):
                print(dep["build_output"])
            if dep.get("copied"):
                print(
                    f"部署完成（{dep['transport']}）：{dep['destination']} "
                    f"({dep.get('bytes', 0)} 字节，加密={dep['encrypted']})"
                )
            else:
                print(f"本地构建完成（未拷贝）：{dep['artifact']}")
            if "restart" in res:
                st = res["restart"]["start"]
                extra = f"，端口就绪耗时 {st['ready_seconds']}s" if "ready_seconds" in st else ""
                print(f"远程 QMT 已重启{extra}：{st.get('processes')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
