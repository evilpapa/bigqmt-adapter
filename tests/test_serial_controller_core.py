# coding: utf-8
"""串口桥接图形控制台的无界面逻辑测试。"""

import os
import sys
from types import SimpleNamespace

import pytest


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import serial_controller_core as core


def test_parse_env_file_handles_quotes_comments_and_export(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "# comment\n"
        "export BIGQMT_ACCOUNT_ID=123456\n"
        "BIGQMT_QMT_DIR=\"D:/qmt\"  # trailing comment\n"
        "BIGQMT_LOGIN_PASSWORD='literal${PASSWORD}'\n"
        "BIGQMT_SERIAL_PORT=COM12\n",
        encoding="utf-8")

    values = core.parse_env_file(str(path))

    assert values["BIGQMT_ACCOUNT_ID"] == "123456"
    assert values["BIGQMT_QMT_DIR"] == "D:/qmt"
    assert values["BIGQMT_LOGIN_PASSWORD"] == "literal${PASSWORD}"
    assert values["BIGQMT_SERIAL_PORT"] == "COM12"


def test_decode_log_line_falls_back_to_gbk_for_mixed_qmt_logs():
    assert core.decode_log_line("中文".encode("utf-8")) == "中文"
    assert core.decode_log_line("统计窗口".encode("gbk")) == "统计窗口"
    assert core.decode_log_line(b"bad:\xff")  # 不抛异常


def test_decode_log_line_keeps_valid_utf8_when_the_tail_is_truncated():
    # UTF-8 被截断后剩下的字节恰好是合法 GBK，不能因此整行按 GBK 解。
    raw = "，统计窗".encode("utf-8") + "口".encode("utf-8")[:2] + b"?10s"
    raw.decode("gbk")  # 前提：这串字节确实能被 GBK 解码

    decoded = core.decode_log_line(raw)

    assert decoded == "，统计窗?10s"
    assert "\ufffd" not in decoded
    assert "缁" not in decoded


def test_decode_log_line_keeps_qmt_truncation_marker():
    raw = "adjust 节拍：ticks=104，统计窗".encode("utf-8") + \
        "口".encode("utf-8")[:2] + b"?10s"

    decoded = core.decode_log_line(raw)

    assert decoded == "adjust 节拍：ticks=104，统计窗?10s"


def test_bridge_detection_ignores_shell_processes():
    assert core._is_python_or_bridge_name("python.exe")
    assert core._is_python_or_bridge_name("python3.12.exe")
    assert core._is_python_or_bridge_name("bigqmt-serial-bridge.exe")
    assert not core._is_python_or_bridge_name("bash.exe")
    assert not core._is_python_or_bridge_name("powershell.exe")

    cmdline = ["python.exe", "-m", "bigqmt_signal_trader.serial_vk_bridge",
               "--port", "COM11"]
    assert core._is_bridge_command(cmdline)
    assert core._is_bridge_command(["python.exe", "-m", "bigqmt_signal_trader.serial_valkey_bridge"])
    assert core._command_line_port(cmdline) == "COM11"
    assert core._command_line_port(["--port=COM12"]) == "COM12"


def test_find_bridge_processes_scopes_to_the_configured_port(monkeypatch):
    monkeypatch.setattr(core, "_bridge_processes_psutil", lambda: [
        {"pid": 101, "port": "COM11", "cmdline": "a"},
        {"pid": 102, "port": "", "cmdline": "default COM11"},
        {"pid": 103, "port": "COM12", "cmdline": "other"},
    ])

    found = core.find_bridge_processes("COM11")

    assert [item["pid"] for item in found] == [101, 102]
    assert core.find_bridge_processes("COM12")[0]["pid"] == 103
    assert core.find_bridge_processes("COM99") == []


def test_find_bridge_processes_reads_windows_command_line_from_wmic(monkeypatch):
    stdout = (b"Name=python.exe\r\n"
              b"CommandLine=python.exe -m bigqmt_signal_trader.serial_vk_bridge --port COM12\r\n"
              b"ProcessId=4242\r\n\r\n")
    monkeypatch.setattr(core, "_bridge_processes_psutil", lambda: None)
    monkeypatch.setattr(core.os, "getpid", lambda: 1)
    monkeypatch.setattr(core.subprocess, "run", lambda *args, **kwargs: SimpleNamespace(stdout=stdout))

    assert [item["pid"] for item in core.find_bridge_processes("COM12")] == [4242]
    assert core.find_bridge_processes("COM11") == []


def test_normalize_qmt_root_accepts_root_bin_and_exe(tmp_path):
    root = tmp_path / "qmt"
    bin_dir = root / "bin.x64"
    bin_dir.mkdir(parents=True)
    exe = bin_dir / "XtItClient.exe"
    exe.write_bytes(b"")

    assert os.path.normcase(core.normalize_qmt_root(str(root))) == os.path.normcase(str(root))
    assert os.path.normcase(core.normalize_qmt_root(str(bin_dir))) == os.path.normcase(str(root))
    assert os.path.normcase(core.normalize_qmt_root(str(exe))) == os.path.normcase(str(root))


def test_vk_url_from_qmt_config_dict(tmp_path):
    path = tmp_path / "bigqmt_signal_trader_qmt_config.py"
    path.write_text(
        "BIGQMT_CONFIG = {\n"
        "    'host': '192.168.2.112',\n"
        "    'port': 6379,\n"
        "    'db': 5,\n"
        "    'username': '',\n"
        "    'password': '',\n"
        "}\n",
        encoding="utf-8")

    assert core.vk_url_from_config(str(path)) == "valkey://192.168.2.112:6379/5"


def test_load_config_reads_explicit_env_file(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        "BIGQMT_QMT_DIR=D:/qmt\n"
        "BIGQMT_SERIAL_PORT=COM12\n"
        "BIGQMT_SERIAL_BAUDRATE=115200\n"
        "BIGQMT_SERIAL_VK_URL=valkey://127.0.0.1:6379/7\n"
        "BIGQMT_SERIAL_VK_TIMEOUT=7.5\n"
        "BIGQMT_QMT_MODE=login\n",
        encoding="utf-8")

    config = core.load_config(env_file=str(env_file))

    assert config.env_file == str(env_file)
    assert config.account == "123456"
    assert config.qmt_root == os.path.abspath("D:/qmt")
    assert config.port == "COM12"
    assert config.baudrate == 115200
    assert config.vk_url == "valkey://127.0.0.1:6379/7"
    assert config.vk_timeout == 7.5
    assert config.qmt_mode == "login"


@pytest.mark.parametrize("timeout", ["0", "-1", "60.01", "nan", "inf", "abc"])
def test_load_config_rejects_invalid_vk_timeout(tmp_path, timeout):
    env_file = tmp_path / ".env"
    env_file.write_text(f"BIGQMT_SERIAL_VK_TIMEOUT={timeout}\n", encoding="utf-8")

    with pytest.raises(core.ConfigError, match="BIGQMT_SERIAL_VK_TIMEOUT"):
        core.load_config(env_file=str(env_file))


def test_load_config_rejects_a_missing_explicit_env_file(tmp_path):
    try:
        core.load_config(env_file=str(tmp_path / "missing.env"))
    except core.ConfigError as exc:
        assert "missing.env" in str(exc)
    else:
        raise AssertionError("missing explicit .env must be reported")


def test_load_config_uses_running_qmt_when_dir_is_unset(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("BIGQMT_ACCOUNT_ID=123456\n", encoding="utf-8")
    monkeypatch.delenv("BIGQMT_QMT_DIR", raising=False)
    monkeypatch.setattr(core, "detect_running_qmt_root", lambda: "D:/running_qmt")

    config = core.load_config(env_file=str(env_file))

    assert config.qmt_root == os.path.abspath("D:/running_qmt")


def test_bridge_command_carries_no_login_password(tmp_path, monkeypatch):
    monkeypatch.delenv("BIGQMT_SERIAL_VK_TIMEOUT", raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        "BIGQMT_LOGIN_USER=123456\n"
        "BIGQMT_LOGIN_PASSWORD=secret-value\n",
        encoding="utf-8")
    config = core.load_config(env_file=str(env_file))
    command = core.bridge_command(["python.exe"], config)

    assert "--account-id" in command
    assert "secret-value" not in command
    assert config.vk_timeout == 5.0
    assert command[command.index("--vk-timeout") + 1] == "5.0"
    assert command[:3] == ["python.exe", "-m",
                           "bigqmt_signal_trader.serial_vk_bridge"]


def test_child_env_passes_login_credentials_from_dotenv(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_LOGIN_USER=from-file\n"
        "BIGQMT_LOGIN_PASSWORD=file-password\n",
        encoding="utf-8")
    monkeypatch.delenv("BIGQMT_LOGIN_USER", raising=False)
    monkeypatch.delenv("BIGQMT_LOGIN_PASSWORD", raising=False)
    config = core.load_config(env_file=str(env_file))

    env = core.child_env(config)

    assert env["BIGQMT_LOGIN_USER"] == "from-file"
    assert env["BIGQMT_LOGIN_PASSWORD"] == "file-password"
    assert env["PYTHONIOENCODING"] == "utf-8"


def test_wrap_executable_runs_bat_through_comspec(monkeypatch):
    monkeypatch.setenv("ComSpec", "cmd.exe")

    assert core.wrap_executable("C:/scripts/python.bat") == [
        "cmd.exe", "/c", "C:/scripts/python.bat"]
    assert core.wrap_executable("C:/scripts/python.exe") == ["C:/scripts/python.exe"]


def test_log_tailer_reads_initial_tail_and_follows(tmp_path):
    path = tmp_path / "XtClient_FormulaOutput_20260101.log"
    path.write_bytes("第一行\n".encode("utf-8") + "第二行\n".encode("gbk"))
    tailer = core.LogTailer(initial_bytes=64 * 1024)

    assert tailer.switch(str(path)) == ["第一行", "第二行"]
    assert tailer.poll() == []

    with open(path, "ab") as handle:
        handle.write("third\n".encode("utf-8"))
    assert tailer.poll() == ["third"]
    tailer.close()


def test_log_tailer_reopens_after_truncation(tmp_path):
    path = tmp_path / "log.txt"
    path.write_text("one\ntwo\n", encoding="utf-8")
    tailer = core.LogTailer()
    assert tailer.switch(str(path)) == ["one", "two"]

    path.write_text("new\n", encoding="utf-8")
    assert tailer.poll() == ["new"]
    tailer.close()


def test_qmt_log_path_uses_local_date(tmp_path):
    path = core.qmt_log_path(str(tmp_path), day="20261124")
    assert path == os.path.join(str(tmp_path), "userdata", "log",
                               "XtClient_FormulaOutput_20261124.log")
    assert core.qmt_log_path("") == ""


def test_qmt_requires_elevation_reads_the_manifest(tmp_path):
    elevated = tmp_path / "elevated.exe"
    elevated.write_bytes(
        b"<requestedExecutionLevel level='requireAdministrator' uiAccess='false'/>")
    normal = tmp_path / "normal.exe"
    normal.write_bytes(b"<requestedExecutionLevel level='asInvoker'/>")

    assert core.qmt_requires_elevation(str(elevated)) is True
    assert core.qmt_requires_elevation(str(normal)) is False
    assert core.qmt_requires_elevation(str(tmp_path / "missing.exe")) is False
    assert core.qmt_requires_elevation("") is False


def test_is_admin_returns_a_bool():
    assert isinstance(core.is_admin(), bool)


def test_relaunch_as_admin_returns_false_when_not_windows(monkeypatch):
    monkeypatch.setattr(core, "IS_WINDOWS", False)

    assert core.relaunch_as_admin(["--autostart"]) is False


def test_format_env_value_quotes_only_when_needed():
    assert core.format_env_value("plain") == "plain"
    assert core.format_env_value("") == ""
    assert core.format_env_value("has space") == '"has space"'
    assert core.format_env_value("has#hash") == '"has#hash"'
    assert core.format_env_value('quote"inside') == '"quote\\"inside"'


def test_update_env_file_round_trips_passwords_and_keeps_comments(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "# 保留注释\n"
        "BIGQMT_ACCOUNT_ID=old\n"
        "BIGQMT_OBSOLETE=1\n",
        encoding="utf-8")

    core.update_env_file(
        str(path),
        {
            "BIGQMT_ACCOUNT_ID": "123456",
            "BIGQMT_LOGIN_PASSWORD": 'p@ss word#1"\\',
            "BIGQMT_LOGIN_USER": "",
        },
        remove_keys=("BIGQMT_OBSOLETE",))

    text = path.read_text(encoding="utf-8")
    assert "# 保留注释" in text
    assert "BIGQMT_OBSOLETE" not in text
    values = core.parse_env_file(str(path))
    assert values["BIGQMT_ACCOUNT_ID"] == "123456"
    assert values["BIGQMT_LOGIN_PASSWORD"] == 'p@ss word#1"\\'
    assert values["BIGQMT_LOGIN_USER"] == ""


def test_build_and_parse_vk_url():
    url = core.build_vk_url("192.168.2.112", 6379, 5, "user", "p@ss word")
    assert url == "valkey://user:p%40ss%20word@192.168.2.112:6379/5"
    assert core.parse_vk_url(url) == {
        "host": "192.168.2.112", "port": 6379, "db": 5,
        "username": "user", "password": "p@ss word",
    }
    assert core.build_vk_url("127.0.0.1:6380", 6379, 0) == "valkey://127.0.0.1:6380/0"
    assert core.build_vk_url("") == ""


def test_load_config_reads_vk_parts_and_login_credentials(tmp_path, monkeypatch):
    for key in ("BIGQMT_VK_HOST", "BIGQMT_VK_PORT", "BIGQMT_VK_DB",
                "BIGQMT_VK_USERNAME", "BIGQMT_VK_PASSWORD",
                "BIGQMT_SERIAL_VK_URL", "BIGQMT_VK_URL",
                "BIGQMT_LOGIN_USER", "BIGQMT_LOGIN_PASSWORD"):
        monkeypatch.delenv(key, raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        "BIGQMT_VK_HOST=10.0.0.5\n"
        "BIGQMT_VK_PORT=6380\n"
        "BIGQMT_VK_DB=3\n"
        "BIGQMT_VK_USERNAME=valkey-user\n"
        "BIGQMT_VK_PASSWORD=valkey-pass\n"
        "BIGQMT_LOGIN_USER=login-user\n"
        "BIGQMT_LOGIN_PASSWORD=login-pass\n",
        encoding="utf-8")

    config = core.load_config(env_file=str(env_file))

    assert config.vk_url == "valkey://valkey-user:valkey-pass@10.0.0.5:6380/3"
    assert (config.vk_host, config.vk_port, config.vk_db) == ("10.0.0.5", 6380, 3)
    assert config.vk_username == "valkey-user"
    assert config.vk_password == "valkey-pass"
    assert config.login_credentials() == ("login-user", "login-pass")


def test_load_config_supports_four_local_adapter_modes(tmp_path, monkeypatch):
    for key in ("BIGQMT_ADAPTER", "BIGQMT_PIPE_NAME", "BIGQMT_COPYDATA_WINDOW",
                "BIGQMT_SHM_NAMESPACE", "BIGQMT_SHM_MAX_REQUEST_BYTES",
                "BIGQMT_SHM_MAX_RESPONSE_BYTES", "BIGQMT_SERIAL_VK_URL",
                "BIGQMT_PIPE_VK_URL", "BIGQMT_COPYDATA_VK_URL", "BIGQMT_VK_URL"):
        monkeypatch.delenv(key, raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        "BIGQMT_ADAPTER=pipe\n"
        "BIGQMT_PIPE_NAME=my_pipe\n"
        "BIGQMT_COPYDATA_WINDOW=my_window\n"
        "BIGQMT_SHM_NAMESPACE=my_shm\n"
        "BIGQMT_SHM_MAX_REQUEST_BYTES=4096\n"
        "BIGQMT_SHM_MAX_RESPONSE_BYTES=65536\n"
        "BIGQMT_PIPE_VK_URL=valkey://127.0.0.1:6379/7\n",
        encoding="utf-8")

    config = core.load_config(env_file=str(env_file))

    assert config.adapter == "pipe"
    assert config.adapter_label == "命名管道"
    assert config.requires_bridge
    assert config.adapter_endpoint == "my_pipe"
    assert config.vk_url == "valkey://127.0.0.1:6379/7"
    assert config.shm_namespace == "my_shm"
    assert config.shm_max_request_bytes == 4096
    assert config.shm_max_response_bytes == 65536


def test_bridge_command_uses_each_adapter_endpoint(tmp_path, monkeypatch):
    for key in ("BIGQMT_ADAPTER", "BIGQMT_SERIAL_PORT", "BIGQMT_PIPE_NAME",
                "BIGQMT_COPYDATA_WINDOW", "BIGQMT_SHM_NAMESPACE",
                "BIGQMT_SHM_MAX_REQUEST_BYTES", "BIGQMT_SHM_MAX_RESPONSE_BYTES",
                "BIGQMT_SHM_BRIDGE", "BIGQMT_PIPE_VK_URL",
                "BIGQMT_COPYDATA_VK_URL", "BIGQMT_SHM_VK_URL",
                "BIGQMT_SERIAL_VK_URL", "BIGQMT_VK_URL"):
        monkeypatch.delenv(key, raising=False)
    cases = (
        ("serial", "bigqmt_signal_trader.serial_vk_bridge", "--port", "COM12"),
        ("pipe", "bigqmt_signal_trader.pipe_vk_bridge", "--pipe-name", "pipe-a"),
        ("copydata", "bigqmt_signal_trader.copydata_vk_bridge",
         "--window-name", "window-a"),
        ("shm", "bigqmt_signal_trader.shm_vk_bridge", "--shm-namespace", "shm-a"),
    )
    for adapter, module, flag, endpoint in cases:
        env_file = tmp_path / (adapter + ".env")
        env_file.write_text(
            "BIGQMT_ACCOUNT_ID=123456\n"
            "BIGQMT_ADAPTER=%s\n"
            "BIGQMT_SERIAL_PORT=COM12\n"
            "BIGQMT_PIPE_NAME=pipe-a\n"
            "BIGQMT_COPYDATA_WINDOW=window-a\n"
            "BIGQMT_SHM_NAMESPACE=shm-a\n"
            "BIGQMT_SHM_MAX_REQUEST_BYTES=4096\n"
            "BIGQMT_SHM_MAX_RESPONSE_BYTES=65536\n" % adapter,
            encoding="utf-8")
        config = core.load_config(env_file=str(env_file))
        command = core.bridge_command(["python.exe"], config)

        assert command[:3] == ["python.exe", "-m", module]
        assert command[command.index(flag) + 1] == endpoint
        assert config.adapter_endpoint == endpoint
        if adapter == "shm":
            assert command[command.index("--shm-max-request-bytes") + 1] == "4096"
            assert command[command.index("--shm-max-response-bytes") + 1] == "65536"
            assert "--max-frame-bytes" not in command


def test_shm_mode_supports_bridge_and_direct_only(tmp_path, monkeypatch):
    for key in ("BIGQMT_ADAPTER", "BIGQMT_SHM_BRIDGE", "BIGQMT_SHM_VK_URL", "BIGQMT_VK_URL"):
        monkeypatch.delenv(key, raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        "BIGQMT_ADAPTER=shm\n"
        "BIGQMT_SHM_NAMESPACE=qmt_test\n"
        "BIGQMT_SHM_VK_URL=valkey://127.0.0.1:6379/8\n",
        encoding="utf-8")
    bridged = core.load_config(env_file=str(env_file))
    assert bridged.adapter == "shm"
    assert bridged.shm_bridge is True
    assert bridged.requires_bridge is True
    assert bridged.vk_url == "valkey://127.0.0.1:6379/8"
    assert core.bridge_command(["python.exe"], bridged)[:3] == [
        "python.exe", "-m", "bigqmt_signal_trader.shm_vk_bridge"]
    assert core.child_env(bridged)["BIGQMT_SHM_BRIDGE"] == "1"

    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        "BIGQMT_ADAPTER=shm\n"
        "BIGQMT_SHM_NAMESPACE=qmt_test\n"
        "BIGQMT_SHM_BRIDGE=0\n",
        encoding="utf-8")
    direct = core.load_config(env_file=str(env_file))
    assert direct.adapter == "shm"
    assert direct.shm_bridge is False
    assert not direct.requires_bridge
    with pytest.raises(core.ConfigError):
        core.bridge_command(["python.exe"], direct)
    assert core.child_env(direct)["BIGQMT_ADAPTER"] == "shm"
    assert core.child_env(direct)["BIGQMT_SHM_BRIDGE"] == "0"


def test_find_bridge_processes_scopes_each_adapter(monkeypatch):
    monkeypatch.setattr(core, "_bridge_processes_psutil", lambda: [
        {"pid": 1, "adapter": "serial", "endpoint": "COM11", "port": "COM11"},
        {"pid": 2, "adapter": "pipe", "endpoint": "pipe-a", "port": ""},
        {"pid": 3, "adapter": "copydata", "endpoint": "window-a", "port": ""},
        {"pid": 4, "adapter": "shm", "endpoint": "shm-a", "port": ""},
    ])

    assert [item["pid"] for item in core.find_bridge_processes("COM11")] == [1]
    assert [item["pid"] for item in core.find_bridge_processes("pipe-a", "pipe")] == [2]
    assert [item["pid"] for item in core.find_bridge_processes(
        "window-a", "copydata")] == [3]
    assert [item["pid"] for item in core.find_bridge_processes("shm-a", "shm")] == [4]
    assert core.find_bridge_processes("pipe-a", "copydata") == []
    assert core.find_bridge_processes("pipe-a", "shm") == []


def test_normalize_single_file_name_defaults_and_rejects_invalid():
    assert core.normalize_single_file_name("") == core.DEFAULT_SINGLE_FILE_NAME
    assert core.normalize_single_file_name("   ") == core.DEFAULT_SINGLE_FILE_NAME
    assert core.normalize_single_file_name("BIGQMT.py") == "BIGQMT.py"
    for invalid in ("../a.py", "sub/a.py", r"sub\a.py", "a.txt", ".py", "bad:name.py", ".."):
        with pytest.raises(core.ConfigError):
            core.normalize_single_file_name(invalid)


def test_load_config_reads_single_file_name_and_computes_path(tmp_path, monkeypatch):
    monkeypatch.delenv("BIGQMT_SINGLE_FILE_NAME", raising=False)
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"BIGQMT_ACCOUNT_ID=123456\nBIGQMT_QMT_DIR={qmt_dir}\n",
        encoding="utf-8")

    default_cfg = core.load_config(env_file=str(env_file))
    assert default_cfg.single_file_name == core.DEFAULT_SINGLE_FILE_NAME
    assert default_cfg.single_file_path == str(
        qmt_dir / "python" / core.DEFAULT_SINGLE_FILE_NAME)

    env_file.write_text(
        f"BIGQMT_ACCOUNT_ID=123456\nBIGQMT_QMT_DIR={qmt_dir}\n"
        "BIGQMT_SINGLE_FILE_NAME=CUSTOM_QMT.py\n",
        encoding="utf-8")
    custom_cfg = core.load_config(env_file=str(env_file))
    assert custom_cfg.single_file_name == "CUSTOM_QMT.py"
    assert custom_cfg.single_file_path == str(qmt_dir / "python" / "CUSTOM_QMT.py")


def test_generate_single_file_builds_to_qmt_python_dir_with_active_config(tmp_path):
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        f"BIGQMT_QMT_DIR={qmt_dir}\n"
        "BIGQMT_ADAPTER=pipe\n"
        "BIGQMT_PIPE_NAME=gui_pipe\n"
        "BIGQMT_RPC_ALLOW_ORDER_METHODS=1\n"
        "BIGQMT_VK_PASSWORD=secret-do-not-leak\n"
        "BIGQMT_SINGLE_FILE_NAME=MY_BIGQMT.py\n",
        encoding="utf-8")
    config = core.load_config(env_file=str(env_file))

    target_path, output = core.generate_single_file([sys.executable], config)

    expected = qmt_dir / "python" / "MY_BIGQMT.py"
    assert target_path == str(expected)
    assert expected.is_file()
    source = expected.read_text(encoding="ascii")
    compile(source.encode("ascii"), str(expected), "exec")
    assert '"transport": "pipe",' in source
    assert "'name': 'gui_pipe'" in source or '"name": \'gui_pipe\'' in source
    assert '"rpc_allow_order_methods": True,' in source
    assert "secret-do-not-leak" not in source
    assert "传输模式：pipe" in output


def test_generate_single_file_rejects_missing_qmt_dir(tmp_path):
    missing = tmp_path / "does_not_exist"
    config = core.Config(qmt_root=str(missing), adapter="pipe")
    with pytest.raises(core.ConfigError, match="不存在"):
        core.generate_single_file([sys.executable], config)
    assert not missing.exists()


def test_single_file_build_command_falls_back_to_packaged_builder(monkeypatch, tmp_path):
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    monkeypatch.setattr(core, "find_single_file_builder", lambda _cfg=None: "")
    config = core.Config(
        qmt_root=str(qmt_dir),
        adapter="copydata",
        window_name="packaged_win",
        single_file_name="PACKAGED_QMT.py",
    )
    command = core.single_file_build_command([sys.executable], config)
    assert command[:2] == [sys.executable, "-c"]

    target_path, _output = core.generate_single_file([sys.executable], config)
    expected = qmt_dir / "python" / "PACKAGED_QMT.py"
    assert target_path == str(expected)
    source = expected.read_text(encoding="ascii")
    assert '"transport": "copydata",' in source
    assert "packaged_win" in source


def test_load_config_reads_qmt_serial_port_and_generates_serial_single_file(tmp_path, monkeypatch):
    monkeypatch.delenv("BIGQMT_QMT_SERIAL_PORT", raising=False)
    monkeypatch.delenv("BIGQMT_SERIAL_PORT", raising=False)
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        f"BIGQMT_QMT_DIR={qmt_dir}\n"
        "BIGQMT_ADAPTER=serial\n"
        "BIGQMT_SERIAL_PORT=COM15\n"
        "BIGQMT_QMT_SERIAL_PORT=COM14\n"
        "BIGQMT_SERIAL_BAUDRATE=115200\n",
        encoding="utf-8")

    config = core.load_config(env_file=str(env_file))
    assert config.port == "COM15"
    assert config.qmt_serial_port == "COM14"
    assert "桥接 COM15 / QMT COM14@115200" in config.summary()
    assert core.child_env(config)["BIGQMT_QMT_SERIAL_PORT"] == "COM14"

    target_path, _output = core.generate_single_file([sys.executable], config)
    source = open(target_path, encoding="ascii").read()
    assert '"transport": "serial",' in source
    assert "'COM14'" in source
    assert "'COM15'" not in source


def test_shm_memory_limits_flow_to_bridge_command_and_single_file(tmp_path, monkeypatch):
    for key in ("BIGQMT_ADAPTER", "BIGQMT_SHM_MAX_MEMORY_MB", "BIGQMT_SHM_MIN_FREE_VIRTUAL_MB"):
        monkeypatch.delenv(key, raising=False)
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        f"BIGQMT_QMT_DIR={qmt_dir}\n"
        "BIGQMT_ADAPTER=shm\n"
        "BIGQMT_SHM_MAX_MEMORY_MB=384\n"
        "BIGQMT_SHM_MIN_FREE_VIRTUAL_MB=1536\n",
        encoding="utf-8")

    config = core.load_config(env_file=str(env_file))
    assert config.shm_max_memory_mb == 384
    assert config.shm_min_free_virtual_mb == 1536
    command = core.bridge_command(["python.exe"], config)
    assert command[command.index("--shm-max-memory-mb") + 1] == "384"
    assert command[command.index("--shm-min-free-virtual-mb") + 1] == "1536"

    target_path, _output = core.generate_single_file([sys.executable], config)
    source = open(target_path, encoding="ascii").read()
    assert '"min_free_virtual_mb": 1536' in source


def test_load_config_reads_sim_settings_and_bakes_into_single_file(tmp_path, monkeypatch):
    for key in (
            "BIGQMT_SIM_ENABLED", "BIGQMT_SIM_INITIAL_CASH", "BIGQMT_SIM_MATCH_MODE",
            "BIGQMT_SIM_T_PLUS_ONE", "BIGQMT_SIM_INIT_FROM_QMT", "BIGQMT_RPC_ALLOW_ORDER_METHODS",
    ):
        monkeypatch.delenv(key, raising=False)
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ACCOUNT_ID=123456\n"
        f"BIGQMT_QMT_DIR={qmt_dir}\n"
        "BIGQMT_ADAPTER=pipe\n"
        "BIGQMT_RPC_ALLOW_ORDER_METHODS=1\n"
        "BIGQMT_SIM_ENABLED=1\n"
        "BIGQMT_SIM_INITIAL_CASH=300000\n"
        "BIGQMT_SIM_MATCH_MODE=pending\n"
        "BIGQMT_SIM_T_PLUS_ONE=1\n"
        "BIGQMT_SIM_INIT_FROM_QMT=1\n",
        encoding="utf-8",
    )

    config = core.load_config(env_file=str(env_file))
    assert config.rpc_allow_order_methods is True
    assert config.sim_enabled is True
    assert config.sim_initial_cash == 300000.0
    assert config.sim_match_mode == "pending"
    assert config.sim_t_plus_one is True
    assert config.sim_init_from_qmt is True
    assert "仿真模式（资金 300000 / pending）" in config.summary()

    target_path, output = core.generate_single_file([sys.executable], config)
    source = open(target_path, encoding="ascii").read()
    assert '"sim_enabled": True,' in source
    assert '"rpc_allow_order_methods": True,' in source
    assert "'match_mode': 'pending'" in source or '"match_mode": \'pending\'' in source
    assert "仿真模式：开启" in output
