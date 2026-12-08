"""串口工作台进程监控测试，使用模拟窗口和桥接进程。"""

import io
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("tkinter")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import bridge_gui as gui


@pytest.fixture
def app(monkeypatch):
    monkeypatch.setattr(gui.SerialControllerApp, "_build_ui", lambda self: None)
    monkeypatch.setattr(gui.SerialControllerApp, "_refresh_state", lambda self: None)
    monkeypatch.setattr(gui.threading, "Thread", Mock())
    config = SimpleNamespace(port="COM11", python="", env_dir=".", vk_url="valkey://localhost:6379",
                             qmt_root="qmt")
    controller = gui.SerialControllerApp(Mock(), config)
    gui.threading.Thread.reset_mock()
    controller.hint_var = Mock()
    controller.stop_qmt_on_stop = Mock()
    controller.stop_qmt_on_stop.get.return_value = False
    return controller


def test_watchdog_checks_every_twenty_seconds_and_only_restarts_exited_bridge(app):
    app.root.after.assert_any_call(20_000, app._check_bridge_process)
    app._check_bridge_process()
    gui.threading.Thread.assert_not_called()

    app.bridge_proc = Mock()
    app.bridge_proc.poll.return_value = None
    app._bridge_watchdog_active = True
    app._check_bridge_process()
    gui.threading.Thread.assert_not_called()

    app.bridge_proc.poll.return_value = 0
    app._check_bridge_process()
    gui.threading.Thread.assert_called_once_with(
        target=app._start_worker, kwargs={"bridge_only": True}, daemon=True)
    app._check_bridge_process()
    assert gui.threading.Thread.call_count == 1
    app.root.after.assert_called_with(20_000, app._check_bridge_process)


@pytest.mark.parametrize("action", ["_on_stop", "_on_restart", "_on_close"])
def test_intentional_shutdown_disarms_bridge_watchdog(app, action):
    app._bridge_watchdog_active = True
    getattr(app, action)()
    gui.threading.Thread.reset_mock()
    app.root.after.reset_mock()

    assert not app._bridge_watchdog_active
    app.busy = False
    app._check_bridge_process()
    gui.threading.Thread.assert_not_called()
    if action == "_on_close":
        app.root.after.assert_not_called()


def test_recovery_retries_and_only_starts_the_bridge(app, monkeypatch):
    command = ["python", "-m", "bigqmt_signal_trader.serial_vk_bridge"]
    config_env = {"PYTHONIOENCODING": "utf-8"}
    running = Mock(pid=42)
    running.poll.return_value = None
    popen = Mock(return_value=running)
    occupants = Mock(side_effect=[[{"pid": 7}], []])
    monkeypatch.setattr(gui.core, "find_bridge_processes", occupants)
    monkeypatch.setattr(gui.core, "resolve_python", lambda _: (["python"], "python"))
    monkeypatch.setattr(gui.core, "bridge_command", lambda *_: command)
    monkeypatch.setattr(gui.core, "child_env", lambda _: config_env)
    monkeypatch.setattr(gui.subprocess, "Popen", popen)
    app._handle_qmt_after_bridge = Mock()
    app._post = Mock()
    gui.threading.Thread.return_value.start.side_effect = app.bridge_ready.set

    app._start_worker()
    assert app._bridge_watchdog_active
    app._handle_qmt_after_bridge.assert_called_once_with(running)
    popen.reset_mock()
    app._handle_qmt_after_bridge.reset_mock()
    running.poll.return_value = 1

    app._start_worker(bridge_only=True)
    app._post.assert_any_call("hint", "桥接自动重启失败，下一次检查时重试。")
    assert app._bridge_watchdog_active
    assert not app.busy
    popen.assert_not_called()

    replacement = Mock(pid=43)
    replacement.poll.return_value = None
    popen.return_value = replacement
    app._start_worker(bridge_only=True)
    popen.assert_called_once()
    assert popen.call_args.args == (command,)
    assert popen.call_args.kwargs["env"] == config_env
    assert app.bridge_proc is replacement
    assert app.bridge_state == "running"
    app._handle_qmt_after_bridge.assert_not_called()


def test_old_bridge_cannot_reset_replacement_session(app):
    old = Mock()
    old.stdout = io.BytesIO((gui.BRIDGE_READY_MARK + "\n").encode("utf-8"))
    old.wait.return_value = 1
    app.bridge_proc = Mock()
    app.bridge_state = "running"
    app._bridge_watchdog_active = True
    app.session_ready = True

    app._pump_bridge(old)
    app._on_bridge_exit(old, 1)

    assert not app.bridge_ready.is_set()
    assert not app.bridge_exited.is_set()
    assert app.session_ready
    assert app.bridge_state == "running"


def test_settings_saves_vk_timeout_and_passes_it_to_bridge(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    dialog = SimpleNamespace(
        app=app, destroy=Mock(),
        _vk_fields=lambda: ("valkey://127.0.0.1:6379/5", "127.0.0.1", 6379, 5, "", ""),
    )
    fields = {
        "port": "COM11", "baudrate": "921600", "max_frame": "8388608",
        "account": "test-account", "qmt_dir": str(tmp_path), "qmt_mode": "exe",
        "qmt_exe": "", "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "7.5",
    }
    for name, value in fields.items():
        setattr(dialog, name, Mock(get=Mock(return_value=value)))

    gui.SettingsDialog._on_save(dialog)

    assert app.config.vk_timeout == 7.5
    assert app.config.dotenv["BIGQMT_SERIAL_VK_TIMEOUT"] == "7.5"
    reloaded = gui.core.load_config(env_file=str(env_file))
    assert reloaded.vk_timeout == 7.5
    command = gui.core.bridge_command(["python"], reloaded)
    assert command[command.index("--vk-timeout") + 1] == "7.5"
    assert "超时 7.5 秒" in app.config_var.set.call_args.args[0]


def _save_dialog(app, monkeypatch, fields, vk_fields=None):
    dialog = SimpleNamespace(
        app=app, destroy=Mock(),
        _vk_fields=lambda: vk_fields or (
            "valkey://127.0.0.1:6379/5", "127.0.0.1", 6379, 5, "", ""),
    )
    for name, value in fields.items():
        setattr(dialog, name, Mock(get=Mock(return_value=value)))
    gui.SettingsDialog._on_save(dialog)


def test_settings_saves_pipe_adapter_endpoint(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    fields = {
        "adapter": "pipe", "port": "COM11", "baudrate": "921600",
        "max_frame": "8388608", "pipe_name": "pipe-a",
        "window_name": "window-a", "shm_namespace": "shm-a",
        "shm_max_request": "4096", "shm_max_response": "65536",
        "account": "test-account", "qmt_dir": str(tmp_path), "qmt_mode": "exe",
        "qmt_exe": "", "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, fields)

    assert app.config.adapter == "pipe"
    reloaded = gui.core.load_config(env_file=str(env_file))
    assert reloaded.adapter == "pipe"
    assert reloaded.adapter_endpoint == "pipe-a"
    command = gui.core.bridge_command(["python"], reloaded)
    assert command[:3] == ["python", "-m", "bigqmt_signal_trader.pipe_vk_bridge"]
    assert command[command.index("--pipe-name") + 1] == "pipe-a"


def test_settings_saves_shm_adapter_with_bridge_and_direct_only(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    base_fields = {
        "adapter": "shm", "port": "COM11", "baudrate": "921600",
        "max_frame": "8388608", "pipe_name": "pipe-a",
        "window_name": "window-a", "shm_namespace": "shm-a",
        "shm_max_request": "4096", "shm_max_response": "65536",
        "account": "test-account", "qmt_dir": str(tmp_path), "qmt_mode": "exe",
        "qmt_exe": "", "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, dict(base_fields, shm_bridge=True))
    assert app.config.adapter == "shm"
    assert app.config.shm_bridge is True
    assert app.config.requires_bridge is True
    reloaded = gui.core.load_config(env_file=str(env_file))
    assert reloaded.adapter == "shm"
    assert reloaded.shm_bridge is True
    assert reloaded.requires_bridge is True
    assert reloaded.shm_namespace == "shm-a"
    assert reloaded.shm_max_request_bytes == 4096
    assert reloaded.shm_max_response_bytes == 65536
    command = gui.core.bridge_command(["python"], reloaded)
    assert command[:3] == ["python", "-m", "bigqmt_signal_trader.shm_vk_bridge"]
    assert command[command.index("--shm-namespace") + 1] == "shm-a"

    _save_dialog(app, monkeypatch, dict(base_fields, shm_bridge=False))
    assert app.config.shm_bridge is False
    assert not app.config.requires_bridge
    reloaded_direct = gui.core.load_config(env_file=str(env_file))
    assert reloaded_direct.shm_bridge is False
    assert not reloaded_direct.requires_bridge


def test_pump_bridge_tracks_shm_bridge_ready_and_disconnect(app):
    proc = Mock()
    proc.stdout = io.BytesIO((
        "2026-12-01 INFO VK 共享内存桥接已启动，命名空间 qmt_shm\n"
        "2026-12-01 INFO QMT 共享内存会话已就绪\n"
        "2026-12-01 WARNING QMT 共享内存服务端已断开（server stopped）\n"
    ).encode("utf-8"))
    proc.wait.return_value = 0
    app.bridge_proc = proc
    seen_ready = []
    orig_post = app._post

    def capture(kind, payload=None, tag=None):
        if kind == "state":
            seen_ready.append(app.session_ready)
        return orig_post(kind, payload, tag)

    app._post = capture
    app._pump_bridge(proc)
    assert app.bridge_ready.is_set()
    assert seen_ready == [True, False]
    assert app.session_ready is False


def test_settings_dialog_uses_compact_multi_column_layout():
    try:
        root = gui.tk.Tk()
    except gui.tk.TclError:
        pytest.skip("tkinter display unavailable")
    root.withdraw()
    try:
        app = SimpleNamespace(
            root=root,
            config=gui.core.Config(),
            env_target=lambda: "D:/bigqmt-adapter/.env",
        )
        dialog = object.__new__(gui.SettingsDialog)
        gui.tk.Toplevel.__init__(dialog, root)
        dialog.withdraw()
        dialog.app = app
        dialog.config = app.config
        dialog._build()
        assert dialog.single_file_name.get() == gui.core.DEFAULT_SINGLE_FILE_NAME
        assert dialog.qmt_serial_port.get() == gui.core.DEFAULT_QMT_SERIAL_PORT

        for mode in gui.core.ADAPTER_MODES:
            dialog.adapter_display.set(gui.core.ADAPTER_LABELS[mode])
            dialog._on_adapter_changed()
            dialog.update_idletasks()
            assert dialog.adapter.get() == mode
            assert dialog.winfo_reqheight() < 700
            assert dialog.winfo_reqwidth() < 800
            if mode == "shm":
                assert str(dialog.pubsub_check.cget("state")) == "normal"
                dialog.shm_bridge.set(False)
                dialog._on_adapter_changed()
                dialog.update_idletasks()
                assert str(dialog.pubsub_check.cget("state")) == "disabled"
                assert dialog.winfo_reqheight() < 700
    finally:
        root.destroy()


def test_settings_saves_single_file_name_and_auto_generates_single_file(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    app._post = Mock()
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    fields = {
        "adapter": "pipe", "port": "COM11", "baudrate": "921600",
        "max_frame": "8388608", "pipe_name": "auto_pipe",
        "window_name": "window-a", "shm_namespace": "shm-a",
        "shm_max_request": "4096", "shm_max_response": "65536",
        "account": "test-account", "qmt_dir": str(qmt_dir), "qmt_mode": "exe",
        "qmt_exe": "", "single_file_name": "CUSTOM_SINGLE.py",
        "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, fields)

    assert app.config.single_file_name == "CUSTOM_SINGLE.py"
    assert app.config.dotenv["BIGQMT_SINGLE_FILE_NAME"] == "CUSTOM_SINGLE.py"
    reloaded = gui.core.load_config(env_file=str(env_file))
    assert reloaded.single_file_name == "CUSTOM_SINGLE.py"
    gui.threading.Thread.assert_called_once_with(
        target=app._build_single_file_worker,
        kwargs={"reason": "save", "restart_after": False, "post_hint": ""},
        daemon=True,
    )

    monkeypatch.setattr(gui.core, "resolve_python", lambda _p: ([sys.executable], sys.executable))
    app._build_single_file_worker(reason="save")
    generated = qmt_dir / "python" / "CUSTOM_SINGLE.py"
    assert generated.is_file()
    source = generated.read_text(encoding="ascii")
    assert '"transport": "pipe",' in source
    assert "auto_pipe" in source
    assert not app.busy


def test_settings_rejects_invalid_single_file_name(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    showerror = Mock()
    monkeypatch.setattr(gui.messagebox, "showerror", showerror)
    fields = {
        "adapter": "pipe", "port": "COM11", "baudrate": "921600",
        "max_frame": "8388608", "pipe_name": "pipe-a",
        "window_name": "window-a", "shm_namespace": "shm-a",
        "shm_max_request": "4096", "shm_max_response": "65536",
        "account": "test-account", "qmt_dir": str(tmp_path), "qmt_mode": "exe",
        "qmt_exe": "", "single_file_name": "../bad.py",
        "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, fields)

    showerror.assert_called_once()
    assert not env_file.exists()
    gui.threading.Thread.assert_not_called()


def test_settings_save_while_running_restarts_after_single_file_build(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    app.config = gui.core.Config(env_file=str(env_file), qmt_root=str(qmt_dir))
    app.config_var = Mock()
    app._post = Mock()
    running = Mock()
    running.poll.return_value = None
    app.bridge_proc = running
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    monkeypatch.setattr(gui.messagebox, "askyesno", Mock(return_value=True))
    fields = {
        "adapter": "pipe", "port": "COM11", "baudrate": "921600",
        "max_frame": "8388608", "pipe_name": "pipe-restart",
        "window_name": "window-a", "shm_namespace": "shm-a",
        "shm_max_request": "4096", "shm_max_response": "65536",
        "account": "test-account", "qmt_dir": str(qmt_dir), "qmt_mode": "exe",
        "qmt_exe": "", "single_file_name": "RESTART_QMT.py",
        "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, fields)

    gui.threading.Thread.assert_called_once_with(
        target=app._build_single_file_worker,
        kwargs={"reason": "save", "restart_after": True, "post_hint": ""},
        daemon=True,
    )
    monkeypatch.setattr(gui.core, "resolve_python", lambda _p: ([sys.executable], sys.executable))
    app._build_single_file_worker(reason="save", restart_after=True)
    assert (qmt_dir / "python" / "RESTART_QMT.py").is_file()
    app._post.assert_any_call("request_restart")


def test_manual_build_single_file_button_and_worker(app, monkeypatch, tmp_path):
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    app.config = gui.core.Config(
        qmt_root="",
        adapter="pipe",
        pipe_name="manual_pipe",
        single_file_name="MANUAL_QMT.py",
    )
    app._post = Mock()
    showerror = Mock()
    monkeypatch.setattr(gui.messagebox, "showerror", showerror)

    app._on_build_single_file()
    showerror.assert_called_once()
    gui.threading.Thread.assert_not_called()

    app.config.qmt_root = str(qmt_dir)
    app._on_build_single_file()
    gui.threading.Thread.assert_called_once_with(
        target=app._build_single_file_worker,
        kwargs={"reason": "manual", "restart_after": False, "post_hint": ""},
        daemon=True,
    )

    monkeypatch.setattr(gui.core, "resolve_python", lambda _p: ([sys.executable], sys.executable))
    app._build_single_file_worker(reason="manual")
    expected = qmt_dir / "python" / "MANUAL_QMT.py"
    assert expected.is_file()
    assert not app.busy
    app._post.assert_any_call(
        "message", ("info", "生成单文件", "已生成 QMT 单文件：\n%s" % expected))


def test_settings_saves_qmt_serial_port_and_generates_single_file(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    app._post = Mock()
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    fields = {
        "adapter": "serial", "port": "COM15", "qmt_serial_port": "COM14",
        "baudrate": "115200", "max_frame": "8388608",
        "account": "test-account", "qmt_dir": str(qmt_dir), "qmt_mode": "exe",
        "qmt_exe": "", "single_file_name": "SERIAL_QMT.py",
        "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, fields)

    assert app.config.port == "COM15"
    assert app.config.qmt_serial_port == "COM14"
    assert app.config.dotenv["BIGQMT_QMT_SERIAL_PORT"] == "COM14"
    reloaded = gui.core.load_config(env_file=str(env_file))
    assert reloaded.port == "COM15"
    assert reloaded.qmt_serial_port == "COM14"

    monkeypatch.setattr(gui.core, "resolve_python", lambda _p: ([sys.executable], sys.executable))
    app._build_single_file_worker(reason="save")
    generated = qmt_dir / "python" / "SERIAL_QMT.py"
    assert generated.is_file()
    source = generated.read_text(encoding="ascii")
    assert '"transport": "serial",' in source
    assert "'COM14'" in source
    assert "115200" in source


def test_settings_rejects_same_bridge_and_qmt_serial_port(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    showerror = Mock()
    monkeypatch.setattr(gui.messagebox, "showerror", showerror)
    fields = {
        "adapter": "serial", "port": "COM10", "qmt_serial_port": "com10",
        "baudrate": "921600", "max_frame": "8388608",
        "account": "test-account", "qmt_dir": str(tmp_path), "qmt_mode": "exe",
        "qmt_exe": "", "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, fields)

    showerror.assert_called_once()
    assert not env_file.exists()
    gui.threading.Thread.assert_not_called()


def test_settings_saves_shm_memory_limits_and_rejects_negative(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    showerror = Mock()
    monkeypatch.setattr(gui.messagebox, "showerror", showerror)
    fields = {
        "adapter": "shm", "port": "COM11", "baudrate": "921600",
        "max_frame": "8388608", "pipe_name": "pipe-a",
        "window_name": "window-a", "shm_namespace": "shm-a",
        "shm_max_request": "4096", "shm_max_response": "65536",
        "shm_max_memory": "-1", "shm_min_free_virtual": "1024",
        "shm_bridge": True,
        "account": "test-account", "qmt_dir": str(tmp_path), "qmt_mode": "exe",
        "qmt_exe": "", "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
    }

    _save_dialog(app, monkeypatch, fields)
    showerror.assert_called_once()
    assert not env_file.exists()

    fields["shm_max_memory"] = "384"
    fields["shm_min_free_virtual"] = "1536"
    _save_dialog(app, monkeypatch, fields)
    assert app.config.shm_max_memory_mb == 384
    assert app.config.shm_min_free_virtual_mb == 1536
    reloaded = gui.core.load_config(env_file=str(env_file))
    assert reloaded.shm_max_memory_mb == 384
    assert reloaded.shm_min_free_virtual_mb == 1536


def test_settings_saves_sim_config_and_regenerates_sim_single_file(app, monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    qmt_dir = tmp_path / "qmt"
    qmt_dir.mkdir()
    app.config = gui.core.Config(env_file=str(env_file))
    app.config_var = Mock()
    app._post = Mock()
    monkeypatch.setattr(gui.messagebox, "showwarning", Mock())
    fields = {
        "adapter": "pipe", "port": "COM11", "qmt_serial_port": "COM10",
        "baudrate": "921600", "max_frame": "8388608", "pipe_name": "sim_pipe",
        "window_name": "window-a", "shm_namespace": "shm-a",
        "shm_max_request": "4096", "shm_max_response": "65536",
        "account": "test-account", "qmt_dir": str(qmt_dir), "qmt_mode": "exe",
        "qmt_exe": "", "single_file_name": "SIM_GUI.py",
        "login_user": "", "login_password": "", "pubsub": False,
        "vk_timeout": "5",
        "rpc_allow_order_methods": True,
        "sim_enabled": True,
        "sim_initial_cash": "500000",
        "sim_match_mode": "instant",
        "sim_t_plus_one": False,
        "sim_init_from_qmt": True,
    }

    _save_dialog(app, monkeypatch, fields)

    assert app.config.sim_enabled is True
    assert app.config.rpc_allow_order_methods is True
    assert app.config.sim_initial_cash == 500000.0
    assert app.config.sim_match_mode == "instant"
    assert app.config.sim_init_from_qmt is True
    assert app.config.dotenv["BIGQMT_SIM_ENABLED"] == "1"
    reloaded = gui.core.load_config(env_file=str(env_file))
    assert reloaded.sim_enabled is True
    assert reloaded.sim_match_mode == "instant"

    monkeypatch.setattr(gui.core, "resolve_python", lambda _p: ([sys.executable], sys.executable))
    app._build_single_file_worker(reason="save")
    generated = qmt_dir / "python" / "SIM_GUI.py"
    assert generated.is_file()
    source = generated.read_text(encoding="ascii")
    assert '"sim_enabled": True,' in source
    assert '"rpc_allow_order_methods": True,' in source
    assert "instant" in source
