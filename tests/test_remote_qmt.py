# coding: utf-8
"""Linux 侧单文件构建部署与远程 Windows QMT 启停工具单元测试。"""

import base64
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import remote_qmt as rq


def test_normalize_win_qmt_dir_and_scp_path():
    assert rq.normalize_win_qmt_dir("D:/gjzq_qmt_ceshi_new/") == r"D:\gjzq_qmt_ceshi_new"
    assert rq.normalize_win_qmt_dir(r"D:\gjzq_qmt_ceshi_new\bin.x64") == r"D:\gjzq_qmt_ceshi_new"
    assert rq.normalize_win_qmt_dir(r"D:\gjzq_qmt_ceshi_new\bin.x64\XtItClient.exe") == r"D:\gjzq_qmt_ceshi_new"
    assert rq.win_scp_path(r"D:\gjzq_qmt_ceshi_new", "BIGQMT.py") == "D:/gjzq_qmt_ceshi_new/python/BIGQMT.py"


def test_encode_powershell_roundtrip_and_scripts_scope_to_install_dir():
    ps = rq.build_start_ps(r"D:\gjzq_qmt_ceshi_new", win_exe="XtItClient.exe", win_user="lijing")
    encoded = rq.encode_powershell(ps)
    decoded = base64.b64decode(encoded).decode("utf-16-le")
    assert decoded == ps
    assert "-LogonType Interactive -RunLevel Highest" in ps
    assert r"D:\gjzq_qmt_ceshi_new\bin.x64\XtItClient.exe" in ps

    stop_ps = rq.build_stop_ps(r"D:\gjzq_qmt_ceshi_new")
    assert r"d:\gjzq_qmt_ceshi_new\bin.x64" in stop_ps
    assert "GetDirectoryName($_.ExecutablePath)" in stop_ps


def test_run_remote_powershell_ignores_ssh_warning_banner():
    payload = {"running": True, "processes": [{"ProcessId": 100}]}
    fake_stdout = (
        "** WARNING: connection is not using a post-quantum key exchange algorithm.\n"
        + json.dumps(payload) + "\n"
    ).encode("utf-8")

    seen = []

    def fake_runner(cmd, **kwargs):
        seen.append(cmd)
        return SimpleNamespace(returncode=0, stdout=fake_stdout, stderr=b"")

    res = rq.remote_status("win", r"D:\gjzq_qmt_ceshi_new", runner=fake_runner)
    assert res == payload
    assert seen[0][:4] == ["ssh", "-o", "BatchMode=yes", "-o"]
    assert "-EncodedCommand" in seen[0]


def test_remote_restart_calls_stop_then_start(monkeypatch):
    calls = []
    monkeypatch.setattr(rq.time, "sleep", lambda _s: None)

    def fake_runner(cmd, **kwargs):
        encoded = cmd[cmd.index("-EncodedCommand") + 1]
        script = base64.b64decode(encoded).decode("utf-16-le")
        if "CloseMainWindow" in script:
            calls.append("stop")
            out = json.dumps({"stopped": True, "already_stopped": False, "killed_pids": [123]})
        elif "Register-ScheduledTask" in script:
            calls.append("start")
            out = json.dumps({"started": True, "already_running": False, "user": "lijing", "processes": [{"ProcessId": 456}]})
        else:
            calls.append("status")
            out = json.dumps({"running": True, "port_listening": True, "processes": [{"ProcessId": 456}]})
        return SimpleNamespace(returncode=0, stdout=out.encode("utf-8"), stderr=b"")

    res = rq.remote_restart("win", r"D:\gjzq_qmt_ceshi_new", ready_port=58600, wait_ready=True, runner=fake_runner)
    assert calls == ["stop", "start", "status"]
    assert res["stop"]["stopped"] is True
    assert res["start"]["started"] is True
    assert res["start"]["ready"] is True


def test_build_and_deploy_single_file_plain_cifs_with_sim_overrides(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "BIGQMT_ADAPTER=pipe\n"
        "BIGQMT_PIPE_NAME=test_pipe\n"
        "BIGQMT_VK_PASSWORD=super-secret-must-not-leak\n",
        encoding="utf-8",
    )
    deploy_dir = tmp_path / "win_python"
    deploy_dir.mkdir()
    build_out = tmp_path / "built.py"

    res = rq.build_and_deploy_single_file(
        python_bin=sys.executable,
        env_file=str(env_file),
        env_overrides={
            "BIGQMT_SIM_ENABLED": "1",
            "BIGQMT_SIM_INITIAL_CASH": "250000",
            "BIGQMT_SIM_MATCH_MODE": "instant",
            "BIGQMT_RPC_ALLOW_ORDER_METHODS": "1",
        },
        build_out=str(build_out),
        encrypt=False,
        target_name="SIM_STRATEGY.py",
        deploy_dir=str(deploy_dir),
        transport="cifs",
    )
    assert res["copied"] is True
    assert res["transport"] == "cifs"
    dest = deploy_dir / "SIM_STRATEGY.py"
    assert dest.is_file()
    source = dest.read_text(encoding="ascii")
    compile(source.encode("ascii"), str(dest), "exec")
    assert '"sim_enabled": True,' in source
    assert "'initial_cash': 250000.0" in source or '"initial_cash": 250000.0' in source
    assert "'match_mode': 'instant'" in source or '"match_mode": \'instant\'' in source
    assert '"rpc_allow_order_methods": True,' in source
    assert "super-secret-must-not-leak" not in source


def test_build_and_deploy_single_file_encrypted_and_scp_fallback(tmp_path):
    build_out = tmp_path / "built.py"
    enc_out = tmp_path / "BIGQMT.py"
    scp_cmds = []

    def fake_runner(cmd, **kwargs):
        if cmd[0] == "scp":
            scp_cmds.append(cmd)
            return SimpleNamespace(returncode=0, stdout=b"", stderr=b"")
        import subprocess
        return subprocess.run(cmd, **kwargs)

    res = rq.build_and_deploy_single_file(
        python_bin=sys.executable,
        env_file=str(tmp_path / "missing.env"),
        env_overrides={"BIGQMT_SIM_ENABLED": "1"},
        build_out=str(build_out),
        encrypt=True,
        encrypted_out=str(enc_out),
        deploy_dir=str(tmp_path / "unmounted_dir"),
        ssh_host="win",
        win_qmt_dir=r"D:\gjzq_qmt_ceshi_new",
        transport="auto",
        runner=fake_runner,
    )
    assert res["encrypted"] is True
    assert res["copied"] is True
    assert res["transport"] == "scp"
    assert res["destination"] == "win:D:/gjzq_qmt_ceshi_new/python/BIGQMT.py"
    assert enc_out.is_file()
    assert len(scp_cmds) == 1
    assert scp_cmds[0][-1] == "win:D:/gjzq_qmt_ceshi_new/python/BIGQMT.py"
