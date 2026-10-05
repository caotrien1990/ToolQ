from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_qagent_launcher_uses_health_owner_recovery():
    launcher = (ROOT / "qsleep" / "bin" / "start_qagent.bat").read_text(encoding="utf-8")
    helper = (ROOT / "qsleep" / "bin" / "QAgentRecovery.ps1").read_text(encoding="utf-8")
    assert "QAgentRecovery.ps1" in launcher
    assert "8090/health" in launcher
    assert "8090/health" in helper
    assert "Get-CimInstance Win32_Process" in helper
    assert r"-m\s+q_agent\b" in helper
    assert "Stop-Process -Id $qpid -Force" in helper
    assert "Start-Process -FilePath $pyw" in helper
    assert "healthy :8090" in helper
    assert "-Recover" in launcher
    assert "$QHome" in helper
    assert "$home =" not in helper
    assert "foreach ($pid in" not in helper
    assert "qagent_recovery.log" in helper
    assert "qHomeState" in helper
    assert 'set "PYTHONUTF8=1"' in launcher
    assert 'start "q-agent" /b' in launcher


def test_qagent_recovery_is_not_owned_by_api_restart():
    action = (ROOT / "bin" / "Q_S_task_action.ps1").read_text(encoding="utf-8")
    assert "$restartPorts = @(8082)" in action
    assert "-m q_agent" not in action


def test_qagent_supervisor_launcher_paths_and_dispatch():
    sup = (ROOT / "bin" / "clm_service_supervisor.ps1").read_text(encoding="utf-8")
    assert "qsleep\\bin\\start_qwen.bat" in sup
    assert "qsleep\\bin\\QAgentRecovery.ps1" in sup
    assert "powershell.exe -NoProfile -ExecutionPolicy Bypass -File" in sup
    assert "-Recover" in sup
