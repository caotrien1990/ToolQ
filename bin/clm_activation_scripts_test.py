#!/usr/bin/env python3
"""Static regression tests for Q activation scripts."""

from __future__ import annotations

import json
import subprocess
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parent


class ActivationScriptsTest(unittest.TestCase):
    def test_q_s_bat_prefers_claude_mem_home_with_dsafe_fallback(self) -> None:
        # STT-2: bin\Q_S.bat must prefer CLAUDE_MEM_HOME and fall back to the D-root
        # Q_S.bat via script location (%~dp0..), never silently to the legacy C root.
        text = (ROOT / "Q_S.bat").read_text(encoding="utf-8", errors="replace")
        self.assertIn("CLAUDE_MEM_HOME", text)
        self.assertIn("%~dp0..\\Q_S.bat", text)
        self.assertNotIn("%USERPROFILE%\\.claude-mem", text)

    def test_task_action_port_query_is_fail_closed_dedupe_and_force_stop(self) -> None:
        # Room 1809 E3: the task action reads port owners only through the shared
        # clm_port_identity.ps1 helper. A failed query is UNKNOWN (exit 6 before the
        # kill, exit 7 after it), never an empty port, so the old silent native query
        # and its netstat fallback must not come back.
        text = (ROOT / "Q_S_task_action.ps1").read_text(encoding="utf-8", errors="replace")
        self.assertIn("clm_port_identity.ps1", text)
        self.assertIn("Get-PortOwnerPid", text)
        self.assertIn("query_failed", text)
        self.assertIn("exit 6", text)
        self.assertIn("exit 7", text)
        self.assertNotIn("Get-NetTCPConnection", text)
        self.assertNotIn("netstat", text)
        self.assertIn("Sort-Object -Unique", text)
        self.assertIn("Stop-Process", text)
        self.assertIn("-Force", text)

    def test_autostart_installer_printonly_contract(self) -> None:
        # QN269: bin\ToolQ_AutoStart_install_task.ps1 is the SOT for \ToolQ-AutoStart.
        # WHY ExecutionTimeLimit must be PT0S (not the measured PT5M): the chain
        # ToolQStartupRunner.ps1 -> toolq_startup.bat -> Q_S.bat -> start_qwen.bat
        # waits up to 36x10s = 360s for Qwen, longer than PT5M; 0 of 7 logons since
        # 2026-09-16 wrote the runner's 'toolq_startup exit=' stamp.
        # WHY trigger Delay must be PT1M: at the resume-logon 2026-09-28 11:24:06
        # the task fired ~9s BEFORE D: re-mounted (Ntfs 98 at 11:24:15), so wscript
        # could not find the D: script (WSH popup).
        # -PrintOnly builds the task objects, prints ONE JSON contract and exits 0
        # WITHOUT registering anything, so this test never touches the real task.
        installer = ROOT / "ToolQ_AutoStart_install_task.ps1"
        proc = subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
             "-File", str(installer), "-PrintOnly"],
            capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        info = json.loads(proc.stdout)
        self.assertEqual(info["execution_time_limit"], "PT0S")
        self.assertEqual(info["trigger_delay"], "PT1M")
        self.assertEqual(info["trigger_type"], "MSFT_TaskLogonTrigger")
        self.assertEqual(info["execute"], "wscript.exe")
        self.assertIn(str(ROOT / "clm_run_hidden.vbs"), info["arguments"])
        self.assertIn(str(ROOT / "ToolQStartupRunner.ps1"), info["arguments"])
        self.assertEqual(info["run_level"], "Highest")
        self.assertEqual(info["logon_type"], "Interactive")
        self.assertEqual(info["multiple_instances"], "IgnoreNew")
        self.assertTrue(info["start_when_available"])
        self.assertFalse(info["disallow_start_if_on_batteries"])
        # WHY False: New-ScheduledTaskSettingsSet defaults StopIfGoingOnBatteries=True; measured task had False (XML diff 2026-09-28).
        self.assertFalse(info["stop_if_going_on_batteries"])

    def test_q_s_install_task_logon_delay_position(self) -> None:
        """WHY: at the resume-logon 2026-09-28 11:24:06 the logon tasks fired
        ~9s BEFORE D: re-mounted (Ntfs 98 at 11:24:15) and this action lives on
        D:, so the AtLogOn trigger needs Delay PT1M (matching \\ToolQ-AutoStart).
        The installer self-elevates and is interactive (Read-Host), so it cannot
        be run in tests -- assert the TEXT ORDER instead: the Delay line must
        come AFTER 'New-ScheduledTaskTrigger -AtLogOn' and BEFORE the
        'New-ScheduledTask -Action' line that builds the task object."""
        text = (ROOT / "Q_S_install_task.ps1").read_text(encoding="utf-8", errors="replace")
        lines = text.splitlines()
        i_trigger = next(i for i, l in enumerate(lines) if "New-ScheduledTaskTrigger -AtLogOn" in l)
        i_delay = next(i for i, l in enumerate(lines) if l.strip() == "$trigger.Delay = 'PT1M'")
        i_task = next(i for i, l in enumerate(lines) if l.strip().startswith("$task") and "New-ScheduledTask -Action" in l)
        self.assertLess(i_trigger, i_delay, "Delay must be set after the AtLogOn trigger line")
        self.assertLess(i_delay, i_task, "Delay must be set before New-ScheduledTask builds the task")


if __name__ == "__main__":
    unittest.main()
