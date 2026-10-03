#!/usr/bin/env python3
"""Static regression tests for Q activation scripts."""

from __future__ import annotations

import json
import os
import subprocess
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parent


class ActivationScriptsTest(unittest.TestCase):
    def test_q_s_bat_shim_always_calls_the_install_q_s(self) -> None:
        # Room 1809 W5d: Q_S.bat is CODE, so bin\Q_S.bat always calls the copy next to
        # this bin dir (%~dp0..), never %CLAUDE_MEM_HOME%\Q_S.bat (a DATA root may hold
        # no code, or other code). The root Q_S.bat still takes its DATA root from HOME.
        text = (ROOT / "Q_S.bat").read_text(encoding="utf-8", errors="replace")
        self.assertIn('call "%~dp0..\\Q_S.bat"', text)
        self.assertNotIn("%CLAUDE_MEM_HOME%\\Q_S.bat", text)
        self.assertNotIn(".claude-mem", text)
        root_q_s = (ROOT.parent / "Q_S.bat").read_text(encoding="utf-8", errors="replace")
        self.assertIn("if defined CLAUDE_MEM_HOME", root_q_s)
        self.assertIn('set "Q_CODE=%~dp0."', root_q_s)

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

    def test_q_s_install_task_printonly_contract(self) -> None:
        """WHY: bin\\Q_S_install_task.ps1 is the SOT for \\ClaudeMemLibrarianApiHighIL.
        WHY trigger Delay must be PT1M: at the resume-logon 2026-09-28 11:24:06 the
        logon tasks fired ~9s BEFORE D: re-mounted (Ntfs 98 at 11:24:15) and this
        action lives on D: (matching \\ToolQ-AutoStart).
        WHY read the contract from -PrintOnly, not the text order: New-ScheduledTask
        COPIES the trigger, so a Delay set after it never reaches the task (measured
        2026-09-28); -PrintOnly prints the task object itself.
        WHY -NoPause too: if the -PrintOnly elevation skip ever regresses, the
        installer must exit 1 here, never raise a UAC prompt inside a test."""
        installer = ROOT / "Q_S_install_task.ps1"
        text = installer.read_text(encoding="utf-8", errors="replace")
        printonly_at = text.index("if ($PrintOnly)")
        exit_at = text.index("exit 0", printonly_at)
        # WHY guard BEFORE running: this suite may run at High IL through [A]; if the
        # -PrintOnly exit ever moved below the first (Un)Register-ScheduledTask call,
        # running the installer here would unregister/re-register the live task.
        # WHY both anchors: str.index is case-sensitive, so "Register-..." alone never
        # matches the Unregister call that runs FIRST (an exit placed between the two
        # passed the old guard, measured 2026-09-29).
        live_calls = [i for i in (text.find("Unregister-ScheduledTask -TaskName"),
                                  text.find("Register-ScheduledTask -TaskName")) if i >= 0]
        self.assertTrue(live_calls)
        self.assertLess(exit_at, min(live_calls))
        env = dict(os.environ)
        # Resolve paths from the script location (a copy tree resolves to itself),
        # not from the caller's CLAUDE_MEM_HOME.
        env.pop("CLAUDE_MEM_HOME", None)
        proc = subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
             "-File", str(installer), "-PrintOnly", "-NoPause"],
            capture_output=True, text=True, timeout=120, env=env,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        info = json.loads(proc.stdout)
        self.assertEqual(info["task_name"], "ClaudeMemLibrarianApiHighIL")
        self.assertEqual(info["execute"], "powershell.exe")
        self.assertIn('-File "' + str(ROOT / "Q_S_task_action.ps1") + '"', info["arguments"])
        self.assertIn("-WindowStyle Hidden", info["arguments"])
        self.assertEqual(info["working_directory"], str(ROOT))
        self.assertEqual(info["trigger_type"], "MSFT_TaskLogonTrigger")
        self.assertIsNone(info["trigger_user"])
        self.assertEqual(info["trigger_delay"], "PT1M")
        self.assertEqual(info["execution_time_limit"], "PT0S")
        self.assertTrue(info["start_when_available"])
        self.assertEqual(info["multiple_instances"], "IgnoreNew")
        self.assertFalse(info["disallow_start_if_on_batteries"])
        self.assertFalse(info["stop_if_going_on_batteries"])
        self.assertEqual(info["run_level"], "Highest")
        self.assertEqual(info["logon_type"], "Interactive")
        self.assertEqual(info["user_id"], os.environ["USERNAME"])
        self.assertIn("SOT: bin\\Q_S_install_task.ps1", info["description"])


if __name__ == "__main__":
    unittest.main()
