#!/usr/bin/env python3
"""Static regression tests for Q activation scripts."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import time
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
    # ---- B12: clm_run_hidden.vbs /wait flag + installer wiring ----

    def test_run_hidden_vbs_wait_flag_static_contract(self) -> None:
        # B12: the default (no second argument) path must stay fire-and-forget, and the
        # /wait branch must wait and WScript.Quit the child's exit code.
        text = (ROOT / "clm_run_hidden.vbs").read_text(encoding="utf-8", errors="replace")
        self.assertIn('LCase(WScript.Arguments(1)) = "/wait"', text)
        self.assertIn("exitCode = sh.Run(cmd, 0, True)", text)
        self.assertIn("WScript.Quit exitCode", text)
        self.assertIn("sh.Run cmd, 0, False", text)

    def _run_vbs(self, vbs_path: Path, runner: Path, *extra: str) -> int:
        proc = subprocess.run(
            ["cscript.exe", "//NoLogo", str(vbs_path), str(runner), *extra],
            capture_output=True, text=True, timeout=120,
        )
        return proc.returncode

    def _wait_marker(self, marker: Path) -> None:
        # Fire-and-forget returns BEFORE the child finishes; the marker proves the
        # child actually ran and keeps temp-dir cleanup from racing a live powershell.
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if marker.exists():
                return
            time.sleep(0.2)
        self.fail(f"child marker never appeared: {marker}")

    def _fake_runner(self, tmp_path: Path, marker: Path) -> Path:
        runner = tmp_path / "fake_runner.ps1"
        runner.write_text(
            '"done" | Out-File -LiteralPath "' + str(marker) + '" -Encoding ascii\nexit 7\n',
            encoding="utf-8",
        )
        return runner

    def test_run_hidden_vbs_wait_propagates_child_exit_code(self) -> None:
        # B12: /wait makes the vbs exit with the runner's code; without it the vbs
        # stays fire-and-forget and exits 0 even when the runner exits 7.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            tmp_path = Path(tmp)
            vbs_copy = tmp_path / "clm_run_hidden.vbs"
            shutil.copy2(ROOT / "clm_run_hidden.vbs", vbs_copy)
            marker = tmp_path / "done_wait.txt"
            runner = self._fake_runner(tmp_path, marker)
            self.assertEqual(self._run_vbs(vbs_copy, runner, "/wait"), 7)
            self._wait_marker(marker)
            marker2 = tmp_path / "done_nowait.txt"
            runner2 = self._fake_runner(tmp_path, marker2)
            self.assertEqual(self._run_vbs(vbs_copy, runner2), 0)
            self._wait_marker(marker2)

    def test_run_hidden_vbs_unknown_second_argument_stays_fire_and_forget(self) -> None:
        # B12: a second argument other than /wait must not change the default path.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            tmp_path = Path(tmp)
            vbs_copy = tmp_path / "clm_run_hidden.vbs"
            shutil.copy2(ROOT / "clm_run_hidden.vbs", vbs_copy)
            marker = tmp_path / "done_bogus.txt"
            runner = self._fake_runner(tmp_path, marker)
            self.assertEqual(self._run_vbs(vbs_copy, runner, "/bogus"), 0)
            self._wait_marker(marker)

    def test_q_capture_installer_printonly_wait_arguments(self) -> None:
        # B12: both Q capture tasks get the /wait flag so LastTaskResult shows a failed
        # capture/distill. -PrintOnly builds each action and prints ONE JSON object per
        # task without any scheduler contact.
        installer = ROOT / "Q_capture_install_tasks.ps1"
        proc = subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
             "-File", str(installer), "-PrintOnly"],
            capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        decoder = json.JSONDecoder()
        infos = []
        rest = proc.stdout.lstrip()
        while rest:
            obj, end = decoder.raw_decode(rest)
            infos.append(obj)
            rest = rest[end:].lstrip()
        runners = {
            "ClaudeMemLibrarianCapture": "clm_librarian_capture_runner.ps1",
            "ClaudeMemLibrarianDistill": "clm_librarian_distill_runner.ps1",
        }
        self.assertEqual([i["task_name"] for i in infos], list(runners))
        for info in infos:
            self.assertEqual(info["execute"], "wscript.exe")
            self.assertIn(str(ROOT / "clm_run_hidden.vbs"), info["arguments"])
            self.assertIn(runners[info["task_name"]], info["arguments"])
            self.assertTrue(info["arguments"].endswith(" /wait"), info["arguments"])

    def test_autostart_installer_printonly_arguments_wait_flag(self) -> None:
        # B12: ToolQ-AutoStart also gets /wait; the runner is bounded-long (it exits
        # when the startup chain returns) and ExecutionTimeLimit is PT0S, so the wait
        # cannot be killed by Task Scheduler.
        installer = ROOT / "ToolQ_AutoStart_install_task.ps1"
        proc = subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
             "-File", str(installer), "-PrintOnly"],
            capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        info = json.loads(proc.stdout)
        self.assertTrue(info["arguments"].endswith(" /wait"), info["arguments"])


if __name__ == "__main__":
    unittest.main()
