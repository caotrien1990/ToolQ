#!/usr/bin/env python3
"""Static regression tests for Q activation scripts."""

from __future__ import annotations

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

    def test_task_action_keeps_pid_fallback_dedupe_and_force_stop(self) -> None:
        text = (ROOT / "Q_S_task_action.ps1").read_text(encoding="utf-8", errors="replace")
        self.assertIn("Get-NetTCPConnection", text)
        self.assertIn("netstat -ano", text)
        self.assertIn("Sort-Object -Unique", text)
        self.assertIn("Stop-Process", text)
        self.assertIn("-Force", text)


if __name__ == "__main__":
    unittest.main()
