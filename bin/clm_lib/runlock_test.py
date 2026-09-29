# -*- coding: utf-8 -*-
"""Regression tests for Windows singleton-lock PID reuse handling."""
from unittest.mock import patch

from clm_lib import runlock


def test_windows_pid_reuse_from_non_python_process_is_not_live():
    with patch.object(runlock.os, "name", "nt"), patch.object(
        runlock,
        "_win_process_snapshot",
        return_value=(True, "ctfmon.exe"),
    ):
        assert not runlock._pid_alive(36084)


def test_windows_python_lock_owner_is_live():
    with patch.object(runlock.os, "name", "nt"), patch.object(
        runlock,
        "_win_process_snapshot",
        return_value=(True, "python.exe"),
    ):
        assert runlock._pid_alive(36084)


if __name__ == "__main__":
    test_windows_pid_reuse_from_non_python_process_is_not_live()
    test_windows_python_lock_owner_is_live()
    print("OK runlock PID reuse regression")
