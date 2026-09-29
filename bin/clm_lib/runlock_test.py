# -*- coding: utf-8 -*-
"""Regression tests for Windows singleton-lock PID reuse handling."""
from types import SimpleNamespace
from unittest.mock import patch

from clm_lib import runlock


def test_windows_pid_reuse_from_non_python_process_is_not_live():
    with patch.object(runlock.os, "name", "nt"), patch.object(
        runlock.subprocess,
        "run",
        return_value=SimpleNamespace(stdout='"ctfmon.exe","36084","Console","2"\n'),
    ):
        assert not runlock._pid_alive(36084)


def test_windows_python_lock_owner_is_live():
    with patch.object(runlock.os, "name", "nt"), patch.object(
        runlock.subprocess,
        "run",
        return_value=SimpleNamespace(stdout='"python.exe","36084","Console","2"\n'),
    ):
        assert runlock._pid_alive(36084)


if __name__ == "__main__":
    test_windows_pid_reuse_from_non_python_process_is_not_live()
    test_windows_python_lock_owner_is_live()
    print("OK runlock PID reuse regression")
