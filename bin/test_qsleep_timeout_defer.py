#!/usr/bin/env python3
"""Deterministic tests for QSleep timeout/defer helpers.

This script does not call Hermes/Qwen or touch the live ToolQ ledger.
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "qsleep" / "bin"))

import clm_qnight_runner as runner  # noqa: E402


def test_run_capture_tree_timeout() -> None:
    code, stdout, stderr, err = runner._run_capture_tree(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        timeout=1,
    )
    assert code == "timeout", (code, stdout, stderr, err)
    assert err == "kick_timeout", (code, stdout, stderr, err)


def test_defer_roundtrip_and_expiry() -> None:
    with tempfile.TemporaryDirectory(prefix="toolq_qsleep_defer_") as td:
        p = Path(td) / "failed.jsonl"
        runner._defer_group(p, [30, 31], "unit_timeout", cooldown_sec=60)
        assert runner._load_deferred_raw(p) == {30, 31}
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps({
                "raw_ids": [99],
                "reason": "expired",
                "failed_at": time.time() - 120,
                "next_retry_at": time.time() - 60,
            }) + "\n")
        assert runner._load_deferred_raw(p) == {30, 31}


def test_cleanup_kick_timeout_scope() -> None:
    # A timed-out child does not own the lock or any lease it may have seen: the
    # old prefix glob removed raw-10 while handling raw-1. Cleanup must defer to
    # owner-checked admission and leave every ownership file and progress alone.
    with tempfile.TemporaryDirectory(prefix="toolq_qsleep_cleanup_") as td:
        qroot = Path(td)
        ledger = qroot / "ledger"
        leases = ledger / "cluster_leases"
        leases.mkdir(parents=True)
        (ledger / "qsleep.lock").write_text("locked", encoding="utf-8")
        target = leases / "raw-30-31-abc.lease"
        prefix_twin = leases / "raw-30-310-def.lease"
        target.write_text("{}", encoding="utf-8")
        prefix_twin.write_text("{}", encoding="utf-8")

        out = runner._cleanup_kick_timeout(qroot, [30, 31], "kick_timeout")

        assert out["cleanup_deferred"] is True, out
        assert out["raw_ids"] == [30, 31], out
        assert (ledger / "qsleep.lock").read_text(encoding="utf-8") == "locked"
        assert target.exists() and prefix_twin.exists()
        assert not (ledger / "qsleep_progress.json").exists()


def test_watchdog_nonzero_exit_is_failure() -> None:
    with tempfile.TemporaryDirectory(prefix="toolq_qnight_watchdog_") as td:
        result = runner._run_with_watchdog(
            [sys.executable, "-c", "import sys; print('boom'); sys.exit(7)"],
            "unit", td, poll_sec=0.05,
        )
        assert result.startswith("err: exit=7"), result
        assert runner._phase_failed(result)
        assert not runner._phase_failed("ok: exit=0")
        assert runner._phase_failed(json.dumps({"ok": False, "error": "failed"}))


def test_qnight_singleton_lock() -> None:
    sys.path.insert(0, str(ROOT / "bin"))
    from clm_lib import runlock

    old_dir = runlock._LOCK_DIR
    try:
        with tempfile.TemporaryDirectory(prefix="toolq_qnight_lock_") as td:
            runlock._LOCK_DIR = td
            first = runlock.acquire_singleton_lock("qnight", stale_after_s=1)
            second = runlock.acquire_singleton_lock("qnight", stale_after_s=1)
            assert first is not None
            assert second is None
            Path(first).unlink()
            Path(first).write_text("999999999|0", encoding="utf-8")
            os.utime(first, (0, 0))
            assert runlock.acquire_singleton_lock("qnight", stale_after_s=1) is not None
    finally:
        runlock._LOCK_DIR = old_dir


def main() -> int:
    tests = [
        test_run_capture_tree_timeout,
        test_defer_roundtrip_and_expiry,
        test_cleanup_kick_timeout_scope,
        test_watchdog_nonzero_exit_is_failure,
        test_qnight_singleton_lock,
    ]
    for test in tests:
        test()
        print("PASS", test.__name__)
    print("PASS all qsleep timeout/defer tests")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
