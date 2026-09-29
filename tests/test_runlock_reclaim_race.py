"""Hop dong reclaim-race cua acquire_singleton_lock (Fix-ZC).

Su co that 2026-08-21 22:28:05 (locks/runlock_audit.log):
    pid=45540 name=folder_watcher RECLAIM dead-lock pid=18488 age=600s
    pid=45540 name=folder_watcher FAIL-OPEN FileNotFoundError: ... q_runlock_folder_watcher.lock
Chu cu 18488 chay atexit _release() DUNG trong khe giua _audit(RECLAIM) va
os.unlink(). unlink nem FileNotFoundError -> roi vao nhanh `except OSError`
-> FAIL-OPEN tra ve path NHUNG khong he tao lockfile va khong dang ky atexit.
Ket qua do duoc: locks/ khong co q_runlock_folder_watcher.lock, nen luot
22:38:01 ACQUIRED tu nhien -> HAI clm_folder_watcher.py cung song va cung mo
ket noi ESTABLISHED tới :8088. Dung cai song song bi cam.

unlink nem FileNotFoundError nghia la lock DA BIEN MAT - dung y muon - nen phai
di tiep va tao lock, khong duoc coi la loi.
"""
import os
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

import clm_lib.runlock as rl  # noqa: E402


@pytest.fixture
def lockdir(tmp_path, monkeypatch):
    """Cach ly THAT: doi _LOCK_DIR sang temp, khong cham ToolQ/locks/."""
    d = tmp_path / "locks"
    d.mkdir()
    monkeypatch.setattr(rl, "_LOCK_DIR", str(d))
    # The fake holder pids here are mocked alive; the birth probe must not read
    # the real process table for them (a real process may own the number).
    monkeypatch.setattr(rl, "_BIRTH", lambda pid: None)
    return d


def _lock(d, name="fw"):
    return d / ("q_runlock_%s.lock" % name)


def _owner(p):
    return p.read_text(encoding="utf-8").split("|", 1)[0]


def test_holder_releases_inside_reclaim_window_still_leaves_a_lock(lockdir, monkeypatch):
    """Khe dua THAT: chu cu nha lock giua _audit(RECLAIM) va os.unlink."""
    lk = _lock(lockdir)
    lk.write_text("999999|%d" % int(time.time()), encoding="utf-8")
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: False)

    real = rl._audit

    def racing_audit(name, action):
        real(name, action)
        if action.startswith("RECLAIM"):
            try:
                lk.unlink()   # atexit _release() cua chu cu no DUNG o day
            except OSError:
                pass

    monkeypatch.setattr(rl, "_audit", racing_audit)
    got = rl.acquire_singleton_lock("fw")
    assert got is not None, "phai lay duoc lock"
    assert lk.exists(), "lockfile PHAI ton tai (bug cu: FAIL-OPEN khong tao lock)"
    assert _owner(lk) == str(os.getpid()), _owner(lk)


def test_next_scheduled_run_is_still_blocked_after_that_race(lockdir, monkeypatch):
    """Hau qua that su: luot ke tiep phai bi CHAN, khong duoc chay song song."""
    lk = _lock(lockdir)
    lk.write_text("999999|%d" % int(time.time()), encoding="utf-8")
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: False)
    real = rl._audit

    def racing_audit(name, action):
        real(name, action)
        if action.startswith("RECLAIM"):
            try:
                lk.unlink()
            except OSError:
                pass

    monkeypatch.setattr(rl, "_audit", racing_audit)
    assert rl.acquire_singleton_lock("fw") is not None
    monkeypatch.setattr(rl, "_audit", real)
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: True)
    assert rl.acquire_singleton_lock("fw") is None, "luot 2 phai bi chan"


def test_lock_vanishing_before_getmtime_is_not_an_error(lockdir, monkeypatch):
    """Khe dua thu hai: lock bien mat giua exists() va getmtime()."""
    lk = _lock(lockdir, "fw2")
    lk.write_text("999999|%d" % int(time.time()), encoding="utf-8")
    real_getmtime = os.path.getmtime

    def vanishing(p):
        if str(p).endswith("q_runlock_fw2.lock"):
            try:
                lk.unlink()
            except OSError:
                pass
            raise FileNotFoundError(2, "gone", str(p))
        return real_getmtime(p)

    monkeypatch.setattr(os.path, "getmtime", vanishing)
    got = rl.acquire_singleton_lock("fw2")
    assert got is not None
    monkeypatch.setattr(os.path, "getmtime", real_getmtime)
    assert lk.exists(), "phai tao duoc lock moi"
    assert _owner(lk) == str(os.getpid())


def test_live_lock_still_blocks(lockdir, monkeypatch):
    """Khong regression: chu con song thi phai nhuong va KHONG ghi de."""
    lk = _lock(lockdir, "fw3")
    lk.write_text("123456|%d" % int(time.time()), encoding="utf-8")
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: True)
    assert rl.acquire_singleton_lock("fw3") is None
    assert _owner(lk) == "123456", "khong duoc ghi de lock cua chu song"


def test_plain_acquire_and_stale_reclaim(lockdir, monkeypatch):
    """Khong regression: duong sach + thu hoi lock chet binh thuong."""
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: False)
    lk = _lock(lockdir, "fw4")
    assert rl.acquire_singleton_lock("fw4") is not None
    assert lk.exists() and _owner(lk) == str(os.getpid())
    lk.write_text("999999|%d" % int(time.time()), encoding="utf-8")
    assert rl.acquire_singleton_lock("fw4") is not None
    assert _owner(lk) == str(os.getpid()), "phai thu hoi duoc lock chet"


def test_real_oserror_still_fails_open(lockdir, monkeypatch):
    """Giu nguyen hop dong cu: loi THAT (khong phai dua) thi fail open."""
    real_open = os.open

    def boom(path, *a, **kw):
        if str(path).endswith("q_runlock_fw5.lock"):
            raise PermissionError(13, "denied", str(path))
        return real_open(path, *a, **kw)

    monkeypatch.setattr(os, "open", boom)
    got = rl.acquire_singleton_lock("fw5")
    monkeypatch.setattr(os, "open", real_open)
    assert got == str(_lock(lockdir, "fw5")), got
    assert not _lock(lockdir, "fw5").exists()


# Phase -1.4a (2026-08-27): reclaim_reason in {dead_pid, ttl_expired}.
# PID-liveness is already first; these tests pin the audit token and the
# "dead PID does not wait for TTL" contract that the 27/08 40-min stall
# (pid=49140 age=1199s -> 2399s) violated in the audit trail, not the code.


def _capture_audit(monkeypatch):
    actions = []
    real = rl._audit

    def cap(name, action):
        actions.append(action)
        real(name, action)

    monkeypatch.setattr(rl, "_audit", cap)
    return actions


def test_dead_pid_reclaims_immediately_with_reason(lockdir, monkeypatch):
    """Dead holder + age << TTL => reclaim now, reclaim_reason=dead_pid."""
    actions = _capture_audit(monkeypatch)
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: False)
    lk = _lock(lockdir, "fw_dead")
    lk.write_text("999999|%d" % int(time.time()), encoding="utf-8")
    got = rl.acquire_singleton_lock("fw_dead", stale_after_s=1800)
    assert got is not None
    assert _owner(lk) == str(os.getpid())
    assert any("reclaim_reason=dead_pid" in a for a in actions), actions
    assert not any("reclaim_reason=ttl_expired" in a for a in actions), actions
    assert not any("hung-lock" in a for a in actions), actions


def test_live_lock_under_ttl_skips_without_reclaim_reason(lockdir, monkeypatch):
    """Live holder younger than TTL+grace => SKIP, no reclaim."""
    actions = _capture_audit(monkeypatch)
    monkeypatch.setattr(rl, "_pid_alive", lambda pid: True)
    lk = _lock(lockdir, "fw_live")
    lk.write_text("123456|%d" % int(time.time()), encoding="utf-8")
    assert rl.acquire_singleton_lock("fw_live", stale_after_s=1800) is None
    assert _owner(lk) == "123456"
    assert any(a.startswith("SKIP live-lock") for a in actions), actions
    assert not any("reclaim_reason=" in a for a in actions), actions


def test_live_hung_lock_reclaims_with_ttl_expired(lockdir, monkeypatch):
    """Live holder past TTL+grace => kill+reclaim, reclaim_reason=ttl_expired."""
    monkeypatch.setenv("CLM_RECLAIM_GRACE_S", "0")
    lk = _lock(lockdir, "fw_ttl")
    lk.write_text("123456|%d" % int(time.time() - 10000), encoding="utf-8")
    old = time.time() - 10000
    os.utime(str(lk), (old, old))

    holder = {"alive": True}

    def pid_alive(pid):
        if pid == 123456:
            return holder["alive"]
        return False

    monkeypatch.setattr(rl, "_pid_alive", pid_alive)

    class _R:
        returncode = 0
        stdout = ""
        stderr = ""

    def fake_run(args, **_kw):
        joined = " ".join(str(a) for a in args).lower()
        if "/pid" in joined and "123456" in joined:
            holder["alive"] = False
            return _R()
        raise AssertionError("unexpected subprocess.run %r" % (args,))

    monkeypatch.setattr(rl.subprocess, "run", fake_run)
    actions = _capture_audit(monkeypatch)
    got = rl.acquire_singleton_lock("fw_ttl", stale_after_s=60)
    assert got is not None, actions
    assert _owner(lk) == str(os.getpid())
    assert any("reclaim_reason=ttl_expired" in a for a in actions), actions
    assert not any("reclaim_reason=dead_pid" in a for a in actions), actions
