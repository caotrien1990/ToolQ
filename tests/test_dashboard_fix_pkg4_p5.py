"""Pkg4 K-25 repro + regression (BE): the p5/embed phase carries TWO
fields with different jobs -- `running` stays the embed-SLOT field
(fail-closed: a flag file without a pid still reads running=True, so
nothing downstream may treat the slot as free), while the new
`display_running` is the only field a display may trust: True only when
a pid was read from the flag AND that pid is alive. p5 has no heartbeat
field; pid liveness is the display gate for this phase.

The `running` assertions below pin the PRE-EXISTING slot values (they
must pass before and after the fix); the `display_running` assertions
are the repro (the field does not exist before the fix).
"""
import json
import os
import subprocess
import sys

from clm_lib import routes_read as rr


def _led(tmp_path, content=None):
    led = tmp_path / "ledger"
    led.mkdir(exist_ok=True)
    if content is not None:
        (led / "embed.running").write_text(content, encoding="utf-8")
    return led


def test_no_flag_neither_running_nor_displayed(tmp_path):
    out = rr._p5_from_embed_flag(_led(tmp_path))
    assert out["running"] is False
    assert out["display_running"] is False


def test_flag_without_pid_slot_locked_but_not_displayed(tmp_path):
    """The K-25 orphan-flag case: slot stays locked, ticker must not
    show the phase as running."""
    led = _led(tmp_path, json.dumps({"started": 1700000000}))
    out = rr._p5_from_embed_flag(led)
    assert out["running"] is True  # slot field: unchanged fail-closed
    assert out["reason"] == "flag_present_no_pid"
    assert out["display_running"] is False


def test_flag_unreadable_same_as_no_pid(tmp_path):
    led = _led(tmp_path, "not json {")
    out = rr._p5_from_embed_flag(led)
    assert out["running"] is True
    assert out["display_running"] is False


def test_flag_with_live_pid_displayed(tmp_path):
    led = _led(tmp_path, json.dumps({"pid": os.getpid()}))
    out = rr._p5_from_embed_flag(led)
    assert out["running"] is True
    assert out["pid"] == os.getpid()
    assert out["display_running"] is True


def test_flag_with_dead_pid_neither(tmp_path):
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait()
    led = _led(tmp_path, json.dumps({"pid": child.pid}))
    out = rr._p5_from_embed_flag(led)
    assert out["running"] is False
    assert out["reason"] == "dead_pid"
    assert out["display_running"] is False


def test_flag_bind_mismatch_slot_locked_but_not_displayed(tmp_path, monkeypatch):
    """M-1(a): pid is alive but the bind probe PROVES it is not the
    process that wrote the flag (cmdline is notepad, no writer marker):
    slot stays fail-closed (running=True, reason=probe_unknown) but
    the display field must be False."""
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"cmdline": "C:\\Windows\\notepad.exe"}
    )
    led = _led(tmp_path, json.dumps({"pid": os.getpid()}))
    out = rr._p5_from_embed_flag(led)
    assert out["running"] is True  # slot field: unchanged
    assert out["reason"] == "probe_unknown"
    assert out["pid_bind"] == "mismatch"
    assert out["display_running"] is False


def test_flag_pid_alive_probe_exception_not_displayed(tmp_path, monkeypatch):
    """M-1(b): _pid_alive raises -> slot path fail-opens (alive=True,
    running stays True, reason still live_pid) but liveness was never
    established, so display_running must be False."""
    def _boom(pid):
        raise RuntimeError("pid_alive probe failed")

    monkeypatch.setattr("clm_lib.runlock._pid_alive", _boom)
    monkeypatch.setattr(rr, "_p5_interactive_hold_active", lambda led: False)
    monkeypatch.setattr(
        rr, "_p5_pid_identity", lambda pid: {"cmdline": "python clm_semantic_embed.py"}
    )
    monkeypatch.setattr(rr, "_p5_ws_mb", lambda pid: 1600.0)
    monkeypatch.setattr(
        rr, "_p5_wal_probe",
        lambda: {"wal_present": True, "wal_mtime_age": 1.3},
    )
    led = _led(tmp_path, json.dumps({"pid": os.getpid()}))
    out = rr._p5_from_embed_flag(led)
    assert out["running"] is True  # slot field: unchanged fail-open
    assert out["reason"] == "live_pid"
    assert out["display_running"] is False
