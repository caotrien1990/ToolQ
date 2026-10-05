"""ST10 apply_derived recycled-PID image fence.

Invariant: qnight_state running=true + live pid whose image is
chrome.exe must NOT stay running / live_pid.

ST06–ST09 fence /ops/progress + qwake. apply_derived still treats
live PID as running (handover #4 recycle family, CBM callers).
Does not rewrite qnight_state.json.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "qsleep"))

from state_io import (  # noqa: E402
    STALE_ABANDONED,
    apply_derived,
    qnight_is_running,
    read_qnight_derived,
)


def _iso(delta_s: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=delta_s)).isoformat().replace(
        "+00:00", "Z"
    )


def _running_state(pid: int = 43120) -> dict:
    return {
        "running": True,
        "status": "running",
        "current": "p5_embed",
        "heartbeat_at": _iso(10),
        "pid": pid,
        "current_worker": {
            "pid": pid,
            "run_id": "r-chrome",
            "phase": "p5_embed",
            "heartbeat_at": _iso(10),
        },
    }


def test_apply_derived_chrome_pid_is_not_running():
    state = _running_state()
    out = apply_derived(
        state,
        pid_alive_fn=lambda _pid: True,
        pid_image_fn=lambda _pid: r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    )
    assert out["running"] is False, out
    assert out["status"] == STALE_ABANDONED
    assert out["derive_reason"] == "pid_recycle"
    assert qnight_is_running(
        state,
        pid_alive_fn=lambda _pid: True,
        pid_image_fn=lambda _pid: "chrome.exe",
    ) is False


def test_apply_derived_recycle_does_not_rewrite_disk(tmp_path):
    path = tmp_path / "qnight_state.json"
    body = _running_state(43120)
    path.write_text(json.dumps(body), encoding="utf-8")
    derived = read_qnight_derived(
        path,
        pid_alive_fn=lambda _pid: True,
        pid_image_fn=lambda _pid: "chrome.exe",
    )
    assert derived["running"] is False
    assert derived["derive_reason"] == "pid_recycle"
    on_disk = json.loads(path.read_text(encoding="utf-8"))
    assert on_disk["running"] is True
    assert on_disk["status"] == "running"
