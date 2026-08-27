"""-1.4b: derive running/status from heartbeat + PID, never from persisted running."""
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
    state_envelope,
)


def _iso(delta_s: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=delta_s)).isoformat().replace(
        "+00:00", "Z"
    )


def test_persisted_running_dead_pid_is_stale_abandoned():
    state = {
        "running": True,
        "status": "running",
        "current": "p5_embed",
        "heartbeat_at": _iso(10),
        "current_worker": {"pid": 999999, "run_id": "r1", "phase": "p5_embed",
                           "heartbeat_at": _iso(10)},
    }
    out = apply_derived(state, pid_alive_fn=lambda _pid: False)
    assert out["running"] is False
    assert out["status"] == STALE_ABANDONED
    assert out["derive_reason"] == "dead_pid"
    assert qnight_is_running(state, pid_alive_fn=lambda _pid: False) is False


def test_stale_heartbeat_live_pid_is_stale_abandoned():
    state = {
        "running": True,
        "status": "running",
        "heartbeat_at": _iso(4000),
        "current_worker": {"pid": 42, "run_id": "r1", "phase": "p5_embed",
                           "heartbeat_at": _iso(4000)},
    }
    out = apply_derived(state, pid_alive_fn=lambda _pid: True, stale_seconds=1800)
    assert out["running"] is False
    assert out["status"] == STALE_ABANDONED
    assert out["derive_reason"] == "stale_heartbeat"


def test_live_fresh_stays_running():
    state = {
        "running": True,
        "status": "running",
        "heartbeat_at": _iso(5),
        "current_worker": {"pid": 42, "run_id": "r1", "phase": "p5_embed",
                           "heartbeat_at": _iso(5)},
    }
    out = apply_derived(state, pid_alive_fn=lambda _pid: True, stale_seconds=1800)
    assert out["running"] is True
    assert out["status"] == "running"
    assert out["derive_reason"] == "live"


def test_never_trusts_persisted_running_without_claim_fields():
    # Flat old file: running=true, no pid, stale heartbeat => abandoned.
    state = {"running": True, "status": "running", "heartbeat_at": _iso(50_000)}
    out = apply_derived(state, pid_alive_fn=lambda _pid: True, stale_seconds=1800)
    assert out["running"] is False
    assert out["status"] == STALE_ABANDONED
    assert out["derive_reason"] == "stale_heartbeat"


def test_completed_is_not_rewritten():
    state = {"running": False, "status": "completed", "heartbeat_at": _iso(9_000)}
    out = apply_derived(state, pid_alive_fn=lambda _pid: False)
    assert out["running"] is False
    assert out["status"] == "completed"
    assert out["derive_reason"] == "not_claimed"


def test_read_path_derives_without_mutating_disk(tmp_path):
    path = tmp_path / "qnight_state.json"
    body = {
        "running": True,
        "status": "running",
        "heartbeat_at": _iso(10),
        "pid": 12345,
        "current_worker": {"pid": 12345, "run_id": "old", "phase": "p5_embed",
                           "heartbeat_at": _iso(10)},
    }
    path.write_text(json.dumps(body), encoding="utf-8")
    derived = read_qnight_derived(path, pid_alive_fn=lambda _pid: False)
    assert derived["running"] is False
    assert derived["status"] == STALE_ABANDONED
    on_disk = json.loads(path.read_text(encoding="utf-8"))
    assert on_disk["running"] is True
    assert on_disk["status"] == "running"


def test_envelope_still_versioned():
    env = state_envelope("run-1", "p5_embed", "running")
    assert env["schema_version"] == 1
    assert env["run_id"] == "run-1"
    assert "heartbeat_at" in env


def test_missing_state_is_not_running():
    out = apply_derived(None)
    assert out["running"] is False
    assert out["status"] == "stopped"
    assert out["derive_reason"] == "missing"
    assert qnight_is_running(None) is False
