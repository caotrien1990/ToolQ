"""Phase 6 no-overlap guard — should_skip gate for QSleep start.

Prevents concurrent QSleep runs via two signals:
  - qsleep_state.json status='running'
  - qsleep.lock age < 10 min (alive)

Lock stale > 10 min → silently cleared so a new run can proceed.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Tuple

_root = Path(__file__).resolve().parent.parent
if str(_root) not in sys.path:
    sys.path.insert(0, str(_root))
from state_io import atomic_write_json, heartbeat_is_stale, read_json, state_envelope


LOCK_STALE_SECONDS = 600  # 10 minutes

def _state_path(ledger_dir: str) -> Path:
    return Path(ledger_dir) / "qsleep_state.json"


def _lock_path(ledger_dir: str) -> Path:
    return Path(ledger_dir) / "qsleep.lock"


def _model_provenance() -> dict:
    import os
    try:
        value = json.loads(os.environ.get("QSLEEP_MODEL_PROVENANCE", "{}"))
    except (TypeError, ValueError):
        value = {}
    return value if isinstance(value, dict) else {}


def _state_with_provenance(run_id: str, phase: str, status: str, **extra) -> dict:
    payload = state_envelope(run_id, phase, status, **extra)
    provenance = _model_provenance()
    if provenance:
        payload["model_provenance"] = provenance
    return payload

def set_running(ledger_dir: str, run_id: str = "legacy") -> None:
    """Publish a versioned running state atomically."""
    atomic_write_json(
        _state_path(ledger_dir),
        _state_with_provenance(run_id, "cluster", "running"),
    )


def clear_running(ledger_dir: str, run_id: str = "legacy",
                  reason: str = "stopped") -> None:
    """Publish a versioned terminal state atomically."""
    atomic_write_json(
        _state_path(ledger_dir),
        _state_with_provenance(
            run_id, "cluster", "stopped", terminal_reason=reason
        ),
    )


def should_skip(ledger_dir: str) -> Tuple[bool, str]:
    """Check whether QSleep should skip starting.

    Returns
    -------
    (True, reason)  if a concurrent run is detected.
    (False, "")     if it is safe to start.
    """
    ledger_dir = str(Path(ledger_dir).resolve())

    # (1) qsleep_state.json status check
    sp = _state_path(ledger_dir)
    if sp.exists():
        state = read_json(sp)
        if state and state.get("status") == "running":
            if not heartbeat_is_stale(state, LOCK_STALE_SECONDS):
                return (True, "qsleep_state signal is 'running'")
            atomic_write_json(
                sp,
                state_envelope(
                    str(state.get("run_id") or "legacy"),
                    str(state.get("phase") or "cluster"),
                    "failed",
                    terminal_reason="stale_running_reconciled",
                    recovered_from=state,
                ),
            )

    # (2) Lock file staleness check
    lp = _lock_path(ledger_dir)
    if lp.exists():
        try:
            data = json.loads(lp.read_text(encoding="utf-8"))
            written_at = float(data.get("written_at", 0.0))
            age = time.time() - written_at
            if age < LOCK_STALE_SECONDS:
                return (True, f"lock alive ({age:.0f}s < {LOCK_STALE_SECONDS}s)")
            # Stale → clear so a new run can proceed
            lp.unlink(missing_ok=True)
        except (json.JSONDecodeError, OSError):
            # Corrupt or unreadable → clear and proceed
            lp.unlink(missing_ok=True)

    return (False, "")


if __name__ == "__main__":
    import sys
    ld = sys.argv[1] if len(sys.argv) > 1 else str(Path(__file__).parent.parent / "ledger")
    skip, reason = should_skip(ld)
    print(json.dumps({"skip": skip, "reason": reason}, ensure_ascii=False))
