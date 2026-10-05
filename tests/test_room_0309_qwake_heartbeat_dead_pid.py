"""ST08 qwake run_dir_liveness heartbeat-first dead-PID.

Invariant: cluster_meta.json with fresh updated_at + qremer_running
+ dead pid must NOT classify the run dir as live.

Handover #4 leftover after ST06/ST07: qwake returns live from
heartbeat before any PID check. PID-less fresh heartbeat is a
different property (keep fail-closed live this round).
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CTRL = ROOT / "qsleep" / "controller"


def _load_qwake():
    if str(CTRL) not in sys.path:
        sys.path.insert(0, str(CTRL))
    path = CTRL / "qwake.py"
    spec = importlib.util.spec_from_file_location("test_st08_qwake", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_run_dir_liveness_fresh_heartbeat_dead_pid_is_not_live(tmp_path, monkeypatch):
    qw = _load_qwake()
    run = tmp_path / "qs-20260908-deadhb"
    run.mkdir()
    now = 1_778_850_000.0
    (run / "cluster_meta.json").write_text(
        json.dumps({
            "status": "qremer_running",
            "pid": 39364,
            "updated_at": now - 30.0,
            "cluster_id": "qs-20260908-deadhb",
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(qw, "_pid_alive", lambda pid: False)
    got = qw.run_dir_liveness(run, now=now, heartbeat_fresh=3600.0)
    assert got != "live", got
    assert got == "dead", got
