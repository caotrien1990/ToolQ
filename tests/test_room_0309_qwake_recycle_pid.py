"""ST09 qwake run_dir_liveness recycled-PID image fence.

Invariant: cluster_meta.json with fresh updated_at + qdre1_running
+ live pid whose image is chrome.exe must NOT classify as live.

ST08 fences dead PID after fresh heartbeat. Recycled Chrome/Adobe
(handover #4 pid 43120) still looks live because _pid_alive is
existence-only. Empty image stays fail-closed live this round.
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
    spec = importlib.util.spec_from_file_location("test_st09_qwake_recycle", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_run_dir_liveness_chrome_pid_is_not_live(tmp_path, monkeypatch):
    qw = _load_qwake()
    run = tmp_path / "qs-20260908-chrome"
    run.mkdir()
    now = 1_778_850_000.0
    (run / "cluster_meta.json").write_text(
        json.dumps({
            "status": "qdre1_running",
            "pid": 43120,
            "updated_at": now - 30.0,
            "cluster_id": "qs-20260908-chrome",
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(qw, "_pid_alive", lambda pid: True)
    monkeypatch.setattr(qw, "_image_name", lambda pid: "chrome.exe")
    got = qw.run_dir_liveness(run, now=now, heartbeat_fresh=3600.0)
    assert got != "live", got
    assert got == "dead", got
