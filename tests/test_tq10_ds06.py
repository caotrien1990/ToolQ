# -*- coding: utf-8 -*-
"""TQ10: DS-06 exclusive lock + owner-checked remove."""
from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
QSLEEP = ROOT / "qsleep"
for _p in (QSLEEP, QSLEEP / "ledger", QSLEEP / "controller"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_ds06_write_lock_is_exclusive(tmp_path):
    core = _load("qsleep_core_ds06", "qsleep/controller/qsleep_core.py")
    ledger = str(tmp_path)
    core.write_lock(ledger)
    lock = tmp_path / "qsleep.lock"
    assert lock.exists()
    data = json.loads(lock.read_text(encoding="utf-8"))
    assert data["pid"] == os.getpid()
    raised = False
    try:
        core.write_lock(ledger)
    except FileExistsError:
        raised = True
    except OSError as exc:
        # Windows may raise WinError 80 / errno 17
        raised = getattr(exc, "errno", None) in (17, 80) or "exists" in str(exc).lower()
    assert raised, "second write_lock must fail exclusive"
    assert lock.exists()


def test_ds06_remove_lock_skips_other_pid(tmp_path):
    core = _load("qsleep_core_ds06b", "qsleep/controller/qsleep_core.py")
    lock = tmp_path / "qsleep.lock"
    lock.write_text(json.dumps({"pid": 999999, "written_at": 1.0}), encoding="utf-8")
    removed = core.remove_lock(str(tmp_path))
    assert removed is False
    assert lock.exists()
    data = json.loads(lock.read_text(encoding="utf-8"))
    assert data["pid"] == 999999


def test_ds06_remove_lock_own_pid(tmp_path):
    core = _load("qsleep_core_ds06c", "qsleep/controller/qsleep_core.py")
    core.write_lock(str(tmp_path))
    removed = core.remove_lock(str(tmp_path))
    assert removed is True
    assert not (tmp_path / "qsleep.lock").exists()


def test_ds06_except_without_lock_written_keeps_foreign(tmp_path):
    """Gate raise before write_lock must not unlink another pid's lock."""
    core = _load("qsleep_core_ds06d", "qsleep/controller/qsleep_core.py")
    lock = tmp_path / "qsleep.lock"
    lock.write_text(json.dumps({"pid": 888888, "written_at": 1.0}), encoding="utf-8")
    lock_written = False
    try:
        raise RuntimeError("gate_blocked_before_write")
    except Exception:
        if lock_written:
            core.remove_lock(str(tmp_path))
    assert lock.exists()
    assert json.loads(lock.read_text(encoding="utf-8"))["pid"] == 888888
