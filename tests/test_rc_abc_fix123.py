"""Isolated RC-A/B/C fixes: qsleep.lock PID-check, embed block log, watcher dirs, distill stamp."""
from __future__ import annotations

import importlib.util
import inspect
import json
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]


def _load(rel: str, name: str):
    path = ROOT / rel
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_other_job_running_ignores_dead_qsleep_lock(tmp_path, monkeypatch) -> None:
    qc = _load("qsleep/bin/clm_qnight_common.py", "qc_rc_abc_dead_lock")
    lock = tmp_path / "qsleep.lock"
    lock.write_text(json.dumps({"pid": 1}), encoding="utf-8")
    monkeypatch.setattr(qc, "LEDGER", tmp_path)
    monkeypatch.setattr(qc, "_proc_alive", lambda pid: False)
    assert qc.other_job_running("embed", ledger=tmp_path, lock_dir=tmp_path) is None
    assert lock.exists()


def test_other_job_running_blocks_live_qsleep_lock(tmp_path, monkeypatch) -> None:
    qc = _load("qsleep/bin/clm_qnight_common.py", "qc_rc_abc_live_lock")
    lock = tmp_path / "qsleep.lock"
    lock.write_text(json.dumps({"pid": 12345}), encoding="utf-8")
    monkeypatch.setattr(qc, "_proc_alive", lambda pid: pid == 12345)
    assert qc.other_job_running("embed", ledger=tmp_path, lock_dir=tmp_path) == "qsleep"


def test_other_job_running_fail_closed_unreadable_qsleep_lock(tmp_path) -> None:
    qc = _load("qsleep/bin/clm_qnight_common.py", "qc_rc_abc_bad_lock")
    lock = tmp_path / "qsleep.lock"
    lock.write_text("{not-json", encoding="utf-8")
    assert qc.other_job_running("embed", ledger=tmp_path, lock_dir=tmp_path) == "qsleep"


def test_runner_puts_p5_before_qsleep() -> None:
    runner = _load("qsleep/bin/clm_qnight_runner.py", "runner_rc_abc_seq")
    source = inspect.getsource(runner.main)
    sequence_line = next(line for line in source.splitlines() if line.strip().startswith("seq ="))
    assert sequence_line.index('("p5_embed", None)') < sequence_line.index('("qsleep", None)')


def test_embed_main_writes_last_block_on_yield(monkeypatch, tmp_path) -> None:
    semantic = _load("bin/clm_semantic_embed.py", "embed_rc_abc_block")
    fake_qc = SimpleNamespace(LEDGER=str(tmp_path))
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setattr(semantic, "_acquire_embed_slot", lambda force=False: (None, "qsleep"))
    rc = semantic.main(["--index", "--apply", "--limit", "1"])
    assert rc == 0
    block = tmp_path / "embed_last_block.json"
    data = json.loads(block.read_text(encoding="utf-8"))
    assert data["blocked_by"] == "qsleep"
    assert data["yielded"] is True
    assert data["ok"] is True


def test_watcher_self_log_dirs_cover_locks_and_backups() -> None:
    watcher = _load("bin/clm_folder_watcher.py", "watcher_rc_abc_dirs")
    names = {p.name for p in watcher._SELF_LOG_DIRS}
    assert {"locks", "backups", "ledger", "logs"} <= names
    lock_dir = ROOT / "qsleep" / "locks"
    backup_dir = ROOT / "qsleep" / "backups"
    assert watcher._is_self_log(str(lock_dir))
    assert watcher._is_self_log(str(backup_dir))
    assert not watcher._is_self_log(str(ROOT / "src"))


def test_qsleep_core_markers_cover_backups() -> None:
    core = _load("qsleep/controller/qsleep_core.py", "qsleep_core_rc_abc")
    text = "D:\\0. TRIEN\\1. DATA\\DATA\\5. VIBE APP\\1. APP\\21. ToolQ\\qsleep\\backups\\x.jsonl"
    assert core.is_self_log_source_path(text) is True


def test_insert_point_does_not_stamp_ok_before_qwen(monkeypatch) -> None:
    distill = _load("bin/clm_librarian_distill.py", "distill_rc_abc_stamp")
    src = inspect.getsource(distill.insert_point)
    assert 'verify_status = "ok" if point.confidence >= 0.58 else "suspect"' not in src
    assert '"pending"' in src
    assert '"suspect"' in src
