"""Watcher must finish despite diagnostics and isolate one poisoned source."""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from test_folder_watcher_regressions import create_db, live_rows, load_watcher, watch

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("stderr,exitcode,expected", [("", 0, 0), ("warning", 0, 1), ("", 7, 7)])
def test_runner_observes_child_completion_and_exit(tmp_path, stderr, exitcode, expected):
    # WHY: Windows PowerShell 5.1 turns redirected stderr into ErrorRecord;
    # Stop used to abort before the child's completion/exit was observed.
    powershell = shutil.which("powershell")
    if powershell is None:
        pytest.skip("Windows PowerShell required")
    assert powershell is not None
    runner = (ROOT / "bin/clm_folder_watcher_runner.ps1").read_text(encoding="utf-8-sig")
    runner = "\n".join(
        ('$PY = ' + "'" + sys.executable.replace("'", "''") + "'")
        if line.startswith("$PY =") else line for line in runner.splitlines()
    )
    script = tmp_path / "runner.ps1"
    script.write_text(runner, encoding="utf-8-sig")
    (tmp_path / "clm_folder_watcher.py").write_text(
        "import sys, time\n"
        + ("print('warning', file=sys.stderr, flush=True)\n" if stderr else "")
        + "time.sleep(0.1)\nprint('CHILD_FINISHED', flush=True)\n"
        + f"sys.exit({exitcode})\n", encoding="utf-8"
    )
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
        env.pop(key, None)
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    result = subprocess.run([powershell, "-NoProfile", "-NonInteractive", "-File", str(script)],
                            capture_output=True, text=True, env=env, timeout=30)
    log = (tmp_path / "clm_folder_watcher.log").read_text(encoding="utf-8-sig")
    assert "CHILD_FINISHED" in log
    assert result.returncode == expected, (result.stdout, result.stderr, log)
    assert ("done OK" in log) == (expected == 0)
    if expected:
        assert "ERROR" in log


@pytest.mark.parametrize("reason", ["operational_source", "operational_event_stream", "operational_heartbeat"])
def test_known_skip_is_structured_stdout(reason, capsys):
    # WHY: policy skips are normal results, never a native-process stderr failure.
    watcher = load_watcher()
    watcher._report_policy_skip(reason, "sample.txt")
    captured = capsys.readouterr()
    assert captured.err == ""
    payload = json.loads(captured.out)
    assert payload["reason"] == reason and payload["path"] == "sample.txt"
    assert watcher._POLICY_SKIPS == {reason: 1}


def test_unknown_skip_reason_fails_loud():
    watcher = load_watcher()
    with pytest.raises(ValueError, match="unknown watcher skip reason"):
        watcher._report_policy_skip("new_unregistered_policy", "sample.txt")


def test_pdf_warnings_are_durable_without_stderr(tmp_path, capsys, monkeypatch):
    # WHY: all pypdf warning classes use its logger; matching one message is brittle.
    watcher = load_watcher()
    monkeypatch.setattr(watcher, "_WATCHER_LOG", tmp_path / "watcher.log")
    logger = logging.getLogger("pypdf")
    saved = (logger.handlers[:], logger.propagate, logger.level)
    try:
        watcher._configure_pdf_logging()
        for message in ("incorrect startxref", "Xref table not zero-indexed", "future PDF warning"):
            logger.warning(message)
        assert capsys.readouterr().err == ""
        assert "future PDF warning" in (tmp_path / "watcher.log").read_text(encoding="utf-8")
    finally:
        for handler in logger.handlers:
            if handler not in saved[0]:
                handler.close()
        logger.handlers, logger.propagate, logger.level = saved


@pytest.fixture
def isolated_watcher(tmp_path, monkeypatch):
    watcher = load_watcher()
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setattr(watcher, "_WATCHER_LOG", tmp_path / "watcher.log", raising=False)
    db_path = tmp_path / "test.db"
    conn = create_db(db_path)
    folder = tmp_path / "docs"
    folder.mkdir()
    conn.execute("INSERT INTO watched_folders VALUES(?,?,'Z1','docs',1,NULL,'old',NULL)",
                 (str(folder), str(db_path)))
    conn.commit()
    monkeypatch.setattr(watcher, "run_maintenance_purges", lambda _conn: {"errors": []})
    try:
        yield watcher, conn, db_path, folder
    finally:
        conn.close()


def test_one_failed_file_rolls_back_only_itself_and_continues(isolated_watcher, monkeypatch):
    # WHY: ingestion can insert some chunks before failing. Never commit those
    # partial chunks, discard earlier files, or starve every later source.
    watcher, conn, db_path, folder = isolated_watcher
    paths = [folder / name for name in ("a.txt", "b.txt", "c.txt")]
    for path in paths:
        path.write_text(path.name, encoding="utf-8")
    monkeypatch.setattr(watcher, "walk_files", lambda *a, **kw: iter(
        (str(path), path.stat().st_mtime, path.stat().st_size) for path in paths))
    original = watcher.ingest_file
    def failing(db, path, *args, **kwargs):
        result = original(db, path, *args, **kwargs)
        if path == str(paths[1]):
            raise ValueError("poison file")
        return result
    monkeypatch.setattr(watcher, "ingest_file", failing)
    stats = watch(watcher, conn, db_path, folder)
    assert live_rows(conn, paths[0]) and live_rows(conn, paths[2])
    assert not live_rows(conn, paths[1])
    assert stats["inserted"] == 2
    assert stats["file_errors"] == 1
    assert any("poison file" in err for err in stats["errors"])
    assert "ValueError" in watcher._WATCHER_LOG.read_text(encoding="utf-8")
    assert conn.execute("SELECT last_scanned_at FROM watched_folders").fetchone()[0]


def test_systemic_file_failures_stop_folder(isolated_watcher, monkeypatch):
    watcher, conn, db_path, folder = isolated_watcher
    paths = [folder / f"{i}.txt" for i in range(8)]
    for path in paths:
        path.write_text("text", encoding="utf-8")
    monkeypatch.setattr(watcher, "walk_files", lambda *a, **kw: iter(
        (str(path), path.stat().st_mtime, path.stat().st_size) for path in paths))
    called = []
    def failing(*args, **kwargs):
        called.append(args[0])
        raise OSError("source unavailable")
    monkeypatch.setattr(watcher, "_read_file", failing)
    stats = watch(watcher, conn, db_path, folder)
    assert len(called) == 3
    assert stats["file_errors"] == 3 and stats["processing_complete"] is False
    assert any("consecutive" in err for err in stats["errors"])


@pytest.mark.parametrize("failures", [1, 2])
def test_commit_retries_once_and_never_replays_file(failures):
    # WHY: retry COMMIT, not ingest; a permanent error must stop the folder.
    watcher = load_watcher()
    class FailingCommit:
        calls = 0
        def commit(self):
            self.calls += 1
            if self.calls <= failures:
                raise OSError("disk busy")
    conn = FailingCommit()
    if failures == 2:
        with pytest.raises(watcher._WatcherCommitError, match="after one retry"):
            watcher._commit_file_batch(conn)
    else:
        watcher._commit_file_batch(conn)
    assert conn.calls == 2


def test_shutdown_signal_is_not_a_file_failure(isolated_watcher, monkeypatch):
    watcher, conn, db_path, folder = isolated_watcher
    (folder / "one.txt").write_text("text", encoding="utf-8")
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt()
    monkeypatch.setattr(watcher, "_read_file", interrupt)
    with pytest.raises(KeyboardInterrupt):
        watch(watcher, conn, db_path, folder)

@pytest.mark.parametrize("override", [False, True])
def test_runner_has_explicit_bounded_policy_and_respects_override(tmp_path, override):
    # WHY: task policy must be deliberate; inherited operator settings still win.
    powershell = shutil.which("powershell")
    if powershell is None:
        pytest.skip("Windows PowerShell required")
    assert powershell is not None
    runner = (ROOT / "bin/clm_folder_watcher_runner.ps1").read_text(encoding="utf-8-sig")
    runner = "\n".join(("$PY = '" + sys.executable.replace("'", "''") + "'")
                       if line.startswith("$PY =") else line for line in runner.splitlines())
    script = tmp_path / "runner.ps1"
    script.write_text(runner, encoding="utf-8-sig")
    (tmp_path / "clm_folder_watcher.py").write_text(
        "import os, json\nprint(json.dumps({k:os.environ.get(k) for k in "
        "('CLM_WATCHER_RUN_MAX_SEC','CLM_WATCHER_YIELD_MAX_SEC')}))\n", encoding="utf-8")
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__",
                "CLM_WATCHER_RUN_MAX_SEC", "CLM_WATCHER_YIELD_MAX_SEC"):
        env.pop(key, None)
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    if override:
        env.update(CLM_WATCHER_RUN_MAX_SEC="222", CLM_WATCHER_YIELD_MAX_SEC="333")
    result = subprocess.run([powershell, "-NoProfile", "-NonInteractive", "-File", str(script)],
                            capture_output=True, text=True, env=env, timeout=30)
    assert result.returncode == 0, result.stderr
    log = (tmp_path / "clm_folder_watcher.log").read_text(encoding="utf-8-sig")
    expected = {"CLM_WATCHER_RUN_MAX_SEC": "222" if override else "540",
                "CLM_WATCHER_YIELD_MAX_SEC": "333" if override else "1800"}
    assert json.dumps(expected) in log


@pytest.mark.parametrize("payload,label", [
    ({"details": [{"inventory_complete": False, "processing_complete": True}]}, "PARTIAL"),
    ({"details": [{"inventory_complete": True, "processing_complete": False}]}, "PARTIAL"),
    ({"yielded": True}, "DEFERRED"),
    ({"details": [{"inventory_complete": True, "processing_complete": True}]}, "done OK"),
])
def test_runner_reports_inventory_and_processing_completion(tmp_path, payload, label):
    powershell = shutil.which("powershell")
    if powershell is None:
        pytest.skip('Windows PowerShell required')
    assert powershell is not None
    runner = (ROOT / "bin/clm_folder_watcher_runner.ps1").read_text(encoding="utf-8-sig")
    runner = "\n".join(
        ('$PY = ' + "'" + sys.executable.replace("'", "''") + "'")
        if line.startswith("$PY =") else line for line in runner.splitlines()
    )
    script = tmp_path / "runner.ps1"
    script.write_text(runner, encoding="utf-8-sig")
    (tmp_path / "clm_folder_watcher.py").write_text("print(" + repr(json.dumps(payload)) + ")", encoding="utf-8")
    env = os.environ.copy()
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    result = subprocess.run([powershell, "-NoProfile", "-NonInteractive", "-File", str(script)],
                            capture_output=True, text=True, env=env, timeout=30)
    log = (tmp_path / "clm_folder_watcher.log").read_text(encoding="utf-8-sig")
    assert result.returncode == 0
    assert label in log
    assert ("done OK" in log) is (label == "done OK")
