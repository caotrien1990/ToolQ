"""FW-REPARSE (F-1 HIGH + F-2 MEDIUM): reparse entries are policy exclusions.

WHY these tests exist (claim TOOLQ_FW_REPARSE_CLAIM_20261204.md):
- F-1: a symlink/junction dir inside a watched root was reported as a walk
  ERROR (scan_errors) instead of a FILTERED policy-skip. One reparse entry
  made inventory_complete=False permanently, so every FW run over a root
  containing symlinks (e.g. the skills root) was PARTIAL with file_errors=0.
- F-2: submit_folder must QUEUE real files and RECORD the reparse entry as
  filtered, never raise IngestPathError for it.
- Regression guard: removing reparse from scan_errors un-gates removal-detect
  and apply_ttl (both `if not scan_errors`). Rows under a junction path resolve
  to the target; when the target is absent they must NOT be soft-deleted or
  TTL-purged -- the entry is policy-excluded, not removed. Descendant
  protection in BOTH channels is pinned here, with positive controls that a
  genuinely removed / expired-absent file is still cleaned up.
- Boundary invariant (P3): never follow / never read through a junction;
  genuine I/O errors still reach the error channel.

Junctions are created with `mklink /J` (no privilege needed; symlink creation
requires SeCreateSymbolicLinkPrivilege which the Medium-IL test shell lacks --
WinError 1314). tests/test_ingest_path_boundary.py uses the same pattern.
"""
from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest

from clm_lib import config, input_pipeline
from test_folder_watcher_regressions import create_db, load_watcher, watch


def _mkjunction(link: Path, target: Path) -> None:
    result = subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def _seed_file_row(conn, source_path, prompt, created="2020-01-01T00:00:00+00:00"):
    ch = hashlib.sha256(prompt.encode()).hexdigest()
    cur = conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,"
        "source_line_end,turn_index,user_prompt,assistant_response,content_hash,status,"
        "created_at,zone,source_type) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("t", "s", "p", str(source_path), 1, 1, 0, prompt, "", ch, "active", created, "Z1", "file"))
    rid = cur.lastrowid
    conn.execute("INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)",
                 (rid, "Z1", "docs", "2026-01-01T00:00:00+00:00"))
    conn.commit()
    return rid


@pytest.fixture
def reparse_env(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    monkeypatch.setenv("CLM_SKIP_SELF_BIN_SIDECARS", "1")
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(config, "HOME", home)
    from clm_lib import ingest_paths as policy
    monkeypatch.setattr(policy, "HOME", home)
    w = load_watcher()
    monkeypatch.setattr(w, "_ACTIVE_LEASE", None)
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(w, "_append_watcher_log", lambda *a, **k: None)
    monkeypatch.setattr(w.time, "sleep", lambda *_: None)
    monkeypatch.setattr(w, "_HERE", home)
    root = home / "root"
    root.mkdir()
    db = home / "main.db"
    conn = create_db(db)
    try:
        yield w, conn, db, root, home
    finally:
        conn.close()


# --- F-1: reparse is FILTERED, not a walk error -----------------------------

def test_f1_walk_files_reparse_is_filtered_not_error(reparse_env):
    w, conn, db, root, home = reparse_env
    target = root / "target"; target.mkdir()
    (target / "t.txt").write_text("target knowledge", encoding="utf-8")
    (root / "real.txt").write_text("genuine knowledge alpha", encoding="utf-8")
    link = root / "linkdir"
    _mkjunction(link, target)
    errors: list = []
    filtered: set = set()
    got = [str(f[0]) for f in w.walk_files(root, recursive=True, scan_errors=errors, filtered_out=filtered)]
    assert any(p.endswith("real.txt") for p in got)
    assert not any("linkdir" in p for p in got), "walk descended a junction"
    assert errors == [], "reparse reported as walk error: %s" % errors
    assert str(link) in filtered, "reparse dir not recorded in filtered channel"


def test_f1_watch_folder_reparse_only_root_complete(reparse_env):
    w, conn, db, root, home = reparse_env
    target = root / "target"; target.mkdir()
    (target / "t.txt").write_text("target knowledge", encoding="utf-8")
    (root / "real.txt").write_text("genuine knowledge alpha", encoding="utf-8")
    _mkjunction(root / "linkdir", target)
    stats = watch(w, conn, db, root)
    assert stats["inventory_complete"] is True, stats
    assert not any("reparse" in e for e in stats["errors"]), stats["errors"]
    assert stats["filtered_seen"] >= 1


def test_f1_cursor_filtered_reparse_does_not_invalidate(reparse_env):
    w, conn, db, root, home = reparse_env
    from clm_lib import watcher_inventory
    target = root / "target"; target.mkdir()
    (target / "t.txt").write_text("x", encoding="utf-8")
    _mkjunction(root / "linkdir", target)
    policy = ("Z1", "docs", True, w.VISION_INGEST_ENABLED, w.MAX_FILE_MB, w.MAX_PDF_MB,
              w.MAX_IMAGE_MB, w._dead_run_dirs_enabled(), w._skip_qsleep_runtime_enabled(),
              w._skip_self_logs_enabled(), sorted(w.TEXT_EXT_ALLOWLIST), sorted(w.SKIP_DIRS),
              sorted(w.DEAD_RUN_DIRS))
    cur = watcher_inventory.Inventory(conn, str(root), policy, lambda: False)
    errs: list = []
    filt: set = set()
    for fp, mtime, size in w.walk_files(root, recursive=True, scan_errors=errs, filtered_out=filt, cursor=cur):
        cur.observe(fp, mtime, size)
    cur.state["errors"] = errs
    cur.state["filtered"] = sorted(filt)
    cur.save()
    assert errs == []
    assert str(root / "linkdir") in filt
    cur2 = watcher_inventory.Inventory(conn, str(root), policy, lambda: False)
    assert cur2.invalidated is False, "reparse in filtered must not invalidate the cursor"
    assert cur2.resumed is True


# --- F-2: submit_folder records filtered, queues real files -----------------

def test_f2_submit_folder_records_filtered_and_queues(reparse_env):
    w, conn, db, root, home = reparse_env
    target = root / "target"; target.mkdir()
    (target / "t.txt").write_text("target knowledge", encoding="utf-8")
    (root / "real.txt").write_text("genuine knowledge alpha", encoding="utf-8")
    link = root / "linkdir"
    _mkjunction(link, target)
    with sqlite3.connect(":memory:") as c2:
        input_pipeline.apply_schema(c2)
        result = input_pipeline.submit_folder(c2, {"source_type": "folder", "path": str(root), "zone": "Z1"})
    assert result["ok"] is True
    assert sum(j["state"] == "queued" for j in result["jobs"]) >= 1
    assert "filtered" in result, "submit_folder did not record the reparse entry"
    assert str(link) in result["filtered"]


# --- P3: handle-verified boundary preserved ---------------------------------

def test_p3_junction_read_and_walk_root_still_rejected(reparse_env):
    w, conn, db, root, home = reparse_env
    from clm_lib import ingest_paths as policy
    outside = home.parent / "outside"; outside.mkdir()
    (outside / "secret.txt").write_bytes(b"OUTSIDE-SECRET")
    link = root / "linkdir"
    _mkjunction(link, outside)
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        policy.read_contained(link / "secret.txt", 100)
    with pytest.raises(ValueError, match="INGEST_PATH_REJECTED"):
        list(policy.walk_contained(link))


def test_p3_walk_never_descends_junction(reparse_env):
    w, conn, db, root, home = reparse_env
    from clm_lib import ingest_paths as policy
    target = root / "target"; target.mkdir()
    (target / "deep.txt").write_text("deep", encoding="utf-8")
    _mkjunction(root / "linkdir", target)
    rows = list(policy.walk_contained(root, onfiltered=lambda p: None))
    names = {n for _, _, fs in rows for n in fs}
    assert "deep.txt" in names
    assert not any("linkdir" in d for d, _, _ in rows)


def test_genuine_io_error_still_error_channel(reparse_env, monkeypatch):
    w, conn, db, root, home = reparse_env
    from clm_lib import ingest_paths as policy
    (root / "real.txt").write_text("x", encoding="utf-8")
    def boom(handle):
        raise OSError("simulated genuine IO failure")
    monkeypatch.setattr(policy, "_directory_entries", boom)
    errors: list = []
    filtered: set = set()
    got = list(w.walk_files(root, recursive=True, scan_errors=errors, filtered_out=filtered))
    assert got == []
    assert any("simulated genuine IO failure" in e for e in errors)
    assert filtered == set()
    with pytest.raises(OSError, match="simulated genuine IO failure"):
        list(policy.walk_contained(root))


# --- descendant protection (the regression the reclassification un-gates) ---

def test_reparse_descendant_row_not_soft_deleted_when_target_absent(reparse_env):
    w, conn, db, root, home = reparse_env
    target = root / "target"; target.mkdir()
    (target / "t.txt").write_text("target knowledge", encoding="utf-8")
    (root / "real.txt").write_text("genuine knowledge alpha", encoding="utf-8")
    link = root / "linkdir"
    _mkjunction(link, target)
    rid = _seed_file_row(conn, link / "t.txt", "target knowledge")
    shutil.rmtree(target)
    stats = watch(w, conn, db, root)
    assert stats["inventory_complete"] is True, stats
    assert stats["deleted"] == 0, "junction descendant row soft-deleted after reparse reclassification"
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (rid,)).fetchone()[0] is None


def test_reparse_descendant_row_not_ttl_purged_when_target_absent(reparse_env):
    w, conn, db, root, home = reparse_env
    target = root / "target"; target.mkdir()
    (target / "t.txt").write_text("target knowledge", encoding="utf-8")
    (root / "real.txt").write_text("genuine knowledge alpha", encoding="utf-8")
    link = root / "linkdir"
    _mkjunction(link, target)
    rid = _seed_file_row(conn, link / "t.txt", "target knowledge")
    shutil.rmtree(target)
    row = (str(root), str(db), "Z1", "docs", 1, 1, "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00+00:00")
    stats = w.watch_folder(conn, row, False, main_db_path=db)
    assert stats["inventory_complete"] is True, stats
    assert stats["ttl_purged"] == 0, "junction descendant row TTL-purged after reparse reclassification"
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (rid,)).fetchone()[0] is None


def test_genuine_removed_file_still_deleted_with_reparse_present(reparse_env):
    w, conn, db, root, home = reparse_env
    target = root / "target"; target.mkdir()
    (target / "t.txt").write_text("target knowledge", encoding="utf-8")
    (root / "real.txt").write_text("genuine knowledge alpha", encoding="utf-8")
    gone = root / "gone.txt"
    gone.write_text("gone knowledge", encoding="utf-8")
    _mkjunction(root / "linkdir", target)
    rid_gone = _seed_file_row(conn, gone, "gone knowledge")
    rid_real = _seed_file_row(conn, root / "real.txt", "genuine knowledge alpha")
    gone.unlink()
    stats = watch(w, conn, db, root)
    assert stats["inventory_complete"] is True
    assert stats["deleted"] == 1, "genuine removal must still be detected"
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (rid_gone,)).fetchone()[0] is not None
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (rid_real,)).fetchone()[0] is None


def test_apply_ttl_positive_control_genuine_absent_expired(reparse_env):
    w, conn, db, root, home = reparse_env
    gone = root / "gone.txt"
    rid = _seed_file_row(conn, gone, "gone knowledge")
    n = w.apply_ttl(conn, "Z1", str(root), 1, set(), subzone="docs")
    assert n == 1
    assert conn.execute("SELECT deleted_at FROM raw_turns WHERE id=?", (rid,)).fetchone()[0] is not None