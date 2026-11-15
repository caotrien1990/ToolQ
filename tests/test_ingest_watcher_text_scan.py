"""WHY: signatures accelerate settled text without hiding an unlanded change."""
from __future__ import annotations
import os
import sqlite3
import pytest
from test_folder_watcher_regressions import create_db, load_watcher, watch, live_rows


@pytest.fixture
def scan(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_TEXT_SOURCE_SIGNATURE", "1")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    w = load_watcher()
    monkeypatch.setattr(w, "run_maintenance_purges", lambda conn: {"errors": []})
    db = tmp_path / "test.db"
    conn = create_db(db)
    root = tmp_path / "docs"
    root.mkdir()
    paths = [root / f"{i:02}.txt" for i in range(20)]
    for path in paths:
        path.write_text(f"old:{path.name}", encoding="utf-8")
    try:
        yield w, conn, db, root, paths
    finally:
        conn.close()


def test_text_bootstrap_verifies_then_steady_scan_reads_only_slice(scan, monkeypatch):
    w, conn, db, root, paths = scan
    assert watch(w, conn, db, root)["inserted"] == 20
    original = w._read_file
    reads = []
    def counted(path, **kwargs):
        reads.append(path)
        return original(path, **kwargs)
    monkeypatch.setattr(w, "_read_file", counted)
    stats = watch(w, conn, db, root)
    assert stats["errors"] == []
    assert len(reads) == 2 and stats["text_skipped_unchanged"] == 18
    assert stats["inserted"] == 0


def test_same_metadata_edit_is_detected_within_one_rotation(scan):
    w, conn, db, root, paths = scan
    watch(w, conn, db, root)
    path = paths[-1]
    before = path.stat()
    path.write_text(f"new:{path.name}", encoding="utf-8")
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    # Restart the Python module on each cycle: rotation must survive the process.
    for _ in range(10):
        w = load_watcher()
        setattr(w, "run_maintenance_purges", lambda conn: {"errors": []})
        watch(w, conn, db, root)
        if live_rows(conn, path)[0]["user_prompt"].startswith("new:"):
            break
    assert live_rows(conn, path)[0]["user_prompt"] == f"new:{path.name}"


def test_orphan_signature_does_not_hide_missing_live_rows(scan):
    w, conn, db, root, paths = scan
    watch(w, conn, db, root)
    path = paths[-1]
    conn.execute("UPDATE raw_turns SET deleted_at='now' WHERE source_path=?", (str(path),))
    conn.commit()
    watch(w, conn, db, root)
    assert live_rows(conn, path)


def test_text_flag_off_does_not_disable_vision_signature(scan, monkeypatch):
    w, conn, db, root, paths = scan
    watch(w, conn, db, root)
    monkeypatch.setenv("CLM_TEXT_SOURCE_SIGNATURE", "0")
    assert w._source_signature_enabled()
    original = w._read_file
    reads = []
    def counted(path, **kwargs):
        reads.append(path)
        return original(path, **kwargs)
    monkeypatch.setattr(w, "_read_file", counted)
    watch(w, conn, db, root)
    assert len(reads) == len(paths)


def test_no_blind_signature_adoption_for_text(scan):
    w, conn, db, root, paths = scan
    w.ingest_file(conn, str(paths[-1]), "Z1", "docs", "docs", content="old")
    conn.commit()
    paths[-1].write_text("changed before bootstrap", encoding="utf-8")
    watch(w, conn, db, root)
    assert live_rows(conn, paths[-1])[0]["user_prompt"] == "changed before bootstrap"


def test_source_change_after_inventory_does_not_take_fast_path(scan, monkeypatch):
    w, conn, db, root, paths = scan
    watch(w, conn, db, root)
    original = w.walk_files
    def race(*args, **kwargs):
        inventory = list(original(*args, **kwargs))
        paths[-1].write_text("changed after walk, before stat-fast-path", encoding="utf-8")
        return iter(inventory)
    monkeypatch.setattr(w, "walk_files", race)
    stats = watch(w, conn, db, root)
    assert stats["guard_skipped_changed_during_read"] >= 1
    assert stats["text_skipped_unchanged"] <= 17


def test_rotation_freezes_snapshot_and_replays_incomplete_slice(tmp_path):
    from clm_lib.watcher_scan import TextRotation
    conn = sqlite3.connect(tmp_path / "state.db")
    try:
        inventory = {str(i): (1.0, 10) for i in range(20)}
        first = TextRotation(conn, "folder", "Z1", inventory)
        selected = first.selected
        assert len(selected) == 2
        first.finish({selected[0]})
        conn.commit()
        second = TextRotation(conn, "folder", "Z1", {"-1": (1.0, 10), **inventory})
        assert second.selected == selected[1:] and "-1" not in second.state["snapshot"]
        second.finish(set(selected))
        conn.commit()
        third = TextRotation(conn, "folder", "Z1", inventory)
        assert not set(third.selected) & set(selected)
    finally:
        conn.close()



def test_folder_slices_reach_last_folder_before_spending_surplus():
    from clm_lib.watcher_scan import run_folder_slices
    clock = [0.0]
    order = []
    def process(row, deadline, pending):
        order.append((row[0], pending))
        if pending is None:
            clock[0] = deadline
            return {"path": row[0], "inserted": 1, "errors": [],
                    "processing_complete": False, "slice_exhausted": True,
                    "_remaining_paths": [row[0] + "/rest"]}
        clock[0] += 1
        return {"path": row[0], "inserted": 1, "errors": [], "processing_complete": True}
    rows = [(str(i), None, "Z1") for i in range(4)]
    results = run_folder_slices(rows, process, lambda: 200 - clock[0], lambda: clock[0])
    assert [path for path, _ in order[:4]] == ["0", "1", "2", "3"]
    assert all(pending is None for _, pending in order[:4])
    assert all(row["inserted"] == 2 and row["processing_complete"] for row in results)
    assert all("_remaining_paths" not in row for row in results)


def test_budget_exhausted_before_folder_never_forces_a_file():
    from clm_lib.watcher_scan import run_folder_slices
    results = run_folder_slices([("p", None, "Z1")],
        lambda *args: pytest.fail("must not start"), lambda: 0, lambda: 0)
    assert results[0]["budget_exhausted"] and not results[0]["processing_complete"]


def test_interrupted_verify_file_quarantines_after_three_crashes(tmp_path):
    from clm_lib.watcher_scan import TextRotation
    conn = sqlite3.connect(tmp_path / "state.db")
    try:
        for _ in range(3):
            rotation = TextRotation(conn, "root", "Z1", {"file": (1.0, 10)})
            assert "file" not in rotation.quarantined
            rotation.begin_file("file", (1.0, 10))
            # Simulates termination before end_file; persistent marker is the evidence.
        rotation = TextRotation(conn, "root", "Z1", {"file": (1.0, 10)})
        assert rotation.quarantined == {"file"}
        changed = TextRotation(conn, "root", "Z1", {"file": (2.0, 11)})
        assert not changed.quarantined
    finally:
        conn.close()



def test_corrupt_rotation_degrades_to_full_reads_without_blocking_ingest(scan):
    w, conn, db, root, paths = scan
    watch(w, conn, db, root)
    conn.execute("UPDATE watcher_text_rotation SET state_json='invalid-json'")
    conn.commit()
    paths[-1].write_text("new visible content", encoding="utf-8")
    stats = watch(w, conn, db, root)
    assert live_rows(conn, paths[-1])[0]["user_prompt"] == "new visible content"
    assert stats["text_cache_fallback"]
    assert stats["text_skipped_unchanged"] == 0


def test_surplus_success_cannot_erase_first_slice_failure():
    from clm_lib.watcher_scan import run_folder_slices
    def process(row, deadline, pending):
        if pending is None:
            return {"inserted": 0, "file_errors": 1, "processing_complete": False,
                    "errors": ["file failed"], "_remaining_paths": ["later"]}
        return {"inserted": 1, "file_errors": 0, "processing_complete": True, "errors": []}
    result = run_folder_slices([("p", None, "Z1")], process, lambda: 100, lambda: 0)[0]
    assert result["file_errors"] == 1 and result["errors"] == ["file failed"]
    assert not result["processing_complete"]


def test_quarantined_file_keeps_cycle_incomplete_and_loud(scan):
    # WHY: crash quarantine is not successful processing; other files still progress.
    import json
    w, conn, db, root, paths = scan
    watch(w, conn, db, root)
    path = paths[-1]
    st = path.stat()
    state = json.loads(conn.execute("SELECT state_json FROM watcher_text_rotation").fetchone()[0])
    state["quarantine"] = {str(path): [st.st_mtime, st.st_size]}
    conn.execute("UPDATE watcher_text_rotation SET state_json=?", (json.dumps(state),))
    conn.commit()
    stats = watch(w, conn, db, root)
    assert str(path) in stats["text_quarantined"]
    assert not stats["processing_complete"] and stats["file_errors"] == 1
