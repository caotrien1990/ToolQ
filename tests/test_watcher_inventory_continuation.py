"""Bound the cut at three entries per slice. Stable trees must reach all tails."""
from pathlib import Path

import pytest

from test_folder_watcher_regressions import create_db, load_watcher


def test_inventory_and_processing_resume_across_fresh_instances(tmp_path, monkeypatch):
    from clm_lib import watcher_inventory
    db = tmp_path / "watch.db"
    conn = create_db(db)
    root = tmp_path / "docs"
    root.mkdir()
    paths = []
    for dirname in ("alpha", "beta", "gamma"):
        sub = root / dirname
        sub.mkdir()
        for i in range(7):
            path = sub / f"{i}.txt"
            path.write_text(f"fact {dirname} {i}", encoding="utf-8")
            paths.append(str(path))
    row = (str(root), str(db), "Z1", None, True, 24, "", None)
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    monkeypatch.setattr(watcher_inventory.Inventory, "stop",
                        lambda self: setattr(self, "paused", self.steps >= 3) or self.paused)
    observed = []
    try:
        # One cycle per inventory entry/directory and one per landed file is a
        # conservative ceiling even at the minimum positive progress per cycle.
        max_cycles = 2 * len(paths) + len({Path(p).parent for p in paths}) + 1
        for _ in range(max_cycles):
            watcher = load_watcher()
            monkeypatch.setattr(watcher, "run_maintenance_purges", lambda _: {"errors": []})
            # Once the walk has completed, a cut at the second processing file
            # must also advance on the next process.
            checks = iter([False, False, True])
            monkeypatch.setattr(watcher, "_budget_exhausted", lambda: next(checks, True))
            result = watcher.watch_folder(conn, row, False, main_db_path=db)
            assert not result.get("folder_failed"), result
            observed.append(result)
            if not result["inventory_complete"]:
                assert result["deleted"] == result["ttl_purged"] == 0
            if result["processing_complete"]:
                break
        else:
            pytest.fail(f"stable inventory did not complete: {observed[-1]}")
        pending_counts = [len(r["_remaining_paths"]) for r in observed if r.get("_remaining_paths")]
        assert pending_counts and all(b < a for a, b in zip(pending_counts, pending_counts[1:]))
        counts = [r["inventory_seen"] for r in observed if not r["inventory_complete"]]
        assert len(counts) > 2 and counts == sorted(counts) and counts[-1] > counts[0]
        assert observed[1]["inventory_resumed"]
        assert {r[0] for r in conn.execute("SELECT DISTINCT source_path FROM raw_turns WHERE deleted_at IS NULL")} == set(paths)
        assert "inventory budget exhausted" in (db.parent/"bin/clm_folder_watcher.log").read_text(encoding="utf8")
    finally:
        conn.close()


def test_verified_digest_invalidated_by_external_payload_edit(tmp_path):
    from clm_lib.watcher_scan import record_verified_text, verified_digests
    import hashlib
    import sqlite3
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
      CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,source_path,zone,source_type,user_prompt,turn_index,deleted_at);
      CREATE TABLE source_signature(source_path,zone,size,mtime_epoch,text_digest,recorded_at,PRIMARY KEY(source_path,zone));
      INSERT INTO raw_turns VALUES(1,'doc','Z','file','before',0,NULL);
    """)
    digest = hashlib.sha256(b"before").hexdigest()
    try:
        assert not verified_digests(conn, "Z")
        assert record_verified_text(conn, "doc", "Z", 6, 1, digest)
        assert verified_digests(conn, "Z")["doc"] == digest
        conn.execute("UPDATE raw_turns SET user_prompt='edited' WHERE id=1")
        assert not verified_digests(conn, "Z")
    finally:
        conn.close()


def test_cursor_restarts_on_directory_generation_or_policy_change(tmp_path):
    import sqlite3
    from clm_lib.watcher_inventory import Inventory, directory_stamp
    conn = sqlite3.connect(":memory:")
    try:
        def open_cursor(policy):
            return Inventory(conn, tmp_path, ("Z", "docs", policy), lambda: False)
        cursor = open_cursor("all")
        cursor.state["stamps"][str(tmp_path)] = directory_stamp(tmp_path)
        cursor.state["after"] = "middle"
        cursor.save()
        assert open_cursor("all").state["after"] == "middle"
        assert open_cursor("pruned").invalidated
        marker = tmp_path / "new_directory"
        marker.mkdir()
        # Move the directory clock explicitly to avoid filesystem tick granularity.
        import os
        stat = tmp_path.stat()
        os.utime(tmp_path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 2_000_000_000))
        reopened = open_cursor("all")
        assert reopened.resumed and not reopened.invalidated and reopened.state["dirs"] == [str(tmp_path)]
        assert reopened.state["after"] is None and not reopened.state["files"]
    finally:
        conn.close()


def test_slow_preamble_gets_its_own_clock_without_starving_folder(tmp_path, monkeypatch, capsys):
    import json
    import sys
    from types import SimpleNamespace
    from clm_lib import runlock, interactive_hold
    watcher = load_watcher()
    db = tmp_path/"budget.db"
    conn = create_db(db)
    root = tmp_path/"docs"
    root.mkdir()
    conn.execute("INSERT INTO watched_folders VALUES(?,?,?,?,?,?,?,?)",
                 (str(root), str(db), "Z1", None, 1, None, "", None))
    conn.commit()
    conn.close()
    ticks = [100.]
    monkeypatch.setattr(watcher, "time",
                        SimpleNamespace(monotonic=lambda: ticks[0],
                                        time=lambda: 1700000000.0, sleep=lambda *_: None))
    # FW v15 §3.6: the progress sidecar is written under _HERE; keep it in
    # tmp_path so a unit test never leaves runtime state in the repo's bin/.
    monkeypatch.setattr(watcher, "_HERE", tmp_path)
    monkeypatch.setattr(watcher, "RUN_MAX_SEC", 30.)
    monkeypatch.setattr(watcher, "_RUN_T0", -999.)
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path/"locks"))
    monkeypatch.setattr(runlock, "foreign_writer_running", lambda *a, **k: None)
    monkeypatch.setattr(interactive_hold, "active", lambda: False)
    monkeypatch.setattr(watcher, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(watcher, "_refresh_tool_surface_doc", lambda: ticks.__setitem__(0, 1100.))
    monkeypatch.setattr(watcher, "_scan_auto_zones", lambda *a, **k: {"details": []})
    calls = []
    def scan(*args, **kwargs):
        calls.append(watcher._budget_exhausted())
        return dict(inserted=0, deleted=0, ttl_purged=0, errors=[], processing_complete=True)
    monkeypatch.setattr(watcher, "watch_folder", scan)
    monkeypatch.setattr(sys, "argv", ["watch", "--db", str(db)])
    assert watcher.main() == 0
    assert calls == [False]
    output = capsys.readouterr().out
    assert '"preamble_sec": 1000.0' in output and '"scan_sec": 0.0' in output
    summary = json.loads(output[output.index('{\n'):])
    assert not summary["ok"] and summary["status"] == "partial" and summary["run_overrun_sec"] == 970.


def test_fast_path_reads_no_bulk_chunk_payload(tmp_path, monkeypatch):
    from test_folder_watcher_regressions import watch
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_TEXT_SOURCE_SIGNATURE", "1")
    w = load_watcher()
    db = tmp_path/"source.db"
    conn = create_db(db)
    root = tmp_path/"docs"
    root.mkdir()
    for i in range(20):
        (root/f"{i:02}.txt").write_text(f"valuable material {i}")
    monkeypatch.setattr(w, "run_maintenance_purges", lambda _: {"errors": []})
    try:
        watch(w, conn, db, root)
        statements = []
        import clm_lib.writer_admission as admission
        original = admission.connect_writer
        def traced(*args, **kwargs):
            connection = original(*args, **kwargs)
            connection.set_trace_callback(statements.append)
            return connection
        monkeypatch.setattr(admission, "connect_writer", traced)
        result = watch(w, conn, db, root)
        assert result["text_skipped_unchanged"] == 18
        payload_reads = [s for s in statements if s.startswith("SELECT") and
                         ("user_prompt FROM raw_turns" in s or "r.user_prompt FROM raw_turns" in s)]
        assert payload_reads and all("source_path=" in s for s in payload_reads)
        assert len(payload_reads) == 4, "only the two verification files need digest and landing proof"
    finally:
        conn.close()


@pytest.mark.parametrize("run_budget", [0.0, 600.0])
@pytest.mark.parametrize("cut_after", [1, 3])
def test_resume_paths_keeps_verified_signatures_and_skips_unchanged_tail(tmp_path, monkeypatch, run_budget, cut_after):
    """WHY: slicing must not disable cache publication or reread the resumed tail forever."""
    import hashlib
    db = tmp_path / "watch.db"
    conn = create_db(db)
    root = tmp_path / "docs"
    root.mkdir()
    for i in range(20):
        (root / f"{i:02}.txt").write_text(f"valuable fact {i}", encoding="utf-8")
    row = (str(root), str(db), "Z1", "docs", True, None, "", None)
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_TEXT_SOURCE_SIGNATURE", "1")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    reads = []

    def slice_run(resume=None):
        watcher = load_watcher()
        monkeypatch.setattr(watcher, "RUN_MAX_SEC", run_budget)
        visits = []
        guard = watcher._guard_skip_reason
        read = watcher._read_file
        def visit(path, *args):
            visits.append(path)
            return guard(path, *args)
        def read_text(path, *args, **kwargs):
            reads.append(path)
            return read(path, *args, **kwargs)
        monkeypatch.setattr(watcher, "_guard_skip_reason", visit)
        monkeypatch.setattr(watcher, "_read_file", read_text)
        monkeypatch.setattr(watcher, "_budget_exhausted", lambda: resume is None and len(visits) >= cut_after)
        return watcher.watch_folder(conn, row, False, main_db_path=db, resume_paths=resume)

    def complete_scan():
        first = slice_run()
        assert first["inventory_complete"] and not first["processing_complete"], first
        assert len(first["_remaining_paths"]) == 20 - cut_after
        tail = slice_run(set(first["_remaining_paths"]))
        assert tail["processing_complete"] and not tail["file_errors"], tail
        assert first["deleted"] == tail["deleted"] == 0

    try:
        complete_scan()
        assert len(reads) == 20
        for table in ("watcher_verified_digest", "source_signature"):
            count = conn.execute(f"SELECT count(*) FROM {table} WHERE zone='Z1'").fetchone()[0]
            assert count == 20, f"resume must stamp landed tail in {table}: {count}/20"
        reads.clear()
        complete_scan()
        assert len(reads) == 2, "one verification slice for the whole warm scan"
        # Production maintenance purges retired chunks after stamping their replacement.
        # Exercise that order with the actual maintenance pass on the edited tail.
        changed = root / "19.txt"
        changed.write_text("changed valuable material in the resumed tail", encoding="utf-8")
        reads.clear()
        complete_scan()
        assert str(changed) in reads and len(reads) == 3
        stamp = conn.execute("SELECT digest FROM watcher_verified_digest WHERE source_path=?", (str(changed),)).fetchone()
        assert stamp is not None, "purging retired chunks must preserve the newly verified live digest"
        assert stamp[0] == hashlib.sha256(changed.read_bytes()).hexdigest()
    finally:
        conn.close()

@pytest.mark.parametrize("legacy_trigger", [False, True])
def test_purge_retired_chunk_preserves_verified_live_replacement(legacy_trigger):
    """WHY: cache membership follows live content, including databases created before this fix."""
    import hashlib
    import sqlite3
    from clm_lib.watcher_scan import record_verified_text, verified_digests
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,source_path,zone,source_type,user_prompt,turn_index,deleted_at);
        CREATE TABLE source_signature(source_path,zone,size,mtime_epoch,text_digest,recorded_at,PRIMARY KEY(source_path,zone));
        CREATE TABLE watcher_verified_digest(source_path,zone,digest TEXT NOT NULL,PRIMARY KEY(source_path,zone));
        INSERT INTO raw_turns VALUES(1,'doc','Z','file','retired',0,'old');
        INSERT INTO raw_turns VALUES(2,'doc','Z','file','current',0,NULL);
    """)
    if legacy_trigger:
        conn.execute("CREATE TRIGGER watcher_digest_delete AFTER DELETE ON raw_turns "
                     "WHEN OLD.source_type='file' BEGIN DELETE FROM watcher_verified_digest "
                     "WHERE source_path=OLD.source_path AND zone=coalesce(OLD.zone,''); END")
    digest = hashlib.sha256(b"current").hexdigest()
    try:
        verified_digests(conn, "Z")
        assert record_verified_text(conn, "doc", "Z", 7, 1, digest)
        conn.execute("DELETE FROM raw_turns WHERE id=1")
        assert verified_digests(conn, "Z")["doc"] == digest
        conn.execute("UPDATE raw_turns SET deleted_at='retired' WHERE id=2")
        assert not verified_digests(conn, "Z"), "soft deletion changes the live digest"
        conn.execute("UPDATE raw_turns SET deleted_at=NULL WHERE id=2")
        assert record_verified_text(conn, "doc", "Z", 7, 1, digest)
        conn.execute("DELETE FROM raw_turns WHERE id=2")
        assert not verified_digests(conn, "Z"), "deleting a live chunk must invalidate the stamp"
    finally:
        conn.close()
