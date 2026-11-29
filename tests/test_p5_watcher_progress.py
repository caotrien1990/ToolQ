"""WHY: bounded slices must advance under directory churn and writer contention."""
import json
import os
import sqlite3
from pathlib import Path

import pytest

from clm_lib.watcher_inventory import Inventory, directory_stamp
from clm_lib.watcher_scan import TextRotation, run_folder_slices
from test_folder_watcher_regressions import create_db, load_watcher, watch


def test_partial_verification_advances_durable_prefix(tmp_path):
    with sqlite3.connect(tmp_path / "rotation.db") as conn:
        inventory = {f"{i:04}": (1., 10) for i in range(100)}
        first = TextRotation(conn, "root", "Z1", inventory)
        selected = first.selected.copy()
        first.finish(selected[:2])
        conn.commit()
        second = TextRotation(conn, "root", "Z1", inventory, continuing=True)
        assert second.state["offset"] == 2
        assert second.selected == selected[2:]
        second.begin_file(selected[2], inventory[selected[2]])
        second.end_file()
        # No finish(): death between per-file commit and folder tail must not replay.
        third = TextRotation(conn, "root", "Z1", inventory, continuing=True)
        assert third.selected == selected[3:]
        third.finish(selected)
        conn.commit()
        fourth = TextRotation(conn, "root", "Z1", inventory, continuing=True)
        assert fourth.selected == [], "resuming the tail must not open another verification window"
        fresh = TextRotation(conn, "root", "Z1", inventory)
        assert fresh.selected == sorted(inventory)[10:20]


def test_rotation_progress_does_not_rewrite_full_snapshot(tmp_path):
    with sqlite3.connect(tmp_path / "rotation.db") as conn:
        inventory = {f"root/long/directory/{i:05}.txt": (1., 10) for i in range(3000)}
        rotation = TextRotation(conn, "root", "Z1", inventory)
        writes = []
        conn.set_trace_callback(writes.append)
        for path in rotation.selected[:3]:
            rotation.begin_file(path, inventory[path])
            rotation.end_file()
        assert not any(s.startswith("INSERT INTO watcher_text_rotation ") for s in writes)
        assert sum(len(s.encode()) for s in writes) < 12000
        assert not conn.in_transaction


def test_rotation_wrap_refreshes_snapshot_after_partial_progress():
    with sqlite3.connect(":memory:") as conn:
        old = {str(i): (1., 1) for i in range(20)}
        for _ in range(20):
            rotation = TextRotation(conn, "root", "Z", old)
            rotation.finish(rotation.selected[:1])
            conn.commit()
        new = {"new-tail": (2., 2)}
        rotation = TextRotation(conn, "root", "Z", new)
        assert rotation.state["snapshot"] == ["new-tail"]


def test_directory_churn_preserves_stable_work_and_pending(tmp_path):
    hot, stable = tmp_path / "hot", tmp_path / "stable"
    hot.mkdir()
    stable.mkdir()
    with sqlite3.connect(":memory:") as conn:
        cursor = Inventory(conn, tmp_path, ("Z", None), lambda: False)
        cursor.state.update(dirs=[str(stable)], after="middle", remaining=[str(stable / "tail.txt")])
        cursor.state["stamps"] = {str(p): directory_stamp(p) for p in (tmp_path, hot, stable)}
        cursor.state["files"] = {str(stable / "already.txt"): (1., 2)}
        cursor.save()
        stamp = hot.stat()
        os.utime(hot, ns=(stamp.st_atime_ns, stamp.st_mtime_ns + 2_000_000_000))
        reopened = Inventory(conn, tmp_path, ("Z", None), lambda: False)
        assert reopened.resumed and not reopened.invalidated
        assert reopened.state["after"] == "middle"
        assert reopened.state["dirs"][-1] == str(stable)
        assert str(hot) in reopened.state["dirs"]
        assert str(stable / "already.txt") in reopened.state["files"]
        assert reopened.state["remaining"] == [str(stable / "tail.txt")]


@pytest.mark.parametrize("surplus", [False, True])
def test_dispatch_exception_is_loud_and_does_not_crash_other_roots(surplus):
    visited = []
    def process(row, deadline, pending):
        visited.append((row[0], pending))
        if row[0] == "bad":
            if surplus and pending is None:
                return {"inserted": 0, "errors": [], "_remaining_paths": ["tail"], "processing_complete": False}
            raise ValueError("writer admission failed")
        return {"inserted": 1, "errors": [], "processing_complete": True}
    results = run_folder_slices([("bad", None, "Z"), ("good", None, "Z")], process, lambda: 100., lambda: 0.)
    assert results[0]["folder_failed"] and not results[0]["processing_complete"]
    assert "ValueError" in str(results[0]["errors"])
    assert results[1]["inserted"] == 1
    assert ("good", None) in visited


def test_partial_processing_finalizes_complete_inventory(tmp_path, monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    watcher = load_watcher()
    monkeypatch.setattr(watcher, "run_maintenance_purges", lambda _: {"errors": []})
    root = tmp_path / "docs"
    root.mkdir()
    paths = [root / f"{i:02}.txt" for i in range(20)]
    for path in paths:
        path.write_text(f"valuable material {path.name}")
    db = tmp_path / "main.db"
    conn = create_db(db)
    try:
        watch(watcher, conn, db, root)
        paths[-1].unlink()
        conn.execute("INSERT INTO watched_folders(path, db_path, zone, added_at) VALUES(?,?,?,?)",
                     (str(root), str(db), "Z1", "now"))
        conn.commit()
        reads = []
        original = watcher._read_file
        def counted(*a, **k):
            reads.append(a[0])
            return original(*a, **k)
        monkeypatch.setattr(watcher, "_read_file", counted)
        monkeypatch.setattr(watcher, "_budget_exhausted", lambda: len(reads) >= 1)
        result = watch(watcher, conn, db, root)
        assert result["inventory_complete"] and not result["processing_complete"], result
        assert result["deleted"] == 1, "removal is safe after a complete inventory even with an unprocessed tail"
        assert conn.execute("SELECT last_scanned_at FROM watched_folders").fetchone()[0]
        assert conn.execute("SELECT COUNT(*) FROM watcher_inventory_cursor").fetchone()[0] == 1
    finally:
        conn.close()


def test_lookup_indexes_match_actual_file_predicates(tmp_path):
    from clm_lib.schema import ensure_schema
    watcher = load_watcher()
    with sqlite3.connect(tmp_path / "index.db") as conn:
        ensure_schema(conn)
        q2 = ("SELECT user_prompt FROM raw_turns WHERE source_type='file' AND source_path=? COLLATE NOCASE "
              "AND COALESCE(zone,'')=? AND deleted_at IS NULL ORDER BY turn_index,id")
        plan = str(conn.execute("EXPLAIN QUERY PLAN " + q2, ("file", "Z")).fetchall())
        assert "idx_raw_file_live_nocase" in plan and "TEMP B-TREE" not in plan
        statements = []
        conn.set_trace_callback(statements.append)
        watcher.get_track_file_state(conn, zone="Z", subzone=None, source="file")
        q1 = next(s for s in statements if s.startswith("SELECT r.source_path"))
        plan = str(conn.execute("EXPLAIN QUERY PLAN " + q1).fetchall())
        assert "SEARCH r USING INDEX idx_raw_file_live_source" in plan, plan
        assert "SCAN r" not in plan
        assert "raw_turn_id=?" in plan and "idx_zone_index_zone_subzone" not in plan, plan


@pytest.mark.parametrize("where", ["setup", "insert", "open"])
@pytest.mark.parametrize("error_kind", ["busy", "invalid"])
def test_attempt_admission_flips_at_actual_dispatch(tmp_path, monkeypatch, capsys, where, error_kind):
    import sys
    from clm_lib import interactive_hold, runlock, writer_admission
    watcher = load_watcher()
    db = tmp_path / "attempt.db"
    conn = create_db(db)
    for name in ("a", "b"):
        conn.execute("INSERT INTO watched_folders(path,db_path,zone,added_at) VALUES(?,?,?,?)",
                     (str(tmp_path / name), str(db), "Z", "now"))
    conn.commit()
    conn.close()
    monkeypatch.setattr(runlock, "_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(runlock, "foreign_writer_running", lambda *_: None)
    monkeypatch.setattr(interactive_hold, "active", lambda: False)
    monkeypatch.setattr(watcher, "run_maintenance_purges", lambda *_: {"errors": []})
    monkeypatch.setattr(watcher, "_refresh_tool_surface_doc", lambda: None)
    monkeypatch.setattr(watcher, "_scan_auto_zones", lambda *a, **k: {"details": []})
    monkeypatch.setattr(watcher, "watch_folder", lambda *a, **k: dict(inserted=0, deleted=0, ttl_purged=0, processing_complete=True))
    monkeypatch.setattr(sys, "argv", ["watch", "--db", str(db)])
    error_type = writer_admission.WriterBusy if error_kind == "busy" else ValueError
    original = writer_admission.WriterConnection.execute
    def gated(self, sql, parameters=()):
        if ((where == "setup" and sql.startswith("CREATE TABLE IF NOT EXISTS watcher_folder_attempt")) or
            (where == "insert" and sql.startswith("INSERT INTO watcher_folder_attempt") and Path(parameters[0]).name == "a")):
            raise error_type("INTERACTIVE_READER_ACTIVE" if error_kind == "busy" else "corrupt gate")
        return original(self, sql, parameters)
    monkeypatch.setattr(writer_admission.WriterConnection, "execute", gated)
    assert watcher.main() == (1 if error_kind == "invalid" and where != "open" else 0)
    output = capsys.readouterr().out
    if where == "setup":
        outcome = json.loads(output.strip().splitlines()[-1])
        assert outcome["yielded"] == (error_kind == "busy")
        assert not outcome["ok"] and outcome["error_name"] == error_type.__name__
    else:
        outcome = json.loads(output[output.index('{\n'):])
        assert outcome["ok"] == (where == "open")
        if where == "insert":
            assert outcome["details"][0]["dispatch_deferred"] == (error_kind == "busy")
            assert error_type.__name__ in str(outcome["details"][0]["errors"])
        with sqlite3.connect(db) as saved:
            stamped = {Path(row[0]).name for row in saved.execute("SELECT path FROM watcher_folder_attempt")}
            assert stamped == ({"b"} if where == "insert" else {"a", "b"})


def test_hot_directory_cannot_starve_inventory_or_remove_returned_source(tmp_path, monkeypatch):
    from test_folder_watcher_regressions import live_rows
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    monkeypatch.setenv("CLM_WATCHER_RUN_MAX_SEC", "300")
    root = tmp_path / "docs"
    hot = root / "hot"
    hot.mkdir(parents=True)
    stable = root / "stable"
    stable.mkdir()
    restored = hot / "00.txt"
    for i in range(10):
        (hot / f"{i:02}.txt").write_text(f"valuable {i}")
    tail = stable / "tail.txt"
    tail.write_text("first version")
    db = tmp_path / "churn.db"
    conn = create_db(db)
    w = load_watcher()
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    try:
        assert watch(w, conn, db, root)["processing_complete"]
        restored.unlink()
        tail.write_text("changed in stable subtree")
        monkeypatch.setattr(Inventory, "stop", lambda self: setattr(self, "paused", self.steps >= 2) or self.paused)
        original = w.get_db_file_state
        def return_during_processing(*a, **k):
            if not restored.exists():
                restored.write_text("returned after enumeration")
                bump()
            return original(*a, **k)
        def bump():
            st = hot.stat()
            os.utime(hot, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
        monkeypatch.setattr(w, "get_db_file_state", return_during_processing)
        result = {}
        for cycle in range(22):
            bump()
            result = watch(w, conn, db, root)
            assert not result.get("folder_failed"), result
            if result["processing_complete"]:
                break
            assert result["deleted"] == result["ttl_purged"] == 0
        else:
            pytest.fail(f"frequent mtime changes rewound the walk: {result}")
        assert result["cleanup_deferred_dirs"] >= 1 and result["cleanup_protected_sources"] >= 1
        assert live_rows(conn, restored) and result["deleted"] == 0
        assert live_rows(conn, tail)[0]["user_prompt"] == "changed in stable subtree"
    finally:
        conn.close()


def test_replaced_subtree_is_rediscovered_without_resetting_stable_tail(tmp_path, monkeypatch):
    import clm_lib.watcher_inventory as module
    hot, stable = str(tmp_path / "hot"), str(tmp_path / "stable")
    root = str(tmp_path)
    stamps = {root: [1, 1, 1], hot: [1, 2, 1], stable: [1, 3, 1]}
    monkeypatch.setattr(module, "directory_stamp", lambda p: stamps[str(p)])
    with sqlite3.connect(":memory:") as conn:
        cursor = Inventory(conn, root, ("Z", None), lambda: False)
        cursor.state.update(dirs=[stable], after="middle", stamps={k: v[:] for k,v in stamps.items()},
                            files={hot + os.sep + "old.txt": (1., 2), stable + os.sep + "good.txt": (1., 2)})
        cursor.save()
        stamps[hot] = [1, 99, 1]
        reopened = Inventory(conn, root, ("Z", None), lambda: False)
        assert not reopened.invalidated and reopened.state["after"] == "middle"
        assert reopened.state["dirs"] == [root, stable]
        assert hot not in reopened.state["stamps"]
        assert hot + os.sep + "old.txt" not in reopened.state["files"]
        assert stable + os.sep + "good.txt" in reopened.state["files"]


def test_legacy_rotation_progress_migrates_without_skipping_unvisited():
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE watcher_text_rotation(root,zone,state_json,PRIMARY KEY(root,zone))")
        inventory = {f"{i:02}": (1., 1) for i in range(20)}
        old = dict(snapshot=sorted(inventory), offset=4, active=["04", [1., 1]], retries=1, quarantine={})
        conn.execute("INSERT INTO watcher_text_rotation VALUES(?,?,?)",
                     (os.path.normcase(os.path.abspath("root")), "Z", json.dumps(old)))
        conn.commit()
        rotation = TextRotation(conn, "root", "Z", inventory, continuing=True)
        assert rotation.selected == ["04", "05"] and rotation.state["retries"] == 2
        rotation.begin_file("04", (1., 1))
        rotation.end_file()
        resumed = TextRotation(conn, "root", "Z", inventory, continuing=True)
        assert resumed.selected == ["05"]


def test_corrupt_gate_at_start_is_reported_without_opening_writer(tmp_path, monkeypatch, capsys):
    import sys
    from clm_lib import interactive_hold, writer_admission
    watcher = load_watcher()
    def corrupt():
        raise ValueError("malformed lease")
    monkeypatch.setattr(interactive_hold, "active", corrupt)
    monkeypatch.setattr(writer_admission, "connect_writer", lambda *a, **k: pytest.fail("gate must defer first"))
    monkeypatch.setattr(sys, "argv", ["watch", "--db", str(tmp_path / "unused.db")])
    assert watcher.main() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["yielded"] and not result["ok"] and result["error_name"] == "ValueError"


def test_committed_file_progress_survives_abrupt_process_exit(tmp_path):
    import subprocess
    import sys
    database = tmp_path / "crash.db"
    bindir = str(Path(__file__).resolve().parents[1] / "bin")
    source = (
        "import os, sqlite3, sys\nsys.path.insert(0, " + repr(bindir) + ")\n"
        "from clm_lib.watcher_scan import TextRotation\n"
        "conn=sqlite3.connect(" + repr(str(database)) + ")\n"
        "r=TextRotation(conn,'root','Z',{str(i):(1.,1) for i in range(20)})\n"
        "r.begin_file(r.selected[0], (1.,1))\nr.end_file()\n"
        "r.begin_file(r.selected[1], (1.,1))\nos._exit(0)\n"
    )
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
        env.pop(key, None)
    child = subprocess.run([sys.executable, "-c", source], env=env, capture_output=True, timeout=30)
    assert child.returncode == 0, child.stderr
    with sqlite3.connect(database) as conn:
        resumed = TextRotation(conn, "root", "Z", {str(i): (1., 1) for i in range(20)}, continuing=True)
        assert resumed.state["offset"] == 1 and resumed.selected == ["1"]
        assert resumed.state["active"][0] == "1" and resumed.state["retries"] == 1


def test_existing_schema_gains_file_indexes_without_changing_rows():
    from clm_lib.schema import TABLE_SQL, SCHEMA_VERSION, ensure_schema
    assert SCHEMA_VERSION > 2026110902, "the API schema-version fast path must run this migration"
    with sqlite3.connect(":memory:") as conn:
        conn.executescript(TABLE_SQL)
        conn.execute("INSERT INTO schema_versions VALUES(2026110902,'before')")
        # S26 (2026-11-24): TABLE_SQL now births raw_turns from the reconciled LIVE DDL,
        # so source_line_start/source_line_end/assistant_response/prompt_sha256/response_sha256
        # are NOT NULL without defaults. The fixture must supply every required column;
        # the migration under test still only ADDS indexes and must not rewrite these rows.
        conn.executemany("INSERT INTO raw_turns(writer,session_id,source_path,source_line_start,source_line_end,zone,source_type,turn_index,"
                         "user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,deleted_at) "
                         "VALUES('A','s',?,?,?,?,?,?,?,?,?,?,?,'now',?)",
                         [('Mixed.txt', 0, 0, None, 'file', 2, 'second', '', '', '', '1', None),
                          ('mixed.txt', 0, 0, None, 'file', 1, 'first', '', '', '', '2', None),
                          ('MIXED.txt', 0, 0, None, 'manual', 0, 'manual', '', '', '', '3', None),
                          ('MIXED.txt', 0, 0, None, 'file', 0, 'retired', '', '', '', '4', 'gone')])
        before = conn.execute("SELECT * FROM raw_turns ORDER BY id").fetchall()
        ensure_schema(conn)
        conn.commit()
        assert conn.execute("SELECT * FROM raw_turns ORDER BY id").fetchall() == before
        query = ("SELECT user_prompt FROM raw_turns WHERE source_type='file' AND source_path=? COLLATE NOCASE "
                 "AND COALESCE(zone,'')=? AND deleted_at IS NULL ORDER BY turn_index,id")
        assert conn.execute(query, ('mIxEd.txt', '')).fetchall() == [('first',), ('second',)]
        # The partial index must follow retirement, revival and path edits on all writers.
        conn.execute("UPDATE raw_turns SET deleted_at='gone' WHERE content_hash='2'")
        conn.execute("UPDATE raw_turns SET deleted_at=NULL,source_path='another.txt' WHERE content_hash='4'")
        assert conn.execute(query, ('mixed.txt', '')).fetchall() == [('second',)]
        assert conn.execute(query, ('another.txt', '')).fetchall() == [('retired',)]
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == 'ok'


def test_retired_verification_prefix_never_holds_writer_during_decode(tmp_path, monkeypatch):
    from clm_lib import writer_admission
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_TEXT_SOURCE_SIGNATURE", "1")
    monkeypatch.setenv("CLM_WATCHER_FRESH_MTIME_SEC", "0")
    w = load_watcher()
    monkeypatch.setattr(w, "run_maintenance_purges", lambda *_: {"errors": []})
    root = tmp_path / "docs"
    root.mkdir()
    for i in range(20):
        (root / f"{i:02}.txt").write_text(f"valuable {i}")
    db = tmp_path / "transaction.db"
    conn = create_db(db)
    try:
        assert watch(w, conn, db, root)["processing_complete"]
        (root / "02.txt").unlink()
        (root / "03.txt").unlink()
        (root / "19.txt").write_text("updated value needs actual decoding")
        opened = []
        connect = writer_admission.connect_writer
        def tracked(*a, **k):
            connection = connect(*a, **k)
            opened.append(connection)
            return connection
        read = w._read_file
        checked = []
        def guarded_read(*a, **k):
            checked.append(a[0])
            assert not opened[-1].in_transaction, "advancing over absent entries retained the writer during decode"
            return read(*a, **k)
        monkeypatch.setattr(writer_admission, "connect_writer", tracked)
        monkeypatch.setattr(w, "_read_file", guarded_read)
        result = watch(w, conn, db, root)
        assert checked and not result["file_errors"] and result["processing_complete"], result
    finally:
        conn.close()


@pytest.mark.parametrize("has_path,has_order", [(False, False), (True, False), (False, True)])
def test_populated_legacy_file_rows_gain_missing_index_columns(has_path, has_order):
    from clm_lib.schema import SCHEMA_VERSION, ensure_schema
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, zone TEXT, "
                     "source_type TEXT, created_at TEXT)")
        if has_path:
            conn.execute("ALTER TABLE raw_turns ADD COLUMN source_path TEXT NOT NULL DEFAULT 'old.txt'")
        if has_order:
            conn.execute("ALTER TABLE raw_turns ADD COLUMN turn_index INTEGER NOT NULL DEFAULT 7")
        conn.execute("INSERT INTO raw_turns(id,writer,zone,source_type,created_at) "
                     "VALUES(42,'A','Z5','file','legacy')")
        expected = (42, 'A', 'Z5', 'file', 'legacy', 'old.txt' if has_path else '', 7 if has_order else 0)
        for _ in range(2):  # Opening again must preserve values supplied by the old schema.
            ensure_schema(conn)
            assert conn.execute("SELECT id,writer,zone,source_type,created_at,source_path,turn_index "
                                "FROM raw_turns").fetchall() == [expected]
            indexes = {r[1] for r in conn.execute("PRAGMA index_list(raw_turns)")}
            assert {'idx_raw_file_live_source', 'idx_raw_file_live_nocase'} <= indexes
            assert conn.execute("SELECT 1 FROM schema_versions WHERE version=?", (SCHEMA_VERSION,)).fetchone()
