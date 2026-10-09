"""Cross-file dedup must preserve provenance and all access scopes."""
import sqlite3

import clm_folder_watcher as watcher
import clm_librarian_capture as cap
import clm_librarian_distill as distill
import pytest


@pytest.fixture
def conn(monkeypatch):
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "0")
    monkeypatch.setenv("CLM_CODE_DUMP_FILTER", "0")
    db = sqlite3.connect(":memory:")
    cap.init_db(db)
    yield db
    db.close()

def add(conn, path, zone="Z3", subzone=None, project="demo", content=None):
    watcher.ingest_file(conn, path, zone, subzone, project,
        content=content or "A durable decision keeps the original evidence so reviewers can reproduce it.")
    return conn.execute("SELECT MAX(id) FROM raw_turns").fetchone()[0]

def ids(conn):
    return [x.id for x in distill.load_raw_turns(conn, 100, False)]

def test_exact_cross_file_copy_distills_once_but_keeps_both_sources(conn):
    first = add(conn,"one.txt")
    second = add(conn,"copy.txt")
    assert ids(conn) == [first]
    assert conn.execute("SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL").fetchone()[0] == 2
    assert conn.execute("SELECT source_path FROM raw_turns WHERE id=?", (second,)).fetchone()[0] == "copy.txt"

def test_canonical_removal_promotes_remaining_source_without_reingest(conn):
    first = add(conn,"one.txt")
    second = add(conn,"copy.txt")
    conn.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=?", (first,))
    assert ids(conn) == [second]

@pytest.mark.parametrize("difference", ["zone","subzone","project","response","extra_scope"])
def test_same_prompt_is_not_enough_to_merge(difference, conn):
    first = add(conn,"one.txt")
    second = add(conn,"copy.txt", zone="Z2" if difference=="zone" else "Z3",
        subzone="private" if difference=="subzone" else None,
        project="other" if difference=="project" else "demo")
    if difference=="response":
        # Even a stale/colliding stored hash must not suppress different evidence.
        conn.execute("UPDATE raw_turns SET assistant_response='A different answer' WHERE id=?", (second,))
    if difference=="extra_scope":
        conn.execute("INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?, 'Z2',NULL,'now')",(second,))
    assert set(ids(conn)) == {first,second}

def test_finished_canonical_still_suppresses_unprocessed_copy(conn):
    first = add(conn,"one.txt")
    add(conn,"copy.txt")
    conn.execute("UPDATE raw_turns SET status='distilled' WHERE id=?", (first,))
    conn.execute("INSERT INTO distilled_points(raw_turn_id,point,created_at) VALUES(?, 'Valid evidence', 'now')", (first,))
    assert ids(conn) == []

def test_orphan_canonical_cannot_strand_a_healthy_copy(conn):
    first = add(conn,"one.txt")
    second = add(conn,"copy.txt")
    conn.execute("UPDATE raw_turns SET status='distilled' WHERE id=?", (first,))
    assert ids(conn) == [second]

def test_same_path_repeated_evidence_is_not_cross_file(conn):
    first = add(conn,"one.txt")
    # A second distinct source occurrence in the same file retains its identity.
    cols = [r[1] for r in conn.execute("PRAGMA table_info(raw_turns)") if r[1] != "id"]
    row = dict(zip(cols,conn.execute("SELECT "+",".join(cols)+" FROM raw_turns WHERE id=?",(first,)).fetchone()))
    row["content_hash"] = "other-occurrence"
    row["turn_index"] = 2
    conn.execute("INSERT INTO raw_turns("+",".join(cols)+") VALUES("+",".join("?" for _ in cols)+")",tuple(row.values()))
    second=conn.execute("SELECT MAX(id) FROM raw_turns").fetchone()[0]
    conn.execute("INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,'Z3',NULL,'now')",(second,))
    assert set(ids(conn)) == {first,second}
