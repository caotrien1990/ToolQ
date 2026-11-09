from __future__ import annotations

import hashlib
import importlib.util
import sqlite3
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "bin" / "clm_folder_watcher.py"
ZONE = "Z5"
TRACK_A = "code"
TRACK_B = "code+pin-candidate"
TS_OLD = "2000-01-01T00:00:00+00:00"


def load_watcher():
    spec = importlib.util.spec_from_file_location(
        "clm_folder_watcher_p1_mechanism_test", MODULE_PATH
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _ensure_new_zone_index(conn):
    """Fixture DB must carry the S1 zone_index shape (deleted_at + partial
    unique index). If the tree's schema.py still builds the old shape,
    rebuild just this table inside the sandbox DB."""
    cols = {row[1] for row in conn.execute("PRAGMA table_info(zone_index)")}
    if "deleted_at" in cols:
        return
    conn.execute("DROP TABLE IF EXISTS zone_index")
    conn.execute(
        "CREATE TABLE zone_index(id INTEGER PRIMARY KEY, raw_turn_id INTEGER NOT NULL, "
        "zone TEXT NOT NULL, subzone TEXT, ingested_at TEXT NOT NULL, batch_id TEXT, "
        "retired_by_batch TEXT, deleted_at TEXT)"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_zone_index_raw ON zone_index(raw_turn_id)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_zone_index_zone_subzone ON zone_index(zone, subzone)"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_zone_index_live_unique "
        "ON zone_index(raw_turn_id, zone, subzone) WHERE deleted_at IS NULL"
    )


@pytest.fixture
def mech(tmp_path: Path):
    watcher = load_watcher()
    conn = sqlite3.connect(tmp_path / "mech.db")
    watcher.ensure_schema(conn)
    _ensure_new_zone_index(conn)
    conn.commit()
    yield watcher, conn
    conn.close()


def add_row(conn, path, chunks, zone=ZONE, created_at="2026-11-09T00:00:00+00:00", deleted=False):
    ids = []
    for idx, chunk in enumerate(chunks):
        psha = hashlib.sha256(chunk.encode("utf-8")).hexdigest()
        chash = hashlib.sha256(f"{path}|{idx}|{chunk}".encode("utf-8")).hexdigest()
        cur = conn.execute(
            "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,"
            "source_line_end,turn_index,user_prompt,prompt_sha256,content_hash,redacted,status,"
            "created_at,zone,source_type,deleted_at) "
            "VALUES('A','sess','proj',?,0,0,?,?,?,?,0,'captured',?,?,'file',?)",
            (path, idx, chunk, psha, chash, created_at, zone,
             "2026-11-09T01:00:00+00:00" if deleted else None),
        )
        ids.append(cur.lastrowid)
    return ids


def add_line(conn, row_id, subzone, zone=ZONE, ingested_at="2026-11-09T00:00:00+00:00", deleted_at=None):
    cur = conn.execute(
        "INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at,deleted_at) VALUES(?,?,?,?,?)",
        (row_id, zone, subzone, ingested_at, deleted_at),
    )
    return cur.lastrowid


def test_oracle_equivalence_single_track(mech, tmp_path):
    """§6 item 8: after the chunk-join refactor, get_db_file_state on a
    one-track fixture returns exactly the independently computed dict,
    and the new track lookup agrees with it on that fixture."""
    watcher, conn = mech
    root = tmp_path / "root"
    root.mkdir()
    f1 = str(root / "a.txt")
    f2 = str(root / "sub" / "b.txt")
    ids1 = add_row(conn, f1, ["alpha ", "beta"])
    ids2 = add_row(conn, f2, ["gamma"])
    add_row(conn, str(tmp_path / "elsewhere" / "c.txt"), ["outside"])
    add_row(conn, str(root / "dead.txt"), ["dead"], deleted=True)
    for rid in ids1 + ids2:
        add_line(conn, rid, TRACK_A)
    conn.commit()
    expected = {f1: digest("alpha beta"), f2: digest("gamma")}
    assert watcher.get_db_file_state(conn, zone=ZONE, root=str(root)) == expected
    assert watcher.get_track_file_state(
        conn, zone=ZONE, root=str(root), subzone=TRACK_A
    ) == expected


def test_track_state_separates_two_contents_and_null_subzone(mech, tmp_path):
    watcher, conn = mech
    path = str(tmp_path / "shared.txt")
    x = add_row(conn, path, ["X1", "X2"])
    y = add_row(conn, path, ["Y1"])
    for rid in x:
        add_line(conn, rid, TRACK_A)
    for rid in y:
        add_line(conn, rid, TRACK_B)
    null_path = str(tmp_path / "plain.txt")
    n = add_row(conn, null_path, ["N1"])
    add_line(conn, n[0], None)
    conn.commit()
    assert watcher.get_track_file_state(conn, zone=ZONE, subzone=TRACK_A) == {
        path: digest("X1X2")
    }
    assert watcher.get_track_file_state(conn, zone=ZONE, subzone=TRACK_B) == {
        path: digest("Y1")
    }
    # NULL-safe match: subzone=None selects exactly the NULL-subzone lines.
    assert watcher.get_track_file_state(conn, zone=ZONE, subzone=None) == {
        null_path: digest("N1")
    }


def test_ensure_track_membership_attaches_missing_lines(mech, tmp_path):
    watcher, conn = mech
    path = str(tmp_path / "shared.txt")
    add_row(conn, path, ["one", "two"])
    conn.commit()
    assert watcher.ensure_track_membership(
        conn, path, ZONE, TRACK_B, "2026-11-09T02:00:00+00:00"
    ) == 2
    # Idempotent: a second attach is a no-op.
    assert watcher.ensure_track_membership(
        conn, path, ZONE, TRACK_B, "2026-11-09T03:00:00+00:00"
    ) == 0
    assert watcher.get_track_file_state(conn, zone=ZONE, subzone=TRACK_B) == {
        path: digest("onetwo")
    }


def test_upsert_three_cases_via_ingest_file(mech, tmp_path):
    """EXEC_SPEC item 5, driven through ingest_file on a real sqlite DB:
    (a) fresh insert, (b) upsert on a live line refreshes ingested_at
    without a new physical line, (c) a soft-deleted line with the same key
    yields a NEW physical line instead of an error."""
    watcher, conn = mech
    path = str(tmp_path / "note.txt")
    content = "alpha beta gamma"
    # (a) fresh insert
    assert watcher.ingest_file(conn, path, ZONE, TRACK_A, "proj", content=content) == 1
    conn.commit()
    lines = conn.execute(
        "SELECT id, ingested_at, deleted_at FROM zone_index"
    ).fetchall()
    assert len(lines) == 1 and lines[0][2] is None
    # (b) upsert on the live line
    conn.execute("UPDATE zone_index SET ingested_at=?", (TS_OLD,))
    conn.commit()
    watcher.ingest_file(conn, path, ZONE, TRACK_A, "proj", content=content)
    conn.commit()
    lines = conn.execute(
        "SELECT id, ingested_at, deleted_at FROM zone_index"
    ).fetchall()
    assert len(lines) == 1 and lines[0][1] != TS_OLD and lines[0][2] is None
    # (c) soft-deleted line, same key -> new physical line
    conn.execute("UPDATE zone_index SET deleted_at='2026-11-09T04:00:00+00:00'")
    conn.commit()
    watcher.ingest_file(conn, path, ZONE, TRACK_A, "proj", content=content)
    conn.commit()
    lines = conn.execute(
        "SELECT id, deleted_at FROM zone_index ORDER BY id"
    ).fetchall()
    assert len(lines) == 2
    assert lines[0][1] is not None and lines[1][1] is None


def test_soft_delete_source_line_level_law(mech, tmp_path):
    watcher, conn = mech
    path = str(tmp_path / "shared.txt")
    shared = add_row(conn, path, ["shared chunk"])
    own = add_row(conn, path, ["own chunk"])
    add_line(conn, shared[0], TRACK_A)
    add_line(conn, shared[0], TRACK_B)
    add_line(conn, own[0], TRACK_A)
    conn.commit()
    deleted = watcher.soft_delete_source(conn, path, ZONE, subzone=TRACK_A)
    conn.commit()
    assert deleted == 1
    rows = {
        r[0]: r[1]
        for r in conn.execute("SELECT id, deleted_at FROM raw_turns").fetchall()
    }
    assert rows[shared[0]] is None and rows[own[0]] is not None
    lines = {
        (r[0], r[1]): r[2]
        for r in conn.execute(
            "SELECT raw_turn_id, subzone, deleted_at FROM zone_index"
        ).fetchall()
    }
    assert lines[(shared[0], TRACK_A)] is not None  # own track line retired
    assert lines[(shared[0], TRACK_B)] is None  # other track line untouched
    # Retiring the last remaining track removes the row.
    assert watcher.soft_delete_source(conn, path, ZONE, subzone=TRACK_B) == 1
    row = conn.execute(
        "SELECT deleted_at FROM raw_turns WHERE id=?", (shared[0],)
    ).fetchone()
    assert row[0] is not None


def test_soft_delete_source_without_subzone_keeps_legacy_behaviour(mech, tmp_path):
    watcher, conn = mech
    path = str(tmp_path / "legacy.txt")
    a = add_row(conn, path, ["chunk a"])
    b = add_row(conn, path, ["chunk b"])
    add_line(conn, a[0], TRACK_A)
    add_line(conn, b[0], TRACK_B)
    conn.commit()
    assert watcher.soft_delete_source(conn, path, ZONE) == 2
    alive = conn.execute(
        "SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL"
    ).fetchone()[0]
    assert alive == 0


def test_apply_ttl_with_subzone_keeps_row_with_other_track_line(mech, tmp_path):
    watcher, conn = mech
    path = str(tmp_path / "gone.txt")
    ids = add_row(conn, path, ["stale chunk"], created_at="2026-10-01T00:00:00+00:00")
    add_line(conn, ids[0], TRACK_A)
    add_line(conn, ids[0], TRACK_B)
    conn.commit()
    purged = watcher.apply_ttl(conn, ZONE, str(tmp_path), 1, set(), subzone=TRACK_A)
    conn.commit()
    assert purged == 0
    assert conn.execute(
        "SELECT deleted_at FROM raw_turns WHERE id=?", (ids[0],)
    ).fetchone()[0] is None
    lines = {
        r[0]: r[1]
        for r in conn.execute("SELECT subzone, deleted_at FROM zone_index").fetchall()
    }
    assert lines[TRACK_A] is not None and lines[TRACK_B] is None
    purged = watcher.apply_ttl(conn, ZONE, str(tmp_path), 1, set(), subzone=TRACK_B)
    conn.commit()
    assert purged == 1
    assert conn.execute(
        "SELECT deleted_at FROM raw_turns WHERE id=?", (ids[0],)
    ).fetchone()[0] is not None


def test_replace_file_atomic_retires_only_own_track(mech, tmp_path):
    """S7: a stale row that still holds a live line of another track is
    kept by replace; only the writing track's line is retired."""
    watcher, conn = mech
    path = str(tmp_path / "doc.txt")
    watcher.ingest_file(conn, path, ZONE, TRACK_A, "proj", content="first version text")
    conn.commit()
    row_id = conn.execute(
        "SELECT id FROM raw_turns WHERE source_path=?", (path,)
    ).fetchone()[0]
    add_line(conn, row_id, TRACK_B)
    conn.commit()
    watcher.replace_file_atomic(conn, path, ZONE, TRACK_A, "proj", "second version text")
    conn.commit()
    assert conn.execute(
        "SELECT deleted_at FROM raw_turns WHERE id=?", (row_id,)
    ).fetchone()[0] is None
    lines = {
        r[0]: r[1]
        for r in conn.execute(
            "SELECT subzone, deleted_at FROM zone_index WHERE raw_turn_id=?",
            (row_id,),
        ).fetchall()
    }
    assert lines[TRACK_A] is not None and lines[TRACK_B] is None
    assert watcher.get_track_file_state(conn, zone=ZONE, subzone=TRACK_A)[path] == digest(
        "second version text"
    )
    assert watcher.get_track_file_state(conn, zone=ZONE, subzone=TRACK_B)[path] == digest(
        "first version text"
    )
