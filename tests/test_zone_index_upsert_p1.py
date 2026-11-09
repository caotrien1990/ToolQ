"""Pha 1 (EXEC_SPEC muc 5): lock the NEW zone_index upsert syntax through the
production helper bin/clm_librarian_api._upsert_zone_index on real sqlite.

(a) insert of a new (raw_turn_id, zone, subzone) key creates one live row;
(b) upsert on the same LIVE key updates ingested_at only, no new row;
(c) upsert on a key whose row is soft-deleted inserts a NEW physical row
    (the partial unique index only covers deleted_at IS NULL rows);
(d) upsert with a DIFFERENT subzone is additive: it adds a row and leaves
    the existing row untouched (the old reassign-subzone semantics is gone).
"""
import importlib.util
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))


def _load_api():
    spec = importlib.util.spec_from_file_location(
        "zone_upsert_p1_api", ROOT / "bin" / "clm_librarian_api.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["zone_upsert_p1_api"] = module
    spec.loader.exec_module(module)
    return module


def _conn():
    api = _load_api()
    conn = sqlite3.connect(":memory:")
    api.ensure_schema(conn)
    return api, conn


def _rows(conn, rid=1):
    return conn.execute(
        "SELECT zone, subzone, ingested_at, deleted_at FROM zone_index "
        "WHERE raw_turn_id=? ORDER BY id",
        (rid,),
    ).fetchall()


def test_a_insert_new_key_creates_one_live_row():
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", "track-a", "t1")
    assert _rows(conn) == [("Z1", "track-a", "t1", None)]


def test_b_upsert_same_live_key_updates_ingested_at_only():
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", "track-a", "t1")
    api._upsert_zone_index(conn, 1, "Z1", "track-a", "t2")
    assert _rows(conn) == [("Z1", "track-a", "t2", None)]


def test_c_upsert_after_soft_delete_inserts_new_physical_row():
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", "track-a", "t1")
    conn.execute("UPDATE zone_index SET deleted_at='gone' WHERE raw_turn_id=1")
    api._upsert_zone_index(conn, 1, "Z1", "track-a", "t3")
    assert _rows(conn) == [
        ("Z1", "track-a", "t1", "gone"),
        ("Z1", "track-a", "t3", None),
    ]


def test_d_different_subzone_is_additive_not_reassignment():
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", "track-a", "t1")
    api._upsert_zone_index(conn, 1, "Z1", "track-b", "t2")
    assert _rows(conn) == [
        ("Z1", "track-a", "t1", None),
        ("Z1", "track-b", "t2", None),
    ]

def test_b_null_upsert_same_live_key_updates_ingested_at_only():
    # F-1 (b)-NULL: the plain-column index/arbiter let every NULL upsert
    # insert a new live row; the COALESCE expression key must not.
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", None, "t1")
    api._upsert_zone_index(conn, 1, "Z1", None, "t2")
    assert _rows(conn) == [("Z1", None, "t2", None)]


def test_c_null_upsert_after_soft_delete_inserts_new_physical_row():
    # F-1 (c)-NULL: the partial index covers live rows only, so an upsert
    # after soft-delete inserts a new physical row without error.
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", None, "t1")
    conn.execute("UPDATE zone_index SET deleted_at='gone' WHERE raw_turn_id=1")
    api._upsert_zone_index(conn, 1, "Z1", None, "t3")
    assert _rows(conn) == [
        ("Z1", None, "t1", "gone"),
        ("Z1", None, "t3", None),
    ]


def test_empty_string_key_merges_with_null_key():
    # PA-3 model: NULL and '' are ONE key at the index level. Upserting ''
    # after NULL updates the NULL row in place (stored value stays NULL,
    # only ingested_at moves); no second live row appears.
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", None, "t1")
    api._upsert_zone_index(conn, 1, "Z1", "", "t2")
    assert _rows(conn) == [("Z1", None, "t2", None)]


def test_null_and_named_subzone_are_distinct_rows():
    api, conn = _conn()
    api._upsert_zone_index(conn, 1, "Z1", None, "t1")
    api._upsert_zone_index(conn, 1, "Z1", "track-a", "t2")
    assert _rows(conn) == [
        ("Z1", None, "t1", None),
        ("Z1", "track-a", "t2", None),
    ]


def test_race_two_connections_null_key_no_error_no_duplicate(tmp_path):
    # F-1 race: two connections upserting the same NULL key concurrently
    # must neither raise nor leave duplicate live rows -- the expression
    # unique index, not application discipline, enforces the key.
    import threading

    api = _load_api()
    db_path = tmp_path / "race.db"
    setup = sqlite3.connect(str(db_path))
    api.ensure_schema(setup)
    setup.commit()
    setup.close()

    errors = []

    def worker(tag):
        try:
            conn = sqlite3.connect(str(db_path), timeout=30)
            conn.execute("PRAGMA busy_timeout=30000")
            for i in range(20):
                api._upsert_zone_index(conn, 1, "Z1", None, f"{tag}-{i}")
                conn.commit()
            conn.close()
        except Exception as exc:  # noqa: BLE001 - collected and asserted below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(tag,)) for tag in ("a", "b")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    check = sqlite3.connect(str(db_path))
    rows = check.execute(
        "SELECT zone, subzone, deleted_at FROM zone_index WHERE raw_turn_id=1"
    ).fetchall()
    check.close()
    assert rows == [("Z1", None, None)]
