"""The report must not scan wide payloads to discover cluster membership."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
import clm_machine_cluster_report as report
from clm_machine_cluster_report_test import make_conn


@pytest.mark.parametrize("table", ["distilled_points", "rag_chunks", "vector_chunks"])
def test_two_phase_preserves_every_column_text_blob_and_order(table):
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        conn.execute(f"CREATE TABLE {table}(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, payload TEXT, opaque BLOB, future_column TEXT, deleted_at TEXT)")
        text = "nội dung không được cắt " * 2000
        conn.executemany(f"INSERT INTO {table} VALUES(?,?,?,?,?,?)", [
            (9, 2, text, b"\x00\xff", "future", None),
            (3, 1, text + "negation", None, None, None),
            (2, 1, None, b"", "", None),
            (5, 1, "retired", b"x", "future", "deleted"),
            (4, 99, "unrelated", b"x", "future", None),
        ])
        expected = [dict(row) for row in conn.execute(
            f"SELECT * FROM {table} WHERE raw_turn_id IN (2,1,2) AND deleted_at IS NULL ORDER BY raw_turn_id,id")]
        statements = []
        conn.set_trace_callback(statements.append)
        actual = report.rows_by_raw_id(conn, table, [2, 1, 2])
        assert actual == expected
        selects = [s for s in statements if s.lstrip().upper().startswith("SELECT") and f"FROM {table}" in s]
        assert selects and "*" not in selects[0], "Membership must not read the wide payload."
        assert any("WHERE id IN" in s for s in selects[1:])


def test_empty_membership_does_not_fetch_any_wide_payload():
    with make_conn() as conn:
        statements = []
        conn.set_trace_callback(statements.append)
        assert report.rows_by_raw_id(conn, "rag_chunks", [999]) == []
        assert not any("SELECT *" in s for s in statements), "No matching IDs means no wide lookup."


def test_empty_input_does_not_open_transaction_or_query():
    with make_conn() as conn:
        conn.commit()
        statements = []
        conn.set_trace_callback(statements.append)
        assert report.rows_by_raw_id(conn, "rag_chunks", []) == []
        assert statements == []
        assert not conn.in_transaction


def test_hydration_batches_preserve_all_matches_and_sqlite_variable_limit():
    with make_conn() as conn:
        conn.executemany("INSERT INTO rag_chunks(id,raw_turn_id,chunk_text) VALUES(?,1,?)",
                         [(n, f"full payload {n}") for n in range(200, 310)])
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 32)
        rows = report.rows_by_raw_id(conn, "rag_chunks", [1])
        assert [r["id"] for r in rows] == [100] + list(range(200, 310))
        assert rows[-1]["chunk_text"] == "full payload 309"


def test_two_phase_uses_one_snapshot_when_writer_changes_membership(tmp_path):
    db = tmp_path / "snapshot.db"
    with sqlite3.connect(db) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, chunk_text TEXT, deleted_at TEXT)")
        writer.execute("INSERT INTO rag_chunks VALUES(1,10,'before',NULL)")
        writer.commit()
        triggered = []

        class RacingConnection(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("SELECT * FROM rag_chunks WHERE id IN"):
                    writer.execute("UPDATE rag_chunks SET raw_turn_id=99, chunk_text='after', deleted_at='gone' WHERE id=1")
                    writer.commit()
                    triggered.append(True)
                return super().execute(sql, parameters)

        conn = sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, factory=RacingConnection)
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only=ON")
            rows = report.rows_by_raw_id(conn, "rag_chunks", [10])
            assert triggered, "Exercise a committed change between discovery and hydration."
            assert rows == [{"id": 1, "raw_turn_id": 10, "chunk_text": "before", "deleted_at": None}]
            assert not conn.in_transaction, "Do not retain a WAL reader after the report."
        finally:
            conn.close()


def test_hydration_failure_releases_only_owned_read_transaction():
    class FailingConnection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            if sql.startswith("SELECT * FROM rag_chunks WHERE id IN"):
                raise sqlite3.OperationalError("injected hydration failure")
            return super().execute(sql, parameters)

    conn = sqlite3.connect(":memory:", factory=FailingConnection)
    try:
        conn.row_factory = sqlite3.Row
        conn.executescript("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY,raw_turn_id INTEGER,deleted_at TEXT); INSERT INTO rag_chunks VALUES(1,1,NULL);")
        with pytest.raises(sqlite3.OperationalError, match="injected hydration"):
            report.rows_by_raw_id(conn, "rag_chunks", [1])
        assert not conn.in_transaction
        conn.execute("BEGIN")
        with pytest.raises(sqlite3.OperationalError, match="injected hydration"):
            report.rows_by_raw_id(conn, "rag_chunks", [1])
        assert conn.in_transaction, "A helper must not rollback the caller's transaction."
    finally:
        conn.close()


def test_legacy_table_without_deleted_at_retains_rows():
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        conn.executescript("CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, vector_blob BLOB); INSERT INTO vector_chunks VALUES(1,10,x'ff');")
        assert report.rows_by_raw_id(conn, "vector_chunks", [10]) == [{"id": 1, "raw_turn_id": 10, "vector_blob": b"\xff"}]


def test_report_accounts_for_each_read_and_postprocessing_without_changing_contract():
    with make_conn() as conn:
        conn.execute("PRAGMA query_only=ON")
        result = report.build_report(conn, raw_ids=[1])
        report.validate_report_contract(result)
        expected = {"schema", "selection", "raw_rows", "distilled_points", "rag_chunks",
                    "vector_chunks", "coverage", "quality", "assemble", "validate"}
        assert expected == set(result["stage_ms"])
        assert all(v >= 0 for v in result["stage_ms"].values())
        assert abs(sum(result["stage_ms"].values()) - result["build_ms"]) <= 0.02
        assert result["rag_chunk_ids"] == [100]
        assert "negation_sensitive" in result["warnings"]


def test_schema_failure_still_accounts_for_elapsed_time():
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        result = report.build_report(conn, raw_ids=[1])
        assert result["schema_issues"]
        assert "schema" in result["stage_ms"]
        assert result["build_ms"] >= 0
