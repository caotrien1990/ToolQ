"""B28a L2: a rejected/quarantine verdict hides a point on EVERY serving path.

schema.servable_point_sql is the one answer to "may this point be served?", and
clm_lib/schema.py records that the first F4 pass fixed the paths it had listed
instead of every serving SELECT of rag_chunks. Two producers were still missing:
the sparse inverted-index row fetch and the semantic live-rows read. Both served
a vector written BEFORE the verdict landed, so a quarantined point came back
through sparse and semantic retrieval while the dense path already hid it.

The same layer adds the embed accumulator that clm_lib/routes_read.py already
imports by name for the model tab; without it the tab reports "unavailable"
forever and nothing says why.
"""
from __future__ import annotations

import sqlite3

import pytest
from clm_lib.schema import ensure_schema, servable_point_sql

NOW = "2026-09-23T00:00:00+00:00"
STATUS_COLUMNS = ("verify_status", "qwen_verify_status")
NON_SERVABLE = [(c, s) for c in STATUS_COLUMNS for s in ("rejected", "quarantine")]


def _seed(conn: sqlite3.Connection) -> None:
    """One live chain raw turn -> point -> chunk, with both vector namespaces."""
    ensure_schema(conn)
    conn.execute(
        "INSERT INTO raw_turns(id, writer, session_id, source_path, content_hash, created_at)"
        " VALUES(1, 'test', 's', 'test.jsonl', 'h1', ?)", (NOW,))
    conn.execute(
        "INSERT INTO distilled_points(id, raw_turn_id, subject, point, created_at,"
        " verify_status, qwen_verify_status, vector_eligible)"
        " VALUES(1, 1, 'subj', 'the point', ?, 'ok', 'semantic_verified', 1)", (NOW,))
    conn.execute(
        "INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, subject, chunk_text,"
        " source_path, source_line_start, created_at)"
        " VALUES(7, 1, 1, 'test', 'subj', 'quarantine me later', 'test.jsonl', 1, ?)", (NOW,))
    conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id, point_id, embedding, dim,"
        " model_version, created_at) VALUES(7, 1, ?, 3, 'bge-m3-q8', ?)",
        (b"\x00" * 12, NOW))
    conn.commit()


def _hide(conn: sqlite3.Connection, column: str, status: str) -> None:
    conn.execute(f"UPDATE distilled_points SET {column}=? WHERE id=1", (status,))
    conn.commit()


def test_servable_point_sql_covers_both_status_columns():
    # Positive control: the one rule must emit a clause per status column present.
    clause = servable_point_sql(STATUS_COLUMNS)
    for column in STATUS_COLUMNS:
        assert f"dp.{column}" in clause
    assert servable_point_sql(()) == ""


@pytest.mark.parametrize("column, status", NON_SERVABLE)
def test_sparse_rows_drop_a_non_servable_point(column, status):
    from clm_lib import sparse

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _seed(conn)
    assert sorted(sparse._rows(conn, [7])) == [7], "fixture must be served first"
    _hide(conn, column, status)
    assert sparse._rows(conn, [7]) == {}


@pytest.mark.parametrize("column, status", NON_SERVABLE)
def test_semantic_live_rows_drop_a_non_servable_point(column, status):
    import clm_semantic_embed as embed

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _seed(conn)
    served = embed.select_live_semantic_rows(conn, force_refresh=True)
    assert [int(r["chunk_id"]) for r in served] == [7], "fixture must be served first"
    _hide(conn, column, status)
    hidden = embed.select_live_semantic_rows(conn, force_refresh=True)
    assert [int(r["chunk_id"]) for r in hidden] == []


def test_embed_accumulator_answers_the_keys_routes_read_reads():
    # routes_read._embed_throughput does exactly this import and reads these
    # four keys for the bge model tab; a missing name made the tab report
    # "unavailable" with no trace of the real reason.
    from clm_semantic_embed import _record_embed_stats, embed_stats_snapshot

    before = embed_stats_snapshot()
    _record_embed_stats(3, 120.0, False)
    _record_embed_stats(1, 10.0, True)
    after = embed_stats_snapshot()
    for key in ("requests", "segments", "avg_latency_ms", "uptime_s", "last_at"):
        assert key in after, key
    assert after["requests"] == before["requests"] + 2
    assert after["segments"] == before["segments"] + 3
    assert after["errors"] == before["errors"] + 1
    assert after["avg_latency_ms"] is not None and after["uptime_s"] >= 0


def test_an_error_does_not_pollute_latency_or_segments():
    # An error carries no segment count and no honest latency: counting it would
    # make the tab's average drift towards the failure path.
    from clm_semantic_embed import _record_embed_stats, embed_stats_snapshot

    before = embed_stats_snapshot()
    _record_embed_stats(99, 9999.0, True)
    after = embed_stats_snapshot()
    assert after["segments"] == before["segments"]
    assert after["latency_ms_total"] == before["latency_ms_total"]
