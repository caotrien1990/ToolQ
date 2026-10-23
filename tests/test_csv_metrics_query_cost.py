"""Metric joins must count entities accurately without scanning text payload pages."""
import sqlite3

import pytest
from test_scheduled_readonly_metrics import metrics  # noqa: F401


@pytest.fixture
def corpus():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, deleted_at, writer, source_path, source_type, payload);
        CREATE INDEX raw_deleted ON raw_turns(deleted_at);
        CREATE INDEX raw_writer ON raw_turns(writer);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id, verify_status, payload);
        CREATE INDEX point_raw ON distilled_points(raw_turn_id);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, raw_turn_id, point_id, payload);
        CREATE INDEX chunk_raw ON rag_chunks(raw_turn_id);
        CREATE INDEX chunk_point ON rag_chunks(point_id);
        CREATE TABLE vector_chunks_semantic(chunk_id, embedding);
        CREATE INDEX vector_chunk ON vector_chunks_semantic(chunk_id);
        CREATE TABLE zone_index(raw_turn_id, zone);
        CREATE INDEX zone_raw ON zone_index(raw_turn_id,zone);
        INSERT INTO raw_turns VALUES(1,NULL,'A','one','text','large'),(2,'deleted','B','two','text','large');
        INSERT INTO distilled_points VALUES(10,1,'verified','large'),(11,999,'pending','large'),
                                            (12,999,NULL,'large'),(13,NULL,'verified','large');
        INSERT INTO rag_chunks VALUES(20,1,10,'large'),(21,999,999,'large'),
                                     (22,999,999,'large'),(23,NULL,NULL,'large');
        INSERT INTO vector_chunks_semantic VALUES(20,'large'),(20,'other-model'),(21,'large'),
                                                 (999,'orphan'),(999,'orphan-other-model'),(NULL,'unknown');
        INSERT INTO zone_index VALUES(1,'Z1'),(2,'Z2'),(999,'Z3');
    """)
    yield conn
    conn.close()


def test_coverage_counts_unique_existing_chunks_and_preserves_nulls(metrics, corpus):
    mod, _, _ = metrics
    result = mod.collect_coverage(corpus)
    assert result["_vector_chunks"] == 2
    assert result["_total_chunks"] == 4 and result["vector_pct"] == 50
    assert result["_verified_points"] == 2 and result["verify_pct"] == 50


def test_orphan_metrics_count_rows_not_distinct_missing_parents(metrics, corpus):
    mod, _, _ = metrics
    assert mod.collect_orphans(corpus) == {
        "point_to_raw": 2, "chunk_to_point": 2, "chunk_to_raw": 2, "vector_to_chunk": 2}


def test_dimensions_exclude_deleted_and_missing_raws(metrics, corpus):
    mod, _, _ = metrics
    result = mod.collect_dimensions(corpus)
    assert result["zones"] == [{"zone": "Z1", "raw_turns": 1}]
    assert result["source_breakdown"] == [{"source": "A", "raw_turns": 1}]


def test_key_only_joins_use_covering_indexes(metrics, corpus):
    mod, _, _ = metrics
    statements = []
    corpus.set_trace_callback(statements.append)
    mod.collect_coverage(corpus)
    mod.collect_dimensions(corpus)
    mod.collect_orphans(corpus)
    corpus.set_trace_callback(None)
    joins = [q for q in statements if "MATERIALIZED" in q]
    assert len(joins) == 6
    for query in joins:
        plan = [r[3] for r in corpus.execute("EXPLAIN QUERY PLAN " + query)]
        assert any("COVERING INDEX" in p for p in plan), plan
        assert not any(p in ("SCAN rag_chunks", "SCAN raw_turns", "SCAN distilled_points") for p in plan), plan
