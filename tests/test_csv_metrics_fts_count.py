"""Internal FTS count must not read every text page merely to count documents."""
import sqlite3

import pytest

from test_scheduled_readonly_metrics import metrics  # noqa: F401


def test_internal_fts_count_uses_document_index_without_content_scan(metrics):
    mod, db, out = metrics
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text)")
        conn.executemany("INSERT INTO rag_chunks_fts(rowid,chunk_text) VALUES(?,?)",
                         [(2, "one " * 500), (9, "two " * 500)])
        statements = []
        conn.set_trace_callback(statements.append)
        assert mod._table_rowcount(conn, "rag_chunks_fts") == 2
        assert any("rag_chunks_fts_docsize" in q for q in statements)
        assert not any(q.upper().startswith("SELECT COUNT(*) FROM [RAG_CHUNKS_FTS]") for q in statements)
        conn.execute("DELETE FROM rag_chunks_fts WHERE rowid=2")
        assert mod._table_rowcount(conn, "rag_chunks_fts") == 1


@pytest.mark.parametrize("mode", ["external", "columnsize_zero", "ordinary"])
def test_count_preserves_fts_semantics_without_internal_docsize(metrics, mode):
    mod, db, out = metrics
    with sqlite3.connect(db) as conn:
        if mode == "external":
            conn.execute("CREATE TABLE source(id INTEGER PRIMARY KEY, chunk_text)")
            conn.executemany("INSERT INTO source VALUES(?,?)", [(1, "one"), (2, "two")])
            conn.execute("CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text,content='source',content_rowid='id')")
            # The external content has two rows but its unbuilt FTS index has none.
        elif mode == "columnsize_zero":
            conn.execute("CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text,columnsize=0)")
            conn.executemany("INSERT INTO rag_chunks_fts VALUES(?)", [("one",), ("two",)])
        else:
            conn.execute("CREATE TABLE rag_chunks_fts(chunk_text)")
            conn.executemany("INSERT INTO rag_chunks_fts VALUES(?)", [("one",), ("two",)])
            conn.execute("CREATE TABLE rag_chunks_fts_docsize(id)")
        assert mod._table_rowcount(conn, "rag_chunks_fts") == 2
