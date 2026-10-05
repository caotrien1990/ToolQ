"""B28a L1: ONE rule quotes a SQL identifier, and these six modules use it.

#209 moved identifier quoting into clm_lib.sql_identifiers, but six modules kept
their own spelling. Four of those never doubled an embedded double quote, so an
introspected name carrying one silently closed the quoted identifier: the
PRAGMA/ALTER then addressed a DIFFERENT object, or raised, depending on where
the stray quote fell. These tests use a name only a correct quoter survives, so
a module that goes back to its own copy fails here however it is spelled.
"""
from __future__ import annotations

import importlib
import sqlite3

import pytest
from clm_lib.sql_identifiers import quote_ident

ODD = 'we"ird'  # one embedded double quote: the shape every private copy missed


def _table(name: str) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute(f"CREATE TABLE {quote_ident(name)}(id INTEGER PRIMARY KEY, payload TEXT)")
    return conn


def test_quote_ident_doubles_an_embedded_quote():
    # The positive control for every case below: without the doubling the
    # identifier ends early and the rest of the name leaks into the statement.
    assert quote_ident(ODD) == '"we""ird"'
    with pytest.raises(ValueError):
        quote_ident("a\x00b")


def test_fts_integrity_table_columns_reads_the_odd_table():
    import clm_fts_integrity_verify as mod

    conn = _table(ODD)
    assert mod.table_columns(conn, ODD) == {"id", "payload"}


def test_zone_migration_table_columns_reads_the_odd_table():
    import clm_zone_migration as mod

    conn = _table(ODD)
    assert mod._table_columns(conn, ODD) == {"id", "payload"}


def test_qs_precision_columns_reads_the_odd_table():
    from clm_lib import qs_precision

    conn = _table(ODD)
    assert qs_precision.columns(conn, ODD) == {"id", "payload"}


def test_ensure_schema_adds_a_column_whose_name_needs_quoting(monkeypatch):
    from clm_lib import schema

    conn = sqlite3.connect(":memory:")
    schema.ensure_schema(conn)
    monkeypatch.setitem(schema.COLUMNS, "raw_turns", {ODD: "TEXT"})
    schema.ensure_schema(conn)
    assert ODD in {str(row[1]) for row in conn.execute("PRAGMA table_info(raw_turns)")}


@pytest.mark.parametrize(
    "module_name, attribute",
    [("clm_lib.multimodal_triage", "IMAGE_COLUMNS"),
     ("clm_lib.symbol_chunker", "RAG_CHUNK_SYMBOL_COLUMNS")],
)
def test_apply_columns_adds_a_quoting_column(monkeypatch, module_name, attribute):
    module = importlib.import_module(module_name)
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY)")
    monkeypatch.setattr(module, attribute, {ODD: "TEXT"})
    module.apply_columns(conn)
    assert ODD in {str(row[1]) for row in conn.execute("PRAGMA table_info(rag_chunks)")}


def test_migrate_raw_writer_a_keeps_no_private_quoter():
    import clm_migrate_raw_writer_A as mod

    assert not hasattr(mod, "_quote_identifier"), "a second quoting rule is back"
    assert mod.quote_ident is quote_ident


def test_migrate_raw_writer_a_quotes_the_temp_table_through_one_rule():
    import clm_migrate_raw_writer_A as mod

    schema = (
        'CREATE TABLE "raw_turns" (id INTEGER PRIMARY KEY, '
        "writer TEXT NOT NULL CHECK (writer IN ('claude', 'codex')))"
    )
    create_sql, renamed = mod._checked_schema(schema, ODD)
    assert "'A'" in create_sql, "the migration still adds writer A"
    assert renamed and quote_ident(ODD) in create_sql
    conn = sqlite3.connect(":memory:")
    conn.execute(create_sql)  # only a correctly quoted name parses
    names = {str(r[0]) for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    assert names == {ODD}


def test_ensure_schema_introspects_a_table_whose_name_needs_quoting(monkeypatch):
    # The PRAGMA and the ALTER are two separate quoting sites: an odd COLUMN
    # name exercises only the ALTER, so this one pins the PRAGMA.
    from clm_lib import schema

    conn = sqlite3.connect(":memory:")
    schema.ensure_schema(conn)
    conn.execute(f"CREATE TABLE {quote_ident(ODD)}(id INTEGER PRIMARY KEY)")
    monkeypatch.setattr(schema, "COLUMNS", {ODD: {"added": "TEXT"}})
    schema.ensure_schema(conn)
    cols = {str(r[1]) for r in conn.execute(f"PRAGMA table_info({quote_ident(ODD)})")}
    assert cols == {"id", "added"}
