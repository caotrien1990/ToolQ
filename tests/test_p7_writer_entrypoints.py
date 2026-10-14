"""WHY: every CLI writer must honor the same per-database slot and reader lease."""
import importlib
import sqlite3
import sys
import time

import pytest

from clm_lib import interactive_hold as hold
from clm_lib import writer_admission as admission


@pytest.mark.parametrize("entry", ["dedup_meta", "candidate", "review", "feedback", "precision"])
@pytest.mark.parametrize("blocker", ["lease", "slot", None], ids=["lease", "slot", "unblocked"])
def test_cli_writer_cannot_bypass_admission(tmp_path, monkeypatch, entry, blocker):
    db = tmp_path / "writer.db"
    with sqlite3.connect(db) as setup:
        setup.execute("CREATE TABLE sample (id INTEGER)")
        setup.execute("CREATE TABLE qs_precision_cursor (corpus_key TEXT, after_id INTEGER)")
    factory = admission.connect_writer

    def bounded(*args, **kwargs):
        kwargs["timeout"] = .05
        return factory(*args, **kwargs)

    monkeypatch.setattr(admission, "connect_writer", bounded)

    def mutate(conn, *args, **kwargs):
        conn.execute("INSERT INTO sample VALUES (1)")
        conn.commit()
        return {"shadow_rows_written": 1}

    if entry == "dedup_meta":
        module = importlib.import_module("clm_d3_dedup_meta")

        def invoke_dedup():
            conn = module.open_db(str(db), readonly=False)
            try:
                mutate(conn)
            finally:
                conn.close()
        invoke = invoke_dedup
    elif entry == "feedback":
        module = importlib.import_module("clm_qwen_feedback")

        def invoke_feedback():
            conn = module.connect(db)
            try:
                assert conn.row_factory is sqlite3.Row
                mutate(conn)
            finally:
                conn.close()
        invoke = invoke_feedback
    elif entry == "candidate":
        module = importlib.import_module("clm_guardrail_candidate_loop")
        monkeypatch.setattr(sys, "argv", ["candidate", "--db", str(db), "--write", "--json-out", ""])
        monkeypatch.setattr(module, "init_table", mutate)
        monkeypatch.setattr(module, "query_digests", lambda *args: [])
        invoke = module.main
    elif entry == "review":
        module = importlib.import_module("clm_guardrail_review_packet")
        monkeypatch.setattr(sys, "argv", ["review", "--db", str(db), "--write", "--no-files"])
        monkeypatch.setattr(module, "generate", lambda *args: {
            "candidates_seen": 0, "packets_generated": 0, "skipped": 0,
            "dropped_by_limit": 0, "risk_counts": {}, "skip_counts": {}})
        monkeypatch.setattr(module, "write_shadow_table", mutate)
        invoke = module.main
    else:
        module = importlib.import_module("clm_lib.qs_precision")
        source = tmp_path / "source.db"
        sqlite3.connect(source).close()
        monkeypatch.setattr(module, "scan_page", lambda *args, **kwargs: [])
        monkeypatch.setattr(module, "enqueue_page", mutate)
        def invoke_precision():
            return module.run_candidate_page(source, db)

        invoke = invoke_precision
    slot = admission._Slot(db)
    hid = None
    if blocker == "lease":
        hid = hold.hold("query", admission.gate_path(db))
    elif blocker == "slot":
        slot.acquire(time.monotonic() + 1)
    try:
        if blocker:
            expected = "INTERACTIVE_READER_ACTIVE" if blocker == "lease" else "WRITER_ADMISSION_BUSY"
            with pytest.raises(admission.WriterBusy, match=expected):
                invoke()
        else:
            invoke()
        with sqlite3.connect(db) as check:
            assert check.execute("SELECT count(*) FROM sample").fetchone()[0] == (0 if blocker else 1)
    finally:
        if hid:
            hold.release(hid, admission.gate_path(db))
        elif blocker == "slot":
            slot.release()
    # Failure and success must both close the connection and release admission.
    slot.acquire(time.monotonic() + .1)
    slot.release()


def test_dedup_readonly_stays_readonly_during_lease(tmp_path):
    from clm_d3_dedup_meta import open_db
    db = tmp_path / "readonly.db"
    sqlite3.connect(db).close()
    hid = hold.hold("query", admission.gate_path(db))
    try:
        with open_db(str(db), readonly=True) as conn:
            assert conn.execute("SELECT 1").fetchone() == (1,)
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                conn.execute("CREATE TABLE forbidden (id INTEGER)")
    finally:
        hold.release(hid, admission.gate_path(db))
