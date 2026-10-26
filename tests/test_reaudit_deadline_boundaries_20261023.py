"""WHY: commit and diagnostic failure must preserve the request's real outcome."""
import logging
import time
import pytest
from clm_lib import writer_admission as admission
from clm_lib import interactive_hold as hold
from test_qsleep_audit_clean_lease_ttl import lo


def test_expired_request_cannot_commit_but_can_rollback(tmp_path):
    db = tmp_path / "fixture.db"
    conn = admission.connect_writer(db)
    try:
        conn.execute("CREATE TABLE fixture(x)")
        conn.execute("INSERT INTO fixture VALUES(1)")
        with admission.writer_deadline(time.monotonic() - 1):
            with pytest.raises(admission.WriterDeadline):
                conn.commit()
            conn.rollback()
        assert conn.execute("SELECT count(*) FROM fixture").fetchone()[0] == 0
    finally:
        conn.close()


def test_yield_log_io_error_cannot_reclassify_reader_as_bad_data(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(hold, "active", lambda *a: True)
    monkeypatch.setattr(hold, "wait_clear", lambda **kw: 1.)
    def fail(*a, **kw):
        raise OSError("fixture log disk failure")
    monkeypatch.setattr(lo, "_log_event", fail)
    with caplog.at_level(logging.WARNING):
        with pytest.raises(lo.InteractiveYieldDeferred):
            lo._yield_to_interactive(tmp_path, "qremer", max_wait=1.)
    assert "interactive_yield_log_failed" in caplog.text


def test_context_manager_cannot_bypass_deadline_at_commit(tmp_path, monkeypatch):
    conn = admission.connect_writer(tmp_path / "fixture.db")
    clock = [100.]
    monkeypatch.setattr(admission.time, "monotonic", lambda: clock[0])
    try:
        conn.execute("CREATE TABLE fixture(x)")
        with admission.writer_deadline(101.):
            with pytest.raises(admission.WriterDeadline):
                with conn:
                    conn.execute("INSERT INTO fixture VALUES(1)")
                    clock[0] = 102.
        assert not conn.in_transaction
        assert conn.execute("SELECT count(*) FROM fixture").fetchone()[0] == 0
        with conn:
            conn.execute("INSERT INTO fixture VALUES(2)")
        assert conn.execute("SELECT x FROM fixture").fetchone()[0] == 2
    finally:
        conn.close()
