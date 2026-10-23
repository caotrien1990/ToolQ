"""WHY: retrieval feedback is a writer and must follow its own reader lease."""
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from clm_lib import interactive_hold as ih, routes_read as routes, store
from clm_lib.writer_admission import connect_writer
from clm_lib.schema import ensure_schema
from test_q5_retrieval_feedback import _seed_lineage


def test_feedback_waits_for_own_reader_exit_then_commits(tmp_path, monkeypatch):
    db = tmp_path / "feedback.db"
    with sqlite3.connect(db) as setup:
        setup.row_factory = sqlite3.Row
        ensure_schema(setup)
        _, point, _, chunk = _seed_lineage(setup)
    monkeypatch.setattr(store, "connect", lambda: connect_writer(db, writer="test.feedback", timeout=.2))
    submitted = []
    with ThreadPoolExecutor(max_workers=1) as executor:
        class Pool:
            def submit(self, callback):
                result = executor.submit(callback)
                submitted.append(result)
                result.result(timeout=3)
                return result
        monkeypatch.setattr(routes, "_feedback_pool", lambda: Pool())
        with ih.InteractiveHold("query", path=tmp_path / "qsleep" / "ledger" / "interactive_gate.json", db_path=db) as hold:
            assert hold.wait_for_writer_yield()["safe"]
            routes._schedule_retrieval_feedback([{"id": chunk}], "real returned hit")
            assert not submitted, "do not race the request's own SQLite reservation"
        assert len(submitted) == 1
    with sqlite3.connect(db) as check:
        assert check.execute("SELECT count(*) FROM retrieval_log WHERE point_id=?", (point,)).fetchone()[0] == 1


def test_nested_hold_defers_until_outer_release_even_on_exception(tmp_path):
    seen = []
    with pytest.raises(ValueError, match="request failed"):
        with ih.InteractiveHold(path=tmp_path / "gate.json"):
            with ih.InteractiveHold(path=tmp_path / "gate.json"):
                ih.after_reader_release(lambda: seen.append("done"))
            assert seen == []
            raise ValueError("request failed")
    assert seen == ["done"]


def test_no_reader_dispatches_immediately_and_callback_failure_isolated(tmp_path, caplog):
    seen = []
    ih.after_reader_release(lambda: seen.append("immediate"))
    with ih.InteractiveHold(path=tmp_path / "gate.json"):
        ih.after_reader_release(lambda: (_ for _ in ()).throw(RuntimeError("callback")))
        ih.after_reader_release(lambda: seen.append("later"))
    assert seen == ["immediate", "later"]
    assert "reader_release_callback_failed" in caplog.text


def test_worker_cannot_publish_feedback_that_parent_has_not_accepted(monkeypatch):
    old_record = routes._record_retrieval_feedback
    old_schedule = routes._schedule_retrieval_feedback
    try:
        routes._deadline_worker_init()
        assert routes._schedule_retrieval_feedback is not old_schedule
        assert routes._record_retrieval_feedback is not old_record
        routes._schedule_retrieval_feedback([{"id": 1}], "must not log")
    finally:
        routes._record_retrieval_feedback = old_record
        routes._schedule_retrieval_feedback = old_schedule
