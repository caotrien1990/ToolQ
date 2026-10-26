"""WHY: writer contention preserves committed progress and remains deferred across CLI boundaries."""
import json
import sqlite3
import sys
from types import SimpleNamespace

import numpy as np
import pytest

from clm_lib.writer_admission import WriterBusy
from test_qnight_runner_p5_regressions import runner, semantic, _seed_lineage, _prepare_runner_main


@pytest.mark.parametrize("exc,expected_rc", [(WriterBusy("WRITER_ADMISSION_BUSY"), 75),
                                           (sqlite3.OperationalError("database is locked"), 75),
                                           (ValueError("corrupt vector"), 1)])
def test_embed_cli_preserves_admission_outcome(monkeypatch, tmp_path, capsys, exc, expected_rc):
    monkeypatch.setattr(semantic, "_acquire_embed_slot", lambda **kw: (tmp_path / "flag", ""))
    released = []
    monkeypatch.setattr(semantic, "_release_embed_slot", released.append)
    def blocked(*a, **kw):
        raise exc
    monkeypatch.setattr(semantic, "_connect_embed_db", blocked)
    rc = semantic.main(["--db", str(tmp_path / "test.db"), "--index", "--apply"])
    payload = json.loads(capsys.readouterr().out)
    assert rc == expected_rc
    assert released == [tmp_path / "flag"]
    if expected_rc == 75:
        assert payload["deferred"] and payload["retryable"]
        assert payload["error_name"] == "WRITER_BUSY"
        assert payload["remaining"] is None and payload["drained"] is False
    else:
        assert payload["error"] == "SEMANTIC_EMBED_FAILED"


def test_embed_row_busy_preserves_progress_not_model_error(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    semantic.ensure_table(conn)
    _seed_lineage(conn, point_text="fact", observation_count=1, salt="busy")
    conn.commit()
    monkeypatch.setattr(semantic, "embed_text", lambda *a: np.ones(1024, dtype=np.float32))
    monkeypatch.setattr(semantic, "_park_if_interactive_hold", lambda *a, **kw: False)
    from clm_lib import interactive_hold
    monkeypatch.setattr(interactive_hold, "active", lambda *a: False)
    monkeypatch.setattr(semantic, "_yield_if_interactive_hold", lambda: None)
    monkeypatch.setattr(semantic.time, "sleep", lambda _: None)
    original = semantic._exec_busy
    def write_busy(c, sql, *a, **kw):
        if "SELECT rc.point_id, rc.chunk_text" in sql:
            raise WriterBusy("INTERACTIVE_READER_ACTIVE")
        return original(c, sql, *a, **kw)
    monkeypatch.setattr(semantic, "_exec_busy", write_busy)
    try:
        result = semantic.index(conn, apply=True)
        assert result["errors"] == 0
        assert result["deferred"] and result["error_name"] == "WRITER_BUSY"
        assert result["remaining"] == 1 and result["inserted"] == 0
        assert not conn.in_transaction
    finally:
        conn.close()


def test_runner_keeps_p5_deferred_payload_with_committed_rows(monkeypatch):
    payload = {"ok": False, "deferred": True, "retryable": True, "error_name": "WRITER_BUSY",
               "reason": "INTERACTIVE_READER_ACTIVE", "errors": 0, "pending_total": 12,
               "remaining": 7, "inserted": 5, "incomplete": True, "drained": False}
    monkeypatch.setattr(runner, "_semantic_python", lambda: sys.executable)
    monkeypatch.setattr(runner.subprocess, "run",
                        lambda *a, **kw: SimpleNamespace(returncode=75, stdout=json.dumps(payload), stderr=""))
    result = runner._embed_pending("fixture.db", budget_sec=301)
    assert result["deferred"] and result["inserted"] == 5
    assert "error" not in result, "do not manufacture embed_failed for a typed deferral"


def test_deferred_p5_finishes_pass_as_partial_not_failed(monkeypatch, tmp_path, capsys):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "fixture")
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda *a, **kw: 0.)
    monkeypatch.setattr(runner, "_embed_pending", lambda *a, **kw: {
        "ok": False, "deferred": True, "retryable": True, "error_name": "WRITER_BUSY",
        "reason": "INTERACTIVE_READER_ACTIVE", "inserted": 5, "errors": 0,
        "incomplete": True, "drained": False})
    assert runner.main() == 75
    payload = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert "p5_embed" not in payload["done"]
    assert payload["deferred_phases"][-1]["phase"] == "p5_embed"
