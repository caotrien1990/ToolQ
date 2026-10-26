"""WHY: writer contention is scheduling, not thousands of corrupt candidates."""
import json
import sqlite3
from datetime import datetime, timezone
from typing import Any
import pytest
from clm_lib.writer_admission import WriterBusy
from test_backend_data_regressions import load_module
from test_qnight_runner_p5_regressions import runner, _prepare_runner_main
from test_ws2_distill_pending import _qsleep_pass


def fixture_routes(tmp_path) -> Any:
    mod: Any = load_module("reaudit_apply_defer_routes", "clm_lib/routes_write.py")
    db = tmp_path / "review.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE review_queue(queue_id TEXT, payload_json TEXT, source_refs_json TEXT, candidate_type TEXT, status TEXT, ingested_at TEXT)")
        conn.executemany("INSERT INTO review_queue VALUES(?,?,?,?,?,?)",
                         [(str(i), "{}", "[]", "metadata_enrich", "pending", str(i)) for i in range(3)])
    mod._bind_api_globals = lambda: None
    mod._ensure_review_table = lambda c: None
    mod.connect = lambda: sqlite3.connect(db)
    mod._apply_log = lambda *a: None
    mod.HOME = tmp_path
    mod.SERVER_GENERATION = "isolated"
    mod.json, mod.datetime, mod.timezone = json, datetime, timezone
    return mod


def deferred(**extra):
    return dict(ok=False, deferred=True, retryable=True, incomplete=True,
                drained=False, error_name="WRITER_BUSY", reason="INTERACTIVE_READER_ACTIVE",
                applied=1, rejected=0, failed=0, **extra)


@pytest.mark.parametrize("raised", [False, True])
@pytest.mark.parametrize("first_failed", [False, True])
def test_apply_stops_at_busy_preserving_committed_work_and_real_errors(tmp_path, raised, first_failed):
    mod = fixture_routes(tmp_path)
    seen = []
    def apply(body):
        seen.append(body["queue_id"])
        if len(seen) == 1:
            return {"ok": False, "error_name": "BAD_CANDIDATE"} if first_failed else {"ok": True}
        if raised:
            raise WriterBusy("INTERACTIVE_READER_ACTIVE")
        return {"ok": False, "error_name": "SQLITE_BUSY"}
    mod.handle_review_apply = apply
    result = mod.handle_qjobs_apply_all({"candidate_type": "metadata_enrich", "generation": "isolated"})
    assert seen == ["0", "1"], "do not retry the same blocker for every remaining row"
    assert result.get("deferred") and result["error_name"] == "WRITER_BUSY"
    assert result["applied"] == int(not first_failed)
    assert result["failed"] == int(first_failed)
    assert result["incomplete"] and not result["drained"]
    if first_failed:
        with pytest.raises(RuntimeError):
            runner._parse_apply_result(json.dumps(result))
    else:
        assert runner._parse_apply_result(json.dumps(result)) == result


def test_table_setup_contention_is_deferred_and_connection_closed(tmp_path):
    mod = fixture_routes(tmp_path)
    conn = mod.connect()
    mod.connect = lambda: conn
    def busy(c):
        raise WriterBusy("WRITER_ADMISSION_BUSY")
    mod._ensure_review_table = busy
    result = mod.handle_qjobs_apply_all({"candidate_type": "metadata_enrich", "generation": "isolated"})
    assert result.get("deferred") and result["failed"] == result["applied"] == 0
    with pytest.raises(sqlite3.ProgrammingError):
        conn.execute("SELECT 1")


def test_parse_keeps_partial_admission_distinct_from_data_failure():
    result = deferred()
    assert runner._parse_apply_result(json.dumps(result)) == result
    for bad in (dict(result, failed=1), dict(result, error_name="BAD_CANDIDATE"),
                dict(result, failed=-1), dict(result, failed="0")):
        with pytest.raises(RuntimeError):
            runner._parse_apply_result(json.dumps(bad))


def test_drain_preserves_apply_contention(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "LEDGER", tmp_path / "ledger")
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "isolated")
    monkeypatch.setattr(runner, "_ka_post",
        lambda url, *args: json.dumps({"ok": True} if url.endswith("/review_ingest") else deferred()).encode())
    ingest, apply, paused, fault = runner._drain_published_queues(tmp_path)
    assert ingest["ok"] and apply == dict(deferred(), stage="redistill_apply")
    assert not paused and fault == "redistill_apply_deferred"


def test_preflight_apply_defer_never_charges_or_spawns_group(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    monkeypatch.setattr(runner, "_drain_published_queues",
        lambda *a: ({"ok": True}, deferred(), False, "redistill_apply_deferred"))
    result, calls, kicks, charged = _qsleep_pass(runner, monkeypatch, tmp_path, [{"ok": True}])
    assert result.get("deferred") and result["error_name"] == "WRITER_BUSY"
    assert result["errors"] == 0 and kicks == charged == [] and not result["drained"]


def test_main_preserves_apply_defer_until_next_pass(monkeypatch, tmp_path, capsys):
    _prepare_runner_main(monkeypatch, tmp_path, {"ok": True})
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "isolated")
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    original = runner._ka_post
    monkeypatch.setattr(runner, "_ka_post", lambda url, *args:
        json.dumps(deferred()).encode() if url.endswith("/qjobs/apply_all") else original(url, *args))
    assert runner.main() == 75
    result = json.loads(capsys.readouterr().out)
    assert "p1_metadata" not in result["done"]
    assert any(p["phase"] == "p1_metadata_apply" for p in result["deferred_phases"])
    assert "failed_phases" not in result

@pytest.mark.parametrize("where", ["scorer", "reject_connect", "reject_commit"])
def test_redistill_busy_keeps_pending_and_never_reports_rolled_back_rejects(tmp_path, monkeypatch, where):
    import sys
    import types
    mod = fixture_routes(tmp_path)
    db = tmp_path / "review.db"
    with sqlite3.connect(db) as conn:
        conn.execute("ALTER TABLE review_queue ADD COLUMN decided_at TEXT")
        conn.execute("ALTER TABLE review_queue ADD COLUMN decided_by TEXT")
        conn.execute("UPDATE review_queue SET candidate_type='redistill_candidate'")
    scorer = types.ModuleType("clm_lib.auto_adjudicate")
    calls = []
    def score(*args):
        calls.append(1)
        if where == "scorer":
            raise WriterBusy("WRITER_ADMISSION_BUSY")
        return {"approve": False, "reason": "unfaithful"}
    setattr(scorer, "score_redistill_candidate", score)
    monkeypatch.setitem(sys.modules, "clm_lib.auto_adjudicate", scorer)
    class CommitBusy(sqlite3.Connection):
        def commit(self):
            raise WriterBusy("WRITER_ADMISSION_BUSY")
    connections = []
    def connect():
        if len(connections) == 2 and where == "reject_connect":
            raise WriterBusy("WRITER_ADMISSION_BUSY")
        c = sqlite3.connect(db, factory=CommitBusy if len(connections) == 2 else sqlite3.Connection)
        connections.append(c)
        return c
    mod.connect = connect
    result = mod.handle_qjobs_apply_all({"candidate_type": "redistill_candidate", "generation": "isolated"})
    assert result.get("deferred") and result["failed"] == result["gated_out"] == 0
    if where == "scorer":
        assert len(calls) == 1
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT DISTINCT status FROM review_queue").fetchall() == [("pending",)]
    for c in connections:
        with pytest.raises(sqlite3.ProgrammingError):
            c.execute("SELECT 1")


def test_group_failure_is_explicit_and_preserves_partial_progress(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    result, _, _, _ = _qsleep_pass(runner, monkeypatch, tmp_path,
        [{"ok": True, "approved": 1, "cluster_id": "landed"}, {"ok": False, "error": "bad evidence"}])
    assert result["ok"] is False and result["errors"] == 1
    assert result["processed_clusters"] and result["incomplete"]
    assert result.get("error_name") == "QSLEEP_GROUP_FAILED"
    assert result.get("error") == "qsleep_group_errors"


def test_closing_drain_failure_is_not_mislabeled_as_group_error(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "interactive_gate_active", lambda: False)
    outcomes = iter([({"ok": True}, {"ok": True}, False, None),
                     ({"ok": False, "error": "disk denied"}, {}, False, "disk denied")])
    monkeypatch.setattr(runner, "_drain_published_queues", lambda *a: next(outcomes))
    result, _, _, _ = _qsleep_pass(runner, monkeypatch, tmp_path,
        [{"ok": True, "approved": 1, "cluster_id": "landed"}])
    assert result["ok"] is False and result["errors"] == 1
    assert result["processed_clusters"] == ["landed"]
    assert result.get("error_name") == "QSLEEP_DRAIN_FAILED"
    assert result["error"] == "qsleep_drain_failed"
