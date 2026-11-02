"""SP-3.3 stage records: /query sampler, graph3d emit, DR-3 cluster emit.

Covers the mechanisms pinned in sprints/SP-3.3-record.md (R1/R2/R3):
deterministic stride on the daily TOTAL, cap 2000/day, lazy stream
recovery, live rollover, and failure isolation of every ledger write.
"""
from __future__ import annotations

import importlib
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

from clm_lib import retrieval_deadline as wall
from clm_lib import stage_records
import clm_machine_cluster_report as cluster_mod
from clm_machine_cluster_report_test import make_conn


# ---------------------------------------------------------------- helpers

def _result(**over):
    base = {
        "ok": True,
        "result": "ok",
        "query": "hello",
        "hits": [{"id": 1}],
        "partial": False,
        "retrieval_trace": {
            "stage_ms": {"fts": 1.0},
            "channels": {"fts": 2},
            "deadline_events": [],
            "query_budget_ms": 40000,
        },
    }
    base.update(over)
    return base


def _read_rows(path: Path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _yesterday() -> str:
    return (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()


def _seed_stream(tmp_path: Path, rows) -> Path:
    path = tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    return path


@pytest.fixture
def ledger(tmp_path, monkeypatch):
    """Point the ledger at a tmp dir through CLM_SP33_LEDGER_DIR + reload."""
    target = tmp_path / "ledger"
    monkeypatch.setenv("CLM_SP33_LEDGER_DIR", str(target))
    stage_records.close_all()
    importlib.reload(stage_records)
    yield target
    monkeypatch.delenv("CLM_SP33_LEDGER_DIR", raising=False)
    stage_records.close_all()
    importlib.reload(stage_records)


# ---------------------------------------------------------------- sampler

def test_sampler_k1_records_every_call(tmp_path):
    sampler = wall._QueryTraceSampler()
    db = str(tmp_path / "librarian.db")
    for i in range(5):
        sampler.note_call(_result(), elapsed_ms=10 + i, db_path=db)
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl")
    assert [r["kind"] for r in rows] == ["header"] + ["trace"] * 5
    header = rows[0]
    assert header["k"] == 1 and header["cap"] == 2000
    assert header["prior_day_total"] == 0 and header["prior_day_total_exact"] is True
    assert header["recovered"] is False
    traces = rows[1:]
    assert [t["tally"] for t in traces] == [1, 2, 3, 4, 5]
    assert [t["recorded"] for t in traces] == [1, 2, 3, 4, 5]
    assert all(t["query_sha256"] for t in traces)
    assert sampler.tally == 5 and sampler.recorded == 5


def test_bounded_pre_search_not_counted(tmp_path, ledger, monkeypatch):
    fresh = wall._QueryTraceSampler()
    monkeypatch.setattr(wall, "_QUERY_TRACE_SAMPLER", fresh)
    monkeypatch.setattr(wall, "execute_route", lambda *a, **k: _result(hits=[]))

    def handle_pre_search(body):
        raise AssertionError("route body runs in the worker, not here")

    def handle_query(body):
        raise AssertionError("route body runs in the worker, not here")

    stream = ledger / "query_trace_records.jsonl"
    out = wall.bounded_route(handle_pre_search, "unused")({})
    assert out["ok"] is True
    assert fresh.tally == 0
    assert not stream.exists()

    out = wall.bounded_route(handle_query, "unused")({})
    assert out["ok"] is True
    assert fresh.tally == 1
    rows = _read_rows(stream)
    assert rows[-1]["kind"] == "trace" and rows[-1]["tally"] == 1


def test_stride_k3_from_prior_day(tmp_path):
    y = _yesterday()
    _seed_stream(tmp_path, [
        {"kind": "header", "date": y, "k": 1, "cap": 2000},
        {"kind": "trace", "date": y, "tally": 4001, "k": 1, "recorded": 2000, "cap_hit": False},
    ])
    sampler = wall._QueryTraceSampler()
    db = str(tmp_path / "librarian.db")
    for _ in range(7):
        sampler.note_call(_result(), elapsed_ms=5, db_path=db)
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl")
    today_rows = [r for r in rows if r.get("date") == _today()]
    header = today_rows[0]
    assert header["kind"] == "header" and header["k"] == 3
    assert header["prior_day_total"] == 4001 and header["prior_day_total_exact"] is True
    assert header["recovered"] is True
    traces = [r for r in today_rows if r["kind"] == "trace"]
    assert [t["tally"] for t in traces] == [1, 4, 7]


def test_checkpoint_line_on_non_sampled_multiple_of_25(tmp_path):
    # k=5: sampled tallies are 1,6,11,16,21,... so tally 25 is a
    # non-sampled multiple of 25 and must leave a checkpoint line.
    y = _yesterday()
    _seed_stream(tmp_path, [
        {"kind": "header", "date": y, "k": 1, "cap": 2000},
        {"kind": "trace", "date": y, "tally": 8001, "k": 1, "recorded": 2000, "cap_hit": False},
    ])
    sampler = wall._QueryTraceSampler()
    db = str(tmp_path / "librarian.db")
    for _ in range(25):
        sampler.note_call(_result(), elapsed_ms=5, db_path=db)
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl")
    today_rows = [r for r in rows if r.get("date") == _today()]
    assert today_rows[0]["k"] == 5
    traces = [r for r in today_rows if r["kind"] == "trace"]
    assert [t["tally"] for t in traces] == [1, 6, 11, 16, 21]
    tally_lines = [r for r in today_rows if r["kind"] == "tally"]
    assert len(tally_lines) == 1
    assert tally_lines[0]["tally"] == 25 and tally_lines[0]["recorded"] == 5


def test_cap_stops_records_but_tally_continues(tmp_path):
    t = _today()
    _seed_stream(tmp_path, [
        {"kind": "header", "date": t, "k": 1, "cap": 2000},
        {"kind": "trace", "date": t, "tally": 19, "k": 1, "recorded": 1999, "cap_hit": False},
    ])
    sampler = wall._QueryTraceSampler()
    db = str(tmp_path / "librarian.db")
    sampler.note_call(_result(), elapsed_ms=5, db_path=db)
    assert sampler.recorded == 2000 and sampler.cap_hit is True
    for _ in range(5):
        sampler.note_call(_result(), elapsed_ms=5, db_path=db)
    assert sampler.tally == 25 and sampler.recorded == 2000
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl")
    traces = [r for r in rows if r["kind"] == "trace"]
    assert len(traces) == 2  # seed + the one that hit the cap
    assert traces[-1]["recorded"] == 2000 and traces[-1]["cap_hit"] is True
    tally_lines = [r for r in rows if r["kind"] == "tally"]
    assert tally_lines and tally_lines[-1]["tally"] == 25


def test_recovery_restores_today_state_and_skips_torn_tail(tmp_path):
    t = _today()
    path = _seed_stream(tmp_path, [
        {"kind": "header", "date": t, "k": 2, "cap": 2000},
        {"kind": "trace", "date": t, "tally": 1, "k": 2, "recorded": 1, "cap_hit": False},
        {"kind": "trace", "date": t, "tally": 3, "k": 2, "recorded": 2, "cap_hit": False},
        {"kind": "trace", "date": t, "tally": 5, "k": 2, "recorded": 3, "cap_hit": False},
        {"kind": "tally", "date": t, "tally": 6, "k": 2, "recorded": 3},
    ])
    with open(path, "a", encoding="utf-8") as fh:
        fh.write("{\n")  # torn tail line from a crashed append
    sampler = wall._QueryTraceSampler()
    sampler.note_call(_result(), elapsed_ms=5, db_path=str(tmp_path / "librarian.db"))
    assert sampler.tally == 7 and sampler.recorded == 4 and sampler.k == 2
    assert sampler.header_written is True and sampler._recovered is True


def test_recovery_prior_day_only_sets_header(tmp_path):
    y = _yesterday()
    _seed_stream(tmp_path, [
        {"kind": "header", "date": y, "k": 1, "cap": 2000},
        {"kind": "trace", "date": y, "tally": 345, "k": 1, "recorded": 345, "cap_hit": False},
    ])
    sampler = wall._QueryTraceSampler()
    sampler.note_call(_result(), elapsed_ms=5, db_path=str(tmp_path / "librarian.db"))
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl")
    today_rows = [r for r in rows if r.get("date") == _today()]
    header = today_rows[0]
    assert header["prior_day_total"] == 345 and header["k"] == 1
    assert header["recovered"] is True


def test_rollover_starts_new_day_with_prior_total(tmp_path, monkeypatch):
    real = datetime

    class FakeDateTime(real):
        current = real(2026, 10, 30, 23, 59, tzinfo=timezone.utc)

        @classmethod
        def now(cls, tz=None):
            return cls.current

    monkeypatch.setattr(wall, "datetime", FakeDateTime)
    sampler = wall._QueryTraceSampler()
    db = str(tmp_path / "librarian.db")
    for _ in range(3):
        sampler.note_call(_result(), elapsed_ms=5, db_path=db)
    FakeDateTime.current = real(2026, 10, 31, 0, 1, tzinfo=timezone.utc)
    for _ in range(2):
        sampler.note_call(_result(), elapsed_ms=5, db_path=db)
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl")
    day2 = [r for r in rows if r.get("date") == "2026-10-31"]
    assert day2[0]["kind"] == "header" and day2[0]["prior_day_total"] == 3
    assert [r["tally"] for r in day2 if r["kind"] == "trace"] == [1, 2]
    assert sampler.tally == 2 and sampler.recorded == 2


def test_oversize_trace_is_reduced_and_write_ms_lags(tmp_path):
    big = {
        "stage_ms": {"fts": 1.0},
        "channels": {"fts": 3},
        "deadline_events": [{"stage": "x"}],
        "query_budget_ms": 40000,
        "blob": "x" * 40000,
    }
    sampler = wall._QueryTraceSampler()
    db = str(tmp_path / "librarian.db")
    sampler.note_call(_result(retrieval_trace=big), elapsed_ms=5, db_path=db)
    sampler.note_call(_result(), elapsed_ms=5, db_path=db)
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "query_trace_records.jsonl")
    traces = [r for r in rows if r["kind"] == "trace"]
    assert traces[0]["truncated"] is True
    assert traces[0]["retrieval_trace"]["deadline_events_count"] == 1
    assert "blob" not in traces[0]["retrieval_trace"]
    assert traces[0]["sampler_write_ms"] == 0.0
    assert isinstance(traces[1]["sampler_write_ms"], float)
    assert traces[1]["sampler_write_ms"] >= 0.0


# ---------------------------------------------------------------- graph emit

def test_graph_emit_and_kill_switch(ledger, monkeypatch):
    rec = {"kind": "graph3d_stage", "stage_ms": {"setup": 1.0}, "outcome": "ok"}
    assert stage_records.emit_graph_record("ignored-base", rec) is True
    rows = _read_rows(ledger / "graph_stage_records.jsonl")
    assert rows == [rec]
    monkeypatch.setenv("CLM_SP33_GRAPH_RECORDS", "0")
    stage_records.close_all()
    importlib.reload(stage_records)
    try:
        assert stage_records.emit_graph_record("ignored-base", rec) is False
        assert len(_read_rows(ledger / "graph_stage_records.jsonl")) == 1
    finally:
        monkeypatch.delenv("CLM_SP33_GRAPH_RECORDS", raising=False)
        stage_records.close_all()
        importlib.reload(stage_records)


# ---------------------------------------------------------------- cluster emit

def _fake_report(**over):
    base = {
        "cluster_id": "c1",
        "raw_ids": [1, 2],
        "build_ms": 12.5,
        "stage_ms": {"schema": 1.0, "selection": 2.0, "raw_rows": 3.0},
    }
    base.update(over)
    return base


def test_cluster_emit_full_and_early(tmp_path):
    conn = sqlite3.connect(tmp_path / "cluster.db")
    try:
        cluster_mod._emit_cluster_stage_record(_fake_report(), conn)
        early = _fake_report(cluster_id="c2", raw_ids=[], build_ms=1.0,
                               stage_ms={"schema": 1.0, "selection": 2.0, "validate": 0.5})
        cluster_mod._emit_cluster_stage_record(early, conn)
    finally:
        conn.close()
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "cluster_stage_records.jsonl")
    assert rows[0]["kind"] == "machine_cluster_stage"
    assert rows[0]["variant"] == "full" and rows[0]["raw_count"] == 2
    assert rows[0]["source"] == "builder" and rows[0]["cluster_id"] == "c1"
    assert rows[1]["variant"] == "early_schema"


def test_cluster_emit_memory_conn_skips_silently(tmp_path):
    conn = sqlite3.connect(":memory:")
    try:
        cluster_mod._emit_cluster_stage_record(_fake_report(), conn)  # no raise
    finally:
        conn.close()
    assert not (tmp_path / "qsleep").exists()


def test_cluster_build_report_end_to_end(tmp_path):
    src = make_conn()
    src.commit()  # close the fixture transaction so backup cannot stall
    dest = sqlite3.connect(tmp_path / "e2e.db")
    dest.row_factory = sqlite3.Row
    try:
        src.backup(dest)
        report = cluster_mod.build_report(dest, raw_ids=[1])
    finally:
        src.close()
        dest.close()
    assert report["stage_ms"] and report["build_ms"] is not None
    rows = _read_rows(tmp_path / "qsleep" / "ledger" / "cluster_stage_records.jsonl")
    assert rows and rows[-1]["cluster_id"] == report["cluster_id"]
    assert rows[-1]["variant"] == "full"


# ---------------------------------------------------------------- isolation

def test_ledger_path_is_a_file_is_isolated(tmp_path, monkeypatch):
    blocker = tmp_path / "blocker"
    blocker.write_text("not a dir", encoding="utf-8")
    monkeypatch.setenv("CLM_SP33_LEDGER_DIR", str(blocker))
    stage_records.close_all()
    importlib.reload(stage_records)
    try:
        sampler = wall._QueryTraceSampler()
        sampler.note_call(_result(), elapsed_ms=1, db_path=str(tmp_path / "x.db"))
        assert sampler.recorded == 0

        conn = sqlite3.connect(tmp_path / "c.db")
        try:
            cluster_mod._emit_cluster_stage_record(_fake_report(), conn)  # no raise
        finally:
            conn.close()

        fresh = wall._QueryTraceSampler()
        monkeypatch.setattr(wall, "_QUERY_TRACE_SAMPLER", fresh)
        monkeypatch.setattr(wall, "execute_route", lambda *a, **k: _result())

        def handle_query(body):
            raise AssertionError("route body runs in the worker, not here")

        out = wall.bounded_route(handle_query, "unused")({})
        assert out["ok"] is True
    finally:
        monkeypatch.delenv("CLM_SP33_LEDGER_DIR", raising=False)
        stage_records.close_all()
        importlib.reload(stage_records)
