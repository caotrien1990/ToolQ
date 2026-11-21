"""WHY: a hold arriving inside a cluster must park at a transaction-free checkpoint."""
from __future__ import annotations
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
for folder in (ROOT / "bin", ROOT / "qsleep" / "bin"):
    if str(folder) not in sys.path:
        sys.path.insert(0, str(folder))
import clm_qnight_common as common  # noqa: E402
import clm_qtask_metadata as metadata  # noqa: E402
import clm_qtask_dedup as dedup  # noqa: E402
from clm_lib import interactive_hold as ih  # noqa: E402
from clm_lib import writer_admission as wa  # noqa: E402


@pytest.fixture
def work(tmp_path, monkeypatch):
    db = tmp_path / "work.db"
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    with sqlite3.connect(db) as setup:
        setup.executescript("""
        CREATE TABLE distilled_points(
          id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT, point TEXT,
          evidence_snippet TEXT, tags TEXT, deleted_at TEXT,
          observation_count INTEGER, confidence REAL);
        CREATE TABLE review_queue(
          queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT,
          payload_json TEXT, source_refs_json TEXT, status TEXT, ingested_at TEXT);
        """)
        setup.executemany("INSERT INTO distilled_points VALUES(?,?,?,?,?,?,NULL,1,.8)",
            [(i, i, "general", "alpha beta gamma " + tail, "evidence", "[]")
             for i, tail in enumerate(("delta", "echo", "foxtrot"), 1)])
    conn = wa.connect_writer(db, timeout=.2, writer="test.checkpoint")
    conn.row_factory = sqlite3.Row
    gate = ledger / "interactive_gate.json"
    job = SimpleNamespace(ledger=ledger, db=str(db), pause_signal=ledger / "qnight_pause.json",
                          cap_reached=lambda: False, heartbeat=lambda **kw: None,
                          log=lambda message: None)
    holders, waits = [], []

    def publish():
        holders.append(ih.hold("ask", gate))

    def park(max_wait=0., gate_path=None):
        # The actual admission slot AND SQLite transaction must already be free.
        assert gate_path is not None
        assert Path(gate_path) == gate
        assert not conn.in_transaction
        assert not conn.admission_owned
        with sqlite3.connect(db, timeout=0) as probe:
            probe.execute("BEGIN IMMEDIATE")
            probe.rollback()
        waits.append(True)
        for holder in holders:
            ih.release(holder, gate)
        holders.clear()
        return .01

    monkeypatch.setattr(common, "wait_interactive_hold", park)
    # These tests isolate active leases; grace is covered with a controlled clock.
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", "0")
    monkeypatch.delenv("DEDUP_LLM_PAIRS_MAX", raising=False)
    try:
        yield SimpleNamespace(conn=conn, gate=gate, job=job, publish=publish,
                              holders=holders, waits=waits, park=park)
    finally:
        conn.close()
        for holder in holders:
            ih.release(holder, gate)


def enriched():
    return ({"subjects": ["general-session-memory", "clau-mem/librarian"],
             "tags": ["test"], "aliases": [], "confidence": .8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": 0, "error_excerpt": ""})


def test_metadata_hold_between_records_blocks_next_model(work, monkeypatch):
    calls = []
    real_commit = wa.WriterConnection.commit

    def commit(conn):
        result = real_commit(conn)
        if conn is work.conn and len(calls) == 1 and not work.waits:
            work.publish()
        return result

    def model(*args, **kwargs):
        assert not ih.active(work.gate), "new model request started during reader hold"
        calls.append(True)
        return enriched()

    monkeypatch.setattr(wa.WriterConnection, "commit", commit)
    monkeypatch.setattr(metadata, "enrich_one", model)
    candidates, stats = metadata.make_process_fn("unused", {"c": [1, 2]}, work.job)(work.conn, "c")
    assert stats["cluster_failed"] is None
    assert len(calls) == len(candidates) == 2
    assert len(work.waits) == 1


def test_metadata_hold_during_model_preserves_result_until_write(work, monkeypatch):
    calls = []
    def model(*args, **kwargs):
        calls.append(True)
        work.publish()
        return enriched()
    monkeypatch.setattr(metadata, "enrich_one", model)
    candidates, stats = metadata.make_process_fn("unused", {"c": [1]}, work.job)(work.conn, "c")
    assert len(calls) == len(candidates) == 1
    assert stats["cluster_failed"] is None
    assert len(work.waits) == 1
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 1


def test_metadata_admission_race_retries_write_without_model_replay(work, monkeypatch):
    calls, raced = [], []
    real_execute = wa.WriterConnection.execute
    def execute(conn, sql, parameters=()):
        if conn is work.conn and sql.startswith("INSERT OR IGNORE INTO review_queue") and not raced:
            raced.append(True)
            work.publish()
        return real_execute(conn, sql, parameters)
    monkeypatch.setattr(wa.WriterConnection, "execute", execute)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **kw: calls.append(True) or enriched())
    candidates, stats = metadata.make_process_fn("unused", {"c": [1]}, work.job)(work.conn, "c")
    assert len(calls) == len(candidates) == 1
    assert not stats.get("deferred")
    assert len(work.waits) == 1


def test_dedup_hold_between_pairs_blocks_next_model(work, monkeypatch):
    calls = []
    def model(*args, **kwargs):
        assert not ih.active(work.gate), "dedup kept issuing model calls inside held cluster"
        calls.append(True)
        if len(calls) == 1:
            work.publish()
        return False
    monkeypatch.setattr(dedup, "llm_same", model)
    candidates, stats = dedup.make_process_fn("unused", {"c": [1, 2, 3]}, False, work.job)(work.conn, "c")
    assert not stats.get("cluster_failed")
    assert len(calls) == 3
    assert candidates == []
    assert len(work.waits) == 1


@pytest.mark.parametrize("stop", ["paused", "stopped_by_cap"])
def test_metadata_manual_pause_or_cap_stops_parked_work(work, monkeypatch, stop):
    calls = []
    def model(*args, **kwargs):
        calls.append(True)
        work.publish()
        if stop == "paused":
            work.job.pause_signal.write_text("{}", encoding="utf-8")
        else:
            work.job.cap_reached = lambda: True
        return enriched()
    monkeypatch.setattr(metadata, "enrich_one", model)
    candidates, stats = metadata.make_process_fn("unused", {"c": [1]}, work.job)(work.conn, "c")
    assert stats[stop] is True
    assert candidates == []
    assert len(calls) == 1
    assert not work.conn.in_transaction
    assert not work.conn.admission_owned


def test_checkpoint_never_waits_with_an_open_transaction(work):
    work.conn.execute("BEGIN IMMEDIATE")
    work.publish()
    with pytest.raises(RuntimeError, match="INTERACTIVE_WAIT_IN_TRANSACTION"):
        common.wait_interactive_checkpoint(work.job, work.conn, "c")
    assert work.waits == []


def test_dedup_hold_before_publication_waits_without_open_transaction(work, monkeypatch):
    monkeypatch.setattr(dedup, "llm_same", lambda *a, **kw: work.publish() or True)
    candidates, stats = dedup.make_process_fn("unused", {"c": [1, 2]}, False, work.job)(work.conn, "c")
    assert not stats.get("deferred")
    assert len(candidates) == 1
    assert len(work.waits) == 1


def test_metadata_real_thread_parks_and_resumes_after_reader_release(work, monkeypatch):
    """WHY: a real reader fence must coexist with a parked mid-cluster writer."""
    import threading
    from concurrent.futures import ThreadPoolExecutor

    entered, finish_model, parked = threading.Event(), threading.Event(), threading.Event()
    calls = []
    job = work.job
    job.heartbeat = lambda **kw: parked.set() if kw.get("waiting_for_interactive") else None
    monkeypatch.setattr(common, "wait_interactive_hold",
                        lambda max_wait=0., gate_path=None:
                        ih.wait_clear(path=gate_path, max_wait=max_wait))
    monkeypatch.setenv("CLM_INTERACTIVE_HOLD_POLL_SEC", "0.05")

    def model(*args, **kwargs):
        calls.append(True)
        assert not ih.active(work.gate)
        if len(calls) == 1:
            entered.set()
            assert finish_model.wait(5), "reader test never released the model stub"
        return enriched()

    def worker():
        conn = wa.connect_writer(job.db, timeout=.5, writer="test.real_checkpoint")
        conn.row_factory = sqlite3.Row
        try:
            return metadata.make_process_fn("unused", {"c": [1, 2]}, job)(conn, "c")
        finally:
            conn.close()

    monkeypatch.setattr(metadata, "enrich_one", model)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(worker)
        try:
            assert entered.wait(5)
            with ih.InteractiveHold("pre_search", path=work.gate, db_path=job.db) as reader:
                assert reader.wait_for_writer_yield(max_wait=2)["safe"]
                finish_model.set()
                assert parked.wait(5), "writer never acknowledged the mid-cluster hold"
                assert not future.done()
                assert len(calls) == 1
                assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0
            candidates, stats = future.result(timeout=5)
            assert len(candidates) == len(calls) == 2
            assert not stats.get("deferred")
        finally:
            finish_model.set()


def test_metadata_noninteractive_busy_defers_without_claiming_completion(work, monkeypatch):
    """WHY: exhausting writer admission cannot count an unpublished candidate."""
    calls = []
    real_execute = wa.WriterConnection.execute
    def execute(conn, sql, parameters=()):
        if conn is work.conn and sql.startswith("INSERT OR IGNORE INTO review_queue"):
            raise wa.WriterBusy("WRITER_ADMISSION_BUSY")
        return real_execute(conn, sql, parameters)
    monkeypatch.setattr(wa.WriterConnection, "execute", execute)
    monkeypatch.setattr(metadata.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(metadata, "enrich_one", lambda *a, **kw: calls.append(True) or enriched())
    candidates, stats = metadata.make_process_fn("unused", {"c": [1]}, work.job)(work.conn, "c")
    assert candidates == []
    assert stats["deferred"] is True
    assert stats["reason"] == "WRITER_ADMISSION_BUSY"
    assert len(calls) == 1
    assert not work.conn.in_transaction


def test_dedup_stop_during_hold_does_not_publish_or_advance_digest(work, monkeypatch):
    """WHY: a capped parked cluster must remain retryable, never recorded clean."""
    def model(*args, **kwargs):
        work.publish()
        work.job.cap_reached = lambda: True
        return True
    monkeypatch.setattr(dedup, "llm_same", model)
    candidates, stats = dedup.make_process_fn("unused", {"c": [1, 2]}, False, work.job)(work.conn, "c")
    assert candidates == []
    assert stats["stopped_by_cap"] is True
    assert not (work.job.ledger / dedup._PROGRESS_FILE).exists()
    assert work.conn.execute("SELECT count(*) FROM review_queue").fetchone()[0] == 0
