"""WHY: reader grace, publication races and snapshot churn must be bounded."""
import logging
import sqlite3

import pytest

from test_qnight_interactive_checkpoints import work, common, dedup  # noqa: F401
from clm_lib import interactive_hold as ih
from clm_lib import writer_admission as wa
from test_exact_snapshot_lifecycle import corpus, _wait  # noqa: F401


def test_grace_parks_after_release_without_holding_transaction(work, monkeypatch, caplog):
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", "60")
    work.publish()
    work.park(gate_path=work.gate)
    started = ih.time.time()
    clock = [started]
    real_recent = ih.recently_released
    monkeypatch.setattr(ih, "recently_released",
                        lambda path, grace_s: real_recent(path, grace_s, now=clock[0]))
    sleeps, beats = [], []
    def sleep(seconds):
        assert not work.conn.in_transaction and not work.conn.admission_owned
        sleeps.append(seconds)
        clock[0] += 30
    monkeypatch.setattr(common.time, "sleep", sleep)
    work.job.heartbeat = lambda **kw: beats.append(kw)
    caplog.set_level(logging.DEBUG)
    assert common.wait_interactive_checkpoint(work.job, work.conn, "c") is None
    assert sleeps == [1., 1.], "lease clear must retain grace without a busy-spin"
    assert beats[0]["waiting_for_interactive"] is True
    assert beats[-1]["waiting_for_interactive"] is False
    assert sum("interactive_grace_wait" in r.message for r in caplog.records) == 1


@pytest.mark.parametrize("stop", ["paused", "stopped_by_cap"])
def test_grace_obeys_manual_stop(work, monkeypatch, stop):
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", "60")
    work.publish()
    work.park(gate_path=work.gate)
    if stop == "paused":
        work.job.pause_signal.write_text("{}")
    else:
        work.job.cap_reached = lambda: True
    monkeypatch.setattr(common.time, "sleep", lambda _: pytest.fail("stop must win over grace"))
    assert common.wait_interactive_checkpoint(work.job, work.conn, "c") == stop


@pytest.mark.parametrize("reason,failures", [("SQLITE_BUSY", 3), ("INTERACTIVE_READER_ACTIVE", 1),
                                           ("SQLITE_BUSY", 20)])
def test_dedup_writer_busy_retries_publication_not_model(work, monkeypatch, reason, failures):
    monkeypatch.setenv("CLM_QNIGHT_INTERACTIVE_GRACE_S", "0")
    real_execute = wa.WriterConnection.execute
    calls, attempts, sleeps = [], [], []
    def execute(conn, sql, parameters=()):
        if conn is work.conn and sql == "BEGIN IMMEDIATE":
            attempts.append(True)
            if len(attempts) <= failures:
                raise wa.WriterBusy(reason)
        return real_execute(conn, sql, parameters)
    monkeypatch.setattr(wa.WriterConnection, "execute", execute)
    monkeypatch.setattr(dedup, "llm_same", lambda *a, **kw: calls.append(True) or True)
    monkeypatch.setattr(dedup.time, "sleep", sleeps.append)
    candidates, stats = dedup.make_process_fn("unused", {"c": [1, 2]}, False, work.job)(work.conn, "c")
    assert len(calls) == 1, "retry must preserve staged model work"
    assert len(attempts) == min(failures + 1, 20)
    if failures == 20:
        assert stats["deferred"] and stats["incomplete"] and stats["reason"] == reason
        assert candidates == []
    else:
        assert len(candidates) == 1 and not stats.get("deferred")
    assert sleeps == ([] if reason == "INTERACTIVE_READER_ACTIVE" else
                      [0.05 * (i + 1) for i in range(min(failures, 19))])


def test_ready_probe_is_cached_not_a_thread_per_request(corpus, monkeypatch):
    from clm_lib.semantic_snapshot import SnapshotManager
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_PROBE_SEC", "60")
    manager = SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert manager.ready is not None
        def unexpected_probe(_):
            raise AssertionError("ready offers must use bounded probe interval")
        monkeypatch.setattr(manager, "_connect", unexpected_probe)
        for _ in range(5):
            manager.offer(path, "bge-m3-q8").close()
            _wait(manager)
        assert manager.status == "ready"
    finally:
        manager.close()


def test_snapshot_contention_has_finite_exponential_retry(corpus, monkeypatch):
    from clm_lib import semantic_snapshot as snapshots
    manager = snapshots.SnapshotManager()
    clock = [100.]
    monkeypatch.setattr(snapshots.time, "monotonic", lambda: clock[0])
    calls = []
    def busy(_):
        calls.append(True)
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(manager, "_connect", busy)
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    try:
        for failure in range(1, 11):
            manager.offer(path, "bge-m3-q8").close()
            _wait(manager)
            assert len(calls) == failure
            expected = min(300., 5. * 2**(failure - 1))
            if failure >= 3:
                expected = 300.
            assert manager.retry_after >= clock[0] + expected
            clock[0] = manager.retry_after + .1
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert len(calls) == 11, "after cooldown a real transient fault must remain recoverable"
        assert manager.status.startswith("circuit_open:")
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert len(calls) == 11, "requests during cooldown cannot cause disk reloads"
    finally:
        manager.close()


def test_chunked_snapshot_releases_sqlite_and_aborts_churn_early(corpus, monkeypatch):
    from clm_lib import semantic_snapshot_scan as scan
    from clm_lib.semantic_snapshot import SnapshotManager
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    # More than one page: mutation at the inter-page seam must stop before page 2.
    template = corpus.execute("SELECT embedding FROM vector_chunks_semantic LIMIT 1").fetchone()[0]
    corpus.executemany("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,model_version,created_at) "
                       "VALUES(?,?,?,'bge-m3-q8','now')", [(i, 1, template) for i in range(2, 603)])
    corpus.executemany("INSERT INTO rag_chunks(id,point_id,raw_turn_id,chunk_text,created_at) VALUES(?,1,1,'x','now')",
                       [(i,) for i in range(2, 603)])
    corpus.commit()
    real_cursor = scan.snapshot_cursor
    chunks = []
    def cursor(conn, model, after_id=None, include_embedding=True):
        assert not conn.in_transaction, "chunk SELECT must not pin an outer read transaction"
        chunks.append(True)
        return real_cursor(conn, model, after_id, include_embedding)
    monkeypatch.setattr(scan, "snapshot_cursor", cursor)
    manager = SnapshotManager()
    # Throttle wait is after cursor.close: DELETE-journal writer can commit here.
    def wait(_):
        with sqlite3.connect(path, timeout=0) as writer:
            writer.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
        return False
    monkeypatch.setattr(manager.stop, "wait", wait)
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_READ_MIB_PER_SEC", "1")
    try:
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert len(chunks) == 1, "revision churn must abort before reading the remaining BLOBs"
        assert manager.ready is None and "revision_changed" in manager.status
        assert manager.building_bytes == 0
    finally:
        manager.close()


def test_snapshot_complete_keyset_pages_match_all_live_rows(corpus, monkeypatch):
    import numpy as np
    from clm_lib.semantic_snapshot import SnapshotManager
    template = corpus.execute("SELECT embedding FROM vector_chunks_semantic LIMIT 1").fetchone()[0]
    # Gaps + an invalid BLOB at a page boundary must not truncate subsequent pages.
    rows = [(i * 2, 1, template if i != 512 else b"bad") for i in range(2, 1103)]
    corpus.executemany("INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,model_version,created_at) "
                       "VALUES(?,?,?,'bge-m3-q8','now')", rows)
    corpus.executemany("INSERT INTO rag_chunks(id,point_id,raw_turn_id,created_at) VALUES(?,1,1,'now')",
                       [(r[0],) for r in rows])
    corpus.commit()
    manager = SnapshotManager()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_READ_MIB_PER_SEC", "128")
    try:
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        ready = manager.ready
        assert ready is not None, manager.status
        assert ready.count == 1101
        view = np.ndarray((ready.capacity,), np.int64, buffer=ready.shm.buf,
                          offset=ready.capacity * 1024 * 4)
        assert set(view[:ready.count]) == {1} | {r[0] for r in rows if r[2] != b"bad"}
        del view
    finally:
        manager.close()


def test_snapshot_success_resets_retry_and_reports_observed_churn(corpus, monkeypatch, caplog):
    from clm_lib import semantic_snapshot as snapshots
    manager = snapshots.SnapshotManager()
    clock = [100.]
    monkeypatch.setattr(snapshots.time, "monotonic", lambda: clock[0])
    monkeypatch.setenv("CLM_SEM_SNAPSHOT_CHURN_ALERT_PER_HOUR", "1")
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    real_connect = manager._connect
    def once(_):
        raise sqlite3.OperationalError("busy")
    monkeypatch.setattr(manager, "_connect", once)
    try:
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert manager.failures == 1
        clock[0] += 6
        monkeypatch.setattr(manager, "_connect", real_connect)
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert manager.failures == 0 and manager.last_error == "" and manager.loads == 1
        corpus.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
        corpus.commit()
        clock[0] += 6
        caplog.set_level(logging.WARNING)
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        lease = manager.offer(path, "bge-m3-q8")
        try:
            assert lease.payload["lifecycle"]["epoch_changes_last_hour"] == 1
            assert lease.payload["lifecycle"]["policy"] == "steady_state_only"
            assert manager.ready is not None and manager.ready.count == 0
            assert sum("semantic_snapshot_epoch_churn" in r.message for r in caplog.records) == 1
        finally:
            lease.close()
    finally:
        manager.close()


def test_launcher_disables_unapproved_ann_canary():
    from pathlib import Path
    import re
    source = (Path(__file__).resolve().parents[1] / "bin" / "clm_librarian_api_runner.ps1").read_text("utf-8-sig")
    settings = re.findall(r'^\$env:CLM_ANN_ENABLED\s*=\s*"([^"]+)"', source, re.M)
    assert settings == ["0"], "Task Scheduler can inherit the old Machine=1; override it explicitly"


@pytest.mark.parametrize("row_id", [0, -9223372036854775808])
def test_snapshot_first_page_keeps_all_valid_sqlite_ids(corpus, row_id):
    """WHY: SQLite INTEGER PRIMARY KEY permits zero/negative imported IDs."""
    from clm_lib.semantic_snapshot import SnapshotManager
    corpus.execute("UPDATE vector_chunks_semantic SET id=? WHERE id=1", (row_id,))
    corpus.commit()
    path = corpus.execute("PRAGMA database_list").fetchone()[2]
    manager = SnapshotManager()
    try:
        manager.offer(path, "bge-m3-q8").close()
        _wait(manager)
        assert manager.ready is not None, manager.status
        assert manager.ready.count == 1, "an exact snapshot must not silently omit a live vector"
    finally:
        manager.close()
