# pyright: reportOptionalMemberAccess=false
"""Prove background work releases SQLite before slow I/O and preserves live sources."""
import io
import json
import os
import sqlite3
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_qnight_p2_p4_regressions import _create_db, _insert_point, dedup
from test_folder_watcher_regressions import create_db, load_watcher


@pytest.fixture
def dedup_db(tmp_path):
    db = tmp_path / "dedup.db"
    _create_db(db)
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE writer_probe(value INTEGER)")
    for pid, point in [(4, "apple orange pear grape"), (3, "apple orange pear grape"),
                       (2, "tiger lion bear wolf"), (1, "tiger lion bear fox")]:
        _insert_point(conn, pid, point=point)
    conn.commit()
    yield db, conn
    conn.close()


def process(conn, ids, no_llm=False, **job_fields):
    job = SimpleNamespace(log=lambda _: None, **job_fields)
    return dedup.make_process_fn("http://unused", {"c": ids}, no_llm, job)(conn, "c")


def test_other_writer_progresses_during_second_dedup_group(dedup_db, monkeypatch):
    db, conn = dedup_db
    calls = []
    def model(*a, **kw):
        with sqlite3.connect(db, timeout=0) as other:
            other.execute("INSERT INTO writer_probe VALUES(1)")
        calls.append(1)
        return True
    monkeypatch.setattr(dedup, "llm_same", model)
    candidates, _ = process(conn, [4, 3, 2, 1])
    assert calls and len(candidates) == 2
    assert conn.execute("SELECT COUNT(*) FROM writer_probe").fetchone()[0] == 1


def test_source_changed_during_model_is_not_queued_from_stale_snapshot(dedup_db, monkeypatch):
    db, conn = dedup_db
    def model(*a, **kw):
        with sqlite3.connect(db, timeout=0) as other:
            other.execute("UPDATE distilled_points SET point='different fact' WHERE id=1")
        return True
    monkeypatch.setattr(dedup, "llm_same", model)
    candidates, stats = process(conn, [2, 1])
    assert candidates == []
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 0
    assert stats["stale_groups"] == 1


@pytest.mark.parametrize("tags", ['"abc"', '{"wrong":1}', '[12,"good",null]'])
def test_merge_tags_cannot_be_characters_or_nontext(dedup_db, tags):
    _, conn = dedup_db
    conn.execute("UPDATE distilled_points SET tags=? WHERE id=4", (tags,))
    conn.commit()
    candidates, _ = process(conn, [4, 3], no_llm=True)
    assert len(candidates) == 1
    payload = json.loads(conn.execute("SELECT payload_json FROM review_queue").fetchone()[0])
    assert payload["merged_tags"] == (["good"] if tags.startswith("[") else [])


def test_pause_inside_cluster_publishes_no_partial_candidates(dedup_db):
    _, conn = dedup_db
    candidates, stats = process(conn, [4, 3], no_llm=True, cap_reached=lambda: True)
    assert candidates == []
    # Discarding `staged` here is the DESIGN, not a lost-work bug: nothing has been
    # published yet, and half a cluster must never reach review_queue. What the cap
    # stop owes the caller is the contract key clm_qnight_common.run_clusters (:858)
    # reads -- stopped_by_cap -- so the loop breaks instead of counting this
    # zero-work cluster as completed.
    assert stats["stopped_by_cap"] is True


@pytest.mark.parametrize("answer", [None, {}, "not sure", "YES or NO"])
def test_dedup_ambiguous_answer_fails_loud(monkeypatch, answer):
    monkeypatch.setattr(dedup, "require_local", lambda *a, **kw: {})
    body = json.dumps({"choices": [{"message": {"content": answer}}]}).encode()
    monkeypatch.setattr(dedup._u, "urlopen", lambda *a, **kw: io.BytesIO(body))
    with pytest.raises((ValueError, RuntimeError), match="DEDUP_RESPONSE_INVALID"):
        dedup.llm_same("http://unused", "a", "b")


def test_dedup_response_is_closed(monkeypatch):
    monkeypatch.setattr(dedup, "require_local", lambda *a, **kw: {})
    response = io.BytesIO(b'{"choices":[{"message":{"content":"YES"}}]}')
    monkeypatch.setattr(dedup._u, "urlopen", lambda *a, **kw: response)
    assert dedup.llm_same("http://unused", "a", "b")
    assert response.closed


def test_dedup_retry_respects_total_time_budget(monkeypatch):
    monkeypatch.setattr(dedup, "require_local", lambda *a, **kw: {})
    clock = [0.0]
    calls = []
    monkeypatch.setattr(dedup.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(dedup.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    def timeout(*a, **kw):
        calls.append(kw["timeout"])
        clock[0] += kw["timeout"]
        raise TimeoutError("elapsed")
    monkeypatch.setattr(dedup._u, "urlopen", timeout)
    with pytest.raises((TimeoutError, RuntimeError)):
        dedup.llm_same("http://unused", "a", "b", timeout=2)
    assert clock[0] <= 2
    assert len(calls) == 1


@pytest.fixture
def watcher_case(tmp_path, monkeypatch):
    watcher = load_watcher()
    db = tmp_path / "watcher.db"
    conn = create_db(db)
    root = tmp_path / "sources"
    root.mkdir()
    conn.execute("CREATE TABLE writer_probe(value INTEGER)")
    conn.commit()
    monkeypatch.setattr(watcher, "run_maintenance_purges", lambda _: {})
    monkeypatch.setattr(watcher, "_budget_exhausted", lambda: False)
    row = (str(root), str(db), "Z1", "docs", 1, None, "2026-01-01", None)
    yield watcher, conn, db, root, row
    conn.close()


def test_schema_write_does_not_lock_out_writer_during_inventory(watcher_case, monkeypatch):
    watcher, conn, db, root, row = watcher_case
    monkeypatch.setattr(watcher, "ensure_schema", lambda c: c.execute("INSERT INTO writer_probe VALUES(1)"))
    calls = []
    def walk(*a, **kw):
        with sqlite3.connect(db, timeout=0) as other:
            other.execute("INSERT INTO writer_probe VALUES(2)")
        calls.append(1)
        return iter(())
    monkeypatch.setattr(watcher, "walk_files", walk)
    result = watcher.watch_folder(conn, row, False, main_db_path=db)
    assert result["errors"] == []
    assert calls == [1]


def test_watcher_ttl_keeps_policy_filtered_sources(watcher_case, monkeypatch):
    watcher, conn, db, root, row = watcher_case
    monkeypatch.setattr(watcher, "ensure_schema", lambda _: None)
    skipped = str(root / "large.pdf")
    def walk(*a, filtered_out=None, **kw):
        filtered_out.add(skipped)
        return iter(())
    seen = []
    monkeypatch.setattr(watcher, "walk_files", walk)
    monkeypatch.setattr(watcher, "apply_ttl", lambda c, z, p, t, present, subzone=None: seen.append(present) or 0)
    row = (*row[:5], 24, *row[6:])
    result = watcher.watch_folder(conn, row, False, main_db_path=db)
    assert result["errors"] == []
    assert seen == [{skipped}]


def test_watcher_vision_signature_without_live_rows_does_not_skip_decode(watcher_case, monkeypatch):
    watcher, conn, db, root, row = watcher_case
    monkeypatch.setattr(watcher, "ensure_schema", lambda _: None)
    image = str(root / "image.png")
    # WHY: a stale signature must not suppress decoding, but read guards still
    # require a stable existing source; a fictitious path tests a different gate.
    Path(image).write_bytes(b"fixtureimage")
    os.utime(image, (100.0, 100.0))
    monkeypatch.setattr(watcher, "walk_files", lambda *a, **kw: iter([(image, 100.0, 12)]))
    monkeypatch.setattr(watcher, "_source_signature_enabled", lambda: True)
    monkeypatch.setattr(watcher, "get_source_signatures", lambda *a, **kw: {image: (12, 100.0)})
    monkeypatch.setattr(watcher, "_source_unchanged", lambda *a: True)
    reads = []
    monkeypatch.setattr(watcher, "_read_file", lambda p, **kw: reads.append(p) or "image description")
    monkeypatch.setattr(watcher, "ingest_file", lambda *a, **kw: 1)
    monkeypatch.setattr(watcher, "record_source_signature", lambda *a: None)
    result = watcher.watch_folder(conn, row, False, main_db_path=db)
    assert result["errors"] == []
    assert reads == [image]
    assert result["inserted"] == 1


def test_non_recursive_watch_keeps_nested_sources(watcher_case, monkeypatch):
    watcher, conn, db, root, row = watcher_case
    monkeypatch.setattr(watcher, "ensure_schema", lambda _: None)
    nested = root / "nested"
    nested.mkdir()
    source = nested / "keep.txt"
    source.write_text("still present nested source", encoding="utf-8")
    # Settle mtime to avoid fresh-mtime guard deferral
    _old = time.time() - 3600
    os.utime(source, (_old, _old))
    first = watcher.watch_folder(conn, row, False, main_db_path=db)
    assert first["inserted"] == 1
    conn.execute("UPDATE raw_turns SET created_at='2020-01-01'")
    conn.commit()
    shallow = (*row[:4], 0, 24, *row[6:])
    result = watcher.watch_folder(conn, shallow, False, main_db_path=db)
    assert result["errors"] == []
    assert result["deleted"] == result["ttl_purged"] == 0
    assert conn.execute("SELECT deleted_at FROM raw_turns").fetchone()[0] is None


def test_ttl_root_wildcards_cannot_delete_a_sibling(watcher_case):
    watcher, conn, db, root, row = watcher_case
    selected = root / "area_%"
    outside = root / "area_x" / "other.txt"
    conn.execute("INSERT INTO raw_turns(source_path,source_type,zone,created_at,content_hash) "
                 "VALUES(?,'file','Z1','2020-01-01','unique-outside')", (str(outside),))
    conn.commit()
    assert watcher.apply_ttl(conn, "Z1", str(selected), 24, set()) == 0
    assert conn.execute("SELECT deleted_at FROM raw_turns").fetchone()[0] is None


def test_interactive_gate_is_checked_before_watcher_purge(watcher_case, monkeypatch):
    import sys
    from clm_lib import interactive_hold, runlock
    watcher, conn, db, root, row = watcher_case
    calls = []
    monkeypatch.setattr(sys, "argv", ["watcher", "--db", str(db)])
    monkeypatch.setattr(interactive_hold, "active", lambda: True)
    monkeypatch.setattr(runlock, "acquire_singleton_lock", lambda name: calls.append(name))
    assert watcher.main() == 0
    assert calls == []


def test_watcher_dry_run_does_not_create_missing_database(watcher_case):
    watcher, conn, db, root, row = watcher_case
    missing = root / "never-created.db"
    invalid = (row[0], str(missing), *row[2:])
    result = watcher.watch_folder(conn, invalid, True, main_db_path=missing)
    assert result["errors"]
    assert not missing.exists()


def test_watcher_cli_dry_run_does_not_initialize_or_refresh(watcher_case, monkeypatch):
    import sys
    watcher, conn, db, root, row = watcher_case
    calls = []
    monkeypatch.setattr(sys, "argv", ["watcher", "--db", str(db), "--dry-run"])
    monkeypatch.setattr(watcher, "ensure_schema", lambda _: calls.append("schema"))
    monkeypatch.setattr(watcher, "_refresh_tool_surface_doc", lambda: calls.append("refresh"))
    monkeypatch.setattr(watcher, "_scan_auto_zones", lambda *a, **kw: {"details": []})
    assert watcher.main() == 0
    assert calls == []


def test_watcher_cli_dry_run_missing_db_is_fail_loud(watcher_case, monkeypatch, capsys):
    import sys
    watcher, conn, db, root, row = watcher_case
    missing = root / "no-database.db"
    monkeypatch.setattr(sys, "argv", ["watcher", "--db", str(missing), "--dry-run"])
    monkeypatch.setattr(watcher, "_refresh_tool_surface_doc", lambda: None)
    assert watcher.main() == 1
    assert not missing.exists()
    assert json.loads(capsys.readouterr().out)["error_name"] == "WATCHER_DB_OPEN_FAILED"


def test_slash_form_mismatch_does_not_delete_live_file(watcher_case, monkeypatch):
    watcher, conn, db, root, row = watcher_case
    monkeypatch.setattr(watcher, "ensure_schema", lambda _: None)
    monkeypatch.setattr(watcher, "ingest_file", lambda *a, **kw: 0)
    monkeypatch.setattr(watcher, "record_source_signature", lambda *a: None)
    source = root / "keep.txt"
    source.write_text("still present slash form", encoding="utf-8")
    stored = str(source.resolve()).replace("\\", "/")
    assert stored != str(source), (stored, source)
    conn.execute(
        "INSERT INTO raw_turns(source_path,source_type,zone,created_at,content_hash,user_prompt) "
        "VALUES(?,'file','Z1','2026-01-01','slash-identity','body')",
        (stored,),
    )
    conn.commit()
    result = watcher.watch_folder(conn, row, False, main_db_path=db)
    assert result["errors"] == []
    assert result["deleted"] == 0
    assert conn.execute("SELECT deleted_at FROM raw_turns").fetchone()[0] is None


def test_dedup_deadline_keeps_writer_progress_and_retryable_cluster(dedup_db, monkeypatch, tmp_path):
    from test_qnight_common_cluster_failed import _load_common
    db, conn = dedup_db
    qc = _load_common()
    ledger, queue = tmp_path / "nightly" / "ledger", tmp_path / "nightly" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    job = qc.QNightJob("dedup", db=str(db), ledger=ledger, queue=queue)
    seen_stats = {}
    def deadline(*a, **kw):
        with sqlite3.connect(db, timeout=0) as other:
            other.execute("INSERT INTO writer_probe VALUES(7)")
        raise TimeoutError("DEDUP_REQUEST_DEADLINE")
    monkeypatch.setattr(dedup, "llm_same", deadline)
    real_process = dedup.make_process_fn("http://unused", {"bad": [2, 1], "later": [4, 3]}, False, job)
    def wrapped(c, cid):
        candidates, stats = real_process(c, cid)
        seen_stats[cid] = stats
        return candidates, stats
    try:
        result = job.run_clusters(["bad", "later"], wrapped, track_processed=True)
        assert not result["ok"] and result["error_name"] == "CLUSTER_FAILURES", result
        assert seen_stats["bad"]["retryable"] is True
        assert "TimeoutError" in seen_stats["bad"]["cluster_failed"]
        assert "DEDUP_REQUEST_DEADLINE" in seen_stats["bad"]["cluster_failed"]
        assert "later" in seen_stats and result["candidates"] == 1
        assert conn.execute("SELECT value FROM writer_probe").fetchall()[0][0] == 7
        marked = [json.loads(line)["cluster_id"] for line in Path(job.processed_path).read_text(encoding="utf-8").splitlines()]
        assert "bad" not in marked and "later" in marked
        monkeypatch.setattr(dedup, "llm_same", lambda *a, **kw: True)
        retried = job.run_clusters(["bad"], real_process, track_processed=True)
        assert retried["ok"] and retried["candidates"] >= 1, retried
    finally:
        job.cleanup(release_after=False)


def test_reentering_run_clusters_on_one_job_is_not_contention(dedup_db, monkeypatch, tmp_path):
    """A job re-entering run_clusters already owns the flag; that is not a race.

    Pinned because the yield it used to raise -- claim_flag_failed "owner live,
    unknown, or replaced" -- was the process blaming ITSELF: the staleness probe reads
    owner == os.getpid() with a matching create_time and correctly answers "not
    stale", which the caller could only read as "somebody else holds it".
    run_clusters publishes no one-shot constraint, so the call was legitimate and the
    diagnostic was the defect.
    """
    from test_qnight_common_cluster_failed import _load_common
    db, _conn = dedup_db
    qc = _load_common()
    ledger, queue = tmp_path / "nightly" / "ledger", tmp_path / "nightly" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    job = qc.QNightJob("dedup", db=str(db), ledger=ledger, queue=queue)
    monkeypatch.setattr(dedup, "llm_same", lambda *a, **kw: True)
    process = dedup.make_process_fn("http://unused", {"bad": [2, 1]}, False, job)
    try:
        first = job.run_clusters(["bad"], process, track_processed=False)
        assert first["ok"], first
        token_after_first = job._flag_token
        second = job.run_clusters(["bad"], process, track_processed=False)
        assert second["ok"], second
        # Re-entry must NOT re-mint the claim: the flag on disk is still the one this
        # instance wrote, so rewriting it would reopen the metadata-x2 window that the
        # O_CREAT|O_EXCL claim exists to close.
        assert job._flag_token == token_after_first
        on_disk = json.loads(job.flag.read_text(encoding="utf-8"))
        assert on_disk["owner_token"] == token_after_first
    finally:
        job.cleanup(release_after=False)


def test_a_second_job_instance_in_this_pid_still_yields(dedup_db, tmp_path):
    """Self-ownership is proven by owner_token, NOT by the PID.

    If "same PID" were read as "mine", two QNightJobs in one process would both run --
    exactly the metadata-x2 incident the claim was built for. A second instance mints a
    different uuid, so it must still yield.
    """
    from test_qnight_common_cluster_failed import _load_common
    db, _conn = dedup_db
    qc = _load_common()
    ledger, queue = tmp_path / "nightly" / "ledger", tmp_path / "nightly" / "queue"
    ledger.mkdir(parents=True)
    queue.mkdir(parents=True)
    first = qc.QNightJob("dedup", db=str(db), ledger=ledger, queue=queue)
    second = qc.QNightJob("dedup", db=str(db), ledger=ledger, queue=queue)

    def noop(_conn, _cid):
        return [], {"merges": 0}

    try:
        assert first.run_clusters(["bad"], noop, track_processed=False)["ok"]
        with pytest.raises(qc.QNightYielded) as caught:
            second.run_clusters(["bad"], noop, track_processed=False)
        assert "claim_flag_failed" in str(caught.value)
    finally:
        first.cleanup(release_after=False)
