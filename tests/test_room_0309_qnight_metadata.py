# pyright: reportArgumentType=false, reportOptionalMemberAccess=false
"""Room 0309: durable cluster completion and bounded metadata enrichment."""
import importlib.util
import json
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for path in (ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(path))


def module(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


m = module("_room_metadata", "qsleep/bin/clm_qtask_metadata.py")
c = module("_room_common", "qsleep/bin/clm_qnight_common.py")


def test_null_and_malformed_review_payload_cannot_hide_backlog(tmp_path):
    db = tmp_path / "m.db"
    with sqlite3.connect(db) as conn:
        conn.executescript("""
            CREATE TABLE distilled_points(id INTEGER, confidence REAL,tags TEXT,subject TEXT,deleted_at TEXT,verify_status TEXT);
            CREATE TABLE review_queue(candidate_type TEXT,status TEXT,payload_json TEXT);
            INSERT INTO distilled_points VALUES(1,0.5,'[]','general',NULL,NULL);
            INSERT INTO review_queue VALUES('metadata_enrich','pending','{}');
        """)
    assert m.count_metadata_remaining(str(db)) == 1
    assert m.build_clusters(str(db), 20) == {"meta-b0": [1]}
    with sqlite3.connect(db) as conn:
        conn.execute("INSERT INTO review_queue VALUES('metadata_enrich','pending','not-json')")
    assert m.count_metadata_remaining(str(db)) == 1
    assert m.build_clusters(str(db), 20) == {"meta-b0": [1]}


@pytest.mark.parametrize("detail", ['unclosed { brace', 'nested " quote } brace'])
def test_metadata_json_handles_braces_and_nested_objects(detail):
    payload = {"subjects": ["general-session-memory", "bugfix/debug"],
               "details": {"text": detail}, "tags": ["sql"], "confidence": 0.8}
    result = m._parse_enrich_json("Reasoning.\n" + json.dumps(payload))
    assert result is not None
    assert result["_obj"] == payload


def test_subjects_are_filtered_before_limiting_and_deduplicated():
    result = m._parse_enrich_json(json.dumps({
        "subjects": ["unknown", " ", "bugfix/debug", "bugfix/debug", "mcp-config"]}))
    assert result["subjects"] == ["bugfix/debug", "mcp-config"]


@pytest.mark.parametrize("confidence", [float("nan"), float("inf"), True])
def test_metadata_values_cannot_be_character_lists_or_nonfinite(monkeypatch, confidence):
    payload = {"subjects": ["bugfix/debug"], "tags": "abcdef",
               "aliases": "memory", "confidence": confidence}
    monkeypatch.setattr(m, "_fetch_with_transient_retry", lambda *a, **kw: json.dumps(payload))
    result, _diagnostics = m.enrich_one("http://unused", "invalid-old-subject", "point", "", "")
    assert result["tags"] == []
    assert result["aliases"] == []
    assert result["confidence"] == 0.6
    assert len(set(result["subjects"])) == 2
    assert all(s in m.SUBJECTS for s in result["subjects"])


@pytest.mark.parametrize("attempts", ["invalid", "0", "-20"])
def test_invalid_attempt_config_still_makes_one_bounded_request(monkeypatch, attempts):
    monkeypatch.setenv("QNIGHT_ENRICH_ATTEMPTS", attempts)
    monkeypatch.setattr(m, "_post_chat", lambda *a: '{"subjects":["bugfix/debug"]}')
    result, _diagnostics = m.enrich_one("http://unused", "", "point", "", "")
    assert result is not None


def test_transport_retries_share_one_deadline(monkeypatch):
    clock = [0.0]
    calls = []
    monkeypatch.setattr(m.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(m.time, "sleep", lambda n: clock.__setitem__(0, clock[0]+n))
    def fail(url, content, timeout):
        calls.append(timeout)
        clock[0] += timeout
        raise TimeoutError("slow service")
    monkeypatch.setattr(m, "_post_chat", fail)
    with pytest.raises(TimeoutError):
        m.enrich_one("http://unused", "", "point", "", "", timeout=2)
    assert clock[0] <= 2.01
    assert len(calls) == 1


@pytest.fixture
def job(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "other_job_running", lambda *a, **kw: None)
    monkeypatch.setattr(c, "wait_interactive_hold", lambda *a, **kw: 0)
    monkeypatch.setattr(c, "interactive_gate_active", lambda *a, **kw: False)
    j = c.QNightJob("metadata", db=str(tmp_path / "data.db"),
                   ledger=tmp_path / "qsleep" / "ledger",
                   queue=tmp_path / "qsleep" / "queue")
    with sqlite3.connect(j.db) as conn:
        conn.execute("CREATE TABLE payload(value TEXT)")
    yield j
    j.cleanup()


def test_cluster_db_commit_precedes_processed_marker(job, monkeypatch):
    original = c.mark_processed
    def checked(*a):
        with sqlite3.connect(job.db) as observer:
            assert observer.execute("SELECT value FROM payload").fetchone() == ("durable",)
        original(*a)
    monkeypatch.setattr(c, "mark_processed", checked)
    def process(conn, cid):
        conn.execute("INSERT INTO payload VALUES('durable')")
        return [{"value": "durable"}], {}
    assert job.run_clusters(["one"], process)["ok"]
    assert job._lease_key is None
    assert job._lease_rid is None


def test_interrupt_marks_terminal_progress_and_rolls_back(job):
    def process(conn, cid):
        conn.execute("INSERT INTO payload VALUES('incomplete')")
        raise KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        job.run_clusters(["one"], process)
    progress = json.loads(job.progress.read_text(encoding="utf-8"))
    assert progress["running"] is False
    assert progress["failed"] is True
    with sqlite3.connect(job.db) as observer:
        assert observer.execute("SELECT count(*) FROM payload").fetchone()[0] == 0


def test_stats_cannot_overwrite_processed_identity(tmp_path):
    output = tmp_path / "processed.jsonl"
    c.mark_processed("metadata", "actual", {"job_type": "wrong", "cluster_id": "fake"}, output)
    result = json.loads(output.read_text(encoding="utf-8"))
    assert (result["job_type"], result["cluster_id"]) == ("metadata", "actual")


def test_same_second_finals_do_not_overwrite(job, monkeypatch):
    monkeypatch.setattr(c.time, "strftime", lambda *a: "same-second")
    job.final_items = [{"first": True}]
    first = job.write_final()
    job.final_items = [{"second": True}]
    second = job.write_final()
    assert first != second
    assert json.loads(first.read_text(encoding="utf-8")) == {"first": True}


class _MetaJob:
    pause_signal = Path("unused.pause")

    def log(self, message):
        return None

    def cap_reached(self):
        return False

    def heartbeat(self, **kwargs):
        return None


def _no_pause(signal):
    return False


def _enrich_ok(*args, **kwargs):
    return ({"subjects": ["bugfix/debug", "mcp-config"],
             "tags": ["qid"], "aliases": [], "confidence": 0.8},
            {"parse_attempts": 1, "last_error": "",
             "subjects_dropped": 0, "error_excerpt": ""})


def test_same_pid_enrich_reuses_queue_id_across_milliseconds(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            point TEXT,
            evidence_snippet TEXT,
            tags TEXT,
            deleted_at TEXT
        );
        CREATE TABLE review_queue (
            queue_id TEXT PRIMARY KEY,
            cluster_id TEXT,
            candidate_type TEXT,
            payload_json TEXT,
            source_refs_json TEXT,
            status TEXT,
            ingested_at TEXT
        );
        INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags)
        VALUES(7, 70, 'general', 'point', 'evidence', '[]');
    """)
    clock = [1000.0]

    def now():
        return clock[0]

    monkeypatch.setattr(m.time, "time", now)
    monkeypatch.setattr(m, "qpause_requested", _no_pause)
    monkeypatch.setattr(m, "enrich_one", _enrich_ok)
    process = m.make_process_fn("http://unused", {"meta-b0": [7]}, _MetaJob())
    first, _stats = process(conn, "meta-b0")
    clock[0] = 1000.5
    second, more = process(conn, "meta-b0")
    rows = conn.execute("SELECT queue_id FROM review_queue ORDER BY queue_id").fetchall()
    assert len(rows) == 1
    qid = rows[0]["queue_id"]
    assert qid == "metadata_enrich__dp_7"
    assert [item["queue_id"] for item in first] == [qid]
    # S13 pinned-behavior change #2: the second call's INSERT conflicts
    # with the first call's pending row (same target) -> already_queued,
    # zero finals. The old assertion pinned the phantom (append without
    # proof of landing).
    assert [item["queue_id"] for item in second] == []
    assert more["already_queued"] == 1
    assert more["queued"] == 0
    conn.close()


# Fix-MQ 2026-09-23: the p1 predicate used to be this correlated NOT EXISTS. It
# re-scanned review_queue for every distilled_points row (0.128 s/row on the live
# DB), so build_clusters spent 54-74 min before the cap clock started and the
# watchdog SIGKILLed p1_metadata on every pass (rc=1). Kept verbatim as the
# positive control for the tests below.
_OLD_CORRELATED_PENDING = (
    "COALESCE(dp.deleted_at,'')='' "
    "AND (dp.confidence < 0.9 OR COALESCE(dp.tags,'[]')='[]' "
    "OR dp.subject IS NULL OR dp.subject='general') "
    "AND NOT EXISTS (SELECT 1 FROM review_queue rq "
    "WHERE rq.candidate_type='metadata_enrich' AND rq.status IN ('pending','applying','applied') "
    "AND CASE WHEN json_valid(rq.payload_json) "
    "THEN json_extract(rq.payload_json,'$.target_id') END = dp.id)"
)


def _pending_db(tmp_path, reviews):
    db = tmp_path / "p.db"
    with sqlite3.connect(db) as conn:
        conn.executescript("""
            CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, confidence REAL,tags TEXT,subject TEXT,deleted_at TEXT,verify_status TEXT);
            CREATE TABLE review_queue(candidate_type TEXT,status TEXT,payload_json TEXT);
        """)
        conn.executemany("INSERT INTO distilled_points VALUES(?,0.5,'[]','general',NULL,NULL)",
                         [(i,) for i in range(1, 6)])
        conn.executemany("INSERT INTO review_queue VALUES('metadata_enrich',?,?)", reviews)
    return db


def _pending_ids(db, predicate, params=()):
    with closing(sqlite3.connect(db)) as conn:
        return [r[0] for r in conn.execute(
            "SELECT dp.id FROM distilled_points dp WHERE " + predicate + " ORDER BY dp.id",
            params)]


def test_pending_rewrite_selects_exactly_what_the_correlated_form_did(tmp_path):
    """Same ids as the old predicate on every payload shape it had to survive:
    integer and TEXT target_id (dp.id's INTEGER affinity must still match "2" to
    id 2), NULL target_id and malformed JSON (neither may hide the backlog), and
    a rejected review that must NOT exclude its point."""
    db = _pending_db(tmp_path, [
        ("pending", '{"target_id": 1}'),
        ("applied", '{"target_id": "2"}'),
        ("pending", '{}'),
        ("applying", 'not-json'),
        ("rejected", '{"target_id": 4}'),
    ])
    assert _pending_ids(db, _OLD_CORRELATED_PENDING) == [3, 4, 5]
    assert _pending_ids(db, m._METADATA_PENDING, m._METADATA_PENDING_PARAMS) == [3, 4, 5]
    assert m.count_metadata_remaining(str(db)) == 3
    assert m.build_clusters(str(db), 20) == {"meta-b0": [5, 4, 3]}


def test_pending_plan_is_not_correlated(tmp_path):
    """The defect was the PLAN, not the rows: both forms select the same ids, so
    only the query plan tells them apart. The old form is the positive control,
    so a planner that stops printing CORRELATED fails here instead of passing
    silently."""
    db = _pending_db(tmp_path, [("pending", '{"target_id": 1}')])

    def plan(predicate, params=()):
        with closing(sqlite3.connect(db)) as conn:
            return " | ".join(str(r[-1]) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT dp.id FROM distilled_points dp WHERE " + predicate,
                params))

    assert "CORRELATED" in plan(_OLD_CORRELATED_PENDING)
    assert "CORRELATED" not in plan(m._METADATA_PENDING, m._METADATA_PENDING_PARAMS)


def test_resident_has_work_asks_the_same_question_as_p1(tmp_path, monkeypatch):
    """The resident kept its own copy of this predicate without the NULL guard:
    one '{}' payload put NULL into its NOT IN list, so it reported no metadata
    work while p1 still saw backlog. It must answer with p1's matcher."""
    resident = module("_room_resident", "qsleep/bin/clm_qnight_resident.py")
    monkeypatch.setattr(resident, "_log", lambda m: None)
    db = _pending_db(tmp_path, [("pending", '{}')] + [
        ("pending", '{"target_id": %d}' % i) for i in range(1, 5)])
    monkeypatch.setattr(resident, "DB", str(db))
    assert m.count_metadata_remaining(str(db)) == 1
    assert resident.has_work() is True
    with sqlite3.connect(db) as conn:
        conn.execute("INSERT INTO review_queue VALUES('metadata_enrich','applied','{\"target_id\": 5}')")
    assert m.count_metadata_remaining(str(db)) == 0
    assert resident.has_work() is False


@pytest.fixture
def cap_job(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "other_job_running", lambda *a, **kw: None)
    monkeypatch.setattr(c, "wait_interactive_hold", lambda *a, **kw: 0)
    monkeypatch.setattr(c, "interactive_gate_active", lambda *a, **kw: False)
    monkeypatch.setenv("QNIGHT_PHASE_MAX_SEC", "600")
    monkeypatch.delenv("QNIGHT_PHASE_SPAWNED_AT", raising=False)
    made = []

    def make():
        j = c.QNightJob("metadata", db=str(tmp_path / "data.db"),
                        ledger=tmp_path / "qsleep" / "ledger",
                        queue=tmp_path / "qsleep" / "queue")
        made.append(j)
        return j
    yield make
    for j in made:
        j.cleanup()


def _run_two_clusters(job):
    calls = []

    def process(conn, cid):
        calls.append(cid)
        return [], {}
    return calls, job.run_clusters(["one", "two"], process)


def test_phase_cap_counts_from_runner_spawn_not_loop_entry(cap_job, monkeypatch):
    """The watchdog's hard_deadline counts from SPAWN; the phase cap counted
    from loop entry. 700s of pre-loop work against a 600s cap left the phase
    believing it still had 600s, so the watchdog SIGKILLed it and final/cleanup
    were lost. Anchored to the spawn stamp, it must stop cleanly at the first
    cluster boundary instead."""
    monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT", repr(time.time() - 700))
    calls, result = _run_two_clusters(cap_job())
    assert calls == []
    assert result["ok"] is True
    assert result["stopped_by_cap"] is True
    assert result["clusters_left"] == 2


@pytest.mark.parametrize("stamp", [None, "garbage", "nan", "inf", "-inf", "future"])
def test_phase_cap_without_a_usable_spawn_stamp_keeps_loop_entry_clock(cap_job, monkeypatch, stamp):
    """A standalone run (no stamp) and an unusable stamp keep Fix-AAB: the cap
    counts from loop entry, so a 600s cap runs both clusters."""
    if stamp is not None:
        monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT",
                           repr(time.time() + 3600) if stamp == "future" else stamp)
    calls, result = _run_two_clusters(cap_job())
    assert calls == ["one", "two"]
    assert not result.get("stopped_by_cap")


@pytest.mark.parametrize("pre_loop", [700, None])
def test_done_log_reports_the_clock_the_cap_is_charged_on(cap_job, monkeypatch, pre_loop):
    """The cap is charged from SPAWN but DONE printed the loop time alone, so a
    cap stop read "cap=1 (0.0s)" and hid the pre-loop minutes it was for. Without
    a stamp the two clocks are one clock and must agree."""
    if pre_loop:
        monkeypatch.setenv("QNIGHT_PHASE_SPAWNED_AT", repr(time.time() - pre_loop))
    job = cap_job()
    lines = []
    monkeypatch.setattr(job, "log", lines.append)
    _run_two_clusters(job)
    done = [s for s in lines if " DONE: " in s]
    assert len(done) == 1
    loop_s, cap_s = done[0].rsplit("(", 1)[1].rstrip(")").split(", cap_clock=")
    loop_s, cap_s = float(loop_s.rstrip("s")), float(cap_s.rstrip("s"))
    assert loop_s < 60
    if pre_loop:
        assert pre_loop <= cap_s < pre_loop + 60
    else:
        assert abs(cap_s - loop_s) <= 0.1


def test_watchdog_hands_the_phase_the_stamp_its_hard_deadline_uses(monkeypatch):
    """The stamp must travel with QNIGHT_PHASE_MAX_SEC from the same spawn that
    starts hard_deadline, or the two clocks drift apart again."""
    runner = module("_room_runner", "qsleep/bin/clm_qnight_runner.py")
    seen = {}

    def fake_spawn(cmd, env=None):
        seen.update(env or {})
        raise OSError("stop before a real child")
    monkeypatch.setattr(runner, "_spawn_bounded", fake_spawn)
    t0 = time.time()
    out = runner._run_with_watchdog(["x"], "metadata", ".", hard_cap_sec=1000)
    t1 = time.time()
    assert out.startswith("err: popen_fail")
    # Cleanup gets a bounded slice; a short phase must retain execution time.
    assert seen["QNIGHT_PHASE_MAX_SEC"] == "900"
    assert t0 <= float(seen["QNIGHT_PHASE_SPAWNED_AT"]) <= t1
