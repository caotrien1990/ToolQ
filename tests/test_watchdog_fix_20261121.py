# pyright: reportAttributeAccessIssue=false, reportOptionalMemberAccess=false, reportArgumentType=false
"""WATCHDOG-FIX 2026-11-21 (claim WATCHDOG_FIX_CLAIM_OPE_20261121.md).

WHY each test exists (claim sections in brackets):

1. Incident replay [S5.1 / S4.3 / S4.6]: pass 20261121T035731 -- a 188.485s
   writer-admission wait plus a 283.9s loop overrun ended with the watchdog
   SIGKILLing a DONE p1_metadata job 16.6s after DONE; the pass recorded
   hardcap_budget_exhausted and discarded 20 clusters / 1989 candidates.
   The replay must end with the DONE result recorded. The mocked clock
   quantizes the busy-wait to 5s polls (190.0s instead of 188.485s); every
   other constant is the incident's own arithmetic.
2. Pre-gate stop [S5.2 / S4.2]: a point whose remaining budget is below the
   code-derived in-flight worst case (gate <=98s + enrich <=120s + lock
   <=120s = 338s) must stop BEFORE _slots_gate, because the 300s watchdog
   grace cannot cover that tail. No test covered this before the claim.
3. Killed-after-DONE collection [S5.3 / S4.3]: a REAL child that writes
   running=False + final and then hangs is SIGKILLed by the REAL watchdog;
   the durable DONE payload must be collected, not flattened into an err:
   string. Stale/running records must still yield the err: string.
4. F-A2 counterfactual [S5.4 / S4.6]: the admission wait is refunded to the
   next child's hardcap; the replay's second child gets the budget it would
   have had without the wait (~205s of post-DONE room instead of 16.6s).
5. Behaviour guards [S5.5 / S7]: error strings, MAX_HARDCAP_RETRY=2, the
   14400 default and the collected-payload shape stay ST02-compatible; a
   collected DONE payload is never misread as a writer-busy retry.
Plus S4.1 (bounded post-DONE COUNT) and S4.5 (deadline label precedence).

FAIL-before evidence: run this file against the pre-fix tree (HEAD without
the WATCHDOG-FIX hunks); every replay/pre-gate/collection/label/bound test
fails there for the claim's own reason. Guard tests pass on both trees by
design (they pin behaviour the fix must NOT change).
"""
from __future__ import annotations

import importlib.util
import inspect
import json
import sqlite3
import sys
import time
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _rel in ("bin", "qsleep/bin", "tests"):
    if str(ROOT / _rel) not in sys.path:
        sys.path.insert(0, str(ROOT / _rel))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------- runner fixtures

@pytest.fixture
def runner(monkeypatch, tmp_path):
    """Mocked monotonic clock + fixture-HOME ledger (the ST02 pattern)."""
    mod = _load("wd_fix_runner", "qsleep/bin/clm_qnight_runner.py")
    monkeypatch.setattr(mod, "LEDGER", tmp_path / "qsleep/ledger")
    monkeypatch.setattr(mod, "qpause_requested", lambda: False)
    monkeypatch.setattr(mod, "_qc_other_job_running", lambda *a, **k: None, raising=False)
    clock = [0.0]
    monkeypatch.setattr(mod, "time", SimpleNamespace(
        monotonic=lambda: clock[0],
        sleep=lambda s: clock.__setitem__(0, clock[0] + s),
        time=lambda: 1795229000.0))
    mod.test_clock = clock
    return mod


@pytest.fixture
def real_runner(monkeypatch, tmp_path):
    """Real clock, real subprocesses, tmp ledger only (the S18 pattern)."""
    mod = _load("wd_fix_real_runner", "qsleep/bin/clm_qnight_runner.py")
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    monkeypatch.setattr(mod, "LEDGER", ledger)
    return mod


# ---------------------------------------------------------------- metadata fixture

@pytest.fixture
def metadata(monkeypatch, tmp_path):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    admission = ModuleType("clm_lib.disk_pressure")
    setattr(admission, "writer_admission_decision",
            lambda *a, **k: {"defer": False, "reason": "DISK_PRESSURE_CLEAR"})
    monkeypatch.setitem(sys.modules, "clm_lib.disk_pressure", admission)
    mod = _load("wd_fix_metadata", "qsleep/bin/clm_qtask_metadata.py")
    yield mod
    sys.modules.pop("wd_fix_metadata", None)


# ---------------------------------------------------------------- incident replay

PASS_WALL = 21000.0        # Budget.soft = 21600 - 600 (claim S1)
SETUP = 32.0               # pre-phase setup before the retry loop
WAIT_CLEAR = SETUP + 188.485   # writer released at origin + 220.485s
LOOP_DONE = 20762.9        # DONE at spawn-relative cap_clock (claim S1)
TAIL = 24.6                # U-4 cold COUNT 21.4 + cleanup ~2 + print ~1.2
BUSY = '{"ok":false,"skipped":"job_running:distill(pid=32084)"}'
WALL_BASE = 1795229000.0   # fixture wall clock for updated_at / spawn stamps


def _incident_replay(runner, monkeypatch, tmp_path, tail=TAIL):
    clock = runner.test_clock
    clock[0] = SETUP
    caps = []
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True, exist_ok=True)
    prog = ledger / "metadata_progress.json"
    final = ledger / "metadata_final.jsonl"
    monkeypatch.setattr(runner, "_qc_other_job_running",
                        lambda *a, **k: "distill(pid=32084)" if clock[0] < WAIT_CLEAR else None)

    def watchdog(run_cmd, job_key, ledger_dir, stale_sec=1800, poll_sec=30, hard_cap_sec=14400):
        caps.append(hard_cap_sec)
        spawn = clock[0]
        if len(caps) == 1:
            return BUSY
        # The child models the incident: loop overrun past the internal cap,
        # DONE progress on disk, then the post-DONE teardown tail. The kill
        # vs RESULT race is decided by the same arithmetic as the real
        # watchdog (hard_deadline = spawn + hard_cap_sec). Collection after
        # the kill is delegated to the REAL runner code when it exists.
        done_at = spawn + LOOP_DONE
        result_at = done_at + tail
        kill_at = spawn + hard_cap_sec
        prog.write_text(json.dumps({
            "running": False, "job": "metadata", "done": 20, "total": 20,
            "clusters": 20, "candidates": 1989, "ok": True,
            "incomplete": False, "finished": True, "failed_clusters": 0,
            "paused": False, "lease_busy": 0, "stopped_by_cap": False,
            "deferred": False, "final": str(final),
            "updated_at": WALL_BASE + done_at}), encoding="utf-8")
        if result_at <= kill_at:
            clock[0] = result_at
            return json.dumps({"ok": True, "job": "metadata", "clusters": 20,
                               "completed": 20, "candidates": 1989,
                               "final": str(final), "incomplete": False,
                               "finished": True})
        clock[0] = kill_at
        collect = getattr(runner, "_collect_done_progress", None)
        if collect is not None:
            payload = collect(str(prog), WALL_BASE + spawn)
            if payload is not None:
                return payload
        return "err: watchdog hardcap_%ss (last_progress_ts=%s)" % (hard_cap_sec, WALL_BASE + done_at)

    monkeypatch.setattr(runner, "_run_with_watchdog", watchdog)
    out, retries, attempts = runner._run_phase_with_retry(
        ["fixture"], "metadata", "p1_metadata", lambda _: None,
        hard_cap_sec=PASS_WALL, budget_left_cb=lambda: PASS_WALL - clock[0])
    return out, retries, attempts, caps


def test_incident_replay_records_done_result(runner, monkeypatch, tmp_path):
    """S5.1: the incident's wall arithmetic must end with the DONE result."""
    out, retries, attempts, caps = _incident_replay(runner, monkeypatch, tmp_path)
    result = runner._normalize_phase_result(out)
    assert result["ok"] is True, (out, attempts)
    assert result["candidates"] == 1989 and result["clusters"] == 20
    assert result["final"].endswith("metadata_final.jsonl")
    assert retries == 1                      # the writer-busy retry behaved per spec
    assert "hardcap_budget_exhausted" not in str(attempts[-1])


def test_incident_replay_collects_when_tail_overruns(runner, monkeypatch, tmp_path):
    """S4.3 inside the replay: even a pathological 300s teardown tail is
    collected after the kill instead of discarded (pre-fix: exhausted)."""
    out, retries, attempts, caps = _incident_replay(runner, monkeypatch, tmp_path, tail=300.0)
    result = runner._normalize_phase_result(out)
    assert result["ok"] is True, (out, attempts)
    assert result["candidates"] == 1989 and result["clusters"] == 20
    assert result.get("_collected_after_hardcap") is True
    assert "hardcap_budget_exhausted" not in str(attempts[-1])


def test_fa2_wait_refunded_to_child_hardcap(runner, monkeypatch, tmp_path):
    """S5.4 / S4.6: the second child gets the budget it would have had
    without the admission wait; post-DONE room ~205s, not 16.6s."""
    out, retries, attempts, caps = _incident_replay(runner, monkeypatch, tmp_path)
    # 5s poll quantization: the 188.485s wait replays as 190.0s.
    assert caps[0] == PASS_WALL - SETUP                    # 20968.0
    assert caps[1] == caps[0], (caps, "wait must be refunded, not consumed")
    assert caps[1] - LOOP_DONE >= 200.0                    # ~205.1s of room
    assert runner._normalize_phase_result(out)["ok"] is True


# ---------------------------------------------------------------- S4.2 pre-gate stop

_ENRICHED = {"subjects": ["bugfix/debug"], "tags": ["qid"], "aliases": [], "confidence": 0.8}
_DIAGS = {"parse_attempts": 1, "last_error": "", "subjects_dropped": 0, "error_excerpt": ""}


class _CapJob:
    pause_signal = Path("unused.pause")

    def __init__(self, max_sec=None, started=None):
        if max_sec is not None:
            self._max_sec, self._cap_started = max_sec, started
        self.messages = []

    def log(self, message):
        self.messages.append(message)

    def cap_reached(self):
        return False

    def heartbeat(self, **kwargs):
        return None


def _meta_conn():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE distilled_points (id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
            subject TEXT, point TEXT, evidence_snippet TEXT, tags TEXT, deleted_at TEXT);
        CREATE TABLE review_queue (queue_id TEXT PRIMARY KEY, cluster_id TEXT,
            candidate_type TEXT, payload_json TEXT, source_refs_json TEXT,
            status TEXT, ingested_at TEXT);
        INSERT INTO distilled_points(id,raw_turn_id,subject,point,evidence_snippet,tags)
        VALUES(7, 70, 'general', 'point', 'evidence', '[]');
    """)
    return conn


@pytest.mark.parametrize("remaining,should_stop", [
    (278.0, True),   # claim S2b lower worst case
    (300.0, True),   # exactly the watchdog grace -- still below 338
    (337.999, True),
    (338.0, False),  # exactly the worst case -- may proceed
    (500.0, False),
])
def test_point_below_inflight_worst_stops_before_gate(metadata, monkeypatch, remaining, should_stop):
    """S5.2: the check sits BETWEEN the last cap check and the unbounded
    tail (gate/enrich/lock), not at the top of the loop."""
    conn = _meta_conn()
    monkeypatch.setattr(metadata, "qpause_requested", lambda signal: False)
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 1000.0 - remaining))
    gate_calls, enrich_calls = [], []
    monkeypatch.setattr(metadata, "_slots_gate", lambda url: gate_calls.append(url))

    def enrich(*a, timeout, **kw):
        enrich_calls.append(timeout)
        return _ENRICHED, _DIAGS
    monkeypatch.setattr(metadata, "enrich_one", enrich)
    job = _CapJob(1000, 0)
    cands, stats = metadata.make_process_fn("unused", {"meta-b0": [7]}, job)(conn, "meta-b0")
    conn.close()
    if should_stop:
        assert gate_calls == [] and enrich_calls == [], "point started the unbounded tail"
        assert stats["attempted"] == 0 and stats["stopped_by_cap"] is True
        assert stats["cluster_failed"] is None and cands == []
        assert any("before slots gate" in m for m in job.messages)
    else:
        assert len(gate_calls) == 1 and enrich_calls == [120.0]
        assert stats["attempted"] == 1 and stats["stopped_by_cap"] is False


def test_uncapped_job_still_gets_full_per_call_budget(metadata, monkeypatch):
    """Guard: an uncapped job is untouched by the pre-gate admission check."""
    conn = _meta_conn()
    monkeypatch.setattr(metadata, "qpause_requested", lambda signal: False)
    gate_calls, enrich_calls = [], []
    monkeypatch.setattr(metadata, "_slots_gate", lambda url: gate_calls.append(url))

    def enrich(*a, timeout, **kw):
        enrich_calls.append(timeout)
        return _ENRICHED, _DIAGS
    monkeypatch.setattr(metadata, "enrich_one", enrich)
    cands, stats = metadata.make_process_fn("unused", {"meta-b0": [7]}, _CapJob())(conn, "meta-b0")
    conn.close()
    assert len(gate_calls) == 1 and enrich_calls == [120.0]
    assert stats["attempted"] == 1 and len(cands) == 1


# ---------------------------------------------------------------- S4.3 real kill collection

def _done_child_cmd(prog_path, record):
    code = ("import json, sys, time\n"
            "rec = json.loads(sys.argv[1])\n"
            "rec['updated_at'] = time.time() + rec.pop('_offset', 0.0)\n"
            "open(sys.argv[2], 'w', encoding='utf-8').write(json.dumps(rec))\n"
            "time.sleep(120)\n")
    return [sys.executable, "-c", code, json.dumps(record), str(prog_path)]


def _done_record(final_path, **over):
    rec = {"running": False, "job": "metadata", "done": 20, "total": 20,
           "clusters": 20, "candidates": 1989, "ok": True, "incomplete": False,
           "finished": True, "failed_clusters": 0, "paused": False,
           "lease_busy": 0, "stopped_by_cap": False, "deferred": False,
           "final": str(final_path)}
    rec.update(over)
    return rec


def test_killed_after_done_is_collected(real_runner, tmp_path):
    """S5.3: REAL watchdog SIGKILLs a REAL child that finished run_clusters
    but hangs in the post-DONE tail; the DONE payload must survive."""
    ledger = tmp_path / "qsleep" / "ledger"
    prog = ledger / "s3unit_progress.json"
    final = ledger / "metadata_final.jsonl"
    cmd = _done_child_cmd(prog, _done_record(final))
    out = real_runner._run_with_watchdog(cmd, "s3unit", str(ledger),
                                         stale_sec=3600, poll_sec=0.05, hard_cap_sec=1.0)
    assert isinstance(out, dict), out
    assert out["ok"] is True and out["candidates"] == 1989 and out["clusters"] == 20
    assert out["final"] == str(final)
    assert out.get("_collected_after_hardcap") is True
    assert real_runner._phase_failed(out) is False


def test_stale_done_record_is_not_collected(real_runner, tmp_path):
    """Guard: a PREVIOUS run's DONE record (updated_at before this spawn)
    must still yield the err: string -- _reset_stale_terminal_state does
    not clear running/final."""
    ledger = tmp_path / "qsleep" / "ledger"
    prog = ledger / "s3unit_progress.json"
    cmd = _done_child_cmd(prog, _done_record(ledger / "f.jsonl", _offset=-100.0))
    out = real_runner._run_with_watchdog(cmd, "s3unit", str(ledger),
                                         stale_sec=3600, poll_sec=0.05, hard_cap_sec=1.0)
    assert isinstance(out, str) and "watchdog hardcap_" in out


def test_running_record_is_not_collected(real_runner, tmp_path):
    """Guard: a still-running job killed at hardcap keeps the err: string."""
    ledger = tmp_path / "qsleep" / "ledger"
    prog = ledger / "s3unit_progress.json"
    cmd = _done_child_cmd(prog, _done_record(ledger / "f.jsonl", running=True))
    out = real_runner._run_with_watchdog(cmd, "s3unit", str(ledger),
                                         stale_sec=3600, poll_sec=0.05, hard_cap_sec=1.0)
    assert isinstance(out, str) and "watchdog hardcap_" in out


def test_collected_failed_verdict_is_preserved(real_runner, tmp_path):
    """A DONE record with failed clusters collects with ok=False (the real
    verdict), not a kill string and not a false success."""
    ledger = tmp_path / "qsleep" / "ledger"
    prog = ledger / "s3unit_progress.json"
    rec = _done_record(ledger / "f.jsonl", failed_clusters=2)
    rec.pop("ok")   # pre-fix DONE records lack ok; derive from failed_clusters
    cmd = _done_child_cmd(prog, rec)
    out = real_runner._run_with_watchdog(cmd, "s3unit", str(ledger),
                                         stale_sec=3600, poll_sec=0.05, hard_cap_sec=1.0)
    assert isinstance(out, dict) and out["ok"] is False
    assert real_runner._phase_failed(out) is True


# ---------------------------------------------------------------- S4.5 label precedence

def _fake_proc_runner(runner, monkeypatch):
    clock = runner.test_clock

    class Proc:
        def poll(self):
            clock[0] += 1000.0   # first observation: BOTH deadlines long past
            return None
    monkeypatch.setattr(runner, "_spawn_bounded", lambda *a, **k: (Proc(), None, None, []))
    monkeypatch.setattr(runner, "_kill_process_tree", lambda p: None)
    monkeypatch.setattr(runner, "_finish_bounded", lambda *a, **k: ("", ""))


def test_label_names_hardcap_when_both_deadlines_past(runner, monkeypatch, tmp_path):
    """S4.5: hard_deadline (10s) < stale deadline (20s); the old ternary
    said stale_kill whenever now > deadline. The label must name the
    deadline that actually fired first."""
    _fake_proc_runner(runner, monkeypatch)
    out = runner._run_with_watchdog(["x"], "metadata", str(tmp_path),
                                    stale_sec=20, poll_sec=30, hard_cap_sec=10)
    assert "hardcap_10" in out and "stale_kill" not in out, out


def test_label_equality_edge_is_hardcap(runner, monkeypatch, tmp_path):
    """S4.5 edge: now == deadline fell to hardcap by accident before; with
    equal deadlines the <= comparison keeps it hardcap deterministically."""
    _fake_proc_runner(runner, monkeypatch)
    out = runner._run_with_watchdog(["x"], "metadata", str(tmp_path),
                                    stale_sec=10, poll_sec=30, hard_cap_sec=10)
    assert "hardcap_10" in out and "stale_kill" not in out, out


def test_label_stale_when_stale_deadline_earlier(runner, monkeypatch, tmp_path):
    """Guard: a genuinely earlier stale deadline still labels stale_kill."""
    _fake_proc_runner(runner, monkeypatch)
    out = runner._run_with_watchdog(["x"], "metadata", str(tmp_path),
                                    stale_sec=5, poll_sec=30, hard_cap_sec=50)
    assert "stale_kill_5" in out and "hardcap" not in out, out


# ---------------------------------------------------------------- S4.1 bounded COUNT

def _count_db(path, rows=3000):
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE distilled_points (id INTEGER PRIMARY KEY, confidence REAL,
            tags TEXT, subject TEXT, deleted_at TEXT, verify_status TEXT);
        CREATE TABLE review_queue (candidate_type TEXT, status TEXT, payload_json TEXT);
    """)
    conn.executemany("INSERT INTO distilled_points(id,confidence,tags,subject) "
                     "VALUES(?,0.4,'[]','general')", [(i,) for i in range(1, rows + 1)])
    conn.commit()
    conn.close()


def test_count_default_bound_is_30s(metadata):
    assert metadata._COUNT_BUDGET_SEC == 30.0   # covers U-4 cold worst 21.392s
def test_count_interrupts_past_budget(metadata, tmp_path, monkeypatch):
    """S4.1: past the budget the progress handler interrupts the COUNT;
    the caller's except branch keeps the DONE outcome. Handler period is
    forced to 1 op: the production period (10000) never fires on a
    fixture-scale scan, which would make this test vacuously green."""
    db = tmp_path / "count.sqlite"
    _count_db(db)
    calls = []

    def fake_mono():
        calls.append(1)
        return 0.0 if len(calls) == 1 else 1e9   # deadline setup, then past it
    monkeypatch.setattr(metadata, "time", SimpleNamespace(monotonic=fake_mono, time=time.time))
    real_connect = sqlite3.connect

    class _PeriodConn(sqlite3.Connection):
        def set_progress_handler(self, progress_handler, n):
            return super().set_progress_handler(progress_handler, 1 if progress_handler else 0)

    def small_period_connect(*a, **k):
        return real_connect(*a, factory=_PeriodConn, **k)
    monkeypatch.setattr(metadata.sqlite3, "connect", small_period_connect)
    with pytest.raises(sqlite3.OperationalError, match="interrupt"):
        metadata.count_metadata_remaining(str(db), budget_sec=5.0)
    calls.clear()   # fresh deadline setup for the default-bound call
    with pytest.raises(sqlite3.OperationalError, match="interrupt"):
        metadata.count_metadata_remaining(str(db))   # default bound active


def test_count_nonpositive_budget_disables_bound(metadata, tmp_path, monkeypatch):
    """Guard: manual runs can disable the bound (budget_sec<=0)."""
    db = tmp_path / "count.sqlite"
    _count_db(db, rows=5)
    calls = []

    def fake_mono():
        calls.append(1)
        return 0.0 if len(calls) == 1 else 1e9
    monkeypatch.setattr(metadata, "time", SimpleNamespace(monotonic=fake_mono, time=time.time))
    assert metadata.count_metadata_remaining(str(db), budget_sec=0) == 5


def test_main_keeps_done_outcome_when_count_interrupts(metadata, monkeypatch, capsys, tmp_path):
    """S4.1 end-to-end: an interrupted post-DONE COUNT keeps the
    run_clusters outcome and RESULT is still printed."""
    db = tmp_path / "count.sqlite"
    _count_db(db)
    calls = []

    def fake_mono():
        calls.append(1)
        return 0.0 if len(calls) == 1 else 1e9
    monkeypatch.setattr(metadata, "time", SimpleNamespace(monotonic=fake_mono, time=time.time))

    class FakeJob:
        def __init__(self, name, db):
            self.logs = []

        def run_clusters(self, cluster_ids, process_fn, track_processed=False):
            return {"ok": True, "candidates": 1, "clusters": 1}

        def log(self, message):
            self.logs.append(message)

        def cleanup(self, release_after=False):
            pass

    args = SimpleNamespace(limit=500, db=str(db), model_url="http://unused", release_after=False)
    monkeypatch.setattr(metadata.argparse.ArgumentParser, "parse_args", lambda self: args)
    monkeypatch.setattr(metadata, "other_job_running", lambda name: None)
    monkeypatch.setattr(metadata, "_model_ready", lambda url, timeout=8: (True, ""))
    monkeypatch.setattr(metadata, "build_clusters", lambda db, limit: {"meta-b1": [101]})
    monkeypatch.setattr(metadata, "QNightJob", FakeJob)
    metadata.main()
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True and payload["candidates"] == 1
    assert "remaining" not in payload   # bookkeeping aborted, outcome kept


# ---------------------------------------------------------------- S5.5 / S7 guards

def test_retry_constants_unchanged(runner):
    assert runner.MAX_HARDCAP_RETRY == 2
    sig = inspect.signature(runner._run_with_watchdog)
    assert sig.parameters["hard_cap_sec"].default == 14400
    sig2 = inspect.signature(runner._run_phase_with_retry)
    assert sig2.parameters["hard_cap_sec"].default == 14400.


def test_collected_payload_is_not_writer_busy_retry(runner, tmp_path):
    """A collected DONE payload carries work keys, so _writer_busy_reason
    must never classify it as a retryable admission refusal."""
    payload = {"ok": True, "clusters": 20, "candidates": 1989, "completed": 20,
               "final": str(tmp_path / "f.jsonl"), "_collected_after_hardcap": True}
    assert runner._writer_busy_reason(payload) is None
    assert runner._normalize_phase_result(payload)["ok"] is True
    failed = {"ok": False, "clusters": 20, "candidates": 1989, "failed_clusters": 2,
              "_collected_after_hardcap": True}
    assert runner._writer_busy_reason(failed) is None
    assert runner._phase_failed(failed) is True
