"""Teardown-attribution tests for bin/clm_lib/dashboard_publisher.py.

Originally SP-3.1 attribution fix #2 (T1-T7), written against the
pre-SP-3.2 collect order (live_counts -> recent -> coverage/zones over
two connections). SP-3.2 WI-1 reordered collect -- metrics -> recent on
its OWN budget -> live_counts -> coverage/zones (the publisher's
side-computation cache in publisher mode, or the standalone helper
connection) -- so T2-T5 were rewritten on 2026-10-31 to the new
connection indices and record shapes. T1/T6/T7 are unchanged.

- T1 big-span conn close() cost lands in the measured teardown_s bucket and
  the all-bucket sum (phases + teardown_s) stays within tolerance of the
  recorded total (the G-2 gen 13/19/20 mechanism, simulated slow close).
- T2 recent conn close() cost (past the deadline) lands in teardown_s;
  live_counts, the next phase, records the SP-3.2 "skipped" fate with its
  TRUE 0.0 elapsed (budget_exhausted_before_live_counts) -- the gen-18
  shape under the new order.
- T3 a phase interrupted mid-statement records its true measured elapsed,
  never a default 0.0 (regression guard for the error-path rule).
- T4 an interrupted coverage phase + slow helper-conn close: coverage
  records its error, teardown_s captures the close, sum identity holds.
- T5 deadline already passed at coverage entry: coverage records degraded /
  coverage_scan_timeout with its measured elapsed (not a not_reached
  backfill), and zones records degraded on its own budget check.
- T6 failure isolation unchanged (un-creatable ledger path -> collect
  returns normally).
- T7 normal generation: record schema carries teardown_s, phases are the
  canonical five, sum identity holds within tick-aware tolerance.

Clock note: the VM's time.monotonic() quantizes to 15.625 ms ticks, so
sum-identity assertions use max(15%, 2 ticks) at scratch scale; the decisive
15%-at-scale evidence is the post-recycle live re-test.
"""
import json
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from clm_lib import dashboard_publisher as dp

TICK = 0.015625


def _tol(total):
    return max(0.15 * total, 2 * TICK)


def build_scratch(tmp_path, rows=3000):
    db = tmp_path / "scratch.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE raw_turns (id INTEGER, writer TEXT, session_id TEXT,
            project TEXT, turn_index INTEGER, user_prompt TEXT,
            assistant_response TEXT, status TEXT, created_at TEXT,
            zone TEXT, deleted_at TEXT, source_path TEXT, source_type TEXT,
            source_line_start INTEGER, source_line_end INTEGER);
        CREATE TABLE distilled_points (id INTEGER, raw_turn_id INTEGER,
            subject TEXT, point TEXT, confidence REAL, verify_status TEXT,
            rag_indexed INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks (id INTEGER);
        CREATE TABLE vector_chunks (id INTEGER);
        CREATE TABLE zones (name TEXT);
        CREATE TABLE zone_index (zone TEXT, subzone TEXT);
        INSERT INTO zones VALUES ('Z1');
        INSERT INTO zone_index VALUES ('Z1', 'sub');
        """
    )
    conn.executemany(
        "INSERT INTO raw_turns VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [(i, "w", "s", "p", 1, "u" * 20, "a" * 20, "ok", "2026-01-01",
          "Z1", "", "f.py", "file", 1, 2) for i in range(1, rows + 1)],
    )
    conn.executemany(
        "INSERT INTO distilled_points VALUES (?,?,?,?,?,?,?,?)",
        [(i, i, "s", "p", 0.9, "ok", 1, "") for i in range(1, 51)],
    )
    conn.commit()
    conn.close()
    home = tmp_path / "home"
    (home / "metrics").mkdir(parents=True)
    (home / "metrics" / "metrics.json").write_text(json.dumps({
        "db": {"raw_turns": {"rowcount": rows},
               "distilled_points": {"rowcount": 50},
               "rag_chunks": {"rowcount": 0},
               "vector_chunks": {"rowcount": 0}},
        "ts_utc": "2026-10-30T00:00:00Z"}), encoding="utf-8")
    return str(db), str(home / "metrics" / "metrics.json"), home


def read_records(home):
    path = home / "qsleep" / "ledger" / "dashboard_collect_records.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in
            path.read_text(encoding="utf-8").splitlines() if line.strip()]


def phase(rec, name):
    return next(e for e in rec["phases"] if e["phase"] == name)


def identity_holds(rec):
    s = sum(e["duration_s"] for e in rec["phases"]) + rec["teardown_s"]
    return abs(rec["duration_s"] - s) <= _tol(rec["duration_s"])


class ProxyConn:
    """Delegates to a real connection; behavior hooks see (conn_idx, sql)
    on execute and conn_idx on close."""

    def __init__(self, real, behavior, idx):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "_behavior", behavior)
        object.__setattr__(self, "_idx", idx)

    def __setattr__(self, name, value):
        if name.startswith("_"):
            object.__setattr__(self, name, value)
        else:
            setattr(self._real, name, value)

    def __getattr__(self, name):
        return getattr(self._real, name)

    def execute(self, sql, *args):
        self._behavior.on_execute(self._idx, sql)
        return self._real.execute(sql, *args)

    def close(self):
        self._behavior.on_close(self._idx)
        return self._real.close()


class Behavior:
    def __init__(self):
        self.execute_hook: Callable[[int, str], None] | None = None  # fn(idx, sql)
        self.close_hook: Callable[[int], None] | None = None  # fn(idx)

    def on_execute(self, idx, sql):
        if self.execute_hook:
            self.execute_hook(idx, sql)

    def on_close(self, idx):
        if self.close_hook:
            self.close_hook(idx)


@pytest.fixture()
def install(monkeypatch):
    def _install(behavior):
        real_connect = sqlite3.connect
        counter = {"n": 0}

        def fake_connect(*args, **kwargs):
            idx = counter["n"]
            counter["n"] += 1
            return ProxyConn(real_connect(*args, **kwargs), behavior, idx)

        monkeypatch.setattr(dp.sqlite3, "connect", fake_connect)
        return behavior
    return _install


def test_t7_normal_generation_schema_and_identity(tmp_path):
    db, metrics, home = build_scratch(tmp_path)
    out = dp.collect(db, metrics)
    assert out["errors"] == []
    recs = read_records(home)
    assert len(recs) == 1
    rec = recs[0]
    assert set(rec) == {"ts_utc", "duration_s", "teardown_s", "phases", "errors"}
    assert [e["phase"] for e in rec["phases"]] == list(dp.COLLECT_PHASES)
    assert all(e["outcome"] == "ok" for e in rec["phases"])
    assert rec["teardown_s"] >= 0.0
    assert identity_holds(rec)


def test_t1_big_conn_close_lands_in_teardown(tmp_path, install):
    db, metrics, home = build_scratch(tmp_path)
    b = Behavior()
    b.close_hook = lambda idx: time.sleep(0.30) if idx == 1 else None
    install(b)
    dp.collect(db, metrics)
    rec = read_records(home)[-1]
    assert rec["teardown_s"] >= 0.20, rec
    assert identity_holds(rec), rec
    assert all(e["outcome"] == "ok" for e in rec["phases"])


def test_t2_recent_close_past_deadline_skips_live_counts(tmp_path, install):
    db, metrics, home = build_scratch(tmp_path)
    b = Behavior()
    b.close_hook = lambda idx: time.sleep(1.10) if idx == 0 else None
    install(b)
    dp.collect(db, metrics)
    rec = read_records(home)[-1]
    # SP-3.2 order: recent runs FIRST (connection 0) and completes; its
    # close() then burns past the 1.0 s deadline inside the measured
    # teardown bucket. live_counts, the next phase, finds the budget
    # already spent and records the dedicated "skipped" fate: a TRUE 0.0
    # elapsed with the budget_exhausted_before_live_counts message (the
    # gen-18 shape under the new order; GC-5's newly reachable outcome).
    # The coverage/zones fate under the expired deadline is T5's subject
    # and is not pinned here.
    assert phase(rec, "recent")["outcome"] == "ok", rec
    live = phase(rec, "live_counts")
    assert live["outcome"] == "skipped", rec
    assert live["duration_s"] == 0.0, rec
    assert live["error_message"] == "budget_exhausted_before_live_counts", rec
    assert rec["teardown_s"] >= 0.90, rec
    assert identity_holds(rec), rec


def test_t3_interrupted_phase_records_true_elapsed(tmp_path, install):
    db, metrics, home = build_scratch(tmp_path)
    b = Behavior()

    def hook(idx, sql):
        if idx == 0 and "FROM raw_turns ORDER BY id DESC" in sql:
            time.sleep(0.09)
            raise sqlite3.OperationalError("interrupted")
    b.execute_hook = hook
    install(b)
    dp.collect(db, metrics)
    rec = read_records(home)[-1]
    recent = phase(rec, "recent")
    assert recent["outcome"] == "error"
    assert recent["error_class"] == "OperationalError"
    assert recent["duration_s"] >= 0.05, rec  # true elapsed, never a default 0.0
    # SP-3.2 order: live_counts runs AFTER recent and is unaffected by its
    # failure; the standalone coverage/zones block is attempted only after
    # a successful recent, so both phases stay not_reached.
    assert phase(rec, "live_counts")["outcome"] == "ok"
    assert phase(rec, "coverage")["outcome"] == "not_reached"
    assert phase(rec, "zones")["outcome"] == "not_reached"
    assert rec["errors"] == ["recent:OperationalError"]


def test_t4_interrupted_coverage_plus_slow_close(tmp_path, install):
    db, metrics, home = build_scratch(tmp_path)
    b = Behavior()

    def hook(idx, sql):
        if idx == 2 and "DISTINCT raw_turn_id" in sql:
            raise sqlite3.OperationalError("interrupted")
    b.execute_hook = hook
    b.close_hook = lambda idx: time.sleep(0.30) if idx == 2 else None
    install(b)
    dp.collect(db, metrics)
    rec = read_records(home)[-1]
    cov = phase(rec, "coverage")
    # SP-3.2 standalone mode: coverage/zones run on the helper connection
    # (index 2, _coverage_zones_compute); its measured close returns as
    # close_s and lands in collect's teardown bucket.
    assert cov["outcome"] == "error" and cov["error_class"] == "OperationalError"
    assert rec["teardown_s"] >= 0.20, rec
    assert identity_holds(rec), rec
    # A coverage failure never surfaces in errors[] -- the Phase-0 census
    # surface carries only the live_count/recent labels.
    assert rec["errors"] == [], rec


def test_t5_coverage_entry_deadline_records_degraded(tmp_path, install):
    db, metrics, home = build_scratch(tmp_path)
    b = Behavior()

    def hook(idx, sql):
        # Burn the small budget inside the zones-names query (Python sleep:
        # no VM opcodes, so no progress-handler abort); coverage is then
        # entered with the deadline already passed. (Sleeping in the recent
        # query instead would get the NEXT recent statement aborted by the
        # progress handler before coverage is ever entered.) SP-3.2: the
        # names query runs on the standalone helper connection, index 2.
        if idx == 2 and "SELECT name FROM zones" in sql:
            time.sleep(0.34)
    b.execute_hook = hook
    install(b)
    out = dp.collect(db, metrics, budget=0.30)
    assert out["distill_coverage"]["reason"] == "coverage_scan_timeout"
    rec = read_records(home)[-1]
    cov = phase(rec, "coverage")
    # The discriminating assertions vs the shipped code: there, this branch
    # appended NO record, so coverage was backfilled not_reached.
    assert cov["outcome"] == "degraded", rec
    assert cov["error_message"] == "coverage_scan_timeout"
    assert cov["duration_s"] <= 0.05, rec  # entry-check span only
    assert phase(rec, "zones")["outcome"] == "degraded"  # counts budget


def test_t6_failure_isolation_unchanged(tmp_path):
    db, metrics, home = build_scratch(tmp_path)
    (home / "qsleep").write_text("block", encoding="utf-8")  # not a directory
    out = dp.collect(db, metrics)
    assert out["errors"] == []
    assert out["counts_source"] == "live_count"
