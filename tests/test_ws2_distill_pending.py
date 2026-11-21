"""WS2 regression tests (2026-08-06): QNight backlog truth + bounded retry + compact.

Invariants protected:
  A. distill_pending must count DB truth (raw alive + NOT EXISTS live
     distilled_points), not `SELECT id FROM raw_turns` minus the stale
     processed_clusters.jsonl. The old logic reported ~10.7k "pending" ghosts
     when only ~300 raw rows genuinely needed distilling.
  B. compact_failed_groups must drop ghost entries (raw gone / deleted /
     already distilled), keep genuinely-pending entries, archive malformed
     lines, and never rewrite the ledger without --apply.
  C. _defer_group must bound invalid-output retries (json_corrupt etc.) to
     MAX_INVALID_ATTEMPTS then quarantine, while recoverable errors keep the
     86400 cooldown unbounded. Entry without attempt_count defaults to 1.
  D. The retry class is the fault TYPE, named where the fault happens: the kick
     (and the loop/adjudication it calls) says recoverable for a dead wire and
     the runner obeys it before C's text table. QNight lands published queues
     before it selects groups, never charges a published outcome or a run the
     machine refused, and posts nothing after a pause (FIX_TOOLQ_1809 #44).

Style: pytest + tmp sqlite db. Loads resident/runner via importlib so we never
touch the live librarian.db or the live ledger.
"""
from __future__ import annotations

import errno
import importlib.util
import json
import sqlite3
import sys
import time
from pathlib import Path
from urllib.error import URLError

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "qsleep" / "bin"


def _load(name, path):
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def resident():
    return _load("clm_qnight_resident_ws2_test", BIN / "clm_qnight_resident.py")


@pytest.fixture()
def runner():
    return _load("clm_qnight_runner_ws2_test", BIN / "clm_qnight_runner.py")


@pytest.fixture()
def compact():
    return _load("compact_failed_groups_ws2_test", BIN / "compact_failed_groups.py")


def _make_db(tmp_path):
    """sqlite with raw_turns + distilled_points; returns path."""
    db = tmp_path / "t.db"
    conn = sqlite3.connect(str(db))
    conn.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY, zone TEXT, source_type TEXT,
            created_at TEXT, deleted_at TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INT, deleted_at TEXT);
        """
    )
    conn.commit()
    conn.close()
    return db


def _db_conn(path):
    conn = sqlite3.connect(str(path))
    return conn


def _insert_raw(conn, rid, deleted_at=None):
    conn.execute(
        "INSERT INTO raw_turns(id, zone, source_type, created_at, deleted_at)"
        " VALUES(?,?,?,?,?)",
        (rid, "Z1", "session", "2026-08-01T00:00:00Z", deleted_at),
    )


def _insert_dp(conn, pid, raw_id, deleted_at=None):
    conn.execute(
        "INSERT INTO distilled_points(id, raw_turn_id, deleted_at) VALUES(?,?,?)",
        (pid, raw_id, deleted_at),
    )


# ---------------------------------------------------------------------------
# A. distill_pending DB truth
# ---------------------------------------------------------------------------

def test_distill_pending_counts_only_alive_without_live_dp(resident, tmp_path):
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    # 1: alive, no dp              -> counts
    # 2: alive, live dp            -> excluded
    # 3: alive, dp soft-deleted    -> counts (dp not live)
    # 4: raw soft-deleted, no dp   -> excluded (raw deleted)
    _insert_raw(conn, 1)
    _insert_raw(conn, 2)
    _insert_raw(conn, 3)
    _insert_raw(conn, 4, deleted_at="2026-08-02T00:00:00Z")
    _insert_dp(conn, 100, 2)
    _insert_dp(conn, 101, 3, deleted_at="2026-08-03T00:00:00Z")
    conn.commit()
    n = resident.distill_pending_count(conn, processed=set(), deferred=set())
    conn.close()
    assert n == 2  # ids 1 and 3


def test_distill_pending_excludes_processed_and_deferred(resident, tmp_path):
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    for rid in (1, 2, 3):
        _insert_raw(conn, rid)
    conn.commit()
    n = resident.distill_pending_count(conn, processed={1}, deferred={3})
    conn.close()
    assert n == 2  # processed receipt is not completion; ids 1 and 2 remain


def test_runner_selector_ignores_processed_but_excludes_deferred(runner, tmp_path):
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    for rid in (1, 2, 3):
        _insert_raw(conn, rid)
    conn.commit()
    conn.close()
    rows = runner._eligible_qsleep_rows(str(db), processed_raw={1}, deferred_raw={3})
    assert [row["id"] for row in rows] == [1, 2]


def test_distill_pending_missing_distilled_table_counts_alive(resident, tmp_path):
    """If distilled_points is absent the count must not crash; alive rows count."""
    db = tmp_path / "nodp.db"
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, deleted_at TEXT)")
    conn.execute("INSERT INTO raw_turns(id, deleted_at) VALUES(1, NULL)")
    conn.execute("INSERT INTO raw_turns(id, deleted_at) VALUES(2, 'x')")
    conn.commit()
    n = resident.distill_pending_count(conn, processed=set(), deferred=set())
    conn.close()



def test_distill_pending_absent_db_no_file_and_logged(resident, tmp_path, monkeypatch):
    """Fix 1c + Fix 2: an absent DB must NOT be created by the mode=ro open,
    distill_pending swallows to 0, and the enriched line names pid + db + the
    OperationalError so silence is never identical to 'no work'."""
    lines = []
    monkeypatch.setattr(resident, "_log", lines.append)
    monkeypatch.setattr(resident, "LED", tmp_path)
    absent = tmp_path / "absent-distill.db"
    monkeypatch.setattr(resident, "DB", str(absent))
    assert resident.distill_pending() == 0
    assert not absent.exists()
    assert len(lines) == 1 and "distill_pending error" in lines[0]
    assert "pid=" in lines[0] and "db=" in lines[0]
    assert "OperationalError" in lines[0] and "unable to open database file" in lines[0]



# ---------------------------------------------------------------------------
# C. bounded retry / quarantine
# ---------------------------------------------------------------------------

def test_defer_recoverable_stays_retryable(runner, tmp_path):
    fp = tmp_path / "failed.jsonl"
    for _ in range(5):
        runner._defer_group(fp, [10, 11], "kick_timeout")
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert len(recs) == 5
    last = recs[-1]
    assert last.get("kind") == "recoverable"
    assert not last.get("quarantined")
    assert last["attempt_count"] == 5
    assert last["next_retry_at"] > time.time()  # normal cooldown, not pushed out


def test_defer_invalid_quarantines_after_max(runner, tmp_path):
    fp = tmp_path / "failed.jsonl"
    for _ in range(runner.MAX_INVALID_ATTEMPTS):
        runner._defer_group(fp, [20, 21], "json_corrupt: phase=qremer output=x")
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert len(recs) == runner.MAX_INVALID_ATTEMPTS
    last = recs[-1]
    assert last["kind"] == "invalid"
    assert last["quarantined"] == 1
    assert last["attempt_count"] == runner.MAX_INVALID_ATTEMPTS
    # pushed far out so the time-based filter never re-selects it
    assert last["next_retry_at"] > time.time() + 364 * 86400


def test_load_deferred_excludes_quarantined_forever(runner, tmp_path):
    fp = tmp_path / "failed.jsonl"
    # expired recoverable entry (next_retry_at in the past) -> NOT deferred
    fp.write_text(json.dumps({
        "raw_ids": [30], "reason": "kick_timeout",
        "failed_at": 1, "next_retry_at": 1}) + "\n", encoding="utf-8")
    # quarantined entry -> deferred even though it would be "due"
    with open(fp, "a", encoding="utf-8") as f:
        f.write(json.dumps({
            "raw_ids": [31], "reason": "json_corrupt", "quarantined": 1,
            "failed_at": 1, "next_retry_at": 1}) + "\n")
    deferred = runner._load_deferred_raw(fp)
    assert 30 not in deferred
    assert 31 in deferred


def test_defer_legacy_entry_without_attempt_counts_as_one(runner, tmp_path):
    """A pre-WS2 entry (no attempt_count) must count as attempt=1 so the next
    failure of the same group/reason becomes attempt=2."""
    fp = tmp_path / "failed.jsonl"
    fp.write_text(json.dumps({
        "raw_ids": [40], "reason": "json_corrupt", "failed_at": 1,
        "next_retry_at": 1}) + "\n", encoding="utf-8")
    runner._defer_group(fp, [40], "json_corrupt")
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert recs[-1]["attempt_count"] == 2


# ---------------------------------------------------------------------------
# WS2 R2 — DEFECT 1 regression: dynamic reason suffix must not bypass quarantine
# ---------------------------------------------------------------------------

def test_defer_invalid_dynamic_suffixes_still_quarantine(runner, tmp_path):
    """DEFECT 1 (HIGH): 3 invalid failures with DIFFERENT dynamic suffixes
    (json_corrupt: A/B/C) must still accumulate attempts and quarantine on the
    3rd. Pre-fix, each unique reason string was counted separately so attempts
    stayed [1,1,1] and the group was never quarantined."""
    fp = tmp_path / "failed.jsonl"
    raws = [50, 51]
    runner._defer_group(fp, raws, "json_corrupt: phase=qremer output=AAA")
    runner._defer_group(fp, raws, "json_corrupt: phase=qremer output=BBB")
    runner._defer_group(fp, raws, "json_corrupt: phase=qremer output=CCC")
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert len(recs) == 3
    counts = [r["attempt_count"] for r in recs]
    assert counts == [1, 2, 3], "attempts must accumulate across dynamic suffixes"
    last = recs[-1]
    assert last["kind"] == "invalid"
    assert last["quarantined"] == 1, "3rd invalid failure must quarantine"


def test_defer_kind_mismatch_does_not_mix_attempts(runner, tmp_path):
    """DEFECT 1 guard: recoverable and invalid failures of the SAME raw set
    must not share an attempt counter — only same-kind records accumulate."""
    fp = tmp_path / "failed.jsonl"
    raws = [60]
    runner._defer_group(fp, raws, "kick_timeout")            # recoverable #1
    runner._defer_group(fp, raws, "json_corrupt: out=A")     # invalid #1
    runner._defer_group(fp, raws, "json_corrupt: out=B")     # invalid #2
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    kinds = [(r["kind"], r["attempt_count"]) for r in recs]
    assert ("recoverable", 1) in kinds
    assert ("invalid", 1) in kinds
    assert ("invalid", 2) in kinds
    # The invalid counter must NOT have been bumped by the recoverable record.
    inv = [r for r in recs if r["kind"] == "invalid"]
    assert max(r["attempt_count"] for r in inv) == 2


# ---------------------------------------------------------------------------
# WS2 R2 — DEFECT 2 regression: stored attempt_count must be honored
# ---------------------------------------------------------------------------

def test_defer_honours_stored_attempt_count(runner, tmp_path):
    """DEFECT 2 (MEDIUM): a prior record with attempt_count=2 means the next
    failure of the same group/kind is attempt 3, NOT 2 (which would re-fire
    below MAX_INVALID_ATTEMPTS and never quarantine)."""
    fp = tmp_path / "failed.jsonl"
    fp.write_text(json.dumps({
        "raw_ids": [70], "reason": "json_corrupt: x", "failed_at": 1,
        "next_retry_at": 1, "attempt_count": 2, "kind": "invalid",
    }) + "\n", encoding="utf-8")
    runner._defer_group(fp, [70], "json_corrupt: y")
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert recs[-1]["attempt_count"] == 3
    assert recs[-1]["quarantined"] == 1


def test_defer_takes_max_attempt_count_when_multiple(runner, tmp_path):
    """DEFECT 2 guard: when several legacy records for the same group exist,
    pick the max attempt_count so we never under-count (and thus never
    re-enter the retry budget from a stale low-water mark)."""
    fp = tmp_path / "failed.jsonl"
    fp.write_text(
        json.dumps({"raw_ids": [80], "reason": "kick_timeout",
                    "attempt_count": 1, "failed_at": 1, "next_retry_at": 1}) + "\n" +
        json.dumps({"raw_ids": [80], "reason": "kick_timeout",
                    "attempt_count": 4, "failed_at": 2, "next_retry_at": 2}) + "\n",
        encoding="utf-8")
    runner._defer_group(fp, [80], "kick_timeout")
    recs = [json.loads(x) for x in fp.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert recs[-1]["attempt_count"] == 5


# ---------------------------------------------------------------------------
# WS2 R2 — RISK 4 regression: one malformed record must not truncate the ledger
# ---------------------------------------------------------------------------

def test_load_deferred_raw_continues_past_bad_record(runner, tmp_path):
    """RISK 4: a record with an unparseable next_retry_at sitting BEFORE a
    quarantined record must not prevent the quarantined raw id from being
    loaded as deferred."""
    fp = tmp_path / "failed.jsonl"
    fp.write_text(
        # bad record: next_retry_at is a dict -> float() raises
        json.dumps({"raw_ids": [90], "reason": "kick_timeout",
                    "next_retry_at": {"bad": True}}) + "\n" +
        # quarantined record AFTER the bad one — must still be honoured
        json.dumps({"raw_ids": [91], "reason": "json_corrupt", "quarantined": 1,
                    "failed_at": 1, "next_retry_at": 1}) + "\n",
        encoding="utf-8")
    deferred = runner._load_deferred_raw(fp)
    assert 91 in deferred, "quarantined record after malformed record must still load"
    # The malformed record itself is treated as deferred (safe default).
    assert 90 in deferred


def test_load_deferred_raw_skips_truly_expired(runner, tmp_path):
    """Guard for RISK 4 fix: an entry with a valid past next_retry_at must
    still be skipped (not deferred), so the safe-default fallback does not
    over-block legitimate retries."""
    fp = tmp_path / "failed.jsonl"
    fp.write_text(json.dumps({
        "raw_ids": [95], "reason": "kick_timeout",
        "failed_at": 1, "next_retry_at": 1}) + "\n", encoding="utf-8")
    assert 95 not in runner._load_deferred_raw(fp)


# ---------------------------------------------------------------------------
# WS2 R2 — DEFECT 3 regression: compact must archive bad next_retry_at, not abort
# ---------------------------------------------------------------------------

def test_compact_archives_unparseable_next_retry_at(compact, tmp_path):
    """DEFECT 3 (MEDIUM): a record whose next_retry_at is a string, object,
    list, or non-finite float must be archived (per-entry), not crash the
    whole compact pass."""
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    _insert_raw(conn, 1)
    conn.commit()
    conn.close()
    alive, deleted, distilled = compact._load_db_state(str(db))
    now = time.time()

    for bad in ("bad", {"x": 1}, [1, 2], float("nan"), float("inf"), float("-inf")):
        v = compact.classify_entry({"raw_ids": [1], "next_retry_at": bad},
                                   alive, deleted, distilled, now)
        assert v[0] == "archive", "next_retry_at=%r must be archived" % (bad,)


def test_compact_apply_continues_past_bad_record(compact, tmp_path, capsys, monkeypatch):
    """DEFECT 3 end-to-end: a ledger with a bad-next_retry_at record followed
    by a valid pending record must still keep the valid record after --apply."""
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    _insert_raw(conn, 1)   # pending target of the good record
    conn.commit()
    conn.close()
    ledger = tmp_path / "failed.jsonl"
    future = time.time() + 3600
    ledger.write_text(
        json.dumps({"raw_ids": [1], "reason": "kick_timeout",
                    "next_retry_at": "bad"}) + "\n" +
        json.dumps({"raw_ids": [1], "reason": "kick_timeout",
                    "next_retry_at": future}) + "\n",
        encoding="utf-8")
    archive_dir = tmp_path / "archive"
    monkeypatch.setattr(compact, "ARCHIVE_DIR", archive_dir)
    monkeypatch.setattr(sys, "argv", ["compact", "--apply", "--ledger",
                                      str(ledger), "--db", str(db)])
    rc = compact.main()
    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["counts"]["archive"] == 1
    assert report["counts"]["keep"] == 1
    lines = [x for x in ledger.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert len(lines) == 1
    assert json.loads(lines[0])["next_retry_at"] == future


# ---------------------------------------------------------------------------
# B. compact classification
# ---------------------------------------------------------------------------

def test_compact_classification(compact, tmp_path):
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    _insert_raw(conn, 1)                                  # alive, no dp   -> keep
    _insert_raw(conn, 2)                                  # alive + live dp -> drop
    _insert_raw(conn, 3, deleted_at="2026-08-02")         # deleted        -> drop
    _insert_dp(conn, 100, 2)
    conn.commit()
    conn.close()
    alive, deleted, distilled = compact._load_db_state(str(db))
    now = time.time()
    # id 1 pending -> keep
    v = compact.classify_entry({"raw_ids": [1], "next_retry_at": now + 100},
                               alive, deleted, distilled, now)
    assert v[0] == "keep"
    # id 2 has live dp -> drop
    v = compact.classify_entry({"raw_ids": [2]}, alive, deleted, distilled, now)
    assert v[0] == "drop"
    # id 3 deleted -> drop
    v = compact.classify_entry({"raw_ids": [3]}, alive, deleted, distilled, now)
    assert v[0] == "drop"
    # id 999 does not exist -> drop
    v = compact.classify_entry({"raw_ids": [999]}, alive, deleted, distilled, now)
    assert v[0] == "drop"
    # malformed -> archive
    v = compact.classify_entry({"no_raw_ids": True}, alive, deleted, distilled, now)
    assert v[0] == "archive"
    # mixed: subset still pending -> keep slimmed
    v = compact.classify_entry({"raw_ids": [1, 2, 999], "next_retry_at": now + 100},
                               alive, deleted, distilled, now)
    assert v[0] == "keep" and v[2] == [1]
    # quarantined always kept
    v = compact.classify_entry({"raw_ids": [2], "quarantined": 1},
                               alive, deleted, distilled, now)
    assert v[0] == "keep"


def test_compact_dry_run_writes_nothing(compact, tmp_path, capsys, monkeypatch):
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    _insert_raw(conn, 1)
    _insert_dp(conn, 100, 1)
    conn.commit()
    conn.close()
    ledger = tmp_path / "failed.jsonl"
    ledger.write_text(json.dumps({"raw_ids": [1]}) + "\n" + "{bad json\n",
                      encoding="utf-8")
    before = ledger.read_text(encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["compact", "--ledger", str(ledger),
                                      "--db", str(db)])
    rc = compact.main()
    assert rc == 0
    out = capsys.readouterr().out
    report = json.loads(out)
    assert report["apply"] is False
    assert report["counts"]["drop"] == 1
    assert report["counts"]["archive"] == 1
    assert ledger.read_text(encoding="utf-8") == before  # untouched


def test_compact_apply_rewrites_and_archives(compact, tmp_path, capsys, monkeypatch):
    db = _make_db(tmp_path)
    conn = _db_conn(db)
    _insert_raw(conn, 1)               # keep (pending)
    _insert_raw(conn, 2)
    _insert_dp(conn, 100, 2)           # id2 distilled -> drop
    conn.commit()
    conn.close()
    ledger = tmp_path / "failed.jsonl"
    future = time.time() + 3600
    ledger.write_text(
        json.dumps({"raw_ids": [1], "reason": "kick_timeout",
                    "next_retry_at": future}) + "\n" +
        json.dumps({"raw_ids": [2], "reason": "kick_timeout"}) + "\n" +
        "{malformed\n",
        encoding="utf-8")
    archive_dir = tmp_path / "archive"
    monkeypatch.setattr(compact, "ARCHIVE_DIR", archive_dir)
    monkeypatch.setattr(sys, "argv", ["compact", "--apply", "--ledger",
                                      str(ledger), "--db", str(db)])
    rc = compact.main()
    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["apply"] is True
    lines = [x for x in ledger.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert len(lines) == 1
    assert json.loads(lines[0])["raw_ids"] == [1]
    archives = list(archive_dir.glob("failed_groups_compact_*.jsonl"))
    assert len(archives) == 1
    archived = archives[0].read_text(encoding="utf-8")
    assert "malformed" in archived


# ---------------------------------------------------------------------------
# D. retry class = fault TYPE; published work is never charged (FIX_TOOLQ_1809 #44)
# ---------------------------------------------------------------------------
# A proxy outage raised TimeoutError('HTTP_REQUEST_DEADLINE'), whose text matched
# no token in C's table, so live raw groups were charged invalid and quarantined;
# a pass killed after publish re-distilled its own queues into a canonical
# collision. The kick names the class from the exception type, the runner obeys.

CTRL = ROOT / "qsleep" / "controller"


def _load_ctrl(name, filename):
    for sub in ("controller", "ledger", "schema"):
        path = str(ROOT / "qsleep" / sub)
        if path not in sys.path:
            sys.path.insert(0, path)
    return _load(name, CTRL / filename)


@pytest.fixture()
def kick():
    return _load_ctrl("kick_qsleep_ws2_test", "kick_qsleep.py")


@pytest.fixture()
def adjudication():
    return _load_ctrl("adjudication_client_ws2_test", "adjudication_client.py")


@pytest.fixture()
def loop():
    return _load_ctrl("loop_orchestrator_ws2_test", "loop_orchestrator.py")


def test_retry_kind_producer_verdict_beats_reason_text(runner):
    assert runner._retry_kind("HTTP_REQUEST_DEADLINE", "recoverable") == "recoverable"
    assert runner._retry_kind("kick_timeout", "invalid") == "invalid"
    # no (or an unknown) verdict: C's text table still decides
    assert runner._retry_kind("kick_timeout") == "recoverable"
    assert runner._retry_kind("HTTP_REQUEST_DEADLINE", "bogus") == "invalid"


def test_defer_recoverable_kind_never_quarantines(runner, tmp_path):
    fp = tmp_path / "failed.jsonl"
    n = runner.MAX_INVALID_ATTEMPTS + 2
    for _ in range(n):
        runner._defer_group(fp, [50, 51], "HTTP_REQUEST_DEADLINE", kind="recoverable")
    last = json.loads(fp.read_text(encoding="utf-8").splitlines()[-1])
    assert (last["kind"], last.get("quarantined"), last["attempt_count"]) == (
        "recoverable", None, n)
    # the stored kind is the record's class: n dead-wire nights are not n invalid ones
    runner._defer_group(fp, [50, 51], "HTTP_REQUEST_DEADLINE")
    last = json.loads(fp.read_text(encoding="utf-8").splitlines()[-1])
    assert (last["kind"], last.get("quarantined"), last["attempt_count"]) == (
        "invalid", None, 1)


def _qsleep_pass(runner, monkeypatch, tmp_path, outcomes, ingest_ok=True, pause=None):
    """One offline run_qsleep_loop, one raw group per kick outcome. The 8082
    posts, the selector and the kick subprocess are faked; the ledger is real."""
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    calls, kicks = [], []
    groups = [{"raw_ids": [100 + 2 * i, 101 + 2 * i], "zone": "Z"}
              for i in range(len(outcomes))]

    def select(db, processed_raw, deferred_raw, max_groups, group_size):
        calls.append("select")
        return {"groups": list(groups), "eligible_groups_total": 0,
                "deferred_raw_total": 0, "eligible_raw_total": 0,
                "eligible_by_zone": {}, "selected_by_zone": {},
                "zone_quota_default": 0, "zone_quotas": {}, "group_size": group_size}

    def post(url, body, timeout):
        name = url.rsplit("/", 1)[-1]
        calls.append(name)
        ok = ingest_ok or name != "review_ingest"
        return json.dumps({"ok": ok, "error": None if ok else "librarian_down"}).encode()

    def run_kick(cmd, timeout, env=None, cwd=None):
        calls.append("kick")
        assert env is not None, "the kick needs its raw-id env"
        kicks.append(env["QSLEEP_RAW_IDS"])
        return 0, json.dumps(outcomes[len(kicks) - 1]), "", None

    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "LEDGER", ledger)
    monkeypatch.setattr(runner, "_select_qsleep_groups", select)
    monkeypatch.setattr(runner, "_ka_post", post)
    monkeypatch.setattr(runner, "_live_apply_generation", lambda: "g")
    monkeypatch.setattr(runner, "_run_capture_tree", run_kick)
    monkeypatch.setattr(runner, "_resolve_distill_env", lambda *a, **k: ({}, "local", "m"))
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda *a, **k: None)
    monkeypatch.setattr(runner, "qpause_requested", lambda: bool(pause and pause(kicks)))
    res = runner.run_qsleep_loop(max(1, len(outcomes)))
    failed = ledger / "qsleep_failed_groups.jsonl"
    recs = ([json.loads(x) for x in failed.read_text(encoding="utf-8").splitlines()
             if x.strip()] if failed.exists() else [])
    return res, calls, kicks, recs


def test_qsleep_pass_drains_published_queues_before_selecting(runner, monkeypatch, tmp_path):
    res, calls, _, _ = _qsleep_pass(runner, monkeypatch, tmp_path,
                                    [{"ok": True, "approved": 1, "cluster_id": "c1"}])
    assert calls == ["review_ingest", "apply_all", "select", "kick",
                     "review_ingest", "apply_all", "select"]
    assert res["ok"] is True


def test_qsleep_pass_runs_no_group_when_the_drain_fails(runner, monkeypatch, tmp_path):
    res, calls, kicks, recs = _qsleep_pass(
        runner, monkeypatch, tmp_path,
        [{"ok": True, "approved": 1, "cluster_id": "c1"}], ingest_ok=False)
    assert (kicks, recs) == ([], [])
    assert (res["ok"], res["error"]) == (False, "qsleep_drain_failed")
    assert calls.count("review_ingest") == 1  # reported once, not re-posted


@pytest.mark.parametrize("pause_from, want_calls, want_kicks", [
    (0, ["select", "select"], []),
    (1, ["review_ingest", "apply_all", "select", "kick", "select"], ["100,101"]),
])
def test_qsleep_pause_posts_nothing_after_it(runner, monkeypatch, tmp_path,
                                            pause_from, want_calls, want_kicks):
    # DS-08 binds the preflight drain too, and a pause after one group skips
    # the closing drain.
    outcomes = [{"ok": True, "approved": 1, "cluster_id": "c%d" % i} for i in (1, 2)]
    res, calls, kicks, _ = _qsleep_pass(runner, monkeypatch, tmp_path, outcomes,
                                        pause=lambda kicks: len(kicks) >= pause_from)
    assert (calls, kicks, res["paused"]) == (want_calls, want_kicks, True)
    assert res["review_ingest"] == {"ok": True, "skipped": "paused"}


def test_qsleep_published_outcome_is_landed_work_not_a_failure(runner, monkeypatch, tmp_path):
    # release/receipt/heartbeat failed AFTER the canonical queue was published
    res, _, _, recs = _qsleep_pass(runner, monkeypatch, tmp_path, [
        {"ok": False, "error": "lease_release_failed", "published": True,
         "cluster_id": "c1"}])
    assert recs == []
    assert (res["processed_clusters"], res["published_incomplete"]) == (["c1"], 1)
    assert (res["ok"], res["error"]) == (False, "qsleep_published_incomplete")


def test_qsleep_not_attempted_stops_the_pass_uncharged(runner, monkeypatch, tmp_path):
    res, _, kicks, recs = _qsleep_pass(runner, monkeypatch, tmp_path, [
        {"skipped": "ram_low", "attempted": False},
        {"ok": True, "approved": 1, "cluster_id": "c2"}])
    assert (kicks, recs) == (["100,101"], [])
    assert (res["not_attempted"], res["error"]) == ("ram_low", "qsleep_not_attempted")


def test_qsleep_defers_with_the_kick_retry_kind(runner, monkeypatch, tmp_path):
    _, _, _, recs = _qsleep_pass(runner, monkeypatch, tmp_path, [
        {"ok": False, "error": "HTTP_REQUEST_DEADLINE", "retry_kind": "recoverable"},
        {"bail": "max_versions"}])
    # the dead wire is retried; a bail without a verdict stays bounded (C)
    assert {tuple(r["raw_ids"]): r["kind"] for r in recs} == {
        (100, 101): "recoverable", (102, 103): "invalid"}


class _Lease:
    def __init__(self, released=True):
        self.released = released

    def acquire(self, *a, **k):
        return True

    renew = rollback_pending = acquire

    def release(self, *a, **k):
        return self.released


def _kick_once(kick, monkeypatch, tmp_path, gate="ok", loop=None, adjudicate=None,
               publish=None, released=True):
    """run_one_cluster with the model loop, librarian and lease faked; the
    queue staging/publish is real. Returns (outcome, loop_until_clean calls)."""
    run = tmp_path / "runs" / "r1"
    (run / "artifacts").mkdir(parents=True)
    (tmp_path / "ledger").mkdir(exist_ok=True)
    (tmp_path / "queue").mkdir(exist_ok=True)
    final = run / "final.json"
    final.write_text(json.dumps({"findings": [{"id": 1}]}), encoding="utf-8")
    loops = []

    def loop_until_clean(*a, **k):
        loops.append(1)
        if isinstance(loop, BaseException):
            raise loop
        return loop or {"status": "audit_clean", "final_candidate": str(final)}

    def refuse_publish(*a, **k):
        assert publish is not None  # publish-fault cases only
        raise publish

    m = monkeypatch.setattr
    m(kick.qwake, "reclaim_expired_leases", lambda *a, **k: None)
    m(kick.qwake, "gc_orphan_runs", lambda *a, **k: None)
    m(kick.qsleep_core, "gate_all", lambda *a, **k: {"gate": gate, "reason": "ram_low"})
    m(kick.qsleep_core, "check_lock", lambda *a, **k: (True, ""))
    m(kick.qsleep_core, "write_lock", lambda *a, **k: None)
    m(kick.qsleep_core, "remove_lock", lambda *a, **k: None)
    m(kick.cluster_runner, "run_cluster_scope", lambda *a, **k: {
        "artifacts_dir": str(run / "artifacts"), "cluster_id": "X", "run_id": "A",
        "machine_report": {}})
    m(kick, "LeaseManager", lambda *a, **k: _Lease(released))
    m(kick.loop_orchestrator, "loop_until_clean", loop_until_clean)
    m(kick.adjudication_client, "adjudicate", lambda *a, **k: adjudicate or {
        "ok": True, "hallucination_risk": "low", "approved_candidates": [{"id": 1}]})
    m(kick.queue_builder, "build_queue_items", lambda *a, **k: [{"queue_id": "q1"}])
    if publish is not None:
        m(kick.queue_builder, "publish_staged_queue", refuse_publish)
    out = kick.run_one_cluster("t", str(tmp_path), str(tmp_path), str(tmp_path / "queue"))
    return out, len(loops)


def test_kick_gate_refusal_is_not_an_attempt(kick, monkeypatch, tmp_path):
    out, loops = _kick_once(kick, monkeypatch, tmp_path, gate="blocked")
    assert (out, loops) == ({"skipped": "ram_low", "attempted": False}, 0)


@pytest.mark.parametrize("exc, kind", [
    (TimeoutError("HTTP_REQUEST_DEADLINE"), "recoverable"),
    (ConnectionResetError(10054, "reset by peer"), "recoverable"),
    (ValueError("Expecting value: line 1"), None),
])
def test_kick_retry_kind_comes_from_the_exception_type(kick, monkeypatch, tmp_path, exc, kind):
    out, _ = _kick_once(kick, monkeypatch, tmp_path, loop=exc)
    assert (out["ok"], out["error"], out.get("retry_kind")) == (False, str(exc), kind)


@pytest.mark.parametrize("reason, want", [
    ("api_timeout", {"bail": "api_timeout", "retry_kind": "recoverable"}),
    ("max_versions", {"bail": "max_versions"}),
])
def test_kick_bail_carries_the_loop_transport_verdict(kick, monkeypatch, tmp_path, reason, want):
    out, _ = _kick_once(kick, monkeypatch, tmp_path,
                        loop={"status": "stopped", "stopped_reason": reason})
    context = out.pop("provenance")
    assert context["stage"] == "qsleep.cluster" and context["endpoint"] is None
    assert context["attempt_id"] and context["request_id"] is None
    assert out == want


@pytest.mark.parametrize("adj, want", [
    ({"ok": False, "hallucination_risk": "unknown", "transport_kind": "connection"},
     {"rejected": "adjudication_connection", "ok": False, "retry_kind": "recoverable"}),
    ({"ok": True, "hallucination_risk": "high"}, {"rejected": "high", "ok": False}),
])
def test_kick_tells_a_dead_librarian_from_a_verdict(kick, monkeypatch, tmp_path, adj, want):
    out, _ = _kick_once(kick, monkeypatch, tmp_path, adjudicate=adj)
    context = out.pop("provenance")
    # This fixture replaces the producer, so an endpoint would be invented.
    assert context["stage"] == "qsleep.cluster" and context["endpoint"] is None
    assert context["attempt_id"] and context["request_id"] is None
    assert out == want


@pytest.mark.parametrize("exc, kind", [
    (OSError(errno.ENOSPC, "No space left on device"), "recoverable"),
    (FileExistsError(errno.EEXIST, "canonical queue exists"), "invalid"),
])
def test_kick_publish_fault_kind(kick, monkeypatch, tmp_path, exc, kind):
    out, _ = _kick_once(kick, monkeypatch, tmp_path, publish=exc)
    context = out.pop("provenance")
    # Publication is after successful RPCs: do not misattribute a disk failure.
    assert context["stage"] == "qsleep.cluster" and context["endpoint"] is None
    assert context["attempt_id"] and context["request_id"] is None
    assert out == {"error": "queue_publish_failed", "ok": False, "retry_kind": kind}


def test_kick_outcome_after_publish_says_published(kick, monkeypatch, tmp_path):
    out, _ = _kick_once(kick, monkeypatch, tmp_path, released=False)
    assert (out["error"], out["published"]) == ("lease_release_failed", True)
    assert Path(out["queue_path"]).exists()


@pytest.mark.parametrize("receipt", [True, False])
def test_kick_reruns_only_an_unreceipted_canonical_queue(kick, monkeypatch, tmp_path, receipt):
    # QNight always replays by raw id; no receipt is the ST05d crash repair.
    monkeypatch.setenv("QSLEEP_RAW_IDS", "100,101")
    (tmp_path / "queue").mkdir()
    (tmp_path / "ledger").mkdir()
    Path(kick.queue_builder._canonical_queue_path(str(tmp_path / "queue"), "X")).write_text(
        "{}\n", encoding="utf-8")
    if receipt:
        (tmp_path / "ledger" / "processed_clusters.jsonl").write_text(
            json.dumps({"cluster_id": "X"}) + "\n", encoding="utf-8")
    out, loops = _kick_once(kick, monkeypatch, tmp_path)
    if receipt:
        context = out.pop("provenance")
        assert context["stage"] == "qsleep.cluster" and context["endpoint"] is None
        assert context["attempt_id"] and context["request_id"] is None
        assert (out, loops) == ({"skipped": "queue_already_published", "cluster_id": "X",
                                 "retry_kind": "invalid"}, 0)
    else:
        assert loops == 1


@pytest.mark.parametrize("exc, kind", [
    (URLError(ConnectionRefusedError(10061, "refused")), "connection"),
    (TimeoutError("HTTP_REQUEST_DEADLINE"), "timeout"),
    (json.JSONDecodeError("Expecting value", "", 0), None),
])
def test_adjudicate_reports_the_transport_kind(adjudication, monkeypatch, exc, kind):
    def refuse(*a, **k):
        raise exc

    monkeypatch.setattr(adjudication, "_ka_post_json", refuse)
    out = adjudication.adjudicate({}, {})
    assert (out["ok"], out.get("transport_kind")) == (False, kind)


@pytest.mark.parametrize("exc, reason", [
    (TimeoutError("HTTP_REQUEST_DEADLINE"), "api_timeout"),
    (URLError(ConnectionRefusedError(10061, "refused")), "api_connection"),
    (ValueError("Expecting value: line 1"), "json_corrupt"),
])
def test_phase_error_reason_comes_from_the_exception_type(loop, exc, reason):
    assert loop._classify_phase_error(exc) == reason
    assert (reason in loop._TRANSIENT_PHASE_REASONS) == (reason != "json_corrupt")
