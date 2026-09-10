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

Style: pytest + tmp sqlite db. Loads resident/runner via importlib so we never
touch the live librarian.db or the live ledger.
"""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import time
from pathlib import Path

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
    assert n == 1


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
