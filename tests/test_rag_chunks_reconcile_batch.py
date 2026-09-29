"""P6b 2026-09-29: clm_rag_chunks_reconcile backfills in bounded, locked batches.

Measured on prod before this change (120,808 candidates): one pass loaded every
candidate's raw text and wrote a 557 MiB manifest at 3.3 GB RSS, took no lock,
and gave up on a busy DB after 5 s. Each test pins one property that makes a
prod ``--apply`` safe to run in slices:

- a run touches at most ``--limit`` points and a rerun continues where it stopped;
- a batch commits as a unit, and the manifest's inverse ops name committed chunks only;
- discovery never reads raw text, so its memory does not grow with the backlog;
- the gate and the live-chunk check are re-read inside the write transaction;
- ``--apply`` holds the ``distill`` runlock and yields to any foreign writer;
- ``--max-seconds`` stays below the runlock TTL, which taskkills an older holder;
- every apply run keeps its own manifest;
- a missing ``--db`` is never created, and no test reaches the live defaults.

The fixture tests in bin/clm_rag_chunks_reconcile_test.py sit outside
``testpaths``, so the suite never ran them; importing their classes here
collects them.
"""

from __future__ import annotations

import json
import sqlite3
import tracemalloc
from pathlib import Path

import pytest

import clm_rag_chunks_reconcile as recon
from clm_rag_chunks_reconcile_test import (  # noqa: F401  (TestCases collected here)
    DiscoverCandidatesEdgeCasesTest,
    ReconcileApplyTest,
    ReconcileDryRunTest,
    _insert_chunk,
    _insert_point,
    _insert_raw_turn,
    _make_fixture_db,
)


def _seed(db: Path, actionable: int, *, prompt: str = "backfill me", excluded: int = 0) -> list[int]:
    _make_fixture_db(db)
    conn = sqlite3.connect(db)
    ids = [_insert_point(conn, _insert_raw_turn(conn, user_prompt=f"{prompt} {i}"),
                         verify_status="pending")
           for i in range(actionable)]
    for i in range(excluded):
        _insert_point(conn, _insert_raw_turn(conn, user_prompt=f"held {i}"),
                      verify_status="pending", qwen_verify_status="quarantine")
    conn.commit()
    conn.close()
    return ids


def _live_chunks(db: Path) -> list[int]:
    conn = sqlite3.connect(db)
    try:
        return sorted(r[0] for r in conn.execute(
            "SELECT point_id FROM rag_chunks WHERE COALESCE(deleted_at,'')=''"))
    finally:
        conn.close()


def _summary(db: Path, **kw) -> recon.ReconcileSummary:
    return recon.ReconcileSummary(db_path=str(db), mode="apply", generated_at="t", **kw)


def _lock_spy(monkeypatch, *, lock: str | None = "lockfile", busy: str | None = None) -> list:
    """Keep main() off the real ToolQ/locks and record what it asked for."""
    calls: list = []

    def acquire(name):
        calls.append(("lock", name))
        return lock

    def foreign(name):
        calls.append(("busy", name))
        return busy

    monkeypatch.setattr(recon, "acquire_singleton_lock", acquire)
    monkeypatch.setattr(recon, "foreign_writer_running", foreign)
    return calls


@pytest.fixture(autouse=True)
def _no_live_paths(tmp_path, monkeypatch):
    """Measured 2026-09-29: a mutant run without this pin created the live
    D:/BR/ToolQ_distill and wrote two apply manifests into it. Pin both defaults
    for every test function here, not only for the tests that remember to."""
    monkeypatch.setattr(recon, "DEFAULT_MANIFEST_DIR", tmp_path / "mf")
    monkeypatch.setattr(recon, "DEFAULT_DB", tmp_path / "default_db_unset.db")


def test_the_live_defaults_are_pinned_for_every_test(tmp_path):
    assert recon.DEFAULT_MANIFEST_DIR == tmp_path / "mf"
    assert Path(recon.parse_args([]).db) == tmp_path / "default_db_unset.db"


def test_limit_bounds_a_run_and_a_rerun_continues(tmp_path):
    db = tmp_path / "f.db"
    ids = _seed(db, 7)
    for expected, reason in ((ids[0:3], "limit"), (ids[3:6], "limit"), (ids[6:], "complete")):
        conn = recon.open_db(str(db), readonly=False)
        s = recon.run(conn, str(db), apply=True, limit=3, batch_size=2)
        conn.close()
        assert [c.dp_id for c in s.targets] == expected
        assert s.applied_count == len(expected)
        assert (s.stopped_reason, s.last_dp_id) == (reason, expected[-1])
    assert _live_chunks(db) == ids
    conn = recon.open_db(str(db), readonly=False)
    s = recon.run(conn, str(db), apply=True, limit=3)
    conn.close()
    assert (s.applied_count, s.targets, s.stopped_reason) == (0, [], "complete")


class _FailSecondCommit(sqlite3.Connection):
    commits = 0

    def commit(self):
        self.commits += 1
        if self.commits == 2:
            raise sqlite3.OperationalError("injected commit failure")
        super().commit()


def test_a_failed_batch_leaves_no_rows_and_no_inverse_ops(tmp_path):
    db = tmp_path / "f.db"
    ids = _seed(db, 4)
    conn = sqlite3.connect(str(db), factory=_FailSecondCommit)
    s = _summary(db)
    with pytest.raises(sqlite3.OperationalError, match="injected"):
        recon.run(conn, str(db), apply=True, batch_size=2, summary=s)
    assert not conn.in_transaction
    conn.close()
    assert _live_chunks(db) == ids[:2]
    assert [op["dp_id"] for op in s.inverse_ops] == ids[:2]
    assert (s.applied_count, s.last_dp_id) == (2, ids[1])
    assert [c.new_chunk_id is None for c in s.targets] == [False, False, True, True]


def test_a_batch_sqlite_rolled_back_itself_is_not_reported_as_applied(tmp_path, monkeypatch):
    db = tmp_path / "f.db"
    _seed(db, 3)
    real_apply_one = recon.apply_one
    calls = []

    def disk_full_on_second(conn, c):
        calls.append(c.dp_id)
        if len(calls) == 2:
            conn.rollback()  # what SQLite does on SQLITE_FULL / IOERR
            raise sqlite3.OperationalError("database or disk is full")
        return real_apply_one(conn, c)

    monkeypatch.setattr(recon, "apply_one", disk_full_on_second)
    conn = recon.open_db(str(db), readonly=False)
    s = _summary(db)
    with pytest.raises(sqlite3.OperationalError, match="disk is full"):
        recon.run(conn, str(db), apply=True, batch_size=3, summary=s)
    conn.close()
    assert _live_chunks(db) == []
    assert (s.applied_count, s.inverse_ops) == (0, [])


def test_one_bad_point_does_not_sink_its_batch(tmp_path, monkeypatch):
    db = tmp_path / "f.db"
    ids = _seed(db, 3)
    real_build = recon.build_chunk_text

    def build(turn, point):
        if turn.user_prompt.endswith(" 1"):
            raise ValueError("integrity: mojibake")
        return real_build(turn, point)

    monkeypatch.setattr(recon, "build_chunk_text", build)
    conn = recon.open_db(str(db), readonly=False)
    s = recon.run(conn, str(db), apply=True, batch_size=3)
    conn.close()
    assert _live_chunks(db) == [ids[0], ids[2]]
    assert (s.applied_count, s.error_count) == (2, 1)
    assert s.errors == [{"dp_id": ids[1], "error": "ValueError:integrity: mojibake"}]


def test_the_error_list_is_capped_but_every_error_is_counted(tmp_path, monkeypatch):
    db = tmp_path / "f.db"
    ids = _seed(db, 3)
    monkeypatch.setattr(recon, "MANIFEST_MAX_ERRORS", 1)
    monkeypatch.setattr(recon, "build_chunk_text", lambda *_: 1 / 0)
    conn = recon.open_db(str(db), readonly=False)
    s = recon.run(conn, str(db), apply=True, batch_size=2)
    conn.close()
    assert (s.error_count, [e["dp_id"] for e in s.errors]) == (3, ids[:1])


def test_the_batch_holds_the_write_lock_from_begin(tmp_path, monkeypatch):
    """A DEFERRED batch reads first and upgrades later; in WAL a writer that
    commits in between makes that upgrade fail SQLITE_BUSY_SNAPSHOT at once."""
    db = tmp_path / "f.db"
    ids = _seed(db, 2)
    real_apply_one = recon.apply_one
    blocked = []

    def probe(conn, c):
        if not blocked:
            other = sqlite3.connect(db, timeout=0)
            try:
                other.execute("BEGIN IMMEDIATE")
                other.execute("UPDATE raw_turns SET project = project")
                other.commit()
                blocked.append(False)
            except sqlite3.OperationalError:
                blocked.append(True)
            finally:
                other.close()
        return real_apply_one(conn, c)

    monkeypatch.setattr(recon, "apply_one", probe)
    conn = recon.open_db(str(db), readonly=False)
    recon.run(conn, str(db), apply=True)
    conn.close()
    assert blocked == [True]
    assert _live_chunks(db) == ids


def test_apply_one_refuses_to_run_outside_a_transaction(tmp_path):
    db = tmp_path / "f.db"
    _seed(db, 1)
    conn = recon.open_db(str(db), readonly=False)
    s = _summary(db)
    recon.discover(conn, s)
    assert not conn.in_transaction
    with pytest.raises(RuntimeError, match="transaction"):
        recon.apply_one(conn, s.targets[0])
    conn.close()
    assert _live_chunks(db) == []


def test_gate_and_live_chunk_are_rechecked_inside_the_write_transaction(tmp_path):
    db = tmp_path / "f.db"
    ids = _seed(db, 4)
    conn = recon.open_db(str(db), readonly=False)
    s = _summary(db)
    recon.discover(conn, s)
    assert [c.dp_id for c in s.targets] == ids
    other = sqlite3.connect(db)  # another writer, between discovery and apply
    other.execute("UPDATE distilled_points SET qwen_verify_status='quarantine' WHERE id=?", (ids[0],))
    rt1 = other.execute("SELECT raw_turn_id FROM distilled_points WHERE id=?", (ids[1],)).fetchone()[0]
    _insert_chunk(other, ids[1], rt1)
    other.execute("UPDATE distilled_points SET deleted_at='2026-09-29T00:00:00Z' WHERE id=?", (ids[2],))
    other.commit()
    other.close()
    recon.apply_targets(conn, s)
    conn.close()
    assert (s.applied_count, s.skipped_count) == (1, 3)
    assert _live_chunks(db) == [ids[1], ids[3]]  # ids[1] once: no duplicate chunk


def test_discovery_memory_does_not_grow_with_raw_text(tmp_path):
    db = tmp_path / "f.db"
    _make_fixture_db(db)
    conn = sqlite3.connect(db)
    big = "x" * 1_000_000
    for i in range(30):
        _insert_point(conn, _insert_raw_turn(conn, user_prompt=f"big {i} {big}",
                                             assistant_response=big), verify_status="pending")
    conn.commit()
    conn.close()
    ro = recon.open_db(str(db), readonly=True)
    tracemalloc.start()
    try:
        s = recon.run(ro, str(db), apply=False, limit=5)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
        ro.close()
    assert s.bucket_counts == {"legit_never_indexed": 30}
    assert peak < 8_000_000, peak  # the DB holds 60 MB of raw text


def test_manifest_is_a_bounded_summary_without_raw_text(tmp_path):
    db = tmp_path / "f.db"
    ids = _seed(db, 45, prompt="SENTINEL-RAW-PROMPT", excluded=3)
    ro = recon.open_db(str(db), readonly=True)
    s = recon.run(ro, str(db), apply=False, limit=5)
    ro.close()
    path = tmp_path / "m.json"
    recon.write_manifest(s, path)
    text = path.read_text(encoding="utf-8")
    payload = json.loads(text)
    assert "SENTINEL-RAW-PROMPT" not in text
    assert payload["target_ids"] == ids[:5]
    assert payload["bucket_counts"] == {"legit_never_indexed": 45, "excluded": 3}
    assert payload["sample_ids"]["legit_never_indexed"] == ids[:recon.MANIFEST_SAMPLE_IDS]
    assert payload["bucket_id_range"]["legit_never_indexed"] == [ids[0], ids[-1]]
    assert payload["remaining_actionable"] == 45


def test_start_after_id_steps_past_a_stuck_point(tmp_path):
    db = tmp_path / "f.db"
    ids = _seed(db, 4)
    conn = recon.open_db(str(db), readonly=False)
    s = recon.run(conn, str(db), apply=True, start_after_id=ids[1])
    conn.close()
    assert [c.dp_id for c in s.targets] == ids[2:]
    assert _live_chunks(db) == ids[2:]


def test_time_budget_stops_between_batches(tmp_path):
    db = tmp_path / "f.db"
    ids = _seed(db, 6)
    conn = recon.open_db(str(db), readonly=False)
    # Each committed chunk "costs" 100 s, so the budget runs out after one batch.
    s = recon.run(conn, str(db), apply=True, batch_size=2, max_seconds=150,
                  clock=lambda: 100.0 * len(_live_chunks(db)))
    conn.close()
    assert (s.stopped_reason, s.applied_count) == ("max_seconds", 2)
    assert _live_chunks(db) == ids[:2]


def test_discovery_time_counts_against_the_budget(tmp_path):
    # The runlock TTL runs from acquisition and a cold prod discovery took 51 s,
    # so the budget starts before discovery, not after it.
    db = tmp_path / "f.db"
    _seed(db, 3)
    ticks = iter([0.0])
    conn = recon.open_db(str(db), readonly=False)
    s = recon.run(conn, str(db), apply=True, batch_size=1, max_seconds=50,
                  clock=lambda: next(ticks, 100.0))
    conn.close()
    assert (s.stopped_reason, s.applied_count) == ("max_seconds", 0)
    assert _live_chunks(db) == []


@pytest.mark.parametrize("lock,busy", [(None, None), ("lockfile", "vector (pid=1)")])
def test_apply_yields_to_a_held_lock_or_a_foreign_writer(tmp_path, monkeypatch, capsys, lock, busy):
    db = tmp_path / "f.db"
    _seed(db, 2)
    calls = _lock_spy(monkeypatch, lock=lock, busy=busy)
    monkeypatch.setattr(recon, "DEFAULT_MANIFEST_DIR", tmp_path / "mf")
    assert recon.main(["--db", str(db), "--apply"]) == recon.EXIT_SKIPPED_OVERLAP
    assert calls[0] == ("lock", "distill")
    assert _live_chunks(db) == []
    assert not (tmp_path / "mf").exists()
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["skipped_overlap"] is True


def test_apply_runs_under_the_distill_lock_and_a_dry_run_takes_none(tmp_path, monkeypatch):
    db = tmp_path / "f.db"
    ids = _seed(db, 2)
    calls = _lock_spy(monkeypatch)
    monkeypatch.setattr(recon, "DEFAULT_MANIFEST_DIR", tmp_path / "mf")
    assert recon.main(["--db", str(db)]) == 0
    assert calls == []
    assert _live_chunks(db) == []
    assert recon.main(["--db", str(db), "--apply"]) == 0
    assert calls == [("lock", "distill"), ("busy", "distill")]
    assert _live_chunks(db) == ids


@pytest.mark.parametrize("value", [0, recon.STALE_AFTER_S, recon.STALE_AFTER_S + 1])
def test_max_seconds_must_stay_below_the_runlock_ttl(tmp_path, monkeypatch, value):
    calls = _lock_spy(monkeypatch)
    with pytest.raises(SystemExit) as exc:
        recon.main(["--db", str(tmp_path / "none.db"), "--apply", "--max-seconds", str(value)])
    assert exc.value.code == 2
    assert calls == []  # refused before the lock


@pytest.mark.parametrize("apply", [False, True])
def test_a_missing_db_is_never_created_and_reserves_no_manifest(tmp_path, monkeypatch, apply):
    calls = _lock_spy(monkeypatch)
    db = tmp_path / "typo.db"
    with pytest.raises(sqlite3.OperationalError):
        recon.main(["--db", str(db)] + (["--apply"] if apply else []))
    assert not db.exists()
    assert not (tmp_path / "mf").exists()
    assert calls == ([("lock", "distill"), ("busy", "distill")] if apply else [])


def test_a_db_path_with_uri_metacharacters_opens_that_file(tmp_path):
    db = tmp_path / "a b#c%d" / "f.db"
    db.parent.mkdir()
    _make_fixture_db(db)
    for readonly in (True, False):
        conn = recon.open_db(str(db), readonly=readonly)
        opened = conn.execute("PRAGMA database_list").fetchone()[2]
        conn.close()
        assert Path(opened) == db
    assert sorted(p.name for p in tmp_path.iterdir()) == ["a b#c%d"]


def test_every_apply_run_keeps_its_own_manifest(tmp_path, monkeypatch):
    db = tmp_path / "f.db"
    ids = _seed(db, 4)
    _lock_spy(monkeypatch)
    mf = tmp_path / "mf"
    monkeypatch.setattr(recon, "DEFAULT_MANIFEST_DIR", mf)
    for _ in range(3):
        assert recon.main(["--db", str(db), "--apply", "--limit", "1"]) == 0
    files = sorted(mf.glob("reconcile_apply_manifest_*.json"))
    assert [json.loads(f.read_text(encoding="utf-8"))["inverse_ops"][0]["dp_id"]
            for f in files] == ids[:3]
    # An explicit --manifest that already exists is refused before any write.
    assert recon.main(["--db", str(db), "--apply", "--manifest", str(files[0])]) == 2
    assert _live_chunks(db) == ids[:3]


def test_writer_waits_like_distill_and_the_dry_run_cannot_write(tmp_path):
    db = tmp_path / "f.db"
    _make_fixture_db(db)
    rw = recon.open_db(str(db), readonly=False)
    assert rw.execute("PRAGMA busy_timeout").fetchone()[0] == 60000
    rw.close()
    ro = recon.open_db(str(db), readonly=True)
    assert ro.execute("PRAGMA query_only").fetchone()[0] == 1
    ro.close()
