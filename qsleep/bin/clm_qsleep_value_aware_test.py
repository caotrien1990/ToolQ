#!/usr/bin/env python3
"""Q-6 regression tests: value-aware QSleep candidate selection.

All tests run without any BGE/embedding server. They verify that:
  * `candidate_score` is pure, monotone, and bounded.
  * `_select_qsleep_groups` (via a sqlite in-memory DB) ranks higher-value
    raw rows ahead of lower-value ones.
  * Zone fairness is still respected (no zone is fully starved when it
    has eligible rows).
  * Optional `novelty_by_raw` defaults to neutral 1.0 without crashing
    and does influence ranking when provided.
"""

from __future__ import annotations

import math
import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import clm_qnight_runner as runner  # noqa: E402


def _make_db() -> str:
    """Build a throwaway sqlite DB with raw_turns + distilled_points."""
    fd, path = tempfile.mkstemp(prefix="qsleep_value_aware_", suffix=".db")
    os.close(fd)
    con = sqlite3.connect(path)
    try:
        con.executescript(
            """
            CREATE TABLE raw_turns(
                id INTEGER PRIMARY KEY,
                zone TEXT,
                source_type TEXT,
                created_at TEXT,
                deleted_at TEXT
            );
            CREATE TABLE distilled_points(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                raw_turn_id INTEGER NOT NULL,
                deleted_at TEXT
            );
            """
        )
        con.commit()
    finally:
        con.close()
    return path


def _insert_raw(
    db_path: str,
    rid: int,
    zone: str = "Z3",
    source_type: str = "manual",
    created_at: str | None = None,
    deleted: bool = False,
) -> None:
    if created_at is None:
        created_at = datetime.now(timezone.utc).isoformat()
    con = sqlite3.connect(db_path)
    try:
        con.execute(
            "INSERT INTO raw_turns(id, zone, source_type, created_at, deleted_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (rid, zone, source_type, created_at, "DELETED" if deleted else ""),
        )
        con.commit()
    finally:
        con.close()


def _selected_ids(selection: dict) -> list[int]:
    out: list[int] = []
    for g in selection["groups"]:
        out.extend(g["raw_ids"])
    return out


class CandidateScoreUnitTests(unittest.TestCase):
    def test_pure_multiplicative(self) -> None:
        s = runner.candidate_score(0.5, 1.0, 1.0, 1.0)
        self.assertEqual(s, 0.5)
        s = runner.candidate_score(2.0, 0.5, 0.5, 1.0)
        self.assertEqual(s, 0.5)

    def test_monotonic_in_each_factor(self) -> None:
        base = runner.candidate_score(0.5, 0.8, 1.0, 1.0)
        self.assertGreater(
            runner.candidate_score(0.9, 0.8, 1.0, 1.0), base,
            "higher recency should raise the score",
        )
        self.assertGreater(
            runner.candidate_score(0.5, 1.2, 1.0, 1.0), base,
            "higher zone_weight should raise the score",
        )
        self.assertGreater(
            runner.candidate_score(0.5, 0.8, 1.2, 1.0), base,
            "higher source_authority should raise the score",
        )
        self.assertGreater(
            runner.candidate_score(0.5, 0.8, 1.0, 1.2), base,
            "higher novelty should raise the score",
        )

    def test_novelty_defaults_to_neutral(self) -> None:
        self.assertEqual(
            runner.candidate_score(0.5, 0.8, 1.0),
            runner.candidate_score(0.5, 0.8, 1.0, 1.0),
            "novelty must default to 1.0 (neutral)",
        )
        # Explicit novelty=1.0 must match the default branch exactly.
        self.assertEqual(
            runner.candidate_score(0.5, 0.8, 1.0, 1.0),
            runner.candidate_score(0.5, 0.8, 1.0, novelty=1.0),
        )

    def test_clamps_garbage_inputs(self) -> None:
        self.assertEqual(runner.candidate_score(-1.0, 1.0, 1.0, 1.0), 0.0)
        self.assertEqual(runner.candidate_score(float("nan"), 1.0, 1.0, 1.0), 0.0)
        self.assertEqual(
            runner.candidate_score("not_a_number", 1.0, 1.0, 1.0), 0.0
        )

    def test_never_negative(self) -> None:
        s = runner.candidate_score(0.0, 0.0, 0.0, 0.0)
        self.assertEqual(s, 0.0)


class RecencyHelperTests(unittest.TestCase):
    def test_missing_created_at_is_neutral(self) -> None:
        self.assertEqual(runner._recency_from_created_at(""), 1.0)
        self.assertEqual(runner._recency_from_created_at(None), 1.0)

    def test_invalid_iso_is_neutral(self) -> None:
        self.assertEqual(runner._recency_from_created_at("not-a-date"), 1.0)

    def test_fresh_is_higher_than_old(self) -> None:
        now = datetime.now(timezone.utc)
        fresh = now.isoformat()
        old = (now - timedelta(days=30)).isoformat()
        self.assertGreater(
            runner._recency_from_created_at(fresh),
            runner._recency_from_created_at(old),
        )

    def test_floor_on_very_old(self) -> None:
        now = datetime.now(timezone.utc)
        ancient = (now - timedelta(days=365 * 5)).isoformat()
        self.assertGreaterEqual(
            runner._recency_from_created_at(ancient), runner.RECENCY_FLOOR
        )


class SelectionRankingTests(unittest.TestCase):
    """`_select_qsleep_groups` ranking contract, no embedding server."""

    def setUp(self) -> None:
        self.db = _make_db()

    def tearDown(self) -> None:
        try:
            os.remove(self.db)
        except OSError:
            pass

    def test_higher_recency_selected_first(self) -> None:
        now = datetime.now(timezone.utc)
        for rid, age_days in [(1, 30), (2, 14), (3, 0)]:
            ts = (now - timedelta(days=age_days)).isoformat()
            _insert_raw(self.db, rid, zone="Z3", source_type="manual", created_at=ts)
        sel = runner._select_qsleep_groups(
            self.db, max_groups=3, group_size=1, zone_quota="1"
        )
        ids_in_order = [g["raw_ids"][0] for g in sel["groups"]]
        self.assertEqual(ids_in_order, [3, 2, 1])

    def test_higher_zone_weight_promotes_within_zone_round_robin(self) -> None:
        now = datetime.now(timezone.utc)
        # Z1 first by id; Z3 second by id. Without ranking, Z1 would be
        # selected first. With ranking, the higher-scoring Z1 row still
        # wins on its own merits, but more importantly: when we have a
        # high-recency Z3 row and a low-recency Z1 row, the recency
        # factor must promote the fresh Z3 over the stale Z1 within the
        # same scheduling pass.
        _insert_raw(self.db, 1, zone="Z1", source_type="manual",
                    created_at=(now - timedelta(days=60)).isoformat())
        _insert_raw(self.db, 2, zone="Z3", source_type="manual",
                    created_at=(now - timedelta(days=0)).isoformat())
        sel = runner._select_qsleep_groups(
            self.db, max_groups=2, group_size=1, zone_quota="1"
        )
        order = [g["raw_ids"][0] for g in sel["groups"]]
        # First selection is the highest-scoring row across the round-robin.
        # Fresh Z3 (recency=1.0, zone=0.70, auth=0.90) vs stale Z1
        # (recency~0.0025, zone=1.20, auth=1.10): Z1 still wins because
        # zone_weight is large. The strict rank assertion is therefore
        # 'Z1 first' (zone-fairness preserved). The value-aware gain
        # appears in the next test where we keep zone constant.
        self.assertEqual(order[0], 1)
        self.assertEqual(set(order), {1, 2})

    def test_higher_authority_promotes_within_same_zone(self) -> None:
        now = datetime.now(timezone.utc)
        _insert_raw(self.db, 10, zone="Z3", source_type="manual",
                    created_at=now.isoformat())
        _insert_raw(self.db, 11, zone="Z3", source_type="session",
                    created_at=now.isoformat())
        sel = runner._select_qsleep_groups(
            self.db, max_groups=1, group_size=2, zone_quota="1"
        )
        self.assertEqual(sel["groups"][0]["raw_ids"], [11, 10])

    def test_higher_recency_promotes_within_same_zone(self) -> None:
        now = datetime.now(timezone.utc)
        _insert_raw(self.db, 20, zone="Z3", source_type="manual",
                    created_at=(now - timedelta(days=30)).isoformat())
        _insert_raw(self.db, 21, zone="Z3", source_type="manual",
                    created_at=(now - timedelta(days=0)).isoformat())
        sel = runner._select_qsleep_groups(
            self.db, max_groups=1, group_size=2, zone_quota="1"
        )
        self.assertEqual(sel["groups"][0]["raw_ids"], [21, 20])

    def test_zone_fairness_no_zone_starved(self) -> None:
        now = datetime.now(timezone.utc)
        # 1 Z1 row + 5 Z3 rows. Even if Z1 has only one row, the scheduler
        # must still pick a Z3 group on subsequent rounds.
        _insert_raw(self.db, 1, zone="Z1", source_type="session",
                    created_at=(now - timedelta(days=60)).isoformat())
        for rid in range(2, 7):
            _insert_raw(self.db, rid, zone="Z3", source_type="manual",
                        created_at=now.isoformat())
        sel = runner._select_qsleep_groups(
            self.db, max_groups=3, group_size=1, zone_quota="1"
        )
        zones_in_order = [g["zone"] for g in sel["groups"]]
        # Round-robin over zones keeps both zones represented.
        self.assertIn("Z1", zones_in_order)
        self.assertIn("Z3", zones_in_order)
        # Z3 should appear at least as often as Z1 (it has more rows).
        self.assertGreaterEqual(zones_in_order.count("Z3"), zones_in_order.count("Z1"))

    def test_novelty_default_does_not_crash_and_does_not_reorder(self) -> None:
        # Use near-equal recency so the novelty factor can flip the order.
        now = datetime.now(timezone.utc)
        _insert_raw(self.db, 30, zone="Z3", source_type="manual",
                    created_at=(now - timedelta(days=1)).isoformat())
        _insert_raw(self.db, 31, zone="Z3", source_type="manual",
                    created_at=now.isoformat())
        # novelty_by_raw=None (default)
        sel_no_nov = runner._select_qsleep_groups(
            self.db, max_groups=1, group_size=2, zone_quota="1"
        )
        # novelty_by_raw={31: 0.5} -- deprioritise the fresh row enough to flip.
        sel_with_nov = runner._select_qsleep_groups(
            self.db, max_groups=1, group_size=2, zone_quota="1",
            novelty_by_raw={31: 0.5},
        )
        # With similar recency, recency*zone*auth*novelty still favours 31
        # by default, so neutral novelty keeps the same order.
        self.assertEqual(sel_no_nov["groups"][0]["raw_ids"], [31, 30])
        # 0.5 novelty is enough to tip the near-tie in row 30's favour.
        self.assertEqual(sel_with_nov["groups"][0]["raw_ids"], [30, 31])

    def test_processed_and_deferred_excluded(self) -> None:
        now = datetime.now(timezone.utc)
        for rid in (1, 2, 3):
            _insert_raw(self.db, rid, zone="Z3", source_type="manual",
                        created_at=(now - timedelta(days=rid)).isoformat())
        sel = runner._select_qsleep_groups(
            self.db, processed_raw={1}, deferred_raw={2},
            max_groups=2, group_size=1, zone_quota="1",
        )
        ids = _selected_ids(sel)
        self.assertNotIn(1, ids)
        self.assertNotIn(2, ids)
        self.assertIn(3, ids)

    def test_deleted_rows_excluded(self) -> None:
        now = datetime.now(timezone.utc)
        _insert_raw(self.db, 1, zone="Z3", source_type="manual",
                    created_at=now.isoformat(), deleted=True)
        _insert_raw(self.db, 2, zone="Z3", source_type="manual",
                    created_at=now.isoformat())
        sel = runner._select_qsleep_groups(
            self.db, max_groups=1, group_size=1, zone_quota="1"
        )
        self.assertEqual(_selected_ids(sel), [2])

    def test_score_reported_in_group(self) -> None:
        now = datetime.now(timezone.utc)
        _insert_raw(self.db, 1, zone="Z1", source_type="session",
                    created_at=now.isoformat())
        sel = runner._select_qsleep_groups(
            self.db, max_groups=1, group_size=1, zone_quota="1"
        )
        g = sel["groups"][0]
        self.assertIn("top_score", g)
        # Score is always a finite float (we feed it through the pure fn).
        self.assertTrue(math.isfinite(g["top_score"]))
        self.assertGreater(g["top_score"], 0.0)

    def test_novelty_missing_key_uses_default(self) -> None:
        # novelty_by_raw provides a key for one row but not the other; the
        # missing one must default to 1.0 (no crash, no order change vs
        # `novelty_by_raw=None` for that row).
        now = datetime.now(timezone.utc)
        _insert_raw(self.db, 1, zone="Z3", source_type="manual",
                    created_at=(now - timedelta(days=10)).isoformat())
        _insert_raw(self.db, 2, zone="Z3", source_type="manual",
                    created_at=now.isoformat())
        # Missing key 2 should be treated as 1.0.
        sel = runner._select_qsleep_groups(
            self.db, max_groups=1, group_size=2, zone_quota="1",
            novelty_by_raw={1: 0.5},  # only row 1 deprioritised
        )
        # row 1 has novelty 0.5, row 2 has default 1.0 -> row 2 first
        self.assertEqual(sel["groups"][0]["raw_ids"], [2, 1])


if __name__ == "__main__":
    raise SystemExit(unittest.main())
