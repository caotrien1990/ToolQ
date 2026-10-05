"""B25a: WHY-tests for the adopted observability `stamp_age_seconds` refactor.

Room FIX_TOOLQ_1809 deferred item C3 (CLAULTN_AUDIT_20260924.md): a naive `ts_utc`
was being read as local time, so the snapshot age drifted by exactly the UTC
offset. The fix pulls the inline tz-aware-only parse out of `snapshot()` into a
shared `stamp_age_seconds()` that returns NO age for a naive stamp -- a stamp with
no knowable zone cannot have a knowable age, so it must read as stale, never as a
wrong-offset "fresh" value.

HTTP is never touched here; `snapshot()` only reads a local metrics artifact.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

REPO = next(p for p in Path(__file__).resolve().parents if (p / "pyproject.toml").exists())
if str(REPO / "bin") not in sys.path:
    sys.path.insert(0, str(REPO / "bin"))

import clm_lib.observability as obs  # noqa: E402

NOW = datetime(2026, 10, 5, 12, 0, 0, tzinfo=timezone.utc)


def _write_metrics(home: Path, ts_utc) -> Path:
    mdir = home / "metrics"
    mdir.mkdir(parents=True, exist_ok=True)
    (mdir / "metrics.json").write_text(json.dumps({"ts_utc": ts_utc, "db": {}}), encoding="utf-8")
    return home


def test_stamp_age_seconds_exists_and_is_shared():
    # WHY: the C3 fix is a single shared rule, not another inline copy; the name
    # must exist for dashboard_publisher (untracked, room1809) to reuse it.
    assert callable(getattr(obs, "stamp_age_seconds", None))


@pytest.mark.parametrize("stamp,expected", [
    ("2026-10-05T11:59:00+00:00", 60.0),
    ("2026-10-05T11:59:00Z", 60.0),
    ("2026-10-05T13:59:00+02:00", 60.0),
])
def test_stamp_age_seconds_tz_aware_returns_true_age(stamp, expected):
    # WHY: a tz-aware stamp has a knowable age regardless of the offset spelling;
    # before the fix a non-UTC offset was misread, drifting the age by that offset.
    assert obs.stamp_age_seconds(stamp, NOW) == pytest.approx(expected)


@pytest.mark.parametrize("bad", [
    "2026-10-05T11:59:00",
    "not-a-date",
    None,
    123,
])
def test_stamp_age_seconds_unknowable_stamp_returns_none(bad):
    # WHY: a naive or broken stamp must yield NO age (None), never a guessed one;
    # guessing is what made a naive ts_utc look fresh at the wrong offset.
    assert obs.stamp_age_seconds(bad, NOW) is None


def test_snapshot_naive_stamp_reads_stale_not_fresh(tmp_path):
    # WHY (integration): the observable C3 contract -- a naive ts_utc must surface
    # as stale (age None), so the dashboard never trusts a zone-less stamp.
    home = _write_metrics(tmp_path, "2026-10-05T11:59:00")
    r = obs.snapshot(home, now=NOW)
    assert r["age_seconds"] is None
    assert r["stale"] is True


def test_snapshot_tz_aware_fresh_stamp_is_not_stale(tmp_path):
    # WHY: a fresh tz-aware stamp is the healthy path the fix must not break.
    fresh = (NOW - timedelta(seconds=60)).isoformat()
    home = _write_metrics(tmp_path, fresh)
    r = obs.snapshot(home, now=NOW)
    assert r["age_seconds"] == pytest.approx(60.0)
    assert r["stale"] is False
