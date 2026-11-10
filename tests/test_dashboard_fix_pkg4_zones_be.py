"""Pkg4 K-12 (Q-4) repro + regression (BE): the snapshot-level zones
marker `zones_computed`.

Q-4 pins the unknown signal at the "was it computed" level, NOT at
transport: Publisher.read returns ok:true with zones=[] both before
any snapshot exists and while the coverage cache has never filled, so
ok:true / emptiness cannot distinguish "0 zones for real" from "not
computed yet". The marker defaults False/absent and is True only when
the zones-list phase (names/zones-list in _coverage_zones_compute)
actually ran and wrote its result into the current snapshot -- even
when that result is a genuinely empty list. It is NOT derived from
ok:true, from emptiness, or from any zone's counts_status, and it
travels AS A PAIR with the `zones` key through _merge_last_good.
"""
import json
import sqlite3
import time
from pathlib import Path

from clm_lib import dashboard_publisher as dp

ROOT = Path(__file__).resolve().parents[1]

SCHEMA = """
CREATE TABLE raw_turns (id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT,
    project TEXT, turn_index INTEGER, user_prompt TEXT, assistant_response TEXT,
    status TEXT, created_at TEXT, zone TEXT, deleted_at TEXT, source_path TEXT,
    source_type TEXT, source_line_start INTEGER, source_line_end INTEGER);
CREATE TABLE distilled_points (id INTEGER PRIMARY KEY, raw_turn_id INTEGER,
    subject TEXT, point TEXT, confidence REAL, verify_status TEXT,
    rag_indexed INTEGER, created_at TEXT, deleted_at TEXT);
CREATE TABLE rag_chunks (id INTEGER PRIMARY KEY, deleted_at TEXT);
CREATE TABLE vector_chunks (id INTEGER PRIMARY KEY, deleted_at TEXT);
CREATE TABLE zones (name TEXT PRIMARY KEY);
CREATE TABLE zone_index (zone TEXT, subzone TEXT, raw_turn_id INTEGER,
    deleted_at TEXT);
"""


def _metrics(tmp_path):
    home = tmp_path / "home"
    (home / "metrics").mkdir(parents=True, exist_ok=True)
    path = home / "metrics" / "metrics.json"
    path.write_text(json.dumps(
        {"db": {k: {"rowcount": 999} for k in dp.TABLES},
         "ts_utc": "2026-01-01T00:00:00Z"}), encoding="utf-8")
    return str(path)


def _db(tmp_path, zone_names=("Z1",)):
    db = tmp_path / "fixture.db"
    conn = sqlite3.connect(db)
    conn.executescript(SCHEMA)
    for name in zone_names:
        conn.execute("INSERT INTO zones VALUES (?)", (name,))
    conn.commit()
    conn.close()
    return str(db)


def _cache(zones, computed, **over):
    cache = {"computed_mono": time.monotonic(),
             "coverage": {"status": "ok", "total_raw": 0, "distilled": 0,
                          "pct": 0.0, "by_zone": {}, "computed_at": None,
                          "reason": "test", "exact_live": False,
                          "queue_count": 0, "pend": 0,
                          "pending_breakdown": None},
             "zones": zones, "coverage_exc": None,
             "coverage_degraded_timeout": False, "counts_status": "ok",
             "zones_exc": None, "zones_computed": computed}
    cache.update(over)
    return cache


# ------------------------------------------------------------ collect paths
def test_collect_standalone_marks_zones_computed(tmp_path):
    out = dp.collect(_db(tmp_path), _metrics(tmp_path), budget=5.0)
    assert [z["name"] for z in out["zones"]] == ["Z1"], out["zones"]
    assert out["zones_computed"] is True, out.get("zones_computed")


def test_collect_standalone_empty_zones_still_computed(tmp_path):
    """A genuinely empty zones table is a computed result: zones=[]
    WITH the marker True (this is what lets the FE show a real 0)."""
    out = dp.collect(_db(tmp_path, zone_names=()), _metrics(tmp_path),
                     budget=5.0)
    assert out["zones"] == []
    assert out["zones_computed"] is True, out.get("zones_computed")


def test_collect_cache_empty_marker_false(tmp_path):
    out = dp.collect(_db(tmp_path), _metrics(tmp_path), budget=5.0,
                     coverage_cache=lambda: None)
    assert out["zones"] == []
    assert out["zones_computed"] is False, out.get("zones_computed")


def test_collect_cache_marker_travels_with_cache_zones(tmp_path):
    cache = _cache([{"name": "Z1"}], True)
    out = dp.collect(_db(tmp_path), _metrics(tmp_path), budget=5.0,
                     coverage_cache=lambda: cache)
    assert [z["name"] for z in out["zones"]] == ["Z1"]
    assert out["zones_computed"] is True


def test_collect_cache_marker_false_not_inferred_from_nonempty(tmp_path):
    """A non-empty zones list whose generation did NOT run the zones
    phase must keep the marker False -- the FE must not infer the
    signal from the list being non-empty."""
    cache = _cache([{"name": "Z1"}], False)
    out = dp.collect(_db(tmp_path), _metrics(tmp_path), budget=5.0,
                     coverage_cache=lambda: cache)
    assert [z["name"] for z in out["zones"]] == ["Z1"]
    assert out["zones_computed"] is False, out.get("zones_computed")


# ------------------------------------------------------- _merge_last_good
def _publisher(tmp_path):
    return dp.Publisher(_db(tmp_path), _metrics(tmp_path), interval=3600)


def test_merge_last_good_moves_marker_with_zones(tmp_path):
    pub = _publisher(tmp_path)
    pub._last_good = {"zones": [{"name": "Z1"}], "zones_computed": True,
                      "errors": []}
    value = {"zones": [], "zones_computed": False,
             "errors": ["recent:OperationalError"],
             "recent_raw_turns": [], "recent_distilled": []}
    merged = pub._merge_last_good(value)
    assert [z["name"] for z in merged["zones"]] == ["Z1"]
    assert merged["zones_computed"] is True


def test_merge_last_good_uncomputed_last_good_drags_marker_down(tmp_path):
    """Q-4 scenario: the first snapshot (zones=[] not yet computed)
    became last-good; a later collect computed real zones but a recent
    error makes the merge copy zones from that last-good -- the marker
    of the merged snapshot must be the last-good's False, or the FE
    would show a fabricated N=0 as a real count."""
    pub = _publisher(tmp_path)
    pub._last_good = {"zones": [], "zones_computed": False, "errors": []}
    value = {"zones": [{"name": "Z1"}, {"name": "Z2"}],
             "zones_computed": True,
             "errors": ["recent:OperationalError"],
             "recent_raw_turns": [], "recent_distilled": []}
    merged = pub._merge_last_good(value)
    assert merged["zones"] == []
    assert merged["zones_computed"] is False


def test_merge_without_recent_error_keeps_current_pair(tmp_path):
    pub = _publisher(tmp_path)
    pub._last_good = {"zones": [{"name": "Z9"}], "zones_computed": False,
                      "errors": []}
    value = {"zones": [{"name": "Z1"}], "zones_computed": True,
             "errors": []}
    merged = pub._merge_last_good(value)
    assert [z["name"] for z in merged["zones"]] == ["Z1"]
    assert merged["zones_computed"] is True


# ------------------------------------------------------------------- read
def test_read_zone_list_no_snapshot_marker_false(tmp_path):
    pub = _publisher(tmp_path)
    result = pub.read("zone_list")
    assert result["zones"] == []
    assert result["zones_computed"] is False


def test_read_zone_list_surfaces_snapshot_marker(tmp_path):
    pub = _publisher(tmp_path)
    pub._snapshot = {"zones": [{"name": "Z1"}], "zones_computed": True,
                     "counts": {}, "errors": [],
                     "_published_mono": time.monotonic()}
    result = pub.read("zone_list")
    assert [z["name"] for z in result["zones"]] == ["Z1"]
    assert result["zones_computed"] is True


def test_read_zone_list_legacy_snapshot_without_marker_is_false(tmp_path):
    pub = _publisher(tmp_path)
    pub._snapshot = {"zones": [{"name": "Z1"}], "counts": {}, "errors": [],
                     "_published_mono": time.monotonic()}
    result = pub.read("zone_list")
    assert result["zones_computed"] is False
