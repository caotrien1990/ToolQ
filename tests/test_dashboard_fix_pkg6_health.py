"""Pkg6 (Q-7 / K-32, K-33) repro + regression tests.

K-32: Publisher.read's top-level partial/degraded must be two independent
axes computed from real snapshot state (Q-7 definitions):
  partial  <=> no snapshot yet, OR some counts section has neither a fresh
               value nor a last-good fill.
  degraded <=> stale (>2*interval), OR latest collect errors non-empty,
               OR last-good values are being served because the refresh
               failed -- detected via TWO explicit markers: (a) the merge
               stamp on the dict _merge_last_good returns (every branch,
               including the oversized fallback), (b) the coverage/zones
               stale-while-revalidate cache marker carried through
               collect() into the snapshot.
K-33: coverage exact_live is the HYBRID definition: stamped True at
compute time only by a successful direct-on-DB compute (status "ok"),
and bounded at serve time by computed_at age <= 120s. _distill_progress
must forward it instead of hard-coding False. The collect-tier
exact_live (counts_live chain) is NOT touched by this package.
"""
import importlib.util
import json
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from clm_lib import dashboard_publisher as dp

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"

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
INSERT INTO zones VALUES ('Z1');
"""

FULL_COUNTS = {"raw_turns": 10, "distilled_points": 4, "rag_chunks": 4,
               "vector_chunks": 3, "vector_chunks_semantic": 3,
               "points_today": 1}
ALL_NONE_COUNTS = {key: None for key in FULL_COUNTS}


def _now_z(offset_s=0):
    return (datetime.now(timezone.utc) + timedelta(seconds=offset_s)).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def _metrics(tmp_path):
    home = tmp_path / "home"
    (home / "metrics").mkdir(parents=True, exist_ok=True)
    path = home / "metrics" / "metrics.json"
    path.write_text(json.dumps(
        {"db": {k: {"rowcount": 999} for k in
                ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")},
         "ts_utc": "2026-01-01T00:00:00Z"}), encoding="utf-8")
    return str(path)


def _db(tmp_path):
    db = tmp_path / "fixture.db"
    conn = sqlite3.connect(db)
    conn.executescript(SCHEMA)
    conn.execute(
        "INSERT INTO raw_turns VALUES (1,'w','s','p',1,'u','a','captured',"
        "'2026-01-01T00:00:00+00:00','Z1',NULL,'f.py','file',1,2)")
    conn.execute(
        "INSERT INTO distilled_points VALUES (1,1,'s','p',0.9,'ok',1,"
        "'2026-01-01T00:00:00+00:00',NULL)")
    conn.commit()
    conn.close()
    return str(db)


def make_snap(*, zones=("Z1",), errors=(), counts=None, coverage="ok",
              recent_ids=(1,), coverage_age_s=0):
    if counts is None:
        counts = dict(FULL_COUNTS)
    if coverage == "ok":
        cov = {"total_raw": 10, "distilled": 4, "pct": 40.0, "by_zone": {},
               "computed_at": _now_z(-coverage_age_s), "status": "ok",
               "reason": "distinct_live_raw_lineage", "exact_live": True,
               "queue_count": 3, "pend": 7, "pending_breakdown": None}
    else:
        cov = dp._empty_distill_coverage("coverage_scan_timeout")
    return {
        "counts": dict(counts),
        "writers": [],
        "zones": [{"name": n, "raw_turns_alive": 1, "raw_turns_total": 1,
                   "description": "", "subzones": [], "auto_update": False,
                   "counts_status": "ok"} for n in zones],
        "zones_computed": True,
        "recent_raw_turns": [{"id": i, "zone": "Z1"} for i in recent_ids],
        "recent_distilled": [{"id": i} for i in recent_ids],
        "errors": list(errors),
        "counts_source": "live_count",
        "counts_observed_at": datetime.now(timezone.utc).isoformat(),
        "database": "fixture",
        "published_at": 1.0,
        "distill_coverage": cov,
        "exact_live": True,
        "duration_s": 0.01,
    }


class Stub:
    def __init__(self, *items):
        self.items = list(items)
        self.calls = 0
        self._lock = threading.Lock()

    def __call__(self, *a, **k):
        with self._lock:
            self.calls += 1
            item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def publisher_with(monkeypatch, *items):
    stub = Stub(*items)
    monkeypatch.setattr(dp, "collect", stub)
    return dp.Publisher("unused.db", "unused.json"), stub


def pub_with_snapshot(snap, *, age_s=0.0, interval=60):
    pub = dp.Publisher("unused.db", "unused.json", interval=interval)
    if snap is not None:
        pub._snapshot = dict(snap, _published_mono=time.monotonic() - age_s)
    return pub


# ------------------------------------------------------------ K-32 axes

def test_no_snapshot_is_partial_and_degraded():
    pub = pub_with_snapshot(None)
    read = pub.read("browse", {})
    assert read["partial"] is True, read
    assert read["degraded"] is True, read


def test_fresh_healthy_snapshot_is_neither_partial_nor_degraded():
    pub = pub_with_snapshot(make_snap())
    read = pub.read("browse", {})
    assert read["partial"] is False, read
    assert read["degraded"] is False, read
    # plan acceptance: the healthy payload also self-reports live + fresh
    assert read["counts_live"] is True, read
    assert read["snapshot"]["stale"] is False, read
    assert read["errors"] == [], read


def test_stale_snapshot_is_degraded_but_not_partial():
    pub = pub_with_snapshot(make_snap(), age_s=1000.0)  # > 2*interval = 120s
    read = pub.read("browse", {})
    assert read["snapshot"]["stale"] is True, read
    assert read["partial"] is False, read
    assert read["degraded"] is True, read


def test_error_with_section_missing_entirely_is_partial_and_degraded():
    snap = make_snap(errors=("recent:OperationalError",), counts=ALL_NONE_COUNTS,
                     coverage="unknown", recent_ids=())
    snap["zones"] = []
    pub = pub_with_snapshot(snap)
    read = pub.read("browse", {})
    assert read["partial"] is True, read
    assert read["degraded"] is True, read


def test_error_fully_filled_by_last_good_is_degraded_not_partial(monkeypatch):
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(),
        make_snap(errors=("recent:OperationalError", "live_count:TimeoutError"),
                  counts=ALL_NONE_COUNTS, coverage="unknown",
                  zones=(), recent_ids=()),
    )
    pub.refresh()
    pub.refresh()
    assert pub._snapshot.get("served_last_good") is True, pub._snapshot.keys()
    read = pub.read("browse", {})
    assert read["errors"], read  # current generation's errors stay visible
    assert read["partial"] is False, read
    assert read["degraded"] is True, read


def test_counts_only_last_good_fill_marks_degraded_without_errors_axis(monkeypatch):
    """The discriminating case for mechanism point (a): the ONLY problem
    is a counts block filled from last-good. Errors alone would also mark
    degraded, so this asserts the merge STAMP itself landed on the
    published snapshot (pre-fix there is no stamp at all)."""
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(),
        make_snap(errors=("live_count:TimeoutError",),
                  counts=ALL_NONE_COUNTS),
    )
    pub.refresh()
    pub.refresh()
    snap = pub._snapshot
    assert snap["counts"]["raw_turns"] == FULL_COUNTS["raw_turns"], snap
    assert snap.get("served_last_good") is True, snap.keys()
    read = pub.read("browse", {})
    assert read["partial"] is False, read
    assert read["degraded"] is True, read


def test_oversized_fallback_branch_carries_the_merge_stamp(monkeypatch):
    """Mechanism point (a), fallback branch: _merge_last_good returns
    dict(last) there -- a DIFFERENT dict than the one the replacement
    branches mutate. The stamp must be on the returned dict."""
    gen2 = make_snap(errors=("recent:OperationalError",), zones=(),
                     recent_ids=())
    gen2["writers"] = ["x" * dp.MAX_BYTES]  # force the oversized fallback
    pub, _ = publisher_with(monkeypatch, make_snap(), gen2)
    pub.refresh()
    pub.refresh()
    snap = pub._snapshot
    assert snap.get("served_last_good") is True, snap.keys()
    assert snap["errors"] == ["recent:OperationalError"], snap
    read = pub.read("browse", {})
    assert read["partial"] is False, read
    assert read["degraded"] is True, read


def test_healthy_generation_after_merge_clears_both_axes(monkeypatch):
    pub, _ = publisher_with(
        monkeypatch,
        make_snap(),
        make_snap(errors=("live_count:TimeoutError",),
                  counts=ALL_NONE_COUNTS),
        make_snap(),
    )
    pub.refresh()
    pub.refresh()
    pub.refresh()
    assert pub._snapshot.get("served_last_good") in (None, False), pub._snapshot.keys()
    read = pub.read("browse", {})
    assert read["partial"] is False, read
    assert read["degraded"] is False, read


# --------------------------------------- K-32 mechanism point (b): SWR cache

def test_coverage_cache_refresh_failure_marks_served_cache_and_degrades(
        tmp_path, monkeypatch):
    db = _db(tmp_path)
    metrics = _metrics(tmp_path)
    pub = dp.Publisher(db, metrics, interval=3600)
    pub._refresh_coverage_cache()
    assert pub._coverage_cache is not None
    fresh_view = pub._coverage_cache_read()
    assert not fresh_view.get("coverage_cache_stale"), fresh_view.keys()

    def _boom(database):
        raise RuntimeError("coverage compute boom")

    pub._coverage_cache["computed_mono"] = time.monotonic() - 3600.0
    monkeypatch.setattr(dp, "_coverage_zones_compute", _boom)
    pub._refresh_coverage_cache()
    assert pub._coverage_last_error is not None
    marked_view = pub._coverage_cache_read()
    assert marked_view.get("coverage_cache_stale") is True, marked_view.keys()
    # the marker travels through collect() into the snapshot ...
    out = dp.collect(db, metrics, budget=5.0,
                     coverage_cache=pub._coverage_cache_read)
    assert out["errors"] == [], out["errors"]
    assert out.get("coverage_cache_stale") is True, out.keys()
    # ... and the degraded axis reads it: fresh age, no errors, all
    # sections present -- degraded ONLY because last-good cache is served.
    reader = pub_with_snapshot(out)
    read = reader.read("browse", {})
    assert read["partial"] is False, read
    assert read["degraded"] is True, read


def test_coverage_cache_successful_refresh_clears_the_stale_marker(
        tmp_path, monkeypatch):
    db = _db(tmp_path)
    metrics = _metrics(tmp_path)
    pub = dp.Publisher(db, metrics, interval=3600)
    pub._refresh_coverage_cache()
    assert pub._coverage_cache is not None
    good = dp._coverage_zones_compute(db)

    def _boom(database):
        raise RuntimeError("coverage compute boom")

    pub._coverage_cache["computed_mono"] = time.monotonic() - 3600.0
    monkeypatch.setattr(dp, "_coverage_zones_compute", _boom)
    pub._refresh_coverage_cache()
    assert pub._coverage_cache_read().get("coverage_cache_stale") is True

    good2 = dict(good)
    good2["computed_mono"] = time.monotonic()
    monkeypatch.setattr(dp, "_coverage_zones_compute", lambda database: good2)
    pub._coverage_cache["computed_mono"] = time.monotonic() - 3600.0
    pub._refresh_coverage_cache()
    assert pub._coverage_last_error is None
    assert pub._coverage_cache_read().get("coverage_cache_stale") in (None, False)


# ------------------------------------------------------------ K-33 hybrid

def test_direct_compute_stamps_coverage_exact_live(tmp_path):
    cov = dp._coverage_zones_compute(_db(tmp_path))["coverage"]
    assert cov["status"] == "ok", cov
    assert cov["exact_live"] is True, cov
    assert dp._coverage_exact_live(cov) is True, cov


def test_empty_and_error_coverage_keep_exact_live_false(tmp_path):
    empty = dp._empty_distill_coverage("covered_raw_count_unavailable")
    assert empty["exact_live"] is False, empty
    assert dp._coverage_exact_live(empty) is False, empty
    # DB without raw_turns: the coverage scan errors -> unknown coverage
    db = tmp_path / "bad.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE zones (name TEXT PRIMARY KEY)")
    conn.execute("INSERT INTO zones VALUES ('Z1')")
    conn.commit()
    conn.close()
    cov = dp._coverage_zones_compute(str(db))["coverage"]
    assert cov["status"] == "unknown", cov
    assert cov["exact_live"] is False, cov
    assert dp._coverage_exact_live(cov) is False, cov


def test_coverage_exact_live_age_bound_at_serve_time():
    base = make_snap()["distill_coverage"]
    for age_s, expected in ((0, True), (119, True), (121, False), (3600, False)):
        cov = dict(base, computed_at=_now_z(-age_s))
        assert dp._coverage_exact_live(cov) is expected, (age_s, cov)
    # an unstamped or non-ok block never qualifies, however fresh
    assert dp._coverage_exact_live(dict(base, exact_live=False)) is False
    assert dp._coverage_exact_live(dict(base, status="unknown")) is False
    assert dp._coverage_exact_live(dict(base, computed_at=None)) is False
    assert dp._coverage_exact_live(None) is False


def _load_routes():
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    path = BIN / "clm_lib" / "routes_read.py"
    spec = importlib.util.spec_from_file_location("pkg6_routes_read", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class _FakePublisher:
    def __init__(self, snapshot):
        self._snapshot = snapshot


def _distill(monkeypatch, cov):
    rr = _load_routes()
    setattr(rr, "HOME", "home")
    setattr(rr, "DB_PATH", "db")
    snap = None if cov is None else {
        "counts_source": "live_count",
        "counts_observed_at": "2026-01-01T00:00:00Z",
        "distill_coverage": cov}
    monkeypatch.setattr(dp, "get_publisher",
                        lambda home, db: _FakePublisher(snap))
    return rr._distill_progress()


def test_distill_progress_forwards_hybrid_exact_live(monkeypatch):
    cov = make_snap()["distill_coverage"]  # stamped, computed just now
    got = _distill(monkeypatch, cov)
    assert got["exact_live"] is True, got
    # same block past the 120s serve bound forwards False
    old = dict(cov, computed_at=_now_z(-3600))
    got = _distill(monkeypatch, old)
    assert got["exact_live"] is False, got
    # unstamped block forwards False even when fresh
    unstamped = dict(cov, exact_live=False)
    got = _distill(monkeypatch, unstamped)
    assert got["exact_live"] is False, got


def test_distill_progress_unavailable_branches_stay_false(monkeypatch):
    got = _distill(monkeypatch, None)  # no coverage at all
    assert got["exact_live"] is False, got
    # pct-invalid branch with an UNKNOWN (empty) coverage block: no stamp,
    # no live compute -> False.
    empty = dp._empty_distill_coverage("coverage_scan_timeout")
    got = _distill(monkeypatch, empty)
    assert got["exact_live"] is False, got
    # pct-invalid branch with a stamped, fresh, status-ok block: the
    # branch must still TRANSMIT the hybrid value (not hard-code False) --
    # exact_live certifies the coverage compute, not the pct field.
    stamped_bad_pct = dict(make_snap()["distill_coverage"], pct=None)
    got = _distill(monkeypatch, stamped_bad_pct)
    assert got["exact_live"] is True, got


def test_collect_end_to_end_coverage_exact_live_and_counts_tier_untouched(
        tmp_path, monkeypatch):
    out = dp.collect(_db(tmp_path), _metrics(tmp_path), budget=5.0)
    cov = out["distill_coverage"]
    assert cov["status"] == "ok", cov
    assert cov["exact_live"] is True, cov
    # the collect-tier flag (counts_live chain) keeps its own meaning
    assert out["exact_live"] is True, out
    got = _distill(monkeypatch, cov)
    assert got["exact_live"] is True, got


def test_no_hardcoded_health_constants_left():
    pub_src = (BIN / "clm_lib" / "dashboard_publisher.py").read_text(
        encoding="utf-8")
    assert '"partial": True' not in pub_src
    routes_src = (BIN / "clm_lib" / "routes_read.py").read_text(
        encoding="utf-8")
    segment = routes_src[routes_src.index("def _distill_progress"):
                         routes_src.index("_EMBED_TP_CACHE")]
    # only the genuinely-unavailable branch may still hard-code False
    assert segment.count('"exact_live": False') == 1, segment
    assert "_coverage_exact_live(cov)" in segment, segment
