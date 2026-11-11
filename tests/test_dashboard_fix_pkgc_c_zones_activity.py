"""PkgC-c (Pha C, muc (c)): phép đo "vung dang hoat dong" that cho the vung.

Dinh nghia (DRAFT_V2 + Addendum 1 + Addendum 2, dac ta v2.2):
- Mot vung co luot moi / diem moi trong cua so truot 7 ngay UTC neo tai
  MOT moc now duy nhat (tham so now_utc - A12), predicate Q-1 ca hai
  phia cua join diem (diem song + raw cha song).
- A chi dem trong danh sach ten sau LIMIT 100.
- Dau hoat dong = names_ok AND raw_window_ok(counts_status=="ok")
  AND points_window_ok (A10); loi bat ky ho nao -> unknown toan phan.
- Stamp phat %Y-%m-%dT%H:%M:%SZ (A8); bien tuoi 180s tai read():
  mono thang tuyet doi, tuong chi khi mono vang, dung sai am -5s (A1).
- duration_s toan ham > 120s -> field hoat dong ve unknown (A9).
"""
import json
import os
import re
import shutil
import sqlite3
import subprocess
import time
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from clm_lib import dashboard_publisher as dp

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"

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

NOW = "2026-01-08T12:00:00Z"
WIN_START = "2026-01-01T12:00:00Z"
IN_WIN = "2026-01-05T10:00:00Z"
OLD = "2025-12-01T10:00:00Z"
STAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def _metrics(tmp_path):
    home = tmp_path / "home"
    (home / "metrics").mkdir(parents=True, exist_ok=True)
    path = home / "metrics" / "metrics.json"
    path.write_text(json.dumps(
        {"db": {k: {"rowcount": 999} for k in dp.TABLES},
         "ts_utc": "2026-01-01T00:00:00Z"}), encoding="utf-8")
    return str(path)


def _db(tmp_path, zone_names=(), drop=()):
    db = tmp_path / "fixture.db"
    conn = sqlite3.connect(db)
    schema = SCHEMA
    for tbl in drop:
        schema = re.sub(r"CREATE TABLE %s \([^;]*;" % tbl, "", schema)
    conn.executescript(schema)
    for name in zone_names:
        conn.execute("INSERT INTO zones VALUES (?)", (name,))
    conn.commit()
    conn.close()
    return str(db)


def _fill(db, fn):
    conn = sqlite3.connect(db)
    fn(conn)
    conn.commit()
    conn.close()


def _raw(conn, rid, zone, created, deleted=None):
    conn.execute(
        "INSERT INTO raw_turns (id, zone, created_at, deleted_at, status) "
        "VALUES (?,?,?,?, 'captured')", (rid, zone, created, deleted))


def _point(conn, pid, raw_id, created, deleted=None):
    conn.execute(
        "INSERT INTO distilled_points (id, raw_turn_id, created_at, deleted_at) "
        "VALUES (?,?,?,?)", (pid, raw_id, created, deleted))


def _compute(db, now=NOW):
    return dp._coverage_zones_compute(db, now_utc=now)


def _zone(res, name):
    return next(z for z in res["zones"] if z["name"] == name)


# ------------------------------------------------------------ dinh nghia
def test_raw_only_zone_active(tmp_path):
    db = _db(tmp_path, ("Z1", "Z2"))
    _fill(db, lambda c: _raw(c, 1, "Z1", IN_WIN))
    res = _compute(db)
    assert res["zones_activity_computed"] is True
    z1 = _zone(res, "Z1")
    assert z1["raw_new_in_window"] is True
    assert z1["points_new_in_window"] is False
    assert z1["active_in_window"] is True
    assert z1["last_activity_at"] == "2026-01-05T10:00:00Z"
    assert res["zones_active_count"] == 1


def test_points_only_zone_active_backlog_style(tmp_path):
    """Dang Z1 thuc te: khong co luot moi, chi co diem moi chat tu raw cu."""
    db = _db(tmp_path, ("Z1",))

    def fill(c):
        _raw(c, 1, "Z1", OLD)
        _point(c, 1, 1, IN_WIN)
    _fill(db, fill)
    res = _compute(db)
    z1 = _zone(res, "Z1")
    assert z1["raw_new_in_window"] is False
    assert z1["points_new_in_window"] is True
    assert z1["active_in_window"] is True
    assert res["zones_active_count"] == 1


def test_both_families_and_inactive_zone(tmp_path):
    db = _db(tmp_path, ("Z1", "Z2"))

    def fill(c):
        _raw(c, 1, "Z1", IN_WIN)
        _point(c, 1, 1, "2026-01-06T10:00:00Z")
        _raw(c, 2, "Z2", OLD)
        _point(c, 2, 2, OLD)
    _fill(db, fill)
    res = _compute(db)
    assert _zone(res, "Z1")["active_in_window"] is True
    z2 = _zone(res, "Z2")
    assert z2["raw_new_in_window"] is False
    assert z2["points_new_in_window"] is False
    assert z2["active_in_window"] is False
    assert z2["last_activity_at"] is None
    assert res["zones_active_count"] == 1


def test_soft_deleted_raw_not_counted(tmp_path):
    db = _db(tmp_path, ("Z1",))
    _fill(db, lambda c: _raw(c, 1, "Z1", IN_WIN, deleted="2026-01-06T00:00:00Z"))
    res = _compute(db)
    assert res["zones_activity_computed"] is True
    assert _zone(res, "Z1")["raw_new_in_window"] is False
    assert res["zones_active_count"] == 0


def test_point_with_soft_deleted_parent_not_counted(tmp_path):
    db = _db(tmp_path, ("Z1",))

    def fill(c):
        _raw(c, 1, "Z1", IN_WIN, deleted="2026-01-06T00:00:00Z")
        _point(c, 1, 1, "2026-01-07T10:00:00Z")
    _fill(db, fill)
    res = _compute(db)
    z1 = _zone(res, "Z1")
    assert z1["points_new_in_window"] is False
    assert z1["active_in_window"] is False
    assert z1["last_activity_at"] is None
    assert res["zones_active_count"] == 0


def test_soft_deleted_point_not_counted(tmp_path):
    db = _db(tmp_path, ("Z1",))

    def fill(c):
        _raw(c, 1, "Z1", OLD)
        _point(c, 1, 1, IN_WIN, deleted="2026-01-06T00:00:00Z")
    _fill(db, fill)
    res = _compute(db)
    assert _zone(res, "Z1")["points_new_in_window"] is False
    assert res["zones_active_count"] == 0


def test_window_boundaries_both_families(tmp_path):
    names = ("ZB1", "ZB2", "ZB3", "ZB4", "ZB5")
    db = _db(tmp_path, names)

    def fill(c):
        _raw(c, 1, "ZB1", WIN_START)                    # bien duoi: lot
        _raw(c, 2, "ZB2", "2026-01-01T11:59:59Z")       # duoi bien: khong
        _raw(c, 3, "ZB3", "2026-01-09T00:00:00Z")       # tuong lai: khong
        _raw(c, 4, "ZB4", OLD)
        _point(c, 4, 4, WIN_START)                      # diem o bien: lot
        _raw(c, 5, "ZB5", OLD)
        _point(c, 5, 5, "2026-01-09T00:00:00Z")         # diem tuong lai: khong
    _fill(db, fill)
    res = _compute(db)
    assert _zone(res, "ZB1")["raw_new_in_window"] is True
    assert _zone(res, "ZB2")["raw_new_in_window"] is False
    assert _zone(res, "ZB3")["raw_new_in_window"] is False
    assert _zone(res, "ZB4")["points_new_in_window"] is True
    assert _zone(res, "ZB5")["points_new_in_window"] is False
    assert res["zones_active_count"] == 2


def test_unknown_and_null_zone_rows_not_in_A(tmp_path):
    db = _db(tmp_path, ("Z1",))

    def fill(c):
        _raw(c, 1, "ZZ", IN_WIN)
        _raw(c, 2, None, IN_WIN)
    _fill(db, fill)
    res = _compute(db)
    assert res["zones_activity_computed"] is True
    assert res["zones_active_count"] == 0  # A=0 that, khong phai unknown
    z1 = _zone(res, "Z1")
    assert z1["active_in_window"] is False
    assert z1["last_activity_at"] is None


def test_limit_100_A_counts_only_listed_names(tmp_path):
    names = tuple("A%03d" % i for i in range(1, 102))
    db = _db(tmp_path, names)

    def fill(c):
        _raw(c, 1, "A001", IN_WIN)
        _raw(c, 2, "A101", IN_WIN)  # ngoai LIMIT 100 -> khong vao A
    _fill(db, fill)
    res = _compute(db)
    assert len(res["zones"]) == 100
    assert res["zones_active_count"] == 1


def test_last_activity_max_mixed_formats_single_output_format(tmp_path):
    db = _db(tmp_path, ("Z1",))

    def fill(c):
        _raw(c, 1, "Z1", "2026-01-04 09:00:00")  # naive = UTC
        _point(c, 1, 1, "2026-01-06T11:00:00+00:00")
    _fill(db, fill)
    res = _compute(db)
    last = _zone(res, "Z1")["last_activity_at"]
    assert last == "2026-01-06T11:00:00Z"
    assert STAMP_RE.match(last)


def test_activity_stamp_format_and_mono_present(tmp_path):
    db = _db(tmp_path, ("Z1",))
    res = _compute(db)
    assert res["zones_activity_computed"] is True
    assert STAMP_RE.match(res["zones_activity_computed_at"] or "")
    assert isinstance(res["zones_activity_computed_mono"], float)
    assert res["zones_activity_window_days"] == 7


# ------------------------------------------------------------ suy dau A10
def test_points_exception_makes_activity_unknown_whole(tmp_path):
    db = _db(tmp_path, ("Z1",), drop=("distilled_points",))
    _fill(db, lambda c: _raw(c, 1, "Z1", IN_WIN))
    res = _compute(db)
    assert res["zones_computed"] is True  # dau danh sach khong bi doc
    assert res["zones_activity_computed"] is False
    assert res["zones_active_count"] is None
    z1 = _zone(res, "Z1")
    assert z1["raw_new_in_window"] is None
    assert z1["points_new_in_window"] is None
    assert z1["active_in_window"] is None
    assert z1["last_activity_at"] is None


def test_raw_exception_makes_activity_unknown(tmp_path):
    db = _db(tmp_path, ("Z1",), drop=("raw_turns",))
    res = _compute(db)
    assert res["zones_activity_computed"] is False
    assert res["zones_active_count"] is None
    assert res["counts_status"] != "ok"


def test_subzones_exception_does_not_poison_activity(tmp_path):
    """A10: loi subzones KHONG ha raw_window_ok (cam neo zones_exc)."""
    db = _db(tmp_path, ("Z1",), drop=("zone_index",))
    _fill(db, lambda c: _raw(c, 1, "Z1", IN_WIN))
    res = _compute(db)
    assert res["zones_activity_computed"] is True
    assert res["zones_active_count"] == 1


def test_duration_over_120_resets_activity_only(tmp_path, monkeypatch):
    """A9: duration_s toan ham > 120s -> field hoat dong unknown, nhung
    danh sach vung / coverage cua luot do van tuoi."""
    db = _db(tmp_path, ("Z1",))
    _fill(db, lambda c: _raw(c, 1, "Z1", IN_WIN))
    calls = {"n": 0}

    def fake_mono():
        calls["n"] += 1
        return calls["n"] * 20.0
    monkeypatch.setattr(dp, "time",
                        types.SimpleNamespace(monotonic=fake_mono,
                                              time=time.time))
    res = dp._coverage_zones_compute(db, now_utc=NOW)
    assert res["duration_s"] > 120
    assert res["zones_computed"] is True
    assert res["coverage"]["status"] == "ok"
    assert res["zones_activity_computed"] is False
    assert res["zones_active_count"] is None
    assert res["zones_activity_computed_at"] is None
    assert res["zones_activity_computed_mono"] is None
    assert _zone(res, "Z1")["active_in_window"] is None


# ------------------------------------------------------------------ ong
def _cache(zones, computed=True, **over):
    cache = {"computed_mono": time.monotonic(),
             "coverage": {"status": "ok", "total_raw": 0, "distilled": 0,
                          "pct": 0.0, "by_zone": {}, "computed_at": None,
                          "reason": "test", "exact_live": False,
                          "queue_count": 0, "pend": 0,
                          "pending_breakdown": None},
             "zones": zones, "coverage_exc": None,
             "coverage_degraded_timeout": False, "counts_status": "ok",
             "zones_exc": None, "zones_computed": True,
             "zones_active_count": 1 if computed else None,
             "zones_activity_computed": computed,
             "zones_activity_window_days": 7,
             "zones_activity_computed_at": "2026-01-08T12:00:00Z",
             "zones_activity_computed_mono": 123.5}
    cache.update(over)
    return cache


def test_collect_standalone_carries_activity(tmp_path):
    # collect standalone khong co duong may now_utc: neo la datetime('now')
    # that cua DB, nen hang phai nam theo gio that hien tai.
    db = _db(tmp_path, ("Z1",))
    real_in_win = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    _fill(db, lambda c: _raw(c, 1, "Z1", real_in_win))
    out = dp.collect(db, _metrics(tmp_path), budget=5.0)
    assert out["zones_activity_computed"] is True
    assert out["zones_active_count"] == 1
    assert out["zones_activity_window_days"] == 7
    assert STAMP_RE.match(out["zones_activity_computed_at"] or "")
    assert isinstance(out["zones_activity_computed_mono"], float)
    assert out["zones"][0]["active_in_window"] is True


def test_collect_cache_carries_activity(tmp_path):
    zone = {"name": "Z1", "raw_new_in_window": True,
            "points_new_in_window": False, "active_in_window": True,
            "last_activity_at": "2026-01-05T10:00:00Z"}
    cache = _cache([zone], True)
    out = dp.collect(_db(tmp_path, ("Z1",)), _metrics(tmp_path),
                     budget=5.0, coverage_cache=lambda: cache)
    assert out["zones_active_count"] == 1
    assert out["zones_activity_computed"] is True
    assert out["zones_activity_computed_at"] == "2026-01-08T12:00:00Z"
    assert out["zones_activity_computed_mono"] == 123.5


def test_collect_defaults_present_when_cache_empty(tmp_path):
    """A11b: khoa hoat dong luon co san trong out cua collect."""
    out = dp.collect(_db(tmp_path, ("Z1",)), _metrics(tmp_path),
                     budget=5.0, coverage_cache=lambda: None)
    assert out["zones_active_count"] is None
    assert out["zones_activity_computed"] is False
    assert out["zones_activity_window_days"] == 7
    assert out["zones_activity_computed_at"] is None
    assert out["zones_activity_computed_mono"] is None


def test_merge_last_good_activity_pair_incl_mono(tmp_path):
    """A6: hai moc di nhu MOT CAP voi du lieu last-good qua merge."""
    pub = dp.Publisher(_db(tmp_path, ("Z1",)), _metrics(tmp_path),
                       interval=3600)
    lg_zone = {"name": "Z1", "raw_new_in_window": True,
               "points_new_in_window": False, "active_in_window": True,
               "last_activity_at": "2026-01-05T10:00:00Z"}
    pub._last_good = {"zones": [lg_zone], "zones_computed": True,
                      "zones_active_count": 1,
                      "zones_activity_computed": True,
                      "zones_activity_window_days": 7,
                      "zones_activity_computed_at": "2026-01-08T12:00:00Z",
                      "zones_activity_computed_mono": 1000.0,
                      "errors": []}
    value = {"zones": [], "zones_computed": False,
             "zones_active_count": 99, "zones_activity_computed": True,
             "zones_activity_window_days": 7,
             "zones_activity_computed_at": "2026-01-08T13:00:00Z",
             "zones_activity_computed_mono": 2000.0,
             "errors": ["recent:OperationalError"],
             "recent_raw_turns": [], "recent_distilled": []}
    merged = pub._merge_last_good(value)
    assert merged["zones_active_count"] == 1
    assert merged["zones_activity_computed_at"] == "2026-01-08T12:00:00Z"
    assert merged["zones_activity_computed_mono"] == 1000.0


# ------------------------------------------------------------------ read
def _pub_with_activity(tmp_path, mono="fresh", stamp: str | None = "fresh",
                       computed=True, count=1):
    pub = dp.Publisher(_db(tmp_path, ("Z1",)), _metrics(tmp_path),
                       interval=3600)
    now = datetime.now(timezone.utc)
    stamps = {"fresh": now - timedelta(seconds=10),
              "old": now - timedelta(seconds=10000),
              "minus3": now + timedelta(seconds=3),
              "minus10": now + timedelta(seconds=10)}
    stamp_val = (stamps[stamp].strftime("%Y-%m-%dT%H:%M:%SZ")
                 if stamp in stamps else stamp)
    mono_val = {"fresh": time.monotonic(),
                "stale": time.monotonic() - 1000.0,
                "absent": None}[mono]
    zone = {"name": "Z1", "raw_new_in_window": True,
            "points_new_in_window": False, "active_in_window": True,
            "last_activity_at": "2026-01-05T10:00:00Z"}
    pub._snapshot = {"zones": [zone], "zones_computed": True,
                     "zones_active_count": count if computed else None,
                     "zones_activity_computed": computed,
                     "zones_activity_window_days": 7,
                     "zones_activity_computed_at": stamp_val,
                     "zones_activity_computed_mono": mono_val,
                     "counts": {}, "errors": [],
                     "_published_mono": time.monotonic()}
    return pub


def test_read_zone_list_emits_activity_without_mono(tmp_path):
    pub = _pub_with_activity(tmp_path)
    result = pub.read("zone_list")
    assert result["zones_active_count"] == 1
    assert result["zones_activity_computed"] is True
    assert result["zones_activity_window_days"] == 7
    assert result["zones_activity_computed_at"]
    assert "zones_activity_computed_mono" not in result
    assert result["zones"][0]["active_in_window"] is True


def test_read_age_mono_absent_uses_wall_fresh(tmp_path):
    pub = _pub_with_activity(tmp_path, mono="absent", stamp="fresh")
    result = pub.read("zone_list")
    assert result["zones_activity_computed"] is True
    assert result["zones_active_count"] == 1


def test_read_age_mono_fresh_wall_old_mono_wins(tmp_path):
    """A1 fixture (ii): mono tuoi + tuong rat cu -> KHONG qua tuoi."""
    pub = _pub_with_activity(tmp_path, mono="fresh", stamp="old")
    result = pub.read("zone_list")
    assert result["zones_activity_computed"] is True
    assert result["zones_active_count"] == 1


def test_read_age_mono_stale_wall_fresh_mono_wins_unknown(tmp_path):
    """A1: mono quyet mot minh - mono qua tuoi thi tuong tuoi khong cuu."""
    pub = _pub_with_activity(tmp_path, mono="stale", stamp="fresh")
    result = pub.read("zone_list")
    assert result["zones_activity_computed"] is False
    assert result["zones_active_count"] is None


def test_read_age_wall_minus3_within_tolerance(tmp_path):
    pub = _pub_with_activity(tmp_path, mono="absent", stamp="minus3")
    result = pub.read("zone_list")
    assert result["zones_activity_computed"] is True


def test_read_age_wall_minus10_unknown(tmp_path):
    pub = _pub_with_activity(tmp_path, mono="absent", stamp="minus10")
    result = pub.read("zone_list")
    assert result["zones_activity_computed"] is False
    assert result["zones_active_count"] is None


def test_read_age_bad_stamp_no_mono_unknown(tmp_path):
    """A8: stamp dang isoformat +00:00 + mono vang -> unknown."""
    pub = _pub_with_activity(
        tmp_path, mono="absent",
        stamp=datetime.now(timezone.utc).isoformat())
    result = pub.read("zone_list")
    assert result["zones_activity_computed"] is False
    assert result["zones_active_count"] is None


def test_read_age_missing_stamp_no_mono_unknown(tmp_path):
    pub = _pub_with_activity(tmp_path, mono="absent", stamp=None)
    result = pub.read("zone_list")
    assert result["zones_activity_computed"] is False
    assert result["zones_active_count"] is None


def test_read_overage_nulls_zone_flags(tmp_path):
    """A11a: qua tuoi -> co vung = null, last_activity_at = null."""
    pub = _pub_with_activity(tmp_path, mono="stale", stamp="fresh")
    result = pub.read("zone_list")
    z1 = result["zones"][0]
    assert z1["raw_new_in_window"] is None
    assert z1["points_new_in_window"] is None
    assert z1["active_in_window"] is None
    assert z1["last_activity_at"] is None
    # A4: so chinh / dau danh sach khong chiu quy tac unknown cua hoat dong
    assert result["zones_computed"] is True
    assert z1["name"] == "Z1"


def test_read_maintenance_diagnostics_nulls_flags_when_unknown(tmp_path):
    pub = _pub_with_activity(tmp_path, mono="absent", stamp="fresh",
                             computed=False)
    result = pub.read("maintenance_diagnostics")
    z1 = result["zones"][0]
    assert z1["raw_new_in_window"] is None
    assert z1["points_new_in_window"] is None
    assert z1["active_in_window"] is None
    assert z1["last_activity_at"] is None


# -------------------------------------------------------------------- FE
def _html_src() -> str:
    return HTML.read_text(encoding="utf-8")


def _slice(src: str, start_marker: str, end_marker: str) -> str:
    start = src.index(start_marker)
    end = src.index(end_marker, start)
    return src[start:end]


def _overview_src() -> str:
    return _slice(_html_src(), "function renderOverview(){",
                  "function ovCountsAgeText")


def _loadzones_src() -> str:
    return _slice(_html_src(), "async function loadZones(){",
                  "function renderZones()")


_FE_HARNESS_JS = """
'use strict';
/* PkgC-c FE harness: run the REAL renderOverview slice of the UI file
   in a vm with stub DOM and check the activity sub-line (#ovZoneAct)
   against the TQ activity state, fed the way loadZones feeds it. */
const assert = require('node:assert/strict'), fs = require('node:fs'),
      path = require('node:path'), vm = require('node:vm');
const root = process.env.TOOLQ_PKGC_C_SOURCE;
const html = fs.readFileSync(path.join(root, 'toolQ_UI/Qwen_html_20260819_council.html'), 'utf8');
const ovStart = html.indexOf('function renderOverview(){');
assert(ovStart > 0, 'renderOverview not found');
const ovEnd = html.indexOf('function ovCountsAgeText', ovStart);
assert(ovEnd > ovStart, 'renderOverview end not found');
const ovSrc = html.slice(ovStart, ovEnd);
function el() { return { textContent: '', innerHTML: '', title: '', className: '', style: {}, dataset: {} }; }
function ctx() {
  const boxes = { '#ovZones': el(), '#zFoot': el(), '#ovZoneFoot': el(), '#ovZoneAct': el() };
  const sandbox = {
    console, Math, JSON,
    $: id => boxes[id] || null,
    $$: () => [],
    anim: (elm, to) => { if (elm) elm.textContent = String(to); },
    nf: n => String(n),
    esc: s => String(s),
    shortPath: s => String(s),
    ago: () => '',
    renderDistill: () => {},
    ovQueueText: () => '—',
    ovCountsAgeText: () => '',
    STALE_TXT: 'bản gần nhất — chưa cập nhật được',
    BROWSE: null,
    TQ: { zones: [], zonesComputed: false, zonesStale: false, zonesCached: false,
          zonesActiveCount: null, zonesActComputed: false, zonesActWindowDays: null, pend: null },
  };
  vm.createContext(sandbox);
  vm.runInContext(ovSrc, sandbox);
  return { s: sandbox, boxes };
}
function paint(c, mut) {
  mut(c.s.TQ);
  vm.runInContext('renderOverview()', c.s);
  return { n: c.boxes['#ovZones'].textContent, foot: c.boxes['#ovZoneFoot'].textContent,
           act: c.boxes['#ovZoneAct'].textContent, actHtml: c.boxes['#ovZoneAct'].innerHTML };
}
const Z = (n, raw, pts) => ({ name: n, raw_new_in_window: raw, points_new_in_window: pts });

// (1) computed, ca hai ho, thu tu theo mang zones; W lay tu field
let c = ctx();
let r = paint(c, tq => { tq.zonesComputed = true;
  tq.zones = [Z('Z1', true, false), Z('Z2', false, true), Z('Z3', false, false), Z('Z4', true, true)];
  tq.zonesActiveCount = 3; tq.zonesActComputed = true; tq.zonesActWindowDays = 7; });
assert.equal(r.act, 'Có lượt mới hoặc điểm mới trong 7 ngày qua: 3 vùng — lượt mới: Z1, Z4 · điểm mới: Z2, Z4', 'FE-c full line: ' + r.act);
assert.equal(r.n, '4', 'FE-c main count N untouched: ' + r.n);

// (2) doi zones_activity_window_days -> nhan doi theo (khong hard-code)
c = ctx();
r = paint(c, tq => { tq.zonesComputed = true; tq.zones = [Z('Z1', true, false)];
  tq.zonesActiveCount = 1; tq.zonesActComputed = true; tq.zonesActWindowDays = 14; });
assert(r.act.includes('trong 14 ngày qua'), 'FE-c window from field: ' + r.act);
assert(!r.act.includes('7 ngày'), 'FE-c no hard-coded window: ' + r.act);

// (3) mot ho rong -> dash cho rieng ho do, giu cau truc hai ho
c = ctx();
r = paint(c, tq => { tq.zonesComputed = true; tq.zones = [Z('Z1', false, true)];
  tq.zonesActiveCount = 1; tq.zonesActComputed = true; tq.zonesActWindowDays = 7; });
assert.equal(r.act, 'Có lượt mới hoặc điểm mới trong 7 ngày qua: 1 vùng — lượt mới: — · điểm mới: Z1', 'FE-c empty family: ' + r.act);

// (4) A = 0 that (computed true) -> hien 0 vung, hai ho deu dash
c = ctx();
r = paint(c, tq => { tq.zonesComputed = true; tq.zones = [Z('Z1', false, false)];
  tq.zonesActiveCount = 0; tq.zonesActComputed = true; tq.zonesActWindowDays = 7; });
assert.equal(r.act, 'Có lượt mới hoặc điểm mới trong 7 ngày qua: 0 vùng — lượt mới: — · điểm mới: —', 'FE-c real zero: ' + r.act);

// (5) lech dau: zonesComputed true (N hien so) nhung hoat dong unknown
//     -> dong phu dash (A4 / R3-NU-7); chan the giu nguyen
c = ctx();
r = paint(c, tq => { tq.zonesComputed = true;
  tq.zones = [Z('Z1', null, null), Z('Z2', null, null)];
  tq.zonesActiveCount = null; tq.zonesActComputed = false; tq.zonesActWindowDays = 7; });
assert.equal(r.n, '2', 'FE-c divergent: N still shows: ' + r.n);
assert.equal(r.act, '—', 'FE-c divergent: sub-line unknown: ' + r.act);
assert.equal(r.foot, 'Z1 · Z2', 'FE-c divergent: name strip untouched: ' + r.foot);

// (6) computed true nhung count null (payload thieu) -> van dash
c = ctx();
r = paint(c, tq => { tq.zonesComputed = true; tq.zones = [Z('Z1', true, false)];
  tq.zonesActiveCount = null; tq.zonesActComputed = true; tq.zonesActWindowDays = 7; });
assert.equal(r.act, '—', 'FE-c null count stays unknown: ' + r.act);

// (7) ten vung render qua textContent: ten chua HTML van la text tho,
//     innerHTML cua o khong bi dung toi (A11c)
c = ctx();
r = paint(c, tq => { tq.zonesComputed = true; tq.zones = [Z('<b>Z9</b>', true, false)];
  tq.zonesActiveCount = 1; tq.zonesActComputed = true; tq.zonesActWindowDays = 7; });
assert(r.act.includes('<b>Z9</b>'), 'FE-c zone name as raw text: ' + r.act);
assert.equal(r.actHtml, '', 'FE-c activity line never via innerHTML');

console.log('PASS pkgc-c FE harness');
"""


def test_fe_label_uses_window_days_field():
    """§8/R3-NU-5: dong phu dung tu zones_activity_window_days cua
    payload (loadZones nap vao TQ state o ca hai duong, renderOverview
    noi vao cau) - CAM hard-code so ngay trong code FE."""
    src = _html_src()
    assert "zones_activity_window_days" in src
    lz = _loadzones_src()
    # ca hai duong nap (payload tuoi + session cache) deu chep field cua so
    assert lz.count("zones_activity_window_days") >= 2, lz
    assert "zonesActWindowDays" in lz
    ov = _overview_src()
    # cua so vao cau qua bien state, khong phai chu so cung
    assert "zonesActWindowDays" in ov
    assert "7 ngày" not in ov and "7 ngày" not in lz
    # mau cau §8: mo dau nguyen van + moc cua so + hai ho theo thu tu
    assert "Có lượt mới hoặc điểm mới trong " in ov
    assert " ngày qua: " in ov
    assert " vùng — lượt mới: " in ov
    assert " · điểm mới: " in ov


def test_fe_activity_line_present(tmp_path):
    """§8/A4/A11 + R3-NU-7: dong phu hoat dong ton tai dung mot o,
    render bang textContent (cam innerHTML noi suy ten vung - A11c),
    khong hien last_activity_at; hanh vi chay that trong node vm:
    computed=false -> dash, A=0 that -> "0 vùng", lech dau (so chinh N
    hien so trong khi dong phu dash)."""
    src = _html_src()
    assert src.count('id="ovZoneAct"') == 1
    ov = _overview_src()
    assert "ovZoneAct" in ov
    act_lines = [ln for ln in ov.splitlines()
                 if "ovZoneAct" in ln or "_za." in ln]
    assert act_lines, ov
    assert all("innerHTML" not in ln for ln in act_lines), act_lines
    assert any("_za.textContent" in ln for ln in act_lines), act_lines
    # R3-NU-6: FE v1 khong hien thi last_activity_at o bat ky dau
    assert "last_activity_at" not in src
    node = shutil.which("node")
    assert node, "node is required for the pkgc-c FE vm harness"
    harness = tmp_path / "pkgc_c_fe_harness.js"
    harness.write_text(_FE_HARNESS_JS, encoding="utf-8")
    env = dict(os.environ)
    env["TOOLQ_PKGC_C_SOURCE"] = str(ROOT)
    proc = subprocess.run(
        [node, str(harness)], capture_output=True, text=True,
        encoding="utf-8", errors="replace", env=env, timeout=120)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PASS" in proc.stdout, proc.stdout
