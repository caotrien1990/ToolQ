"""Pkg1 (Q-1/Q-3) repro + regression tests: live-only counts, unified
COALESCE(deleted_at,'')='' predicate, subzone promotion, points_today.

Fixture DBs are built in tmp_path with the production-shaped columns the
publisher touches. Timestamps for the day-boundary cases are computed
RELATIVE to the test machine's local time (no hard-coded timezone), per
Q-3: SQLite date(created_at,'localtime') interprets offset-bearing
values in local time and naive values as UTC.
"""
import json
import sqlite3
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path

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
INSERT INTO zones VALUES ('Z1');
"""


def _metrics(tmp_path, rowcounts=None):
    home = tmp_path / "home"
    (home / "metrics").mkdir(parents=True, exist_ok=True)
    counts = rowcounts or {"raw_turns": 999, "distilled_points": 999,
                           "rag_chunks": 999, "vector_chunks": 999}
    path = home / "metrics" / "metrics.json"
    path.write_text(json.dumps(
        {"db": {k: {"rowcount": v} for k, v in counts.items()},
         "ts_utc": "2026-01-01T00:00:00Z"}), encoding="utf-8")
    return str(path)


def _db(tmp_path, *, drop_table=None):
    db = tmp_path / "fixture.db"
    conn = sqlite3.connect(db)
    conn.executescript(SCHEMA)
    if drop_table:
        conn.execute("DROP TABLE " + drop_table)
    conn.commit()
    conn.close()
    return str(db)


def _raw(conn, rid, deleted_at, created_at="2026-01-01T00:00:00+00:00"):
    conn.execute(
        "INSERT INTO raw_turns VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (rid, "w", "s", "p", 1, "u" * 10, "a" * 10, "captured",
         created_at, "Z1", deleted_at, "f.py", "file", 1, 2))


def _point(conn, pid, deleted_at, created_at):
    conn.execute(
        "INSERT INTO distilled_points VALUES (?,?,?,?,?,?,?,?,?)",
        (pid, pid, "s", "p", 0.9, "ok", 1, created_at, deleted_at))


# --------------------------------------------------------------- case 1
def test_counts_all_four_tables_live_only_coalesce(tmp_path):
    """Each TABLES member gets one NULL-live, one ''-live and one
    timestamp-deleted row; counts must be 2 per table (COALESCE treats
    NULL and '' as live, a timestamp as deleted)."""
    db = _db(tmp_path)
    conn = sqlite3.connect(db)
    for rid, deleted in ((1, None), (2, ""), (3, "2026-01-02T00:00:00Z")):
        _raw(conn, rid, deleted)
        _point(conn, rid, deleted, "2026-01-01T00:00:00+00:00")
        conn.execute("INSERT INTO rag_chunks VALUES (?,?)", (rid, deleted))
        conn.execute("INSERT INTO vector_chunks VALUES (?,?)", (rid, deleted))
    conn.commit()
    conn.close()
    out = dp.collect(db, _metrics(tmp_path), budget=5.0)
    assert "live_count:OperationalError" not in out["errors"], out["errors"]
    for table in dp.TABLES:
        assert out["counts"][table] == 2, (table, out["counts"])


# --------------------------------------------------------------- case 2
def test_subzone_empty_string_deleted_at_is_live(tmp_path):
    """zone_index row with deleted_at='' carries a subzone that MUST be
    advertised (COALESCE: '' is live); a timestamp-deleted row's subzone
    must NOT be advertised (true before and after the fix)."""
    db = _db(tmp_path)
    conn = sqlite3.connect(db)
    _raw(conn, 1, None)
    conn.execute("INSERT INTO zone_index VALUES ('Z1','sub-live',1,'')")
    conn.execute(
        "INSERT INTO zone_index VALUES ('Z1','sub-dead',1,'2026-01-02T00:00:00Z')")
    conn.commit()
    conn.close()
    out = dp.collect(db, _metrics(tmp_path), budget=5.0)
    zones = {z["name"]: z for z in out["zones"]}
    assert "sub-live" in zones["Z1"]["subzones"], zones
    assert "sub-dead" not in zones["Z1"]["subzones"], zones


# --------------------------------------------------------------- case 3
def test_points_today_local_day_and_naive_utc_rule(tmp_path):
    local_tz = datetime.now().astimezone().tzinfo
    today = datetime.now().date()
    yesterday = today - timedelta(days=1)

    def local_ts(day, hh, mm):
        return datetime.combine(day, dtime(hh, mm), tzinfo=local_tz).isoformat()

    # Naive (no offset): Q-3 rule = read as UTC. Noon UTC today, converted
    # to local time, lands on local today on any UTC+X machine and on
    # UTC-0..-11 machines still today at noon-ish; compute the expected
    # contribution from the rule itself instead of assuming a timezone.
    naive_utc = datetime.combine(today, dtime(12, 0), tzinfo=timezone.utc)
    naive_counts = 1 if naive_utc.astimezone(local_tz).date() == today else 0

    db = _db(tmp_path)
    conn = sqlite3.connect(db)
    _point(conn, 1, None, local_ts(today, 0, 30))          # today 00:30 local -> yes
    _point(conn, 2, None, local_ts(yesterday, 23, 30))     # yesterday 23:30 -> no
    _point(conn, 3, "2026-01-02T00:00:00Z", local_ts(today, 0, 30))  # deleted -> no
    _point(conn, 4, "", naive_utc.strftime("%Y-%m-%dT%H:%M:%S"))     # naive UTC rule
    _point(conn, 5, None, "not-a-timestamp")               # unparseable -> no
    conn.commit()
    conn.close()
    out = dp.collect(db, _metrics(tmp_path), budget=5.0)
    assert out["counts"]["points_today"] == 1 + naive_counts, out["counts"]


# --------------------------------------------------------------- case 4
def test_points_today_unknown_when_live_counts_phase_fails(tmp_path):
    """A DB missing one TABLES member breaks the live_counts phase;
    points_today must then be None (unknown), never a fabricated 0."""
    db = _db(tmp_path, drop_table="vector_chunks")
    out = dp.collect(db, _metrics(tmp_path), budget=5.0)
    assert out["exact_live"] is False
    assert out["counts"]["points_today"] is None, out["counts"]


# --------------------------------------------------------------- case 5
def test_fallback_metrics_counts_are_not_live(tmp_path):
    """Q-1 guard: when live counting fails and counts survive only from
    metrics.json rowcounts, Publisher.read must report counts_live False."""
    db = _db(tmp_path, drop_table="vector_chunks")
    metrics = _metrics(tmp_path, {"raw_turns": 111, "distilled_points": 222,
                                  "rag_chunks": 333, "vector_chunks": 444})
    pub = dp.Publisher(db, metrics, interval=3600)
    pub.refresh()
    browse = pub.read("browse", {})
    assert browse["counts"]["vector_chunks"] == 444  # metrics fallback value
    assert browse["counts_live"] is False
    # Q-3 shape: the field exists in the payload and stays unknown (None)
    # on the fallback path -- it must not inherit a metrics number or 0.
    assert "points_today" in browse["counts"]
    assert browse["counts"]["points_today"] is None


# --------------------------------------------------------------- case 6
def test_fe_today_comes_from_counts_points_today_not_recent_window():
    src = HTML.read_text(encoding="utf-8")
    # The overview renderer must read the backend field.
    line = [ln for ln in src.splitlines() if "const ovT=$('#ovToday')" in ln]
    assert len(line) == 1, line
    body = line[0]
    assert "points_today" in body, body
    # The capped recent-window day count must be gone from that render.
    assert "recent_raw_turns" not in body, body
    assert "cap" not in body, body
    # Markup: exact number + "diem hom nay" label, no '+' floor prefix.
    foot = [ln for ln in src.splitlines() if 'id="ovToday"' in ln]
    assert len(foot) == 1, foot
    assert "điểm hôm nay" in foot[0], foot[0]
    assert '+<b id="ovToday"' not in foot[0], foot[0]
