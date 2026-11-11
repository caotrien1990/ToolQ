import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
from clm_lib.dashboard_publisher import collect

TABLES = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")


def _make_db(path, raw=5, pts=7, rag=9, vec=2):
    con = sqlite3.connect(path)
    for t in TABLES:
        con.execute("CREATE TABLE " + t + " (id INTEGER PRIMARY KEY)")
    for i in range(raw):
        con.execute("INSERT INTO raw_turns (id) VALUES (?)", (i + 1,))
    for i in range(pts):
        con.execute("INSERT INTO distilled_points (id) VALUES (?)", (i + 1,))
    for i in range(rag):
        con.execute("INSERT INTO rag_chunks (id) VALUES (?)", (i + 1,))
    for i in range(vec):
        con.execute("INSERT INTO vector_chunks (id) VALUES (?)", (i + 1,))
    con.commit()
    con.close()


def test_collect_uses_live_counts_with_exact_live(tmp_path):
    db = tmp_path / "live.db"
    _make_db(str(db))
    out = collect(str(db), str(tmp_path / "missing_metrics.json"), budget=5.0)
    assert out["counts"]["raw_turns"] == 5
    assert out["counts"]["distilled_points"] == 7
    assert out["counts"]["rag_chunks"] == 9
    assert out["counts"]["vector_chunks"] == 2
    assert out["exact_live"] is True
    assert out["counts_source"] == "live_count"
    assert out["counts_observed_at"]


def test_collect_falls_back_to_historical_without_live_db(tmp_path):
    metrics = tmp_path / "metrics.json"
    metrics.write_text(json.dumps({
        "ts_utc": "2026-08-28T13:06:48.512962+00:00",
        "db": {"raw_turns": {"rowcount": 86331},
               "distilled_points": {"rowcount": 600058},
               "rag_chunks": {"rowcount": 600055},
               "vector_chunks": {"rowcount": 1107}},
    }), encoding="utf-8")
    out = collect(str(tmp_path / "no_such.db"), str(metrics), budget=5.0)
    assert out["counts"]["raw_turns"] == 86331
    assert out["counts"]["distilled_points"] == 600058
    assert out["exact_live"] is False
    assert out["counts_source"] == "historical_metrics_not_live_count"


def test_panel_overview_renders_live_ids_and_no_hardcoded_today():
    html = (ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html").read_text(encoding="utf-8")
    assert 'id="ovToday"' in html
    assert 'id="ovCountsAge"' in html
    assert "LAST_DISTILL" in html
    assert "counts_live" in html
    assert "ovAgeStr" in html
    assert "+0 h" not in html


def test_collect_drops_points_whose_raw_turn_is_tombstoned(tmp_path):
    # The scan route drops a point whose raw turn is soft-deleted. The snapshot kept
    # it, so after a raw purge the dashboard still listed the purged turns' points.
    db = tmp_path / "lineage.db"
    con = sqlite3.connect(db)
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT, project TEXT,
            turn_index INTEGER, user_prompt TEXT, assistant_response TEXT, status TEXT,
            created_at TEXT, zone TEXT, deleted_at TEXT, source_path TEXT, source_type TEXT,
            source_line_start INTEGER, source_line_end INTEGER);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT,
            point TEXT, confidence REAL, verify_status TEXT, rag_indexed INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY);
        CREATE TABLE zones(name TEXT PRIMARY KEY);
        INSERT INTO raw_turns(id, zone, deleted_at) VALUES (1, 'Z1', NULL), (2, 'Z1', 'gone');
        INSERT INTO distilled_points(id, raw_turn_id, deleted_at)
            VALUES (1, 1, NULL), (2, 2, NULL), (3, NULL, NULL), (4, 1, 'gone');
        """
    )
    con.commit()
    con.close()
    out = collect(str(db), str(tmp_path / "missing_metrics.json"), budget=5.0)
    assert not [e for e in out["errors"] if e.startswith("recent:")], out["errors"]
    assert [r["id"] for r in out["recent_raw_turns"]] == [1]
    assert [p["id"] for p in out["recent_distilled"]] == [3, 1]
    assert all("raw_deleted_at" not in p for p in out["recent_distilled"])


def _zone_db(path):
    con = sqlite3.connect(path)
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT, project TEXT,
            turn_index INTEGER, user_prompt TEXT, assistant_response TEXT, status TEXT,
            created_at TEXT, zone TEXT, deleted_at TEXT, source_path TEXT, source_type TEXT,
            source_line_start INTEGER, source_line_end INTEGER);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT,
            point TEXT, confidence REAL, verify_status TEXT, rag_indexed INTEGER, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY);
        CREATE TABLE zones(name TEXT PRIMARY KEY);
        CREATE TABLE zone_index(raw_turn_id INTEGER, zone TEXT, subzone TEXT);
        INSERT INTO raw_turns(id, zone, deleted_at) VALUES
            (1, 'Z1', NULL), (2, 'Z1', 'gone'), (3, NULL, NULL), (4, 'Z2', 'gone');
        INSERT INTO distilled_points(id, raw_turn_id, deleted_at) VALUES (1, 1, NULL);
        INSERT INTO zones VALUES ('Z1'), ('Z2'), ('Z9');
        INSERT INTO zone_index VALUES (1, 'Z1', 'docs'), (2, 'Z1', 'docs'), (3, 'Z1', '');
        """
    )
    con.commit()
    con.close()


def _zone(name, alive, total, subzones=(), status="ok"):
    # PkgC-c shape (DRAFT_V2 section 4): every zone dict also carries the 4 activity
    # keys. In this file they are always None (unknown): _zone_db's
    # distilled_points has no created_at column, so the points-family query
    # fails -> points_window_ok=False -> per the A10 sign formula
    # zones_activity_computed=False; and in the fail-alone test the raw
    # GROUP BY raises -> counts_status != "ok" -> raw_window_ok=False.
    # A11a: when the activity sign is false, all 4 keys are null.
    return {"name": name, "raw_turns_alive": alive, "raw_turns_total": total, "description": "",
            "subzones": list(subzones), "auto_update": False, "counts_status": status,
            "raw_new_in_window": None, "points_new_in_window": None,
            "active_in_window": None, "last_activity_at": None}


def test_collect_counts_raw_turns_per_zone_off_request(tmp_path):
    # The Zones page reads raw_turns_alive/subzones from /zone/list. The snapshot
    # published None for both, so every zone card showed "—".
    db = tmp_path / "zones.db"
    _zone_db(db)
    out = collect(str(db), str(tmp_path / "missing_metrics.json"), budget=5.0)
    assert out["zones"] == [_zone("Z1", 1, 2, ["docs"]), _zone("Z2", 0, 1),
                            _zone("Z9", 0, 0)]
    assert (out["distill_coverage"]["distilled"], out["distill_coverage"]["total_raw"]) == (1, 2)
    # Subzone tags are optional: without zone_index the counts still stand.
    con = sqlite3.connect(db)
    con.execute("DROP TABLE zone_index")
    con.commit()
    con.close()
    out = collect(str(db), str(tmp_path / "missing_metrics.json"), budget=5.0)
    assert out["zones"][0] == _zone("Z1", 1, 2)


class _ZoneCountFails:
    """A real connection whose per-zone GROUP BY raises, as the budget interrupt does."""

    def __init__(self, real, message):
        object.__setattr__(self, "_real", real)
        object.__setattr__(self, "_message", message)

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __setattr__(self, name, value):
        setattr(self._real, name, value)

    def execute(self, sql, *args):
        if "FROM raw_turns GROUP BY zone" in sql:
            raise sqlite3.OperationalError(self._message)
        return self._real.execute(sql, *args)


@pytest.mark.parametrize("message,status", [("interrupted", "unknown_budget"),
                                            ("disk I/O error", "unknown_error")])
def test_collect_zone_counts_fail_alone_and_keep_coverage(tmp_path, monkeypatch, message, status):
    import clm_lib.dashboard_publisher as pub

    db = tmp_path / "zones.db"
    _zone_db(db)
    real_connect = sqlite3.connect
    monkeypatch.setattr(pub.sqlite3, "connect",
                        lambda *a, **k: _ZoneCountFails(real_connect(*a, **k), message))
    out = collect(str(db), str(tmp_path / "missing_metrics.json"), budget=5.0)
    assert out["zones"] == [_zone(n, None, None, status=status) for n in ("Z1", "Z2", "Z9")]
    assert out["distill_coverage"]["status"] == "ok"
    assert out["distill_coverage"]["distilled"] == 1


@pytest.mark.parametrize("observed,aware", [
    ("2026-01-01T00:00:00Z", True), ("2026-01-01T00:00:00+07:00", True),
    ("2026-01-01T00:00:00", False), ("not-a-date", False), (None, False), (1767225600, False)])
def test_counts_age_only_for_zone_aware_stamps(observed, aware):
    # A naive ts_utc read as local time is off by the host's UTC offset. The panel and
    # /observability read the same metrics stamp, so both share one rule: no zone, no age.
    import time
    from datetime import datetime

    from clm_lib.dashboard_publisher import Publisher
    pub = Publisher("unused.db", "unused.json")
    pub._snapshot = {"published_at": time.time(), "counts_observed_at": observed, "_published_mono": time.monotonic()}
    age = pub.read("zone_list")["snapshot"]["counts_age_s"]
    if aware:
        expected = time.time() - datetime.fromisoformat(observed.replace("Z", "+00:00")).timestamp()
        assert age == pytest.approx(expected, abs=5)
    else:
        assert age is None
