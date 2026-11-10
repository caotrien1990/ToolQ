"""Pkg2 (Q-2 / K-04, K-08, K-09, K-10; K-07 kept) repro + regression tests.

BE: the publisher coverage phase must compute, in the SAME generation as
total/distilled/pct, the Q-2 partition of pend (live raw turns with no live
point, universe of 4 statuses) into 5 keys, plus queue_count
(captured + distilled Z4 requeue) and pend itself; routes_read
._distill_progress must forward those fields untouched. FE behaviour is
covered by tests/test_dashboard_fix_pkg2_ui.js (node vm harness, driven
from test_fe_pkg2_ui_harness below); static contracts for K-08/K-09/K-10
live in this file.
"""
import importlib.util
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

from clm_lib import dashboard_publisher as dp

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "toolQ_UI" / "Qwen_html_20260819_council.html"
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

# (id, status, zone, deleted_at) for live-uncovered / covered / deleted rows
ROWS = [
    (1, "captured", "Z1", None),          # -> captured
    (2, "captured", "Z4", ""),            # -> captured (any zone; '' = live)
    (3, "distilled", "Z4", None),         # -> distilled_z4_requeue (point deleted)
    (4, "distilled", "Z4", None),         # covered (live point)
    (5, "distilled", "Z2", None),         # -> distilled_other
    (6, "distilled", None, ""),           # -> distilled_other (zone NULL != Z4)
    (7, "skipped", "Z1", None),           # -> skipped
    (8, "unindexable", "Z1", None),       # -> unindexable
    (9, "captured", "Z1", "2026-01-02T00:00:00Z"),    # soft-deleted raw: excluded
    (10, "distilled", "Z4", "2026-01-02T00:00:00Z"),  # soft-deleted raw: excluded
    (11, "captured", "Z1", None),         # covered (live point)
    (12, "skipped", "Z3", None),          # covered (live point beats status)
]
POINTS = [  # (id, raw_turn_id, deleted_at)
    (101, 4, None),
    (102, 11, None),
    (103, 12, None),
    (104, 3, "2026-01-02T00:00:00Z"),     # deleted point: raw 3 stays uncovered
    (105, 9, None),                       # live point on a deleted raw: irrelevant
]
EXPECTED_BREAKDOWN = {"captured": 2, "distilled_z4_requeue": 1,
                      "distilled_other": 2, "skipped": 1, "unindexable": 1}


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
    for rid, status, zone, deleted in ROWS:
        conn.execute(
            "INSERT INTO raw_turns VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (rid, "w", "s", "p", 1, "u" * 10, "a" * 10, status,
             "2026-01-01T00:00:00+00:00", zone, deleted, "f.py", "file", 1, 2))
    for pid, raw_id, deleted in POINTS:
        conn.execute(
            "INSERT INTO distilled_points VALUES (?,?,?,?,?,?,?,?,?)",
            (pid, raw_id, "s", "p", 0.9, "ok", 1,
             "2026-01-01T00:00:00+00:00", deleted))
    conn.commit()
    conn.close()
    return str(db)


def _assert_partition(cov):
    assert cov["total_raw"] == 10, cov
    assert cov["distilled"] == 3, cov
    assert cov["pending_breakdown"] == EXPECTED_BREAKDOWN, cov
    assert cov["pend"] == 7, cov
    assert sum(cov["pending_breakdown"].values()) == cov["pend"], cov
    assert cov["pend"] == cov["total_raw"] - cov["distilled"], cov
    assert cov["queue_count"] == 3, cov
    assert cov["queue_count"] == (EXPECTED_BREAKDOWN["captured"]
                                  + EXPECTED_BREAKDOWN["distilled_z4_requeue"])


def test_coverage_compute_pending_partition(tmp_path):
    cov = dp._coverage_zones_compute(_db(tmp_path))["coverage"]
    assert cov["status"] == "ok", cov
    _assert_partition(cov)


def test_collect_coverage_carries_partition_same_generation(tmp_path):
    out = dp.collect(_db(tmp_path), _metrics(tmp_path), budget=5.0)
    _assert_partition(out["distill_coverage"])


def test_pct_formula_unchanged_k07(tmp_path):
    """K-07 guard: pct stays round(100 * covered / live_total, 2)."""
    cov = dp._coverage_zones_compute(_db(tmp_path))["coverage"]
    assert cov["pct"] == round(100.0 * 3 / 10, 2) == 30.0, cov


def test_empty_coverage_queue_fields_are_unknown_not_zero():
    cov = dp._empty_distill_coverage("covered_raw_count_unavailable")
    assert cov["queue_count"] is None, cov
    assert cov["pending_breakdown"] is None, cov
    assert cov["pend"] is None, cov


def _load_routes():
    if str(BIN) not in sys.path:
        sys.path.insert(0, str(BIN))
    path = BIN / "clm_lib" / "routes_read.py"
    spec = importlib.util.spec_from_file_location("pkg2_routes_read", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class _FakePublisher:
    def __init__(self, snapshot):
        self._snapshot = snapshot


def test_distill_progress_forwards_queue_fields(monkeypatch):
    rr = _load_routes()
    # Production wiring: the API module injects HOME/DB_PATH into
    # routes_read; a standalone-loaded module has neither global, and
    # _distill_progress would swallow the NameError as "unavailable".
    setattr(rr, "HOME", "home")
    setattr(rr, "DB_PATH", "db")
    cov = {"total_raw": 10, "distilled": 3, "pct": 30.0, "by_zone": {},
           "computed_at": "2026-01-01T00:00:00Z", "status": "ok",
           "reason": "distinct_live_raw_lineage", "exact_live": False,
           "queue_count": 3, "pend": 7,
           "pending_breakdown": dict(EXPECTED_BREAKDOWN)}
    snap = {"counts_source": "live_count",
            "counts_observed_at": "2026-01-01T00:00:00Z",
            "distill_coverage": cov}
    monkeypatch.setattr(dp, "get_publisher",
                        lambda home, db: _FakePublisher(snap))
    got = rr._distill_progress()
    assert got["queue_count"] == 3, got
    assert got["pend"] == 7, got
    assert got["pending_breakdown"] == EXPECTED_BREAKDOWN, got
    assert got["pct"] == 30.0, got  # K-07: forwarded untouched
    assert got["computed_at"] == "2026-01-01T00:00:00Z", got


def test_distill_progress_unknown_branches_have_null_queue_fields(monkeypatch):
    rr = _load_routes()
    setattr(rr, "HOME", "home")
    setattr(rr, "DB_PATH", "db")
    monkeypatch.setattr(dp, "get_publisher",
                        lambda home, db: _FakePublisher(None))
    got = rr._distill_progress()
    assert got["queue_count"] is None, got
    assert got["pending_breakdown"] is None, got
    assert got["pend"] is None, got


# ---------------------------------------------------------------- FE static
def _render_distill_src():
    src = HTML.read_text(encoding="utf-8")
    start = src.index("function renderDistill(){")
    end = src.index("function ovAgeStr", start)
    return src[start:end]


def test_k08_caption_uses_turn_units():
    src = HTML.read_text(encoding="utf-8")
    assert "tỉ lệ điểm đã chắt lọc trên tổng lượt thô" not in src
    assert "tỉ lệ lượt thô đã có điểm tri thức trên tổng lượt thô" in src


def test_k04_fe_reads_queue_count_and_breakdown_sentence():
    body = _render_distill_src()
    assert "queue_count" in body, body
    assert "pending_breakdown" in body, body
    for phrase in ("lượt mới", "lượt Z4 nhặt lại", "Tổng chưa có điểm",
                   "đã chắt lọc nhưng điểm đã dọn", "đã bỏ qua",
                   "không lập chỉ mục được"):
        assert phrase in body, phrase
    # The old FE-side subtraction must be gone: pend no longer total-distilled.
    assert "total_raw-d.distilled" not in body.replace(" ", ""), body
    assert "total_raw - d.distilled" not in body, body


def test_k09_fe_stamp_comes_from_computed_at():
    body = _render_distill_src()
    # K-09: the "cập nhật" stamp is parsed from THIS payload's backend
    # computed_at (for a last-good payload, that payload's own stamp),
    # and the rendered label is exactly that ts — the live expressions:
    assert "new Date(d.computed_at)" in body, body
    assert "cập nhật '+ts" in body, body
    # Never from a client poll-receipt clock: neither poll timestamp may
    # appear in the render slice, and the stamp is not Date.now().
    assert "LAST_OPS_AT" not in body, body
    assert "LAST_DISTILL_AT" not in body, body
    assert "Date.now()" not in body, body
def test_k10_stale_phrase_on_all_three_positions():
    src = HTML.read_text(encoding="utf-8")
    phrase = "bản gần nhất — chưa cập nhật được"
    # The wording lives in the shared STALE_TXT constant used by all three
    # positions; the behavioural harness proves each position renders it.
    start = src.index("let LAST_OPS=null")
    block = src[start:src.index("function ovAgeStr", start)]
    assert phrase in block, block
    assert block.count("STALE_TXT") >= 3, block
    # position 3 (points-card foot #ovRaw2): the shared queue-text helper
    hstart = src.index("function ovQueueText(){")
    helper = src[hstart:src.index("\n}", hstart)]
    assert "STALE_TXT" in helper, helper
    assert src.count("ovQueueText()") >= 3, "both #ovRaw2 writers + def"
    # position 3 (points-card foot #ovRaw2): the shared queue-text helper
    start = src.index("function ovQueueText(){")
    helper = src[start:src.index("\n}", start)]
    assert "STALE_TXT" in helper or phrase in helper, helper
    assert "ovQueueText()" in src, "both #ovRaw2 writers must use the helper"


def test_fe_pkg2_ui_harness():
    node = shutil.which("node")
    assert node, "node is required for the pkg2 UI vm harness"
    env = dict(**{k: v for k, v in __import__("os").environ.items()})
    env["TOOLQ_PKG2_SOURCE"] = str(ROOT)
    proc = subprocess.run(
        [node, str(ROOT / "tests" / "test_dashboard_fix_pkg2_ui.js")],
        capture_output=True, text=True, env=env, timeout=120)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PASS" in proc.stdout, proc.stdout
