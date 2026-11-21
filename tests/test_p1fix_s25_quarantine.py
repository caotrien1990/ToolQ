"""S25-code (Phase A): quarantine clause arm + apply refusal + vocabulary.

Plan: STAGE2_PLAN.md Sprint 25, Phase A (v8, SHA b6072a27...). Phase A is
CODE ONLY: no DB writes, read-only assertions only, no commit point.
Phase B (the destructive quarantine transaction) is OUT OF SCOPE here.

Phase A lands three things:
(a) Clause arm ``AND COALESCE(dp.verify_status,'') <> 'quarantine'``
    appended to ``_METADATA_PENDING`` (worker) — param-less, so
    ``_METADATA_PENDING_PARAMS`` stays 3 params (D-S25-3). The arm is a
    per-row predicate: a stamped row is excluded with NO tombstone needed.
(b) ``handle_review_apply`` metadata branch gains a ``verify_status``
    refusal (D-S25-1): placed immediately after the ok_target block,
    before the SCHEMA_OUTDATED check; terminal, TARGET_NOT_FOUND shape,
    error_name ``POINT_QUARANTINED``, full dict incl. ``status``.
    A stamped live point must NOT be applied-over.
(c) Actor/reason vocabulary (``quarantine_p1fix`` /
    ``p1fix_nul_quarantine``) documented in ``schema.py`` next to
    ``soft_delete_subtree`` (D-S25-4, comment-only).

Decisions (awaiting G3b): D-S25-1 placement/shape above; D-S25-2 refusal
message ``metadata target_id quarantined`` (plan-unpinned, parallels the
TARGET_NOT_FOUND message); D-S25-3 arm appended last, param-less; D-S25-4
comment-only vocabulary doc; D-S25-5 NO pytest benchmark — the plan's
S25 benchmark is the Phase-B clone replay plus a live-DB read-only
timing assertion, which is a coordinator probe (S12 precedent), never a
test (tests must not touch the live DB).

Harness: clause tests reuse the S12 pattern (spec-loaded worker module
+ minimal schema + verbatim-clause ``_pending`` helper); the apply test
reuses the S8 routes harness (spec-loaded routes_write + ensure_schema
DB). The minimal schema adds ``verify_status`` to the S12 shape — the
S12 schema has no such column and the arm references it.
"""

import importlib.util
import json
import sqlite3
import sys
import types
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "bin", ROOT / "qsleep" / "bin"):
    sys.path.insert(0, str(_path))

from clm_lib.schema import ensure_schema  # noqa: E402

METADATA_PATH = ROOT / "qsleep" / "bin" / "clm_qtask_metadata.py"
_MODULE_NAME = "test_p1fix_s25_quarantine_module"
_MISSING = object()
NOW = datetime.now(timezone.utc).isoformat()

# The 35 Phase-B target IDs (plan C16 scope): 33 NUL + 2 BOM.
IDS_35 = list(range(1699254, 1699287)) + [1692476, 1692639]
ARM_LITERAL = "COALESCE(dp.verify_status,'') <> 'quarantine'"


@pytest.fixture
def metadata(monkeypatch):
    previous = sys.modules.get(_MODULE_NAME, _MISSING)
    spec = importlib.util.spec_from_file_location(_MODULE_NAME, METADATA_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_MODULE_NAME] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "require_local", lambda *args, **kwargs: None)
        monkeypatch.setattr(module, "qpause_requested", lambda signal: False)
        yield module
    finally:
        if isinstance(previous, types.ModuleType):
            sys.modules[_MODULE_NAME] = previous
        else:
            sys.modules.pop(_MODULE_NAME, None)


_SCHEMA = """
    CREATE TABLE distilled_points (
        id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT, point TEXT,
        evidence_snippet TEXT, tags TEXT, deleted_at TEXT, confidence REAL,
        verify_status TEXT
    );
    CREATE TABLE review_queue (
        queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT,
        payload_json TEXT, source_refs_json TEXT, status TEXT, ingested_at TEXT,
        decided_at TEXT, decided_by TEXT, applied_point_id INTEGER
    );
"""


def _pending(conn, m: Any):
    """Verbatim clause evaluation (S12 pattern, DEC-B20: pass the params)."""
    return [r[0] for r in conn.execute(
        "SELECT dp.id FROM distilled_points dp WHERE " + m._METADATA_PENDING
        + " ORDER BY dp.id", m._METADATA_PENDING_PARAMS)]


def _clause_db(ids, verify_status):
    conn = sqlite3.connect(":memory:")
    conn.executescript(_SCHEMA)
    conn.executemany(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,"
        "evidence_snippet,tags,deleted_at,confidence,verify_status) "
        "VALUES(?,?,?,?,?,?,NULL,0.5,?)",
        [(i, 1, "general", "point %d" % i, "evidence %d" % i, "[]",
          verify_status) for i in ids],
    )
    conn.commit()
    return conn


def test_quarantine_excluded_from_pending(metadata):
    """Verbatim clause + the 35 stamped IDs -> 0 rows; unstamped -> 35."""
    assert ARM_LITERAL in metadata._METADATA_PENDING
    assert "$.parser_version" in metadata._METADATA_PENDING  # S12 arm present
    assert len(metadata._METADATA_PENDING_PARAMS) == 3  # new arm param-less
    conn = _clause_db(IDS_35, "quarantine")
    assert _pending(conn, metadata) == []
    conn.execute("UPDATE distilled_points SET verify_status='pending'")
    conn.commit()
    assert _pending(conn, metadata) == sorted(IDS_35)
    conn.close()


def test_quarantine_clause_arm_without_tombstone(metadata):
    """A stamp-only live row is excluded; no tombstone needed."""
    conn = _clause_db([1, 2], "pending")
    conn.execute("UPDATE distilled_points SET verify_status='quarantine' WHERE id=1")
    conn.commit()
    assert conn.execute(
        "SELECT deleted_at FROM distilled_points WHERE id=1").fetchone()[0] is None
    assert _pending(conn, metadata) == [2]
    conn.execute("UPDATE distilled_points SET verify_status='pending' WHERE id=1")
    conn.commit()
    assert _pending(conn, metadata) == [1, 2]
    conn.close()


def _load_routes(db_path, log):
    """Load routes_write.py under a unique name, wired to a scratch DB (S8)."""
    spec = importlib.util.spec_from_file_location(
        "rw_s25_test", ROOT / "bin" / "clm_lib" / "routes_write.py"
    )
    assert spec is not None and spec.loader is not None
    mod: Any = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod._bind_api_globals = lambda: None
    mod._ensure_review_table = lambda c: None
    mod.json = json
    mod.datetime = datetime
    mod.timezone = timezone
    mod._table_columns = lambda c, t: {
        str(row[1]) for row in c.execute(f"PRAGMA table_info({t})")
    }
    mod.connect = lambda: sqlite3.connect(db_path)
    mod._apply_log = lambda line: log.append(line)
    return mod


def _init_db(path):
    conn = sqlite3.connect(path)
    ensure_schema(conn)
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,"
        "assistant_response,content_hash,created_at) VALUES('codex','s','p','x','u','a',?,?)",
        ("h1", NOW),
    )
    conn.commit()
    return conn


def _seed_point(conn, pid, verify_status, subject="old-subject"):
    conn.execute(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,subtopic,point,"
        "point_type,confidence,verify_status,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
        (pid, 1, subject, "", "existing point text %d" % pid, "extractive",
         0.5, verify_status, NOW),
    )
    conn.commit()


def _seed_queue(conn, rows):
    for qid, ctype, payload in rows:
        conn.execute(
            "INSERT INTO review_queue(queue_id,candidate_type,payload_json,"
            "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?)",
            (qid, ctype, json.dumps(payload), "[1]", "pending", NOW),
        )
    conn.commit()


def _enrich_payload(tid):
    return {"target_id": tid, "suggested_subjects": ["new-subject"],
            "suggested_tags": ["t1"], "suggested_aliases": ["a1"],
            "suggested_confidence": 0.8}


def test_apply_refuses_quarantine_stamped_point(tmp_path):
    """Stamped live point -> POINT_QUARANTINED, rejected, terminal, untouched."""
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_point(conn, 1, "quarantine")
    _seed_point(conn, 2, "pending")
    _seed_queue(conn, [
        ("q-stamped", "metadata_enrich", _enrich_payload(1)),
        ("q-clean", "metadata_enrich", _enrich_payload(2)),
        ("q-missing", "metadata_enrich", _enrich_payload(999)),
    ])
    before = conn.execute(
        "SELECT subject, tags, confidence, verify_status, deleted_at"
        " FROM distilled_points WHERE id=1").fetchone()
    conn.close()
    log = []
    mod = _load_routes(db, log)
    res = mod.handle_review_apply({"queue_id": "q-stamped"})
    assert res == {
        "ok": False, "result": "error", "error_name": "POINT_QUARANTINED",
        "error": "metadata target_id quarantined", "terminal": True,
        "status": "rejected",
    }
    conn = sqlite3.connect(db)
    assert conn.execute(
        "SELECT status FROM review_queue WHERE queue_id='q-stamped'"
    ).fetchone()[0] == "rejected"
    row = conn.execute(
        "SELECT subject, tags, confidence, verify_status, deleted_at"
        " FROM distilled_points WHERE id=1").fetchone()
    assert tuple(row) == tuple(before)  # applied-over NOTHING
    assert row[3] == "quarantine"
    conn.close()
    # Terminal: a second attempt is refused as already decided.
    res2 = mod.handle_review_apply({"queue_id": "q-stamped"})
    assert res2["error_name"] == "ALREADY_DECIDED"
    # Control: an unstamped live point still applies.
    res3 = mod.handle_review_apply({"queue_id": "q-clean"})
    assert res3["ok"] is True and res3["mode"] == "metadata_enrich"
    assert res3["verify_status"] == "metadata_reviewed"
    conn = sqlite3.connect(db)
    row = conn.execute(
        "SELECT subject, verify_status FROM distilled_points WHERE id=2"
    ).fetchone()
    assert row == ("new-subject", "metadata_reviewed")
    conn.close()
    # Existing gate unchanged: a missing target still reports TARGET_NOT_FOUND.
    res4 = mod.handle_review_apply({"queue_id": "q-missing"})
    assert res4["error_name"] == "TARGET_NOT_FOUND"
    assert res4["status"] == "rejected" and res4["terminal"] is True
