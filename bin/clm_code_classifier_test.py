# -*- coding: utf-8 -*-
"""D1 regression tests for the code-dump ingress policy.

WHY each test exists (not just WHAT):

* D0 dry-run found ``.jsonl`` session logs were force-classified as code_dump
  (the D0 rule ``if ext == 'jsonl': return 'code_dump'`` ran BEFORE content
  scoring). dp.id=16/17 samples proved the assistant_response was prose.
  -> test_session_jsonl_prose_not_code_dump locks in the fix.

* Whole-file ``*.py`` source picked up by the folder watcher flooded
  distilled_points with extractive noise (52% of D0 dp classified code_dump).
  -> test_raw_py_file_blocked_at_watcher / test_raw_py_blocked_at_distill
  pin the new ingress policy at BOTH layers.

* Curated docs (docs/, memory/, CONTEXT.md) are operator knowledge and must
  keep flowing. -> test_curated_allowlist_path_md / test_allowlist_ext_env
  guard the allowlist.

* Markdown YAML frontmatter (``--- name: ... ---``) hit ``unknown`` 20.7% of
  the time in D0. -> test_markdown_frontmatter_routes_knowledge covers the
  new frontmatter pattern.

* Feature flag must be reversible: CLM_CODE_DUMP_FILTER=0 restores pre-D1
  behaviour. -> test_flag_off_restores_legacy_behaviour.

* QNight / re-distill idempotency: re-running distill on the same skipped
  raw turn must NOT produce a duplicate point (and must not crash).
  -> test_distill_reject_is_idempotent.
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from clm_lib.code_classifier import (
    Classification,
    classify_record,
    code_score,
    ext_of,
    has_frontmatter,
    is_code_dump,
    prose_score,
)

import clm_folder_watcher as FW
import clm_librarian_distill as D


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

PROSE_SESSION = (
    "Đã xác nhận rule RAG Solar System. Cần giữ nguyên thứ tự ưu tiên giữa "
    "các layer. Khi ingest session log thì phải tôn trọng route session_turn. "
    "The CAN-020 sender spoofing fix keeps the broker id stable across retries."
)

PY_SOURCE = """#!/usr/bin/env python3
import os
import sys
from typing import Iterable

def main():
    print("hello")

class Foo:
    def bar(self):
        return 1
"""

FRONTMATTER_MD = """---
name: rag-rule-map
description: Solar System rule map for the RAG broker
---

# RAG Solar System

Các rule chính của hệ thống RAG.

- Layer 1: raw_turns
- Layer 2: distilled_points
- Layer 3: rag_chunks
"""

CURATED_JSON_SCHEMA = """{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Curated Config",
  "type": "object",
  "properties": {
    "name": { "type": "string" },
    "value": { "type": "integer" }
  }
}"""


def _seed_distill_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY AUTOINCREMENT, writer TEXT, session_id TEXT,
            project TEXT, source_path TEXT, source_line_start INTEGER,
            source_line_end INTEGER, assistant_timestamp TEXT, user_prompt TEXT,
            assistant_response TEXT, status TEXT, source_type TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY AUTOINCREMENT, raw_turn_id INTEGER, subject TEXT,
            subtopic TEXT, point TEXT, point_type TEXT, confidence REAL,
            evidence_snippet TEXT, verify_status TEXT, rag_indexed INTEGER DEFAULT 0,
            created_at TEXT);
        """
    )


def _add_raw(conn, *, writer="A", source_path="x.py", text="", status="captured",
             source_type="file"):
    # Fix-W1 2026-09-29: production file-route rows carry the file content in
    # user_prompt with assistant_response EMPTY (clm_folder_watcher.py:819-820;
    # prod aggregate measured 2026-09-29 12:57 local: 83,654 of 84,327 live
    # file-route rows have empty assistant_response + non-empty user_prompt, and
    # 0 rows have the old fixture shape). Since 5489079 (2026-08-18) distill_turn
    # reads file-route content FROM user_prompt, so the old shape (content in
    # assistant_response, user_prompt="q") distilled to 0 points and failed
    # test_distill_flag_off_promotes_code_dump against healthy production code.
    # Session/capture routes are unchanged: their content stays in
    # assistant_response (distill_turn reads assistant_response for non-file).
    if (source_type or "").strip().lower() == "file":
        user_prompt, assistant_response = text, ""
    else:
        user_prompt, assistant_response = "q", text
    cur = conn.execute(
        "INSERT INTO raw_turns(writer, session_id, project, source_path, source_line_start,"
        " source_line_end, assistant_timestamp, user_prompt, assistant_response, status,"
        " source_type)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (writer, "s1", "proj", source_path, 1, 2, "2026-01-01T00:00:00+00:00",
         user_prompt, assistant_response, status, source_type),
    )
    return int(cur.lastrowid)


def test_add_raw_file_route_matches_production_shape():
    """Fix-W1: the file-route fixture row must mirror what clm_folder_watcher
    writes in production: content in user_prompt, assistant_response EMPTY
    (clm_folder_watcher.py:819-820). A fixture that keeps the file content in
    assistant_response tests a row shape that does not exist in prod (0 of
    84,327 live file-route rows, measured 2026-09-29) and silently diverges
    from distill_turn's file-route branch (5489079)."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    rid = _add_raw(conn, writer="A", source_path="D:/proj/foo.py", text=PY_SOURCE)
    row = conn.execute(
        "SELECT user_prompt, assistant_response FROM raw_turns WHERE id=?", (rid,)
    ).fetchone()
    assert row[0] == PY_SOURCE, "file-route content must live in user_prompt"
    assert row[1] == "", "file-route assistant_response must be EMPTY as in prod"
    # Non-file routes keep the legacy shape: prompt 'q', content in the response.
    rid2 = _add_raw(conn, writer="claude", source_path="x.jsonl", text=PROSE_SESSION,
                    source_type="session")
    row2 = conn.execute(
        "SELECT user_prompt, assistant_response FROM raw_turns WHERE id=?", (rid2,)
    ).fetchone()
    assert row2[0] == "q"
    assert row2[1] == PROSE_SESSION
    conn.close()


# ---------------------------------------------------------------------------
# 1) Classifier — unit behaviour
# ---------------------------------------------------------------------------

def test_session_jsonl_prose_not_code_dump():
    """D0 false-positive: session .jsonl with prose must NOT be code_dump."""
    cls = classify_record(
        writer="claude",
        source_type="session",
        source_path="C:/sessions/abc.jsonl",
        text=PROSE_SESSION,
    )
    assert cls.route == "session_turn"
    assert cls.ext == "jsonl"
    assert cls.cls != "code_dump", cls
    assert cls.cls == "knowledge", cls
    # frontmatter flag must default to False here
    assert not cls.frontmatter


def test_session_capture_prose_not_code_dump():
    """Capture route prose must be knowledge even when the ext is jsonl."""
    cls = classify_record(
        writer="A",
        source_type="capture",
        source_path="x.jsonl",
        text="The quick brown fox jumps over the lazy dog and keeps running far away.",
    )
    assert cls.cls == "knowledge", cls


def test_raw_py_file_is_code_dump():
    """A whole .py source file from the folder watcher must be code_dump."""
    cls = classify_record(
        writer="A", source_type="file", source_path="D:/proj/foo.py", text=PY_SOURCE,
    )
    assert cls.cls == "code_dump", cls
    assert cls.route == "file_watch"
    assert cls.ext == "py"
    assert cls.code_score >= 2


def test_markdown_frontmatter_routes_knowledge():
    """Frontmatter markdown must not be 'unknown' (D0 had 20.7% unknown)."""
    cls = classify_record(
        writer="A", source_type="file",
        source_path="D:/proj/docs/rag_rule_map.md", text=FRONTMATTER_MD,
    )
    assert cls.frontmatter, cls
    # Under docs/ → curated_allowlist wins (path allowlist). Otherwise knowledge.
    assert cls.cls in ("curated_allowlist", "knowledge"), cls
    # Now outside allowlist path → knowledge.
    cls2 = classify_record(
        writer="A", source_type="file",
        source_path="D:/random/rag_rule_map.md", text=FRONTMATTER_MD,
    )
    assert cls2.frontmatter
    assert cls2.cls == "knowledge", cls2
    assert cls2.cls != "unknown"


def test_curated_allowlist_path_md():
    """CONTEXT.md / docs/*.md stay curated_allowlist even with code-ish content."""
    cls = classify_record(
        writer="A", source_type="file",
        source_path="D:/proj/docs/CONTEXT.md",
        text="# Context\n- bullet\n- another\nSome prose here.",
    )
    assert cls.cls == "curated_allowlist", cls


def test_allowlist_ext_env_for_curated_json(monkeypatch_env=os.environ):
    """CLM_CODE_ALLOW_EXT_PATH_SCOPED=json lets curated JSON schemas inside an
    allowlist path bypass code_dump (B-D1-03 path-scoped variant)."""
    saved = monkeypatch_env.get("CLM_CODE_ALLOW_EXT_PATH_SCOPED")
    try:
        monkeypatch_env["CLM_CODE_ALLOW_EXT_PATH_SCOPED"] = "json"
        # Inside an allowlist path AND ext-allowlisted → curated.
        cls = classify_record(
            writer="A", source_type="file",
            source_path="D:/proj/docs/curated.json",
            text=CURATED_JSON_SCHEMA,
        )
        assert cls.cls == "curated_allowlist", cls
    finally:
        if saved is None:
            monkeypatch_env.pop("CLM_CODE_ALLOW_EXT_PATH_SCOPED", None)
        else:
            monkeypatch_env["CLM_CODE_ALLOW_EXT_PATH_SCOPED"] = saved


def test_classifier_structured_reason():
    """Reason string must be non-empty and include the score pair (verbose)."""
    cls = classify_record(
        writer="A", source_type="file",
        source_path="D:/proj/foo.py", text=PY_SOURCE,
    )
    assert cls.reason
    assert "c=" in cls.reason and "p=" in cls.reason
    d = cls.as_dict()
    for k in ("cls", "reason", "route", "ext", "code_score", "prose_score", "frontmatter"):
        assert k in d


def test_classifier_never_raises_on_garbage():
    """Fail-open contract: garbage input must not crash the classifier."""
    cls = classify_record(writer="", source_type="", source_path="", text="")
    assert cls.cls in ("code_dump", "knowledge", "curated_allowlist", "unknown")


def test_ext_of_helper():
    assert ext_of("") == "no_path"
    assert ext_of("foo") == "no_ext"
    assert ext_of("foo.PY") == "py"
    assert ext_of("C:\\a\\b\\c.JSONL") == "jsonl"


def test_has_frontmatter_helper():
    assert has_frontmatter(FRONTMATTER_MD)
    assert has_frontmatter("﻿---\nname: x\n---\nbody")
    assert not has_frontmatter("# no frontmatter")
    assert not has_frontmatter("")
    assert not has_frontmatter(None)


# ---------------------------------------------------------------------------
# 2) Watcher ingress policy
# ---------------------------------------------------------------------------

def test_raw_py_blocked_at_watcher(tmp_path=None):
    """ingest_file() must refuse raw code-dumps when the flag is ON (default)."""
    conn = sqlite3.connect(":memory:")
    FW.ensure_schema(conn)
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        inserted = FW.ingest_file(
            conn, "D:/proj/foo.py", zone="Z4", subzone=None, project="proj",
            writer="A", content=PY_SOURCE,
        )
        assert inserted == 0
        rows = conn.execute(
            "SELECT COUNT(*) FROM raw_turns WHERE source_path=?",
            ("D:/proj/foo.py",),
        ).fetchone()[0]
        assert rows == 0
        ev = conn.execute(
            "SELECT action, actor, reason, query FROM filter_events WHERE action='code_dump_reject'"
        ).fetchall()
        assert ev, "expected a filter_events audit row"
        assert ev[0][1] == "folder_watcher"
        assert "code_dump" in ev[0][0]
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_watcher_allows_session_prose_content(tmp_path=None):
    """Knowledge content (prose) still flows through ingest_file."""
    conn = sqlite3.connect(":memory:")
    FW.ensure_schema(conn)
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        inserted = FW.ingest_file(
            conn, "D:/proj/notes.md", zone="Z4", subzone=None, project="proj",
            writer="A", content="# Notes\n\nSome useful knowledge here.",
        )
        assert inserted >= 1
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_flag_off_restores_legacy_behaviour():
    """CLM_CODE_DUMP_FILTER=0 must restore pre-D1 behaviour: even raw code
    content is ingested (regression guard for reversibility)."""
    conn = sqlite3.connect(":memory:")
    FW.ensure_schema(conn)
    saved = os.environ.get("CLM_CODE_DUMP_FILTER")
    os.environ["CLM_CODE_DUMP_FILTER"] = "0"
    try:
        inserted = FW.ingest_file(
            conn, "D:/proj/foo.py", zone="Z4", subzone=None, project="proj",
            writer="A", content=PY_SOURCE,
        )
        assert inserted >= 1, "flag OFF must ingest"
    finally:
        if saved is None:
            os.environ.pop("CLM_CODE_DUMP_FILTER", None)
        else:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


# ---------------------------------------------------------------------------
# 3) Distill ingress policy
# ---------------------------------------------------------------------------

def test_raw_py_blocked_at_distill():
    """distill() must skip raw code-dump turns and mark status='skipped'."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    raw_id = _add_raw(conn, writer="A", source_path="D:/proj/foo.py", text=PY_SOURCE)
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats = D.distill(conn, args)
        assert stats["points_created"] == 0, stats
        assert stats["chunks_indexed"] == 0, stats
        assert stats.get("code_dump_rejected", 0) == 1, stats
        st = conn.execute(
            "SELECT status FROM raw_turns WHERE id=?", (raw_id,),
        ).fetchone()[0]
        assert st == "skipped"
        dp = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE raw_turn_id=?", (raw_id,),
        ).fetchone()[0]
        assert dp == 0
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_distill_flag_off_promotes_code_dump():
    """Flag OFF at distill: code-dump content is promoted to distilled_points
    (legacy behaviour, regression guard for reversibility)."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    _add_raw(conn, writer="A", source_path="D:/proj/foo.py", text=PY_SOURCE)
    saved = os.environ.get("CLM_CODE_DUMP_FILTER")
    os.environ["CLM_CODE_DUMP_FILTER"] = "0"
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats = D.distill(conn, args)
        assert stats["points_created"] >= 1, stats
        assert stats.get("code_dump_rejected", 0) == 0
    finally:
        if saved is None:
            os.environ.pop("CLM_CODE_DUMP_FILTER", None)
        else:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_distill_reject_is_idempotent():
    """Re-running distill on a skipped code-dump turn must not duplicate work
    and must not crash (QNight-safe)."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    raw_id = _add_raw(conn, writer="A", source_path="D:/proj/foo.py", text=PY_SOURCE)
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats1 = D.distill(conn, args)
        assert stats1["code_dump_rejected"] == 1
        # Second pass: turn is already 'skipped', load_raw_turns() filters it
        # out. Nothing should change.
        stats2 = D.distill(conn, args)
        assert stats2["raw_seen"] == 0
        assert stats2["points_created"] == 0
        dp = conn.execute(
            "SELECT COUNT(*) FROM distilled_points WHERE raw_turn_id=?", (raw_id,),
        ).fetchone()[0]
        assert dp == 0
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_distill_session_turn_still_promoted():
    """A session-route raw turn (claude writer) must keep being distilled even
    with the flag ON — the distill-side gate is scoped to file-route only."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    _add_raw(conn, writer="claude", source_path="x.jsonl", text=PROSE_SESSION,
             source_type="session")
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats = D.distill(conn, args)
        assert stats["points_created"] >= 1, stats
        assert stats.get("code_dump_rejected", 0) == 0
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


# ---------------------------------------------------------------------------
# 4) B-D1-01: source_type preserved through load + file-only gate
# ---------------------------------------------------------------------------

def test_b_d1_01_source_type_survives_load():
    """RawTurn.source_type must be populated from raw_turns.source_type so the
    distill gate can distinguish file-route from session/capture/manual turns.
    Locks in the B-D1-01 fix (previously RawTurn had no source_type field and
    _turn_is_code_dump hardcoded 'file')."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    _add_raw(conn, writer="A", source_path="x.py", text=PY_SOURCE,
             source_type="file")
    _add_raw(conn, writer="claude", source_path="y.jsonl", text=PROSE_SESSION,
             source_type="session")
    _add_raw(conn, writer="A", source_path="z.md", text="# note",
             source_type="capture")
    _add_raw(conn, writer="A", source_path="w.md", text="# legacy row",
             source_type="")  # missing/NULL-ish source_type
    writers = D.get_writers()
    args_limit = 100
    rows = D.load_raw_turns(conn, limit=args_limit, include_distilled=True)
    by_path = {r.source_path: r for r in rows}
    assert by_path["x.py"].source_type == "file"
    assert by_path["y.jsonl"].source_type == "session"
    assert by_path["z.md"].source_type == "capture"
    # Missing source_type must remain empty — never silently coerced to 'file'.
    assert by_path["w.md"].source_type == ""
    conn.close()


def test_b_d1_01_session_code_rich_exempt_from_gate():
    """Session-route raw turn with code-rich content must NOT be code-dump
    rejected at distill — the gate only applies when source_type=='file'.
    Regression for B-D1-01 (earlier code hardcoded 'file' and skipped these)."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    raw_id = _add_raw(conn, writer="claude", source_path="snippet.py",
                      text=PY_SOURCE, source_type="session")
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats = D.distill(conn, args)
        assert stats.get("code_dump_rejected", 0) == 0, stats
        # Turn was NOT marked skipped (gate exempt).
        st = conn.execute(
            "SELECT status FROM raw_turns WHERE id=?", (raw_id,),
        ).fetchone()[0]
        assert st != "skipped"
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_b_d1_01_capture_code_rich_exempt_from_gate():
    """Capture-route raw turn with code-rich content is also exempt."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    raw_id = _add_raw(conn, writer="A", source_path="snippet.py",
                      text=PY_SOURCE, source_type="capture")
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats = D.distill(conn, args)
        assert stats.get("code_dump_rejected", 0) == 0, stats
        st = conn.execute(
            "SELECT status FROM raw_turns WHERE id=?", (raw_id,),
        ).fetchone()[0]
        assert st != "skipped"
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_b_d1_01_missing_source_type_not_treated_as_file():
    """Legacy raw turns with NULL/empty source_type must NOT be silently
    coerced to 'file' by the gate. The gate treats them as NOT file."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    raw_id = _add_raw(conn, writer="A", source_path="snippet.py",
                      text=PY_SOURCE, source_type="")
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats = D.distill(conn, args)
        assert stats.get("code_dump_rejected", 0) == 0, stats
        st = conn.execute(
            "SELECT status FROM raw_turns WHERE id=?", (raw_id,),
        ).fetchone()[0]
        assert st != "skipped"
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


def test_b_d1_01_file_route_still_rejected():
    """Sanity: an actual source_type='file' raw turn with code content IS
    still code-dump rejected (gate not weakened)."""
    conn = sqlite3.connect(":memory:")
    _seed_distill_db(conn)
    D.init_db(conn)
    raw_id = _add_raw(conn, writer="A", source_path="D:/proj/foo.py",
                      text=PY_SOURCE, source_type="file")
    saved = os.environ.pop("CLM_CODE_DUMP_FILTER", None)
    try:
        args = argparse.Namespace(limit=10, max_points_per_turn=3,
                                  include_distilled=False, dry_run=False,
                                  search="", search_limit=5)
        stats = D.distill(conn, args)
        assert stats.get("code_dump_rejected", 0) == 1, stats
        st = conn.execute(
            "SELECT status FROM raw_turns WHERE id=?", (raw_id,),
        ).fetchone()[0]
        assert st == "skipped"
    finally:
        if saved is not None:
            os.environ["CLM_CODE_DUMP_FILTER"] = saved
        conn.close()


# ---------------------------------------------------------------------------
# 5) B-D1-02: canonicalized allowlist path matching
# ---------------------------------------------------------------------------

def test_b_d1_02_docs_marker_matches_canonical():
    """/docs/ marker must hit canonical paths regardless of separator style or
    case."""
    from clm_lib.code_classifier import _allowlist_path_hit
    assert _allowlist_path_hit("d:/proj/docs/foo.md", "foo.md")
    assert _allowlist_path_hit("d:\\proj\\docs\\foo.md", "foo.md")
    assert _allowlist_path_hit("D:/PROJ/DOCS/FOO.MD", "foo.md")


def test_b_d1_02_mydocs_does_NOT_match_docs_marker():
    """Segment boundary: 'mydocs' must NOT satisfy the '/docs/' marker."""
    from clm_lib.code_classifier import _allowlist_path_hit
    assert not _allowlist_path_hit("d:/proj/mydocs/foo.md", "foo.md")
    assert not _allowlist_path_hit("d:/proj/predocs/foo.md", "foo.md")


def test_b_d1_02_traversal_negative():
    """Traversal: 'C:/repo/docs/../src/payload.md' canonicalizes to
    'c:/repo/src/payload.md' — must NOT match the '/docs/' marker. This is
    the B-D1-02 traversal-negative case."""
    from clm_lib.code_classifier import _allowlist_path_hit
    assert not _allowlist_path_hit("C:/repo/docs/../src/payload.md", "payload.md")
    # And the canonicalized file is no longer under docs at all.
    cls = classify_record(
        writer="A", source_type="file",
        source_path="C:/repo/docs/../src/payload.md",
        text="# Payload\n\nProse.",
    )
    assert cls.cls != "curated_allowlist", cls


def test_b_d1_02_dot_segments_resolved():
    """'.' segments must be resolved lexically without filesystem access."""
    from clm_lib.code_classifier import _allowlist_path_hit
    assert _allowlist_path_hit("D:/proj/./docs/foo.md", "foo.md")
    assert _allowlist_path_hit("D:/proj/a/../docs/foo.md", "foo.md")


def test_b_d1_02_basename_marker_still_works():
    """Basename markers (context.md, agents.md, readme.md) unchanged."""
    from clm_lib.code_classifier import _allowlist_path_hit
    assert _allowlist_path_hit("d:/any/path/context.md", "context.md")
    assert _allowlist_path_hit("d:/any/path/AGENTS.md", "agents.md")
    # But not as a substring of a different basename.
    assert not _allowlist_path_hit("d:/any/path/mycontext.md", "mycontext.md")


# ---------------------------------------------------------------------------
# 6) B-D1-03 / C-D1-02: split extension override env vars
# ---------------------------------------------------------------------------

def _clear_all_ext_env():
    for k in ("CLM_CODE_ALLOW_EXT", "CLM_CODE_ALLOW_EXT_PATH_SCOPED",
              "CLM_CODE_ALLOW_EXT_GLOBAL", "CLM_CODE_ALLOW_EXT_LEGACY"):
        os.environ.pop(k, None)


def test_b_d1_03_path_scoped_in_path_allows():
    """CLM_CODE_ALLOW_EXT_PATH_SCOPED=json fires inside an allowlist path."""
    _clear_all_ext_env()
    os.environ["CLM_CODE_ALLOW_EXT_PATH_SCOPED"] = "json"
    try:
        cls = classify_record(
            writer="A", source_type="file",
            source_path="D:/proj/docs/curated.json",
            text=CURATED_JSON_SCHEMA,
        )
        assert cls.cls == "curated_allowlist", cls
    finally:
        _clear_all_ext_env()


def test_b_d1_03_path_scoped_out_of_path_denies():
    """CLM_CODE_ALLOW_EXT_PATH_SCOPED does NOT fire outside allowlist paths —
    the same JSON content must NOT be promoted to curated_allowlist."""
    _clear_all_ext_env()
    os.environ["CLM_CODE_ALLOW_EXT_PATH_SCOPED"] = "json"
    try:
        cls = classify_record(
            writer="A", source_type="file",
            source_path="D:/random/not_curated.json",
            text=CURATED_JSON_SCHEMA,
        )
        assert cls.cls != "curated_allowlist", cls
    finally:
        _clear_all_ext_env()


CODE_HEAVY_JSON = """{
  "name": "svc",
  "handlers": {
    "onRequest": function(req) { return req.json(); },
    "onError": (err) => { console.error(err); }
  },
  "init": async function() { await this.connect(); }
}"""


def test_b_d1_03_global_out_of_path_allows():
    """CLM_CODE_ALLOW_EXT_GLOBAL=json fires even outside allowlist paths.
    Rule 2 is an escape hatch: it only fires when the content already looks
    code-heavy (cs>=2), which is the curated-JSON-with-JS case it exists for."""
    _clear_all_ext_env()
    os.environ["CLM_CODE_ALLOW_EXT_GLOBAL"] = "json"
    try:
        cls = classify_record(
            writer="A", source_type="file",
            source_path="D:/random/not_curated.json",
            text=CODE_HEAVY_JSON,
        )
        assert cls.cls == "curated_allowlist", cls
        assert "allowlist_ext_global" in cls.reason
    finally:
        _clear_all_ext_env()


def test_b_d1_03_legacy_env_ignored_by_default(caplog=None):
    """CLM_CODE_ALLOW_EXT without CLM_CODE_ALLOW_EXT_LEGACY=1 must be IGNORED
    (secure default) — the same content that used to be curated is not."""
    _clear_all_ext_env()
    os.environ["CLM_CODE_ALLOW_EXT"] = "json"
    try:
        # Reset the warn-once flag so the warning fires in this test too.
        import clm_lib.code_classifier as CC
        if hasattr(CC._global_allow_ext, "_warned"):
            delattr(CC._global_allow_ext, "_warned")
        cls = classify_record(
            writer="A", source_type="file",
            source_path="D:/random/not_curated.json",
            text=CURATED_JSON_SCHEMA,
        )
        assert cls.cls != "curated_allowlist", cls
    finally:
        _clear_all_ext_env()


def test_b_d1_03_legacy_env_honoured_when_legacy_flag_on():
    """CLM_CODE_ALLOW_EXT + CLM_CODE_ALLOW_EXT_LEGACY=1 restores the pre-fix
    global behaviour (escape hatch, emits a warning)."""
    _clear_all_ext_env()
    os.environ["CLM_CODE_ALLOW_EXT"] = "json"
    os.environ["CLM_CODE_ALLOW_EXT_LEGACY"] = "1"
    try:
        import clm_lib.code_classifier as CC
        if hasattr(CC._global_allow_ext, "_legacy_warned"):
            delattr(CC._global_allow_ext, "_legacy_warned")
        cls = classify_record(
            writer="A", source_type="file",
            source_path="D:/random/not_curated.json",
            text=CODE_HEAVY_JSON,
        )
        assert cls.cls == "curated_allowlist", cls
    finally:
        _clear_all_ext_env()


def test_b_d1_03_precedence_global_plus_legacy_unions_not_narrows():
    """When both CLM_CODE_ALLOW_EXT (legacy ON) and CLM_CODE_ALLOW_EXT_GLOBAL
    are set, the union applies — legacy does NOT narrow the global set."""
    _clear_all_ext_env()
    os.environ["CLM_CODE_ALLOW_EXT"] = "yaml"
    os.environ["CLM_CODE_ALLOW_EXT_LEGACY"] = "1"
    os.environ["CLM_CODE_ALLOW_EXT_GLOBAL"] = "json"
    try:
        cls_json = classify_record(
            writer="A", source_type="file",
            source_path="D:/random/x.json",
            text=CODE_HEAVY_JSON,
        )
        assert cls_json.cls == "curated_allowlist", cls_json
        # Legacy yaml ALSO applies (union).
        cls_yaml = classify_record(
            writer="A", source_type="file",
            source_path="D:/random/x.yaml",
            text=CODE_HEAVY_JSON,
        )
        assert cls_yaml.cls == "curated_allowlist", cls_yaml
    finally:
        _clear_all_ext_env()


def test_b_d1_03_unset_secure_default():
    """With no extension env vars set at all, .json outside an allowlist path
    must NOT be curated_allowlist — the secure default holds."""
    _clear_all_ext_env()
    cls = classify_record(
        writer="A", source_type="file",
        source_path="D:/random/not_curated.json",
        text=CURATED_JSON_SCHEMA,
    )
    assert cls.cls != "curated_allowlist", cls


if __name__ == "__main__":
    test_session_jsonl_prose_not_code_dump()
    test_session_capture_prose_not_code_dump()
    test_raw_py_file_is_code_dump()
    test_markdown_frontmatter_routes_knowledge()
    test_curated_allowlist_path_md()
    test_allowlist_ext_env_for_curated_json()
    test_classifier_structured_reason()
    test_classifier_never_raises_on_garbage()
    test_ext_of_helper()
    test_has_frontmatter_helper()
    test_raw_py_blocked_at_watcher()
    test_watcher_allows_session_prose_content()
    test_flag_off_restores_legacy_behaviour()
    test_add_raw_file_route_matches_production_shape()
    test_raw_py_blocked_at_distill()
    test_distill_flag_off_promotes_code_dump()
    test_distill_reject_is_idempotent()
    test_distill_session_turn_still_promoted()
    test_b_d1_01_source_type_survives_load()
    test_b_d1_01_session_code_rich_exempt_from_gate()
    test_b_d1_01_capture_code_rich_exempt_from_gate()
    test_b_d1_01_missing_source_type_not_treated_as_file()
    test_b_d1_01_file_route_still_rejected()
    test_b_d1_02_docs_marker_matches_canonical()
    test_b_d1_02_mydocs_does_NOT_match_docs_marker()
    test_b_d1_02_traversal_negative()
    test_b_d1_02_dot_segments_resolved()
    test_b_d1_02_basename_marker_still_works()
    test_b_d1_03_path_scoped_in_path_allows()
    test_b_d1_03_path_scoped_out_of_path_denies()
    test_b_d1_03_global_out_of_path_allows()
    test_b_d1_03_legacy_env_ignored_by_default()
    test_b_d1_03_legacy_env_honoured_when_legacy_flag_on()
    test_b_d1_03_precedence_global_plus_legacy_unions_not_narrows()
    test_b_d1_03_unset_secure_default()
    print("OK D1 code_classifier + ingress policy + B-D1-01..03 regression")
