# pyright: reportAttributeAccessIssue=false
# Isolated N31-02 typed lineage: point id must not apply as colliding raw id.
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

from clm_lib.schema import ensure_schema
import clm_librarian_adjudication as adj


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def route(path):
    mod = load("rw_n31_" + path.stem, "bin/clm_lib/routes_write.py")
    mod._bind_api_globals = lambda: None
    mod._ensure_review_table = lambda c: None
    mod.json = json
    mod.datetime = datetime
    mod.timezone = timezone
    mod._table_columns = lambda c, t: {str(row[1]) for row in c.execute(f"PRAGMA table_info({t})")}
    mod.connect = lambda: sqlite3.connect(path)
    return mod


def counts(path):
    c = sqlite3.connect(path)
    out = tuple(
        c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        for t in ("distilled_points", "rag_chunks", "rag_chunks_fts")
    )
    c.close()
    return out


def _seed_queue(conn, qid, payload, source_refs, now):
    conn.execute(
        "INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,status,ingested_at) "
        "VALUES(?,?,?,?,'pending',?)",
        (qid, "redistill_candidate", json.dumps(payload), json.dumps(source_refs), now),
    )


def test_point1_of_raw42_must_not_apply_as_raw1(tmp_path):
    qb = load("qb_n31", "qsleep/controller/queue_builder.py")
    candidate = {
        "candidate_only": True,
        "cluster_id": "fixture",
        "findings": [{
            "id": 0,
            "source_ids": [1],
            "subject": "expected raw 42",
            "point": "belongs to raw 42",
            "point_type": "abstractive",
            "confidence": 0.9,
            "evidence_snippet": "raw 42 evidence",
        }],
    }
    report = {
        "cluster_id": "fixture",
        "raw_ids": [42],
        "distilled_point_ids": [1],
        "objects": {"distilled_points": [{"id": 1, "raw_turn_id": 42, "point": "old raw 42 point"}]},
    }
    result = adj.adjudicate(report, candidate)
    assert result["approved_candidates"] == []
    assert result["hallucination_risk"] == "high"
    assert result["rejected_candidates"]
    assert result["rejected_candidates"][0]["reason"] == adj.HALLUCINATED_SOURCE

    typed_finding = {
        "id": 0,
        "source_ids": [{"kind": "point", "id": 1, "raw_turn_id": 42}],
        "subject": "expected raw 42",
        "point": "belongs to raw 42",
        "point_type": "abstractive",
        "confidence": 0.9,
        "evidence_snippet": "raw 42 evidence",
    }
    typed = adj.adjudicate(report, {"candidate_only": True, "cluster_id": "fixture", "findings": [typed_finding]})
    assert typed["hallucination_risk"] == "low"
    item = qb.build_queue_items(typed, {"findings": [typed_finding]}, "fixture")[0]
    refs = item["source_refs"]
    assert refs and isinstance(refs[0], dict)
    assert refs[0]["kind"] == "point"
    assert str(refs[0]["id"]) == "1"
    assert int(refs[0]["raw_turn_id"]) == 42

    db = tmp_path / "namespace.db"
    conn = sqlite3.connect(db)
    ensure_schema(conn)
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at) "
        "VALUES(1,'codex','s','p','wrong','u1','a1','raw1',?)",
        (now,),
    )
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at) "
        "VALUES(42,'codex','s','p','right','u42','a42','raw42',?)",
        (now,),
    )
    conn.execute(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,point_type,confidence,verify_status,rag_indexed,created_at) "
        "VALUES(1,42,'right','old raw 42 point','abstractive',.9,'auto_approved',0,?)",
        (now,),
    )
    _seed_queue(conn, item["queue_id"], item["payload"], item["source_refs"], now)
    conn.commit()
    conn.close()

    applied = route(db).handle_review_apply({"queue_id": item["queue_id"], "actor": "self_adjudicate"})
    assert applied["ok"] is True
    assert applied["anchor_raw_turn_id"] == 42
    assert applied["anchor_raw_turn_id"] != 1

    db_untyped = tmp_path / "untyped.db"
    conn = sqlite3.connect(db_untyped)
    ensure_schema(conn)
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at) "
        "VALUES(1,'codex','s','p','wrong','u1','a1','raw1',?)",
        (now,),
    )
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at) "
        "VALUES(42,'codex','s','p','right','u42','a42','raw42',?)",
        (now,),
    )
    conn.execute(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,point,point_type,confidence,verify_status,rag_indexed,created_at) "
        "VALUES(1,42,'right','old raw 42 point','abstractive',.9,'auto_approved',0,?)",
        (now,),
    )
    _seed_queue(
        conn,
        "untyped-point",
        {"point": "do not attach to raw 1", "point_type": "abstractive"},
        ["1"],
        now,
    )
    conn.commit()
    conn.close()
    untyped = route(db_untyped).handle_review_apply({"queue_id": "untyped-point"})
    assert untyped["ok"] is False
    assert untyped["error_name"] == "AMBIGUOUS_SOURCE_REF"
    assert counts(db_untyped)[1:] == (0, 0)


def test_typed_valid_raw42_applies(tmp_path):
    db = tmp_path / "typed_raw.db"
    conn = sqlite3.connect(db)
    ensure_schema(conn)
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at) "
        "VALUES(1,'codex','s','p','wrong','u1','a1','raw1',?)",
        (now,),
    )
    conn.execute(
        "INSERT INTO raw_turns(id,writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at) "
        "VALUES(42,'codex','s','p','right','u42','a42','raw42',?)",
        (now,),
    )
    payload = {"point": "canonical typed raw", "point_type": "extractive", "evidence_excerpt": "quoted"}
    _seed_queue(conn, "typed-raw", payload, [{"kind": "raw", "id": 42}], now)
    conn.commit()
    conn.close()
    out = route(db).handle_review_apply({"queue_id": "typed-raw", "actor": "self_adjudicate"})
    assert out["ok"] is True
    assert out["anchor_raw_turn_id"] == 42
    assert counts(db) == (1, 1, 1)


def test_deleted_parent_rejected_zero_writes(tmp_path):
    db = tmp_path / "dead.db"
    conn = sqlite3.connect(db)
    ensure_schema(conn)
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,user_prompt,assistant_response,content_hash,created_at,deleted_at) "
        "VALUES('codex','s','p','x','u','a','dead',?,?)",
        (now, now),
    )
    _seed_queue(conn, "dead", {"point": "do not apply", "point_type": "extractive"}, [1], now)
    conn.commit()
    conn.close()
    dead = route(db).handle_review_apply({"queue_id": "dead"})
    assert dead["ok"] is False
    assert dead["error_name"] == "NO_RAW_ANCHOR"
    assert counts(db) == (0, 0, 0)
