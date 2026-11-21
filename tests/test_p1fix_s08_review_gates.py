"""S8 review gates (F-B5 + C14): byte checks at publication read and review apply.

Plan: STAGE2_PLAN.md Sprint 8 (v8, SHA b6072a27...). Two gates, one code
vocabulary (the S1 reason codes, DEC-B22 code-leading messages):

(a) ``_read_publication`` in ``bin/clm_lib/review_ingest.py``: after the
    payload/refs shape check, the whole parsed row's string leaves are
    scanned; a failure raises ``ValueError`` into the existing invalid-line
    pattern (counted + receipted, never a crash).
(b) ``handle_review_apply`` in ``bin/clm_lib/routes_write.py``: a dedicated
    byte-check handler, nested in the outer validation try immediately
    after the parse + dict check, routes by ``row[2]`` (candidate_type):
    ``metadata_enrich`` -> INVALID_PAYLOAD exit via the shared routine
    (built here, adopted by S15); any other type -> quarantine branch
    (DEC-B12 shape mirroring UNKNOWN_POINT_TYPE). Both RETURN, never
    re-raise, no fall-through to apply.

The byte-scan helper ``_leaf_byte_failure`` is duplicated in the two gate
modules (adding it to clm_text_integrity.py is outside S8's file scope).
Precedence: NUL > control > depth-exceedance (same single-slot reading as
S7: a definite corruption code beats scan-incompleteness).

NOTE (DEC-B15): ``test_metadata_byte_failure_terminates_rejected`` is MOVED
from S8 to S15. S8 asserts the metadata disposition only for the exceedance
code (the shared routine is code-identical for all codes); the NUL-metadata
case is asserted authoritatively by S15's moved test.

Harness notes: review_ingest is imported via the package (as the
incremental tests do). routes_write is loaded via spec_from_file_location
under a unique module name (narrow-harness pattern): ``_bind_api_globals``
is neutralized, so ``_apply_log`` MUST be set on the loaded module or the
quarantine branch raises NameError (in production the entry call to
``_bind_api_globals`` binds it). The generation gate in apply_all is
satisfied by setting SERVER_GENERATION + passing the same generation in
the body; the pause check is stubbed off.
"""

import importlib.util
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

from clm_lib import review_ingest  # noqa: E402
from clm_lib.schema import ensure_schema  # noqa: E402

NOW = datetime.now(timezone.utc).isoformat()


def _pub_row(qid, ctype, payload, refs=None):
    return {
        "queue_version": "candidate-queue.1",
        "queue_id": qid,
        "cluster_id": "c1",
        "candidate_type": ctype,
        "payload": payload,
        "source_refs": ["raw:1"] if refs is None else refs,
    }


def _write_pub(path, rows):
    path.write_bytes(
        "".join(json.dumps(r) + "\n" for r in rows).encode("utf-8")
    )


def _read_pub(path, root):
    fp = review_ingest._file_identity(str(path), root)
    return review_ingest._read_publication(str(path), root, fp)


def _load_routes(db_path, log):
    """Load routes_write.py under a unique name, wired to a scratch DB."""
    spec = importlib.util.spec_from_file_location(
        "rw_s08_test", REPO / "bin" / "clm_lib" / "routes_write.py"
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


def _seed_queue(conn, rows):
    for qid, ctype, payload in rows:
        conn.execute(
            "INSERT INTO review_queue(queue_id,candidate_type,payload_json,"
            "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?)",
            (qid, ctype, json.dumps(payload), "[1]", "pending", NOW),
        )
    conn.commit()


def _fresh(path):
    return sqlite3.connect(path)


def _deep_payload(depth, leaf="deep"):
    value = leaf
    for _ in range(depth):
        value = {"next": value}
    return {"point": value}


def test_publication_rejects_nul_line(tmp_path):
    root = os.path.normcase(os.path.realpath(str(tmp_path)))
    pub = tmp_path / "q.jsonl"
    _write_pub(pub, [
        _pub_row("q-clean", "redistill_candidate", {"point": "clean fact"}),
        _pub_row("q-nul", "redistill_candidate", {"point": "bad\x00fact"}),
        _pub_row("q-bel", "redistill_candidate", {"point": "ding\x07bell"}),
        _pub_row("q-nested", "redistill_candidate",
                 {"suggested": [{"point": "nested\x00here"}]}),
    ])
    result = _read_pub(pub, root)
    assert result.invalid_count == 3
    assert [r[0] for r in result.records] == ["q-clean"]
    errors = {s["line"]: s["error"] for s in result.invalid_samples}
    # Gate (a) scans the whole parsed row, so leaf paths carry the payload. prefix.
    assert errors[2].startswith("nul_byte_present:payload.point")
    assert errors[3].startswith("control_char_present:payload.point")
    assert errors[4].startswith("nul_byte_present:payload.suggested.0.point")
    assert all(len(e) <= 160 for e in errors.values())


def test_apply_quarantines_nul_payload(tmp_path):
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_queue(conn, [
        ("q-nul", "redistill_candidate", {"point": "bad\x00fact", "confidence": 0.9}),
        ("q-bel", "redistill_candidate", {"point": "ding\x07bell", "confidence": 0.9}),
    ])
    conn.close()
    log = []
    mod = _load_routes(db, log)
    res = mod.handle_review_apply({"queue_id": "q-nul"})
    assert res == {
        "ok": False, "result": "error", "error_name": "nul_byte_present",
        "error": "nul_byte_present:point", "terminal": True,
        "status": "quarantined",
    }
    # Committed outside the validation rollback path: visible on a fresh conn.
    conn = _fresh(db)
    row = conn.execute(
        "SELECT status, decided_at, decided_by FROM review_queue WHERE queue_id='q-nul'"
    ).fetchone()
    assert row[0] == "quarantined"
    assert row[1] is not None and row[2] == "human"
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM rag_chunks").fetchone()[0] == 0
    conn.close()
    assert log == ["QUARANTINED q-nul nul_byte_present"]
    # Terminal: a second attempt is refused as already decided.
    res2 = mod.handle_review_apply({"queue_id": "q-nul"})
    assert res2["error_name"] == "ALREADY_DECIDED"
    # Control-char-only payload quarantines under its own code.
    res3 = mod.handle_review_apply({"queue_id": "q-bel"})
    assert res3["error_name"] == "control_char_present"
    assert res3["status"] == "quarantined"
    assert res3["terminal"] is True


def test_clean_publication_unaffected(tmp_path):
    root = os.path.normcase(os.path.realpath(str(tmp_path)))
    pub = tmp_path / "q.jsonl"
    _write_pub(pub, [
        _pub_row("q-1", "redistill_candidate",
                 {"point": "tab\there and newline\nthere"}),
        _pub_row("q-2", "metadata_enrich",
                 {"suggested_subjects": ["tiếng Việt", "emoji 🎉"]}),
        _pub_row("q-3", "purge_candidate", {"point": "plain"}),
    ])
    result = _read_pub(pub, root)
    assert result.invalid_count == 0
    assert [r[0] for r in result.records] == ["q-1", "q-2", "q-3"]
    # Clean apply control: the byte check does not break clean applies.
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_queue(conn, [
        ("q-clean", "redistill_candidate", {"point": "clean fact", "confidence": 0.9}),
    ])
    conn.close()
    log = []
    mod = _load_routes(db, log)
    res = mod.handle_review_apply({"queue_id": "q-clean"})
    assert res["ok"] is True
    conn = _fresh(db)
    assert conn.execute("SELECT status FROM review_queue").fetchone()[0] == "applied"
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 1
    conn.close()


def test_quarantined_counts_as_failed(tmp_path):
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_queue(conn, [
        ("q-nul", "purge_candidate", {"point": "bad\x00fact"}),
    ])
    conn.close()
    log = []
    mod = _load_routes(db, log)
    mod.HOME = str(tmp_path)
    mod._qpause_requested = lambda: False
    mod.SERVER_GENERATION = "live-gen-1"
    res = mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "purge_candidate"})
    assert res["ok"] is False
    assert res["error_name"] == "APPLY_ALL_FAILED"
    assert res["applied"] == 0
    assert res["rejected"] == 0
    assert res["failed"] == 1
    conn = _fresh(db)
    assert conn.execute("SELECT status FROM review_queue").fetchone()[0] == "quarantined"
    conn.close()
    assert any(line.startswith("FAIL q-nul nul_byte_present") for line in log)


def test_exceedance_disposition_at_both_gates(tmp_path):
    root = os.path.normcase(os.path.realpath(str(tmp_path)))
    # Gate (a): a 200-deep payload is invalid; a 50-deep one lands. (The
    # exact 100/101 boundary is pinned at the string_leaves level by S1;
    # gate (a) scans the whole row, which adds wrapper levels, so the
    # test uses margins, not the boundary.)
    pub = tmp_path / "q.jsonl"
    _write_pub(pub, [
        _pub_row("q-deep", "redistill_candidate", _deep_payload(200)),
        _pub_row("q-shallow", "redistill_candidate", _deep_payload(50)),
    ])
    result = _read_pub(pub, root)
    assert result.invalid_count == 1
    assert [r[0] for r in result.records] == ["q-shallow"]
    assert result.invalid_samples[0]["error"].startswith("scan_depth_exceeded:")
    # Gate (b) metadata: exceedance -> INVALID_PAYLOAD exit (rejected).
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_queue(conn, [
        ("q-meta", "metadata_enrich", _deep_payload(150)),
        ("q-red", "redistill_candidate", _deep_payload(150)),
        ("q-badjson", "redistill_candidate", {"point": "x"}),
    ])
    conn.execute(
        "UPDATE review_queue SET payload_json='not json{' WHERE queue_id='q-badjson'")
    conn.commit()
    conn.close()
    log = []
    mod = _load_routes(db, log)
    res = mod.handle_review_apply({"queue_id": "q-meta"})
    assert res["error_name"] == "INVALID_PAYLOAD"
    assert res["error"].startswith("scan_depth_exceeded:")
    assert res["terminal"] is True and res["status"] == "rejected"
    conn = _fresh(db)
    row = conn.execute(
        "SELECT status, decided_by FROM review_queue WHERE queue_id='q-meta'"
    ).fetchone()
    assert row == ("rejected", "human")  # status-only UPDATE keeps claim values
    conn.close()
    # Gate (b) non-metadata: exceedance -> quarantined under the exceedance code.
    res2 = mod.handle_review_apply({"queue_id": "q-red"})
    assert res2["error_name"] == "scan_depth_exceeded"
    assert res2["status"] == "quarantined" and res2["terminal"] is True
    # Discriminator (S15): a JSON parse error still takes the OUTER path --
    # the dedicated handler does not catch it -- but the outer path is now
    # TERMINAL (S15 adopts the shared exit routine): rejected, claim values
    # kept, second attempt refused as already decided.
    res3 = mod.handle_review_apply({"queue_id": "q-badjson"})
    assert res3 == {
        "ok": False, "result": "error", "error_name": "INVALID_PAYLOAD",
        "error": "Expecting value: line 1 column 1 (char 0)",
        "terminal": True, "status": "rejected",
    }
    conn = _fresh(db)
    row = conn.execute(
        "SELECT status, decided_by FROM review_queue WHERE queue_id='q-badjson'"
    ).fetchone()
    assert row == ("rejected", "human")
    conn.close()
    res4 = mod.handle_review_apply({"queue_id": "q-badjson"})
    assert res4["error_name"] == "ALREADY_DECIDED"


def test_benchmark_review_gates(tmp_path):
    root = os.path.normcase(os.path.realpath(str(tmp_path)))
    started = time.monotonic()
    rows = []
    for i in range(50):
        if i % 5 == 0:
            rows.append(_pub_row(f"q-{i}", "redistill_candidate",
                                 {"point": f"bad\x00{i}"}))
        elif i % 5 == 1:
            rows.append(_pub_row(f"q-{i}", "redistill_candidate",
                                 {"point": f"ding\x07{i}"}))
        else:
            rows.append(_pub_row(f"q-{i}", "redistill_candidate",
                                 {"point": f"clean fact {i}"}))
    pub = tmp_path / "q.jsonl"
    _write_pub(pub, rows)
    result = _read_pub(pub, root)
    assert result.invalid_count == 20
    assert len(result.records) == 30
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    applies = []
    for i in range(20):
        if i % 4 == 0:
            applies.append((f"a-{i}", "redistill_candidate", {"point": f"bad\x00{i}"}))
        elif i % 4 == 1:
            applies.append((f"a-{i}", "metadata_enrich", _deep_payload(150)))
        else:
            applies.append((f"a-{i}", "redistill_candidate",
                            {"point": f"clean {i}", "confidence": 0.9}))
    _seed_queue(conn, applies)
    conn.close()
    log = []
    mod = _load_routes(db, log)
    quarantined = rejected = applied = 0
    for qid, _ctype, _payload in applies:
        res = mod.handle_review_apply({"queue_id": qid})
        if res.get("status") == "quarantined":
            quarantined += 1
        elif res.get("status") == "rejected":
            rejected += 1
        elif res["ok"] is True:
            applied += 1
    assert (quarantined, rejected, applied) == (5, 5, 10)
    assert time.monotonic() - started < 60


def test_real_ingest_apply_pass(tmp_path):
    """Full ingest + apply pass on a scratch DB.

    The NUL publication line is refused at gate (a); the clean record flows
    into review_queue and applies via the real single-apply path; a NUL
    payload seeded directly (as one that arrived before S8, or via another
    path) is quarantined by gate (b) through the real batch path -- defense
    in depth. apply_all takes one candidate_type per call and redistill is
    scorer-gated, so the two rows take the two real paths.
    """
    root = os.path.normcase(os.path.realpath(str(tmp_path)))
    pub = tmp_path / "q.jsonl"
    _write_pub(pub, [
        _pub_row("q-nul-line", "redistill_candidate", {"point": "bad\x00fact"}),
        _pub_row("q-clean-line", "redistill_candidate",
                 {"point": "real clean fact", "confidence": 0.9}),
    ])
    result = _read_pub(pub, root)
    assert result.invalid_count == 1
    assert [r[0] for r in result.records] == ["q-clean-line"]
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    for qid, _cluster, kind, payload_json, refs_json in result.records:
        # Records carry payload/refs as JSON strings already; insert verbatim.
        conn.execute(
            "INSERT INTO review_queue(queue_id,candidate_type,payload_json,"
            "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?)",
            (qid, kind, payload_json, refs_json, "pending", NOW),
        )
    _seed_queue(conn, [
        ("q-nul-payload", "purge_candidate", {"point": "bad\x00fact"}),
    ])
    conn.close()
    log = []
    mod = _load_routes(db, log)
    mod.HOME = str(tmp_path)
    mod._qpause_requested = lambda: False
    mod.SERVER_GENERATION = "live-gen-1"
    res = mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "purge_candidate"})
    assert res["applied"] == 0
    assert res["failed"] == 1
    assert res["rejected"] == 0
    res_clean = mod.handle_review_apply({"queue_id": "q-clean-line"})
    assert res_clean["ok"] is True
    conn = _fresh(db)
    statuses = dict(conn.execute("SELECT queue_id, status FROM review_queue").fetchall())
    assert statuses == {"q-clean-line": "applied", "q-nul-payload": "quarantined"}
    points = conn.execute("SELECT point FROM distilled_points").fetchall()
    assert points == [("real clean fact",)]
    conn.close()
