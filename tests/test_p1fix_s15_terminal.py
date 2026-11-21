"""S15 terminal apply failures (F-C15): deterministic validation failures
terminate; schema-outdated stays pending with an additive signal.

Plan: STAGE2_PLAN.md Sprint 15 (v8, SHA b6072a27...). ``handle_review_apply``
validation failures are deterministic (pure function of payload + schema
version), so the outer validation except now routes through S8's shared
``_invalid_payload_exit`` (DEC-D9) instead of rolling back to ``pending``:
no rollback before the terminal UPDATE, rowcount-checked, status-only
(keeping the claim's ``decided_*`` values), full dict mirroring
TARGET_NOT_FOUND. The byte-check dedicated handler is untouched: metadata
byte failures already route to the shared exit (S8), non-metadata byte
failures still quarantine (S8's ``test_apply_quarantines_nul_payload`` +
the contrast case in the moved test below).

SCHEMA_OUTDATED is unchanged (rollback to pending) + an ADDITIVE signal
(DEC-B28/C43/D11): the exit's dict gains ``schema_outdated: True``,
``apply_all`` counts it, logs one line per item, and carries the counter
on the result dict and on every batch-shaped early return (pause +
generation-mismatch). Failed/ok counting is unchanged.

NO_RAW_ANCHOR and the unique-race branch are UNCHANGED (pinned here).

NOTE (DEC-B15): ``test_metadata_byte_failure_terminates_rejected`` is
MOVED from S8 to this file. S8 asserts the metadata disposition only for
the exceedance code; the NUL/control cases are asserted authoritatively
here. S8's ``test_exceedance_disposition_at_both_gates`` q-badjson block
was updated by S15: a JSON parse error still takes the OUTER path (the
dedicated handler does not catch it), but the outer path is now terminal.

Harness notes: routes_write is loaded via spec_from_file_location under
a unique module name (S8 pattern): ``_bind_api_globals`` is neutralized,
so ``_apply_log`` MUST be set on the loaded module. The SCHEMA_OUTDATED
fixture is a REAL missing column (``ALTER TABLE ... DROP COLUMN`` on an
``ensure_schema`` DB), not a stubbed column check. The generation gate
is satisfied by setting SERVER_GENERATION + passing the same generation;
pause tests use the REAL pause file under HOME (no stub) except where a
test says otherwise.
"""

import importlib.util
import json
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

from clm_lib.schema import ensure_schema  # noqa: E402

NOW = datetime.now(timezone.utc).isoformat()


def _load_routes(db_path, log):
    """Load routes_write.py under a unique name, wired to a scratch DB."""
    spec = importlib.util.spec_from_file_location(
        "rw_s15_test", REPO / "bin" / "clm_lib" / "routes_write.py"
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


def _seed_point(conn, pid, subject="old-subject"):
    conn.execute(
        "INSERT INTO distilled_points(id,raw_turn_id,subject,subtopic,point,"
        "point_type,confidence,verify_status,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
        (pid, 1, subject, "", "existing point text", "extractive",
         0.5, "ok", NOW),
    )
    conn.commit()


def _seed_queue(conn, rows):
    for qid, ctype, payload, refs in rows:
        pj = payload if isinstance(payload, str) else json.dumps(payload)
        conn.execute(
            "INSERT INTO review_queue(queue_id,candidate_type,payload_json,"
            "source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?)",
            (qid, ctype, pj, refs, "pending", NOW),
        )
    conn.commit()


def _fresh(path):
    return sqlite3.connect(path)


def _row(db, qid):
    conn = _fresh(db)
    row = conn.execute(
        "SELECT status, decided_at, decided_by FROM review_queue WHERE queue_id=?",
        (qid,),
    ).fetchone()
    conn.close()
    return row


def _wire_apply_all(mod, home):
    mod.HOME = str(home)
    mod._qpause_requested = lambda: False
    mod.SERVER_GENERATION = "live-gen-1"


def test_invalid_payload_terminates(tmp_path):
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_point(conn, 1)
    _seed_queue(conn, [
        ("q-badconf", "redistill_candidate",
         {"point": "x", "confidence": 1.5}, "[1]"),
        ("q-badtags", "metadata_enrich",
         {"target_id": 1, "suggested_tags": "nope"}, "[1]"),
        ("q-badtid", "metadata_enrich", {"target_id": "bad"}, "[1]"),
        ("q-badjson", "redistill_candidate", "not json{", "[1]"),
    ])
    conn.close()
    expected = {
        "q-badconf": "confidence must be a number in [0,1]",
        "q-badtags": "suggested_tags must be a list of strings",
        "q-badtid": "target_id must be a positive integer",
        "q-badjson": "Expecting value: line 1 column 1 (char 0)",
    }
    log: list[str] = []
    mod = _load_routes(db, log)
    for qid, message in expected.items():
        res = mod.handle_review_apply({"queue_id": qid})
        # Full dict mirroring TARGET_NOT_FOUND (SC-1 terminal shape).
        assert res == {
            "ok": False, "result": "error", "error_name": "INVALID_PAYLOAD",
            "error": message, "terminal": True, "status": "rejected",
        }
        # Committed terminal row; status-only UPDATE keeps the claim values.
        status, decided_at, decided_by = _row(db, qid)
        assert status == "rejected"
        assert decided_at is not None and decided_by == "human"
        # Terminal: a second attempt is refused as already decided.
        res2 = mod.handle_review_apply({"queue_id": qid})
        assert res2["error_name"] == "ALREADY_DECIDED"
    conn = _fresh(db)
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 1
    assert conn.execute(
        "SELECT subject, verify_status FROM distilled_points WHERE id=1"
    ).fetchone() == ("old-subject", "ok")
    conn.close()


def test_invalid_payload_verdict_reproducible(tmp_path):
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    payload = {"point": "x", "confidence": True}
    _seed_queue(conn, [("q-repro", "redistill_candidate", payload, "[1]")])
    conn.close()
    conn = _fresh(db)
    payload_before = conn.execute(
        "SELECT payload_json FROM review_queue WHERE queue_id='q-repro'"
    ).fetchone()[0]
    conn.close()
    log: list[str] = []
    mod = _load_routes(db, log)
    res1 = mod.handle_review_apply({"queue_id": "q-repro"})
    assert res1["terminal"] is True and res1["status"] == "rejected"
    # The row + immutable payload ARE the error record: no separate store,
    # payload bytes unchanged by the terminal transition.
    conn = _fresh(db)
    assert conn.execute(
        "SELECT payload_json FROM review_queue WHERE queue_id='q-repro'"
    ).fetchone()[0] == payload_before
    assert conn.execute("SELECT COUNT(*) FROM review_queue").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 0
    # Reset the row to pending: re-running validation on the same payload
    # reproduces the identical verdict.
    conn.execute(
        "UPDATE review_queue SET status='pending', decided_at=NULL,"
        " decided_by=NULL WHERE queue_id='q-repro'")
    conn.commit()
    conn.close()
    res2 = mod.handle_review_apply({"queue_id": "q-repro"})
    assert res2 == res1
    conn = _fresh(db)
    assert conn.execute(
        "SELECT payload_json FROM review_queue WHERE queue_id='q-repro'"
    ).fetchone()[0] == payload_before
    conn.close()


def test_metadata_byte_failure_terminates_rejected(tmp_path):
    # MOVED from S8 (DEC-B15): metadata byte failure -> INVALID_PAYLOAD ->
    # rejected via S15, never quarantined.
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_point(conn, 1)
    _seed_queue(conn, [
        ("q-nul", "metadata_enrich",
         {"target_id": 1, "suggested_subjects": ["bad\x00fact"]}, "[1]"),
        ("q-bel", "metadata_enrich",
         {"target_id": 1, "suggested_tags": ["ding\x07bell"]}, "[1]"),
        ("q-red", "redistill_candidate",
         {"point": "bad\x00fact", "confidence": 0.9}, "[1]"),
    ])
    conn.close()
    log: list[str] = []
    mod = _load_routes(db, log)
    cases = {
        "q-nul": "nul_byte_present:suggested_subjects.0",
        "q-bel": "control_char_present:suggested_tags.0",
    }
    for qid, message in cases.items():
        res = mod.handle_review_apply({"queue_id": qid})
        assert res == {
            "ok": False, "result": "error", "error_name": "INVALID_PAYLOAD",
            "error": message, "terminal": True, "status": "rejected",
        }
        status, decided_at, decided_by = _row(db, qid)
        assert status == "rejected"
        assert decided_at is not None and decided_by == "human"
        res2 = mod.handle_review_apply({"queue_id": qid})
        assert res2["error_name"] == "ALREADY_DECIDED"
    # Discriminator contrast: the restructure did not swallow quarantine.
    res3 = mod.handle_review_apply({"queue_id": "q-red"})
    assert res3["error_name"] == "nul_byte_present"
    assert res3["status"] == "quarantined" and res3["terminal"] is True
    assert log == ["QUARANTINED q-red nul_byte_present"]
    conn = _fresh(db)
    assert conn.execute(
        "SELECT subject FROM distilled_points WHERE id=1"
    ).fetchone() == ("old-subject",)
    conn.close()


def test_schema_outdated_stays_pending(tmp_path):
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_point(conn, 1)
    # REAL missing column: drop it from a full-schema DB.
    conn.execute("ALTER TABLE distilled_points DROP COLUMN suggested_subjects")
    conn.commit()
    _seed_queue(conn, [
        ("q-o1", "metadata_enrich",
         {"target_id": 1, "suggested_subjects": ["s"]}, "[1]"),
        ("q-o2", "metadata_enrich",
         {"target_id": 1, "suggested_subjects": ["s"]}, "[1]"),
    ])
    conn.close()
    log: list[str] = []
    mod = _load_routes(db, log)
    _wire_apply_all(mod, tmp_path)
    res = mod.handle_review_apply({"queue_id": "q-o1"})
    # Existing fields UNCHANGED + the additive signal; still non-terminal.
    assert res == {
        "ok": False, "result": "error", "error_name": "SCHEMA_OUTDATED",
        "error": "required metadata columns are missing",
        "schema_outdated": True,
    }
    assert _row(db, "q-o1") == ("pending", None, None)
    res_all = mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert res_all["schema_outdated"] == 2
    assert res_all["failed"] == 2
    assert res_all["ok"] is False
    assert res_all["applied"] == 0 and res_all["rejected"] == 0
    assert res_all["error_name"] == "APPLY_ALL_FAILED"
    assert sorted(l for l in log if l.startswith("SCHEMA_OUTDATED")) == [
        "SCHEMA_OUTDATED q-o1", "SCHEMA_OUTDATED q-o2"]
    assert _row(db, "q-o1") == ("pending", None, None)
    assert _row(db, "q-o2") == ("pending", None, None)


def test_no_raw_anchor_unchanged(tmp_path):
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_queue(conn, [
        ("q-noneref", "redistill_candidate",
         {"point": "orphan", "confidence": 0.9}, "[999999]"),
        ("q-emptyrefs", "redistill_candidate",
         {"point": "orphan2", "confidence": 0.9}, "[]"),
    ])
    conn.close()
    log: list[str] = []
    mod = _load_routes(db, log)
    for qid in ("q-noneref", "q-emptyrefs"):
        res = mod.handle_review_apply({"queue_id": qid})
        # Exact pre-S15 shape: no terminal/status keys, explicit pending reset.
        assert res == {
            "ok": False, "result": "error", "error_name": "NO_RAW_ANCHOR",
            "error": "no source_ref maps to an existing raw_turns.id",
        }
        assert _row(db, qid) == ("pending", None, None)
        # Retryable: a second attempt reproduces the identical verdict.
        assert mod.handle_review_apply({"queue_id": qid}) == res
    conn = _fresh(db)
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 0
    conn.close()


def test_invalid_payload_counted_rejected_by_apply_all(tmp_path):
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_point(conn, 1)
    _seed_queue(conn, [
        ("q-badtags", "metadata_enrich",
         {"target_id": 1, "suggested_tags": "nope"}, "[1]"),
        ("q-badtid", "metadata_enrich", {"target_id": "bad"}, "[1]"),
        ("q-good", "metadata_enrich",
         {"target_id": 1, "suggested_subjects": ["new-subject"],
          "suggested_confidence": 0.9}, "[1]"),
    ])
    conn.close()
    log: list[str] = []
    mod = _load_routes(db, log)
    _wire_apply_all(mod, tmp_path)
    res = mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert res["rejected"] == 2
    assert res["failed"] == 0
    assert res["ok"] is True
    assert res["applied"] == 1 and res["total"] == 3
    assert res["schema_outdated"] == 0
    assert sorted(l for l in log if l.startswith("REJECTED")) == [
        "REJECTED q-badtags INVALID_PAYLOAD",
        "REJECTED q-badtid INVALID_PAYLOAD"]
    assert any(l.startswith("APPLIED q-good") for l in log)
    conn = _fresh(db)
    statuses = dict(conn.execute(
        "SELECT queue_id, status FROM review_queue").fetchall())
    assert statuses == {"q-badtags": "rejected", "q-badtid": "rejected",
                        "q-good": "applied"}
    assert conn.execute(
        "SELECT verify_status FROM distilled_points WHERE id=1"
    ).fetchone() == ("metadata_reviewed",)
    conn.close()


def test_schema_outdated_carried_on_early_returns(tmp_path):
    # DEC-D11 batch-shape consistency: every batch-shaped early return
    # carries schema_outdated (0 before the loop, current count mid-batch).
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_queue(conn, [
        ("q-1", "metadata_enrich", {"target_id": 1}, "[1]"),
    ])
    conn.close()
    log: list[str] = []
    mod = _load_routes(db, log)
    mod.HOME = str(tmp_path)
    mod.SERVER_GENERATION = "live-gen-1"
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_pause.json").write_text("{}", encoding="utf-8")
    paused = mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert paused["skipped"] == "paused"
    assert paused["schema_outdated"] == 0 and paused["applied"] == 0
    (ledger / "qnight_pause.json").unlink()
    missing = mod.handle_qjobs_apply_all({"candidate_type": "metadata_enrich"})
    assert missing["error_name"] == "GENERATION_MISSING"
    assert missing["schema_outdated"] == 0
    stale = mod.handle_qjobs_apply_all(
        {"generation": "stale-gen", "candidate_type": "metadata_enrich"})
    assert stale["error_name"] == "GENERATION_MISMATCH"
    assert stale["schema_outdated"] == 0

    # Mid-batch pause: one schema-outdated item lands, then the pause file
    # appears; the mid-batch return carries the live counter.
    db2 = tmp_path / "mid.db"
    conn = _init_db(db2)
    _seed_queue(conn, [
        ("m-1", "metadata_enrich", {"target_id": 1}, "[1]"),
        ("m-2", "metadata_enrich", {"target_id": 1}, "[1]"),
    ])
    conn.close()
    log2: list[str] = []
    mod2 = _load_routes(db2, log2)
    mod2.HOME = str(tmp_path)
    mod2.SERVER_GENERATION = "live-gen-1"
    calls: list[str] = []

    def _apply_pause(body):
        calls.append(body["queue_id"])
        (ledger / "qnight_pause.json").write_text("{}", encoding="utf-8")
        return {"ok": False, "error_name": "SCHEMA_OUTDATED",
                "schema_outdated": True}

    mod2.handle_review_apply = _apply_pause
    mid = mod2.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert calls == ["m-1"]
    assert mid["skipped"] == "paused"
    assert mid["schema_outdated"] == 1 and mid["failed"] == 1
    assert mid["applied"] == 0
    assert log2.count("SCHEMA_OUTDATED m-1") == 1
    (ledger / "qnight_pause.json").unlink()

    # Mid-batch generation flip: the gen-mid return carries the live counter.
    db3 = tmp_path / "gen.db"
    conn = _init_db(db3)
    _seed_queue(conn, [
        ("g-1", "metadata_enrich", {"target_id": 1}, "[1]"),
        ("g-2", "metadata_enrich", {"target_id": 1}, "[1]"),
    ])
    conn.close()
    log3: list[str] = []
    mod3 = _load_routes(db3, log3)
    mod3.HOME = str(tmp_path)
    mod3._qpause_requested = lambda: False
    mod3.SERVER_GENERATION = "live-gen-1"
    calls3: list[str] = []

    def _apply_flip(body):
        calls3.append(body["queue_id"])
        mod3.SERVER_GENERATION = "flipped-gen"
        return {"ok": False, "error_name": "SCHEMA_OUTDATED",
                "schema_outdated": True}

    mod3.handle_review_apply = _apply_flip
    gen_mid = mod3.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert calls3 == ["g-1"]
    assert gen_mid["error_name"] == "GENERATION_MISMATCH"
    assert gen_mid["schema_outdated"] == 1 and gen_mid["failed"] == 1


def test_benchmark_terminal_replay(tmp_path):
    started = time.monotonic()
    db = tmp_path / "apply.db"
    conn = _init_db(db)
    _seed_point(conn, 1)
    invalid = [
        ("q-c1", "redistill_candidate", {"point": "x", "confidence": 2}, "[1]"),
        ("q-c2", "redistill_candidate",
         {"point": "x", "confidence": "bad"}, "[1]"),
        ("q-t1", "metadata_enrich",
         {"target_id": 1, "suggested_tags": "x"}, "[1]"),
        ("q-t2", "metadata_enrich", {"target_id": 0}, "[1]"),
        ("q-j1", "redistill_candidate", "{", "[1]"),
        ("q-c3", "metadata_enrich",
         {"target_id": 1, "suggested_confidence": True}, "[1]"),
    ]
    valid = [
        ("q-good-meta", "metadata_enrich",
         {"target_id": 1, "suggested_subjects": ["s"],
          "suggested_confidence": 0.9}, "[1]"),
        ("q-good-red", "redistill_candidate",
         {"point": "clean fact", "confidence": 0.9}, "[1]"),
    ]
    _seed_queue(conn, invalid + valid)
    conn.close()
    log: list[str] = []
    mod = _load_routes(db, log)
    _wire_apply_all(mod, tmp_path)
    for qid, _ctype, _payload, _refs in invalid:
        first = mod.handle_review_apply({"queue_id": qid})
        assert first["terminal"] is True and first["status"] == "rejected"
        second = mod.handle_review_apply({"queue_id": qid})
        assert second["error_name"] == "ALREADY_DECIDED"
    for qid, _ctype, _payload, _refs in valid:
        first = mod.handle_review_apply({"queue_id": qid})
        assert first["ok"] is True
        second = mod.handle_review_apply({"queue_id": qid})
        assert second["ok"] is True and second["replayed"] is True
        assert second["applied_point_id"] == first["applied_point_id"]
    conn = _fresh(db)
    # Seeded point + the one redistill insert; replays added nothing.
    assert conn.execute("SELECT COUNT(*) FROM distilled_points").fetchone()[0] == 2
    conn.close()
    # Second pass idleness: nothing pending remains for this type.
    res_all = mod.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert res_all["total"] == 0 and res_all["ok"] is True
    assert res_all["schema_outdated"] == 0

    # Schema-outdated fixture: retryable, never idle-then-gone.
    db2 = tmp_path / "outdated.db"
    conn = _init_db(db2)
    _seed_point(conn, 1)
    conn.execute("ALTER TABLE distilled_points DROP COLUMN suggested_subjects")
    conn.commit()
    _seed_queue(conn, [
        ("o-1", "metadata_enrich",
         {"target_id": 1, "suggested_subjects": ["s"]}, "[1]"),
        ("o-2", "metadata_enrich",
         {"target_id": 1, "suggested_subjects": ["s"]}, "[1]"),
    ])
    conn.close()
    log2: list[str] = []
    mod2 = _load_routes(db2, log2)
    _wire_apply_all(mod2, tmp_path)
    for qid in ("o-1", "o-2"):
        for _ in range(2):
            res = mod2.handle_review_apply({"queue_id": qid})
            assert res["error_name"] == "SCHEMA_OUTDATED"
            assert res["schema_outdated"] is True
            assert _row(db2, qid) == ("pending", None, None)
    res_all2 = mod2.handle_qjobs_apply_all(
        {"generation": "live-gen-1", "candidate_type": "metadata_enrich"})
    assert res_all2["schema_outdated"] == 2 and res_all2["failed"] == 2
    assert _row(db2, "o-1") == ("pending", None, None)
    assert time.monotonic() - started < 60
