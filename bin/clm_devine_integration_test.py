#!/usr/bin/env python3
from __future__ import annotations

import sqlite3
import tempfile
from pathlib import Path

import clm_qwen_verify_runner as verify
import clm_librarian_api as api
import clm_librarian_vector as vector
import clm_qsleep_qwen_audit as qsleep_audit
import clm_devine_release_gates as release_gates
import json
import clm_devine_rollback_harness

PASS = 0
FAIL = 0


def check(name: str, condition: bool, extra: str = "") -> None:
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name} {extra}")


def recall_at_k(hits: list[dict], expected_ids: set[int], k: int = 5) -> float:
    if not expected_ids:
        return 1.0
    found = {int(hit["id"]) for hit in hits[:k]}
    return len(found & expected_ids) / len(expected_ids)


def verify_args(db: Path):
    return type(
        "Args",
        (),
        {
            "db": str(db),
            "run_id": "b18_verify_flow",
            "limit": 10,
            "scorer": "confidence_mock",
            "llama_cli": str(Path("llama-cli.exe")),
            "qwen_model": str(Path("Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf")),
            "llama_timeout_sec": 30,
            "ngl": 0,
            "max_tokens": 160,
            "ctx_size": 2048,
            "prompt_format": "auto",
            "verify_latency_budget_ms": 2000.0,
            "calibration_min_sample": 300,
            "allow_local_llm": False,
            "apply": True,
            "allow_mock_apply": True,
        },
    )()


def make_verify_vector_db(path: Path) -> None:
    con = sqlite3.connect(path)
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            subtopic TEXT,
            point TEXT,
            evidence_snippet TEXT,
            confidence REAL,
            verify_status TEXT,
            deleted_at TEXT,
            qwen_verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            verify_source TEXT,
            qwen_score REAL,
            qwen_scored_at TEXT,
            migration_batch_id TEXT,
            mood TEXT DEFAULT 'neutral',
            priority INTEGER DEFAULT 1
        );
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, project TEXT, subject TEXT, subtopic TEXT, chunk_text TEXT,
            tags_json TEXT, source_path TEXT, source_line_start INTEGER, created_at TEXT);
        CREATE TABLE qwen_semantic_scores(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            distilled_point_id INTEGER NOT NULL,
            score REAL,
            verdict TEXT,
            evidence_summary TEXT,
            scored_at TEXT,
            model_version TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE status_transition_log(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_table TEXT,
            entity_id INTEGER,
            status_column TEXT,
            from_status TEXT,
            to_status TEXT,
            source TEXT,
            reason TEXT,
            created_at TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE harness_evidence(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT,
            phase TEXT,
            check_name TEXT,
            status TEXT,
            severity TEXT,
            evidence_json TEXT,
            created_at TEXT,
            source TEXT,
            migration_batch_id TEXT
        );
        INSERT INTO raw_turns(id, user_prompt, assistant_response) VALUES (1,'q','a'),(2,'q','a'),(3,'q','a');
        INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence,
            verify_status, qwen_verify_status, vector_eligible, verify_source, qwen_score, migration_batch_id)
        VALUES
          (1,1,'verify','strong','semantic verified point','e',0.82,'metadata_reviewed',NULL,0,'legacy_heuristic',NULL,'predevine_v0'),
          (2,2,'verify','review','needs review point','e',0.52,'metadata_reviewed',NULL,0,'legacy_heuristic',NULL,'predevine_v0'),
          (3,3,'verify','reject','rejected point','e',0.20,'metadata_reviewed',NULL,0,'legacy_heuristic',NULL,'predevine_v0');
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, project, subject, subtopic, chunk_text, tags_json, source_path, source_line_start, created_at)
        VALUES
          (1,1,1,'codex','toolq','verify','strong','semantic verified vector target','[]','b18.md',1,'2026-01-01T00:00:00+00:00'),
          (2,2,2,'codex','toolq','verify','review','needs review must not vectorize','[]','b18.md',2,'2026-01-01T00:00:00+00:00'),
          (3,3,3,'codex','toolq','verify','reject','rejected must not vectorize','[]','b18.md',3,'2026-01-01T00:00:00+00:00');
        """
    )
    vector.init_db(con)
    con.close()


def make_qsleep_repair_db(path: Path) -> None:
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    con.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT);
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER,
            subject TEXT,
            subtopic TEXT,
            point TEXT,
            evidence_snippet TEXT,
            confidence REAL,
            verify_status TEXT,
            deleted_at TEXT,
            qwen_verify_status TEXT,
            vector_eligible INTEGER DEFAULT 0,
            verify_source TEXT,
            qwen_score REAL,
            qwen_scored_at TEXT,
            migration_batch_id TEXT,
            mood TEXT DEFAULT 'neutral',
            priority INTEGER DEFAULT 1
        );
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
            writer TEXT, project TEXT, subject TEXT, subtopic TEXT, chunk_text TEXT,
            tags_json TEXT, tags TEXT DEFAULT '', source_path TEXT, source_line_start INTEGER, created_at TEXT,
            deleted_at TEXT);
        CREATE TABLE qwen_semantic_scores(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            distilled_point_id INTEGER NOT NULL,
            score REAL,
            verdict TEXT,
            evidence_summary TEXT,
            scored_at TEXT,
            model_version TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE status_transition_log(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_table TEXT,
            entity_id INTEGER,
            status_column TEXT,
            from_status TEXT,
            to_status TEXT,
            source TEXT,
            reason TEXT,
            created_at TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE harness_evidence(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT,
            phase TEXT,
            check_name TEXT,
            status TEXT,
            severity TEXT,
            evidence_json TEXT,
            created_at TEXT,
            source TEXT,
            migration_batch_id TEXT
        );
        CREATE TABLE toolq_settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO raw_turns(id, user_prompt, assistant_response) VALUES (90,'repair q','repair a');
        INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence,
            verify_status, qwen_verify_status, vector_eligible, verify_source, qwen_score, migration_batch_id)
        VALUES(90,90,'qsleep','repair','corrupt old point','old evidence',0.88,'metadata_reviewed','quarantine',0,'agent_quarantine',0.20,'predevine_v0');
        INSERT INTO rag_chunks(id, point_id, raw_turn_id, writer, project, subject, subtopic, chunk_text, tags_json, tags, source_path, source_line_start, created_at, deleted_at)
        VALUES(90,90,90,'codex','toolq','qsleep','repair','corrupt old chunk','[]','','b24.md',1,'2026-01-01T00:00:00+00:00',NULL);
        CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text, subject, subtopic, tags);
        INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) VALUES(90, 'corrupt old chunk', 'qsleep', 'repair', '');
        """
    )
    vector.init_db(con)
    con.close()


def make_search_conn() -> sqlite3.Connection:
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.executescript(
        """
        CREATE TABLE rag_chunks(
            id INTEGER PRIMARY KEY,
            raw_turn_id INTEGER NOT NULL,
            writer TEXT NOT NULL,
            project TEXT,
            subject TEXT NOT NULL,
            subtopic TEXT,
            chunk_text TEXT NOT NULL,
            source_path TEXT NOT NULL,
            source_line_start INTEGER NOT NULL,
            deleted_at TEXT
        );
        CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(chunk_text, subject, subtopic, tags, content='rag_chunks', content_rowid='id');
        CREATE TABLE vector_chunks(
            id INTEGER PRIMARY KEY,
            chunk_id INTEGER NOT NULL,
            model TEXT NOT NULL,
            vector_blob BLOB NOT NULL,
            mood TEXT,
            priority INTEGER,
            deleted_at TEXT
        );
        CREATE TABLE vector_chunks_v2(
            id INTEGER PRIMARY KEY,
            chunk_id INTEGER NOT NULL,
            model TEXT NOT NULL,
            vector_blob BLOB NOT NULL,
            mood TEXT,
            priority INTEGER
        );
        CREATE TABLE toolq_settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """
    )
    return con


def insert_search_row(con: sqlite3.Connection, chunk_id: int, text: str, *, vector_text: str | None = None, legacy: bool = False, qwen_v2: bool = False) -> None:
    con.execute(
        """
        INSERT INTO rag_chunks(id, raw_turn_id, writer, project, subject, subtopic, chunk_text, source_path, source_line_start, deleted_at)
        VALUES(?, ?, 'codex', 'toolq', 'integration', 'retrieval', ?, 'b19.md', 1, NULL)
        """,
        (chunk_id, 7000 + chunk_id, text),
    )
    con.execute(
        "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) VALUES (?, ?, 'integration', 'retrieval', '')",
        (chunk_id, text),
    )
    blob = vector.vec_to_blob(vector.embed(vector_text or text))
    if legacy:
        con.execute(
            "INSERT INTO vector_chunks(chunk_id, model, vector_blob, mood, priority, deleted_at) VALUES(?, ?, ?, 'neutral', 1, NULL)",
            (chunk_id, vector.MODEL, blob),
        )
    if qwen_v2:
        con.execute(
            "INSERT INTO vector_chunks_v2(chunk_id, model, vector_blob, mood, priority) VALUES(?, ?, ?, 'neutral', 9)",
            (chunk_id, vector.MODEL_V2, blob),
        )


def test_verify_to_vector_eligible_flow() -> None:
    print("[B18] verify to vector eligible flow")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "flow.sqlite"
        make_verify_vector_db(db)
        result = verify.run(verify_args(db))
        con = sqlite3.connect(db)
        con.row_factory = sqlite3.Row
        stats = vector.index_vectors(con, limit=10, reindex=False)
        v2_ids = [row["chunk_id"] for row in con.execute("SELECT chunk_id FROM vector_chunks_v2 ORDER BY chunk_id")]
        eligibility = dict(con.execute("SELECT id, vector_eligible FROM distilled_points ORDER BY id").fetchall())
        statuses = dict(con.execute("SELECT qwen_verify_status, COUNT(*) FROM distilled_points GROUP BY qwen_verify_status").fetchall())
        con.close()
    check("B18 verify apply ok", result["mode"] == "apply", str(result))
    check("B18 one semantic verified", statuses.get("semantic_verified") == 1, str(statuses))
    check("B18 only semantic vector eligible", eligibility == {1: 1, 2: 0, 3: 0}, str(eligibility))
    check("B18 only semantic enters vector queue", v2_ids == [1], str(v2_ids))
    check("B18 vector build target v2", stats["target"] == vector.QWEN_VECTOR_TABLE, str(stats))


def test_sparse_recall_at_5_no_regression() -> None:
    print("[B19] sparse recall at 5")
    con = make_search_conn()
    insert_search_row(con, 1, "sparse anchor alpha exact memory")
    hits = api.fts_query(con, "sparse anchor alpha", top_k=5)
    con.close()
    check("B19 recall@5 baseline", recall_at_k(hits, {1}, 5) >= 1.0, str(hits))


def test_hybrid_recall_at_5_improvement() -> None:
    print("[B20] hybrid recall at 5 improvement")
    con = make_search_conn()
    insert_search_row(con, 2, "lexical decoy memory only", vector_text="hybrid semantic target", qwen_v2=True)
    sparse_hits = api.fts_query(con, "hybrid semantic target", top_k=5)
    vector_hits = api.vector_query(con, "hybrid semantic target", top_k=5)
    hybrid_hits = api.merge_hits(sparse_hits, vector_hits, top_k=5)
    sparse_recall = recall_at_k(sparse_hits, {2}, 5)
    vector_recall = recall_at_k(vector_hits, {2}, 5)
    hybrid_recall = recall_at_k(hybrid_hits, {2}, 5)
    con.close()
    check("B20 vector alone finds expected hit", vector_recall == 1.0, str(vector_hits))
    check("B20 vector supplies missing expected hit", hybrid_recall >= sparse_recall + 0.05, f"sparse={sparse_recall} hybrid={hybrid_recall}")


def test_rollback_to_legacy_index() -> None:
    print("[B21] rollback to legacy index")
    con = make_search_conn()
    insert_search_row(con, 3, "rollback legacy target", legacy=True, qwen_v2=True)
    insert_search_row(con, 4, "rollback qwen only target", legacy=False, qwen_v2=True)
    con.execute("INSERT INTO toolq_settings(key, value) VALUES('vector_index_version', 'legacy')")
    hits = api.vector_query(con, "rollback legacy target", top_k=5)
    qwen_only_hits = api.vector_query(con, "rollback qwen only target", top_k=5)
    con.close()
    check("B21 legacy hit served", [hit["id"] for hit in hits] == [3], str(hits))
    check("B21 legacy namespace", hits and hits[0]["vector_namespace"] == "legacy", str(hits))
    check("B21 qwen-only id excluded in legacy mode", 4 not in {int(hit["id"]) for hit in qwen_only_hits}, str(qwen_only_hits))
    check("B21 all returned namespaces are legacy", all(hit["vector_namespace"] == "legacy" for hit in qwen_only_hits), str(qwen_only_hits))


def test_p95_query_latency_budget() -> None:
    print("[B22] query p95 latency budget")
    passing = api.query_latency_budget_report([100.0] * 20, baseline_p95_ms=100.0)
    boundary = api.query_latency_budget_report([120.0] * 20, baseline_p95_ms=100.0)
    blocking = api.query_latency_budget_report([130.0] * 20, baseline_p95_ms=100.0)
    empty = api.query_latency_budget_report([], baseline_p95_ms=100.0)
    check("B22 <= baseline*1.2 passes", passing["status"] == "PASS", str(passing))
    check("B22 exact budget passes", boundary["status"] == "PASS", str(boundary))
    check("B22 > baseline*1.2 blocks", blocking["status"] == "BLOCK", str(blocking))
    check("B22 empty blocks", empty["status"] == "BLOCK", str(empty))


def test_consensus_voting_semantic_verified() -> None:
    print("[B23] consensus voting semantic verified")
    votes = [
        {"verdict": "semantic_verified", "score": 0.91, "claims": [{"claim_id": "grounding", "grounded": True}, {"claim_id": "useful", "grounded": True}]},
        {"verdict": "semantic_verified", "score": 0.78, "claims": [{"claim_id": "grounding", "grounded": True}, {"claim_id": "useful", "grounded": True}]},
        {"verdict": "needs_review", "score": 0.52, "claims": [{"claim_id": "grounding", "grounded": False}, {"claim_id": "useful", "grounded": True}]},
    ]
    decision = verify.consensus_verify_decision(votes)
    split_decision = verify.consensus_verify_decision([votes[0], {**votes[1], "verdict": "needs_review"}, votes[2]])
    two_votes_only = verify.consensus_verify_decision([votes[0], votes[1]])
    bad_claim_decision = verify.consensus_verify_decision([
        votes[0],
        {"verdict": "semantic_verified", "score": 0.79, "claims": [{"claim_id": "grounding", "grounded": True}, {"claim_id": "useful", "grounded": False}]},
        {"verdict": "needs_review", "score": 0.52, "claims": [{"claim_id": "grounding", "grounded": False}, {"claim_id": "useful", "grounded": False}]},
    ])

    check("B23 2/3 semantic verified", decision["verdict"] == "semantic_verified", str(decision))
    check("B23 semantic eligible", decision["vector_eligible"] == 1, str(decision))
    check("B23 1/3 semantic blocked", split_decision["verdict"] == "needs_review", str(split_decision))
    check("B23 2/2 semantic blocked", two_votes_only["verdict"] == "needs_review", str(two_votes_only))
    check("B23 claim faithfulness blocks", bad_claim_decision["verdict"] == "needs_review", str(bad_claim_decision))


def test_qsleep_cross_phase_repair_loop() -> None:
    print("[B24] qsleep cross-phase repair loop")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "qsleep_repair.sqlite"
        make_qsleep_repair_db(db)
        con = sqlite3.connect(db)
        con.row_factory = sqlite3.Row
        repair = qsleep_audit.apply_qsleep_repair_candidate(
            con,
            point_id=90,
            repaired_point="repaired semantic memory",
            repaired_chunk_text="repaired semantic memory vector target",
            run_id="b24_qsleep_repair",
        )
        con.close()
        verify_result = verify.run(verify_args(db))
        con = sqlite3.connect(db)
        con.row_factory = sqlite3.Row
        con.execute("DELETE FROM rag_chunks_fts")
        con.execute(
            "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags) VALUES(90, 'repaired semantic memory vector target', 'qsleep', 'repair', '')"
        )
        vector_stats = vector.index_vectors(con, limit=10, reindex=False)
        hits = api.vector_query(con, "repaired semantic memory vector target", top_k=5)
        point = con.execute("SELECT qwen_verify_status, vector_eligible, verify_source FROM distilled_points WHERE id=90").fetchone()
        transition_sources = [row["source"] for row in con.execute("SELECT source FROM status_transition_log ORDER BY id").fetchall()]
        con.close()

    check("B24 repair requeues point", repair["verify_source"] == "qsleep_repair", str(repair))
    check("B24 verify consumes qsleep repair", verify_result["candidates"] == 1, str(verify_result))
    check("B24 reverify semantic", point["qwen_verify_status"] == "semantic_verified", str(dict(point)))
    check("B24 vector eligible after reverify", point["vector_eligible"] == 1, str(dict(point)))
    check("B24 vector reindexed v2", vector_stats["indexed"] == 1 and vector_stats["target"] == vector.QWEN_VECTOR_TABLE, str(vector_stats))
    check("B24 affected query hits repaired chunk", hits and hits[0]["id"] == 90 and hits[0]["vector_namespace"] == "qwen_v2", str(hits))
    check("B24 transition log spans repair and verify", {"qsleep_repair", "qwen_verify_runner"}.issubset(set(transition_sources)), str(transition_sources))


def make_release_gate_conn(backup_db: Path | None = None, manifest: dict | None = None) -> sqlite3.Connection:
    """Create harness_evidence table, with rollback evidence from real harness or fallback."""
    con = sqlite3.connect(":memory:")
    con.execute(
        """
        CREATE TABLE harness_evidence(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            phase TEXT NOT NULL,
            check_name TEXT NOT NULL,
            status TEXT NOT NULL,
            severity TEXT,
            evidence_json TEXT,
            created_at TEXT,
            source TEXT,
            migration_batch_id TEXT
        )
        """
    )
    # Non-rollback evidence (still static, out of rollback scope)
    for check_name in (
        "foundation_schema_apply",
        "schema_inventory_baseline",
        "rollback_tier4_test",
        "harness_outlier_review",
        "signal_threshold_review",
    ):
        con.execute(
            """
            INSERT INTO harness_evidence(run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id)
            VALUES('c_release', 'RELEASE', ?, 'PASS', 'INFO', '{}', '2026-01-01T00:00:00+00:00', 'test', 'c_release')
            """
            ,
            (check_name,),
        )
    # Rollback evidence: from harness that backup provided
    if backup_db is not None and manifest is not None:
        harness_results = clm_devine_rollback_harness.run_all(
            backup_db=backup_db,
            manifest=manifest,
            verify_batch_run_id="c_release_verify",
        )
        check_map = {
            "rollback_schema_test": "rollback_schema",
            "rollback_verify_batch_test": "rollback_verify_batch",
            "rollback_vector_reindex_test": "rollback_vector_reindex",
            "rollback_purge_test": "rollback_purge",
        }
        for check_name, key in check_map.items():
            tier = harness_results.get(key, {})
            status = "PASS" if tier.get("ok") else "BLOCK"
            con.execute(
                """
                INSERT INTO harness_evidence(run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id)
                VALUES('c_release', 'RELEASE', ?, ?, 'INFO', ?, '2026-01-01T00:00:00+00:00', 'clm_devine_rollback_harness', 'c_release')
                """
                ,
                (check_name, status, json.dumps(tier, sort_keys=True)),
            )
    else:
        # Fallback: fake rollback evidence (no backup available)
        for check_name in (
            "rollback_schema_test",
            "rollback_verify_batch_test",
            "rollback_vector_reindex_test",
            "rollback_purge_test",
        ):
            con.execute(
                """
                INSERT INTO harness_evidence(run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id)
                VALUES('c_release', 'RELEASE', ?, 'PASS', 'INFO', '{}', '2026-01-01T00:00:00+00:00', 'test', 'c_release')
                """
                ,
                (check_name,),
            )
    con.commit()
    return con


def passing_release_metrics() -> dict:
    return {
        "dry_run_clean_cycles": 3,
        "false_blocks": 0,
        "evidence_chains_complete": True,
        "regression_pass_rate": 0.96,
        "rank1_regressions": 0,
        "semantic_verified_rate": 0.41,
        "embedding_error_rate": 0.01,
        "cost_within_envelope": True,
        "cost_envelope_cycles": 3,
        "qsleep_candidate_audit_pass": True,
        "qsleep_repair_success_rate": 0.81,
        "recall_at_5": 0.70,
        "ndcg_at_5": 0.62,
    }


def test_release_gate_evaluator() -> None:
    print("[C1-C10] release gate evaluator")
    # Compute backup copy path for rollback evidence
    test_dir = Path(__file__).resolve().parent
    backup_db = test_dir.parent / "backups" / "devine_cp01_20260701" / "librarian_cp01.db"
    manifest_path = test_dir.parent / "backups" / "devine_cp01_20260701" / "manifest_cp01.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    con = make_release_gate_conn(
        backup_db=backup_db if backup_db.exists() else None,
        manifest=manifest if manifest_path.exists() else None,
    )
    gates = release_gates.evaluate_release_gates(con, passing_release_metrics())
    summary = release_gates.summarize_release(gates)
    approved = release_gates.evaluate_release_gates(con, passing_release_metrics(), {"C1": True, "C8": True, "C10": True})
    approved_summary = release_gates.summarize_release(approved)
    blocked_metrics = passing_release_metrics()
    blocked_metrics["semantic_verified_rate"] = 0.39
    blocked = release_gates.evaluate_release_gates(con, blocked_metrics, {"C1": True, "C8": True, "C10": True})
    blocked_summary = release_gates.summarize_release(blocked)
    con.close()

    check("C release evaluator covers 10 gates", len(gates) == 10, str(gates))
    check("C release manual gates wait for release approval", summary["manual_ready_gates"] == ["C1", "C8", "C10"], str(summary))
    check("C release no live ready before manual release gates", summary["live_ready"] is False, str(summary))
    check("C release all gates pass after approvals", approved_summary["counts"].get("PASS") == 10 and approved_summary["live_ready"] is True, str(approved_summary))
    check("C release blocks low verify rate", blocked_summary["blocked_gates"] == ["C4"], str(blocked_summary))


def main() -> int:
    test_verify_to_vector_eligible_flow()
    test_sparse_recall_at_5_no_regression()
    test_hybrid_recall_at_5_improvement()
    test_rollback_to_legacy_index()
    test_p95_query_latency_budget()
    test_consensus_voting_semantic_verified()
    test_qsleep_cross_phase_repair_loop()
    test_release_gate_evaluator()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
