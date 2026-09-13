# pyright: reportArgumentType=false
# pyright: reportAttributeAccessIssue=false

#!/usr/bin/env python3
from __future__ import annotations

import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

import clm_qwen_verify_runner as V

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


def make_db(path: Path) -> None:
    con = sqlite3.connect(path)
    con.executescript(
        """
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
            migration_batch_id TEXT
        );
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
        INSERT INTO distilled_points(id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence, verify_status, qwen_verify_status, vector_eligible, verify_source, qwen_score, migration_batch_id)
        VALUES
          (1, 10, 's', 'a', 'strong point', 'e', 0.82, 'ok', NULL, 0, 'legacy_heuristic', NULL, 'predevine_v0'),
          (2, 11, 's', 'b', 'middle point', 'e', 0.52, 'ok', NULL, 0, 'legacy_heuristic', NULL, 'predevine_v0'),
          (3, 12, 's', 'c', 'weak point', 'e', 0.20, 'suspect', NULL, 0, 'legacy_heuristic', NULL, 'predevine_v0'),
          (4, 13, 's', 'd', 'already eligible', 'e', 0.90, 'ok', NULL, 1, 'qwen_auto', 0.90, 'predevine_v0');
        """
    )
    con.close()


def args(db: Path, *, apply: bool = False, allow: bool = False, yes: bool = False):
    return type(
        "Args",
        (),
        {
            "db": str(db),
            "run_id": "verify_test",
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
            "qwen_server_url": "http://127.0.0.1:8088",
            "qwen_server_model": "qwen-local",
            "qwen_server_timeout_sec": 30,
            "allow_local_llm": False,
            "apply": apply,
            "allow_mock_apply": allow,
            "yes": yes,
        },
    )()


def test_thresholds() -> None:
    print("[T1] verdict thresholds")
    check("semantic", V.verdict_for_score(0.70, "clean") == "semantic_verified")
    check("review 0.45", V.verdict_for_score(0.45, "clean") == "needs_review")
    check("review 0.42", V.verdict_for_score(0.42, "clean") == "needs_review")
    check("quarantine 0.30", V.verdict_for_score(0.30, "clean") == "quarantine")
    check("quarantine 0.39", V.verdict_for_score(0.39, "clean") == "quarantine")
    check("mojibake quarantine", V.verdict_for_score(0.90, "ch\xc3\xa3\xe2\x82\xacnh") == "quarantine")


def test_verify_tier_labels() -> None:
    print("[A32] verify tier labels")
    labels = [
        V.verdict_for_score(0.70, "clean"),
        V.verdict_for_score(0.45, "clean"),
        V.verdict_for_score(0.30, "clean"),
        V.verdict_for_score(0.99, "chÃƒÆ’Ã‚Â­nh"),
    ]
    check("A32 semantic label", labels[0] == "semantic_verified")
    check("A32 review label", labels[1] == "needs_review")
    check("A32 quarantine label", labels[2] == "quarantine")
    check("A32 mojibake quarantine label", labels[3] == "quarantine")
    check("A32 no rejected label", labels[2] != "rejected")
    check("A32 no legacy ok label", "ok" not in labels)


def test_verify_threshold_calibration() -> None:
    print("[A31] verify threshold calibration")
    pass_scores = [0.60] * 150 + [0.80] * 150
    capped_scores = [0.90] * 300
    fail_scores = [0.39] * 300
    small_scores = [0.60] * 3
    empty_scores = []

    pass_report = V.threshold_calibration_report(pass_scores)
    capped_report = V.threshold_calibration_report(capped_scores)
    fail_report = V.threshold_calibration_report(fail_scores)
    small_report = V.threshold_calibration_report(small_scores)
    empty_report = V.threshold_calibration_report(empty_scores)

    check("A31 p50 pass", pass_report["status"] == "PASS", str(pass_report))
    check("A31 threshold min p50", pass_report["threshold"] == 0.65 or abs(pass_report["threshold"] - 0.65) < 1e-9, str(pass_report))
    check("A31 cap at 0.65", capped_report["threshold"] == 0.65, str(capped_report))
    check("A31 p50 below 0.40 fails", fail_report["status"] == "FAIL", str(fail_report))
    check("A31 under 300 warns", small_report["status"] == "WARN", str(small_report))
    check("A31 empty sample warns", empty_report["status"] == "WARN", str(empty_report))
    check("A31 empty threshold none", empty_report["threshold"] is None, str(empty_report))


def test_verify_latency_budget() -> None:
    print("[A34] verify latency budget")
    pass_report = V.latency_budget_report([1999.0] * 20, budget_ms=2000.0)
    fail_report = V.latency_budget_report([2500.0] * 20, budget_ms=2000.0)
    empty_report = V.latency_budget_report([], budget_ms=2000.0)
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)  # type: ignore[reportArgumentType]
        result = V.run(args(db))

    check("A34 p95 <= budget pass", pass_report["status"] == "PASS", str(pass_report))
    check("A34 p95 > budget blocks", fail_report["status"] == "BLOCK", str(fail_report))
    check("A34 empty latency blocks", empty_report["status"] == "BLOCK", str(empty_report))
    check("A34 run returns latency metric", "latency" in result["metrics"], str(result.get("metrics")))
    check("A34 run latency has p95", result["metrics"]["latency"]["p95_ms"] is not None, str(result["metrics"]))
    check("A34 run latency pass", result["metrics"]["latency"]["status"] == "PASS", str(result["metrics"]))


def test_consensus_voting_semantic_verified() -> None:
    print("[B23] consensus voting semantic verified")
    votes = [
        {"verdict": "semantic_verified", "score": 0.84, "claims": [{"claim_id": "c1", "grounded": True}, {"claim_id": "c2", "grounded": True}]},
        {"verdict": "semantic_verified", "score": 0.80, "claims": [{"claim_id": "c1", "grounded": True}, {"claim_id": "c2", "grounded": True}]},
        {"verdict": "needs_review", "score": 0.55, "claims": [{"claim_id": "c1", "grounded": False}, {"claim_id": "c2", "grounded": True}]},
    ]
    semantic = V.consensus_verify_decision(votes)
    one_semantic = V.consensus_verify_decision([votes[0], {**votes[1], "verdict": "needs_review"}, votes[2]])
    two_votes_only = V.consensus_verify_decision([votes[0], votes[1]])
    ungrounded_claim = V.consensus_verify_decision([
        votes[0],
        {"verdict": "semantic_verified", "score": 0.81, "claims": [{"claim_id": "c1", "grounded": True}, {"claim_id": "c2", "grounded": False}]},
        {"verdict": "needs_review", "score": 0.55, "claims": [{"claim_id": "c1", "grounded": False}, {"claim_id": "c2", "grounded": False}]},
    ])

    check("B23 2 of 3 semantic promotes", semantic["verdict"] == "semantic_verified", str(semantic))
    check("B23 semantic eligible", semantic["vector_eligible"] == 1, str(semantic))
    check("B23 one semantic does not promote", one_semantic["verdict"] == "needs_review", str(one_semantic))
    check("B23 two votes only does not promote", two_votes_only["verdict"] == "needs_review", str(two_votes_only))
    check("B23 claim-level faithfulness gates", ungrounded_claim["verdict"] == "needs_review", str(ungrounded_claim))
    check("B23 claim summary present", len(semantic["claim_consensus"]["claims"]) == 2, str(semantic))


def test_dry_run_selects_only_legacy_candidates() -> None:
    print("[T2] dry-run candidates")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)  # type: ignore[reportArgumentType]
        result = V.run(args(db))
        check("candidate count", result["candidates"] == 3, str(result))
        check("counts", result["decision_counts"] == {"semantic_verified": 1, "needs_review": 1, "quarantine": 1}, str(result["decision_counts"]))


def test_verify_idempotent() -> None:
    print("[A33] verify apply idempotent")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)  # type: ignore[reportArgumentType]
        first = V.run(args(db, apply=True, allow=True, yes=True))  # type: ignore[reportArgumentType]
        second = V.run(args(db, apply=True, allow=True, yes=True))
        with closing(sqlite3.connect(db)) as con:
            score_rows = con.execute("SELECT COUNT(*) FROM qwen_semantic_scores").fetchone()[0]
            transitions = con.execute("SELECT COUNT(*) FROM status_transition_log WHERE source='qwen_verify_runner'").fetchone()[0]
        check("A33 first apply sees 3", first["candidates"] == 3, str(first))
        # ve=0 rows remain selectable after first apply (re-verify contract).
        check("A33 second apply still sees ve=0 rows", second["candidates"] == 2, str(second))
        check("A33 same-run replay adds no scores", score_rows == 3, str(score_rows))
        check("A33 same-run replay adds no transitions", transitions == 3, str(transitions))

def test_apply_writes_scores_and_transitions_on_test_db() -> None:
    print("[T3] apply writes qwen state")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)  # type: ignore[reportArgumentType]
        result = V.run(args(db, apply=True, allow=True, yes=True))
        with closing(sqlite3.connect(db)) as con:
            semantic = con.execute("SELECT vector_eligible, verify_source, qwen_score FROM distilled_points WHERE id=1").fetchone()
            review = con.execute("SELECT vector_eligible, qwen_verify_status FROM distilled_points WHERE id=2").fetchone()
            score_rows = con.execute("SELECT COUNT(*) FROM qwen_semantic_scores").fetchone()[0]
            transitions = con.execute("SELECT COUNT(*) FROM status_transition_log").fetchone()[0]
        check("result apply", result["mode"] == "apply")
        check("semantic eligible", semantic == (1, "qwen_auto", 0.82), str(semantic))
        check("review not eligible", review == (0, "needs_review"), str(review))
        check("scores written", score_rows == 3)
        check("transitions written", transitions == 3)


def test_verify_quarantine_quarantined() -> None:
    print("[A35] verify quarantine quarantined")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(V.connect(db)) as con:
            con.execute(
                """
                INSERT INTO distilled_points(
                    id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence,
                    verify_status, qwen_verify_status, vector_eligible, verify_source, qwen_score, migration_batch_id
                ) VALUES(5, 14, 's', 'mojibake', 'chÃƒÆ’Ã‚Â­nh', 'e', 0.99, 'ok', NULL, 0, 'legacy_heuristic', NULL, 'predevine_v0')
                """
            )
            con.commit()
            row = con.execute("SELECT * FROM distilled_points WHERE id=5").fetchone()  # type: ignore[reportArgumentType]
            decision = V.build_decisions([row], "confidence_mock", args(db))[0]
        check("A35 status quarantine", decision["verdict"] == "quarantine", str(decision))
        check("A35 not rejected", decision["verdict"] != "rejected", str(decision))
        check("A35 vector ineligible", decision["vector_eligible"] == 0, str(decision))


def test_mock_apply_blocked_without_flag() -> None:
    print("[T4] mock apply blocked")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        blocked = False
        try:  # type: ignore[reportArgumentType]
            V.run(args(db, apply=True, allow=False, yes=True))
        except RuntimeError as exc:
            blocked = "mock_apply_blocked" in str(exc)
        check("blocked", blocked)


def test_local_qwen_parser_and_fake_llama() -> None:
    print("[T5] local qwen parser and fake llama")
    score, verdict, reason = V.parse_verify_json('{"score":0.73,"verdict":"semantic_verified","reason":"ok"}')
    check("parse valid", (score, verdict, reason) == (0.73, "semantic_verified", "ok"), str((score, verdict, reason)))
    for name, payload, expected in (
        ("reject out of range", '{"score":1.3,"verdict":"semantic_verified","reason":"bad"}', "score_out_of_range"),
        ("reject missing score", '{"verdict":"semantic_verified","reason":"bad"}', "score_missing"),
        ("reject null score", '{"score":null,"verdict":"semantic_verified","reason":"bad"}', "score_missing"),
        ("reject bool score", '{"score":true,"verdict":"semantic_verified","reason":"bad"}', "score_not_numeric"),
        ("reject non json", 'not json', "invalid_verify_json"),
        ("reject numeric string", '{"score":"NaN","verdict":"semantic_verified","reason":"bad"}', "score_not_numeric"),
        ("reject multiple objects", 'first {"score":0.9,"verdict":"semantic_verified","reason":"a"} second {"score":0.1,"verdict":"rejected","reason":"b"}', "multiple_verify_json_objects"),
    ):
        rejected = False
        try:
            V.parse_verify_json(payload)
        except ValueError as exc:
            rejected = expected in str(exc)
        check(name, rejected)

    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(sqlite3.connect(db)) as con:
            con.row_factory = sqlite3.Row
            row = con.execute("SELECT * FROM distilled_points WHERE id=1").fetchone()
        fake_args = args(db)  # type: ignore[reportArgumentType]
        fake_args.allow_local_llm = True  # type: ignore[reportArgumentType]
        fake_args.scorer = "local_llama_qwen"  # type: ignore[reportAttributeAccessIssue]
        fake_args.qwen_model = "Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf"
        old_run_llama = V.run_llama
        try:
            def fake_run_llama(prompt, **kwargs):
                check("fake prompt chatml", "<|im_start|>system" in prompt)
                check("fake llama model", kwargs["model"].name.startswith("Qwen3-Coder"))
                return 'prefix {"score":0.73,"verdict":"semantic_verified","reason":"ok"} suffix'

            V.run_llama = fake_run_llama
            scored, model_version, scorer_verdict = V.score_row(
                row,
                "local_llama_qwen",  # type: ignore[reportArgumentType]
                fake_args,
            )
        finally:
            V.run_llama = old_run_llama
        check("fake score", scored == 0.73, str(scored))
        check("fake verdict", scorer_verdict == "semantic_verified", str(scorer_verdict))
        check("model version local", model_version == "local_llama_qwen:Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf", model_version)


def test_local_qwen_run_guard() -> None:
    print("[T6] local qwen run guard")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        blocked_args = args(db)  # type: ignore[reportAttributeAccessIssue]
        blocked_args.scorer = "local_llama_qwen"  # type: ignore[reportArgumentType]
        blocked = False  # type: ignore[reportArgumentType]
        try:  # type: ignore[reportArgumentType]
            V.run(blocked_args)
        except RuntimeError as exc:
            blocked = "local_llm_blocked" in str(exc)
        check("local llm blocked by default", blocked)

    missing_args = False
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(sqlite3.connect(db)) as con:
            con.row_factory = sqlite3.Row
            row = con.execute("SELECT * FROM distilled_points WHERE id=1").fetchone()
        try:
            V.score_row(row, "local_llama_qwen", None)
        except RuntimeError as exc:
            missing_args = "missing_local_llama_args" in str(exc)
        check("local scorer requires args", missing_args)


def test_local_qwen_server_fake() -> None:
    print("[T6b] local qwen server fake")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(sqlite3.connect(db)) as con:
            con.row_factory = sqlite3.Row
            row = con.execute("SELECT * FROM distilled_points WHERE id=1").fetchone()
        fake_args = args(db)  # type: ignore[reportArgumentType]
        fake_args.allow_local_llm = True  # type: ignore[reportAttributeAccessIssue]
        fake_args.scorer = "local_qwen_server"
        old_urlopen = V.urllib.request.urlopen

        class FakeResponse:
            def __enter__(self):
                return self
            def __exit__(self, *_exc):
                return False
            def read(self):
                return b'{"model":"qwen-local","choices":[{"message":{"content":"{\\"score\\":0.81,\\"verdict\\":\\"semantic_verified\\",\\"reason\\":\\"ok\\"}"}}]}'

        try:
            def fake_urlopen(req, timeout):
                check("server url localhost", str(req.full_url).startswith("http://127.0.0.1:8088/"))
                check("server timeout passed", timeout == 30, str(timeout))
                return FakeResponse()

            V.urllib.request.urlopen = fake_urlopen  # type: ignore[reportArgumentType]
            scored, model_version, scorer_verdict = V.score_row(row, "local_qwen_server", fake_args)
        finally:
            V.urllib.request.urlopen = old_urlopen
        check("server fake score", scored == 0.81, str(scored))
        check("server fake verdict", scorer_verdict == "semantic_verified", str(scorer_verdict))
        check("server model version local", model_version == "local_qwen_server:qwen-local", model_version)


def test_openrouter_never_used_for_qwen_verify() -> None:
    print("[T7] openrouter/qwen drift guard")
    source = Path(V.__file__).read_text(encoding="utf-8")
    lowered = source.casefold()
    check("no openrouter in qwen runner", "openrouter" not in lowered)
    check("local server endpoint retained", "127.0.0.1:8088" in source and "/v1/chat/completions" in source)
    check("local qwen scorer retained", "local_llama_qwen" in source)
    check("warm local qwen scorer retained", "local_qwen_server" in source)
    check("local llm explicit allow gate retained", "--allow-local-llm" in source)


def test_mojibake_row_override() -> None:
    print("[T8] mojibake row override")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(sqlite3.connect(db)) as con:
            con.execute("UPDATE distilled_points SET point=? WHERE id=1", ("chÃƒÆ’Ã‚Â­nh",))
            con.commit()
            con.row_factory = sqlite3.Row
            row = con.execute("SELECT * FROM distilled_points WHERE id=1").fetchone()
        old_score_row = V.score_row
        try:
            V.score_row = lambda *_args, **_kwargs: (0.99, "fake_model", "semantic_verified")  # type: ignore[reportArgumentType]
            decision = V.build_decisions([row], "local_llama_qwen", args(db))[0]
        finally:
            V.score_row = old_score_row
        check("mojibake quarantines", decision["verdict"] == "quarantine", str(decision))
        check("mojibake not eligible", decision["vector_eligible"] == 0, str(decision))



def test_verdict_mapping_matches_gate() -> None:
    """L1: verdict mapping KHOP voi gate."""
    print("[L1] verdict mapping matches gate")
    check("0.30 -> quarantine", V.verdict_for_score(0.30, "clean") == "quarantine")
    check("0.42 -> needs_review", V.verdict_for_score(0.42, "clean") == "needs_review")
    check("0.72 -> semantic_verified", V.verdict_for_score(0.72, "clean") == "semantic_verified")
    check("mojibake -> quarantine", V.verdict_for_score(0.99, "ch\xc3\xa3\xe2\x82\xacnh") == "quarantine")
    check("no rejected verdict", V.verdict_for_score(0.10, "clean") == "quarantine")


def test_error_isolation_row_fails() -> None:
    """L2: 1 row raises -> batch continues, error_count>=1."""
    print("[L2] error isolation - row failure")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(V.connect(db)) as con:
            rows = con.execute("SELECT * FROM distilled_points WHERE id IN (1,2,3) ORDER BY id").fetchall()
        orig_score_row = V.score_row
        hit = [0]
        def failing_score_row(row, scorer, args=None):
            hit[0] += 1
            if hit[0] == 2:
                raise RuntimeError("simulated score error for row 2")
            return orig_score_row(row, scorer, args)
        try:
            V.score_row = failing_score_row  # type: ignore[reportArgumentType]
            decisions, metrics = V.build_decisions_with_metrics(list(rows), "confidence_mock", args(db))
        finally:
            V.score_row = orig_score_row
        check("2 decisions (rows 1 and 3)", len(decisions) == 2, str(len(decisions)))
        check("error_count >= 1", metrics["error_count"] >= 1, str(metrics))
        check("errors list non-empty", len(metrics["errors"]) >= 1, str(metrics["errors"]))
        check("error has id and error keys", "id" in metrics["errors"][0] and "error" in metrics["errors"][0], str(metrics["errors"][0]))


def test_apply_requires_yes() -> None:
    """L3: --apply without --yes raises RuntimeError."""
    print("[L3] --yes guard")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        exc_msg = ""
        try:  # type: ignore[reportArgumentType]
            V.run(args(db, apply=True, allow=False))
        except RuntimeError as exc:
            exc_msg = str(exc)
        check("RuntimeError raised", "requires --yes" in exc_msg, exc_msg)


def test_error_metrics_in_output() -> None:
    """L2: metrics dict contains error_count and errors keys."""
    print("[L2bis] error metrics in output")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        decisions, metrics = V.build_decisions_with_metrics(  # type: ignore[reportArgumentType]
            [], "confidence_mock", args(db)
        )
        check("error_count in metrics", "error_count" in metrics)
        check("errors in metrics", "errors" in metrics)
        check("zero errors for empty rows", metrics["error_count"] == 0)
        check("empty errors list", metrics["errors"] == [])



def test_quarantine_qwen_status_reverify_writes() -> None:
    """BUG3: qwen_verify_status='quarantine' + ve=0 is selected and applied."""
    print("[BUG3] quarantine qwen_verify_status select+write")
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "db.sqlite"
        make_db(db)
        with closing(V.connect(db)) as con:
            con.execute(
                """
                INSERT INTO distilled_points(
                    id, raw_turn_id, subject, subtopic, point, evidence_snippet, confidence,
                    verify_status, qwen_verify_status, vector_eligible, verify_source, qwen_score, migration_batch_id
                ) VALUES(50, 50, 's', 'q', 'reverify me', 'e', 0.82, 'ok', 'quarantine', 0, 'qwen_auto', 0.30, 'predevine_v0')
                """
            )
            con.commit()
            selected = V.select_candidates(con, 20)
            ids = [int(r["id"]) for r in selected]
            check("select picks quarantine qwen ve=0", 50 in ids, str(ids))
            row = con.execute("SELECT * FROM distilled_points WHERE id=50").fetchone()
            decisions = V.build_decisions([row], "confidence_mock", args(db))  # type: ignore[reportArgumentType]
            check("decision built", len(decisions) == 1, str(decisions))
            V.write_decisions(con, decisions, "reverify_test")
            after = con.execute(
                "SELECT qwen_verify_status, vector_eligible, qwen_score FROM distilled_points WHERE id=50"
            ).fetchone()
            scores = con.execute(
                "SELECT COUNT(*) FROM qwen_semantic_scores WHERE distilled_point_id=50"
            ).fetchone()[0]
            check("write did not skip", after["qwen_verify_status"] == "semantic_verified", str(dict(after)))
            check("vector_eligible promoted", int(after["vector_eligible"]) == 1, str(dict(after)))
            check("score row written", scores == 1, str(scores))


def main() -> int:
    test_thresholds()
    test_verify_tier_labels()
    test_verdict_mapping_matches_gate()
    test_verify_threshold_calibration()
    test_verify_latency_budget()
    test_consensus_voting_semantic_verified()
    test_dry_run_selects_only_legacy_candidates()
    test_verify_idempotent()
    test_quarantine_qwen_status_reverify_writes()
    test_apply_writes_scores_and_transitions_on_test_db()
    test_verify_quarantine_quarantined()
    test_mock_apply_blocked_without_flag()
    test_error_isolation_row_fails()
    test_apply_requires_yes()
    test_error_metrics_in_output()
    test_local_qwen_parser_and_fake_llama()
    test_local_qwen_run_guard()
    test_local_qwen_server_fake()
    test_openrouter_never_used_for_qwen_verify()
    test_mojibake_row_override()
    print(f"\nRESULT: pass={PASS} fail={FAIL}")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
