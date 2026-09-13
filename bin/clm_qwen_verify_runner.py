#!/usr/bin/env python3
"""Qwen VERIFY gate runner for ToolQ.

Default mode is dry-run and candidate-only. The built-in confidence_mock scorer
is for harness/tests only; applying mock scores requires --allow-mock-apply so
heuristics cannot masquerade as real Qwen verification.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import time
import urllib.error
import urllib.request
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from clm_gemma_cluster_candidate import DEFAULT_LLAMA, DEFAULT_MODEL, infer_prompt_format, run_llama
from clm_text_integrity import looks_like_mojibake

HOME = Path(__file__).resolve().parents[1]
DEFAULT_DB = HOME / "librarian.db"
MIGRATION_BATCH_ID = "devine_verify_v0"
SEMANTIC_THRESHOLD = 0.70
REVIEW_THRESHOLD = 0.40
DEFAULT_VERIFY_LATENCY_BUDGET_MS = 3000.0
DEFAULT_CALIBRATION_MIN_SAMPLE = 300
# Pipeline defaults stay local :8088. Cloud via QBACKEND/QBACKEND_URL is
# refused at call time by require_local("verify") -- never a silent flip.
# --qwen-server-url still overrides; a cloud URL is refused the same way.
DEFAULT_QWEN_SERVER_URL = "http://127.0.0.1:8088"
DEFAULT_QWEN_KEY = ""
VALID_VERDICTS = {"semantic_verified", "needs_review", "rejected", "quarantine"}
CONSENSUS_REQUIRED_VOTES = 2
CONSENSUS_MIN_TOTAL_VOTES = 3


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def connect(path: Path, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30.0)
        con.execute("PRAGMA query_only=ON")
    else:
        con = sqlite3.connect(path, timeout=60.0)
        con.execute("PRAGMA busy_timeout=60000")
    con.row_factory = sqlite3.Row
    return con


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def columns(con: sqlite3.Connection, table: str) -> set[str]:
    return {str(r["name"]) for r in con.execute(f"PRAGMA table_info({quote_ident(table)})")}


def validate_schema(con: sqlite3.Connection) -> None:
    dp_needed = {"qwen_verify_status", "vector_eligible", "verify_source", "qwen_score", "qwen_scored_at", "migration_batch_id"}
    missing = dp_needed - columns(con, "distilled_points")
    if missing:
        raise RuntimeError(f"missing_distilled_qwen_columns:{sorted(missing)}")
    tables = {str(r["name"]) for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    for table in ("qwen_semantic_scores", "status_transition_log", "harness_evidence"):
        if table not in tables:
            raise RuntimeError(f"missing_table:{table}")


def verdict_for_score(score: float, text: str) -> str:
    if looks_like_mojibake(text):
        return "quarantine"
    if score >= SEMANTIC_THRESHOLD:
        return "semantic_verified"
    if score >= REVIEW_THRESHOLD:
        return "needs_review"
    return "quarantine"


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    rank = (len(ordered) - 1) * pct
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[int(rank)]
    weight = rank - low
    return ordered[low] * (1.0 - weight) + ordered[high] * weight


def threshold_calibration_report(
    scores: list[float],
    *,
    min_sample_size: int = DEFAULT_CALIBRATION_MIN_SAMPLE,
) -> dict[str, Any]:
    p50 = percentile(scores, 0.50)
    if len(scores) < min_sample_size:
        return {
            "status": "WARN",
            "check_name": "verify_threshold_calibration",
            "reason": "sample_too_small",
            "sample_size": len(scores),
            "min_sample_size": min_sample_size,
            "p50": p50,
            "threshold": None if p50 is None else min(p50, 0.65),
        }
    if p50 is None or p50 < REVIEW_THRESHOLD:
        return {
            "status": "FAIL",
            "check_name": "verify_threshold_calibration",
            "reason": "p50_below_review_threshold",
            "sample_size": len(scores),
            "min_sample_size": min_sample_size,
            "p50": p50,
            "threshold": None,
        }
    return {
        "status": "PASS",
        "check_name": "verify_threshold_calibration",
        "sample_size": len(scores),
        "min_sample_size": min_sample_size,
        "p50": p50,
        "threshold": min(p50, 0.65),
    }


def latency_budget_report(latencies_ms: list[float], *, budget_ms: float = DEFAULT_VERIFY_LATENCY_BUDGET_MS) -> dict[str, Any]:
    p95 = percentile(latencies_ms, 0.95)
    status = "PASS" if p95 is not None and p95 <= budget_ms else "BLOCK"
    return {
        "status": status,
        "check_name": "verify_latency_budget",
        "sample_size": len(latencies_ms),
        "p95_ms": p95,
        "budget_ms": budget_ms,
    }


def vector_eligible_for_verdict(verdict: str) -> int:
    return 1 if verdict == "semantic_verified" else 0


def claim_faithfulness_consensus(
    votes: list[dict[str, Any]],
    required_votes: int = CONSENSUS_REQUIRED_VOTES,
    min_total_votes: int = CONSENSUS_MIN_TOTAL_VOTES,
) -> dict[str, Any]:
    claim_counts: dict[str, dict[str, int]] = {}
    for vote in votes:
        seen_claims: set[str] = set()
        for claim in vote.get("claims", []) or []:
            claim_id = clean_text(claim.get("claim_id") or claim.get("id") or "", 120)
            if not claim_id or claim_id in seen_claims:
                continue
            seen_claims.add(claim_id)
            bucket = claim_counts.setdefault(claim_id, {"grounded": 0, "total": 0})
            bucket["total"] += 1
            if claim.get("grounded") is True:
                bucket["grounded"] += 1
    summaries = [
        {
            "claim_id": claim_id,
            "grounded_votes": counts["grounded"],
            "total_votes": counts["total"],
            "pass": counts["grounded"] >= required_votes and counts["total"] >= min_total_votes,
        }
        for claim_id, counts in sorted(claim_counts.items())
    ]
    return {
        "required_votes": required_votes,
        "min_total_votes": min_total_votes,
        "claims": summaries,
        "all_claims_pass": bool(summaries) and all(item["pass"] for item in summaries),
    }


def consensus_verify_decision(
    votes: list[dict[str, Any]],
    required_votes: int = CONSENSUS_REQUIRED_VOTES,
    min_total_votes: int = CONSENSUS_MIN_TOTAL_VOTES,
) -> dict[str, Any]:
    for vote in votes:
        validated_score(vote.get("score"))
        validated_verdict(vote.get("verdict"))
    semantic_votes = sum(1 for vote in votes if vote.get("verdict") == "semantic_verified")
    quarantine_votes = sum(1 for vote in votes if vote.get("verdict") == "quarantine")
    rejected_votes = sum(1 for vote in votes if vote.get("verdict") == "rejected")
    total_votes = len(votes)
    claim_consensus = claim_faithfulness_consensus(votes, required_votes=required_votes, min_total_votes=min_total_votes)
    if quarantine_votes >= required_votes:
        verdict = "quarantine"
    elif total_votes >= min_total_votes and semantic_votes >= required_votes and claim_consensus["all_claims_pass"]:
        verdict = "semantic_verified"
    elif rejected_votes >= required_votes:
        verdict = "rejected"
    else:
        verdict = "needs_review"
    scores = [validated_score(vote.get("score")) for vote in votes]
    return {
        "verdict": verdict,
        "vector_eligible": vector_eligible_for_verdict(verdict),
        "semantic_votes": semantic_votes,
        "quarantine_votes": quarantine_votes,
        "rejected_votes": rejected_votes,
        "total_votes": total_votes,
        "required_votes": required_votes,
        "min_total_votes": min_total_votes,
        "score": sum(scores) / len(scores) if scores else 0.0,
        "claim_consensus": claim_consensus,
    }


def load_settings() -> dict[str, Any]:
    path = HOME / "settings.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def select_candidates(con: sqlite3.Connection, limit: int, zone: str | None = None) -> list[sqlite3.Row]:
    validate_schema(con)
    sql = """
        SELECT dp.id, dp.raw_turn_id, dp.subject, dp.subtopic, dp.point, dp.evidence_snippet, dp.confidence,
               dp.verify_status, dp.qwen_verify_status, dp.vector_eligible, dp.verify_source
        FROM distilled_points dp
        {join}
        WHERE dp.vector_eligible = 0
          AND COALESCE(dp.deleted_at, '') = ''
          AND COALESCE(dp.verify_status, '') NOT IN ('rejected', 'quarantine')
          AND COALESCE(dp.qwen_verify_status, '') != 'rejected'
    """.format(join="JOIN raw_turns rt ON rt.id = dp.raw_turn_id" if zone else "")
    params: list[Any] = []
    if zone:
        sql += " AND rt.zone = ?"
        params.append(zone)
    sql += " ORDER BY dp.id ASC LIMIT ?"
    params.append(limit)
    return con.execute(sql, params).fetchall()


def confidence_mock_score(row: sqlite3.Row) -> tuple[float, str]:
    score = max(0.0, min(1.0, float(row["confidence"] if row["confidence"] is not None else 0.0)))
    return score, "confidence_mock"


def clean_text(value: Any, limit: int) -> str:
    text = " ".join(str(value or "").split())
    return text[:limit]


def row_memory_text(row: sqlite3.Row) -> str:
    return "\n".join(
        [
            f"subject: {clean_text(row['subject'], 240)}",
            f"subtopic: {clean_text(row['subtopic'], 240)}",
            f"point: {clean_text(row['point'], 1200)}",
            f"evidence: {clean_text(row['evidence_snippet'], 900)}",
        ]
    )


def local_qwen_prompt(row: sqlite3.Row, prompt_format: str) -> str:
    memory_text = "\n".join(
        [
            f"subject: {clean_text(row['subject'], 240)}",
            f"subtopic: {clean_text(row['subtopic'], 240)}",
            f"point: {clean_text(row['point'], 1200)}",
            f"evidence: {clean_text(row['evidence_snippet'], 900)}",
        ]
    )
    instruction = (
        "You are ToolQ's local Qwen semantic VERIFY judge.\n"
        "Score whether this distilled memory point is semantically grounded, useful, and safe to vectorize.\n"
        "Return ONLY one JSON object with keys: score, verdict, reason.\n"
        "score must be a number from 0.0 to 1.0.\n"
        "verdict must be one of: semantic_verified, needs_review, rejected, quarantine.\n"
        "Use quarantine for mojibake/corrupt text or unsafe incoherent memory.\n"
        "Memory point:\n"
        f"{memory_text}\n"
    )
    if prompt_format == "chatml":
        return (
            "<|im_start|>system\n"
            "You are a strict ToolQ VERIFY worker. Return only JSON. No markdown. No explanation.\n"
            "<|im_end|>\n"
            "<|im_start|>user\n"
            f"{instruction}"
            "<|im_end|>\n"
            "<|im_start|>assistant\n"
        )
    if prompt_format == "gemma":
        return f"<start_of_turn>user\n{instruction}<end_of_turn>\n<start_of_turn>model\n"
    raise ValueError(f"unsupported_prompt_format:{prompt_format}")


def local_qwen_messages(row: sqlite3.Row) -> list[dict[str, str]]:
    memory_text = row_memory_text(row)
    return [
        {
            "role": "system",
            "content": "You are a strict ToolQ VERIFY worker. Return only one JSON object. No markdown.",
        },
        {
            "role": "user",
            "content": (
                "You are ToolQ's semantic VERIFY judge.\n"
                "Score this distilled memory point on specificity, coherence, and long-term usefulness.\n"
                "Use this RUBRIC \u2014 do NOT default to 0.3. Use the full 0.0-1.0 range.\n"
                "\n"
                "0.85-1.00 = specific fact/decision, self-contained, clearly useful\n"
                "0.65-0.84 = useful and coherent but somewhat general/context-dependent\n"
                "0.40-0.64 = vague/redundant/weak value\n"
                "0.10-0.39 = noise/chatter/near-duplicate\n"
                "0.00-0.09 = corrupt/mojibake/incoherent/unsafe\n"
                "\n"
                "Examples:\n"
                "INPUT: subject: config | point: model=gpt-4o, temperature=0.7, max_tokens=2048\n"
                'OUTPUT: {"score":0.88,"verdict":"semantic_verified","reason":"specific config fact, self-contained"}\n'
                "INPUT: subject: chat | point: ok thanks got it\n"
                'OUTPUT: {"score":0.15,"verdict":"quarantine","reason":"chatter, no useful content"}\n'
                "INPUT: subject: data | point: xfC3A3xE2x82xACnhst\n"
                'OUTPUT: {"score":0.00,"verdict":"quarantine","reason":"mojibake corrupt text"}\n'
                "\n"
                "Return ONLY one JSON: {score (float 0.0-1.0), verdict (semantic_verified|needs_review|rejected|quarantine), reason (<=12 words)}\n"
                "Memory point:\n"
                f"{memory_text}\n"
            ),
        },
    ]


def extract_json_object(text: str) -> dict[str, Any]:
    text = text.strip()
    if not text:
        raise ValueError("empty_model_output")
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        decoder = json.JSONDecoder()
        candidates: list[dict[str, Any]] = []
        for idx, char in enumerate(text):
            if char != "{":
                continue
            try:
                candidate, _end = decoder.raw_decode(text[idx:])
            except json.JSONDecodeError:
                continue
            if isinstance(candidate, dict):
                candidates.append(candidate)
        if not candidates:
            raise ValueError("invalid_verify_json")
        if len(candidates) > 1:
            raise ValueError("multiple_verify_json_objects")
        parsed = candidates[0]
    if not isinstance(parsed, dict):
        raise ValueError("invalid_verify_json_object")
    return parsed


def validated_score(raw_score: Any) -> float:
    """JSON numbers only: bool/string/non-finite values are judge failures."""
    if raw_score is None:
        raise ValueError("score_missing")
    if isinstance(raw_score, bool) or not isinstance(raw_score, (int, float)):
        raise ValueError("score_not_numeric")
    score = float(raw_score)
    if not math.isfinite(score) or not 0.0 <= score <= 1.0:
        raise ValueError("score_out_of_range")
    return score


def validated_verdict(value: Any) -> str:
    if not isinstance(value, str) or value not in VALID_VERDICTS:
        raise ValueError("invalid_verify_verdict")
    return value


def judge_decision(score: Any, verdict: Any, scorer: str, text: str) -> tuple[float, str]:
    score = validated_score(score)
    # Mock is explicit harness-only. Real judges cannot infer a missing verdict.
    verdict = verdict_for_score(score, text) if scorer == "confidence_mock" and verdict is None else validated_verdict(verdict)
    if looks_like_mojibake(text):
        verdict = "quarantine"
    elif verdict == "semantic_verified" and score < SEMANTIC_THRESHOLD:
        verdict = "needs_review"
    return score, verdict


def parse_verify_json(content: str) -> tuple[float, str, str]:
    try:
        parsed = extract_json_object(content)
    except ValueError:
        raise
    if not isinstance(parsed, dict):
        raise ValueError("invalid_verify_json_object")
    score = validated_score(parsed.get("score"))
    verdict = validated_verdict(parsed.get("verdict"))
    reason = clean_text(parsed.get("reason") or "qwen_verify", 500)
    return score, verdict, reason


def local_llama_qwen_score(
    row: sqlite3.Row,
    *,
    llama_cli: Path,
    model: Path,
    timeout_sec: int,
    ngl: int,
    max_tokens: int,
    ctx_size: int,
    prompt_format: str,
) -> tuple[float, str, str]:
    resolved_prompt_format = infer_prompt_format(model) if prompt_format == "auto" else prompt_format
    prompt = local_qwen_prompt(row, resolved_prompt_format)
    raw_output = run_llama(
        prompt,
        llama_cli=llama_cli,
        model=model,
        timeout_sec=timeout_sec,
        ngl=ngl,
        max_tokens=max_tokens,
        ctx_size=ctx_size,
    )
    score, verdict, _reason = parse_verify_json(raw_output)
    return score, verdict, f"local_llama_qwen:{model.name}"


def local_qwen_server_score(
    row: sqlite3.Row,
    *,
    base_url: str,
    model_name: str,
    timeout_sec: int,
    max_tokens: int,
) -> tuple[float, str, str]:
    from clm_lib.backend_guard import require_local
    require_local("verify", url_override=base_url)
    url = base_url.rstrip("/")
    url += "/chat/completions" if url.endswith("/v1") else "/v1/chat/completions"
    payload = {
        "model": model_name,
        "messages": local_qwen_messages(row),
        "temperature": 0.0,
        "max_tokens": max_tokens,
        "stream": False,
        "response_format": {"type": "json_object"},
        # Qwen3.6 is a reasoning model; disable thinking so JSON lands in
        # message.content (else all tokens go to reasoning_content -> empty content).
        "chat_template_kwargs": {"enable_thinking": False},
    }
    data = json.dumps(payload).encode("utf-8")
    _vheaders = {"Content-Type": "application/json"}
    if DEFAULT_QWEN_KEY:
        _vheaders["Authorization"] = "Bearer " + DEFAULT_QWEN_KEY
    req = urllib.request.Request(
        url,
        data=data,
        headers=_vheaders,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:800]
        raise RuntimeError(f"qwen_server_http_{exc.code}:{detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"qwen_server_unavailable:{exc}") from exc
    parsed = json.loads(raw)
    choices = parsed.get("choices") or []
    if not choices:
        raise ValueError("qwen_server_no_choices")
    message = choices[0].get("message") or {}
    content = str(message.get("content") or "")
    score, verdict, _reason = parse_verify_json(content)
    model_version = str(parsed.get("model") or model_name or "qwen-server")
    return score, verdict, f"local_qwen_server:{model_version}"


def score_row(row: sqlite3.Row, scorer: str, args: argparse.Namespace | None = None) -> tuple[float, str, str | None]:
    if scorer == "confidence_mock":
        score, model_version = confidence_mock_score(row)
        return score, model_version, None
    if scorer == "local_llama_qwen":
        if args is None:
            raise RuntimeError("missing_local_llama_args")
        score, verdict, model_version = local_llama_qwen_score(
            row,
            llama_cli=Path(args.llama_cli),
            model=Path(args.qwen_model),
            timeout_sec=int(args.llama_timeout_sec),
            ngl=int(args.ngl),
            max_tokens=int(args.max_tokens),
            ctx_size=int(args.ctx_size),
            prompt_format=args.prompt_format,
        )
        return score, model_version, verdict
    if scorer == "local_qwen_server":
        if args is None:
            raise RuntimeError("missing_local_qwen_server_args")
        score, verdict, model_version = local_qwen_server_score(
            row,
            base_url=str(args.qwen_server_url),
            model_name=str(args.qwen_server_model),
            timeout_sec=int(args.qwen_server_timeout_sec),
            max_tokens=int(args.max_tokens),
        )
        return score, model_version, verdict
    raise NotImplementedError(f"scorer_not_implemented:{scorer}")


def build_decisions(rows: list[sqlite3.Row], scorer: str, args: argparse.Namespace | None = None) -> list[dict[str, Any]]:
    decisions, _metrics = build_decisions_with_metrics(rows, scorer, args)
    return decisions


def build_decisions_with_metrics(rows: list[sqlite3.Row], scorer: str, args: argparse.Namespace | None = None) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    decisions: list[dict[str, Any]] = []
    latencies_ms: list[float] = []
    errors: list[dict[str, Any]] = []
    error_count: int = 0
    for row in rows:
        started = time.perf_counter()
        try:
            score, model_version, scorer_verdict = score_row(row, scorer, args)
            text = "\n".join(str(row[k] or "") for k in ("subject", "subtopic", "point", "evidence_snippet"))
            score, verdict = judge_decision(score, scorer_verdict, scorer, text)
        except Exception as exc:
            error_count += 1
            errors.append({"id": int(row["id"]), "error": str(exc), "retryable": True})
            continue
        latencies_ms.append((time.perf_counter() - started) * 1000.0)
        if verdict not in VALID_VERDICTS:
            error_count += 1
            errors.append({"id": int(row["id"]), "error": f"bad_verdict:{verdict}"})
            continue
        decisions.append(
            {
                "distilled_point_id": int(row["id"]),
                "raw_turn_id": int(row["raw_turn_id"] or 0),
                "score": score,
                "verdict": verdict,
                "vector_eligible": vector_eligible_for_verdict(verdict),
                "model_version": model_version,
                "scorer": scorer,
                "previous_verify_status": row["qwen_verify_status"],
                "legacy_verify_status": row["verify_status"],
                "point_snapshot": point_snapshot(row),
            }
        )
    scores = [float(item["score"]) for item in decisions]
    calibration = threshold_calibration_report(
        scores,
        min_sample_size=int(getattr(args, "calibration_min_sample", DEFAULT_CALIBRATION_MIN_SAMPLE)),
    )
    latency = latency_budget_report(
        latencies_ms,
        budget_ms=float(getattr(args, "verify_latency_budget_ms", DEFAULT_VERIFY_LATENCY_BUDGET_MS)),
    )
    return decisions, {"calibration": calibration, "latency": latency, "error_count": error_count, "errors": errors}


def point_snapshot(row: sqlite3.Row) -> str:
    """Fence a verdict against edits made while inference ran outside the write lock."""
    fields = ("raw_turn_id", "subject", "subtopic", "point", "evidence_snippet",
              "confidence", "verify_status", "qwen_verify_status", "vector_eligible", "verify_source")
    body = {key: row[key] for key in fields}
    return hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def validate_decisions(decisions: list[dict[str, Any]]) -> None:
    """Validate again at the write boundary, including direct library callers."""
    for item in decisions:
        score = validated_score(item.get("score"))
        verdict = validated_verdict(item.get("verdict"))
        eligible = item.get("vector_eligible")
        if type(eligible) is not int or eligible != vector_eligible_for_verdict(verdict):
            raise ValueError("verdict_vector_eligibility_mismatch")
        if verdict == "semantic_verified" and score < SEMANTIC_THRESHOLD:
            raise ValueError("semantic_score_below_threshold")


def write_decisions(con: sqlite3.Connection, decisions: list[dict[str, Any]], run_id: str) -> None:
    validate_decisions(decisions)
    now = utc_now()
    con.execute("BEGIN IMMEDIATE")
    try:
        evidence_exists = con.execute(
            "SELECT 1 FROM harness_evidence WHERE run_id=? AND check_name=? LIMIT 1",
            (run_id, "verify_batch_apply"),
        ).fetchone()
        for item in decisions:
            pid = int(item["distilled_point_id"])
            current = con.execute(
                "SELECT raw_turn_id, subject, subtopic, point, evidence_snippet, confidence, "
                "qwen_verify_status, vector_eligible, verify_status, verify_source, deleted_at "
                "FROM distilled_points WHERE id=?",
                (pid,),
            ).fetchone()
            # CAS matches select_candidates: ve=0 and verify_status not terminal.
            if (
                not current
                or bool(current["deleted_at"])
                or (item.get("point_snapshot") is not None and item["point_snapshot"] != point_snapshot(current))
                or int(current["vector_eligible"] or 0) != 0
                or (current["verify_status"] or "") in ("rejected", "quarantine")
                or (current["qwen_verify_status"] or "") == "rejected"
            ):
                continue
            already = con.execute(
                "SELECT 1 FROM qwen_semantic_scores "
                "WHERE distilled_point_id=? AND migration_batch_id=? LIMIT 1",
                (pid, run_id),
            ).fetchone()
            if already:
                continue
            con.execute(
                """
                INSERT INTO qwen_semantic_scores(
                    distilled_point_id, score, verdict, evidence_summary, scored_at, model_version, migration_batch_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    pid,
                    float(item["score"]),
                    item["verdict"],
                    "VERIFY gate decision",
                    now,
                    item["model_version"],
                    run_id,
                ),
            )
            con.execute(
                """
                UPDATE distilled_points
                SET qwen_verify_status=?,
                    vector_eligible=?,
                    verify_source='qwen_auto',
                    qwen_score=?,
                    qwen_scored_at=?,
                    migration_batch_id=?
                WHERE id=?
                """,
                (item["verdict"], int(item["vector_eligible"]), float(item["score"]), now, run_id, pid),
            )
            con.execute(
                """
                INSERT INTO status_transition_log(
                    entity_table, entity_id, status_column, from_status, to_status, source, reason, created_at, migration_batch_id
                ) VALUES('distilled_points', ?, 'qwen_verify_status', NULL, ?, 'qwen_verify_runner', ?, ?, ?)
                """,
                (pid, item["verdict"], item["model_version"], now, run_id),
            )
        if not evidence_exists:
            con.execute(
                """
                INSERT INTO harness_evidence(run_id, phase, check_name, status, severity, evidence_json, created_at, source, migration_batch_id)
                VALUES(?, 'VERIFY', 'verify_batch_apply', 'PASS', 'INFO', ?, ?, 'clm_qwen_verify_runner', ?)
                """,
                (
                    run_id,
                    json.dumps({"decisions": len(decisions)}, sort_keys=True),
                    now,
                    run_id,
                ),
            )
        con.commit()
    except Exception:
        con.rollback()
        raise


def run(args: argparse.Namespace) -> dict[str, Any]:
    db = Path(args.db)
    if args.apply and not args.yes:
        raise RuntimeError("apply requires --yes: use --dry-run (default) for safe read-only")
    if args.apply and args.scorer == "confidence_mock" and not args.allow_mock_apply:
        raise RuntimeError("mock_apply_blocked: use --allow-mock-apply only on test DBs")
    if args.scorer in ("local_llama_qwen", "local_qwen_server") and not args.allow_local_llm:
        raise RuntimeError("local_llm_blocked: use --allow-local-llm to run local Qwen")
    with closing(connect(db, readonly=not args.apply)) as con:
        rows = select_candidates(con, args.limit, zone=getattr(args, 'zone', None))
        decisions, metrics = build_decisions_with_metrics(rows, args.scorer, args)
        if args.apply:
            write_decisions(con, decisions, args.run_id)
        counts: dict[str, int] = {}
        for item in decisions:
            counts[item["verdict"]] = counts.get(item["verdict"], 0) + 1
        return {
            "ok": metrics["error_count"] == 0,
            "partial": bool(decisions) and metrics["error_count"] > 0,
            "mode": "apply" if args.apply else "dry_run",
            "db": str(db),
            "run_id": args.run_id,
            "scorer": args.scorer,
            "candidates": len(rows),
            "decision_counts": counts,
            "metrics": metrics,
            "decisions": decisions,
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ToolQ Qwen VERIFY gate runner")
    parser.add_argument("--db", default=str(DEFAULT_DB))
    parser.add_argument("--run-id", default=MIGRATION_BATCH_ID)
    parser.add_argument("--limit", type=int, default=25)
    parser.add_argument("--zone", default=None, help="Only verify points whose raw_turn is in this zone (e.g. Z2).")
    parser.add_argument("--scorer", default="confidence_mock", choices=["confidence_mock", "local_llama_qwen", "local_qwen_server"])
    parser.add_argument("--llama-cli", default=str(DEFAULT_LLAMA))
    parser.add_argument("--qwen-model", default=str(DEFAULT_MODEL))
    parser.add_argument("--llama-timeout-sec", type=int, default=300)
    parser.add_argument("--ngl", type=int, default=20)
    parser.add_argument("--max-tokens", type=int, default=160)
    parser.add_argument("--ctx-size", type=int, default=2048)
    parser.add_argument("--prompt-format", choices=("auto", "gemma", "chatml"), default="auto")
    parser.add_argument("--qwen-server-url", default=DEFAULT_QWEN_SERVER_URL)
    parser.add_argument("--qwen-server-model", default="qwen-local")
    parser.add_argument("--qwen-server-timeout-sec", type=int, default=120)
    parser.add_argument("--verify-latency-budget-ms", type=float, default=DEFAULT_VERIFY_LATENCY_BUDGET_MS)
    parser.add_argument("--calibration-min-sample", type=int, default=DEFAULT_CALIBRATION_MIN_SAMPLE)
    parser.add_argument("--allow-local-llm", action="store_true", help="Permit local llama-cli Qwen scoring.")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--yes", action="store_true", help="Confirm --apply (safety guard)")
    parser.add_argument("--allow-mock-apply", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = run(args)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc), "error_type": type(exc).__name__}, indent=2), flush=True)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
