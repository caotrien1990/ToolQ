#!/usr/bin/env python3
"""DEVINE Category C release gate evaluator.

This module evaluates release readiness from harness evidence and metrics. It
does not run Qwen, mutate memory rows, or promote any live phase by itself.
"""
from __future__ import annotations

from dataclasses import dataclass
import sqlite3
from typing import Any


PASS = "PASS"
BLOCK = "BLOCK"
READY_MANUAL = "READY_MANUAL"


@dataclass(frozen=True)
class GateResult:
    gate_id: str
    name: str
    status: str
    reason: str


def _metric(metrics: dict[str, Any], name: str, default: Any = None) -> Any:
    return metrics.get(name, default)


def evidence_passed(con: sqlite3.Connection, check_name: str) -> bool:
    row = con.execute(
        """
        SELECT 1
        FROM harness_evidence
        WHERE check_name=? AND status='PASS'
        LIMIT 1
        """,
        (check_name,),
    ).fetchone()
    return row is not None


def manual_gate(
    gate_id: str,
    name: str,
    technical_ok: bool,
    approved: bool,
    reason: str,
) -> GateResult:
    if not technical_ok:
        return GateResult(gate_id, name, BLOCK, reason)
    if approved:
        return GateResult(gate_id, name, PASS, reason)
    return GateResult(gate_id, name, READY_MANUAL, reason)


def evaluate_release_gates(
    con: sqlite3.Connection,
    metrics: dict[str, Any],
    manual_approvals: dict[str, bool] | None = None,
) -> list[GateResult]:
    approvals = manual_approvals or {}
    gates: list[GateResult] = []

    c1_ok = (
        evidence_passed(con, "foundation_schema_apply")
        and evidence_passed(con, "schema_inventory_baseline")
        and evidence_passed(con, "rollback_tier4_test")
    )
    gates.append(
        manual_gate(
            "C1",
            "G0_SCHEMA_VALID",
            c1_ok,
            bool(approvals.get("C1")),
            "schema, inventory, and TIER_4 rollback evidence required",
        )
    )

    c2_ok = (
        int(_metric(metrics, "dry_run_clean_cycles", 0)) >= 3
        and int(_metric(metrics, "false_blocks", 999)) == 0
        and bool(_metric(metrics, "evidence_chains_complete", False))
    )
    gates.append(GateResult("C2", "G1_DRY_RUN_COMPLETE", PASS if c2_ok else BLOCK, "3 clean DRY_RUN cycles and complete evidence chains required"))

    c3_ok = (
        float(_metric(metrics, "regression_pass_rate", 0.0)) >= 0.95
        and int(_metric(metrics, "rank1_regressions", 999)) == 0
    )
    gates.append(GateResult("C3", "G2_REGRESSION_PASS", PASS if c3_ok else BLOCK, "regression pass >=95% and zero rank-1 regression required"))

    c4_ok = float(_metric(metrics, "semantic_verified_rate", 0.0)) >= 0.40
    gates.append(GateResult("C4", "G3_VERIFY_RATE", PASS if c4_ok else BLOCK, "semantic_verified rate must be >=40%"))

    c5_ok = float(_metric(metrics, "embedding_error_rate", 1.0)) < 0.10
    gates.append(GateResult("C5", "G4_VECTORIZING_ERROR", PASS if c5_ok else BLOCK, "embedding error rate must be <10%"))

    c6_ok = bool(_metric(metrics, "cost_within_envelope", False)) and int(_metric(metrics, "cost_envelope_cycles", 0)) >= 3
    gates.append(GateResult("C6", "G5_COST_ENVELOPE", PASS if c6_ok else BLOCK, "cost envelope must hold for 3 cycles"))

    c7_ok = bool(_metric(metrics, "qsleep_candidate_audit_pass", False)) and float(_metric(metrics, "qsleep_repair_success_rate", 0.0)) >= 0.80
    gates.append(GateResult("C7", "G6_QSLEEP_REPAIR", PASS if c7_ok else BLOCK, "QSLEEP audit pass and repair success >=80% required"))

    c8_ok = evidence_passed(con, "harness_outlier_review") and evidence_passed(con, "signal_threshold_review")
    gates.append(
        manual_gate(
            "C8",
            "G7_MANUAL_REVIEW",
            c8_ok,
            bool(approvals.get("C8")),
            "release review evidence required; this is not memory-row approval",
        )
    )

    c9_ok = float(_metric(metrics, "recall_at_5", 0.0)) >= 0.70 and _metric(metrics, "ndcg_at_5") is not None
    gates.append(GateResult("C9", "G_RECALL", PASS if c9_ok else BLOCK, "Recall@5 >=0.70 and nDCG@5 baseline required"))

    c10_ok = (
        evidence_passed(con, "rollback_schema_test")
        and evidence_passed(con, "rollback_verify_batch_test")
        and evidence_passed(con, "rollback_vector_reindex_test")
        and evidence_passed(con, "rollback_purge_test")
    )
    gates.append(
        manual_gate(
            "C10",
            "G_ROLLBACK",
            c10_ok,
            bool(approvals.get("C10")),
            "schema, verify batch, vector reindex, and purge rollback evidence required",
        )
    )

    return gates


def summarize_release(gates: list[GateResult]) -> dict[str, Any]:
    counts = {PASS: 0, BLOCK: 0, READY_MANUAL: 0}
    for gate in gates:
        counts[gate.status] = counts.get(gate.status, 0) + 1
    return {
        "counts": counts,
        "live_ready": counts.get(BLOCK, 0) == 0 and counts.get(READY_MANUAL, 0) == 0,
        "blocked_gates": [gate.gate_id for gate in gates if gate.status == BLOCK],
        "manual_ready_gates": [gate.gate_id for gate in gates if gate.status == READY_MANUAL],
    }
