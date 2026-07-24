"""Phase 8 guardrails — double-process, candidate-only, composite gate.

All guard functions are pure checks (read-only, no mutations).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Tuple

from lease_manager import LeaseManager


def check_no_double_process(ledger_dir: str, cluster_id: str) -> bool:
    """Return True if *cluster_id* is NOT already being processed.

    Checks two sources:
      1. LeaseManager.is_leased(cluster_id) — live lease.
      2. processed_clusters.jsonl — completed entries.

    Returns False (double detected) if either source says the cluster
    is already in progress or done.
    """
    mgr = LeaseManager(ledger_dir)

    # (1) Live lease
    if mgr.is_leased(cluster_id):
        return False

    # (2) processed_clusters.jsonl
    proc_path = Path(ledger_dir) / "processed_clusters.jsonl"
    if proc_path.exists():
        for line in proc_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                entry: Dict[str, Any] = json.loads(line)
                if entry.get("cluster_id") == cluster_id:
                    return False
            except json.JSONDecodeError:
                continue

    return True  # No double — safe


def assert_candidate_only(obj: Any) -> bool:
    """Return True if *obj* is a candidate-only artifact.

    Must satisfy ALL of:
      - ``candidate_only == True``
      - ``apply_status == "candidate_only"``
      - ``auto_apply`` is absent or None
    """
    if not isinstance(obj, dict):
        return False
    if obj.get("candidate_only") is not True:
        return False
    if obj.get("apply_status") != "candidate_only":
        return False
    if obj.get("auto_apply") is not None:
        return False
    return True


def guard_all(
    ledger_dir: str,
    cluster_id: str,
    candidate: Dict[str, Any],
) -> Tuple[bool, List[str]]:
    """Composite guard: runs all checks and returns (safe, reasons).

    Returns
    -------
    (True, [])            — all guards pass.
    (False, [reasons...]) — one or more guards failed.
    """
    reasons: List[str] = []

    if not check_no_double_process(ledger_dir, cluster_id):
        reasons.append("double_process")

    if not assert_candidate_only(candidate):
        reasons.append("not_candidate_only")

    return (len(reasons) == 0, reasons)
