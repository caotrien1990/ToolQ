"""Phase 6 capstone — QSleep cluster processing pipeline (8-step wiring).

DIAGRAM:
  gate_all -> run_cluster_scope(scope+raw) -> check_processed -> acquire_lease
  -> loop_until_clean -> adjudicate -> build_queue+write_queue
  -> release_lease + log processed

Stdlib only.  Imports siblings from same build dir.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, Optional

# ── sibling imports ────────────────────────────
# [Q:P] layout: controller/ + ../ledger/lease_manager.py + ../schema/artifact_schemas.py.
# Them ca 3 dir vao sys.path TRUOC moi import de flat-import resolve (staging flat van OK).
_build_dir = Path(__file__).parent.resolve()
_root = _build_dir.parent
for _d in (_build_dir, _root / "ledger", _root / "schema"):
    if str(_d) not in sys.path:
        sys.path.insert(0, str(_d))

import qsleep_core
import cluster_runner
import loop_orchestrator
import adjudication_client
import queue_builder
import qwake
from lease_manager import LeaseManager


def run_one_cluster(
    query: str,
    qsleep_root: str,
    skill_dir: str,
    queue_dir: str,
    base_url: str = "http://127.0.0.1:8082",
) -> Dict[str, Any]:
    """Execute the full 8-step QSleep processing pipeline for one cluster.

    Steps
    -----
    1. gate_all(ledger_dir) — RAM, idle, model, lock, VRAM.
    2. cluster_runner.fetch + scope + raw_packet + machine_report.
    3. processed_clusters.jsonl skip check.
    4. LeaseManager.acquire.
    5. loop_until_clean (QRemer→QDreamer1↔QDreamer2).
    6. adjudicate (librarian gate).
    7. build_queue_items + write_queue.
    8. release + append processed_clusters.jsonl.

    Parameters
    ----------
    query : str
        Search/query string forwarded to Q backend.
    qsleep_root : str
        Root directory (contains ``ledger/``, ``runs/``).
    skill_dir : str
        Directory with Hermes skill markdown files.
    queue_dir : str
        Output directory for candidate queue JSONL files.
    base_url : str
        Base URL for adjudication endpoint (default Q).

    Returns
    -------
    Dict
        Success: ``{ok: True, cluster_id, queue_path, approved, risk}``
        Skipped: ``{skipped: reason}``
        Rejected: ``{bail: reason}`` or ``{rejected: reason}``
        Error: ``{error: str}``
    """
    qsleep_root = Path(qsleep_root)
    ledger_dir = str(qsleep_root / "ledger")
    runs_dir = str(qsleep_root / "runs")
    skill_path = Path(skill_dir)
    run_dir: Optional[Path] = None
    cluster_id: Optional[str] = None
    mgr: Optional[LeaseManager] = None
    lease_acquired = False
    lock_written = False

    try:
        # ── (1) Gate ────────────────────────────────────────────────
        # ── (0) Startup housekeeping: reclaim expired leases + GC orphan runs ──
        try:
            qwake.reclaim_expired_leases(ledger_dir)
            qwake.gc_orphan_runs(runs_dir)
        except Exception:
            pass

        gate = qsleep_core.gate_all(ledger_dir)
        if gate.get("gate") != "ok":
            return {"skipped": gate.get("reason", "gate_blocked")}
        # single-instance guard: chi 1 QSleep chay 1 luc (chong chong cum/contention)
        if not qsleep_core.check_lock(ledger_dir)[0]:
            return {"skipped": "qsleep_already_running"}
        qsleep_core.write_lock(ledger_dir)
        lock_written = True

        # ── (2) Fetch + scope + raw_packet + machine_report ─────────
        scope = cluster_runner.run_cluster_scope(query, ledger_dir, runs_dir)
        run_dir = Path(scope["artifacts_dir"]).parent
        cluster_id = scope["cluster_id"]
        machine_report: Dict[str, Any] = scope["machine_report"]

        # Write machine_report.json in run_dir (loop_orchestrator needs it)
        (run_dir / "machine_report.json").write_text(
            json.dumps(machine_report, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        # Copy raw_packet.json from artifacts/ to run_dir/
        # (loop_orchestrator expects it at run_dir, cluster_runner writes to artifacts)
        rp_src = run_dir / "artifacts" / "raw_packet.json"
        rp_dst = run_dir / "raw_packet.json"
        if rp_src.exists() and not rp_dst.exists():
            rp_dst.write_text(rp_src.read_text(encoding="utf-8"), encoding="utf-8")

        # ── (3) processed_clusters.jsonl skip ───────────────────────
        # An explicit raw-id replay is QNight repairing an uncommitted queue
        # receipt, so it must be allowed to revisit the same cluster id.
        processed_path = Path(ledger_dir) / "processed_clusters.jsonl"
        explicit_raw_retry = bool(os.environ.get("QSLEEP_RAW_IDS", "").strip())
        if not explicit_raw_retry and processed_path.exists():
            for line in processed_path.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                    if entry.get("cluster_id") == cluster_id:
                        return {"skipped": "already_processed"}
                except json.JSONDecodeError:
                    continue

        # ── (4) Acquire lease ───────────────────────────────────────
        mgr = LeaseManager(ledger_dir)
        acquired = mgr.acquire(cluster_id, scope["run_id"], ttl=600)
        if not acquired:
            return {"skipped": "lease_acquire_failed"}
        lease_acquired = True

        # ── (5) Loop until audit_clean ─────────────────────────────
        meta = loop_orchestrator.loop_until_clean(run_dir, skill_path)
        if meta.get("status") != "audit_clean":
            mgr.rollback_pending(cluster_id)
            lease_acquired = False
            return {"bail": meta.get("stopped_reason", "unknown")}

        # ── (6) Adjudicate ──────────────────────────────────────────
        final_candidate_path = meta.get("final_candidate")
        if not final_candidate_path:
            mgr.rollback_pending(cluster_id)
            lease_acquired = False
            return {"bail": "no_final_candidate"}

        candidate = json.loads(
            Path(final_candidate_path).read_text(encoding="utf-8")
        )
        adj = adjudication_client.adjudicate(
            machine_report, candidate, base_url=base_url
        )

        if not adj.get("ok", False) or adj.get("hallucination_risk") == "high":
            mgr.rollback_pending(cluster_id)
            lease_acquired = False
            return {
                "rejected": adj.get("hallucination_risk", "adjudication_failed"),
            }

        # ── (7) Build queue + write ─────────────────────────────────
        items = queue_builder.build_queue_items(adj, candidate, cluster_id)
        queue_path = queue_builder.write_queue(items, queue_dir, cluster_id)

        # ── (8) Durably publish completion, then release ─────────────
        idempotency_key = "%s:%s" % (scope["run_id"], cluster_id)
        already_published = False
        if processed_path.exists():
            for line in processed_path.read_text(encoding="utf-8").splitlines():
                try:
                    if json.loads(line).get("idempotency_key") == idempotency_key:
                        already_published = True
                        break
                except json.JSONDecodeError:
                    continue
        if not already_published:
            processed_entry = {
                "cluster_id": cluster_id,
                "run_id": scope["run_id"],
                "idempotency_key": idempotency_key,
                "approved": len(adj.get("approved_candidates", [])),
                "risk": adj.get("hallucination_risk", "unknown"),
                # Model fingerprint per cluster (benchmark audit 2026-07-28):
                # runner/resident export QSLEEP_DISTILL_BACKEND + QSLEEP_DISTILL_MODEL
                # (api/cli/local backends); legacy local runs fall back to QNIGHT_MODEL.
                "backend": (os.environ.get("QSLEEP_DISTILL_BACKEND")
                            or os.environ.get("QNIGHT_BACKEND") or "local"),
                "model": (os.environ.get("QSLEEP_DISTILL_MODEL")
                          or os.environ.get("QNIGHT_MODEL") or ""),
                "completed_at": time.time(),
            }
            with open(processed_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(processed_entry, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())

        mgr.release(cluster_id, status="done")
        lease_acquired = False

        try:
            qsleep_core.remove_lock(ledger_dir)
        except Exception:
            pass
        return {
            "ok": True,
            "cluster_id": cluster_id,
            "queue_path": queue_path,
            "approved": len(adj.get("approved_candidates", [])),
            "risk": adj.get("hallucination_risk", "unknown"),
        }

    except Exception as exc:
        try:
            qsleep_core.remove_lock(ledger_dir)
        except Exception:
            pass
        # Rollback lease on any error (only if acquired)
        if lease_acquired and mgr is not None and cluster_id is not None:
            try:
                mgr.rollback_pending(cluster_id)
            except Exception:
                pass
        return {"error": str(exc)}
    finally:
        if lock_written:
            try:
                qsleep_core.remove_lock(ledger_dir)
            except Exception:
                pass


def main() -> None:
    """CLI entry point.

    Usage: python kick_qsleep.py [query] [qsleep_root] [skill_dir] [queue_dir]
    """
    query = sys.argv[1] if len(sys.argv) > 1 else "machine cluster report"
    qsleep_root = sys.argv[2] if len(sys.argv) > 2 else str(_build_dir.parent)
    skill_dir = sys.argv[3] if len(sys.argv) > 3 else str(_build_dir.parent / "skills")
    queue_dir = sys.argv[4] if len(sys.argv) > 4 else str(_build_dir.parent / "queue")

    result = run_one_cluster(query, qsleep_root, skill_dir, queue_dir)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
