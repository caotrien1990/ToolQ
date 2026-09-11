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
import threading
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


def _lease_ttl_sec() -> int:
    """Acquire/renew window. Qwen qremer+qdre1 already exceeds the old 600s TTL."""
    try:
        return max(600, min(7200, int(os.environ.get("QSLEEP_LEASE_TTL_SEC") or "1800")))
    except (TypeError, ValueError):
        return 1800
def _processed_entries(path: Path):
    """Stream receipts without treating malformed legacy lines as rows."""
    try:
        with path.open("r", encoding="utf-8") as stream:
            while True:
                line = stream.readline(1024 * 1024 + 1)
                if not line:
                    break
                if len(line) > 1024 * 1024:
                    raise ValueError("processed receipt exceeds 1 MiB")
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(entry, dict):
                    yield entry
    except FileNotFoundError:
        return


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
    ledger_dir = str(Path(qsleep_root) / "ledger")
    runs_dir = str(Path(qsleep_root) / "runs")
    skill_path = Path(skill_dir)
    run_dir: Optional[Path] = None
    cluster_id: Optional[str] = None
    scope: Dict[str, Any] = {}
    mgr: Optional[LeaseManager] = None
    lease_acquired = False
    lock_written = False
    published = False
    queue_path = None
    beat_stop = None
    beat = None
    lease_lost = threading.Event()

    ALLOWED_RISK = {"low", "medium"}
    try:
        # ── (1) Gate first; GC only after admission/owner lock (N31-05) ──
        gate = qsleep_core.gate_all(ledger_dir)
        if gate.get("gate") != "ok":
            return {"skipped": gate.get("reason", "gate_blocked")}
        # single-instance guard: chi 1 QSleep chay 1 luc (chong chong cum/contention)
        if not qsleep_core.check_lock(ledger_dir)[0]:
            return {"skipped": "qsleep_already_running"}
        qsleep_core.write_lock(ledger_dir)
        lock_written = True
        try:
            qwake.reclaim_expired_leases(ledger_dir)
            qwake.gc_orphan_runs(runs_dir)
        except Exception:
            pass

        # ── (2) Fetch + scope + raw_packet + machine_report ─────────
        scope = cluster_runner.run_cluster_scope(query, ledger_dir, runs_dir)
        run_dir = Path(scope["artifacts_dir"]).parent
        cluster_id = scope["cluster_id"]
        machine_report: Dict[str, Any] = scope["machine_report"]
        self_log_ids = qsleep_core.self_log_raw_ids_from_report(machine_report)
        reported = [str(x) for x in (machine_report.get("raw_ids") or [])]
        if self_log_ids and reported and set(self_log_ids) >= set(reported):
            return {"skipped": "self_log_source", "raw_ids": self_log_ids}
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
        if not explicit_raw_retry:
            for entry in _processed_entries(processed_path):
                if entry.get("cluster_id") == cluster_id:
                    return {"skipped": "already_processed"}

        # ── (4) Acquire lease ───────────────────────────────────────
        mgr = LeaseManager(ledger_dir)
        assert mgr is not None  # pyright narrow Optional
        lease_ttl = _lease_ttl_sec()
        assert cluster_id is not None  # guaranteed by L141
        acquired = mgr.acquire(cluster_id, scope.get("run_id", ""), ttl=lease_ttl)
        if not acquired:
            return {"skipped": "lease_acquire_failed"}
        lease_acquired = True
        # DS-07 / R31-03: renew must succeed; lost lease stops publish.
        # DS-07 / R31-03: renew must succeed; lost lease stops publish.
        if not mgr.renew(cluster_id, scope.get("run_id", ""), ttl=lease_ttl):
            try:
                mgr.rollback_pending(cluster_id, run_id=scope["run_id"])
            except Exception:
                pass
            lease_acquired = False
            return {"error": "lease_renew_failed", "ok": False}

        # Heartbeat: Qwen qremer+qdre1 already exceeds the old 600s TTL.
        beat_stop = threading.Event()

        def _lease_beat() -> None:
            while not beat_stop.wait(min(120.0, lease_ttl / 3)):
                if beat_stop.is_set():
                    return
                try:
                    if not mgr.renew(cluster_id, scope["run_id"], ttl=lease_ttl):
                        lease_lost.set()
                        return
                except Exception:
                    lease_lost.set()
                    return

        beat = threading.Thread(target=_lease_beat, name="qsleep-lease-beat", daemon=True)
        beat.start()
        # Keep renewing through adjudication, staging, publication and receipt.
        meta = loop_orchestrator.loop_until_clean(
            run_dir, skill_path, should_abort=lease_lost.is_set)
        if lease_lost.is_set():
            raise RuntimeError("lease_lost")
        if meta.get("status") != "audit_clean":
            mgr.rollback_pending(cluster_id, run_id=scope["run_id"])
            lease_acquired = False
            return {"bail": meta.get("stopped_reason", "unknown")}

        # ── (6) Adjudicate ──────────────────────────────────────────
        final_candidate_path = meta.get("final_candidate")
        if not final_candidate_path:
            mgr.rollback_pending(cluster_id, run_id=scope["run_id"])
            lease_acquired = False
            return {"bail": "no_final_candidate"}

        candidate = json.loads(
            Path(final_candidate_path).read_text(encoding="utf-8")
        )
        qsleep_core.coerce_untyped_source_ids(candidate, machine_report)
        adj = adjudication_client.adjudicate(
            machine_report, candidate, base_url=base_url
        )

        risk = adj.get("hallucination_risk")
        if adj.get("ok") is not True or risk not in ALLOWED_RISK:
            mgr.rollback_pending(cluster_id, run_id=scope["run_id"])
            lease_acquired = False
            return {
                "rejected": risk if isinstance(risk, str) and risk else "adjudication_failed",
                "ok": False,
            }

        if lease_lost.is_set() or not mgr.renew(cluster_id, scope.get("run_id", ""), ttl=lease_ttl):
            try:
                mgr.rollback_pending(cluster_id, run_id=scope.get("run_id", ""))
            except Exception:
                pass
            lease_acquired = False
            return {"error": "lease_lost_before_publish", "ok": False}

        assert cluster_id is not None  # guaranteed by L141
        items = queue_builder.build_queue_items(adj, candidate, cluster_id)
        staging_path = queue_builder.write_queue_staging(
            items, queue_dir, cluster_id,
            run_id=scope.get("run_id", ""),
            generation=str(scope.get("generation") or scope.get("run_id", "")),
        )

        # ── (8) Publish while leased, receipt, THEN release ─────
        try:
            queue_path = queue_builder.publish_staged_queue(
                staging_path, queue_dir, cluster_id
            )
            published = True
        except Exception:
            queue_builder.discard_staged_queue(staging_path)
            try:
                mgr.rollback_pending(cluster_id, run_id=scope.get("run_id", ""))
            except Exception:
                pass
            lease_acquired = False
            return {"error": "queue_publish_failed", "ok": False}

        idempotency_key = "%s:%s" % (scope["run_id"], cluster_id)
        already_published = False
        for entry in _processed_entries(processed_path):
            if entry.get("idempotency_key") == idempotency_key:
                already_published = True
                break
        if not already_published:
            processed_entry = {
                "cluster_id": cluster_id,
                "run_id": scope.get("run_id", ""),
                "idempotency_key": idempotency_key,
                "approved": len(adj.get("approved_candidates", [])),
                "risk": adj.get("hallucination_risk", "unknown"),
                "backend": (os.environ.get("QSLEEP_DISTILL_BACKEND")
                            or os.environ.get("QNIGHT_BACKEND") or "local"),
                "model": (os.environ.get("QSLEEP_DISTILL_MODEL")
                          or os.environ.get("QNIGHT_MODEL") or ""),
                "completed_at": time.time(),
            }
            Path(ledger_dir).mkdir(parents=True, exist_ok=True)
            with open(processed_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(processed_entry, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
        assert mgr is not None  # guaranteed by L171-176
        released = mgr.release(cluster_id, status="done", run_id=scope.get("run_id", ""))
        lease_acquired = False
        if not released:
            # Canonical already published; leftover lease is residual, do not unpublish.
            # But a lost lease must not report success — caller must know.
            return {
                "error": "lease_release_failed",
                "cluster_id": cluster_id,
                "ok": False,
            }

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
        # DS-06: do not unlink a lock we never acquired.
        if lock_written:
            try:
                qsleep_core.remove_lock(ledger_dir)
            except Exception:
                pass
        # Preserve canonical publication and the lease for receipt repair.
        # Preserve canonical publication and the lease for receipt repair.
        if published:
            return {"ok": False, "error": "published_receipt_incomplete",
                    "detail": str(exc), "published": True, "receipt_pending": True,
                    "queue_path": queue_path, "cluster_id": cluster_id,
                    "run_id": scope.get("run_id", "")}
        # Rollback only before publication (and only if acquired).
        if lease_acquired and mgr is not None and cluster_id is not None:
            try:
                mgr.rollback_pending(cluster_id, run_id=scope.get("run_id", ""))
            except Exception:
                pass
        return {"ok": False, "error": str(exc)}
    finally:
        if beat_stop is not None:
            beat_stop.set()
        if beat is not None:
            beat.join(timeout=1.0)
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
