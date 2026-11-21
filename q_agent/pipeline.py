"""Distill-to-index resident pipeline (spec 7, 9).

Flow: select eligible raw turns -> immutable snapshot -> lease -> LTNAI
distill -> parse/schema/grounding validation -> stage (own DB) -> atomic
canonical commit (small batch) -> lexical index -> vector index (or
partial/index_pending) -> lineage verification.

Safety:
- Provider output NEVER writes canonical tables directly; staging first.
- Canonical writes require allow_live=True OR a db_path explicitly marked as
  a clone. The default refuses the live librarian.db (live canary is a
  separately approved, guarded phase — spec 21).
- The DB-level UNIQUE(raw_turn_id, point) plus job idempotency keys make
  retries duplicate-free.
"""
from __future__ import annotations

import concurrent.futures
import datetime
import hashlib
import json
import logging
import re
import sqlite3
import sys
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable

from . import jobs as J
from .errors import QAgentError, redact
from .provider import ProviderService

# S24 (D2-10, D-S24-1): the shared control-character set lives in bin/
# (clm_text_integrity, a stdlib-only leaf — no cycle possible). q_agent
# runs standalone with bin/ off sys.path, so resolve it with an explicit
# __file__-derived guard (the fallback.py / watcher guard pattern). No
# local definition: the S1 tripwire owns the set; import it, don't copy it.
_BIN_DIR = str(Path(__file__).resolve().parent.parent / "bin")
if _BIN_DIR not in sys.path:
    sys.path.insert(0, _BIN_DIR)
from clm_text_integrity import CONTROL_CHARS  # noqa: E402
PROMPT_VERSION = "qagent-distill-v1"
MAX_POINTS_PER_TURN = 6
MAX_ATTEMPTS = 3
PROVIDER_TIMEOUT_SEC = 120  # configurable: max seconds to wait for provider.generate()
_PROVIDER_SLOT_NAME = "prov-gen"

_log = logging.getLogger(__name__)

_DISTILL_SYS = (
    "Bạn là bộ chưng cất trí nhớ. Nhận các RAW TURN đánh số theo raw_turn_id, "
    "trích xuất các điểm kiến thức bền vững (quyết định, sự kiện, quy tắc, cấu hình). "
    "TRẢ VỀ DUY NHẤT một JSON object dạng "
    '{"points":[{"raw_turn_id":<int>,"subject":"...","subtopic":"...","point":"...",'
    '"evidence_snippet":"...","confidence":0.0-1.0,"tags":["..."]}]} . '
    "evidence_snippet PHẢI là trích đoạn nguyên văn ngắn (<=200 ký tự) từ đúng raw turn đó. "
    "Không markdown, không giải thích ngoài JSON. Bỏ qua small-talk; không bịa.")


def _utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def _norm(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "")).strip().lower()


def _byte_reason(field: str, value: str) -> str | None:
    """Byte-failure reason for one parsed field, or None when clean.

    S24 (D2-10, D-S24-4): the two byte predicates mirror
    ``validate_text_integrity`` exactly — NUL distinguished from the other
    CONTROL_CHARS. Tab/LF/CR are not in CONTROL_CHARS and pass.
    """
    if "\x00" in value:
        return f"nul_byte_present:{field}"
    if any(ch in CONTROL_CHARS and ch != "\x00" for ch in value):
        return f"control_char_present:{field}"
    return None


@contextmanager
def _cx(db_path: str | Path):
    conn = sqlite3.connect(str(db_path), timeout=60)
    conn.row_factory = sqlite3.Row
    # One SQLite busy handler: PRAGMA replaces connect(timeout), not a second wall.
    conn.execute("PRAGMA busy_timeout=60000")
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError as exc:
        if "lock" not in str(exc).casefold() and "busy" not in str(exc).casefold():
            raise
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


class LivePathGuard(QAgentError):
    def __init__(self, db_path: str):
        super().__init__("STATE_CONFLICT",
                         "refusing canonical writes to a non-clone database without "
                         "allow_live=True (live canary requires explicit approval)",
                         details={"db_path": db_path})


class DistillPipeline:
    # One shared slot. ThreadPoolExecutor cannot hard-cancel an already-running
    # future; cancel_futures=True only drops queued work. A per-call executor
    # therefore stacked leftover `prov-gen_*` threads on every timeout retry.
    # This class-level executor bounds leftover provider work to 1 thread.
    # The Event is a cooperative flag only — generate() that never polls it
    # still runs to completion; we just refuse to spawn a second named thread.
    _provider_executor = None
    _provider_executor_lock = threading.Lock()
    _provider_cancel = threading.Event()
    _provider_busy = False

    @classmethod
    def _shared_provider_executor(cls):
        with cls._provider_executor_lock:
            if cls._provider_executor is None:
                cls._provider_executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix=_PROVIDER_SLOT_NAME)
            return cls._provider_executor

    def __init__(self, *, db_path: str | Path, provider: ProviderService,
                 job_store: J.JobStore, staging_store: "StagingStore | None" = None,
                 vector_indexer: Callable[[sqlite3.Connection, int], dict[str, Any]] | None = None,
                 allow_live: bool = False, worker_id: str = "q-agent-resident"):
        self.db_path = Path(db_path)
        self.provider = provider
        self.jobs = job_store
        self.staging = staging_store or StagingStore(job_store.db_path)
        self.vector_indexer = vector_indexer
        self.allow_live = bool(allow_live)
        self.worker_id = worker_id
        looks_clone = "clone" in self.db_path.name.lower() \
            or "clone" in str(self.db_path.parent).lower()
        if not self.allow_live and not looks_clone:
            raise LivePathGuard(str(self.db_path))

    # ---- timeout-safe provider wrapper ------------------------------------
    def _generate_with_timeout(self, messages: list[dict[str, Any]],
                                *, max_tokens: int = 1024,
                                temperature: float = 0.3) -> dict[str, Any]:
        """Run provider.generate() with a wall-clock timeout.

        HONEST LIMIT: Python threads cannot be hard-killed. This wrapper
        unblocks the caller after PROVIDER_TIMEOUT_SEC and sets
        DistillPipeline._provider_cancel so a cooperative generate() can
        abort. Leftover work is bounded to ONE named `prov-gen` thread
        because we reuse a class-level ThreadPoolExecutor(max_workers=1).
        A later call must NOT Event.clear() while that leftover generate
        is still in-flight, and must not queue another generate.
        Timed-out futures are cancelled so they leave the executor queue.
        """
        from .errors import PROVIDER_TIMEOUT  # local import to avoid circular
        timeout = PROVIDER_TIMEOUT_SEC
        box: dict[str, Any] = {}

        def _run() -> None:
            try:
                if DistillPipeline._provider_cancel.is_set():
                    return
                try:
                    box["ok"] = self.provider.generate(
                        messages, max_tokens=max_tokens, temperature=temperature)
                except BaseException as exc:
                    box["err"] = exc
            finally:
                DistillPipeline._provider_busy = False

        with DistillPipeline._provider_executor_lock:
            if DistillPipeline._provider_busy:
                raise QAgentError(
                    PROVIDER_TIMEOUT,
                    "provider.generate() still running from a prior timeout "
                    "(shared slot busy; refuse rather than queue)")
            DistillPipeline._provider_busy = True
            DistillPipeline._provider_cancel.clear()
        future = self._shared_provider_executor().submit(_run)
        try:
            future.result(timeout=timeout)
        except TimeoutError:
            DistillPipeline._provider_cancel.set()
            future.cancel()
            _log.warning(
                "provider.generate() timed out after %ds — leftover work stays "
                "on the single shared prov-gen slot (cannot hard-cancel)", timeout)
            raise QAgentError(
                PROVIDER_TIMEOUT,
                f"provider.generate() exceeded {timeout}s timeout") from None
        if "err" in box:
            raise box["err"]
        return box["ok"]

    # ---- 1. eligibility (spec 7.2) ----------------------------------------
    def select_eligible(self, batch_size: int = 5) -> list[dict[str, Any]]:
        """Raw turns whose lineage is absent. Never re-selects canonical-complete rows."""
        with _cx(self.db_path) as conn:
            rows = conn.execute(
                "SELECT rt.id, rt.writer, rt.session_id, rt.project, rt.source_path,"
                " rt.source_line_start, rt.source_line_end, rt.user_prompt,"
                " rt.assistant_response, rt.content_hash"
                " FROM raw_turns rt"
                " WHERE COALESCE(rt.status,'') != 'quarantined'"
                " AND NOT EXISTS (SELECT 1 FROM distilled_points dp"
                "                 WHERE dp.raw_turn_id = rt.id AND dp.deleted_at IS NULL)"
                " ORDER BY rt.id LIMIT ?", (int(batch_size),)).fetchall()
        return [dict(r) for r in rows]

    @staticmethod
    def snapshot(turns: list[dict[str, Any]]) -> tuple[list[int], str]:
        ids = [int(t["id"]) for t in turns]
        basis = json.dumps([[t["id"], t["content_hash"]] for t in turns],
                           sort_keys=True, separators=(",", ":"))
        return ids, hashlib.sha256(basis.encode("utf-8")).hexdigest()

    # ---- 2. distill ---------------------------------------------------------
    @staticmethod
    def _distill_user_prompt(turns: list[dict[str, Any]]) -> str:
        blocks = []
        for t in turns:
            user = (t["user_prompt"] or "")[:1500]
            asst = (t["assistant_response"] or "")[:2500]
            blocks.append(f"### raw_turn_id={t['id']}\nUSER: {user}\nASSISTANT: {asst}")
        return "\n\n".join(blocks)

    # ---- 3. validation (spec 7.3) -------------------------------------------
    @staticmethod
    def validate_output(raw_text: str, turns: list[dict[str, Any]]) -> dict[str, Any]:
        """JSON -> schema -> grounding. Returns points or a quarantine reason."""
        try:
            data = json.loads(raw_text)
        except ValueError as exc:
            return {"ok": False, "reason": f"invalid JSON: {redact(str(exc), 120)}"}
        points = data.get("points") if isinstance(data, dict) else None
        if not isinstance(points, list):
            return {"ok": False, "reason": "missing points[] list"}
        by_id = {int(t["id"]): t for t in turns}
        norm_cache = {tid: _norm((t["user_prompt"] or "") + " " + (t["assistant_response"] or ""))
                      for tid, t in by_id.items()}
        valid: list[dict[str, Any]] = []
        per_turn: dict[int, int] = {}
        for i, p in enumerate(points):
            if not isinstance(p, dict):
                return {"ok": False, "reason": f"points[{i}] not an object"}
            try:
                raw_tid = p.get("raw_turn_id")
                if raw_tid is None:
                    raise ValueError("raw_turn_id missing")
                tid = int(raw_tid)
                subject = str(p.get("subject") or "").strip()
                point = str(p.get("point") or "").strip()
                snippet = str(p.get("evidence_snippet") or "").strip()
                confidence = float(p.get("confidence", 0.5))
                subtopic = str(p.get("subtopic") or "").strip()
                _tags = p.get("tags")
                tags = [str(x) for x in (_tags if isinstance(_tags, list) else []) if str(x).strip()][:8]
            except (TypeError, ValueError):
                return {"ok": False, "reason": f"points[{i}] field types invalid"}
            # S24 (D2-10): byte check over the PARSED fields (D-S24-2: placed
            # here, before grounding/length checks, so a byte failure
            # surfaces the byte reason). Bare <code>:<field> (D-S24-5).
            for _field, _value in (("subject", subject), ("point", point),
                                   ("evidence_snippet", snippet),
                                   ("subtopic", subtopic)):
                _byte_failure = _byte_reason(_field, _value)
                if _byte_failure is not None:
                    return {"ok": False, "reason": _byte_failure}
            for _tag in tags:
                _byte_failure = _byte_reason("tags", _tag)
                if _byte_failure is not None:
                    return {"ok": False, "reason": _byte_failure}
            if tid not in by_id:
                return {"ok": False,
                        "reason": f"points[{i}] ungrounded raw_turn_id {tid} (not in snapshot)"}
            if not subject or not point or len(point) < 8:
                return {"ok": False, "reason": f"points[{i}] empty subject/point"}
            if len(point) > 600 or len(snippet) > 300:
                return {"ok": False, "reason": f"points[{i}] over length bounds"}
            if not (0.0 <= confidence <= 1.0):
                return {"ok": False, "reason": f"points[{i}] confidence out of range"}
            if snippet and _norm(snippet) not in norm_cache[tid]:
                return {"ok": False,
                        "reason": f"points[{i}] evidence_snippet not found in raw turn {tid}"}
            per_turn[tid] = per_turn.get(tid, 0) + 1
            if per_turn[tid] > MAX_POINTS_PER_TURN:
                return {"ok": False, "reason": f"too many points for raw turn {tid}"}
            valid.append({"raw_turn_id": tid, "subject": subject[:120],
                          "subtopic": subtopic[:120], "point": point,
                          "evidence_snippet": snippet, "confidence": confidence,
                          "tags": tags})
        if not valid:
            return {"ok": False, "reason": "zero valid points"}
        return {"ok": True, "points": valid}

    # ---- 4. commit (spec 7.3: small atomic batch) ---------------------------
    def commit_staged(self, job_id: str, staged: list[dict[str, Any]],
                      turns: list[dict[str, Any]]) -> dict[str, Any]:
        by_id = {int(t["id"]): t for t in turns}
        now = _utc_now()
        inserted_points: list[int] = []
        inserted_chunks: list[int] = []
        with _cx(self.db_path) as conn:  # one transaction = atomic batch
            for p in staged:
                turn = by_id[p["raw_turn_id"]]
                cur = conn.execute(
                    "INSERT OR IGNORE INTO distilled_points"
                    " (raw_turn_id, subject, subtopic, point, point_type, confidence,"
                    "  evidence_snippet, verify_status, rag_indexed, created_at, tags)"
                    " VALUES (?,?,?,?, 'candidate', ?, ?, 'pending', 0, ?, ?)",
                    (p["raw_turn_id"], p["subject"], p["subtopic"], p["point"],
                     p["confidence"], p["evidence_snippet"], now,
                     json.dumps(p["tags"], ensure_ascii=False)))
                if cur.rowcount == 0:
                    continue  # UNIQUE(raw_turn_id, point): retry-safe, no duplicate
                point_id = cur.lastrowid
                if point_id is None:
                    continue
                inserted_points.append(point_id)
                chunk_text = f"{p['subject']}: {p['point']}"
                if p["evidence_snippet"]:
                    chunk_text += f" — {p['evidence_snippet']}"
                cur2 = conn.execute(
                    "INSERT INTO rag_chunks (point_id, raw_turn_id, writer, session_id,"
                    " project, subject, subtopic, chunk_text, tags_json, source_path,"
                    " source_line_start, source_line_end, token_estimate, created_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (point_id, p["raw_turn_id"], turn["writer"], turn["session_id"],
                     turn["project"], p["subject"], p["subtopic"], chunk_text,
                     json.dumps(p["tags"], ensure_ascii=False), turn["source_path"],
                     turn["source_line_start"], turn["source_line_end"],
                     max(1, len(chunk_text) // 4), now))
                chunk_id = cur2.lastrowid
                if chunk_id is None:
                    raise RuntimeError("rag_chunks insert returned no lastrowid")
                inserted_chunks.append(int(chunk_id))
                conn.execute(
                    "INSERT INTO rag_chunks_fts(rowid, chunk_text, subject, subtopic, tags)"
                    " VALUES (?,?,?,?,?)",
                    (chunk_id, chunk_text, p["subject"], p["subtopic"],
                     json.dumps(p["tags"], ensure_ascii=False)))
                conn.execute("UPDATE distilled_points SET rag_indexed=1 WHERE id=?",
                             (point_id,))
        output_hash = hashlib.sha256(json.dumps(
            {"points": inserted_points, "chunks": inserted_chunks},
            sort_keys=True).encode()).hexdigest()
        return {"point_ids": inserted_points, "chunk_ids": inserted_chunks,
                "output_hash": output_hash}

    # ---- 5. vector index -----------------------------------------------------
    def index_vectors(self, chunk_ids: list[int]) -> dict[str, Any]:
        if not chunk_ids:
            return {"indexed": 0, "pending": 0, "skipped": True}
        if self.vector_indexer is None:
            return {"indexed": 0, "pending": len(chunk_ids), "skipped": True,
                    "note": "no vector indexer wired; chunks stay lexical-only (index_pending)"}
        try:
            with _cx(self.db_path) as conn:
                stats = self.vector_indexer(conn, len(chunk_ids))
            return {"indexed": int(stats.get("indexed", 0)) if isinstance(stats, dict) else 0,
                    "pending": 0, "skipped": False}
        except Exception as exc:
            return {"indexed": 0, "pending": len(chunk_ids), "skipped": False,
                    "error": redact(str(exc), 200)}

    # ---- 6. lineage verification (spec 7.1 tail) ------------------------------
    def verify_lineage(self, turns: list[dict[str, Any]],
                       commit: dict[str, Any]) -> dict[str, Any]:
        ids = [int(t["id"]) for t in turns]
        ph = ",".join("?" * len(ids))
        with _cx(self.db_path) as conn:
            covered = {int(r[0]) for r in conn.execute(
                "SELECT DISTINCT raw_turn_id FROM distilled_points"
                f" WHERE raw_turn_id IN ({ph}) AND deleted_at IS NULL", ids)}
            orphan_chunks = conn.execute(
                "SELECT COUNT(*) FROM rag_chunks rc LEFT JOIN distilled_points dp"
                " ON dp.id=rc.point_id WHERE rc.deleted_at IS NULL AND dp.id IS NULL"
            ).fetchone()[0]
            dup_points = conn.execute(
                "SELECT COUNT(*) FROM (SELECT raw_turn_id, point, COUNT(*) c"
                " FROM distilled_points WHERE deleted_at IS NULL"
                " GROUP BY raw_turn_id, point HAVING c > 1)").fetchone()[0]
        uncovered = [i for i in ids if i not in covered]
        return {"covered": len(covered), "uncovered_ids": uncovered,
                "new_orphan_chunks": int(orphan_chunks),
                "duplicate_points": int(dup_points),
                "ok": not uncovered and orphan_chunks == 0 and dup_points == 0}

    # ---- orchestration ---------------------------------------------------------
    def run_batch(self, batch_size: int = 5) -> dict[str, Any]:
        turns = self.select_eligible(batch_size)
        if not turns:
            return {"result": "idle", "reason": "no eligible raw turns"}
        ids, input_hash = self.snapshot(turns)
        cfg = self.provider.config_store.load()
        # FixQ-2614 (ISSUE-12): record the provider actually configured for this
        # run. The literal "ltnai" was written even when the effective route was
        # something else, so job lineage could not prove which provider produced
        # a point — and provider_id has been a real config field all along.
        job = self.jobs.submit(kind="distill",
                               idempotency_key=f"distill:{input_hash[:32]}",
                               input_ids=ids,
                               input_hash=input_hash,
                               provider=str(cfg.get("provider_id") or "unknown"),
                               model=cfg.get("model", ""),
                               prompt_version=PROMPT_VERSION)
        job_id = job["id"]
        if job.get("idempotent_replay") and job["status"] in ("completed", "quarantined"):
            return {"result": "replay", "job": job}
        self.jobs.acquire_lease(job_id, self.worker_id, ttl_sec=600)
        if job["status"] == J.RETRY_WAIT:
            job = self.jobs.transition(job_id, J.QUEUED, attempt_note="retry resume")
        if job["status"] != J.QUEUED:
            return {"result": "busy", "job_status": job["status"]}
        job = self.jobs.transition(job_id, J.RUNNING, checkpoint={"stage": "distill"})

        try:
            gen = self._generate_with_timeout(
                [{"role": "system", "content": _DISTILL_SYS},
                 {"role": "user", "content": self._distill_user_prompt(turns)}],
                max_tokens=2000, temperature=0.1)
        except QAgentError as exc:
            attempts = len(self.jobs.get(job_id)["attempts"])
            target = J.FAILED if attempts >= MAX_ATTEMPTS else J.RETRY_WAIT
            self.jobs.transition(job_id, target,
                                 attempt_note=f"provider {exc.code}: {exc.message[:120]}",
                                 terminal_reason=exc.code if target == J.FAILED else "")
            return {"result": "provider_error", "code": exc.code, "job_id": job_id,
                    "job_status": target}

        self.jobs.transition(job_id, J.VALIDATING, checkpoint={"stage": "validate"})
        verdict = self.validate_output(gen["content"], turns)
        if not verdict["ok"]:
            self.jobs.transition(job_id, J.QUARANTINED,
                                 attempt_note=f"quarantine: {verdict['reason'][:150]}",
                                 terminal_reason="invalid_model_output")
            return {"result": "quarantined", "reason": verdict["reason"], "job_id": job_id}

        staged_rows = verdict["points"]
        self.staging.stage(job_id, staged_rows)
        self.jobs.transition(job_id, J.STAGED,
                             checkpoint={"staged_points": len(staged_rows)})

        self.jobs.transition(job_id, J.COMMITTING, checkpoint={"stage": "commit"})
        commit = self.commit_staged(job_id, staged_rows, turns)
        self.jobs.transition(job_id, J.INDEXING,
                             checkpoint={"committed_points": len(commit["point_ids"]),
                                         "committed_chunks": len(commit["chunk_ids"])},
                             output_hashes=[commit["output_hash"]],
                             canonical_ids=commit["point_ids"])

        vec = self.index_vectors(commit["chunk_ids"])
        if vec.get("pending"):
            self.jobs.transition(job_id, J.INDEX_PENDING,
                                 checkpoint={"vector": vec},
                                 attempt_note="vector indexing deferred")
            lineage = self.verify_lineage(turns, commit)
            return {"result": "partial/index_pending", "job_id": job_id,
                    "commit": commit, "vector": vec, "lineage": lineage}

        self.jobs.transition(job_id, J.VERIFYING, checkpoint={"vector": vec})
        lineage = self.verify_lineage(turns, commit)
        if not lineage["ok"]:
            self.jobs.transition(job_id, J.FAILED,
                                 attempt_note=f"lineage verification failed: {lineage}",
                                 terminal_reason="lineage_verification_failed")
            return {"result": "lineage_failed", "job_id": job_id, "lineage": lineage}
        self.jobs.transition(job_id, J.COMPLETED,
                             checkpoint={"lineage": lineage},
                             index_version=f"lex+vec:{_utc_now()}")
        return {"result": "completed", "job_id": job_id,
                "commit": commit, "vector": vec, "lineage": lineage}


class StagingStore:
    """Staged candidate rows live in q_agent's own DB, never librarian.db."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        with _cx(self.db_path) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS staged_points ("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " job_id TEXT NOT NULL,"
                " raw_turn_id INTEGER NOT NULL,"
                " subject TEXT NOT NULL, subtopic TEXT,"
                " point TEXT NOT NULL, evidence_snippet TEXT,"
                " confidence REAL NOT NULL, tags_json TEXT NOT NULL,"
                " created_at TEXT NOT NULL)")

    def stage(self, job_id: str, points: list[dict[str, Any]]) -> int:
        now = _utc_now()
        with _cx(self.db_path) as conn:
            conn.execute("DELETE FROM staged_points WHERE job_id=?", (job_id,))
            for p in points:
                conn.execute(
                    "INSERT INTO staged_points (job_id, raw_turn_id, subject, subtopic,"
                    " point, evidence_snippet, confidence, tags_json, created_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?)",
                    (job_id, p["raw_turn_id"], p["subject"], p["subtopic"], p["point"],
                     p["evidence_snippet"], p["confidence"],
                     json.dumps(p["tags"], ensure_ascii=False), now))
        return len(points)

    def staged_for(self, job_id: str) -> list[dict[str, Any]]:
        with _cx(self.db_path) as conn:
            rows = conn.execute("SELECT * FROM staged_points WHERE job_id=?",
                                (job_id,)).fetchall()
        return [dict(r) for r in rows]
