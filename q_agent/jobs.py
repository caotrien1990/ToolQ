"""Durable resident job engine (spec 7.2, 9).

SQLite-backed (own DB, never librarian.db): jobs carry an idempotency key,
immutable input snapshot hash, stage checkpoints, attempt history, leases and
a server-validated transition table. Retrying the same logical job never
creates a second job row; stale state versions conflict without mutation.
"""
from __future__ import annotations

import datetime
import json
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .errors import NOT_FOUND, QAgentError, STATE_CONFLICT, VALIDATION_FAILED

# ---- states (spec 9) -----------------------------------------------------
QUEUED = "queued"
RUNNING = "running"
VALIDATING = "validating"
STAGED = "staged"
COMMITTING = "committing"
INDEXING = "indexing"
VERIFYING = "verifying"
COMPLETED = "completed"
RETRY_WAIT = "retry_wait"
FAILED = "failed"
CANCELLED = "cancelled"
INDEX_PENDING = "partial/index_pending"
APPROVAL_REQUIRED = "approval_required"
QUARANTINED = "quarantined"

TERMINAL = {COMPLETED, FAILED, CANCELLED}

TRANSITIONS: dict[str, set[str]] = {
    QUEUED: {RUNNING, CANCELLED, APPROVAL_REQUIRED},
    RUNNING: {VALIDATING, RETRY_WAIT, FAILED, CANCELLED},
    VALIDATING: {STAGED, QUARANTINED, RETRY_WAIT, FAILED, CANCELLED},
    STAGED: {COMMITTING, FAILED, CANCELLED},
    # retry_wait from committing exists only for expired-lease recovery; the
    # worker must reconcile staged-vs-committed via checkpoints before rerun.
    COMMITTING: {INDEXING, INDEX_PENDING, RETRY_WAIT, FAILED},
    INDEXING: {VERIFYING, INDEX_PENDING, RETRY_WAIT, FAILED},
    VERIFYING: {COMPLETED, RETRY_WAIT, FAILED},
    RETRY_WAIT: {QUEUED, CANCELLED, FAILED},
    INDEX_PENDING: {INDEXING, CANCELLED, FAILED},
    APPROVAL_REQUIRED: {QUEUED, CANCELLED},
    QUARANTINED: {APPROVAL_REQUIRED, CANCELLED},
    COMPLETED: set(),
    FAILED: set(),
    CANCELLED: set(),
}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    state_version INTEGER NOT NULL DEFAULT 1,
    input_ids TEXT NOT NULL DEFAULT '[]',
    input_hash TEXT NOT NULL DEFAULT '',
    provider TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    prompt_version TEXT NOT NULL DEFAULT '',
    checkpoints TEXT NOT NULL DEFAULT '{}',
    attempts TEXT NOT NULL DEFAULT '[]',
    output_hashes TEXT NOT NULL DEFAULT '[]',
    canonical_ids TEXT NOT NULL DEFAULT '[]',
    index_version TEXT NOT NULL DEFAULT '',
    terminal_reason TEXT NOT NULL DEFAULT '',
    lease_owner TEXT NOT NULL DEFAULT '',
    lease_expires_utc TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE TABLE IF NOT EXISTS guard_tokens (
    token_hash TEXT PRIMARY KEY,
    plan_hash TEXT NOT NULL,
    action TEXT NOT NULL,
    expected_state_version INTEGER NOT NULL,
    expires_utc TEXT NOT NULL,
    used INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
"""


def _utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _iso(dt: datetime.datetime) -> str:
    return dt.isoformat(timespec="seconds")


def _parse_lease_expires(expires: str, now: datetime.datetime) -> datetime.datetime:
    """Naive ISO is UTC. TypeError on naive-vs-aware must not crash acquire."""
    try:
        exp_dt = datetime.datetime.fromisoformat(expires)
    except ValueError:
        return now
    if exp_dt.tzinfo is None:
        return exp_dt.replace(tzinfo=datetime.timezone.utc)
    return exp_dt.astimezone(datetime.timezone.utc)


class JobStore:
    def __init__(self, home: str | Path):
        self.db_path = Path(home) / "state" / "qagent_state.db"
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        with self._cx() as conn:
            conn.executescript(_SCHEMA)
            conn.execute("PRAGMA user_version=1")

    @contextmanager
    def _cx(self):
        """Commit-and-CLOSE connection scope. sqlite3's own context manager
        never closes, which leaks Windows file locks on the db."""
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        # Fix-S 2026-08-21: 5000 la muc rieng cua q_agent, thap hon chuan F021
        # 30000 o clm_lib/store.py. Mot phase qnight giu write-lock >5s la
        # binh thuong, nen job store bo cuoc truoc khi phase kia xong. timeout
        # cua connect() cung phai >= busy_timeout, khong thi 10s cat truoc.
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        job = dict(row)
        for field in ("input_ids", "checkpoints", "attempts", "output_hashes", "canonical_ids"):
            try:
                job[field] = json.loads(job.get(field) or "null") or ([] if field != "checkpoints" else {})
            except ValueError:
                pass
        return job

    # ---- submit / read ---------------------------------------------------
    def submit(self, *, kind: str, idempotency_key: str, input_ids: list[Any],
               input_hash: str, provider: str = "", model: str = "",
               prompt_version: str = "") -> dict[str, Any]:
        """Idempotent: an existing idempotency_key returns the original job.

        Two JobStore instances can both miss the pre-insert SELECT
        (per-instance _lock is not shared). INSERT ON CONFLICT
        absorbs the Unique race; the loser closes this snapshot
        and reselects the original row (WAL isolation).
        """
        if not idempotency_key:
            raise QAgentError(VALIDATION_FAILED, "idempotency_key is required")
        now = _iso(_utc_now())
        job_id = uuid.uuid4().hex
        inserted = False
        with self._lock, self._cx() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE idempotency_key=?",
                               (idempotency_key,)).fetchone()
            if row:
                job = self._row_to_dict(row)
                job["idempotent_replay"] = True
                return job
            try:
                cur = conn.execute(
                    "INSERT INTO jobs (id, idempotency_key, kind, status, input_ids, input_hash,"
                    " provider, model, prompt_version, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?)"
                    " ON CONFLICT(idempotency_key) DO NOTHING",
                    (job_id, idempotency_key, kind, QUEUED, json.dumps(list(input_ids)),
                     input_hash, provider, model, prompt_version, now, now))
            except sqlite3.IntegrityError:
                inserted = False
            else:
                inserted = cur.rowcount == 1
            if inserted:
                row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                job = self._row_to_dict(row)
                job["idempotent_replay"] = False
                return job
        # New snapshot: same-txn reselect can miss the winner under WAL.
        with self._cx() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE idempotency_key=?",
                               (idempotency_key,)).fetchone()
        if not row:
            raise QAgentError(STATE_CONFLICT,
                              "idempotency_key conflict without original job")
        job = self._row_to_dict(row)
        job["idempotent_replay"] = True
        return job

    def get(self, job_id: str) -> dict[str, Any]:
        with self._cx() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise QAgentError(NOT_FOUND, f"job {job_id} not found")
        return self._row_to_dict(row)

    def list(self, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 500))
        with self._cx() as conn:
            if status:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE status=? ORDER BY updated_at DESC LIMIT ?",
                    (status, limit)).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM jobs ORDER BY updated_at DESC LIMIT ?", (limit,)).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def backlog(self) -> dict[str, int]:
        with self._cx() as conn:
            rows = conn.execute("SELECT status, COUNT(*) c FROM jobs GROUP BY status").fetchall()
        return {r["status"]: r["c"] for r in rows}

    # ---- transitions -----------------------------------------------------
    def transition(self, job_id: str, new_status: str, *,
                   expected_state_version: int | None = None,
                   checkpoint: dict[str, Any] | None = None,
                   attempt_note: str = "", terminal_reason: str = "",
                   output_hashes: list[str] | None = None,
                   canonical_ids: list[Any] | None = None,
                   index_version: str | None = None) -> dict[str, Any]:
        """Server-side validated transition; stale versions conflict, no mutation.

        N31-04: version check + UPDATE must be one CAS write
        (WHERE id=? AND state_version=?). Two JobStore instances can both
        pass the Python compare; only rowcount=1 commits the bump,
        checkpoint and event in the same transaction.
        """
        if new_status not in TRANSITIONS:
            raise QAgentError(VALIDATION_FAILED, f"unknown status: {new_status}")
        with self._lock, self._cx() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise QAgentError(NOT_FOUND, f"job {job_id} not found")
            cur = row["status"]
            current_version = int(row["state_version"])
            if expected_state_version is not None \
                    and int(expected_state_version) != current_version:
                raise QAgentError(STATE_CONFLICT,
                                  f"stale state_version {expected_state_version} "
                                  f"(current {current_version})",
                                  details={"current_status": cur,
                                           "current_state_version": current_version})
            cas_version = (int(expected_state_version)
                           if expected_state_version is not None
                           else current_version)
            if new_status not in TRANSITIONS[cur]:
                raise QAgentError(STATE_CONFLICT,
                                  f"illegal transition {cur} -> {new_status}",
                                  details={"legal": sorted(TRANSITIONS[cur])})
            checkpoints = json.loads(row["checkpoints"] or "{}")
            if checkpoint:
                checkpoints.update(checkpoint)
            attempts = json.loads(row["attempts"] or "[]")
            if attempt_note:
                attempts.append({"at": _iso(_utc_now()), "to": new_status, "note": attempt_note})
            fields = {
                "status": new_status,
                "state_version": cas_version + 1,
                "checkpoints": json.dumps(checkpoints),
                "attempts": json.dumps(attempts),
                "updated_at": _iso(_utc_now()),
            }
            if terminal_reason and new_status in TERMINAL | {QUARANTINED}:
                fields["terminal_reason"] = terminal_reason
            if output_hashes is not None:
                fields["output_hashes"] = json.dumps(list(output_hashes))
            if canonical_ids is not None:
                fields["canonical_ids"] = json.dumps(list(canonical_ids))
            if index_version is not None:
                fields["index_version"] = index_version
            if new_status in TERMINAL:
                fields["lease_owner"] = ""
                fields["lease_expires_utc"] = ""
            sets = ", ".join(f"{k}=?" for k in fields)
            cur_ex = conn.execute(
                f"UPDATE jobs SET {sets} WHERE id=? AND state_version=?",
                (*fields.values(), job_id, cas_version),
            )
            if cur_ex.rowcount != 1:
                latest = conn.execute(
                    "SELECT status, state_version FROM jobs WHERE id=?", (job_id,)
                ).fetchone()
                latest_status = latest["status"] if latest else cur
                latest_version = latest["state_version"] if latest else current_version
                raise QAgentError(
                    STATE_CONFLICT,
                    f"stale state_version {cas_version} (current {latest_version})",
                    details={"current_status": latest_status,
                             "current_state_version": latest_version},
                )
            # read back on the SAME connection: the update is not committed yet
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            return self._row_to_dict(row)

    # ---- leases (spec 9) ---------------------------------------------------
    def acquire_lease(self, job_id: str, owner: str, ttl_sec: int = 300) -> dict[str, Any]:
        """CAS lease: one winner across JobStore instances (N31-03).

        UPDATE ... WHERE id=? AND (lease free / same owner / expired);
        rowcount=1 is success. Owner/expiry come from that commit.
        Sequential foreign-owner still denied.
        """
        now = _utc_now()
        now_iso = _iso(now)
        new_exp = _iso(now + datetime.timedelta(seconds=int(ttl_sec)))
        with self._lock, self._cx() as conn:
            exists = conn.execute(
                "SELECT id FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if not exists:
                raise QAgentError(NOT_FOUND, f"job {job_id} not found")
            cur_ex = conn.execute(
                "UPDATE jobs SET lease_owner=?, lease_expires_utc=?, updated_at=?"
                " WHERE id=? AND ("
                " lease_owner IS NULL OR lease_owner='' OR lease_owner=?"
                " OR lease_expires_utc IS NULL OR lease_expires_utc=''"
                " OR lease_expires_utc <= ?)"
                " RETURNING *",
                (owner, new_exp, now_iso, job_id, owner, now_iso),
            )
            row = cur_ex.fetchone()
            if cur_ex.rowcount != 1 or row is None:
                held = conn.execute(
                    "SELECT lease_owner, lease_expires_utc FROM jobs WHERE id=?",
                    (job_id,),
                ).fetchone()
                holder = (held["lease_owner"] if held else "") or "unknown"
                expires = (held["lease_expires_utc"] if held else "") or ""
                raise QAgentError(
                    STATE_CONFLICT,
                    f"lease held by {holder} until {expires}",
                    details={"lease_owner": holder},
                )
            return self._row_to_dict(row)

    def heartbeat(self, job_id: str, owner: str, ttl_sec: int = 300) -> dict[str, Any]:
        job = self.get(job_id)
        if job["lease_owner"] != owner:
            raise QAgentError(STATE_CONFLICT, f"lease not held by {owner}")
        return self.acquire_lease(job_id, owner, ttl_sec)

    def recover_expired_leases(self) -> list[str]:
        """Startup recovery: expired-lease running-family jobs go back to a
        safe durable state (retry_wait) so a fresh worker can resume.

        FIX-JC1 residual 2026-08-28: lease-clear AND status transition MUST
        happen in the same UPDATE. The prior version committed a lease-clear
        first, then called transition() outside that transaction. A crash
        after commit left status=running with empty lease fields; the next
        startup query requires lease_owner != '' so the job was stuck forever.
        attempt_note is a second-pass write and may be lost; status is not.
        """
        recovered: list[str] = []
        now = _utc_now()
        now_iso = _iso(now)
        running_family = (RUNNING, VALIDATING, COMMITTING, INDEXING, VERIFYING)
        with self._lock, self._cx() as conn:
            rows = conn.execute(
                "UPDATE jobs SET lease_owner='', lease_expires_utc='',"
                " state_version=state_version + CASE WHEN status IN (?,?,?,?,?)"
                "                                    THEN 1 ELSE 0 END,"
                " status=CASE WHEN status IN (?,?,?,?,?)"
                "             THEN ? ELSE status END,"
                " updated_at=?"
                " WHERE lease_owner != '' AND lease_expires_utc != ''"
                " AND lease_expires_utc < ?"
                " RETURNING id, status",
                (*running_family, *running_family, RETRY_WAIT, now_iso, now_iso),
            ).fetchall()
            # _cx() commits on exit. After this WITH, status is already
            # retry_wait for the running-family rows — even if the note
            # pass below never runs.
        for row in rows:
            if row["status"] == RETRY_WAIT:
                try:
                    job = self.get(row["id"])
                    attempts = list(job.get("attempts") or [])
                    attempts.append({
                        "at": now_iso,
                        "to": RETRY_WAIT,
                        "note": "lease expired; recovered at startup",
                    })
                    with self._lock, self._cx() as conn:
                        conn.execute(
                            "UPDATE jobs SET attempts=?, updated_at=? WHERE id=?",
                            (json.dumps(attempts), now_iso, row["id"]),
                        )
                except Exception:
                    _log = __import__("logging").getLogger(__name__)
                    _log.warning("recover note write failed for %s", row["id"],
                                 exc_info=True)
                recovered.append(row["id"])
        return recovered
