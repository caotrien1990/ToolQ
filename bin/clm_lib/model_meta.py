"""Canonical model-id metadata registry for ToolQ.

Purpose
-------
Pins the deployment embedding/reranker/sparse model identities (model_id,
model_version, dim, build_time) in ``librarian.db`` so that benchmark manifests
(``bench_second_brain_v1``, ``clm_real_query_benchmark``, related harnesses)
can record them deterministically instead of falling back to
``"unknown-not-recorded-in-db"``.

Why a new module (not inline in schema.py)
------------------------------------------
schema.py owns DDL + lineage primitives. The seed list is *data*, and the
reader helper is a small contract shared by:
  - schema.ensure_schema       (writes defaults at migration time)
  - benchmark harnesses        (reads for the manifest)
  - future operators changing the deployment model (writes via
    ``record_model`` from scripts / supervisor).

Keeping it here means schema.py stays a pure DDL container and the seed /
read lives next to its semantic owner.

Idempotency
-----------
All writes use ``INSERT OR IGNORE`` keyed on ``role``:
  - Fresh DB: rows are inserted once.
  - Existing DB migrated forward: rows are inserted once on first
    ``ensure_schema`` call after the schema bump.
  - Re-running ``ensure_schema`` / ``seed_model_registry``: 0 changes; any
    operator-overridden values are preserved.
  - Old code opening a DB that already has the table: works (table is IF
    NOT EXISTS in TABLE_SQL and reads are guarded by OperationalError).
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Any

# Canonical seed. model_id matches the runtime constants used at the
# retrieval/embedding layer:
#   bin/clm_semantic_embed.py : MODEL_VERSION = "bge-m3-q8", DIM = 1024
#   bin/clm_lib/rerank.py     : RERANK_MODEL_ID = "BAAI/bge-reranker-v2-m3"
# build_time / notes left NULL on seed -- those are deployment-time facts
# that operators should fill in via record_model() when the model is
# actually swapped / re-built, not baked into a schema migration.
MODEL_REGISTRY_SEEDS: tuple[dict[str, Any], ...] = (
    {
        "role": "embedding",
        "model_id": "BAAI/bge-m3",
        "model_version": "bge-m3-q8",
        "dim": 1024,
    },
    {
        "role": "reranker",
        "model_id": "BAAI/bge-reranker-v2-m3",
        "model_version": None,
        "dim": None,
    },
    {
        "role": "sparse",
        "model_id": "BAAI/bge-m3",
        "model_version": "bge-m3-q8",
        "dim": None,
    },
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def model_registry_present(conn: sqlite3.Connection) -> bool:
    """True iff the model_registry table exists (post-migration DB)."""
    return bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='model_registry'"
        ).fetchone()
    )


def seed_model_registry(conn: sqlite3.Connection) -> int:
    """Idempotently insert the canonical model_id rows.

    Returns the number of rows actually inserted (0 on a warmed DB).
    Uses INSERT OR IGNORE on the PRIMARY KEY (role) so existing operator
    overrides survive every ensure_schema call.

    Safe to call from ensure_schema on every connect; also safe to call
    standalone in tests / migration scripts.
    """
    if not model_registry_present(conn):
        # Caller is responsible for schema TABLE_SQL first (ensure_schema
        # does); standalone helpers must not silently create their own DDL
        # because the canonical shape lives in schema.py.
        raise RuntimeError(
            "model_registry table missing; call clm_lib.schema.ensure_schema first"
        )
    now = _utc_now()
    inserted = 0
    existing_roles = {row[0] for row in conn.execute("SELECT role FROM model_registry")}
    for row in MODEL_REGISTRY_SEEDS:
        if row["role"] in existing_roles:
            continue
        cur = conn.execute(
            "INSERT OR IGNORE INTO model_registry"
            "(role, model_id, model_version, dim, build_time, recorded_at, notes)"
            " VALUES(?, ?, ?, ?, NULL, ?, NULL)",
            (
                row["role"],
                row["model_id"],
                row["model_version"],
                row["dim"],
                now,
            ),
        )
        inserted += max(0, int(cur.rowcount or 0))
    return inserted


def read_model_set(conn: sqlite3.Connection) -> dict[str, dict[str, Any]]:
    """Return ``{role: {model_id, model_version, dim, build_time, recorded_at}}``.

    Empty dict when the table is absent (pre-migration DB) -- callers should
    distinguish "table missing" from "table empty" via
    ``model_registry_present`` if they care.
    """
    if not model_registry_present(conn):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for row in conn.execute(
        "SELECT role, model_id, model_version, dim, build_time, recorded_at"
        " FROM model_registry ORDER BY role"
    ):
        out[str(row[0])] = {
            "model_id": row[1],
            "model_version": row[2],
            "dim": row[3],
            "build_time": row[4],
            "recorded_at": row[5],
        }
    return out


def format_model_set_for_manifest(model_set: dict[str, dict[str, Any]]) -> str:
    """Deterministic one-line rendering used by benchmark manifests.

    Stable across runs given the same DB state: roles sorted, fields in
    fixed order. Example:
      "embedding=BAAI/bge-m3@bge-m3-q8/dim=1024;reranker=BAAI/bge-reranker-v2-m3;sparse=BAAI/bge-m3@bge-m3-q8"
    """
    if not model_set:
        return "unknown-not-recorded-in-db"
    parts: list[str] = []
    for role in sorted(model_set.keys()):
        rec = model_set[role]
        mid = rec.get("model_id") or "unknown"
        ver = rec.get("model_version")
        dim = rec.get("dim")
        seg = f"{role}={mid}"
        if ver:
            seg += f"@{ver}"
        if dim:
            seg += f"/dim={dim}"
        parts.append(seg)
    return ";".join(parts)


def record_model(
    conn: sqlite3.Connection,
    role: str,
    model_id: str,
    *,
    model_version: str | None = None,
    dim: int | None = None,
    build_time: str | None = None,
    notes: str | None = None,
) -> None:
    """Operator entry-point: REPLACE the row for a role.

    Distinct from seeding: this *overwrites* existing values. Used by
    migration / supervisor scripts when the deployment model actually
    changes, so the manifest for the next benchmark run reflects the swap.
    """
    conn.execute(
        "REPLACE INTO model_registry"
        "(role, model_id, model_version, dim, build_time, recorded_at, notes)"
        " VALUES(?, ?, ?, ?, ?, ?, ?)",
        (role, model_id, model_version, dim, build_time, _utc_now(), notes),
    )
