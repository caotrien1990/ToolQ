"""Closed-cohort metrics on caller-owned clones; no corpus discovery or live I/O."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Cohort:
    chunk_ids: tuple[int, ...]
    point_ids: tuple[int, ...]
    model_version: str
    dimension: int
    policy: str
    cutoff_utc: str

    def basis(self):
        from datetime import datetime
        for ids in (self.chunk_ids, self.point_ids):
            if (not isinstance(ids, tuple) or not ids or len(ids) > 1000 or
                    any(type(i) is not int or i <= 0 for i in ids) or len(set(ids)) != len(ids)):
                raise ValueError("COHORT_IDS_INVALID")
        if (not self.model_version or not self.policy or type(self.dimension) is not int or
                self.dimension <= 0 or datetime.fromisoformat(self.cutoff_utc.replace("Z", "+00:00")).tzinfo is None):
            raise ValueError("COHORT_BASIS_INVALID")
        body = asdict(self)
        body["chunk_ids"] = sorted(self.chunk_ids)
        body["point_ids"] = sorted(self.point_ids)
        raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
        return {**body, "sha256": hashlib.sha256(raw).hexdigest(),
                "filter": "fixed IDs; live ancestry; eligible trusted nonempty chunks; exact model/dimension/point"}


def measure(conn: sqlite3.Connection, cohort: Cohort):
    basis = cohort.basis()
    result = {"basis": basis, "status": "unknown", "degraded": [],
              "vector_pct": None, "verify_pct": None,
              "_total_chunks": None, "_vector_chunks": None,
              "_total_points": None, "_verified_points": None}
    exclusions = {}
    def exclude(reason):
        exclusions[reason] = exclusions.get(reason, 0) + 1
    def row(table, ident):
        cursor = conn.execute("SELECT * FROM " + table + " WHERE id=?", (ident,))
        value = cursor.fetchone()
        return dict(zip((c[0] for c in cursor.description), value)) if value is not None else None
    def alive(value):
        return value is not None and value["deleted_at"] in (None, "")
    own = not conn.in_transaction
    try:
        if own:
            conn.execute("BEGIN")
        required = {
            "raw_turns": {"id", "deleted_at"},
            "distilled_points": {"id", "raw_turn_id", "deleted_at", "vector_eligible", "verify_status", "qwen_verify_status"},
            "rag_chunks": {"id", "point_id", "raw_turn_id", "deleted_at", "chunk_text"},
            "vector_chunks_semantic": {"chunk_id", "point_id", "model_version", "dim", "deleted_at", "embedding"},
        }
        for table, columns in required.items():
            actual = {r[1] for r in conn.execute("PRAGMA table_info(" + table + ")")}
            if not columns <= actual:
                raise ValueError("COHORT_SCHEMA_MISSING:" + table)
        eligible = valid = active = verified = 0
        for ident in cohort.chunk_ids:
            chunk = row("rag_chunks", ident)
            if chunk is None or not alive(chunk):
                exclude("chunk_missing_or_deleted")
                continue
            point = row("distilled_points", chunk["point_id"])
            raw = row("raw_turns", chunk["raw_turn_id"])
            if point is None or not alive(point) or not alive(raw) or point["raw_turn_id"] != chunk["raw_turn_id"]:
                exclude("ancestry_invalid")
                continue
            if point["vector_eligible"] != 1 or any(point[k] in ("rejected", "quarantine") for k in ("verify_status", "qwen_verify_status")):
                exclude("point_ineligible")
                continue
            if not str(chunk["chunk_text"] or "").strip():
                exclude("chunk_empty")
                continue
            eligible += 1
            found = conn.execute(
                "SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=? AND point_id=? "
                "AND model_version=? AND dim=? AND COALESCE(deleted_at,'')='' "
                "AND length(embedding)=? LIMIT 1",
                (ident, chunk["point_id"], cohort.model_version, cohort.dimension, cohort.dimension * 4)).fetchone()
            valid += int(found is not None)
        for ident in cohort.point_ids:
            point = row("distilled_points", ident)
            if point is None or not alive(point) or not alive(row("raw_turns", point["raw_turn_id"])):
                exclude("point_missing_or_dead_ancestor")
                continue
            active += 1
            verified += int(point["qwen_verify_status"] == "semantic_verified" and
                            point["verify_status"] not in ("rejected", "quarantine"))
        result.update(status="measured", _total_chunks=eligible, _vector_chunks=valid,
                      _total_points=active, _verified_points=verified,
                      vector_pct=100 * valid / eligible if eligible else None,
                      verify_pct=100 * verified / active if active else None,
                      exclusions=exclusions, frozen_chunks=len(cohort.chunk_ids),
                      frozen_points=len(cohort.point_ids),
                      verification_definition="qwen semantic_verified; live point/raw; not rejected/quarantined")
    except (sqlite3.Error, ValueError) as exc:
        result["degraded"].append(str(exc))
    finally:
        if own and conn.in_transaction:
            conn.rollback()
    return result
