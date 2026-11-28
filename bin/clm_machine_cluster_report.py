#!/usr/bin/env python3
"""Read-only machine cluster report for ToolQ raw/distill/RAG/vector objects."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Any
from clm_lib.utf8_stdout import force_utf8_stdout
force_utf8_stdout()

from clm_lib.read_scope import effective_zone_sql, normalize_zone, scope_echo


HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or Path(__file__).resolve().parents[1])
DEFAULT_DB = HOME / "librarian.db"
VERSION = "machine-cluster-report.2"
APPLY_STATUS_CANDIDATE_ONLY = "candidate_only"
REPORT_REQUIRED_KEYS = {
    "version",
    "generated_at",
    "cluster_id",
    "query",
    "raw_ids",
    "distilled_point_ids",
    "rag_chunk_ids",
    "vector_chunk_ids",
    "coverage",
    "retrieval_quality",
    "warnings",
    "selection_policy",
    "issue_class_coverage",
    "objects",
    "candidate_only",
    "apply_status",
    "read_only",
    "query_only",
    "schema_issues",
    "scope",
}
ISSUE_CLASS_COVERAGE_KEYS = {
    "literal_error_capture",
    "utf8_integrity",
    "distilled_to_rag_coverage",
    "schema_hint_fast_path",
    "weak_hit_gate",
    "chunk_text_verdict_first",
    "term_noise_specificity",
    "negation_sensitive_gate",
}
TARGET_TABLES = ("raw_turns", "distilled_points", "rag_chunks", "vector_chunks")
TABLE_ALIASES = {
    "distilled_points": "dp",
    "rag_chunks": "rc",
    "vector_chunks": "vc",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def clean_space(text: Any) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


def excerpt(text: Any, limit: int = 240) -> str:
    value = clean_space(text)
    if len(value) <= limit:
        return value
    head = value[:limit].rsplit(" ", 1)[0] or value[:limit]
    return head + " ..."


class _AutoCloseReadonly(sqlite3.Connection):
    def __exit__(self, exc_type, exc, tb):  # type: ignore[override]
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


def connect_readonly(db: Path) -> sqlite3.Connection:
    uri = db.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, factory=_AutoCloseReadonly)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        return conn
    except BaseException:
        conn.close()
        raise


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name = ?",
        (table,),
    ).fetchone() is not None


def table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not table_exists(conn, table):
        return set()
    return {str(row["name"]) for row in conn.execute(f"PRAGMA table_info({table})")}


# Unary + disables the deleted_at index term so the planner keeps the raw_turn_id index for IN-lists N>=6 (measured
# 2026-11-28: natural plan scans idx_*_deleted_at over all live rows, 611ms warm / 54-540s under writer contention vs
# 0.8ms forced; sqlite_stat1 absent for rag_chunks/distilled_points). Semantics identical; works without named indexes, unlike INDEXED BY.
def live_filter(columns: set[str], alias: str) -> str:
    if "deleted_at" in columns:
        return f" AND +{alias}.deleted_at IS NULL"
    return ""


def schema_issues(conn: sqlite3.Connection) -> list[str]:
    issues: list[str] = []
    for table in TARGET_TABLES:
        if not table_exists(conn, table):
            issues.append(f"missing_table:{table}")
    requirements = {
        "raw_turns": ("id", "deleted_at"),
        "distilled_points": ("id", "raw_turn_id", "deleted_at"),
        "rag_chunks": ("id", "raw_turn_id", "point_id", "deleted_at"),
        "vector_chunks": ("id", "chunk_id", "raw_turn_id", "deleted_at"),
    }
    for table, cols in requirements.items():
        have = table_columns(conn, table)
        if not have:
            continue
        for col in cols:
            if col not in have:
                issues.append(f"missing_column:{table}.{col}")
    return sorted(set(issues))


def normalize_ids(values: Any) -> list[int]:
    if values is None:
        return []
    if isinstance(values, int):
        return [values]
    if isinstance(values, str):
        values = [part for part in re.split(r"[,\s]+", values) if part]
    out: list[int] = []
    for value in values:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            continue
        if parsed > 0 and parsed not in out:
            out.append(parsed)
    return out


def ids_for_query(conn: sqlite3.Connection, query: str, limit: int, zone: str | None = None) -> list[int]:
    q = clean_space(query)
    if not q:
        return []
    terms = []
    for term in re.findall(r"[\w./:+@#%\\-]+", q, flags=re.UNICODE):
        term = term.strip()
        if len(term) >= 3 and term.casefold() not in {"the", "and", "for", "with", "query", "please"}:
            folded = term.casefold()
            if folded not in [t.casefold() for t in terms]:
                terms.append(term)
        if len(terms) >= 8:
            break
    if not terms:
        terms = [q]
    found: list[int] = []
    def add_rows(sql_prefix: str, fields: list[str]) -> None:
        nonlocal found
        clauses: list[str] = []
        params: list[Any] = []
        for term in terms:
            like = f"%{term}%"
            term_clauses = [f"{field} LIKE ?" for field in fields]
            clauses.append("(" + " OR ".join(term_clauses) + ")")
            params.extend([like] * len(fields))
        sql = sql_prefix + " AND (" + " OR ".join(clauses) + ") ORDER BY raw_turn_id LIMIT ?"
        params.append(limit)
        for row in conn.execute(sql, params):
            raw_id = int(row["raw_turn_id"])
            if zone and not raw_id_in_zone(conn, raw_id, zone):
                continue
            if raw_id not in found:
                found.append(raw_id)
            if len(found) >= limit:
                return

    parts = [
        (
            """
            SELECT id AS raw_turn_id
            FROM raw_turns
            WHERE deleted_at IS NULL
            """,
            ["user_prompt", "assistant_response", "session_id", "project"],
        ),
        (
            """
            SELECT raw_turn_id
            FROM distilled_points
            WHERE deleted_at IS NULL AND raw_turn_id IS NOT NULL
            """,
            ["subject", "subtopic", "point", "evidence_snippet"],
        ),
        (
            """
            SELECT raw_turn_id
            FROM rag_chunks
            WHERE deleted_at IS NULL AND raw_turn_id IS NOT NULL
            """,
            ["subject", "subtopic", "chunk_text"],
        ),
    ]
    for sql_prefix, fields in parts:
        add_rows(sql_prefix, fields)
        if len(found) >= limit:
            return found
    return found


def raw_id_in_zone(conn: sqlite3.Connection, raw_id: int, zone: str | None) -> bool:
    wanted = normalize_zone(zone)
    if not wanted:
        return True
    zone_expr, _ = effective_zone_sql(conn, raw_alias="rt")
    row = conn.execute(
        f"SELECT {zone_expr} FROM raw_turns rt WHERE rt.id=?",
        (raw_id,),
    ).fetchone()
    return bool(row and normalize_zone(row[0]) == wanted)


def rows_by_raw_id(conn: sqlite3.Connection, table: str, raw_ids: list[int]) -> list[dict[str, Any]]:
    if not raw_ids:
        return []
    # Discover only keys before touching overflow text/BLOB pages. Keep both
    # reads on one snapshot: a concurrent writer may retire or move a match.
    owns_snapshot = not conn.in_transaction
    if owns_snapshot:
        conn.execute("BEGIN")
    try:
        ph = ",".join("?" * len(raw_ids))
        cols = table_columns(conn, table)
        alias = TABLE_ALIASES.get(table, "t")
        live = live_filter(cols, alias)
        sql = f"SELECT {alias}.id FROM {table} {alias} WHERE raw_turn_id IN ({ph}){live} ORDER BY raw_turn_id, id"
        ids = [row[0] for row in conn.execute(sql, raw_ids)]
        if not ids:
            return []
        # Fan-out can exceed the bind limit even for a ten-raw-id cluster.
        # This batches hydration, not selection; every match remains present.
        batch_size = min(900, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER))
        by_id: dict[int, dict[str, Any]] = {}
        for offset in range(0, len(ids), batch_size):
            batch = ids[offset:offset + batch_size]
            placeholders = ",".join("?" * len(batch))
            for row in conn.execute(f"SELECT * FROM {table} WHERE id IN ({placeholders})", batch):
                by_id[row["id"]] = dict(row)
        return [by_id[row_id] for row_id in ids]
    finally:
        if owns_snapshot:
            conn.rollback()


def raw_rows(conn: sqlite3.Connection, raw_ids: list[int]) -> list[dict[str, Any]]:
    if not raw_ids:
        return []
    ph = ",".join("?" * len(raw_ids))
    return [
        dict(row)
        for row in conn.execute(
            f"SELECT * FROM raw_turns WHERE id IN ({ph}) AND deleted_at IS NULL ORDER BY id",
            raw_ids,
        )
    ]


def compact_raw(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row.get("id"),
        "session_id": row.get("session_id"),
        "project": row.get("project"),
        "writer": row.get("writer"),
        "turn_index": row.get("turn_index"),
        "source_ref": source_ref(row),
        "user_prompt_excerpt": excerpt(row.get("user_prompt")),
        "assistant_response_excerpt": excerpt(row.get("assistant_response")),
    }


def compact_point(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row.get("id"),
        "raw_turn_id": row.get("raw_turn_id"),
        "subject": row.get("subject"),
        "subtopic": row.get("subtopic"),
        "point_excerpt": excerpt(row.get("point")),
        "verify_status": row.get("verify_status"),
        "rag_indexed": row.get("rag_indexed"),
        "mood": row.get("mood"),
        "priority": row.get("priority"),
    }


def compact_chunk(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row.get("id"),
        "raw_turn_id": row.get("raw_turn_id"),
        "point_id": row.get("point_id"),
        "subject": row.get("subject"),
        "subtopic": row.get("subtopic"),
        "chunk_text_excerpt": excerpt(row.get("chunk_text")),
        "source_ref": source_ref(row),
        "token_estimate": row.get("token_estimate"),
    }


def source_ref(row: dict[str, Any]) -> str | None:
    path = row.get("source_path")
    line = row.get("source_line_start")
    if path in (None, "") and line in (None, ""):
        return None
    if path in (None, ""):
        return str(line)
    if line in (None, ""):
        return str(path)
    return f"{path}:{line}"


def coverage(raw_ids: list[int], points: list[dict[str, Any]], chunks: list[dict[str, Any]], vectors: list[dict[str, Any]]) -> dict[str, Any]:
    point_ids = {int(p["id"]) for p in points if p.get("id") is not None}
    chunk_point_ids = {int(c["point_id"]) for c in chunks if c.get("point_id") is not None}
    chunk_ids = {int(c["id"]) for c in chunks if c.get("id") is not None}
    vector_chunk_ids = {int(v["chunk_id"]) for v in vectors if v.get("chunk_id") is not None}
    missing_chunk_point_ids = sorted(point_ids - chunk_point_ids)
    orphan_chunk_ids = sorted(int(c["id"]) for c in chunks if c.get("point_id") is not None and int(c["point_id"]) not in point_ids)
    missing_vector_chunk_ids = sorted(chunk_ids - vector_chunk_ids)
    orphan_vector_ids = sorted(int(v["id"]) for v in vectors if v.get("chunk_id") is not None and int(v["chunk_id"]) not in chunk_ids)
    return {
        "scope": "cluster_local",
        "raw_count": len(raw_ids),
        "distilled_point_count": len(points),
        "rag_chunk_count": len(chunks),
        "vector_chunk_count": len(vectors),
        "points_with_rag_chunk": len(point_ids & chunk_point_ids),
        "points_missing_rag_chunk": len(missing_chunk_point_ids),
        "chunks_with_vector": len(chunk_ids & vector_chunk_ids),
        "chunks_missing_vector": len(missing_vector_chunk_ids),
        "distilled_to_rag_ratio": None if not point_ids else round(len(point_ids & chunk_point_ids) / len(point_ids), 6),
        "rag_to_vector_ratio": None if not chunk_ids else round(len(chunk_ids & vector_chunk_ids) / len(chunk_ids), 6),
        "missing_chunk_point_ids": missing_chunk_point_ids[:50],
        "orphan_chunk_ids": orphan_chunk_ids[:50],
        "orphan_chunk_scope": "cluster_local",
        "missing_vector_chunk_ids": missing_vector_chunk_ids[:50],
        "orphan_vector_ids": orphan_vector_ids[:50],
        "orphan_vector_scope": "cluster_local",
    }


def retrieval_quality(chunks: list[dict[str, Any]], vectors: list[dict[str, Any]]) -> dict[str, Any]:
    mood_only: list[int] = []
    short_chunks: list[int] = []
    duplicate_sha: dict[str, list[int]] = {}
    vector_dims = sorted({int(v["dim"]) for v in vectors if v.get("dim") is not None})
    for chunk in chunks:
        cid = int(chunk["id"])
        text = clean_space(chunk.get("chunk_text"))
        lead = text[:80].casefold()
        if len(text) < 40:
            short_chunks.append(cid)
        if re.match(r"^(mood|tone|anger|frustration|user_frustration|negative)\b", lead):
            mood_only.append(cid)
        key = re.sub(r"\W+", " ", text.casefold()).strip()[:180]
        if key:
            duplicate_sha.setdefault(key, []).append(cid)
    dup_groups = [ids for ids in duplicate_sha.values() if len(ids) > 1]
    return {
        "mood_only_lead_chunk_ids": mood_only[:50],
        "short_chunk_ids": short_chunks[:50],
        "duplicate_chunk_groups": dup_groups[:20],
        "vector_dimensions": vector_dims,
    }


def warning_list(cov: dict[str, Any], quality: dict[str, Any], raw: list[dict[str, Any]], points: list[dict[str, Any]], chunks: list[dict[str, Any]]) -> list[str]:
    warnings: list[str] = []
    if cov["raw_count"] == 0:
        warnings.append("missing_context")
    if cov["distilled_point_count"] == 0:
        warnings.append("missing_or_weak_distill")
    if cov["points_missing_rag_chunk"]:
        warnings.append("distilled_to_rag_gap")
    if cov["chunks_missing_vector"]:
        warnings.append("rag_to_vector_gap")
    if cov["orphan_chunk_ids"] or cov["orphan_vector_ids"]:
        warnings.append("orphan_vector_or_chunk")
    if quality["mood_only_lead_chunk_ids"]:
        warnings.append("chunk_text_mood_only_lead")
    if quality["duplicate_chunk_groups"]:
        warnings.append("duplicate_candidates")
    joined = "\n".join(
        [str(r.get("user_prompt") or "") + "\n" + str(r.get("assistant_response") or "") for r in raw]
        + [str(p.get("point") or "") for p in points]
        + [str(c.get("chunk_text") or "") for c in chunks]
    )
    if re.search(r"(traceback|nonetype|exception|error_name|unsupported field|schema_violation)", joined, re.I):
        warnings.append("literal_error_or_schema_evidence")
    if re.search(r"(không phải|khong phai|don't|doesn't|đừng|chớ|not\s+)", joined, re.I):
        warnings.append("negation_sensitive")
    return sorted(set(warnings))


def issue_class_coverage() -> dict[str, str]:
    return {
        "literal_error_capture": "literal_error_or_schema_evidence warning from raw/point/chunk text",
        "utf8_integrity": "compact excerpts are emitted as UTF-8 JSON with ensure_ascii=False",
        "distilled_to_rag_coverage": "coverage.points_missing_rag_chunk and distilled_to_rag_ratio",
        "schema_hint_fast_path": "literal_error_or_schema_evidence plus exact chunk/source refs",
        "weak_hit_gate": "retrieval_quality gives candidate context; query endpoint owns hit acceptance",
        "chunk_text_verdict_first": "retrieval_quality.mood_only_lead_chunk_ids",
        "term_noise_specificity": "quality report is mechanical; term rerank remains query endpoint responsibility",
        "negation_sensitive_gate": "negation_sensitive warning from raw/point/chunk text",
    }


def validate_report_contract(report: dict[str, Any]) -> None:
    missing = sorted(REPORT_REQUIRED_KEYS - set(report))
    if missing:
        raise ValueError(f"report_contract_missing:{','.join(missing)}")
    if report.get("candidate_only") is not True:
        raise ValueError("report_contract_candidate_only_not_true")
    if report.get("apply_status") != APPLY_STATUS_CANDIDATE_ONLY:
        raise ValueError("report_contract_apply_status_not_candidate_only")
    if report.get("read_only") is not True:
        raise ValueError("report_contract_read_only_not_true")
    missing_issue_keys = sorted(ISSUE_CLASS_COVERAGE_KEYS - set(report.get("issue_class_coverage") or {}))
    if missing_issue_keys:
        raise ValueError(f"report_contract_missing_issue_class:{','.join(missing_issue_keys)}")


def default_cluster_id(raw_ids: list[int], query: str | None) -> str:
    if not raw_ids:
        return "empty"
    payload = json.dumps({"raw_ids": raw_ids, "query": clean_space(query)}, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:10]
    visible = "-".join(str(v) for v in raw_ids[:5])
    return f"raw-{visible}-{digest}"



_SP33_CLUSTER_OFF = os.environ.get("CLM_SP33_CLUSTER_RECORDS") == "0"


def _emit_cluster_stage_record(report, conn) -> None:
    try:
        if _SP33_CLUSTER_OFF:
            return
        _db_file = ""
        try:
            _rows = conn.execute("PRAGMA database_list").fetchall()
            _db_file = str(_rows[0][2]) if _rows else ""
        except Exception:
            return
        _override = os.environ.get("CLM_SP33_LEDGER_DIR") or ""
        if _override:
            _ledger = _override
        elif _db_file:
            _ledger = os.path.join(os.path.dirname(_db_file), "qsleep", "ledger")
        else:
            return
        os.makedirs(_ledger, exist_ok=True)
        _stage = dict(report.get("stage_ms") or {})
        _record = {
            "kind": "machine_cluster_stage",
            "ts_utc": utc_now(),
            "cluster_id": report.get("cluster_id"),
            "raw_ids": report.get("raw_ids"),
            "raw_count": len(report.get("raw_ids") or []),
            "build_ms": report.get("build_ms"),
            "stage_ms": _stage,
            "variant": "early_schema" if set(_stage) == {"schema", "selection", "validate"} else "full",
            "source": "builder",
        }
        with open(os.path.join(_ledger, "cluster_stage_records.jsonl"), "a", encoding="utf-8") as _fh:
            _fh.write(json.dumps(_record, ensure_ascii=False) + "\n")
    except Exception:
        pass


def build_report(
    conn: sqlite3.Connection,
    *,
    cluster_id: str | None = None,
    raw_ids: list[int] | None = None,
    query: str | None = None,
    limit: int = 10,
    zone: str | None = None,
) -> dict[str, Any]:
    started = last_stage = perf_counter()
    stage_ms: dict[str, float] = {}

    def mark_stage(name: str) -> None:
        nonlocal last_stage
        now = perf_counter()
        stage_ms[name] = round((now - last_stage) * 1000, 3)
        last_stage = now

    issues = schema_issues(conn)
    query_only = int(conn.execute("PRAGMA query_only").fetchone()[0])
    mark_stage("schema")
    selected_zone = normalize_zone(zone)
    if raw_ids is None:
        raw_ids = ids_for_query(conn, query or "", limit, selected_zone)
    raw_ids = [
        raw_id for raw_id in normalize_ids(raw_ids)
        if raw_id_in_zone(conn, raw_id, selected_zone)
    ][:limit] if not issues else normalize_ids(raw_ids)[:limit]
    report: dict[str, Any] = {
        "version": VERSION,
        "generated_at": utc_now(),
        "cluster_id": cluster_id or default_cluster_id(raw_ids, query),
        "query": clean_space(query),
        "raw_ids": raw_ids,
        "distilled_point_ids": [],
        "rag_chunk_ids": [],
        "vector_chunk_ids": [],
        "coverage": {},
        "retrieval_quality": {},
        "warnings": [],
        "selection_policy": {
            "query_mode": "best_effort_or_terms",
            "truth_status": "candidate_only_not_exact_match",
            "max_terms": 8,
        },
        "issue_class_coverage": issue_class_coverage(),
        "objects": {"raw_turns": [], "distilled_points": [], "rag_chunks": []},
        "candidate_only": True,
        "apply_status": APPLY_STATUS_CANDIDATE_ONLY,
        "read_only": True,
        "query_only": query_only,
        "schema_issues": issues,
        "scope": scope_echo(selected_zone),
    }
    mark_stage("selection")
    if issues:
        report["warnings"].append("schema_issues")
        validate_report_contract(report)
        mark_stage("validate")
        report["stage_ms"] = stage_ms
        report["build_ms"] = round((last_stage - started) * 1000, 3)
        _emit_cluster_stage_record(report, conn)
        return report

    raw = raw_rows(conn, raw_ids)
    mark_stage("raw_rows")
    points = rows_by_raw_id(conn, "distilled_points", raw_ids)
    mark_stage("distilled_points")
    chunks = rows_by_raw_id(conn, "rag_chunks", raw_ids)
    mark_stage("rag_chunks")
    vectors = rows_by_raw_id(conn, "vector_chunks", raw_ids)
    mark_stage("vector_chunks")
    cov = coverage(raw_ids, points, chunks, vectors)
    mark_stage("coverage")
    quality = retrieval_quality(chunks, vectors)
    mark_stage("quality")
    report.update(
        {
            "raw_ids": [int(r["id"]) for r in raw],
            "distilled_point_ids": [int(p["id"]) for p in points],
            "rag_chunk_ids": [int(c["id"]) for c in chunks],
            "vector_chunk_ids": [int(v["id"]) for v in vectors],
            "coverage": cov,
            "retrieval_quality": quality,
            "warnings": warning_list(cov, quality, raw, points, chunks),
            "objects": {
                "raw_turns": [compact_raw(r) for r in raw],
                "distilled_points": [compact_point(p) for p in points],
                "rag_chunks": [compact_chunk(c) for c in chunks],
            },
        }
    )
    mark_stage("assemble")
    validate_report_contract(report)
    mark_stage("validate")
    report["stage_ms"] = stage_ms
    report["build_ms"] = round((last_stage - started) * 1000, 3)
    _emit_cluster_stage_record(report, conn)
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate read-only ToolQ machine_cluster_report")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--raw-id", action="append", default=[])
    parser.add_argument("--query", default="")
    parser.add_argument("--cluster-id", default="")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--out", type=Path)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    raw_ids = normalize_ids(args.raw_id)
    with connect_readonly(args.db) as conn:
        report = build_report(conn, cluster_id=args.cluster_id or None, raw_ids=raw_ids or None, query=args.query, limit=args.limit)
    text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    return 0 if not report.get("schema_issues") else 3


if __name__ == "__main__":
    raise SystemExit(main())
