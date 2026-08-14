#!/usr/bin/env python3
"""Code-distill self-maintenance loop (2026-08-14).

The CD metadata (retrieval_class + anchor_symbol) is set at distill-insert time
by clm_librarian_distill.insert_point, but only retrieval_class actually rides
that path today (CODE_MEMORY_TAXONOMY_ENABLED=1); the anchor JIT is off and the
one-off backfills do not cover points created afterwards. Without a maintenance
pass the metadata decays as new points are distilled. This script is that pass,
meant to run on a schedule (scheduled task) or from qnight maintenance:

  1. RE-CLASSIFY  -- live points whose retrieval_class is NULL/'legacy' get
     classified via the SAME clm_lib.code_classifier used at ingress/distill.
     Catches stragglers + points created while taxonomy was off. Cheap,
     deterministic, no model.

  2. RE-ANCHOR    -- live code points without anchor_symbol get anchored via the
     tested, idempotent clm_p4_anchor_backfill against a cbm.graph/v1 DTO
     (CODE_MEMORY_GRAPH_DTO_PATH, default = the frozen regenerated DTO). Only
     fills NULLs; never overwrites/clears. Read-only on the graph. Skipped
     (logged) when no DTO is available. NOTE: the default DTO is a snapshot;
     new ToolA files added after it will not resolve until the DTO is
     regenerated -- that regeneration (ToolA orchestrator.graph.dto) is a
     separate follow-up.

Idempotent, fail-open per step (an error in one step never aborts the other or
the caller). Writes a one-line JSON report to stdout and appends to
qsleep/ledger/cd_maintenance.log.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

_HERE = Path(__file__).resolve().parent
HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or _HERE.parent)
BIN = HOME / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

DEFAULT_DTO = (
    HOME / ".codex" / "missions" / "toolq_child_native_20260811" / "P1_FROZEN"
    / "toola_orchestrator_cbm_graph_v1.regenerated.json"
)
LEDGER = HOME / "qsleep" / "ledger"


def reclassify_legacy(db: str) -> int:
    """Classify live points whose retrieval_class is NULL/'legacy'. Returns count."""
    from clm_lib.code_classifier import classify_record, classify_retrieval_class
    con = sqlite3.connect(db, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")
    try:
        rows = con.execute(
            "SELECT dp.id, dp.point, dp.evidence_snippet, dp.migration_batch_id, "
            "rt.writer, rt.source_type, rt.source_path, rt.user_prompt, rt.assistant_response "
            "FROM distilled_points dp LEFT JOIN raw_turns rt ON rt.id=dp.raw_turn_id "
            "WHERE dp.deleted_at IS NULL "
            "AND (dp.retrieval_class IS NULL OR dp.retrieval_class='legacy')"
        ).fetchall()
        ups = []
        for r in rows:
            text = (r[8] or "") or (r[7] or "") or (r[2] or "") or (r[1] or "")
            cls = classify_record(
                writer=r[4] or "", source_type=r[5] or "",
                source_path=r[6] or "", text=text, migration_batch_id=r[3] or "",
            )
            ups.append((classify_retrieval_class(cls), r[0]))
        if ups:
            con.execute("BEGIN IMMEDIATE")
            con.executemany(
                "UPDATE distilled_points SET retrieval_class=? WHERE id=?", ups
            )
            con.commit()
        return len(ups)
    finally:
        con.close()


def reanchor_missing(db: str, dto: str) -> dict:
    """Anchor live code points that lack anchor_symbol, via clm_p4_anchor_backfill."""
    if not dto or not os.path.exists(dto):
        return {"skipped": "no_dto", "dto": dto}
    backfill = BIN / "clm_p4_anchor_backfill.py"
    if not backfill.exists():
        return {"skipped": "no_backfill_script"}
    out = subprocess.run(
        [sys.executable, str(backfill), "--db", db, "--dto", dto, "--apply"],
        capture_output=True, text=True, timeout=1800,
    )
    rep = {}
    txt = (out.stdout or "").strip()
    if txt:
        try:
            rep = json.loads(txt)
        except Exception:
            # report is a single JSON object printed last; try the last brace block
            try:
                rep = json.loads(txt[txt.rfind("{"):])
            except Exception:
                rep = {"parse_error": txt[-160:]}
    return {
        "exit": out.returncode,
        "anchored_new": rep.get("anchored_new"),
        "already_same": rep.get("anchored_already_same"),
        "ok_total": (rep.get("reason_histogram") or {}).get("ok"),
        "error": (out.stderr or "")[-160:] or None,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Code-distill self-maintenance")
    ap.add_argument("--db", default=str(HOME / "librarian.db"))
    ap.add_argument(
        "--dto",
        default=os.environ.get("CODE_MEMORY_GRAPH_DTO_PATH") or str(DEFAULT_DTO),
    )
    ap.add_argument("--skip-anchor", action="store_true")
    args = ap.parse_args()

    res: dict = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "db": args.db}
    try:
        res["reclassified"] = reclassify_legacy(args.db)
    except Exception as exc:
        res["reclassify_error"] = str(exc)[:200]
    if args.skip_anchor:
        res["reanchor"] = {"skipped": "--skip-anchor"}
    else:
        try:
            res["reanchor"] = reanchor_missing(args.db, args.dto)
        except Exception as exc:
            res["reanchor_error"] = str(exc)[:200]

    line = json.dumps(res, ensure_ascii=False)
    print(line)
    try:
        LEDGER.mkdir(parents=True, exist_ok=True)
        with open(LEDGER / "cd_maintenance.log", "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
