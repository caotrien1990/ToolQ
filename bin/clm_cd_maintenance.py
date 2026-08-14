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

DEFAULT_DTO = HOME / "dto" / "toola_orchestrator_cbm_graph_current.json"
_FROZEN_DTO = (
    HOME / ".codex" / "missions" / "toolq_child_native_20260811" / "P1_FROZEN"
    / "toola_orchestrator_cbm_graph_v1.regenerated.json"
)
# ToolA project whose CBM graph anchors ToolQ's code points.
TOOLA_PROJECT = os.environ.get("CODE_MEMORY_GRAPH_PROJECT") or (
    r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator"
)
LEDGER = HOME / "qsleep" / "ledger"


def regenerate_dto(dto_out: str) -> dict:
    """Regenerate the cbm.graph/v1 DTO from ToolA's LIVE graph.db so anchoring
    tracks the current codebase instead of a frozen snapshot. Runs ToolA's uv
    cpython-3.12 (which carries the orchestrator.graph deps) in a subprocess,
    read-only on graph.db. Fully fail-open: on any problem the previous DTO is
    left in place and re-anchor simply uses whatever DTO exists."""
    import glob
    if not os.path.isdir(TOOLA_PROJECT):
        return {"skipped": "no_toola_project"}
    cands = glob.glob(
        r"C:\Users\*\AppData\Roaming\uv\python\cpython-3.12-*\python.exe"
    )
    pyexe = next((c for c in cands if os.path.exists(c)), None)
    if not pyexe:
        return {"skipped": "no_uv_python312"}
    graph_dir = os.path.join(TOOLA_PROJECT, ".orchestrator_cache")
    code = (
        "import json\n"
        "from orchestrator.graph.dto import normalize_graph_dto\n"
        "d = normalize_graph_dto(r%r, include_disabled=True)\n"
        "json.dump(d, open(r%r, 'w', encoding='utf-8'), ensure_ascii=False)\n"
        "print(len(d.get('symbols', [])))\n" % (TOOLA_PROJECT, dto_out)
    )
    env = dict(os.environ)
    env["GRAPH_ENABLED"] = "1"
    env["GRAPH_DB_DIR"] = graph_dir
    os.makedirs(os.path.dirname(dto_out), exist_ok=True)
    try:
        out = subprocess.run(
            [pyexe, "-c", code], cwd=TOOLA_PROJECT, env=env,
            capture_output=True, text=True, timeout=900,
        )
    except Exception as exc:
        return {"error": str(exc)[:160]}
    if out.returncode == 0 and os.path.exists(dto_out):
        return {"symbols": (out.stdout or "").strip()[:12]}
    return {"exit": out.returncode, "error": (out.stderr or "")[-160:]}


def reindex_graph() -> dict:
    """Ask the running [A] orchestrator to incrementally re-index ToolA's CBM
    graph (cbm_incremental_index) so the DTO regen below reflects current code.
    [A]'s graph indexer is on-demand, NOT scheduled -- without this the graph
    (and therefore anchoring) lags the codebase (root cause of "graph 2 days
    stale"). Fail-open: if [A] is down/unreachable, skip and let the DTO
    regenerate from whatever graph.db state already exists."""
    import urllib.request
    base = os.environ.get("CODE_MEMORY_ORCH_URL", "http://localhost:8083")
    body = json.dumps({"project_path": TOOLA_PROJECT, "scope": "full"}).encode("utf-8")
    try:
        req = urllib.request.Request(
            base + "/api/call/cbm_incremental_index", data=body,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=300) as resp:
            d = json.loads(resp.read().decode("utf-8"))
        r = d.get("result", {}) if isinstance(d, dict) else {}
        return {"reindexed": r.get("reindexed"), "deleted": r.get("deleted"),
                "status": r.get("status")}
    except Exception as exc:
        return {"skipped": "orchestrator_unreachable", "error": str(exc)[:120]}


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
    ap.add_argument("--skip-regen", action="store_true",
                    help="do not regenerate the DTO from ToolA's live graph first")
    args = ap.parse_args()

    res: dict = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "db": args.db}
    try:
        res["reclassified"] = reclassify_legacy(args.db)
    except Exception as exc:
        res["reclassify_error"] = str(exc)[:200]
    if args.skip_anchor:
        res["reanchor"] = {"skipped": "--skip-anchor"}
    else:
        # Regenerate the DTO from ToolA's live graph so anchoring tracks the
        # current codebase (not a frozen snapshot). Fail-open: keep prior DTO.
        if not args.skip_regen:
            try:
                res["reindex_graph"] = reindex_graph()
            except Exception as exc:
                res["reindex_graph"] = {"error": str(exc)[:160]}
            try:
                res["regen_dto"] = regenerate_dto(str(DEFAULT_DTO))
            except Exception as exc:
                res["regen_dto"] = {"error": str(exc)[:160]}
        dto = args.dto
        if not os.path.exists(dto) and os.path.exists(str(_FROZEN_DTO)):
            dto = str(_FROZEN_DTO)  # fall back to the frozen snapshot
        try:
            res["reanchor"] = reanchor_missing(args.db, dto)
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
