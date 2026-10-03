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
BIN = _HERE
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
    """Validate a fresh snapshot and atomically publish it; preserve the prior DTO on error."""
    if not os.path.isdir(TOOLA_PROJECT):
        return {"skipped": "no_toola_project"}
    configured = os.environ.get("CODE_MEMORY_TOOLA_PYTHON")
    candidates = [configured, str(Path(TOOLA_PROJECT) / ".venv" / "Scripts" / "python.exe"),
                  sys.executable]
    pyexe = next((p for p in candidates if p and os.path.isfile(p)), None)
    if not pyexe:
        return {"error": "no_python_interpreter"}
    target = str(Path(dto_out).resolve())
    # repr is sufficient: prefixing repr with r doubled Windows separators.
    code = (
        "import json,os,tempfile,sys\n"
        f"sys.path.insert(0, {str(BIN)!r})\n"
        "from clm_lib.graph_adapter import validate_dto\n"
        "from orchestrator.graph.dto import normalize_graph_dto\n"
        f"d=normalize_graph_dto({TOOLA_PROJECT!r}, include_disabled=True)\n"
        "errors=validate_dto(d)\n"
        "if errors or not d.get('symbols') or d.get('provenance',{}).get('error'):\n"
        " raise ValueError('invalid or empty graph snapshot: '+str(errors[:3]))\n"
        f"target={target!r}\n"
        "os.makedirs(os.path.dirname(target),exist_ok=True)\n"
        "with tempfile.NamedTemporaryFile(mode='w',encoding='utf-8',"
        "dir=os.path.dirname(target),prefix='.dto-',suffix='.tmp',delete=False) as f:\n"
        " json.dump(d,f,ensure_ascii=False)\n"
        " f.flush();os.fsync(f.fileno())\n"
        " staged=f.name\n"
        "os.replace(staged,target)\n"
        "print(json.dumps({'symbols':len(d['symbols']),'dto':target}))\n"
    )
    env = dict(os.environ, GRAPH_ENABLED="1", PYTHONIOENCODING="utf-8")
    env["GRAPH_DB_DIR"] = os.path.join(TOOLA_PROJECT, ".orchestrator_cache")
    try:
        out = subprocess.run([pyexe, "-c", code], cwd=TOOLA_PROJECT, env=env,
                             capture_output=True, text=True, encoding="utf-8",
                             errors="replace", timeout=900)
        if out.returncode:
            return {"exit": out.returncode, "error": (out.stderr or "DTO generation failed")[-300:]}
        report = json.loads((out.stdout or "").strip().splitlines()[-1])
        if not isinstance(report, dict) or not isinstance(report.get("symbols"), int):
            return {"error": "invalid regeneration report"}
        return report
    except Exception as exc:
        return {"error": _err_type_and_tail(exc, 300)}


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
        if not isinstance(d, dict) or d.get("ok") is False or d.get("error"):
            return {"error": str(d)[:300]}
        r = d.get("result", d)
        if not isinstance(r, dict):
            return {"error": "invalid reindex result"}
        return {"reindexed": r.get("reindexed"), "deleted": r.get("deleted"),
                "status": r.get("status")}
    except Exception as exc:
        return {"skipped": "orchestrator_unreachable", "error": _err_type_and_tail(exc, 120)}


def reclassify_legacy(db: str) -> int:
    """Classify live points whose retrieval_class is NULL/'legacy'. Returns count."""
    from clm_lib.code_classifier import classify_record, classify_retrieval_class
    con = sqlite3.connect(Path(db).resolve().as_uri() + "?mode=rw", uri=True, timeout=1.5)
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
                "UPDATE distilled_points SET retrieval_class=? WHERE id=? "
                "AND deleted_at IS NULL AND (retrieval_class IS NULL OR retrieval_class=\'legacy\')", ups
            )
            con.commit()
        return len(ups)
    finally:
        con.close()


def reanchor_missing(db: str, dto: str) -> dict:
    """Preserve complete, nested backfill evidence and report failures to the caller."""
    if not dto or not os.path.isfile(dto):
        return {"skipped": "no_dto", "dto": dto}
    backfill = BIN / "clm_p4_anchor_backfill.py"
    if not backfill.exists():
        return {"skipped": "no_backfill_script"}
    try:
        out = subprocess.run(
            [sys.executable, str(backfill), "--db", db, "--dto", dto, "--apply"],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1800,
            env=dict(os.environ, PYTHONIOENCODING="utf-8"),
        )
    except subprocess.TimeoutExpired:
        # The backfill exceeded the 1800 s budget. Report a structured timeout
        # (never propagate) so the caller logs a cause, not a truncated argv.
        return {
            "exit": None, "applied": 0, "complete": False,
            "partial_applied": False, "anchored_new": None, "already_same": None,
            "ok_total": None, "timed_out": True,
            "error": "backfill timed out after 1800s",
        }
    text = (out.stdout or "").strip()
    report = None
    decoder = json.JSONDecoder()
    # A progress preamble may precede the final indented JSON object.
    for start, char in enumerate(text):
        if char != "{":
            continue
        try:
            value, end = decoder.raw_decode(text, start)
        except ValueError:
            continue
        if isinstance(value, dict) and not text[end:].strip():
            report = value
            break
    if report is None:
        return {"exit": out.returncode, "error": "invalid backfill report",
                "detail": text[-300:]}
    error = report.get("error") or report.get("errors")
    if not error and (out.returncode or report.get("complete") is False):
        error = (out.stderr or "backfill incomplete")[-300:]
    return {
        "exit": out.returncode, "applied": report.get("applied", 0),
        "complete": report.get("complete", not bool(out.returncode)),
        "partial_applied": report.get("partial_applied", False),
        "anchored_new": report.get("anchored_new"),
        "already_same": report.get("anchored_already_same"),
        "ok_total": (report.get("reason_histogram") or {}).get("ok"),
        "error": error or None,
    }


def _err_type_and_tail(exc: BaseException, budget: int = 200) -> str:
    """Format an exception as ``TypeName: ...<message tail>`` within ``budget``.

    A plain head-cut of ``str(exc)`` keeps the argv HEAD of a subprocess /
    urllib error and drops the message TAIL — which is where the cause lives
    (``... timed out after 1800 seconds``, ``[Errno 111] Connection refused``).
    This keeps the exception TYPE prefix (always) and fills the remaining budget
    from the message TAIL so the cause survives the truncation.
    """
    name = type(exc).__name__
    msg = str(exc)
    room = budget - len(name) - 2  # 2 for ': '
    if room < 0:
        return name[:budget]
    if len(msg) <= room:
        return f"{name}: {msg}"
    return f"{name}: ...{msg[-(room - 4):]}"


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
        res["reclassify_error"] = _err_type_and_tail(exc, 200)
    if args.skip_anchor:
        res["reanchor"] = {"skipped": "--skip-anchor"}
    else:
        # Regenerate the DTO from ToolA's live graph so anchoring tracks the
        # current codebase (not a frozen snapshot). Fail-open: keep prior DTO.
        if not args.skip_regen:
            try:
                res["reindex_graph"] = reindex_graph()
            except Exception as exc:
                res["reindex_graph"] = {"error": _err_type_and_tail(exc, 160)}
            try:
                res["regen_dto"] = regenerate_dto(args.dto)
            except Exception as exc:
                res["regen_dto"] = {"error": _err_type_and_tail(exc, 160)}
        dto = args.dto
        if not os.path.exists(dto) and os.path.exists(str(_FROZEN_DTO)):
            dto = str(_FROZEN_DTO)  # fall back to the frozen snapshot
        try:
            res["reanchor"] = reanchor_missing(args.db, dto)
        except Exception as exc:
            res["reanchor_error"] = _err_type_and_tail(exc, 200)

    line = json.dumps(res, ensure_ascii=True)
    print(line)
    try:
        LEDGER.mkdir(parents=True, exist_ok=True)
        with open(LEDGER / "cd_maintenance.log", "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except Exception:
        pass
    failed = any(key.endswith("_error") or (isinstance(value, dict) and value.get("error"))
                 for key, value in res.items())
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
