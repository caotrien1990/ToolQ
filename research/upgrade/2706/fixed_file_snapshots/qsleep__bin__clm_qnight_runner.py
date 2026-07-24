#!/usr/bin/env python3
"""T14 Q-night runner: orchestrate P1->P2->P3->P4->QSleep tuan tu, pause-aware, state file.
P1-P4 = subprocess generator scripts; QSleep = local controller run over unprocessed raw_turn groups.
Usage: python clm_qnight_runner.py [--skip-qsleep] [--p2-llm] [--release-after]
       [--qsleep-max N] [--qsleep-max-audit-fails N] [--qsleep-hermes-timeout-sec N]
"""
import argparse, json, os, subprocess, sys, time, urllib.request
from datetime import datetime, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from clm_qnight_common import LEDGER, HOME, qpause_requested

BIN = Path(__file__).resolve().parent
STATE = LEDGER / "qnight_state.json"
PY = sys.executable


def _state(d):
    try:
        tmp = STATE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, STATE)
    except Exception:
        pass


def _parse_json(txt):
    try:
        a = txt.index("{"); b = txt.rindex("}") + 1
        return json.loads(txt[a:b])
    except Exception:
        return {"raw": (txt or "")[-120:]}


def _maintenance(db):
    """(a)+(b) deterministic, KHONG can Qwen: strip junk tags + rebuild rag_chunks_fts (prune stale).
    Chay sau P1-P4 -> QSleep redistill tren data DA SACH."""
    import sqlite3 as _sq, re as _re
    JUNK = _re.compile(r"toolu_|task-id|task-notification|tool-use-id|output-file|^b[0-9a-z]{7,}$|^\\[a\\]$", _re.I)
    cleaned = 0
    con = _sq.connect(db, timeout=30)
    try:
        con.execute("BEGIN")
        rows = con.execute("SELECT id, tags FROM distilled_points WHERE COALESCE(deleted_at,'')='' "
                           "AND tags IS NOT NULL AND (tags LIKE '%toolu_%' OR tags LIKE '%task-id%' "
                           "OR tags LIKE '%task-notification%' OR tags LIKE '%tool-use-id%' "
                           "OR tags LIKE '%output-file%' OR tags LIKE '%[a]%')").fetchall()
        for pid, tg in rows:
            try:
                tags = json.loads(tg or "[]")
            except Exception:
                continue
            clean = [t for t in tags if not JUNK.search(str(t))]
            if clean != tags:
                cj = json.dumps(clean, ensure_ascii=False)
                con.execute("UPDATE distilled_points SET tags=? WHERE id=?", (cj, pid))
                con.execute("UPDATE rag_chunks SET tags_json=? WHERE point_id=? AND deleted_at IS NULL", (cj, pid))
                cleaned += 1
        con.execute("DELETE FROM rag_chunks_fts")
        con.execute("INSERT INTO rag_chunks_fts(rowid,chunk_text,subject,subtopic,tags) "
                    "SELECT id,COALESCE(chunk_text,''),COALESCE(subject,''),COALESCE(subtopic,''),"
                    "COALESCE(tags_json,'') FROM rag_chunks WHERE deleted_at IS NULL")
        con.commit()
        fts = con.execute("SELECT COUNT(*) FROM rag_chunks_fts").fetchone()[0]
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()
    return {"ok": True, "tags_cleaned": cleaned, "fts_rows": fts}


def run_qsleep_loop(max_clusters):
    """Next-unprocessed coverage: QSleep redistill raw_turn CHUA xu ly (raw_ids tuong minh qua
    machine_cluster_report), tren data DA SACH. processed-skip + unprocessed-compute -> phu het qua nhieu run."""
    import sqlite3 as _sq
    qroot = HOME / "qsleep"
    ctrl = qroot / "controller"
    db = str(HOME / "librarian.db")
    pc = HOME / "qsleep" / "ledger" / "processed_clusters.jsonl"
    processed_raw = set()
    if pc.exists():
        for line in open(pc, encoding="utf-8"):
            try:
                d = json.loads(line)
            except Exception:
                continue
            if "job_type" in d:
                continue
            for seg in str(d.get("cluster_id") or "").split("-"):
                if seg.isdigit():
                    processed_raw.add(int(seg))
    try:
        con = _sq.connect(db, timeout=30)
        all_raw = [int(row[0]) for row in con.execute("SELECT id FROM raw_turns ORDER BY id")]
        con.close()
    except Exception:
        all_raw = []
    unproc = [i for i in all_raw if i not in processed_raw]
    groups = [unproc[k:k + 5] for k in range(0, len(unproc), 5)]
    env = dict(os.environ); env["QSLEEP_FORCE"] = "1"
    detail = []
    processed = []; skipped = 0; errors = 0; tried = 0
    for g in groups:
        if len(processed) >= max_clusters:
            break
        if qpause_requested():
            break
        tried += 1
        env["QSLEEP_RAW_IDS"] = ",".join(str(x) for x in g)
        label = "redistill raw " + ",".join(str(x) for x in g[:3])
        cmd = [PY, str(ctrl / "kick_qsleep.py"), label, str(qroot),
               str(qroot / "skills"), str(qroot / "queue")]
        try:
            timeout = int(env.get("QSLEEP_KICK_TIMEOUT_SEC", "3600"))
            out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
            res = _parse_json(out.stdout or out.stderr or "")
        except Exception as e:
            res = {"error": str(e)[:100]}
            out = None
        rec = {"raw_ids": g, "result": "unknown", "cluster_id": res.get("cluster_id")}
        if res.get("ok"):
            processed.append(res.get("cluster_id"))
            rec["result"] = "ok"
        elif res.get("error"):
            errors += 1
            rec["result"] = "error"; rec["error"] = res.get("error")
        else:
            skipped += 1
            rec["result"] = "skipped"
            rec["reason"] = res.get("skipped") or res.get("bail") or res.get("rejected") or res.get("raw")
        if out is not None:
            rec["exit_code"] = out.returncode
            rec["stdout_tail"] = (out.stdout or "")[-240:]
            rec["stderr_tail"] = (out.stderr or "")[-240:]
        detail.append(rec)
    return {"processed_clusters": processed, "new": len(processed), "skipped": skipped,
            "errors": errors, "groups_tried": tried, "unprocessed_groups_total": len(groups),
            "detail": detail}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-qsleep", action="store_true")
    ap.add_argument("--p2-llm", action="store_true")
    ap.add_argument("--release-after", action="store_true")
    ap.add_argument("--qsleep-max", type=int, default=12)
    ap.add_argument("--qsleep-max-audit-fails", type=int, default=5)
    ap.add_argument("--qsleep-hermes-timeout-sec", type=int, default=1200)
    ap.add_argument("--gpu-mode", default="mid", choices=["low", "mid", "full"])
    ap.add_argument("--no-auto-apply", action="store_true")
    args = ap.parse_args()

    jobs = [
        ("p1_metadata", [PY, str(BIN / "clm_qtask_metadata.py"), "--limit", "5000"]),
        ("p2_dedup", [PY, str(BIN / "clm_qtask_dedup.py"), "--limit", "3000"] + ([] if args.p2_llm else ["--no-llm"])),
        ("p3_rerank", [PY, str(BIN / "clm_qtask_rerank.py"), "--limit-queries", "50"]),
        ("p4_purge", [PY, str(BIN / "clm_qtask_purge.py"), "--mode",
                      ("report" if args.no_auto_apply else "delete")]),
    ]
    # ensure safe GPU mode (mid) truoc chuoi: full nghet VRAM voi GPG -> model wedge/timeout
    try:
        _ms = json.loads(urllib.request.urlopen(urllib.request.Request(
            "http://127.0.0.1:8082/ops_mode_status", data=b"{}",
            headers={"Content-Type": "application/json"}, method="POST"), timeout=10).read().decode())
        if (_ms.get("state") or {}).get("mode") != args.gpu_mode:
            urllib.request.urlopen(urllib.request.Request(
                "http://127.0.0.1:8082/ops_set_mode", data=json.dumps({"mode": args.gpu_mode}).encode(),
                headers={"Content-Type": "application/json"}, method="POST"), timeout=120).read()
    except Exception:
        pass
    seq = list(jobs) + [("maintenance", None)] + ([] if args.skip_qsleep else [("qsleep", None)])
    started = time.time()
    done = []
    results = {}
    _state({"running": True, "current": "start", "done": [], "started": started, "updated": time.time()})
    for name, cmd in seq:
        if qpause_requested():
            _state({"running": False, "paused": True, "done": done, "stopped_before": name,
                    "started": started, "updated": time.time()})
            print(json.dumps({"ok": True, "paused": True, "done": done}))
            return
        _state({"running": True, "current": name, "done": done, "started": started, "updated": time.time()})
        if name == "qsleep":
            os.environ["QSLEEP_MAX_AUDIT_FAILS"] = str(args.qsleep_max_audit_fails)
            os.environ["QSLEEP_HERMES_TIMEOUT_SEC"] = str(args.qsleep_hermes_timeout_sec)
            results[name] = run_qsleep_loop(args.qsleep_max)
        elif name == "maintenance":
            results[name] = _maintenance(str(HOME / "librarian.db"))
        else:
            run_cmd = list(cmd)
            if args.release_after and name == "p4_purge" and args.skip_qsleep:
                run_cmd.append("--release-after")
            try:
                out = subprocess.run(run_cmd, capture_output=True, text=True, timeout=3600)
                results[name] = (out.stdout or out.stderr or "").strip()[-300:]
            except Exception as e:
                results[name] = "err: %s" % str(e)[:120]
        # auto-apply candidate cua P-job (khep kin pipeline; reversible + apply.log)
        if not args.no_auto_apply and name in ("p1_metadata", "p2_dedup", "p4_purge"):
            _ct = {"p1_metadata": "metadata_enrich", "p2_dedup": "dedup_merge",
                   "p4_purge": "purge_candidate"}[name]
            try:
                _b = json.dumps({"candidate_type": _ct, "limit": 5000}).encode("utf-8")
                _rq = urllib.request.Request("http://127.0.0.1:8082/qjobs/apply_all", data=_b,
                        headers={"Content-Type": "application/json"}, method="POST")
                results[name + "_apply"] = urllib.request.urlopen(_rq, timeout=600).read().decode("utf-8", "replace")[-200:]
            except Exception as _e:
                results[name + "_apply"] = "apply err: %s" % str(_e)[:120]
                _state({"running": False, "failed": True, "failed_at": name + "_apply",
                        "done": done, "results": results,
                        "started": started, "updated": time.time()})
                raise RuntimeError(results[name + "_apply"])
        done.append(name)
        _state({"running": True, "current": name + ":done", "done": done, "results": results,
                "started": started, "updated": time.time()})
    _state({"running": False, "finished": True, "done": done, "results": results,
            "started": started, "updated": time.time()})
    print(json.dumps({"ok": True, "done": done, "results": results}, ensure_ascii=False))


if __name__ == "__main__":
    raise SystemExit(main())
