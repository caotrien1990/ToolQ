#!/usr/bin/env python3
"""Offline assist-rerank scorer (P4b option 3) — v2 with progress + flag self-manage.

Qwen cham assist_score 0..1 cho distilled_points (candidate-only metadata).
v2: tu quan bm25.running flag (tao luc start, XOA o finally ke ca crash);
ghi bm25_progress.json + bm25.log moi item (cho UI mini-log panel);
--release-after -> taskkill llama-server khi xong (tranh treo model trong RAM).
Usage: python clm_assist_rerank.py [--limit N] [--db PATH] [--model-url URL] [--release-after]
"""
import argparse, json, os, re, sqlite3, subprocess, sys, time, urllib.request
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    except Exception:
        pass


_configure_stdout()

HOME = Path(os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ")
DEFAULT_DB = str(HOME / "librarian.db")
DEFAULT_URL = os.environ.get("QSLEEP_MODEL_URL", "http://127.0.0.1:8088/v1/chat/completions")
LEDGER = HOME / "qsleep" / "ledger"
FLAG = LEDGER / "bm25.running"
PROGRESS = LEDGER / "bm25_progress.json"
LOG = LEDGER / "bm25.log"

PROMPT = (
    "Rate from 0.0 to 1.0 how useful, clear and self-contained this memory note is "
    "for future recall (1.0 = highly reusable durable fact; 0.0 = noise / ephemeral). "
    "Reply with ONLY the number.\n\nSubject: {subject}\nPoint: {point}\nEvidence: {ev}"
)


def _log(line: str) -> None:
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("[%s] %s\n" % (time.strftime("%H:%M:%S"), line))
    except Exception:
        pass


def _progress(d: dict) -> None:
    try:
        LEDGER.mkdir(parents=True, exist_ok=True)
        tmp = PROGRESS.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, PROGRESS)
    except Exception:
        pass


def score_one(url, subject, point, ev, timeout=120):
    content = PROMPT.format(subject=subject or "", point=point or "", ev=(ev or "")[:400])
    body = json.dumps({"model": "q", "messages": [{"role": "user", "content": content}],
                       "max_tokens": 8, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    raw = urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", errors="replace")
    txt = json.loads(raw)["choices"][0]["message"]["content"]
    # Reasoning models (cloud api/cli backends) may emit reasoning prose before
    # the score and can echo the prompt's "0.0 to 1.0" scale. Take the LAST
    # number, which is the model's final answer; local Qwen returns one number
    # so last == first (no behaviour change for local).
    nums = re.findall(r"[01](?:\.\d+)?", txt)
    return None if not nums else max(0.0, min(1.0, float(nums[-1])))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=200)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()

    LEDGER.mkdir(parents=True, exist_ok=True)
    FLAG.write_text(str(time.time()), encoding="utf-8")
    done = fail = 0
    started = time.time()
    try:
        conn = sqlite3.connect(args.db, timeout=30)
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT id, subject, point, evidence_snippet FROM distilled_points "
            "WHERE assist_score IS NULL AND COALESCE(deleted_at,'')='' "
            "ORDER BY id DESC LIMIT ?", (args.limit,)).fetchall()
        total = len(rows)
        _log("BM25-assist start: %d to score (limit %d)" % (total, args.limit))
        _progress({"running": True, "job": "bm25", "done": 0, "total": total, "pct": 0,
                   "started_at": started, "updated_at": started})
        for r in rows:
            try:
                sc = score_one(args.model_url, r["subject"], r["point"], r["evidence_snippet"])
            except Exception as e:
                sc = None
                _log("err id=%s %s" % (r["id"], str(e)[:60]))
            if sc is None:
                fail += 1
            else:
                conn.execute("UPDATE distilled_points SET assist_score=? WHERE id=?", (sc, r["id"]))
                conn.commit()
                done += 1
            pct = round(100.0 * (done + fail) / total, 1) if total else 100.0
            _log("scored id=%s -> %s  (%d/%d, %.0f%%)" % (r["id"], sc, done + fail, total, pct))
            _progress({"running": True, "job": "bm25", "done": done, "fail": fail, "total": total,
                       "pct": pct, "last_id": r["id"], "last_score": sc,
                       "last_subject": (r["subject"] or "")[:60], "started_at": started, "updated_at": time.time()})
        remaining = conn.execute("SELECT COUNT(*) FROM distilled_points WHERE assist_score IS NULL").fetchone()[0]
        conn.close()
        _log("BM25-assist DONE: scored=%d fail=%d remaining_null=%d (%.1fs)" % (done, fail, remaining, time.time() - started))
        _progress({"running": False, "job": "bm25", "done": done, "fail": fail, "total": total, "pct": 100,
                   "remaining_null": remaining, "started_at": started, "updated_at": time.time(), "finished": True})
        print(json.dumps({"ok": True, "scored": done, "failed": fail, "remaining_null": remaining}, ensure_ascii=False))
    finally:
        try:
            FLAG.unlink(missing_ok=True)
        except Exception:
            pass
        if args.release_after:
            try:
                subprocess.run(["taskkill", "/F", "/IM", "llama-server.exe"], capture_output=True, timeout=10)
                _log("released model (taskkill llama-server)")
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
