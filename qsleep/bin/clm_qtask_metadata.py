#!/usr/bin/env python3
"""P1 metadata-enrich (T6: loop-per-cluster + file-final via QNightJob).
candidate_only -> review_queue (metadata_enrich). Cluster = id-bucket on dat (pid//BUCKET).
Apply that su do /review_apply (3-tang propagation). Usage:
python clm_qtask_metadata.py [--limit N] [--db PATH] [--model-url URL] [--release-after]
"""
import argparse
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error as _ue
import urllib.request as _u
from datetime import datetime, timezone
from pathlib import Path


def _configure_stdout() -> None:
    """Best-effort UTF-8 stdout without re-wrapping a possibly closed buffer."""
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)  # type: ignore[union-attr]
    except Exception:
        pass


_configure_stdout()
sys.path.insert(0, str(Path(__file__).resolve().parent))
from clm_qnight_common import (QNightJob, other_job_running, qpause_requested,  # noqa: E402
                                DEFAULT_DB, DEFAULT_URL)

BUCKET = 100
SUBJECTS = ("general-session-memory", "clau-mem/librarian", "assistant-response-capture",
            "[A]/council", "workflow-loop-guardrails", "rawcut", "mcp-config",
            "frontend/design", "bugfix/debug")
# FixQ-2807-B: prompt từng chứa placeholder literal "<cat1>"/"<cat2>" trong OUTPUT
# JSON — model copy nguyên placeholder thay vì chọn category thật. Đổi sang mô tả
# rõ ràng, không chứa chuỗi placeholder nào model có thể bắt chước.
PROMPT = (
    "You enrich memory-note metadata. Your ENTIRE reply must be ONE JSON object. "
    "Do NOT think, do NOT explain, do NOT write any text before or after the JSON.\n"
    "Categories: " + ", ".join(SUBJECTS) + "\n"
    "INPUT subject(old): {subject}\nPoint: {point}\nEvidence: {ev}\nOld tags: {tags}\n"
    "OUTPUT JSON shape: {{\"subjects\": [two strings], \"tags\": [keywords], \"aliases\": [], \"confidence\": 0.5}}\n"
    "Rules: subjects = EXACTLY 2 strings copied VERBATIM from Categories above, "
    "first=most specific. NEVER output placeholder text or example text as subjects. "
    "tags=2-8 short keywords (code/tool/table/error names in English). "
    "aliases=0-2 alt phrasings. confidence float 0.5-0.95 by clarity/specificity/factual density."
)


def _model_request(model, backend):
    headers = {"Content-Type": "application/json"}
    if backend in ("api", "cli"):
        headers["X-QGen-Backend"] = backend
        headers["X-QGen-Target"] = "qnight"
    # API resolves the model from X-QGen-Target. CLI still requires the
    # explicit model header because the gateway CLI branch does not use target slots.
    if backend != 'api' and model and model != 'q':
        headers['X-QGen-Model'] = model
    return headers


def enrich_one(url, subject, point, ev, tags, timeout=120):
    content = PROMPT.format(subject=subject or "", point=(point or "")[:1200], ev=(ev or "")[:400], tags=tags or "[]")
    model = os.environ.get("QNIGHT_MODEL", "").strip() or "q"
    backend = os.environ.get("QNIGHT_BACKEND", "local").strip().lower()
    # FixQ-2807-B: max_tokens 256->2048 vì mimo bỏ qua enable_thinking=False và
    # sinh reasoning trace dài trước JSON — tokens nhỏ bị cắt mất phần JSON.
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": content}],
                       "max_tokens": 2048, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    # Retry transient failure — the gateway returns 503 while its provider circuit is in
    # cooldown, plus upstream 5xx / network timeouts — so a brief proxy blip does not fail
    # an otherwise-good point (mirrors the QSleep distill dispatch). 4xx and JSON-parse
    # errors are NOT retried. Enough backoff to ride out the auth-circuit cooldown.
    _attempts = int(os.environ.get("QNIGHT_ENRICH_ATTEMPTS", "5") or 5)
    txt = None
    for _a in range(_attempts):
        req = _u.Request(url, data=body, headers=_model_request(model, backend), method="POST")
        try:
            txt = json.loads(_u.urlopen(req, timeout=timeout).read().decode("utf-8", errors="replace"))["choices"][0]["message"]["content"]
            break
        except _ue.HTTPError as _e:
            _retryable = _e.code in (401, 429) or 500 <= _e.code <= 599
            if not _retryable or _a >= _attempts - 1:
                raise
            _retry_after = _e.headers.get("Retry-After") if _e.headers else None
            if _retry_after is not None:
                try:
                    _delay = min(60.0, max(0.0, float(_retry_after)))
                except (TypeError, ValueError):
                    _delay = min(12.0, 3.0 * (_a + 1))
            else:
                _delay = min(12.0, 3.0 * (_a + 1))
            time.sleep(_delay)
        except (_ue.URLError, TimeoutError, OSError):
            if _a >= _attempts - 1:
                raise
            time.sleep(min(12.0, 3.0 * (_a + 1)))
    if txt is None:
        return None
    # FixQ-2807-B: mimo sinh reasoning trace trước JSON — bóc JSON object CUỐI
    # cùng (balanced-brace) thay vì regex greedy bắt từ '{' đầu tiên.
    obj = None
    for m in list(re.finditer(r"\{", txt)):
        depth = 0
        for i, ch in enumerate(txt[m.start():]):
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    try:
                        obj = json.loads(txt[m.start():m.start() + i + 1])
                    except Exception:
                        pass
                    break
    if not isinstance(obj, dict):
        return None
    subs = [str(s) for s in (obj.get("subjects") or []) if str(s).strip()][:2]
    # FixQ-2807-B: loại placeholder/ví dụ và giá trị ngoài Categories
    subs = [s for s in subs if s in SUBJECTS]
    if not subs:
        return None
    if len(subs) == 1:
        subs.append(subject or "general-session-memory")
    tg = [str(t) for t in (obj.get("tags") or []) if str(t).strip()][:8]
    al = [str(a) for a in (obj.get("aliases") or []) if str(a).strip()][:2]
    _conf_raw = obj.get("confidence")
    try:
        conf = float(_conf_raw) if _conf_raw is not None else 0.6
    except Exception:
        conf = 0.6
    return {"subjects": subs, "tags": tg, "aliases": al, "confidence": max(0.5, min(0.95, conf))}


def build_clusters(db, limit):
    conn = sqlite3.connect(db, timeout=30)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT id FROM distilled_points "
        "WHERE COALESCE(deleted_at,'')='' "
        "AND (confidence < 0.9 OR COALESCE(tags,'[]')='[]' OR subject IS NULL OR subject='general') "
        "AND id NOT IN (SELECT json_extract(payload_json,'$.target_id') FROM review_queue "
        "  WHERE candidate_type='metadata_enrich' AND status IN ('pending','applying','applied')) "
        "ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    conn.close()
    clusters = {}
    for r in rows:
        clusters.setdefault("meta-b%d" % (int(r["id"]) // BUCKET), []).append(int(r["id"]))
    return clusters


def count_metadata_remaining(db):
    """Count live metadata candidates not already represented by an active/terminal queue item."""
    conn = sqlite3.connect(db, timeout=30)
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM distilled_points "
            "WHERE COALESCE(deleted_at,'')='' "
            "AND (confidence < 0.9 OR COALESCE(tags,'[]')='[]' OR subject IS NULL OR subject='general') "
            "AND id NOT IN (SELECT json_extract(payload_json,'$.target_id') FROM review_queue "
            "WHERE candidate_type='metadata_enrich' AND status IN ('pending','applying','applied'))"
        ).fetchone()
        return int(row[0] or 0)
    finally:
        conn.close()
def make_process_fn(url, clusters, job):
    def process(conn, cid):
        cands = []
        attempted = 0
        errors: list[str] = []
        paused = False
        for pid in clusters.get(cid, []):
            if qpause_requested(job.pause_signal):
                paused = True
                job.log("QPause -> stop metadata inside cluster %s after %d records"
                        % (cid, attempted))
                break
            row = conn.execute("SELECT id,raw_turn_id,subject,point,evidence_snippet,tags "
                               "FROM distilled_points WHERE id=?", (pid,)).fetchone()
            if not row:
                continue
            attempted += 1
            failure = None
            try:
                res = enrich_one(url, row["subject"], row["point"],
                                 row["evidence_snippet"], row["tags"])
            except Exception as exc:
                failure = "%s: %s" % (type(exc).__name__, str(exc)[:80])
                job.log("enrich err id=%s %s" % (pid, failure))
                res = None
            if not res:
                errors.append(failure or "invalid_model_response")
                continue
            qid = "metadata_enrich__dp_%s__%d" % (pid, int(time.time() * 1000))
            payload = {"target_table": "distilled_points", "target_id": pid,
                       "suggested_subjects": res["subjects"], "suggested_tags": res["tags"],
                       "suggested_aliases": res["aliases"], "suggested_confidence": res["confidence"],
                       "old_subject": row["subject"], "evidence": (row["evidence_snippet"] or "")[:400]}
            conn.execute("INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                         "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
                         (qid, "metadata_enrich", "metadata_enrich", json.dumps(payload, ensure_ascii=False),
                          json.dumps([row["raw_turn_id"]], ensure_ascii=False),
                          datetime.now(timezone.utc).isoformat()))
            conn.commit()
            cands.append({"queue_id": qid, "target_id": pid, "subjects": res["subjects"],
                          "tags": res["tags"], "confidence": res["confidence"]})
            job.log("enrich dp=%s -> %s conf=%.2f" % (pid, "/".join(res["subjects"]), res["confidence"]))
        # Only a COMPLETE failure (every attempted point errored) fails the cluster; a few
        # transient point failures are reported in the result but must not discard the
        # points that did enrich nor mark the whole phase failed.
        if errors and len(errors) >= attempted and not paused:
            raise RuntimeError(
                "MODEL_REQUEST_FAILURES attempted=%d errors=%d first=%s"
                % (attempted, len(errors), errors[0])
            )
        return cands, {"candidates": len(cands), "attempted": attempted,
                       "errors": len(errors), "paused": paused}
    return process


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=500)
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model-url", default=DEFAULT_URL)
    ap.add_argument("--release-after", action="store_true")
    args = ap.parse_args()
    busy = other_job_running("metadata")
    if busy:
        print(json.dumps({"ok": False, "skipped": "job_running:%s" % busy}))
        return
    clusters = build_clusters(args.db, args.limit)
    if not clusters:
        print(json.dumps({"ok": True, "candidates": 0, "note": "no work",
                          "remaining": 0, "drained": True, "incomplete": False}))
        return
    job = QNightJob("metadata", db=args.db)
    try:
        res = job.run_clusters(sorted(clusters.keys()), make_process_fn(args.model_url, clusters, job), track_processed=False)
        remaining = count_metadata_remaining(args.db)
        res["remaining"] = remaining
        res["drained"] = remaining == 0
        res["incomplete"] = bool(remaining)
    finally:
        job.cleanup(release_after=args.release_after)
    print(json.dumps(res, ensure_ascii=False))


if __name__ == "__main__":
    raise SystemExit(main())
