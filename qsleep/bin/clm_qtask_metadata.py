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
# STAB_T3 (2026-08-05): when the FIRST reply cannot be reduced to a usable JSON
# object (deepseek/mimo reasoning trace cut mid-string by max_tokens, no
# balanced-brace JSON at all, or every decoded subject lands outside SUBJECTS),
# retry with a stricter prompt that strips every thinking escape hatch. Kept
# separate from PROMPT so the happy-path request body stays byte-identical.
RETRY_PROMPT = (
    "You enrich memory-note metadata. CRITICAL: reply with ONE RAW JSON OBJECT ONLY. "
    "NO reasoning. NO chain-of-thought. NO thinking. NO markdown fence (```). "
    "NO prose before or after. NO commentary. The FIRST character of your reply MUST "
    "be '{{' and the LAST character MUST be '}}'.\n"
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


def _post_chat(url, content, timeout):
    """Single chat-completion POST. Returns the assistant message text.

    Raises whatever urlopen / response-envelope decoding raises; retry policy
    lives in _fetch_with_transient_retry, not here.
    """
    model = os.environ.get("QNIGHT_MODEL", "").strip() or "q"
    backend = os.environ.get("QNIGHT_BACKEND", "local").strip().lower()
    # FixQ-2807-B: max_tokens 256->2048 vì mimo bỏ qua enable_thinking=False và
    # sinh reasoning trace dài trước JSON — tokens nhỏ bị cắt mất phần JSON.
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": content}],
                       "max_tokens": 2048, "temperature": 0,
                       "chat_template_kwargs": {"enable_thinking": False}}).encode("utf-8")
    req = _u.Request(url, data=body, headers=_model_request(model, backend), method="POST")
    raw = _u.urlopen(req, timeout=timeout).read().decode("utf-8", errors="replace")
    return json.loads(raw)["choices"][0]["message"]["content"]


def _parse_enrich_json(txt):
    """Extract the LAST balanced-brace JSON object from `txt` and validate it.

    Returns {"_obj": <raw dict>, "subjects": <validated list>} on success, None
    when the text cannot be reduced to a usable object (no balanced JSON, every
    candidate failed to decode, decoded value is not a dict, or every subject
    lands outside SUBJECTS).

    FixQ-2807-B: mimo/deepseek emit a reasoning trace BEFORE the JSON, so we
    walk every '{' and keep the LAST candidate that decodes — never a greedy
    regex from the first brace. The returned "_obj" is the raw dict so the
    caller can pull tags/aliases/confidence without re-parsing.
    """
    if not txt:
        return None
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
    return {"_obj": obj, "subjects": subs}


def _fetch_with_transient_retry(url, content, timeout, attempts):
    """POST `content` with retry on transient gateway failures only.

    Retryable: HTTP 401/429/5xx and URLError/Timeout/OSError. Non-retryable
    (other 4xx, malformed response envelope) raises through unchanged.
    Mirrors the QSleep distill dispatch. Returns the assistant text, or None
    when attempts == 0 (defensive; never used with attempts<1 in practice).
    """
    txt = None
    for _a in range(attempts):
        try:
            txt = _post_chat(url, content, timeout)
            break
        except _ue.HTTPError as _e:
            _retryable = _e.code in (401, 429) or 500 <= _e.code <= 599
            if not _retryable or _a >= attempts - 1:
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
            if _a >= attempts - 1:
                raise
            time.sleep(min(12.0, 3.0 * (_a + 1)))
    return txt


def enrich_one(url, subject, point, ev, tags, timeout=120, _depth=0):
    """Enrich one point. Returns {subjects, tags, aliases, confidence} or None.

    STAB_T3 (2026-08-05): previously a reply whose trailing JSON object could
    not be parsed (deepseek reasoning trace cut by max_tokens, or subjects all
    outside SUBJECTS) returned None on the FIRST attempt. With a whole cluster
    of such points, line 215 then raised MODEL_REQUEST_FAILURES and failed the
    entire cluster. Fix: bounded parse-retry (default 1 extra attempt, hard
    cap 2 via QNIGHT_ENRICH_PARSE_RETRIES) with linear backoff and a stricter
    raw-JSON-only prompt. Transport/transient failures still go through
    _fetch_with_transient_retry (HTTP 401/429/5xx, URLError, Timeout). A final
    parse failure returns None so the caller records "invalid_model_response"
    for that ONE point — the retry loop is NEVER unbounded, and HTTP/
    decode errors still raise to the caller unchanged.
    """
    prompt_template = PROMPT if _depth == 0 else RETRY_PROMPT
    content = prompt_template.format(subject=subject or "", point=(point or "")[:1200],
                                     ev=(ev or "")[:400], tags=tags or "[]")
    # Retry transient failure — the gateway returns 503 while its provider circuit is in
    # cooldown, plus upstream 5xx / network timeouts — so a brief proxy blip does not fail
    # an otherwise-good point (mirrors the QSleep distill dispatch). 4xx and JSON-parse
    # errors are NOT retried at this layer. Enough backoff to ride out the auth-circuit cooldown.
    _attempts = int(os.environ.get("QNIGHT_ENRICH_ATTEMPTS", "5") or 5)
    txt = _fetch_with_transient_retry(url, content, timeout, _attempts)
    if txt is None:
        return None
    parsed = _parse_enrich_json(txt)
    if parsed is None:
        # STAB_T3: bounded parse-retry with stricter prompt. Hard-capped at 2
        # regardless of env so a misconfigured QNIGHT_ENRICH_PARSE_RETRIES
        # cannot loop forever. Backoff is linear and short — the model has
        # already spent max_tokens once.
        try:
            _parse_retries = int(os.environ.get("QNIGHT_ENRICH_PARSE_RETRIES", "1") or 1)
        except (TypeError, ValueError):
            _parse_retries = 1
        _parse_retries = max(0, min(2, _parse_retries))
        if _depth < _parse_retries:
            time.sleep(min(8.0, 1.5 * (_depth + 1)))
            return enrich_one(url, subject, point, ev, tags,
                              timeout=timeout, _depth=_depth + 1)
        return None
    obj = parsed["_obj"]
    subs = list(parsed["subjects"])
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
            for lock_attempt in range(20):
                try:
                    conn.execute("INSERT OR IGNORE INTO review_queue(queue_id,cluster_id,candidate_type,"
                                 "payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?, 'pending', ?)",
                                 (qid, "metadata_enrich", "metadata_enrich", json.dumps(payload, ensure_ascii=False),
                                  json.dumps([row["raw_turn_id"]], ensure_ascii=False),
                                  datetime.now(timezone.utc).isoformat()))
                    conn.commit()
                    break
                except sqlite3.OperationalError as exc:
                    conn.rollback()
                    if "locked" not in str(exc).casefold() or lock_attempt == 19:
                        raise
                    time.sleep(0.05 * (lock_attempt + 1))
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
