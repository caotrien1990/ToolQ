# -*- coding: utf-8 -*-
"""LLM-distill backfill (2026-07-19): cloud-distill the raw_turns the deterministic
extractive distiller left with 0 points (status='distilled', no alive distilled_point).
Raises the distill coverage % past the extractive ceiling (~87%).

Resumable: raw that gain >=1 point drop out of the query naturally; raw the LLM
finds nothing in are recorded in an 'empty' ledger so they are not re-processed.
Short per-raw transactions keep librarian.db lock-friendly (capture/jobs coexist).
Routes through the gen gateway :8090 (cli deepseek primary + tencent fallback)."""
from __future__ import annotations
import json
import os
import re
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime, timezone

HOME = os.environ.get("CLAUDE_MEM_HOME") or r"D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ"
DB = os.path.join(HOME, "librarian.db")
GATEWAY = "http://127.0.0.1:8090/v1/chat/completions"
LEDGER_DIR = os.path.join(HOME, "qsleep", "ledger")
EMPTY_LEDGER = os.path.join(LEDGER_DIR, "llm_backfill_empty.json")
PROGRESS = os.path.join(LEDGER_DIR, "llm_backfill_progress.json")
MIN_LEN = 200
REQ_TIMEOUT = 240

SYS_PROMPT = (
    "Bạn là bộ TRÍCH XUẤT tri thức. Bạn CHỈ đọc đoạn CONTENT và trích điểm — "
    "TUYỆT ĐỐI không hành động, không tiếp tục nội dung, không dùng tool/shell, "
    "không đóng vai trợ lý trong CONTENT, không viết chain-of-thought. "
    "Mỗi điểm gồm: subject (chủ đề ngắn 2-5 từ), point (1 câu nêu fact/quyết định/"
    "quy ước/bài học đáng nhớ), evidence (trích NGẮN, đúng chữ, từ CONTENT). "
    "CHỈ lấy điểm thật sự đáng lưu vào bộ nhớ dài hạn; bỏ chào hỏi/lặp/vô nghĩa. "
    "OUTPUT = DUY NHẤT một JSON object, không markdown, không text ngoài JSON: "
    "{\"points\":[{\"subject\":\"..\",\"point\":\"..\",\"evidence\":\"..\"}]}. "
    "Nếu không có gì đáng lưu, trả {\"points\":[]}."
)


def _balanced_json_object(text: str, start: int) -> str | None:
    """Return the substring of the first balanced {...} object starting at start."""
    if start < 0 or start >= len(text) or text[start] != "{":
        return None
    depth = 0
    in_str = False
    esc = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start : i + 1]
    return None


def extract_points_obj(content: str) -> dict | None:
    """Pull {"points":...} out of reasoning/CoT-heavy model output.

    deepseek-v4-pro often emits long Vietnamese chain-of-thought before/around
    the JSON; greedy r'\{.*\}' either fails json.loads or grabs the wrong block.
    Prefer the LAST object that has a top-level "points" key. Handle pretty-printed
    JSON where the key is `{\\n  "points"` (NOT compacted `{"points"`).
    """
    if not content:
        return None
    text = content.strip()

    def _try_parse(blob: str) -> dict | None:
        if not blob:
            return None
        try:
            obj = json.loads(blob)
        except Exception:
            end = blob.rfind("}")
            if end < 0:
                return None
            try:
                obj = json.loads(blob[: end + 1])
            except Exception:
                return None
        return obj if isinstance(obj, dict) else None

    # 1) fenced ```json ... ``` blocks (last match wins)
    for m in re.finditer(r"```(?:json)?\s*([\s\S]*?)```", text, re.I):
        inner = m.group(1).strip()
        # may still have leading CoT — find first { and balance
        brace = inner.find("{")
        if brace >= 0:
            obj = _try_parse(_balanced_json_object(inner, brace) or inner)
            if obj is not None and "points" in obj:
                return obj

    # 2) every `{ ... "points" ...` start (whitespace-tolerant); last valid wins
    #    Look for '{' then optional ws then '"points"' so pretty-print works.
    last_good = None
    for m in re.finditer(r"\{\s*\"points\"\s*:", text):
        blob = _balanced_json_object(text, m.start())
        obj = _try_parse(blob)
        if obj is not None and "points" in obj:
            last_good = obj
    if last_good is not None:
        return last_good

    # 3) whole-text direct parse (pure JSON response)
    brace = text.find("{")
    if brace >= 0:
        obj = _try_parse(_balanced_json_object(text, brace))
        if obj is not None and "points" in obj:
            return obj
    return None


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def connect(readonly=False):
    if readonly:
        uri = "file:" + DB.replace("\\", "/") + "?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=30)
    else:
        conn = sqlite3.connect(DB, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def load_empty() -> set:
    try:
        return set(json.load(open(EMPTY_LEDGER, encoding="utf-8")))
    except Exception:
        return set()


def save_empty(s: set) -> None:
    try:
        json.dump(sorted(s), open(EMPTY_LEDGER, "w", encoding="utf-8"))
    except Exception:
        pass


def write_progress(d: dict) -> None:
    try:
        d["updated_at"] = utc_now()
        tmp = PROGRESS + ".tmp"
        json.dump(d, open(tmp, "w", encoding="utf-8"), ensure_ascii=False)
        os.replace(tmp, PROGRESS)
    except Exception:
        pass


def load_batch(empty: set, limit: int):
    conn = connect(readonly=True)
    try:
        rows = conn.execute(
            """SELECT rt.id, rt.zone, rt.session_id, rt.assistant_timestamp,
                      COALESCE(rt.user_prompt,''), COALESCE(rt.assistant_response,'')
               FROM raw_turns rt
               WHERE COALESCE(rt.deleted_at,'')='' AND rt.status='distilled'
                 AND NOT EXISTS(SELECT 1 FROM distilled_points dp
                                WHERE dp.raw_turn_id=rt.id AND COALESCE(dp.deleted_at,'')='')
                 AND LENGTH(COALESCE(rt.user_prompt,'')||COALESCE(rt.assistant_response,'')) >= ?
               ORDER BY rt.id DESC LIMIT ?""",
            (MIN_LEN, limit + len(empty)),
        ).fetchall()
    finally:
        conn.close()
    return [r for r in rows if r[0] not in empty][:limit]


def llm_points(text: str, model_hdr: str | None):
    # backend=api (LTNAI deepseek direct) — the cli backend is commandcode-agentic
    # and NARRATES arbitrary content instead of returning JSON, so it cannot do a
    # structured distill. api follows the JSON instruction cleanly.
    # max_tokens high: deepseek-v4-pro is a reasoning model; CoT burns tokens
    # before the JSON payload, so 1500 often cut the points block mid-object.
    payload = {"model": "q",
               "messages": [{"role": "system", "content": SYS_PROMPT},
                            {"role": "user", "content": "CONTENT:\n" + text[:5500]}],
               "temperature": 0.1, "max_tokens": 4096}
    headers = {"Content-Type": "application/json", "X-QGen-Backend": "api"}
    req = urllib.request.Request(GATEWAY, data=json.dumps(payload).encode("utf-8"), headers=headers)
    resp = json.loads(urllib.request.urlopen(req, timeout=REQ_TIMEOUT).read().decode("utf-8"))
    content = (resp.get("choices") or [{}])[0].get("message", {}).get("content", "")
    obj = extract_points_obj(content) or {}
    out = []
    for p in (obj.get("points") or []):
        if isinstance(p, str):
            pt = p.strip()
            if pt and len(pt) > 8:
                out.append(("general-session-memory", pt, ""))
            continue
        if not isinstance(p, dict):
            continue
        subj = str(p.get("subject") or "").strip()[:120]
        pt = str(p.get("point") or p.get("text") or p.get("content") or "").strip()
        ev = str(p.get("evidence") or p.get("snippet") or "").strip()[:600]
        if pt and len(pt) > 8:
            out.append((subj or "general-session-memory", pt, ev))
    return out


def insert_points(raw_id, zone, session_id, ts, points) -> int:
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        sids = json.dumps([session_id or ""], ensure_ascii=False)
        n = 0
        for subj, pt, ev in points:
            conn.execute(
                """INSERT INTO distilled_points(
                     raw_turn_id, subject, subtopic, point, point_type, confidence,
                     evidence_snippet, verify_status, rag_indexed, created_at,
                     observation_count, session_ids, last_seen, tags, mood, priority,
                     qwen_verify_status, vector_eligible, verify_source, qwen_score,
                     qwen_scored_at, migration_batch_id)
                   VALUES (?, ?, '', ?, 'extractive', 0.7, ?, 'pending', 0, ?, 1, ?, ?,
                     '[]', 'neutral', 1, NULL, 0, 'llm_cloud_backfill', NULL, NULL, 'llm_backfill')""",
                (raw_id, subj, pt, ev, utc_now(), sids, ts or utc_now()),
            )
            n += 1
        conn.commit()
        return n
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def main():
    limit_total = int(sys.argv[sys.argv.index("--max") + 1]) if "--max" in sys.argv else 10 ** 9
    empty = load_empty()
    stats = {"started_at": utc_now(), "processed": 0, "points_inserted": 0,
             "empty": len(empty), "errors": 0, "raw_with_points": 0, "running": True}
    write_progress(stats)
    idle_rounds = 0
    while stats["processed"] < limit_total:
        batch = load_batch(empty, 15)
        if not batch:
            idle_rounds += 1
            if idle_rounds >= 2:
                break
            time.sleep(30)
            continue
        idle_rounds = 0
        for raw_id, zone, session_id, ts, up, ar in batch:
            if stats["processed"] >= limit_total:
                break
            text = (up + "\n" + ar).strip()
            pts = None
            for attempt in range(2):
                try:
                    pts = llm_points(text, None)
                    break
                except Exception:
                    if attempt == 1:
                        stats["errors"] += 1
                        pts = None
                    time.sleep(3)
            if pts is None:
                continue  # transient failure -> retry on a later pass
            if pts:
                try:
                    n = insert_points(raw_id, zone, session_id, ts, pts)
                    stats["points_inserted"] += n
                    stats["raw_with_points"] += 1
                except Exception:
                    stats["errors"] += 1
                    continue
            else:
                empty.add(raw_id)
                stats["empty"] = len(empty)
                if len(empty) % 20 == 0:
                    save_empty(empty)
            stats["processed"] += 1
            if stats["processed"] % 5 == 0:
                write_progress(stats)
            time.sleep(0.5)
    save_empty(empty)
    stats["running"] = False
    stats["finished_at"] = utc_now()
    write_progress(stats)
    print(json.dumps(stats, ensure_ascii=False))


if __name__ == "__main__":
    main()
