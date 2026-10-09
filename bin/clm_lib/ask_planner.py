# Planner-JSON host for Ask: LLM (or heuristic) plans queries/zones;
# Python runs pre_search; a second completion writes the answer.
from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any
from clm_lib.error_format import err_type_and_tail

ASK_TOP_K_MIN = 1
ASK_TOP_K_MAX = 32
ASK_TOP_K_DEFAULT = 8
ASK_PLAN_QUERY_MAX = 3
ALLOWED_ZONES = ("Z1", "Z2", "Z3", "Z4", "Z5", "Z6")
ZONE_HINT = (
    "Z1=sessions/claude-codex-zcode; Z2=he thong [A]; "
    "Z3=plan nap tay; Z4=Clau_mem; Z5=ToolQ/Query Machine; "
    "Z6=DNA repo dreye_redesign"
)

_PLANNER_SYS = (
    "Ban la planner retrieval cho second-brain ToolQ. "
    "CHI tra ve JSON thuan, khong markdown, khong loi dan. "
    "Schema: {\"intent\":str, \"queries\":[str], \"zones\":[str], "
    "\"use_graph\":bool, \"top_k\":int}. "
    "queries: 1-3 cau search cu the hon cau hoi goc "
    "(them synonym: phase/pha/p1_metadata/p5_embed/pipeline). "
    "zones: [] = moi vung; chi duoc Z1 Z2 Z3 Z4 Z5 Z6. "\
    + ZONE_HINT + ". "
    "Cau hoi ve pipeline/phase/thiet ke he thong -> uu tien Z5, "
    "co the kem Z1. Chat/hoi thoai -> Z1. Ten ham/class/file -> use_graph true. "
    "top_k 6-32. Khong bia truong khac."
)

_PHASE_RE = re.compile(
    r"\b(qnight|qsleep|pipeline|phase|pha|p1_metadata|p5_embed|"
    r"p2_dedup|p3_rerank|p4_purge)\b",
    re.I,
)
_IDENT_RE = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]{3,}\b")
_ID_FIELDS = ("chunk_id", "id", "raw_turn_id")


def planner_prompts(question: str) -> tuple[str, str]:
    q = " ".join(str(question or "").split())
    user = (
        f"ZONE CATALOG: {ZONE_HINT}\n"
        f"CAU HOI: {q}\n"
        "Tra JSON."
    )
    return _PLANNER_SYS, user


def extract_json_obj(text: str) -> dict[str, Any] | None:
    raw = (text or "").strip()
    if not raw:
        return None
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*", "", raw, flags=re.I)
        raw = re.sub(r"\s*```$", "", raw)
    try:
        obj = json.loads(raw)
        return obj if isinstance(obj, dict) else None
    except Exception:
        pass
    start = raw.find("{")
    end = raw.rfind("}")
    if start < 0 or end <= start:
        return None
    try:
        obj = json.loads(raw[start:end + 1])
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def _clamp_top_k(value: Any, default: int = ASK_TOP_K_DEFAULT) -> int:
    try:
        n = int(value) if not isinstance(value, bool) else default
    except (TypeError, ValueError, OverflowError):
        n = default
    return max(ASK_TOP_K_MIN, min(ASK_TOP_K_MAX, n))


def validate_plan(obj: dict[str, Any] | None, question: str) -> dict[str, Any] | None:
    if not isinstance(obj, dict):
        return None
    q0 = " ".join(str(question or "").split())
    queries: list[str] = []
    raw_q = obj.get("queries")
    if isinstance(raw_q, str):
        raw_q = [raw_q]
    if isinstance(raw_q, (list, tuple)):
        for item in raw_q:
            if not isinstance(item, str):
                continue
            text = " ".join(item.split())
            if text and text not in queries:
                queries.append(text)
            if len(queries) >= ASK_PLAN_QUERY_MAX:
                break
    if not queries and q0:
        queries = [q0]
    if not queries:
        return None
    zones: list[str] = []
    raw_z = obj.get("zones") or obj.get("zone") or []
    if isinstance(raw_z, str):
        raw_z = [raw_z]
    if isinstance(raw_z, (list, tuple)):
        for item in raw_z:
            z = str(item or "").strip().upper()
            if z in ALLOWED_ZONES and z not in zones:
                zones.append(z)
    graph_flag = obj.get("use_graph")
    use_graph = graph_flag is True or (type(graph_flag) in (int, float) and graph_flag == 1)
    if isinstance(graph_flag, str):
        use_graph = graph_flag.strip().lower() in {"true", "1", "yes", "on"}
    top_k = _clamp_top_k(obj.get("top_k"), 16 if zones or len(queries) > 1 else ASK_TOP_K_DEFAULT)
    intent = " ".join(str(obj.get("intent") or "").split())[:160]
    return {
        "intent": intent,
        "queries": queries,
        "zones": zones,
        "use_graph": use_graph,
        "top_k": top_k,
    }


def parse_planner_text(text: str, question: str) -> dict[str, Any] | None:
    return validate_plan(extract_json_obj(text), question)


def heuristic_plan(question: str) -> dict[str, Any]:
    q0 = " ".join(str(question or "").split())
    queries = [q0] if q0 else [""]
    zones: list[str] = []
    use_graph = False
    top_k = ASK_TOP_K_DEFAULT
    if q0 and _PHASE_RE.search(q0):
        extra = (
            "qnight p1_metadata p2_dedup p3_rerank p4_purge "
            "maintenance qsleep p5_embed pipeline phase"
        )
        if extra not in queries:
            queries.append(extra)
        if "qnight pipeline phase" not in queries:
            queries.append("qnight pipeline phase")
        queries = queries[:ASK_PLAN_QUERY_MAX]
        top_k = 16
        # Do not pin a single zone: gold facts live in Z5, chatter in Z1.
    idents = [m.group(0) for m in _IDENT_RE.finditer(q0) if "_" in m.group(0)]
    if idents:
        use_graph = True
        for name in idents[:2]:
            if name not in queries and len(queries) < ASK_PLAN_QUERY_MAX:
                queries.append(name)
    return {
        "intent": "heuristic",
        "queries": [x for x in queries if x],
        "zones": zones,
        "use_graph": use_graph,
        "top_k": top_k,
    }


def _score(hit: dict[str, Any]) -> float:
    try:
        v = float(hit.get("score"))  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return v if math.isfinite(v) else 0.0


def _hit_key(hit: dict[str, Any]) -> str:
    for field in _ID_FIELDS:
        v = hit.get(field)
        if v is not None and str(v) != "":
            return f"{field}:{v}"
    ref = hit.get("source_ref") or ""
    pt = hit.get("point") or ""
    if ref or pt:
        identity = json.dumps([str(ref), str(pt)], ensure_ascii=False)
        return "txt:" + hashlib.sha256(identity.encode("utf-8")).hexdigest()
    sc = hit.get("snippet_clean")
    body = ""
    if isinstance(sc, dict):
        body = str(sc.get("evidence") or sc.get("point") or "")
    elif isinstance(sc, str):
        body = sc
    body = body or str(hit.get("snippet") or hit.get("evidence") or "")
    body = " ".join(body.split())
    if body:
        return "hash:" + hashlib.sha1(body.encode("utf-8", "ignore")).hexdigest()[:16]
    return f"obj:{id(hit)}"


def merge_hit_lists(groups: list[list[dict[str, Any]]], top_k: int) -> list[dict[str, Any]]:
    best: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for group in groups:
        if not isinstance(group, list):
            continue
        for hit in group:
            if not isinstance(hit, dict):
                continue
            key = _hit_key(hit)
            prev = best.get(key)
            score = _score(hit)
            if prev is None:
                best[key] = hit
                order.append(key)
            elif score > _score(prev):
                best[key] = hit
    ranked = sorted(
        (best[k] for k in order),
        key=_score,
        reverse=True,
    )
    cap = _clamp_top_k(top_k, ASK_TOP_K_DEFAULT)
    return ranked[:cap]


def _one(s: Any, n: int) -> str:
    return " ".join(str(s or "").split())[:n]


def _snippet_fields(h: dict[str, Any]) -> tuple[Any, Any]:
    sc = h.get("snippet_clean")
    if isinstance(sc, dict):
        point = sc.get("point") or h.get("point") or ""
        text = sc.get("evidence") or h.get("snippet") or h.get("evidence") or point
        return point, text
    if isinstance(sc, str) and sc.strip():
        return h.get("point") or "", sc
    point = h.get("point") or ""
    text = h.get("snippet") or h.get("evidence") or point
    return point, text


def build_ask_context(
    hits: list[dict[str, Any]],
    graph_hits: list[dict[str, Any]] | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    sources: list[dict[str, Any]] = []
    ctx_lines: list[str] = []
    hits = [h for h in hits if isinstance(h, dict)]
    graph_hits = [g for g in graph_hits if isinstance(g, dict)] if isinstance(graph_hits, list) else []
    for i, h in enumerate(hits, 1):
        point, text = _snippet_fields(h)
        src_ref = " ".join(str(h.get("source_ref") or h.get("source_friendly") or "").split())
        s_path = h.get("source_path")
        s_line = h.get("source_line_start")
        if (s_path is None or s_line is None) and src_ref:
            _p, _sep, _ln = src_ref.rpartition(":")
            if _sep and _ln.isdigit():
                s_path = s_path if s_path is not None else _p
                s_line = s_line if s_line is not None else int(_ln)
        pt = _one(point, 160)
        tx = _one(text, 620)
        if tx and tx != pt:
            ctx_lines.append(f"[{i}] {pt} — {tx}")
        else:
            ctx_lines.append(f"[{i}] {pt}")
        sources.append({
            "n": i,
            "raw_turn_id": h.get("raw_turn_id"),
            "chunk_id": h.get("chunk_id") or h.get("id"),
            "zone": h.get("zone"),
            "score": h.get("score"),
            "source_ref": src_ref,
            "source_path": s_path,
            "source_line_start": s_line,
            "writer": h.get("writer"),
            "snippet": _one(text, 220),
        })
    if graph_hits:
        for j, g in enumerate(graph_hits[:8], 1):
            name = g.get("qualified_name") or g.get("name") or ""
            kind = g.get("kind") or "symbol"
            fp = g.get("file_path") or ""
            ln = g.get("start_line")
            ref = f"{fp}:{ln}" if fp and ln is not None else fp
            ctx_lines.append(f"[G{j}] {_one(name, 120)} ({kind}) — {_one(ref, 200)}")
            sources.append({
                "n": f"G{j}",
                "chunk_id": None,
                "zone": None,
                "score": None,
                "source_ref": ref,
                "source_path": fp or None,
                "source_line_start": ln,
                "writer": "graph",
                "snippet": _one(f"{kind} {name}", 220),
            })
    return ctx_lines, sources


def _stamp_pre(
    pre: dict[str, Any],
    pre_list: list[dict[str, Any]],
    query_errors: list[dict[str, Any]],
) -> dict[str, Any]:
    out = dict(pre or {})
    if pre_list:
        out["pre_list"] = pre_list
    if query_errors:
        out["query_errors"] = query_errors
    return out


def _checked_pre(value: Any) -> dict[str, Any]:
    """Validate the retrieval boundary without mutating a cached response."""
    if not isinstance(value, dict):
        return {"ok": False, "error_name": "QUERY_RESPONSE_INVALID",
                "error": "pre_search response must be an object"}
    out = dict(value)
    if out.get("ok"):
        raw_hits = out.get("hits")
        if raw_hits is None:
            raw_hits = []
        if not isinstance(raw_hits, list):
            return {**out, "ok": False, "error_name": "QUERY_RESPONSE_INVALID",
                    "error": "pre_search hits must be a list", "hits": []}
        hits = [h for h in raw_hits if isinstance(h, dict)]
        if raw_hits and not hits:
            return {**out, "ok": False, "error_name": "QUERY_RESPONSE_INVALID",
                    "error": "pre_search hits contain no valid objects", "hits": []}
        out["hits"] = hits
        if len(hits) != len(raw_hits):
            out["invalid_hit_count"] = len(raw_hits) - len(hits)
    for field in ("retrieval_trace", "hit_gate"):
        if field in out and not isinstance(out[field], dict):
            out[field] = {}
    if "graph_hits" in out:
        raw_graph = out["graph_hits"]
        out["graph_hits"] = [g for g in raw_graph if isinstance(g, dict)] if isinstance(raw_graph, list) else []
    return out


def run_planned_retrieval(
    question: str,
    body: dict[str, Any],
    *,
    handle_pre_search,
    graph_presearch=None,
    planner_text: str | None = None,
) -> dict[str, Any]:
    """Host loop: parse planner JSON (or heuristic) then run pre_search."""
    plan = parse_planner_text(planner_text or "", question)
    source = "llm"
    if plan is None:
        plan = heuristic_plan(question)
        source = "heuristic"
    user_zone = body.get("zone") if "zone" in body else body.get("zones")
    if "zone" in body or "zones" in body:
        if isinstance(user_zone, str):
            raw_z = [user_zone]
        elif isinstance(user_zone, (list, tuple)):
            raw_z = user_zone
        else:
            kind = type(user_zone).__name__
            return {
                "ok": False,
                "pre": {
                    "ok": False,
                    "error_name": "BAD_ZONE_TYPE",
                    "error": f"zone must be str or list, got {kind}",
                    "reason": f"zone must be str or list, got {kind}",
                    "allowed_zones": list(ALLOWED_ZONES),
                },
                "plan": plan,
                "plan_source": source,
                "hits": [],
                "graph_hits": [],
                "ctx_lines": [],
                "sources": [],
                "note": "BAD_ZONE_TYPE",
                "fallback_used": False,
            }
        zones: list[str] = []
        rejected: list[str] = []
        for item in raw_z:
            z = str(item or "").strip().upper()
            if not z:
                continue
            if z in ALLOWED_ZONES:
                if z not in zones:
                    zones.append(z)
            elif z not in rejected:
                rejected.append(z)
        if rejected and not zones:
            allowed = ", ".join(ALLOWED_ZONES)
            bad = ", ".join(rejected)
            return {
                "ok": False,
                "pre": {
                    "ok": False,
                    "error_name": "ZONE_NOT_ALLOWED",
                    "error": f"zone not allowed: {bad}; allowed: {allowed}",
                    "reason": f"zone not allowed: {bad}; allowed: {allowed}",
                    "rejected_zones": rejected,
                    "allowed_zones": list(ALLOWED_ZONES),
                },
                "plan": {**plan, "zones": [], "rejected_zones": rejected},
                "plan_source": source,
                "hits": [],
                "graph_hits": [],
                "ctx_lines": [],
                "sources": [],
                "note": f"ZONE_NOT_ALLOWED: {bad}",
                "fallback_used": False,
            }
        plan["zones"] = zones
        if rejected:
            plan["rejected_zones"] = rejected
            plan["zone_note"] = "ignored invalid zones: " + ", ".join(rejected)
    req_k = body.get("top_k")
    if req_k is not None:
        # Retain the established recall floor; invalid numeric input cannot crash Ask.
        floor = _clamp_top_k(plan.get("top_k"), ASK_TOP_K_DEFAULT)
        plan["top_k"] = max(_clamp_top_k(req_k, floor), floor)
    groups: list[list[dict[str, Any]]] = []
    last_pre: dict[str, Any] = {}
    pre_list: list[dict[str, Any]] = []
    query_errors: list[dict[str, Any]] = []
    for q in plan["queries"]:
        pre_body: dict[str, Any] = {
            "query": q,
            "agent_id": body.get("agent_id") or "ask",
            "top_k": plan["top_k"],
        }
        if plan["zones"]:
            pre_body["zones"] = plan["zones"]
        try:
            pre = _checked_pre(handle_pre_search(pre_body))
            if pre.get("error_name") == "QUERY_RESPONSE_INVALID":
                query_errors.append({"query": q, "error": pre["error"]})
        except Exception as exc:
            err = err_type_and_tail(exc, 240)
            query_errors.append({"query": q, "error": err})
            pre = {
                "ok": False,
                "error_name": "QUERY_FAILED",
                "error": err,
                "query": q,
            }
        if isinstance(pre, dict):
            copied = dict(pre)
            last_pre = copied
            pre_list.append(copied)
            if copied.get("ok"):
                groups.append(list(copied.get("hits") or []))
    if not groups and last_pre and not last_pre.get("ok"):
        return {
            "ok": False,
            "pre": _stamp_pre(last_pre, pre_list, query_errors),
            "plan": plan,
            "plan_source": source,
            "hits": [],
            "graph_hits": [],
            "ctx_lines": [],
            "sources": [],
            "fallback_used": False,
        }
    if groups and last_pre and not last_pre.get("ok"):
        for p in reversed(pre_list):
            if p.get("ok"):
                last_pre = dict(p)
                break
    last_pre = _stamp_pre(last_pre, pre_list, query_errors)
    hits = merge_hit_lists(groups, plan["top_k"])
    fallback_used = False
    fallback_attempted = False
    if not hits:
        fallback_attempted = True
        last_pre = dict(last_pre or {})
        last_pre["fallback_attempted"] = True
        fb_body: dict[str, Any] = {
            "query": question,
            "agent_id": body.get("agent_id") or "ask",
            "top_k": plan["top_k"],
            "fts_only": True,
        }
        if plan["zones"]:
            fb_body["zones"] = plan["zones"]
        try:
            pre_fb = _checked_pre(handle_pre_search(fb_body))
            if not pre_fb.get("ok"):
                last_pre["fts_fallback_error"] = str(pre_fb.get("error") or pre_fb.get("error_name") or "query failed")[:240]
        except Exception as exc:
            last_pre["fts_fallback_error"] = err_type_and_tail(exc, 240)
            pre_fb = None
        if isinstance(pre_fb, dict) and pre_fb.get("ok"):
            fb_hits = list(pre_fb.get("hits") or [])
            if fb_hits:
                hits = merge_hit_lists([fb_hits], plan["top_k"])
                fallback_used = bool(hits)
                last_pre["fallback_used"] = fallback_used
                last_pre["fallback_hits"] = len(hits)
                tr = dict(last_pre.get("retrieval_trace") or {})
                tr["fallback_used"] = True
                tr["mode"] = "fts_fallback"
                last_pre["retrieval_trace"] = tr
        last_pre = _stamp_pre(last_pre, pre_list, query_errors)
    graph_hits: list[dict[str, Any]] = []
    last_pre = dict(last_pre or {})
    if plan.get("use_graph") and callable(graph_presearch):
        gq = " ".join(plan["queries"])
        try:
            raw_meta = graph_presearch(gq, plan["top_k"])
            if not isinstance(raw_meta, dict):
                raise TypeError("graph response must be an object")
            meta = raw_meta
            raw_hits = meta.get("graph_hits")
            if raw_hits is None:
                raw_hits = []
            if not isinstance(raw_hits, list):
                raise TypeError("graph_hits must be a list")
            graph_hits = [g for g in raw_hits if isinstance(g, dict)]
            if len(graph_hits) != len(raw_hits):
                last_pre["graph_invalid_hit_count"] = len(raw_hits) - len(graph_hits)
            last_pre["graph_status"] = meta.get("graph_status")
            last_pre["graph_hits"] = graph_hits
        except Exception as exc:
            last_pre["graph_error"] = err_type_and_tail(exc, 240)
            last_pre["graph_status"] = "error"
    elif isinstance(last_pre.get("graph_hits"), list):
        graph_hits = list(last_pre.get("graph_hits") or [])
    ctx_lines, sources = build_ask_context(hits, graph_hits if plan.get("use_graph") else None)
    return {
        "ok": True,
        "pre": last_pre,
        "plan": plan,
        "plan_source": source,
        "hits": hits,
        "graph_hits": graph_hits,
        "ctx_lines": ctx_lines,
        "sources": sources,
        "fallback_used": fallback_used,
        "fallback_attempted": fallback_attempted,
    }
