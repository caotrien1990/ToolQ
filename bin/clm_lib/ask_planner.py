# Planner-JSON host for Ask: LLM (or heuristic) plans queries/zones;
# Python runs pre_search; a second completion writes the answer.
from __future__ import annotations

import hashlib
import json
import math
import os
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
    intent = truncate_excerpt(" ".join(str(obj.get("intent") or "").split()), 160)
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


def _askfix_s10_enabled() -> bool:
    """S10 merge flag (CLM_ASKFIX_S10, default off). Same truthy set as
    routes_read._env_flag: 1/true/on/yes (case-insensitive)."""
    raw = str(os.environ.get("CLM_ASKFIX_S10", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


_S10_ID_SENTINEL = "\U0010FFFF"


def _s10_effective_rank(hit: dict[str, Any]) -> float:
    """Effective ranking value (FLAG-(k)-1 resolution, D-S10-2): the finite
    numeric ranking_score when present, else _score(hit). Never raises."""
    raw = hit.get("ranking_score")
    if isinstance(raw, bool):
        return _score(hit)
    try:
        v = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError):
        return _score(hit)
    return v if math.isfinite(v) else _score(hit)


def _s10_priority(hit: dict[str, Any]) -> int:
    """Finalizer _priority_of replica (routes_read._finalize_hit_ranking):
    int(priority or 1); (TypeError, ValueError) -> 1."""
    try:
        return int(hit.get("priority") or 1)
    except (TypeError, ValueError):
        return 1


def _s10_id_leg(hit: dict[str, Any]) -> str:
    """First present _ID_FIELDS field, str-normalized; slot-(7) sentinel
    iff all three are absent (score_contract.md slot (7), S07 D-S07-2)."""
    for field in _ID_FIELDS:
        v = hit.get(field)
        if v is not None and str(v) != "":
            return str(v)
    return _S10_ID_SENTINEL


def _s10_sort_key(hit: dict[str, Any], ordinal_sentinel: int) -> tuple:
    """S07 total-order key, replicated for the merge (D-S10-1):
    (ranking desc, rrf desc, priority desc, id asc, ordinal asc)."""
    try:
        rrf = float(hit.get("rrf_score") or 0.0)
    except (TypeError, ValueError, OverflowError):
        rrf = 0.0
    o = hit.get("input_ordinal")
    o_leg = o if (isinstance(o, int)
                  and not isinstance(o, bool)) else ordinal_sentinel
    return (-_s10_effective_rank(hit), -rrf, -_s10_priority(hit),
            _s10_id_leg(hit), o_leg)


def _merge_hit_lists_s10(
    groups: list[list[dict[str, Any]]], top_k: int
) -> list[dict[str, Any]]:
    """Flag-on merge (S10): total-order sort + namespaced dedup + tag union.

    Dedup winner = the hit that would sort first among duplicates (single
    key function shared with the final sort; equal full keys keep first).
    Winner dicts receive retrieval_tags (sorted group ordinals, unioned
    across duplicates + pre-existing tags); loser dicts are untouched.
    """
    all_hits = [h for g in groups if isinstance(g, list) for h in g
                if isinstance(h, dict)]
    ordinals = [h["input_ordinal"] for h in all_hits
                if isinstance(h.get("input_ordinal"), int)
                and not isinstance(h.get("input_ordinal"), bool)]
    sentinel = (max(ordinals) + 1) if ordinals else 0
    best: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    tags: dict[str, set] = {}
    for gi, group in enumerate(groups):
        if not isinstance(group, list):
            continue
        for hit in group:
            if not isinstance(hit, dict):
                continue
            key = _hit_key(hit)
            have: set = set()
            pre = hit.get("retrieval_tags")
            if isinstance(pre, list):
                for t in pre:
                    if isinstance(t, int) and not isinstance(t, bool):
                        have.add(t)
            have.add(gi)
            prev = best.get(key)
            if prev is None:
                best[key] = hit
                order.append(key)
                tags[key] = set(have)
            else:
                tags[key] = tags[key] | have
                if _s10_sort_key(hit, sentinel) < _s10_sort_key(prev, sentinel):
                    best[key] = hit
    ranked = sorted((best[k] for k in order),
                    key=lambda h: _s10_sort_key(h, sentinel))
    for h in ranked:
        h["retrieval_tags"] = sorted(tags[_hit_key(h)])
    cap = _clamp_top_k(top_k, ASK_TOP_K_DEFAULT)
    return ranked[:cap]


def merge_hit_lists(groups: list[list[dict[str, Any]]], top_k: int) -> list[dict[str, Any]]:
    if _askfix_s10_enabled():
        return _merge_hit_lists_s10(groups, top_k)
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


# S06 (RC-5): one choke-point for excerpt truncation + its flag. The rule
# lives here only; every consumer-visible excerpt cut routes through
# truncate_excerpt. Callers normalize first; this function never does.
def askfix_s06_enabled() -> bool:
    """S06 truncation flag (CLM_ASKFIX_S06, default off). Same truthy set as
    _askfix_s03_enabled: 1/true/on/yes (case-insensitive)."""
    raw = str(os.environ.get("CLM_ASKFIX_S06", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def truncate_excerpt(text: Any, limit: int) -> str:
    """Truncate an excerpt to `limit` chars at a valid boundary (S06 / RC-5).

    Single choke-point: every consumer-visible excerpt cut in the ask path
    routes through here. The caller normalizes first (this function does NOT
    normalize); input is coerced with str(text or "").
    Flag CLM_ASKFIX_S06 off (default): legacy hard cut s[:limit], byte-identical
    to the pre-S06 behavior at every call site.
    Flag on: cut at the last sentence boundary (.[!?] + whitespace) at or above
    floor max(40, limit // 3), else the last whitespace at or above the floor,
    else a hard cut at `limit`; exactly one marker (U+2026) is appended.
    Uncut text (len <= limit) is returned as-is with NO marker. Output length
    is at most limit + 1. Re-cutting a marked excerpt is idempotent.
    """
    s = str(text or "")
    if not s:
        return ""
    if len(s) <= limit:
        return s
    if not askfix_s06_enabled():
        return s[:limit]
    if limit <= 0:
        return "…"
    # Re-cut of an already-marked excerpt: strip the single trailing marker
    # before re-cutting so re-cutting is idempotent.
    if s.endswith("…"):
        core = s[:-1]
        if len(core) <= limit:
            return s
        s = core
    floor = max(40, limit // 3)
    # Sentence boundary: last p in [floor, limit] with s[p-1] in ".!?" and
    # s[p] whitespace.
    for i in range(limit - 1, floor - 2, -1):
        if s[i] in ".!?" and s[i + 1].isspace():
            return s[:i + 1] + "…"
    # Word boundary: last whitespace position w in [floor, limit].
    for i in range(limit, floor - 1, -1):
        if s[i].isspace():
            return s[:i].rstrip() + "…"
    return s[:limit] + "…"


def _one(s: Any, n: int) -> str:
    return truncate_excerpt(" ".join(str(s or "").split()), n)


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
    # S15(d): stable 1-based numbering. Flag-on, [n] is the rank of the
    # hit's canonical chunk identity in the SORTED order of the chunk
    # set, so the same set keeps the same numbers regardless of display
    # order. The identity is the same _cid the sources[] entry reports
    # (S12 logic, D-S12-5R/D-S12-6); ties (duplicate identities) break
    # by original position, keeping numbering dense 1..N. Flag-off
    # keeps the legacy position numbering byte-identical.
    _s15_rank = None
    if _askfix_s15_enabled():
        def _s15_key(k: int) -> tuple:
            _h = hits[k]
            if _askfix_s12_enabled():
                _c = _h.get("chunk_id")
                if _c is None and _h.get("source") != "raw_latest_responses":
                    _c = _h.get("id")
            else:
                _c = _h.get("chunk_id") or _h.get("id")
            return (str(_c), k)
        _s15_rank = {k: r + 1 for r, k in enumerate(sorted(range(len(hits)), key=_s15_key))}
    for i, h in enumerate(hits, 1):
        _n = _s15_rank[i - 1] if _s15_rank is not None else i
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
            ctx_lines.append(f"[{_n}] {pt} — {tx}")
        else:
            ctx_lines.append(f"[{_n}] {pt}")
        # S12 unification (D-S12-5R/D-S12-6): flag-on, chunk_id is present
        # exactly when the hit carries it (0 counts as present, matching
        # _hit_key). A hit WITHOUT chunk_id falls back to id — EXCEPT a
        # latest hit (source "raw_latest_responses", whose id is a raw-turn
        # id, not a chunk id): its chunk_id stays None so sources[] never
        # mislabels a raw-turn id as a chunk id. The id fallback for
        # non-latest hits preserves the pinned legacy behavior for id-only
        # producers (test_room_0309_planner pins chunk_id == id). The
        # channel rides along so sources[] tells which channel produced
        # each hit. Flag-off keeps the legacy shape byte-identical.
        if _askfix_s12_enabled():
            _cid = h.get("chunk_id")
            if _cid is None and h.get("source") != "raw_latest_responses":
                _cid = h.get("id")
        else:
            _cid = h.get("chunk_id") or h.get("id")
        _entry = {
            "n": _n,
            "raw_turn_id": h.get("raw_turn_id"),
            "chunk_id": _cid,
            "zone": h.get("zone"),
            "score": h.get("score"),
            "source_ref": src_ref,
            "source_path": s_path,
            "source_line_start": s_line,
            "writer": h.get("writer"),
            "snippet": _one(text, 220),
        }
        if _askfix_s12_enabled():
            _entry["source"] = h.get("source")
        sources.append(_entry)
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


def _askfix_s03_enabled() -> bool:
    """S03 fold flag (CLM_ASKFIX_S03, default off). Same truthy set as
    routes_read._env_flag: 1/true/on/yes (case-insensitive)."""
    raw = str(os.environ.get("CLM_ASKFIX_S03", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def _askfix_s12_enabled() -> bool:
    """S12 identity flag (CLM_ASKFIX_S12, default off). Same truthy set as
    routes_read._env_flag: 1/true/on/yes (case-insensitive)."""
    raw = str(os.environ.get("CLM_ASKFIX_S12", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


def _askfix_s15_enabled() -> bool:
    """S15 provenance/numbering flag (CLM_ASKFIX_S15, default off). Same
    truthy set as routes_read._env_flag: 1/true/on/yes
    (case-insensitive). Retirement: remove the flag + the gated branches
    ONLY after G3b PASS + coordinator disposition + full gate with the
    flag removed (S08/S11 convention)."""
    raw = str(os.environ.get("CLM_ASKFIX_S15", "0") or "").strip().lower()
    return raw in ("1", "true", "on", "yes")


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
    # S03 fold (D13): the requested_zones key is honored when neither legacy
    # key is present. Key-presence precedence ("zone", "zones", then the
    # flag-gated "requested_zones") preserves legacy behavior byte-for-byte,
    # including the BAD_ZONE_TYPE path for a present-but-mistyped legacy key.
    # The existing validation below applies unchanged to the chosen value.
    if "zone" in body:
        _zone_key = "zone"
    elif "zones" in body:
        _zone_key = "zones"
    elif _askfix_s03_enabled() and "requested_zones" in body:
        _zone_key = "requested_zones"
    else:
        _zone_key = None
    user_zone = body[_zone_key] if _zone_key is not None else None
    if _zone_key is not None:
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
                # S10: rescued hits bypass the finalizer (fts_only path);
                # finalize them so the merge sorts by finalizer order.
                # The finalizer's cleanliness filter (dedup/cap) may exclude
                # rescued hits; the rescue contract forbids losing them, so
                # excluded hits are restored below. The finalizer mutates
                # every fb_hits dict in place, so restored hits carry their
                # finalizer-assigned ranking_score either way (D-S10-10).
                if _askfix_s10_enabled():
                    from clm_lib.routes_read import _finalize_hit_ranking
                    _s10_finalized = _finalize_hit_ranking(
                        fb_hits, question, plan["top_k"])
                    _s10_out_ids = {id(h) for h in _s10_finalized}
                    fb_hits = _s10_finalized + [h for h in fb_hits
                                                if id(h) not in _s10_out_ids]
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
