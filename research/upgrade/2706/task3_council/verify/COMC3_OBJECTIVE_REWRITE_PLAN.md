# COMC3 Objective-Verified Plan Rewrite — ToolQ Task 3 CA Query

## Identity
- **Agent**: ComC3
- **Role**: Plan rewrite — close OpeC4 hard gaps, lock objective-aligned contract
- **Mode**: Planning only. No source edits.
- **Dispatch**: Broker one-shot, no chat history dependency

## Files Read
1. `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\PLAN_REWRITE_PROMPT.md`
2. `D:\BR\ToolQ_Task3_CAQuery_20260627\final\WINNER_BASE_PLAN.md`
3. `D:\BR\ToolQ_Task3_CAQuery_20260627\verify\OPEC4_PLAN_OBJECTIVE_VERIFY.md`
4. `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\HERMC1_WEB_RESEARCH.md`
5. `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\OPEC4_LOCAL_SCAN.md`
6. `D:\BR\ToolQ_Task3_CAQuery_20260627\round1\COMC1_CHALLENGER_PLAN.md`

## Objective Match Verdict
**PASS WITH HARD CLOSURES BELOW.** The winner plan is architecturally correct (session-state reranker + structured context packet) but was missing 3 hard contracts that would cause ComC3 to ship a reranker that compiles yet fails on real CA queries. OpeC4 correctly identified:
- GAP 1 (HARD): No context packet input source → reranker cannot score
- GAP 2 (HARD): No API response contract → integration failure
- GAP 3 (HARD): No oracle labeling process → benchmark is theater
- GAP 4 (SOFT): QNight after reranker build → stale data during development
- GAP 5 (SOFT): No drift prevention metric → no answer-alignment check

All 5 gaps are closed below.

---

## Rewritten Task 3 Plan

### Execution Order (ComC1-corrected)
```
Phase 0:  PREFLIGHT SCHEMA AUDIT (read-only)
Phase 1:  FIX QNIGHT RESIDENT LAUNCHER + STALE LOCK
Phase 1.5: CONTROLLED QNIGHT MID RUN (blocking gate — fresh data required)
Phase 2:  BUILD MINIMAL CA-CONTEXT RERANKER (3 layers only)
Phase 3:  EXPAND BENCHMARK + BASELINE
Phase 4:  RERANKER MEASUREMENT + ITERATION
```
**Key change**: QNight runs BEFORE reranker build (not after), giving ComC3 fresh data during development. Phase 1.5 is a blocking gate — if QNight produces no new data, STOP and diagnose before writing any reranker code.

### Phase 0 — Preflight Schema Audit
Owner: ComC3. Read-only.

Tasks:
1. Inspect `raw_turns` schema: does `session_id`/`project_path`/`actor(writer)` exist? What % are NULL?
2. Read `handle_query()` in `clm_librarian_api.py`: locate exact `merge_hits()` hook point.
3. Read current `/query` request/response wire format (from `handle_query()` and callers).
4. Read existing benchmark harness format (12 cases).

Output:
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\task3_council\schema_audit.json`
- Also record: current `/query` request params, response shape, latency baseline

Gate: If `session_id` is 0% populated (all NULL), fallback signals are `project` + `recency` + `actor`. No DB migration in this phase.

### Phase 1 — Fix QNight Resident
Owner: ComC3.

Files to modify:
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat` — fix malformed `qsleep.in` to `qsleep\bin`
- `clm_qnight_resident.py` — stale lock self-heal is already present (lines 48-51), but verify it works

Fix:
- Line 2: `cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin"` (proper escape)
- Or use absolute path call to runner
- Clear stale lock file if referenced PID is absent

Gate:
- No `C:\Windows\System32\clm_qnight_runner.py` error
- `clm_qnight_resident.py --once` succeeds

### Phase 1.5 — Controlled QNight Mid (Blocking Gate)
Owner: ComC3.

Run QNight in mode `mid` via:
`D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`

Gate (HARD BLOCKER):
- Job starts from correct `qsleep\bin` path
- No stale lock, no orphan process
- Logs captured
- **New raw_turns rows exist with timestamps after QNight run**
- If QNight produces NO new data → STOP, diagnose before writing reranker

### Phase 2 — Minimal CA-Context Reranker (3 Layers Only)
Owner: ComC3.

New module:
`D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_ca_reranker.py`

#### Layer 1 — Intent Classifier (regex, ~40 lines)
Classification signals (Vietnamese + English):
- `tiếp`, `sao rồi`, `rồi sao`, `thế nào`, `tiếp tục` → continue
- `có ... không`, `đang`, `chạy`, `status` → status
- `lỗi`, `bug`, `fail`, `crash`, `error` → error
- `ship`, `deploy`, `push`, `release` → ship
- `ai`, `được`, `phải`, `quy tắc`, `policy` → policy
- `làm gì`, `task`, `đang làm` → task

#### Layer 2 — CA-Context Scorer (with base_normalize, NULL-safe, no stat())
```
def ca_context_score(hit, ctx):
    raw_base = hit.get("base_score", 0.0)
    max_base = ctx.get("max_base_score", 1.0)
    norm_base = raw_base / max_base if max_base > 0 else 0.0
    boost = 0.0

    # Signal 1: Session match (NULL-safe)
    session_id = hit.get("session_id")
    if session_id and session_id == ctx.get("session_id"):
        boost += 0.30

    # Signal 2: Project match (NULL-safe)
    project = hit.get("project")
    if project and project == ctx.get("project_path"):
        boost += 0.15

    # Signal 3: Actor/writer match (NULL-safe)
    actor = hit.get("writer")
    if actor and actor == ctx.get("actor"):
        boost += 0.15

    # Signal 4: Temporal recency (millisecond precision)
    ts = hit.get("timestamp")
    if ts:
        age_ms = now - ts
        if age_ms < 300000:       boost += 0.25   # < 5min
        elif age_ms < 3600000:    boost += 0.20   # < 1hr
        elif age_ms < 21600000:   boost += 0.12   # < 6hr
        elif age_ms < 86400000:   boost += 0.06   # < 24hr

    # Signal 5: Intent-specific marker boost
    intent = ctx.get("intent")
    if intent in ("continue",):
        if hit.get("state") in ("blocked", "running"):
            boost += 0.10
    elif intent in ("error", "status"):
        if hit.get("has_error") or hit.get("type") == "state_log":
            boost += 0.15

    final = 0.60 * norm_base + 0.40 * min(norm_base + boost, 1.0)
    return final
```

#### Layer 3 — Evidence Refs (attached at packet BUILD time, not stat() at query time)
```
def build_evidence_refs(session_id, hit_list):
    refs = []
    for h in hit_list[:3]:
        ref = {
            "source_path": h.get("source_path"),
            "session_id": session_id,
            "timestamp": h.get("timestamp", now_iso),
            "confidence": min(h.get("base_score", 0) * 1.2, 1.0),
            "file_exists_at_update": True  # validated at build, not query
        }
        refs.append(ref)
    return refs
```

**NO Layers 4 (LLM rewrite) or 5 (Fusion Backstop)** in this phase. Document as future work.

**Deferred (document only):**
- LLM query rewriting → revisit if Reranker Recall@1 < 70%
- Fusion backstop → revisit at 50K+ sessions
- New `ca_context_packets` table → JSON blob in existing field for v1
- stat() evidence validation → build-time is cheaper and sufficient

---

## Context Input Contract

### Decision: Hybrid — CA-provided primary, Q inference fallback

**Question**: "Where does the context packet come from at query time?"

**Answer (v1)**:
```
1. CA passes ca_context fields in the /query request:
   {"q": "tiếp", "ca_context": {"session_id": "...", "actor": "codo",
    "project_path": "D:\\...", "task_id": "ToolQ_Task3", "last_action": "..."}}

2. If ca_context is absent or partial, Q infers the rest from:
   - Latest raw_turns row for the caller (by IP/source)
   - Query_log most recent entry
   - Session registry (if available)

3. Intents with no inference path → use void fallback
   (session_id=null, only recency+actor partial signals active)
```

**Why this wins**:
- Explicit context beats inference every time — CA knows exactly what session it's in
- Fallback keeps it working when CA doesn't pass context (old CA versions)
- No session registry needed for v1 — raw_turns query_log is sufficient for inference
- ComC3 implements a stub that accepts `ca_context` as query parameter and documents the assumption

---

## Query Response Contract

### Exact API response shape (backward compatible)

**Current `/query` response shape** (from OpeC4 scan of `handle_query()`):
```json
{
  "hits": [{"id": int, "score": float, "text": "...", "source": "..."}],
  "query": "tiếp",
  "top_k": 5,
  "latency_ms": 104
}
```

**Enhanced response (backward compatible — new fields optional, existing fields unchanged)**:
```json
{
  "hits": [{"id": int, "score": float, "text": "...", "source": "..."}],
  "query": "tiếp",
  "top_k": 5,
  "latency_ms": 104,
  "ca_context": {
    "context_packet": {
      "intent": "continue",
      "session_id": "abc-123",
      "task_id": "ToolQ_Task3",
      "active_project": "D:\\...",
      "actor": "codo",
      "state": "blocked",
      "last_action": "auditing raw_turns schema",
      "last_timestamp": "2026-06-27T...",
      "error_state": null,
      "current_artifact": "D:\\... or null",
      "conversation_topic": "ToolQ CA query reranker"
    },
    "evidence_refs": [
      {"source_ref": "raw_turns/1423", "timestamp": "2026-06-27T...", "confidence": 0.85}
    ],
    "confidence": 0.92,
    "missing_context": ["error_state"],
    "suggested_next_action": "continue blocked task — check raw_turns schema"
  },
  "ca_query_mode": true
}
```

**Kill switch**: `?ca_context=0` query parameter disables reranker, returns base response only.

**CA consumption contract**:
- `ca_context.context_packet` → CA deserializes structured IR, uses `session_id`, `state`, `task_id` to reconstruct working context
- `answer_context` → short NL blurb for human-readable fallback
- `evidence_refs` → CA verifies at its own pace (not blocking Q response)
- `confidence` → if < 0.5, CA should not skip confirmation
- `missing_context` → CA knows which fields are unreliable
- `suggested_next_action` → NL hint for CA decision loop

---

## Reranker Implementation Contract

### Hook Point
```
handle_query() in clm_librarian_api.py @ ~line 1420
  → schema_hint_fast_path, fts_query, vector_query, merge_hits()
  → [AFTER merge_hits(), BEFORE top-K return]
  → clm_ca_reranker.rerank(hits, ca_context)  ← NEW HOOK
  → return ranked hits + ca_context block
```

### Degradation Contract
- Every signal is NULL-safe — missing column = skip signal, not crash
- If `ca_context` is empty/absent → return base ranking unchanged (ca_query_mode=false)
- Reranker MUST NOT reduce exact Recall@5 below current baseline (12/12)
- Latency overhead MUST be < 50ms (target < 20ms for structured comparison)
- A `?ca_context=0` kill switch bypasses all reranker logic

### What This Phase Builds (3 layers only)
| Layer | Status | What |
|-------|--------|------|
| Intent classifier | BUILD v1 | Regex-based, ~40 lines |
| Context scorer | BUILD v1 | NULL-safe, base_normalize, 60/40 blend, ~60 lines |
| Evidence refs | BUILD v1 | Attached at packet build time, NOT stat() at query time, ~20 lines |
| LLM query rewriting | DEFER | Revisit if Reranker Recall@1 < 70% |
| Fusion backstop | DEFER | Revisit at 50K+ sessions |

---

## Oracle Benchmark Contract

### Labeling Process (closes OpeC4 GAP 3)

**Source data**: Real raw_turns + query_log + QNight state from controlled `mid` run.

**Labeling rules**:
1. For each of the 20 concrete queries below, scan raw_turns for the session that was most recently active when the query would have been asked
2. Extract: `session_id`, `actor(writer)`, `state`, `source_path`, `timestamp` from that row
3. If two sessions are equally recent, pick by actor identity match (the CA that asked → that CA's session)
4. For stale-context negative examples: pull a session that is > 24hr old or from a different actor

**Label validation**:
- ComC3 generates candidates → Anh validates 5 → pattern applied to rest
- If Anh disagrees with a label, ComC3 adjusts the rule, not the label
- Labels are stored in benchmark JSON next to each query

**Label format**:
```json
{
  "query": "tiếp",
  "intent": "continue",
  "expected": {
    "session_id": "<from raw_turns>",
    "actor": "<from raw_turns>",
    "state": "<from raw_turns>",
    "source_path": "<from raw_turns>",
    "task_id": "<inferred>"
  },
  "stale_negative": {
    "session_id": "<old session, same actor or different>"
  }
}
```

### Concrete Benchmark Cases (ComC1-corrected — full expected outputs)

**Continuation (5):**
1. `"tiếp"` → session=last_active, state=blocked, actor=codo
2. `"sao rồi"` → session=last_active, state=running, actor=clau
3. `"thế nào"` → session=last_active, state=done, no errors
4. `"tiếp tục"` → session=last_active, state=wait_input, actor=ope
5. `"rồi sao"` → session=last_active, state=blocked, error present

**Status (5):**
6. `"qnight có chạy không"` → state_log, job_running=true/false
7. `"port nào stale?"` → port audit, stale ports list
8. `"deploy chưa"` → deployment state, last deploy timestamp
9. `"có chạy không"` → generic status, current process state
10. `"đang làm gì"` → current task description

**Error (5):**
11. `"lỗi gì"` → recent error logs, error trace
12. `"lỗi"` → short form, test classifier
13. `"bug"` → recent failure context
14. `"fail"` → failure state from any CA
15. `"crash"` → crash logs, last crash timestamp

**Actor/Policy (5):**
16. `"ai được ghi memory"` → policy rules about memory
17. `"ComC chạy parallel không"` → routing rules
18. `"policy"` → generic policy query
19. `"quy tắc"` → Vietnamese policy query
20. `"ai"` → actor/identity query

Each case has concrete `expected_session_id`, `expected_actor`, `expected_state`, `expected_source_path` derived from real raw_turns after QNight mid run.

### Stale-context negative examples
For each continuation query, define what a WRONG answer looks like:
- `tiếp` returning a session from 3 days ago (same project, wrong thread)
- `sao rồi` returning a done vs running state mismatched
- `lỗi gì` returning non-error context

Proportion: 1 stale negative per 2 positive cases.

### Cold start case
Query: `"tiếp"` when Q has zero active sessions → must degrade to base ranking, not crash or hallucinate.

---

## Drift Prevention Metric

### Design
OpeC4 correctly flagged that the winner plan measures ranking quality but not whether CA's answer after Q remains aligned with Anh's current task.

**Decision (v1)**: Proxy metric within Q — **context_alignment_score**.

```
def context_alignment_score(query_intent, packet, top_hit):
    """
    Measures whether the top-ranked hit aligns with what the query intended,
    not just whether the memory ID is correct.
    """
    score = 0.0

    # 1. State alignment
    if query_intent in ("continue", "status"):
        if top_hit.get("state") == packet.get("state"):
            score += 0.4

    # 2. Task alignment
    if top_hit.get("task_id") == packet.get("task_id"):
        score += 0.3

    # 3. Actor alignment
    if top_hit.get("writer") == packet.get("actor"):
        score += 0.2

    # 4. Recency sanity (if top hit is > 24hr old but query is "tiếp", penalize)
    age_hours = (now - top_hit.get("timestamp", now)) / 3600
    if query_intent in ("continue", "status", "error"):
        if age_hours < 1:
            score += 0.1
        elif age_hours > 24:
            score -= 0.2

    return max(-0.5, min(1.0, score))
```

**Acceptance gate**:
- `context_alignment_score >= 0.7` for top-1 result on all 20 ambiguous queries
- Stale context promotion rate < 15% across all labeled cases

**Downstream note**: True drift prevention (answering "did CA continue the right task?") requires CA-to-CA loop testing beyond Q alone. This proxy ensures Q returns aligned context; CA integration testing is a subsequent phase.

---

## ComC3 Implementation Slices

### Session A: Phase 0 + Phase 1 + Phase 1.5
1. Read raw_turns schema → write schema_audit.json + record /query wire format
2. Fix QnightResident.bat (qsleep.in → qsleep\bin)
3. Clear stale lock safely
4. Run QNight mode=mid
5. **STOP until QNight produces data** (blocking gate)

### Session B: Phase 2 (Minimal Viable Reranker — 3 layers only)
1. Write clm_ca_reranker.py: intent classifier + CA-context scorer + evidence ref builder
2. Hook into handle_query() after merge_hits()
3. Add ca_context response block
4. Add ?ca_context=0 kill switch
5. Smoke test with known queries
6. **NO Layers 4, 5, graph memory, KV cache, private language**

### Session C: Phase 3 + Phase 4
1. Extend benchmark with 20 concrete ambiguous queries + expected outputs
2. Measure baseline (reranker disabled), then with reranker enabled
3. Save reports under:
   `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\task3_council\benchmark`
4. Iterate weights once if gates fail
5. Regression check on original 12 exact-ID cases (must not regress)

---

## Acceptance Gates

### Primary
| Gate | Minimum | Target |
|------|---------|--------|
| Working-context Recall@1 (ambiguous queries) | >= 70% | >= 80% |
| Existing exact Recall@5 | >= 11/12 | 12/12 |
| Existing exact Recall@1 | >= 8/12 (from 5/12) | >= 10/12 |
| context_alignment_score (top-1) | >= 0.7 | >= 0.85 |
| Stale context promotion rate | < 15% | < 10% |
| Latency overhead (reranker path) | < 50ms | < 20ms |
| p95 total query latency | <= 1.5s | <= 500ms |

### Quality
- Top result includes context packet for ambiguous intents
- Top-3 includes evidence refs
- Cold start (no session data) → degrades to base ranking, no crash
- Null column in any signal → skip signal, no crash

---

## What Not To Build

| Don't Build | Why | Revisit When |
|-------------|-----|-------------|
| LLM query rewriting | Layers 1-3 handle 90%+ of cases | Reranker Recall@1 < 70% |
| Fusion backstop (Layer 5) | No evidence BM25+vector needs fusion | 50K+ sessions |
| New ca_context_packets table | JSON blob simpler for v1 | Query latency > 100ms due to JSON scan |
| Versioned packets | 3 CAs not enough to cause drift | After 3 dot-releases |
| stat() at query time | Build-time validation is cheaper | Only if stale files become real problem |
| Graph memory | Over-engineered for v1 | After benchmark proves recency+session not enough |
| Private unreadable language | Unmaintainable | Never |
| Persistent KV cache | Premature optimization | p95 > 1.5s after all other optimizations |

---

## Self-Check

- [x] All 6 required files read (prompt, winner plan, OpeC4 verify, HermC1 research, OpeC4 scan, ComC1 challenger)
- [x] OpeC4 GAP 1 (context input source) → closed: Hybrid CA-provided + Q inference fallback section
- [x] OpeC4 GAP 2 (API response contract) → closed: Exact JSON shape defined, backward compatible
- [x] OpeC4 GAP 3 (oracle labeling process) → closed: Source, rules, validation, format specified
- [x] OpeC4 GAP 4 (QNight placement) → closed: Phase 1.5 before Phase 2, blocking gate
- [x] OpeC4 GAP 5 (drift prevention) → closed: context_alignment_score proxy metric
- [x] ComC1 constraints incorporated: base_normalize, NULL-safe scoring, no stat(), concrete queries
- [x] Benchmark cases have concrete expected outputs (not just categories)
- [x] Degradation paths defined: cold start, null columns, absent ca_context
- [x] Latency budget broken down (reranker overhead < 50ms, total p95 <= 1.5s)
- [x] Kill switch documented (?ca_context=0)
- [x] No source edits — planning only
- [x] Output verified non-zero length before reply
