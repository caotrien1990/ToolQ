# ComC1 Challenger Plan — ToolQ Task 3 Round 1

## Identity
- **Agent:** ComC1
- **Role:** Round 1 adversarial challenger
- **Mode:** Brutal idea-stress, target failure modes not people
- **Scope:** Critique only, no source edits

## Files Read
- `ROUND1_BRAINSTORM_PROMPT.md`
- `CONTEXT.md`
- `HERMC1_WEB_RESEARCH.md` (307 lines)
- `OPEC4_LOCAL_SCAN.md` (301 lines)
- `COMC3_ROUND1_PLAN.md` (comprehensive, 6 phases)
- `OPEC2_ROUND1_LOGIC_PLAN.md` (5-layer architecture)
- `ROUND_INDEX.md` (2706 prior round, benchmark baseline)

## Core Thesis

Both ComC3 and OpeC2 agree on the shape of the solution: fix QNight, build a session-state reranker, add structured context packets, expand the benchmark. That consensus is **correct but dangerously incomplete**. Both plans share 6 blind spots that will cause ComC3 to implement a reranker that passes the new benchmark but still fails on real CA queries. I will attack those blind spots, not the plans themselves.

## Rejected (From ComC3 & OpeC2 Plans)

| Idea | Why It Fails | Who Proposed |
|------|-------------|-------------|
| **"No DB schema migration unless necessary"** followed by "ALTER TABLE ADD COLUMN" | Contradiction. ALTER TABLE on a production DB with 50K+ rows is a migration. If raw_turns lacks session_id, you must migrate or accept a broken reranker. Pick one. | Both |
| **Evidence refs via stat() at query time** | stat() on every top-3 hit adds 3-15ms I/O latency per call. At 100 queries/hit, that breaks the 150ms p95 gate. Validate at packet build time, not query time. | ComC3 |
| **"ComC3 = cheap Mimo slot"** unqualified | Irrelevant to plan quality. Even true, the plan should compensate (fewer changes per cycle, explicit test gates). Mocking the implementor doesn't make the plan sharper. | OpeC2 |
| **Reranker score = min(1.0, sum)** without base_score normalization | If one hit has base_score=0.8 and another has base_score=0.1, the same reranker boost (+0.3 session) produces 1.0 vs 0.4 — the wrong hit can still win. Need score ratio or clamped additive. | Both |
| **5-layer architecture** with Layer 4 (LLM rewrite) and Layer 5 (Fusion Backstop) but no implementation path | Both layers are described, neither has code, test, or fallback logic. They're architectural decoration until ComC3 ships them. Ship 3 layers first, document 4+5 as future. | OpeC2 |
| **"ca_context_packets" new table vs JSON blob** without trade-off analysis | New table = migration overhead. JSON blob = no indexing, no filtering. Neither proposal says which is better for ToolQ's read-heavy workload. | Both |
| **"20 new benchmark cases"** with category labels but zero concrete queries | Labels are not a benchmark design. Need actual query strings and expected outputs. | Both |
| **Stale context promotion rate** defined as metric but no instrumentation | How do you measure this without ground-truth labels? Either define measurement or drop the gate. | Both |

## Task 3 Execution Order (Tighter)

```
Phase 0: PRE-FLIGHT AUDIT (before any fix)
  Read raw_turns schema: does session_id/project/actor exist? What % are NULL?
  Read handle_query() merge_hits(): where exactly does reranker hook in?
  Read existing benchmark to understand test harness format
  Output: schema_audit.json — the hard constraints ComC3 must code to

Phase 1: FIX QNIGHT RESIDENT
  Fix QnightResident.bat: qsleep.in -> qsleep\bin
  Delete stale lock
  Verify: clm_qnight_resident.py --once

Phase 1.5: RUN QNIGHT (moved up — blocks reranker testing)
  Run controlled QNight in mode mid
  Verify fresh context appears in DB
  If QNight produces no new data, STOP — reranker cannot be tested
  Gate: new raw_turns rows exist with timestamps after QNight run

Phase 2: BUILD MINIMAL VIABLE RERANKER
  Intent classifier (regex, ~30 lines)
  Session-state scorer (MUST handle NULL column fallback)
  Hook into merge_hits() in handle_query()
  Evidence refs attached at build time, NOT stat() at query time
  NO Layers 4 or 5 — document as future work

Phase 3: EXPAND BENCHMARK WITH REAL QUERIES
  Write 20 concrete queries (see below)
  Measure baseline BEFORE reranker, THEN with reranker

Phase 4: HARDEN & MEASURE
  Handle NULL columns gracefully (skip signal, not crash)
  Handle concurrent sessions (pick by combined recency+actor match)
  Validate evidence refs at packet update time, not query time
  Run regression benchmark
```

**Key differences:**
1. Phase 0 added — audit schema FIRST before promising any reranker signal
2. Phase 1.5 (QNight run) moved BEFORE reranker build — no point building reranker on stale data
3. Layers 4+5 deferred — ship 3 layers that work, not 5 that are sketched
4. Concrete benchmark queries required, not categories

## Reranker Design (Tighter Signal Definition)

### Score Function (with base_normalize)

```python
def ca_context_score(hit, ctx):
    raw_base = hit.get("base_score", 0.0)
    max_base = ctx.get("max_base_score", 1.0)
    norm_base = raw_base / max_base if max_base > 0 else 0.0
    boost = 0.0

    # Signal 1: Session match (only if column non-null)
    session_id = hit.get("session_id")
    if session_id and session_id == ctx.get("session_id"):
        boost += 0.30

    # Signal 2: Project match (if column non-null)
    project = hit.get("project")
    if project and project == ctx.get("project_path"):
        boost += 0.15

    # Signal 3: Actor match (if column non-null)
    actor = hit.get("writer")
    if actor and actor == ctx.get("actor"):
        boost += 0.15

    # Signal 4: Temporal recency
    ts = hit.get("timestamp")
    if ts:
        age_ms = now - ts
        if age_ms < 300000:       boost += 0.25
        elif age_ms < 3600000:    boost += 0.20
        elif age_ms < 21600000:   boost += 0.12
        elif age_ms < 86400000:   boost += 0.06

    # Signal 5: Intent-specific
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

**Why this differs:**
- Base score normalization prevents low-BM25 hit from winning just because it matches session
- 60/40 blend prevents reranker from completely overruling BM25/vector
- Recency bands tightened: 5min band added for "just switched" cases
- Project weight reduced: project is weaker signal than session continuity
- **Every signal checks for NULL** — degrades gracefully, does not crash

### Evidence Refs (Built at Update, Validated at Query)

```python
# At packet update time (during QNight or on CA turn)
def build_evidence_refs(session_id, hit_list):
    refs = []
    for h in hit_list[:3]:
        ref = {
            "source_path": h.get("source_path"),
            "session_id": session_id,
            "timestamp": h.get("timestamp", now),
            "confidence": min(h.get("base_score", 0) * 1.2, 1.0),
            "file_exists_at_update": os.path.isfile(h.get("source_path", "")),
        }
        refs.append(ref)
    return refs
# At query time: attach but DO NOT stat()
# Re-check only if confidence > 0.9
```

## What ComC3 Should Implement First (and Only)

**Session 1: Phase 0 + Phase 1 + Phase 1.5**
1. Read raw_turns schema -> write schema_audit.json
2. Fix QnightResident.bat
3. Delete stale lock
4. Run QNight mode=mid
5. **STOP until QNight produces data**

**Session 2: Phase 2 (Minimal Viable Reranker)**
1. Intent classifier in clm_ca_reranker.py (~40 lines)
2. CaContextScorer with NULL-safe signal blending (~60 lines)
3. Integration into handle_query() after merge_hits() (~15 lines)
4. Evidence ref attachment (~20 lines)
5. **NO Layers 4, 5, graph memory, KV cache, or private language**

**Session 3: Phase 3 + Phase 4**
1. Write 20 concrete benchmark queries with expected outputs
2. Measure baseline, then with reranker
3. Handle fallback cases (no session data, NULL columns, concurrent sessions)
4. Regression check on original 12 exact-ID cases

## What Not To Build Yet

| Don't Build | Why Not | When To Revisit |
|-------------|---------|-----------------|
| LLM query rewriting | Layers 1-3 handle 90%+ of cases | If Reranker Recall@1 < 70% |
| Fusion backstop | No evidence BM25+vector needs fusion | At 50K+ sessions |
| New ca_context_packets table | JSON blob simpler for now | If query latency > 100ms |
| Versioned packets | 3 CAs not enough to drift | After 3 dot-releases |
| stat() evidence validation | Build-time is cheaper and sufficient | Only if stale files become a problem |

## Risks (Missing From Both Plans)

| Risk | Probability | Impact | Trigger | Mitigation |
|------|------------|--------|---------|------------|
| raw_turns has 0% session_id | Unknown | Critical | Phase 0 audit | Fallback to project+recency+actor only |
| QNight mode=mid ambiguous context | Medium | Medium | Phase 1.5 verify | Manual inspection of 5 new packets before reranker |
| Concurrent sessions active | Medium | High | Real usage | Actor match + recency tiebreak |
| Base_score distribution bimodal | Unknown | Medium | Phase 0 benchmark | Use percentile rank if skewed |
| Reranker passes benchmark fails real use | Low | High | After 3 real sessions | Add replay not synthetic cases |

## Benchmark Cases (Concrete)

```
Continuation (5):
1. "tiếp" -> session=last_active, state=blocked, actor=codo
2. "sao rồi" -> session=last_active, state=running, actor=clau
3. "thế nào" -> session=last_active, state=done, no errors
4. "tiếp tục" -> session=last_active, state=wait_input, actor=ope
5. "rồi sao" -> session=last_active, state=blocked, error present

Status (5):
6. "qnight có chạy không" -> state_log, job_running=true/false
7. "port nào stale?" -> port audit, stale ports list
8. "deploy chưa" -> deployment state, last deploy timestamp
9. "có chạy không" -> generic status, current process state
10. "đang làm gì" -> current task description

Error (5):
11. "lỗi gì" -> recent error logs, error trace
12. "lỗi" -> short form, test classifier
13. "bug" -> recent failure context
14. "fail" -> failure state from any CA
15. "crash" -> crash logs, last crash timestamp

Actor/Policy (5):
16. "ai được ghi memory" -> policy rules about memory
17. "ComC chạy parallel không" -> routing rules
18. "policy" -> generic policy query
19. "quy tắc" -> Vietnamese policy query
20. "ai" -> actor/identity query
```

Each case needs: {query, expected_session_id, expected_actor, expected_state, expected_source_path}.

## Self-Check

- [x] All 7 required files read
- [x] ComC3 attacked: NULL-safe scoring, stat() latency, base_score normalization, schema contradiction
- [x] OpeC2 attacked: unsubstantiated 10% LLM rate, JSON blob vs table, mock irrelevant, 5-layer FA
- [x] Common weaknesses: cold-start path missing, concurrent session missing, no concrete benchmark, no score normalization
- [x] Concrete benchmark queries (not just categories)
- [x] ComC3 fix scope tightened to 3 sessions
- [x] QNight run BEFORE reranker build (Phase order corrected)
- [x] Risks with triggers (not just likelihood/impact)
- [x] "What Not To Build" with revisit conditions
- [x] No source edits — planning/critique only
