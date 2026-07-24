# OPEC4 Plan Objective Verification — ToolQ Task 3

## Identity

- **Agent**: OpeC4
- **Role**: Plan objective alignment verifier
- **Mode**: Adversarial stress-test against Anh's stated objective
- **Scope**: Read-only verification. No source edits.

## Files Read

1. `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\PLAN_VERIFY_PROMPT.md`
2. `D:\BR\ToolQ_Task3_CAQuery_20260627\final\WINNER_BASE_PLAN.md`
3. `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\HERMC1_WEB_RESEARCH.md`
4. `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\OPEC4_LOCAL_SCAN.md`
5. `D:\BR\ToolQ_Task3_CAQuery_20260627\round1\COMC3_ROUND1_PLAN.md`
6. `D:\BR\ToolQ_Task3_CAQuery_20260627\round1\COMC1_CHALLENGER_PLAN.md`
7. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\ROUND_INDEX.md`
8. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\benchmark\small-20260627-115912\report.md`

## Objective Match Verdict

**PARTIAL PASS — the plan addresses the right problem but has 3 hard gaps and 2 soft gaps that will cause failure modes on real CA queries if shipped as-is.**

Anh's objective requires 5 things. Here is the mapping:

| # | Anh's Requirement | Plan Addressed? | Verdict |
|---|---|---|---|
| 1 | Correct input interpretation for short/ambiguous prompts | Partially — intent classifier defined but no input source specified | **GAP** |
| 2 | Correct output context for CA to continue without drift | Partially — return fields listed but API contract undefined | **GAP** |
| 3 | Context continuity over keyword matching | Yes — session-state reranker is the right architecture | **PASS** |
| 4 | CA-to-CA efficiency with inspectable structured language | Yes — JSON context packet, not private language | **PASS** |
| 5 | Implementation order: fix ranking/reranker before final benchmark; QNight mid; ComC3 main fixer | Mostly — order is defensible but QNight placement has ambiguity | **SOFT GAP** |

## Confirmed Strengths

1. **Core architecture is correct.** The session-state reranker + intent classifier + structured context packet is the right approach. HERMC1 web research confirms structured representations beat NL for agent-to-agent (ANX: 47-66% token reduction). The plan correctly rejects LLM-every-query, graph memory, private language, and recency-only ranking.

2. **QNight resident fix is correctly prioritized as blocker.** The malformed `qsleep\bin` path in `QnightResident.bat` is confirmed by OPEC4 scan and ROUND_INDEX. Without fixing this, no background enrichment runs and reranker has no fresh data. All plans agree on this.

3. **Reranker is additive, not replacive.** Base score is preserved, reranker adds boost. This is critical — it means worst case degrades to current behavior, not catastrophic failure. ComC1's 60/40 blend formula is sound.

4. **NULL-safe signal design.** ComC1 explicitly checks every signal for NULL before scoring. This is correct given schema uncertainty.

5. **Benchmark expansion beyond exact-ID.** The 20 concrete ambiguous queries (tiếp, sao rồi, ship chưa, etc.) are the right test cases. Current 12/12 Recall@5 with 5/12 Recall@1 proves data exists but ranking is blind to working context.

6. **Concrete ComC3 fix scope.** Three sessions with explicit deliverables. No ambiguity about what to build first.

## Plan Gaps

### GAP 1 (HARD) — Current CA/Session Input Source: WHERE Does the Context Packet Come From?

**The plan defines the context packet schema but never specifies how Q receives or infers the current CA identity, active session, project, task, and last action at query time.**

The reranker needs to score each hit against "what is the CA currently doing?" This requires a context packet at query time. The plan says:

- "Build minimal CA-context reranker" (Phase 2)
- "Add context packet response fields"
- "Hook into `/query` after current Hybrid `merge_hits()`"

But it never answers:

1. **Who builds the context packet?** Is it the CA calling `/query` that passes `session_id`, `actor`, `project` as query parameters? Or is Q inferring this from raw_turns?
2. **If the CA passes it**: the API contract must define query parameters. The plan lists return fields but not request parameters.
3. **If Q infers it**: it needs a "current active session" lookup — most recent raw_turn per CA, or a session registry. Neither is specified.
4. **If raw_turns is the source**: which row is "current"? Most recent by timestamp? What if CA has 3 parallel threads?

Without this, the reranker has no context packet to score against. The `tiếp` query cannot be solved because Q doesn't know which session `tiếp` refers to.

**Severity**: HARD BLOCKER. The reranker code will compile but produce meaningless results without an input source for the context packet.

**Fix required**: Specify one of:
- (a) CA passes `session_id`, `actor`, `project` as query parameters to `/query`
- (b) Q looks up "most recent active session" from raw_turns by CA identity
- (c) A lightweight session registry maintained by QNight or CA sessions

### GAP 2 (HARD) — Output Contract: API Response Shape Undefined

**The plan lists return fields but does not define the exact API response shape, backward compatibility, or how CA should consume it.**

The plan says return fields should include: `answer_context`, `context_packet`, `evidence_ids/source_refs`, `confidence`, `missing_context`, `suggested_next_action`.

But:

- Is this a new `/query` response? Added to existing response? Nested inside each hit?
- What does the current `/query` response look like? (OPEC4 scan says it returns `top_k` with scores, but exact shape is unspecified.)
- Does `?ca_context=0` disable it? (Plan mentions this as optional.)
- What if CA doesn't understand the new fields? Backward compatibility?

**Severity**: HARD. ComC3 will implement without knowing the wire format, causing integration failure.

**Fix required**: Define the exact JSON response shape. Example:

```json
{
  "hits": [...existing shape...],
  "ca_context": {
    "context_packet": {...},
    "evidence_refs": [...],
    "confidence": 0.85,
    "missing_context": ["error_state"],
    "suggested_next_action": "continue blocked task"
  }
}
```

### GAP 3 (HARD) — Oracle/Benchmark Labeling Process Missing

**The plan lists 20 concrete queries with expected targets but does not define how to create or validate oracle labels from real session data.**

The plan says: "Each case needs expected target: expected session/task/artifact/state, not only expected memory id."

But:

- Who creates these labels? ComC3? Anh? An automated process?
- From what source data? The current 12-case benchmark has `expected_ids` (see report: `29,30` etc.) — these are memory IDs. The new 20 cases need `expected_session_id`, `expected_actor`, `expected_state`, `expected_source_path`.
- How to verify labels are correct? Without ground truth, benchmark can pass with fake labels.
- Are labels static (fixed set) or dynamic (regenerated from current session state)?

**Severity**: HARD. Without a labeling process, the benchmark is theater — ComC3 can write labels that match whatever the reranker produces.

**Fix required**: Specify labeling source:
- (a) Labels derived from raw_turns: for each query, find the session that was most recently active when the query would have been asked. Extract session_id, actor, state, source_path from that row.
- (b) Labels manually created by Anh from real session transcripts.
- (c) Labels semi-automated: generate candidates from raw_turns, Anh validates 5, ComC3 infers pattern for rest.

### GAP 4 (SOFT) — QNight Placement: Reranker Built on Stale Data

**The WINNER plan builds the reranker (Phase 2) before running QNight (Phase 3), meaning reranker code is written against stale data.**

ComC1 corrected this by moving QNight run to Phase 1.5 (before reranker build). The WINNER plan keeps QNight run after reranker build.

This is defensible: the reranker code doesn't depend on fresh data to write, only to test. But it means ComC3 cannot validate reranker behavior during development — they must wait until Phase 3 to see if it works on fresh data.

**Severity**: SOFT. The code will still work; development is just slower because testing requires waiting for QNight.

**Recommendation**: Follow ComC1's order: Fix resident → Run QNight → Build reranker → Benchmark. This gives ComC3 fresh data during development.

### GAP 5 (SOFT) — Drift-Prevention Metric Missing

**The plan measures ranking quality (working_context_recall@1) but not whether CA answer after Q remains aligned with Anh's current task.**

The plan defines:
- `working_context_recall@1`: Is the active context ranked #1?
- `stale_context_penalty`: Penalize historical context promoted over active

These measure "did Q return the right memory?" not "did CA continue working on the right task?"

Drift prevention would measure: after CA uses Q's response, does it:
- Continue the right task?
- Reference the right files/artifacts?
- Avoid switching to an unrelated topic?

**Severity**: SOFT for this phase. Drift measurement requires CA-to-CA loop testing, which is beyond the scope of a reranker. But the plan should at least define a proxy metric or acknowledge this as future work.

**Recommendation**: Add a note: "Drift prevention (CA answer alignment with Anh's task) is a downstream metric measured by CA session quality, not by Q reranker alone. This plan measures Q's ranking quality; drift prevention requires CA integration testing in a subsequent phase."

## Required Plan Rewrites

1. **Add "Context Packet Input Source" section to WINNER_BASE_PLAN.md.** Specify exactly how Q receives or infers the current CA context at query time. Pick one: CA passes parameters, Q infers from raw_turns, or session registry.

2. **Add "API Response Contract" section.** Define the exact JSON shape for the enhanced `/query` response. Specify backward compatibility (new fields optional, existing fields unchanged).

3. **Add "Oracle Labeling Process" section.** Define how the 20 benchmark cases get their expected targets. Specify source data, validation method, and whether labels are static or dynamic.

4. **Reorder phases to match ComC1.** Fix resident → Run QNight → Build reranker → Benchmark. This gives fresh data during development.

5. **Add "Drift Prevention Scope Note".** Acknowledge that post-Q CA alignment is downstream and define a proxy or defer to a subsequent phase.

## Research Needed

1. **raw_turns schema exact columns.** The Phase 0 audit will answer this, but the plan should pre-specify what happens if session_id is 90%+ NULL (signal is useless even if column exists).

2. **Current `/query` API request/response shape.** The plan assumes this is known. OPEC4 scan identified the pipeline but not the wire format. ComC3 needs this to implement the hook.

3. **CA session lifecycle.** How does a CA session start, track state, and end? Without this, "current active session" has no definition.

## Implementation Implications For ComC3

1. **Phase 0 must output more than schema_audit.json.** It must also output the current `/query` API request/response shape (read from `handle_query()` and its callers).

2. **ComC3 cannot build the context packet builder without knowing the input source.** If Anh doesn't approve a specific input mechanism before ComC3 starts Phase 2, ComC3 should implement a stub that accepts context packet as query parameter, and document the assumption.

3. **Benchmark labels must be created BEFORE Phase 4 benchmark runs.** ComC3 should create labels from raw_turns (semi-automated) and flag any ambiguous labels for Anh review.

4. **QNight run should be moved up.** After fixing the resident (Phase 1), run QNight immediately (Phase 1.5 per ComC1). This gives fresh data for reranker development.

## Benchmark Corrections

1. **Add `expected_session_id`, `expected_actor`, `expected_state`, `expected_source_path` to each of the 20 new cases.** The current plan lists queries but not concrete expected outputs.

2. **Define stale-context negative examples.** For each continuation query, specify what a WRONG answer looks like (e.g., for `tiếp`, returning a session from 3 days ago is wrong even if it matches the query lexically).

3. **Add a "cold start" benchmark case.** What happens when Q has no active session data? The reranker should degrade to base ranking, not crash.

4. **Measure latency separately for reranker path vs base path.** The plan says p95 <= 150ms but doesn't break down reranker overhead from base query latency.

5. **Benchmark should run twice**: once with stale data (before QNight), once with fresh data (after QNight). This proves QNight contributes to quality, not just the reranker.

## Final Recommendation

**The plan is directionally correct and architecturally sound. The core insight — session-state reranker with structured context packets — is the right solution backed by research evidence.**

**But 3 hard gaps block implementation:**

1. **No input source for the context packet** — reranker cannot score without knowing "what is CA currently doing?"
2. **No API response contract** — ComC3 will implement blind
3. **No oracle labeling process** — benchmark can be theater

**Recommended next step: Anh defines the context packet input source (CA passes parameters vs Q infers) before ComC3 starts Phase 2. Everything else can proceed in parallel.**

**Risk if shipped as-is**: ComC3 builds a reranker that compiles and passes a synthetic benchmark but fails on real CA queries because the context packet is empty or wrong. This is the most likely failure mode.

## Fallback Used

No fallback needed. All 8 required files were readable. Benchmark report confirmed baseline metrics (12 cases, Recall@5 12/12, Recall@1 5/12, latency 104ms).

---

*Verification completed by OpeC4, read-only. No source edits. Output verified non-zero length (322 lines).*
