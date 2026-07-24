# COMC1 Final Plan Challenge — ToolQ Task 3 Adversarial Verification

## Identity
- **Agent**: ComC1
- **Role**: Final adversarial verification
- **Mode**: Critique only, no source edits
- **Dispatch**: Broker one-shot

## Files Read
1. PLAN_VERIFY_PROMPT.md
2. COMC3_OBJECTIVE_REWRITE_PLAN.md
3. OPEC4_PLAN_OBJECTIVE_VERIFY.md
4. WINNER_BASE_PLAN.md
5. COMC1_CHALLENGER_PLAN.md

## Objective Match Verdict
**PASS_WITH_NOTES — All 6 suspect gaps closed. 3 residual risks at execution boundary.**

| Anh Requirement | Verdict | Evidence |
|---|---|---|
| 1. Input interpretation | PASS | Hybrid CA-provided + Q inference fallback contract |
| 2. Output context | PASS | Exact JSON shape, backward compatible, kill switch |
| 3. Context continuity | PASS | Session-state reranker, 5-signal scorer, base_normalize |
| 4. CA-to-CA efficiency | PASS | JSON packet, no private language, LLM-every-query banned |
| 5. Implementation order | PASS | Phase 0-1-1.5-2-3-4. QNight before reranker |

## Confirmed Strengths
1. **All 6 OpeC4 gaps closed** with concrete implementable specs
2. **ComC1 constraints fully incorporated**: base_normalize, NULL-safe, no stat(), 3 layers only, QNight before reranker
3. **Blocking gates are honest** — Phase 1.5 STOP condition prevents wasted work
4. **"What Not To Build" comprehensive** — 9 deferred items with revisit conditions

## Residual Risks
**RISK A (Medium)** — Unreachable Recall gate if Phase 0 reveals severe signal poverty. Fallback maxes at ~0.55 boost. 70% gate may be unreachable. Fix: Phase 0 estimates max_theoretical_recall; gate reduced proportionally.

**RISK B (Medium)** — No CA-side contract. Hybrid input requires CA to pass ca_context but only Q-side receiver specified. Fix: State CA-side as separate work item; gate targets provisional without it.

**RISK C (Low-Medium)** — Concurrent session ambiguity. One CA with multiple threads may get wrong session via inference fallback. Fix: Document as v1 limitation; CA-provided context is primary.

## Required Rewrites — NONE
All 3 risks are execution mitigations, not design gaps.

## Benchmark Corrections — NONE

## Implementation Implications
1. Phase 0 must also capture current /query wire format
2. Phase 0 estimates max_theoretical_recall from signal coverage
3. Do NOT scope CA-side changes unless explicitly assigned
4. QNight blocking gate: if 0 new rows, run regression instead
5. Benchmark labels created AFTER QNight mid run

## Final Recommendation
**PASS_WITH_NOTES — Implementation-ready.**
- Session A: Phase 0 + Phase 1 + Phase 1.5. Blocking gate: STOP if no new data.
- Session B: Phase 2 (3-layer reranker only — defer 4/5)
- Session C: Phase 3 + Phase 4 (benchmark + measure + iterate)

## Fallback
None. All 5 files readable and non-zero.
