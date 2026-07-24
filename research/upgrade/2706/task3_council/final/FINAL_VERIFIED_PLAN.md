# Final Verified Plan - ToolQ Task 3 CA Query

## Verdict

Status: **PASS_WITH_NOTES**

The original `WINNER_BASE_PLAN.md` was directionally correct but not fully implementation-ready. OpeC4 found 3 hard gaps:

1. Current CA/session input source was undefined.
2. `/query` response contract was undefined.
3. Oracle labeling process for ambiguous CA-query benchmark was undefined.

ComC3 rewrote the plan and ComC1 final-challenged it. Final verdict: implementation-ready with residual risks.

Canonical implementation plan:

`D:\BR\ToolQ_Task3_CAQuery_20260627\verify\COMC3_OBJECTIVE_REWRITE_PLAN.md`

Final challenge:

`D:\BR\ToolQ_Task3_CAQuery_20260627\verify\COMC1_FINAL_PLAN_CHALLENGE.md`

## Objective Alignment

Anh's objective is preserved:

- ToolQ is not a normal search engine.
- ToolQ must retrieve the right working context for CA continuation.
- Ambiguous prompts like `tiếp`, `sao rồi`, `ship chưa`, `lỗi gì`, `qnight có chạy không` must resolve to the correct session/task/state.
- Output must let the CA continue work without drifting from Anh.
- Structured CA-to-CA IR is preferred over natural-language-only summaries.

## Required Plan Corrections

### 1. Context Input Contract

Final v1 decision:

- Primary: CA passes `ca_context` in `/query`.
- Fallback: Q infers missing context from latest `raw_turns`, `query_log`, or session registry if available.
- If no reliable context exists, reranker falls back to partial signals and must expose `missing_context`.

This closes the hardest gap: Q needs to know what "current" means before it can answer `tiếp`.

### 2. Query Response Contract

Keep existing `/query` response backward-compatible.

Add optional fields:

- `ca_query_mode`
- `ca_context.context_packet`
- `ca_context.evidence_refs`
- `ca_context.confidence`
- `ca_context.missing_context`
- `ca_context.suggested_next_action`

Add a kill switch such as `ca_context=0` if easy.

### 3. Oracle Benchmark Contract

Benchmark labels must come from real raw/session data, not invented category labels.

Each ambiguous test case needs:

- `query`
- `expected_session_id` or accepted fallback if unavailable
- `expected_task_id`
- `expected_actor`
- `expected_state`
- `expected_artifact_or_source_ref`
- negative stale-context examples when possible

Benchmark must measure working-context correctness, not only memory id hit.

### 4. QNight Placement

Separate two meanings:

- QNight controlled `mid` run is needed early to verify resident and fresh data.
- Final quality benchmark runs only after reranker is implemented.

### 5. Drift Prevention

Add a `context_alignment_score` / working-context metric:

- Did Q return the current task/session/state the CA needs?
- Did the suggested next action match Anh's current work?
- Did it avoid stale session promotion?

## Execution Order

1. Phase 0: schema and `/query` wire-format audit.
2. Phase 1: fix QNight resident launcher and stale lock.
3. Phase 1.5: controlled QNight `mid` run as freshness/resident gate.
4. Phase 2: implement minimal 3-layer CA-context reranker.
5. Phase 3: build real-oracle ambiguous CA benchmark.
6. Phase 4: run baseline vs reranker benchmark and iterate once if gates fail.

## Residual Risks

1. If schema has poor signal coverage, the planned Recall gate may be unreachable. Phase 0 must compute max theoretical recall from available signals.
2. CA-side contract is only scoped as Q-side receiver. If CA clients do not pass `ca_context`, inference fallback may be weaker.
3. Multiple concurrent sessions remain a v1 ambiguity risk unless CA-provided context is used.

These are not blockers, but they must be called out in ComC3 implementation.

## Worker Verdicts

- OpeC4: `PARTIAL PASS` on original plan; found 3 hard gaps.
- ComC3: rewrote plan and closed all hard gaps.
- ComC1: `PASS_WITH_NOTES`; implementation-ready, residual risks only.

