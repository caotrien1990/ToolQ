# Plan Rewrite Prompt - ToolQ Task 3 Objective-Verified Plan

You are rewriting the Task 3 plan so it fully matches Anh's objective.

Broker one-shot: no previous context. Do not rely on chat history.

Read all files listed in the dispatch wrapper.

## Required Rewrites

The previous plan is directionally correct but incomplete. You must rewrite it to fix these hard gaps:

1. **Context Packet Input Source**
   Define exactly how Q obtains current CA/session/task context at query time.
   Options to evaluate:
   - CA passes `ca_context` fields in `/query` request.
   - Q infers from latest raw_turns/query_log/session registry.
   - Hybrid: CA-provided context wins, Q inference fallback.
   Pick one for v1 and explain why.

2. **API Response Contract**
   Define exact backward-compatible `/query` response shape.
   Must include how CA consumes:
   - `answer_context`
   - `context_packet`
   - `evidence_refs`
   - `confidence`
   - `missing_context`
   - `suggested_next_action`

3. **Oracle Labeling Process**
   Define how benchmark labels are created from real raw session data.
   Must avoid fake labels. Include source files/tables, labeling rules, negative stale-context cases, and pass/fail scoring.

4. **QNIGHT Placement**
   Separate:
   - QNight run for resident/freshness verification.
   - Final quality benchmark after reranker.

5. **Drift Prevention Metric**
   Add a metric that checks whether CA answer remains aligned with Anh's current task, not merely whether top memory id is correct.

## Output Contract

Markdown only.

Sections:

- `Identity`
- `Files Read`
- `Objective Match Verdict`
- `Rewritten Task 3 Plan`
- `Context Input Contract`
- `Query Response Contract`
- `Reranker Implementation Contract`
- `Oracle Benchmark Contract`
- `Drift Prevention Metric`
- `ComC3 Implementation Slices`
- `Acceptance Gates`
- `What Not To Build`
- `Self-check`

Write to the exact output path listed in the dispatch wrapper.

