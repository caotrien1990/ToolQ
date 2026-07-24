# Plan Verify Prompt - ToolQ Task 3 Objective Alignment

You are verifying whether the current Task 3 plan truly satisfies Anh's objective.

Broker one-shot: no previous context. Do not rely on chat history.

Read all files listed in the dispatch wrapper.

## Anh's Objective

ToolQ must improve query quality for CA work.

This is not a normal search engine task. A CA needs:

1. **Correct input interpretation**: short/ambiguous prompts like `tiếp`, `sao rồi`, `ship chưa`, `lỗi gì`, `qnight có chạy không` must be interpreted against the right current CA/session/task context.
2. **Correct output context**: Q must return enough structured context for the CA to continue the work without drifting from Anh.
3. **Context continuity over keyword matching**: rác does not need to be fully filtered, but the central working context must be correct.
4. **CA-to-CA efficiency**: if a structured agent language/IR helps, use it, but it must stay inspectable and maintainable.
5. **Implementation order**: fix ranking/reranker before final benchmark; QNight controlled mode is `mid`; ComC3 should be main fixer.

## Current Plan To Verify

Current final plan:

`D:\BR\ToolQ_Task3_CAQuery_20260627\final\WINNER_BASE_PLAN.md`

## Suspected Gaps To Stress-Test

You must verify or reject these suspected gaps:

1. **Current CA/session input source gap**  
   The plan defines a `CA Context Packet`, but may not specify how Q receives or infers the current CA identity, active thread/session, project, task, and last action at query time. Without this, `tiếp` cannot be solved reliably.

2. **Output contract gap**  
   The plan lists return fields, but may not define exact API response shape, backward compatibility, and what CA should consume.

3. **Oracle/benchmark gap**  
   The plan lists 20 queries but may not define how to label expected session/task/artifact/state from raw session data. Without real oracle labels, benchmark can be fake.

4. **QNIGHT placement ambiguity**  
   QNight must be fixed and run to make data fresh, but query quality improvement must be measured after reranker. Verify whether current order is clear enough.

5. **Reranker signal feasibility gap**  
   The plan may assume session_id/task/state fields exist. Need fallback if they do not.

6. **Drift-prevention gap**  
   The plan should explicitly measure whether CA answer after Q remains aligned with Anh's current task, not only whether top memory id is correct.

## Output Contract

Markdown only.

Sections:

- `Identity`
- `Files Read`
- `Objective Match Verdict`
- `Confirmed Strengths`
- `Plan Gaps`
- `Required Plan Rewrites`
- `Research Needed`
- `Implementation Implications For ComC3`
- `Benchmark Corrections`
- `Final Recommendation`
- `Fallback used`

Be adversarial. Attack weak plan assumptions hard, but target ideas and failure modes, not people.

