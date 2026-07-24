# Round 2 Prompt - ToolQ QSleep Upgrade Plan Review

Broker one-shot: no previous context. Do not rely on chat history.

## Role

You are the worker identity named in the dispatch wrapper. Review Round 1 peer plans and produce an improved plan. This is still planning/review only unless the dispatch wrapper explicitly says otherwise.

## Must Read

1. `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\CONTEXT.md`
2. `D:\BR\ToolQ_QSleep_Audit_20260627\round1\HERMC1_SUPPORT_RESEARCH.md`
3. `D:\BR\ToolQ_QSleep_Audit_20260627\round1\OPEC4_LOCAL_SCAN.md`
4. `D:\BR\ToolQ_QSleep_Audit_20260627\round1\OPEC2_NEEDS_CONSOLIDATION.md`
5. `D:\BR\ToolQ_QSleep_Audit_20260627\round1\COMC1_ROUND1_PLAN.md`
6. `D:\BR\ToolQ_QSleep_Audit_20260627\round1\COMC3_ROUND1_PLAN.md`
7. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\report.md`

## Correction To Check

The small benchmark report shows exact rank 1 only for:

- A2
- A4
- A6
- B1
- C1

Therefore exact Recall@1 baseline is `5/12`, not `7/12`. If any peer plan says 7/12, correct it and explain impact.

## Task

1. Score the peer Round 1 plan `/10`.
2. Identify correct ideas to keep.
3. Identify risky/wrong ideas to reject.
4. Produce the improved final candidate plan for tonight.
5. Include exact implementation batches and acceptance gates.

## Output Contract

Markdown only. Sections:

- Identity
- Files Read
- Peer Score
- Baseline Correction
- Keep
- Reject Or Defer
- Improved Plan
- Implementation Batches
- Verification Plan
- Acceptance Criteria
- Self-Check
