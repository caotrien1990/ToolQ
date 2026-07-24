# Round 1 Prompt - ToolQ QSleep Pipeline Upgrade Plan

Broker one-shot: no previous context. Do not rely on chat history.

## Role

You are the worker identity named in the dispatch wrapper. Produce a practical upgrade plan for ToolQ/QSleep based only on the listed context and evidence paths.

## Must Read

1. `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\CONTEXT.md`
2. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\report.md`
3. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\results.jsonl`

## Task

Build a precise plan for what needs to be improved before tonight's QSleep test and tomorrow's full benchmark.

Cover:

1. TA0: QSleep reliability/observability/runtime/loop convergence.
2. TA1: narrow Hybrid-vs-QSleep audit improvements.
3. TA2: narrow rawdata-vs-query benchmark improvements.
4. Concrete code/files likely needing changes.
5. Acceptance criteria for tonight.
6. What not to build yet.

## Output Contract

Markdown only. Sections:

- Identity
- Files Read
- Evidence-Based Findings
- Upgrade Plan For Tonight
- Tomorrow Benchmark Expansion
- Risks
- Acceptance Criteria
- Backlog / Not Tonight
- Self-Check

Keep it bounded. Prefer exact file paths and measurable criteria.
