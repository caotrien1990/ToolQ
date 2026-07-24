# Support Research Prompt - ToolQ QSleep Pipeline Upgrade Needs

Broker one-shot: no previous context. Do not rely on chat history.

## Role

You are a support research/scan worker, not a final planner. Use the listed evidence to identify precise upgrade needs for ToolQ/QSleep.

## Must Read

1. `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\CONTEXT.md`
2. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\report.md`
3. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\results.jsonl`

Optional bounded code paths:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\qwake.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\skills\qdreamer2.skill.md`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`

## Task

Return a compact evidence report:

1. Which upgrade needs are proven by today's benchmark?
2. Which upgrade needs are inferred but not yet proven?
3. Which patch choices Codo already made are good/risky/incomplete?
4. Which metrics must be added for tomorrow's full benchmark?
5. Which scope should be explicitly rejected tonight?

## Output Contract

Markdown only. Sections:

- Scope
- Files Read
- Findings
- Recommended Adoption
- Do Not Adopt Tonight
- Evidence Gaps
- Acceptance Criteria
- Self-Check
