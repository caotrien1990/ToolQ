# ToolQ QSleep Audit Context - 2026-06-27

Broker one-shot: no previous context. Do not rely on chat history.

## Objective

Anh asked Codo to coordinate a council loop after today's small benchmark. The goal is to decide exactly what to upgrade in ToolQ/QSleep before tonight's test, then implement only the bounded upgrades and verify them.

## Project Paths

- ToolQ root: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ`
- QSleep root: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep`
- Benchmark report: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\report.md`
- Benchmark raw JSONL: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\results.jsonl`
- Audit leader prompt: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\AUDIT_LEADER_PROMPT.md`

## Today's Benchmark Summary

- Cases: 12 synchronized QSleep clusters.
- Hybrid `/query` hits@5: 12/12.
- Hybrid exact-id hits@5: 12/12.
- QSleep candidate hits: 12/12.
- QSleep exact-source hits: 12/12.
- Rank weaknesses:
  - `A1_stale_ports`: exact rank 4, keyword rank 1.
  - `A3_codex_claude_mem_install`: exact rank 5.
  - `A5_vector_vs_rag`: exact rank 4, keyword rank 1.
  - `B2_broker_sender_schema`: exact rank 4.
  - `B3_same_identity_sender`: exact rank 2.
  - `B4_no_raw_dump`: exact rank 2.

## Known QSleep Failure Evidence

Latest overnight QSleep before patch:

- `new=12`
- `skipped=4`
- `errors=2`
- `groups_tried=18`
- `unprocessed_groups_total=240`

Failure classes from ledger:

- `raw-1-2-3-4-6`: no_converge loop 3.
- `raw-30-31-32-33-34`: no_converge loop 3.
- `raw-89-91-95-96-97`: no_converge/rollback after QDreamer2.
- `raw-106-107-108-109-110`: timeout/json_corrupt at QRemer loop 1.
- `raw-69-70-71-72-73`: timeout at QDreamer1.
- `raw-860-861-862-863-864`: silent QRemer crash/timeout; artifact was deleted by orphan GC.

## Patches Already Applied By Codo

Changed files:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\qwake.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\skills\qdreamer2.skill.md`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`

Patch intent:

- Keep failed QSleep run artifacts by moving orphan runs to `_failed` instead of deleting them.
- Log Hermes `hermes_start`, `hermes_exit`, `hermes_timeout` with phase, timeout, exit code, stdout/stderr tails.
- Return per-group Qnight detail for QSleep.
- Add `--qsleep-max-audit-fails` and `--qsleep-hermes-timeout-sec`.
- Tighten QDreamer2 instruction: delete findings if exact evidence cannot be made.
- Add small benchmark script that separates exact-id hit from keyword hit.

Verification already run:

- `python -m py_compile` passed for changed Python files.
- `clm_qnight_runner.py --help` shows new flags.
- `clm_qsleep_small_benchmark.py --help` works.
- Small benchmark run wrote report at the benchmark path above.

## Main Questions For Council

1. Given the benchmark and failure evidence, what pipeline components need upgrade first?
2. Which changes are needed tonight, and which should be backlog?
3. How should TA1 Hybrid-vs-QSleep audit and TA2 rawdata-vs-query benchmark expand tomorrow?
4. Which of Codo's patch choices are correct, risky, or incomplete?
5. What exact acceptance criteria should decide whether tonight's QSleep test is good enough?

## Non-Goals

- Do not edit `[A]` project-orchestrator core or rules.
- Do not call destructive Q endpoints.
- Do not claim Q hits are truth without raw/source evidence.
- Do not plan large architecture rewrites for tonight.
