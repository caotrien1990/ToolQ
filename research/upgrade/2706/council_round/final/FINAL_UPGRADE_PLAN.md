# Final Upgrade Plan - ToolQ QSleep Audit 2026-06-27

## Decision

Proceed with bounded upgrades for tonight:

1. Improve QSleep observability and crash forensics.
2. Improve small benchmark metrics and client-side ranking proof.
3. Add external run/post-process helpers under the audit room.
4. Do not modify server-side `/query` ranking tonight.

## Correct Baseline

Small benchmark exact Recall@1 baseline is `5/12`, not `7/12`.

Rank 1 cases:

- A2
- A4
- A6
- B1
- C1

Therefore 7/12 cases have suboptimal exact rank. Hybrid is good enough for benchmark because exact Recall@5 is 12/12, but ranking needs improvement.

## Council Inputs Used

- HermC1: `D:\BR\ToolQ_QSleep_Audit_20260627\round1\HERMC1_SUPPORT_RESEARCH.md`
- OpeC4: `D:\BR\ToolQ_QSleep_Audit_20260627\round1\OPEC4_LOCAL_SCAN.md`
- OpeC2: `D:\BR\ToolQ_QSleep_Audit_20260627\round1\OPEC2_NEEDS_CONSOLIDATION.md`
- ComC1 R2: `D:\BR\ToolQ_QSleep_Audit_20260627\round2\COMC1_ROUND2_PLAN.md`
- ComC3 R2: `D:\BR\ToolQ_QSleep_Audit_20260627\round2\COMC3_ROUND2_PLAN.md`

## Tonight Implementation Batches

### Batch 1 - QSleep Forensics

Files:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py`

Changes:

- Write full phase logs to run dir: `<phase>_<timestamp>.log`.
- Keep compact ledger events.
- Detect non-zero Hermes exit with empty stdout/stderr as `hermes_crash`.
- Preserve timeout evidence.

### Batch 2 - Benchmark Metrics

Files:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`

Changes:

- Add latency.
- Add Recall@1 and exact Recall@K.
- Add keyword-vs-exact gap.
- Add precision@K.
- Add rank histogram.
- Add QSleep loop count and status fields.
- Add client-side boosted Recall@1 proof.

### Batch 3 - External Helpers

New audit-room files:

- `D:\BR\ToolQ_QSleep_Audit_20260627\tools\post_process_benchmark.py`
- `D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`

Purpose:

- Enrich benchmark reports from JSONL.
- Run Qnight with bounded retry and full console capture.

### Batch 4 - Config

- Use `--qsleep-max-audit-fails 5`.
- Use `--qsleep-hermes-timeout-sec 1200`.
- Do not add `--qsleep-max-versions` tonight.

## Acceptance Criteria

Hard gates before calling tonight test ready:

1. Python compile passes for changed files.
2. Small benchmark still has exact Recall@5 = 12/12.
3. Small benchmark reports exact Recall@1 and boosted Recall@1.
4. Boosted Recall@1 proof is at least 10/12.
5. QSleep failed artifacts are preserved under `_failed`.
6. Run helpers have valid CLI/help or dry-run behavior.

Tonight overnight target:

1. QSleep new clusters >= 24.
2. QSleep fail rate <= 15%.
3. Zero failed artifacts deleted.
4. Failure report includes phase, reason, logs, and raw ids.

## Defer

- Server-side `/query` ranking multiplier.
- Hybrid query reindex.
- New model selection.
- GPU full mode.
- QSleep parallelization.
- `[A]` core/rule edits.
