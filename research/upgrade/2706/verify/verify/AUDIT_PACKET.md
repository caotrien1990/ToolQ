# Audit Packet - ToolQ QSleep Upgrade 2026-06-27

Broker one-shot: no previous context. Do not rely on chat history.

## Function / Step ID

`toolq_qsleep_observability_benchmark_upgrade_20260627`

## Objective

Verify the bounded upgrades implemented after the council benchmark loop.

## Changed Files

1. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py`
   - Added full phase log files.
   - Added `hermes_crash` detection for non-zero exit with empty stdout/stderr.
   - Added configurable Hermes timeout support.

2. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\qwake.py`
   - Changed orphan run GC from deletion to archive under `_failed`.

3. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py`
   - Added per-group QSleep detail.
   - Added CLI flags `--qsleep-max-audit-fails`, `--qsleep-hermes-timeout-sec`.
   - Default audit-fail cap changed to 5.

4. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\skills\qdreamer2.skill.md`
   - Added instruction to delete findings if exact evidence cannot be made.

5. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`
   - Added exact vs keyword metrics.
   - Added latency, precision@K, rank histogram, QSleep loop/status fields.
   - Added client-side boosted Recall@1 proof.

6. `D:\BR\ToolQ_QSleep_Audit_20260627\tools\post_process_benchmark.py`
   - New helper to enrich benchmark JSONL into markdown.

7. `D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`
   - New helper to run Qnight with retry/logging and `-DryRun`.

## Verification Already Run

1. `python -m py_compile` passed for changed Python files.
2. `run_qnight_with_retry.ps1 -DryRun` returned exit 0 and did not start Qnight.
3. `clm_qsleep_small_benchmark.py --top-k 5` completed:
   - report: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-114655\report.md`
   - raw: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-114655\results.jsonl`
   - exact Recall@5: 12/12
   - exact Recall@1: 5/12
   - boosted Recall@1 proof: 12/12
4. `post_process_benchmark.py` completed:
   - output: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-114655\post_processed_report.md`
5. Accidental wrapper verification started Qnight with `--qsleep-max 1`; Codo stopped the spawned Qnight/metadata processes, cleared `qnight_pause.json`, removed stale `metadata.running`, and reset `qnight_state.json` to `running:false`.

## Known Residual Risk

- Full Qnight overnight was not run yet.
- `hermes_crash` branch was not unit-tested via monkeypatch.
- Server-side `/query` ranking was not changed tonight by design.
- `qnight_state.json` contains an `aborted` marker from Codo cleanup of the accidental dry-run mistake; no Qnight processes remain.

## Audit Task

Audit only. Do not fix files. Focus on:

- control flow and error handling;
- logging and file side effects;
- benchmark correctness;
- dry-run safety;
- Windows path/PowerShell risk;
- accidental destructive action risk;
- remaining test gaps.

## Output Contract

Classify findings as:

- TRUE_BUG_CANDIDATE
- TRUE_RISK_CANDIDATE
- TEST_GAP_CANDIDATE
- DOCS_OR_ACTIVATION_GAP
- MISUNDERSTANDING_OR_NEEDS_VERIFICATION

Every finding must include exact file/function/line where possible, or `evidence_missing`.
