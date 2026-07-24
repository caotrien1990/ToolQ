# ToolQ QSleep Fix Verify Summary - 2026-06-27

## Scope

Preflight upgrade for tonight's QSleep/QNight test after the narrow TA1/TA2 benchmark and council audit.

Server-side `/query` ranking was intentionally not changed tonight. Hybrid remains usable as a system, but raw `/query` top-1 quality is the main known gap.

## Benchmark Finding

- Cases: 12
- Hybrid exact Recall@5: 12/12
- Hybrid exact Recall@1: 5/12
- Oracle-promoted exact Recall@1 proof: 12/12
- QSleep candidate hit: 12/12
- QSleep exact-source hit: 12/12
- Latest report: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-115912\report.md`
- Latest post-processed report: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-115912\post_processed_report.md`

Interpretation: the data is present and recoverable in top-K. The immediate issue is ranking/selection quality, not coverage. QSleep output over the selected 12 clusters is aligned with the expected raw/source evidence.

## Fixes Applied

- `loop_orchestrator.py`
  - Writes full bounded Hermes phase logs per phase.
  - Detects `hermes_crash` when Hermes exits non-zero with empty stdout/stderr.
  - Records `last_error_reason` and preserves `hermes_crash`, `hermes_timeout`, and `hermes_exit` instead of collapsing all errors into `json_corrupt`.
  - Handles QDreamer1/QDreamer2 phase failure as a graceful stopped run instead of crashing the orchestrator.
  - Aligns standalone `QSLEEP_MAX_AUDIT_FAILS` fallback to 5.
  - Includes `vector_chunks` in deterministic evidence matching to avoid false audit failures.
  - Makes phase-log filenames microsecond-unique and non-fatal if log writing fails.
- `qwake.py`
  - Archives orphan runs to `_failed` instead of deleting them.
  - Keeps `llama.pid` when `taskkill` times out or OS-level kill fails, so orphan model processes remain discoverable.
- `clm_qnight_runner.py`
  - Adds QSleep loop detail per group.
  - Adds `--qsleep-max-audit-fails` and `--qsleep-hermes-timeout-sec`.
  - Fails loud when `apply_all` fails, so QNight does not proceed on stale applied state.
  - Wraps FTS rebuild in an explicit transaction with rollback.
- `clm_qsleep_small_benchmark.py`
  - Adds exact rank histogram, exact vs keyword precision, latency, QSleep run status, and DB preflight.
  - Renames misleading boosted metric to oracle-promoted exact proof.
- `run_qnight_with_retry.ps1`
  - Adds safe `-DryRun`.
  - Runs Python in a hidden child process with stdout/stderr capture.
  - Adds timeout and launch-error handling.

## Verification Completed

- Python compile passed for changed Python files.
- `run_qnight_with_retry.ps1 -DryRun` passed and did not start QNight.
- Monkeypatch test for `hermes_crash` branch passed and wrote a phase log.
- Small benchmark re-run passed with the same expected recall profile.
- Post-process report generation passed.
- Process check found no active `clm_qnight_runner.py`, `clm_qtask_metadata.py`, or `kick_qsleep.py` after verification.
- `qnight_state.json` is idle after cleanup.

## Known Gaps

- Full 24-cluster QNight/QSleep overnight run has not been executed in this preflight.
- Server-side `/query` ranking remains unmodified. Exact Recall@1 is still 5/12 on the narrow benchmark.
- Multi-version QSleep loop depth >1 was not exercised by the narrow benchmark because all 12 sampled runs were already clean at loop 1.
- `closeout_all()` failure can still block later `qwake()` cleanup steps; lower priority for tonight because the runner wrapper now exposes failure and no active QNight job is left running.

## Tonight Status

Ready for a bounded overnight test with wrapper settings:

```powershell
powershell -ExecutionPolicy Bypass -File "D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1" -QSleepMax 24 -MaxRetries 2 -GpuMode mid
```

