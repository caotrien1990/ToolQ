# ToolQ Upgrade Round 2706 - Index

## Root

Round package root:

`D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706`

Original scratch room:

`D:\BR\ToolQ_QSleep_Audit_20260627`

## Current Runtime Check

Checked after the round:

- `http://127.0.0.1:8082` / Qbackend: alive.
- `http://127.0.0.1:8088` / llama-server model endpoint: alive.
- `ops_mode_status`: `mode=low`, `llama_alive=true`, `job_running=false`.
- No active `clm_qnight_runner.py`, `clm_qtask_metadata.py`, or `kick_qsleep.py` process found.
- `qnight_state.json`: `running=false`, `reason=idle_after_verify_cleanup`.
- `qnight_resident.lock` points to PID `15620`, but no matching process was found. Treat as stale lock.

Important distinction:

`-DryRun` only proved the new retry wrapper does not start QNight. It did not prove the resident background QNight was off. Separate runtime checks show the model/backend are alive in low mode, but the actual QNight job is not running now.

## QNight Resident Finding

The resident design intends QNight to run low-mode background passes when work exists:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_resident.py`
  - Uses full runner path:
    `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py`
  - Runs:
    `python <runner> --gpu-mode low --skip-qsleep --qsleep-max 0`
  - Uses `cwd=str(RUNNER.parent)`.

But the observed resident log contains:

`can't open file 'C:\Windows\System32\clm_qnight_runner.py': [Errno 2] No such file or directory`

Likely source:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat`
  - Contains a malformed path segment around `qsleep\bin`.
  - Calls `python clm_qnight_runner.py` by relative name, so a bad `cd` sends execution from `C:\Windows\System32`.

Next round should fix/retire `QnightResident.bat`, clear stale `qnight_resident.lock`, and verify `clm_qnight_resident.py --once` plus the actual on-logon launcher.

## Files Fixed This Round

Source files:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\qwake.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\skills\qdreamer2.skill.md`

External helper files:

- `D:\BR\ToolQ_QSleep_Audit_20260627\tools\post_process_benchmark.py`
- `D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`

Snapshots copied here:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\fixed_file_snapshots`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\tools`

## What Changed

- QSleep now writes bounded full Hermes phase logs.
- QSleep now classifies `hermes_crash`, `hermes_timeout`, and `hermes_exit` instead of collapsing everything into `json_corrupt`.
- QDreamer failures now stop gracefully with a reason instead of crashing the orchestrator.
- Standalone audit-fail fallback is aligned to 5.
- Vector chunk evidence is included in deterministic source matching.
- Orphan QSleep runs are archived to `_failed` rather than deleted.
- `llama.pid` is preserved when `taskkill` fails or times out.
- QNight runner fails loud on `apply_all` failure.
- FTS rebuild is transactional.
- Small benchmark now reports exact rank, exact/keyword precision, latency, QSleep state, and oracle-promoted exact proof.
- Retry wrapper supports safe `-DryRun`, timeout, hidden child process, and stderr capture.

## Benchmark Evidence

Latest narrow benchmark:

- Directory: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-115912`
- Copied here: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\benchmark\small-20260627-115912`

Metrics:

- Cases: 12
- Hybrid exact Recall@5: 12/12
- Hybrid exact Recall@1: 5/12
- Oracle-promoted exact proof: 12/12
- QSleep candidate hit: 12/12
- QSleep exact-source hit: 12/12
- Average latency: 104.29 ms in latest run

Interpretation:

This round did not change server-side query ranking, so exact Recall@1 is not expected to improve yet. The gain is reliability, failure visibility, and benchmark correctness.

## Council / Verify Artifacts

Council prompts and outputs:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\council_round`

Verify outputs:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\verify`

Runtime logs:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\runtime_logs`

Status snapshots:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\status\ops_mode_status.json`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\status\process_snapshot.json`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\status\tcp_8082_8088.json`

## Should We Run QNight Again?

Yes, but not as a claim that query quality will improve from this round alone.

Recommended order:

1. Fix QNight resident launcher/stale lock issue.
2. Run one controlled QNight pass using the wrapper with `--gpu-mode low` or `mid`, depending on whether Anh wants background-safe or faster controlled run.
3. Re-run the small benchmark to compare safety/regression.
4. Then run a broader benchmark over more rawdata clusters.

Expected measurement:

- Query exact Recall@1: likely still around 5/12 until server-side ranking is fixed.
- Query exact Recall@5: should remain 12/12.
- QSleep/QNight reliability: should improve because failures now surface with phase logs/reasons instead of disappearing.

Primary next product upgrade:

Server-side `/query` ranking boost/reranker using exact evidence/source IDs, then rerun benchmark for actual query quality percentage improvement.

