# QNight Mid Run Summary - 2026-06-27

## Scope

- Goal: run QNight/QSleep in `mid` mode, then benchmark ToolQ query quality.
- Run command wrapper:
  `D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1 -QSleepMax 9999 -MaxRetries 0 -GpuMode mid -TimeoutMinutes 180`
- Wrapper log:
  `D:\BR\ToolQ_QSleep_Audit_20260627\run_logs\qnight_attempt_1_20260627-145245.log`

## Files Fixed Before Run

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat`
  - Fixed corrupted path byte in `qsleep\bin`.
  - Verified no `0x08` backspace byte remained.
- `D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`
  - Fixed Python argument quoting for paths with spaces.
  - Reworked launch from broken `.ArgumentList` usage to quoted `Start-Process -ArgumentList`.

## QNight Result

- API mode before controlled run: `mid`.
- P1 metadata: completed, final `metadata-final-20260627-145314.jsonl`, 0 candidates; two 503 enrichment errors for ids 2020 and 2019.
- P2 dedup: completed, 403 clusters, 0 candidates.
- P3 rerank: completed, 36 clusters, 0 candidates in this run.
- P4 purge: completed, 9 clusters, 0 candidates.
- Maintenance: completed before QSleep.
- QSleep: partial run only. It processed several clusters and produced queue files, then wrapper timeout reached 180 minutes.

## QSleep Observations

- QSleep is real and was running through Hermes/Qwen, but full-data overnight behavior is not currently bounded well.
- The controlled run did not finish full rawdata in 180 minutes.
- Wrapper timeout killed the parent runner but left child QSleep/Hermes process alive; this required `QPause`.
- `QPause` succeeded:
  - `model_killed=true`
  - rolled back in-progress cluster: `raw-1115-1116-1117-1118-1119-174ac35dd7`
  - final state after wait: `job_running=false`, `llama_alive=false`
- `qnight_state.json` remains stale with `running=true/current=qsleep` because wrapper timeout did not finalize QNight ledger.
- Important QSleep bug signal:
  - Cluster `raw-1074-1075-1076-1078-1079-484611f321` produced `audit.v002.json` with `overall: pass`, but the controller still advanced into further loops and generated later candidates/audits.
  - This suggests QSleep needs stronger local JSON/status parsing and an early-stop/finalize gate independent of model prose.

## Background Mode

- After pause, `ops_set_mode {"mode":"low"}` was called.
- Final checked mode state:
  - `mode=low`
  - `job_running=false`
  - `llama_alive=false`
- Interpretation: Q is back to a light background state; native query can work without model loaded. If Anh expects a resident low model in VRAM, current behavior does not guarantee that.

## QNight Auto-Background Finding

- Existing scheduled task `ToolQ_QnightResident` is daily scheduled, not confirmed as "start automatically whenever Q starts".
- The path bug in `QnightResident.bat` was fixed, so the scheduled task should no longer fail from the old `System32\clm_qnight_runner.py` path issue.
- Still unresolved: true "Q starts -> QNight resident/background loop starts in low mode" wiring is not verified/implemented.

## Benchmark

- New benchmark:
  `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-180022\report.md`
- Raw benchmark:
  `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-180022\results.jsonl`
- Post-processed report:
  `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\qnight_mid_run\post_benchmark_small_20260627-180022.md`

### Metrics Compared To Baseline

- Baseline `small-20260627-115912`:
  - Hybrid exact Recall@5: 12/12
  - Hybrid exact Recall@1: 5/12
  - Oracle-promoted exact Recall@1: 12/12
  - Hybrid avg latency: 104.29 ms
  - QSleep exact-source: 12/12
- After run `small-20260627-180022`:
  - Hybrid exact Recall@5: 12/12
  - Hybrid exact Recall@1: 5/12
  - Oracle-promoted exact Recall@1: 12/12
  - Hybrid avg latency: 166.14 ms
  - QSleep exact-source: 12/12

## Conclusion

- Query pool coverage is already good: expected evidence is present in top 5 for all benchmark cases.
- Current upgrade did not improve Recall@1: still 5/12.
- Biggest quality bottleneck remains ranking/reranker/context assembly, not rawdata availability.
- QSleep needs fixes before another full benchmark:
  1. finalize when audit is pass;
  2. prevent parent-timeout orphan child processes;
  3. clear/finalize QNight ledger on timeout/pause;
  4. make QNight resident/on-Q-start behavior explicit and verifiable;
  5. implement query reranker/context packet before measuring improvement again.
