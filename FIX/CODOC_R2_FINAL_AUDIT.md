# CodoC Round 2 Final Audit - ToolQ

Verdict: PASS after one narrow R2 source fix and one cleanup fix. Round 1 earned 8/10: it fixed the main production regressions and verified them well, but it missed one bounded-repair apply edge and left one `datetime.utcnow()` call in touched code.

Official output path: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\FIX\CODOC_R2_FINAL_AUDIT.md`
Worker output mirror: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator\.council\worker_output\20260722_215936_codo_319a63fe.md`

## Round 1 Score

Score: 8/10.

Strengths accepted:
- QSleep scheduler was moved from sequential early-row starvation to zone-fair grouping over active raw rows lacking live `distilled_points`.
- QNight and QSleep backend config were separated with migration from existing `qnight_backend.json` and `qgen_backend.json`.
- Watcher cleanup was narrowed to exact `source_type='file'` rows and cascaded to downstream distilled/rag/vector/FTS surfaces.
- FTS repair was corrected to rebuild from live `rag_chunks`; live DB currently has `rag_chunks_fts=16876`, active `rag_chunks=16876`, stale FTS rows `0`.
- Benchmark route contract was fixed for base API URLs and full `/api/query` URLs.
- Runtime API health was restarted before this audit and still reports matching source/runtime SHA.

Weaknesses rejected:
- Round 1 assumed `repair_missing_source_files(..., dry_run=False)` applied the entire bounded candidate set. It actually consumed `audit["missing"]`, which was capped to 100 display rows.
- Round 1 claimed datetime deprecations were removed, but `qsleep/bin/clm_qnight_runner.py` still had one `datetime.utcnow()` at progress cleanup.
- The staged Z4 evidence is no longer current in the live DB. Current live DB has zero active Z4 raw rows, so the scheduler cannot select Z4 groups now.
- Retrieval quality is still poor; route compatibility is fixed, but benchmark quality remains an operational/model/data problem.

## R2 Fixes Applied

1. `bin/clm_folder_watcher.py`
   - Added `include_full_missing: bool = False` to `audit_missing_source_files()`.
   - Dry-run/default audit still caps the displayed `missing` list at 100 for readable output.
   - Apply mode now calls `audit_missing_source_files(..., include_full_missing=True)`, so `repair_limit` is honored across the full bounded candidate set.

2. `tests/test_folder_watcher_regressions.py`
   - Added `test_missing_source_repair_apply_uses_full_bounded_candidate_set`.
   - The regression inserts 125 missing file-source groups in a temp DB, confirms dry-run displays 100 while counting 125, then confirms apply soft-deletes all 125.

3. `qsleep/bin/clm_qnight_runner.py`
   - Replaced the remaining `datetime.utcnow().isoformat() + "Z"` with timezone-aware `datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")`.

No production DB rows were deleted or repaired by CodoC. The only data mutations were source/test file edits through [A] and temporary test DB writes under pytest temp directories.

## Source Audit Results

### Zone-fair scheduler

Current source inspected: `qsleep/bin/clm_qnight_runner.py`.

Eligibility behavior is correct after R1/R2:
- Selects from live `raw_turns` only (`deleted_at` empty/null).
- Excludes raw rows that already have live `distilled_points`.
- Excludes processed and deferred raw IDs.
- Groups all eligible rows by zone before selecting groups; it does not cap SQL rows before zone grouping.
- Cycles zones with quota default 1 unless `QSLEEP_ZONE_QUOTAS` / `QSLEEP_ZONE_QUOTA` overrides it.

Current live scheduler dry plan with `max_groups=6`, `group_size=5`:
- `eligible_raw_total=1200`
- `eligible_by_zone={"Z1":254,"Z2":946}`
- `selected_by_zone={"Z1":3,"Z2":3}`
- first groups alternate Z1/Z2: Z1 `[1637952,1637966,1637968,1637989,1781693]`, Z2 `[1657483,1679735,1679736,1735359,1760283]`, then Z1/Z2/Z1/Z2.

This is not a scheduler regression. The current DB has no active Z4 rows available to select.

### Z4 live-state correction

The staged evidence said active Z4 remained undistilled. Current live DB disagrees:
- `raw_by_zone_active={"Z1":3424,"Z2":9175}`
- `raw_by_zone_deleted` includes `Z4=225`
- `z4_active_count=0`
- `z4_active_without_live_distilled=0`
- IDs `46750-46770` are soft-deleted; most have `deleted_at=2026-07-22T14:58:29.537399+00:00`, with ID 46762 older at `2026-07-14T00:33:25.065489+00:00`.

Conclusion: do not claim active Z4 is still undistilled on this current DB. If those Z4 deletes were unintended, investigate deletion history/backups before restoring. CodoC did not delete them.

### Watcher exact source cleanup and cascade

Current source inspected: `bin/clm_folder_watcher.py`.

Accepted R1 behavior:
- `soft_delete_source()` targets exact `source_path`, exact zone/null-zone, live rows only, and `source_type='file'` when the column exists.
- Cascades to `distilled_points`, `rag_chunks`, `vector_chunks`, `vector_chunks_v2`, `vector_chunks_semantic`, `zone_index`, and `rag_chunks_fts`.
- Missing-source audit is bounded and grouped by exact `source_path, zone`.

R2 fixed the one true bug in this area: apply-mode under-repaired when missing candidates exceeded the 100-row display cap.

Live removed zcode source evidence:
- Active raw rows under `C:/Users/ADMIN/.zcode/skills` / `C:\Users\ADMIN\.zcode\skills`: `0`
- Soft-deleted Z2 file rows under that prefix: `73`
- Active downstream rows attached to those deleted raws: `distilled_points=0`, `rag_chunks=0`, `vector_chunks=0`, `vector_chunks_v2=0`

### QNight/QSleep config migration

Current live config:
- `qnight_backend.json`: `backend=api`
- `qsleep_backend.json`: `backend=api`, `model=laguna-s-2.1`, `migrated_from=["qgen_backend.json","qnight_backend.json"]`

Accepted. QSleep now owns persisted routing independently from QNight.

### Benchmark contract

Current source inspected: `bin/clm_real_query_benchmark.py`.

Accepted behavior:
- Base API input `http://127.0.0.1:8082` tries `/query`, then `/api/query` on 404/405.
- Full route input `http://127.0.0.1:8082/api/query` is used as-is.
- Payload sends both `query` and `q` aliases.

Live benchmark results from both URL forms are identical:
- base URL: `n_queries=20`, `recall@5=0.4000`, `MRR@5=0.1875`, `miss_count=12`
- full `/api/query`: `n_queries=20`, `recall@5=0.4000`, `MRR@5=0.1875`, `miss_count=12`
- per type: ambiguous recall `0.8`, fill_blank recall `0.0`, paraphrase recall `0.4`

Conclusion: route contract is fixed; quality remains poor.

### Runtime state

Live `http://127.0.0.1:8082/health`:
- `ok=true`, `status=healthy`
- `service=clm-librarian-api`
- `db=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\librarian.db`
- `source_sha256=b98a4b25cd87a6666e33317c9efc8d76ee9fda734bdcdb07bc7f1de945154bc3`
- `runtime_source_sha256=b98a4b25cd87a6666e33317c9efc8d76ee9fda734bdcdb07bc7f1de945154bc3`

No Q runtime restart was performed by CodoC during R2. The R2 edits are in scheduler/watcher scripts and tests; scheduled/one-shot invocations will pick them up on next process start. If a long-running process has already imported `clm_qnight_runner.py`, restart that process before relying on the timestamp cleanup.

## Verification Evidence

Final focused verification run:
- `py -m py_compile qsleep\bin\clm_qnight_runner.py bin\clm_folder_watcher.py bin\clm_real_query_benchmark.py tests\test_toolq_ops_qsleep_regressions.py tests\test_folder_watcher_regressions.py tests\test_backend_data_regressions.py`: exit `0`
- `py -m pytest tests\test_toolq_ops_qsleep_regressions.py tests\test_folder_watcher_regressions.py tests\test_backend_data_regressions.py -q --basetemp %TEMP%\toolq-codoc-r2-pytest-final`: `33 passed, 2 subtests passed in 1.61s`
- `py bin\clm_real_query_benchmark.py --test`: `{"test_metrics": true}`, exit `0`
- `rg "datetime\.utcnow|datetime\.utcfromtimestamp|utcnow\("` over the three touched production files: no matches

Live DB verification:
- `PRAGMA integrity_check`: `ok`
- `PRAGMA foreign_key_check`: `0`
- `rag_chunks_active=16876`
- `rag_chunks_fts=16876`
- `rag_chunks_fts_stale=0`

## Remaining Operational Actions

1. Retrieval quality remains the main unresolved operational issue. Current live benchmark is still weak at recall@5 `0.4000` and MRR@5 `0.1875`; route compatibility is not the remaining blocker.
2. Clarify Z4 intent. Current DB has `Z4` active count `0`; if the soft-deletion of IDs `46750+` was unintended, inspect deletion source and backups before restoring.
3. Do not run a long QSleep LLM job until the operator explicitly wants fresh distillation work. CodoC did not run one.
4. If a resident scheduler process was already loaded before these edits, restart or let the next scheduled process invocation load the changed files.

END_CODOC_R2_TOOLQ_ARTIFACT