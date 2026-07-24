# CodoC Round 1 ToolQ Audit-Fix-Verify Report

Verdict: PASS for the scoped source fixes and focused verification. No user data was bulk-deleted. The only live data mutation outside source files was creation of `qsleep/ledger/qsleep_backend.json` from existing persisted backend config.

## Scope Audited

Inputs read:
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\PROJECT_CONTEXT.md`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\PROJECT_MAP.md`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\FIX\VERIFIED_BUGS.md`

Confirmed working facts used for the fix:
- Active raw rows are heavily skewed and partly already distilled; Z4 had active file rows with no live distilled rows.
- QSleep was selecting sequential raw IDs and trying only a small number of groups per pass, so a failing early zone could starve later zones.
- `qnight_backend.json` had `backend=api`, `qgen_backend.json` had model `laguna-s-2.1`, and `qsleep_backend.json` was absent before migration.
- Folder watcher already had partial replacement/delete logic, but repair/audit needed an explicit bounded dry-run path and exact file-only cleanup semantics.
- Query benchmark had a hard `/query` assumption; source API supports `/api/query` compatibility too.

## Fixes Implemented

1. QSleep scheduler/root cause starvation
   - File: `qsleep/bin/clm_qnight_runner.py`
   - Added `_select_qsleep_groups()` and supporting helpers.
   - QSleep now selects only active raw rows that lack live `distilled_points`, while excluding already-processed and deferred raw IDs.
   - Added zone-fair grouping with explicit quotas: `QSLEEP_ZONE_QUOTAS` or `QSLEEP_ZONE_QUOTA`, default `1` group per zone per scheduler cycle.
   - File-only raw rows are accepted because selection does not require `assistant_response`; `source_type=file` rows are normal eligible raw rows.
   - Runtime result now reports scheduler details: eligible totals, eligible by zone, selected by zone, quota, and group size.

2. Independent persisted QNight/QSleep backend config
   - Files: `qsleep/bin/clm_qnight_runner.py`, `qsleep/ledger/qsleep_backend.json`
   - Added migration-safe `_read_pipeline_config()` for `qnight` and `qsleep`.
   - If `qsleep_backend.json` is absent, QSleep migrates backend from `qnight_backend.json` and model from `qgen_backend.json`, then persists its own independent `qsleep_backend.json`.
   - Live migration run produced:
     - backend: `api`
     - model: `laguna-s-2.1`
     - URL: `http://127.0.0.1:8090/v1/chat/completions`

3. Folder watcher changed/removed source reconciliation
   - File: `bin/clm_folder_watcher.py`
   - Tightened `soft_delete_source()` to delete exact `source_path` + zone rows and restrict cleanup to `source_type='file'` where that column exists. This avoids touching unrelated non-file captures sharing a path value.
   - Existing cascade now covers raw rows, distilled points, rag chunks, vector namespaces, semantic vector rows, zone_index, and FTS rows for the exact file lineage.
   - Added bounded dry-run/apply repair command for stale live file rows whose source files no longer exist:
     - Dry run: `py bin\clm_folder_watcher.py --db librarian.db --repair-missing-sources --dry-run --repair-limit 200`
     - Apply: `py bin\clm_folder_watcher.py --db librarian.db --repair-missing-sources --repair-limit 200`
   - The repair is bounded and exact: only live `source_type='file'` rows grouped by exact `source_path` and zone are candidates.

4. Query benchmark route compatibility
   - File: `bin/clm_real_query_benchmark.py`
   - Added `query_endpoint_candidates()` and changed `hybrid_search()` to try `/query` first, then `/api/query` on 404/405.
   - Payload now sends both `query` and `q`, matching both accepted contract aliases.
   - Added a regression test proving a 404 on `/query` falls back to `/api/query` and preserves returned hits.

## Changed Files

- `qsleep/bin/clm_qnight_runner.py`
- `qsleep/ledger/qsleep_backend.json`
- `bin/clm_folder_watcher.py`
- `bin/clm_real_query_benchmark.py`
- `tests/test_toolq_ops_qsleep_regressions.py`
- `tests/test_folder_watcher_regressions.py`
- `tests/test_backend_data_regressions.py`

Generated verification artifacts were also created under `.orchestrator_cache/test_scripts/` by the orchestrator test-script runner.

## Verification

Compile checks:
- `python -m py_compile qsleep\bin\clm_qnight_runner.py bin\clm_folder_watcher.py bin\clm_real_query_benchmark.py tests\test_toolq_ops_qsleep_regressions.py tests\test_folder_watcher_regressions.py tests\test_backend_data_regressions.py`
  - exit_code: 0
- `py -m py_compile qsleep\bin\clm_qnight_runner.py bin\clm_folder_watcher.py bin\clm_real_query_benchmark.py tests\test_toolq_ops_qsleep_regressions.py tests\test_folder_watcher_regressions.py tests\test_backend_data_regressions.py`
  - exit_code: 0

Focused tests:
- `py -m pytest tests\test_toolq_ops_qsleep_regressions.py tests\test_folder_watcher_regressions.py tests\test_backend_data_regressions.py -q`
  - `32 passed, 2 warnings, 2 subtests passed in 3.23s`

Benchmark metric self-test:
- `py bin\clm_real_query_benchmark.py --test`
  - output: `{"test_metrics": true}`

Database integrity after changes:
- `PRAGMA integrity_check`: `ok`
- `PRAGMA foreign_key_check`: `0` rows

Live QSleep backend migration check:
- backend: `api`
- model: `laguna-s-2.1`
- `qsleep_backend.json` exists: true
- migrated_from: `qgen_backend.json`, `qnight_backend.json`

Live scheduler dry-run selection plan, max_groups=4, group_size=5:
- eligible_raw_total: `1313`
- eligible_by_zone: `Z4=108`, `Z2=951`, `Z1=254`
- selected_by_zone: `Z4=2`, `Z2=1`, `Z1=1`
- first groups selected:
  - `Z4`: `[46750, 46751, 46752, 46753, 46754]`
  - `Z2`: `[1630290, 1630987, 1633775, 1640775, 1640776]`
  - `Z1`: `[1637952, 1637966, 1637968, 1637989, 1781693]`
  - `Z4`: `[46755, 46756, 46757, 46758, 46759]`

Missing-source dry-run, bounded to 200 source groups:
- command: `py bin\clm_folder_watcher.py --db librarian.db --repair-missing-sources --dry-run --repair-limit 200`
- checked: `200`
- bounded: `true`
- missing_count: `33`
- applied: `false`
- No stale rows were repaired/deleted in this run.

## Remaining Risks / Operational Notes

- I did not restart the live ToolQ/Q API process. If port 8082 is still running an older source hash, it will need the normal `Q_S.bat` restart path before the runtime reflects these source changes.
- The missing-source repair command was intentionally left as dry-run. The reported 33 missing source groups are exact candidates within the first 200 checked groups, but applying that repair should be an explicit operator action because it soft-deletes live DB rows and downstream indexes.
- I did not clean unrelated production dead code. No obvious, confirmed unreachable production code was encountered inside the touched scope that was safer to remove than leave alone.

END_CODOC_R1_TOOLQ_ARTIFACT