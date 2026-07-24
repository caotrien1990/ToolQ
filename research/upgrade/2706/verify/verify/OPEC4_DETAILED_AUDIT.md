# OPEC4 Detailed Audit — QSleep Observability Benchmark Upgrade 2026-06-27

**Worker**: OpeC4
**Phase**: 1 — Detailed Audit (audit only, no fixes)
**Scope**: benchmark correctness, metrics, artifact side effects, control flow, error handling

---

## Files Audited

1. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py`
2. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py`
3. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`
4. `D:\BR\ToolQ_QSleep_Audit_20260627\tools\post_process_benchmark.py`

---

## STT-1

**type**: TRUE_RISK_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `loop_orchestrator.py:120-155` (`_run_hermes`)
**claim**: `hermes_crash` detection (returncode != 0 with empty stdout/stderr) raises `RuntimeError` unconditionally. However, the `loop_until_clean` caller at lines 427-442 catches `Exception` and increments `json_error_count` then checks stop conditions. On `hermes_crash`, the `json_error_count` is incremented but the crash message is lost — the `last_error` field stores the generic `RuntimeError` string, not the structured crash info. The `hermes_crash` log event is emitted but the crash reason is only preserved in the phase log file, not in `cluster_meta.json`.
**impact**: Debugging requires cross-referencing the phase log file with `cluster_meta.json`. The `last_error` field in meta is a generic `RuntimeError('hermes_crash: ...')` which is sufficient but less structured than the event log. Low risk for production but increases mean-time-to-recovery during overnight runs.
**suggested_verification**: Verify that `last_error` in `cluster_meta.json` after a hermes crash contains the log path. If not, consider adding a `crash_log` field to meta.
**dedupe_notes**: New finding; not in other audits.

---

## STT-2

**type**: TRUE_BUG_CANDIDATE
**severity**: P1
**sources**: OpeC4
**evidence**: `loop_orchestrator.py:417` (`loop_until_clean`)
**claim**: `max_consecutive_audit_fail` is read from `os.environ.get('QSLEEP_MAX_AUDIT_FAILS', '3')` at line 417. However, `clm_qnight_runner.py:180` sets `os.environ["QSLEEP_MAX_AUDIT_FAILS"]` to the CLI arg `--qsleep-max-audit-fails` (default 5) at line 180. The `loop_orchestrator.py` reads this env var only once at state initialization (line 417), which is correct. BUT: the `clm_qnight_runner.py` default is 5 while `stop_conditions.py` hardcodes `MAX_CONSECUTIVE_AUDIT_FAIL = 3`. If the env var is not set (e.g., running `loop_orchestrator.py` directly without `qnight_runner`), the fallback is 3, not 5. This inconsistency means the CLI flag default and the standalone default differ.
**impact**: If `loop_orchestrator.py` is run standalone (e.g., in tests or debugging), the audit-fail threshold is 3 instead of 5. This could cause premature loop termination in test scenarios. The audit packet says "Default audit-fail cap changed to 5" but the standalone default remains 3.
**suggested_verification**: Confirm whether `loop_orchestrator.py` standalone usage is a supported path. If yes, align defaults. If no, document the dependency on `qnight_runner` env setup.
**dedupe_notes**: New finding; the env var default mismatch is not covered by other audits.

---

## STT-3

**type**: TRUE_BUG_CANDIDATE
**severity**: P1
**sources**: OpeC4
**evidence**: `clm_qsleep_small_benchmark.py:309` (`main`)
**claim**: `boosted_exact_r1` is assigned `hybrid_exact_hits` (line 309). The report at line 329 labels this "Client-side boosted exact Recall@1 proof". However, `hybrid_exact_hits` counts cases where the expected ID appears *anywhere* in the top-K results (exact_rank is not None), not specifically at rank 1. `hybrid_exact_r1` (line 308) correctly counts only rank==1. The "boosted Recall@1 proof" is actually Recall@K (or Recall@5 with default top_k=5), not Recall@1. The label is misleading.
**impact**: The benchmark report claims "boosted Recall@1 proof: 12/12" which is actually Recall@5. If top_k were reduced to 1, this metric would be identical to hybrid_exact_r1. The metric name and label do not match the computation. Stakeholders reading the report may overestimate rank-1 performance.
**suggested_verification**: Rename to `boosted_exact_recall_at_k` or clarify that "boosted" means "client-side boosted recall at K" not "Recall@1". If the intent is truly Recall@1, the computation should filter for rank==1.
**dedupe_notes**: New finding; unique to benchmark metric analysis.

---

## STT-4

**type**: TEST_GAP_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `loop_orchestrator.py:148-154` (`_run_hermes` hermes_crash branch)
**claim**: The `hermes_crash` branch (empty stdout/stderr with non-zero exit) raises `RuntimeError` but is not unit-tested via monkeypatch. The audit packet confirms this in "Known Residual Risk". The crash detection logic is simple (line 148: `if not (res.stdout or '').strip() and not (res.stderr or '').strip()`) but relies on subprocess behavior. Edge case: if Hermes writes only whitespace/newlines to stdout, this would be treated as a crash rather than an empty-output error.
**impact**: Whitespace-only stdout from Hermes would trigger `hermes_crash` instead of the normal `hermes_exit` error path. The crash path logs a structured event but the behavior difference (crash vs exit error) may affect downstream stop-condition classification.
**suggested_verification**: Add a unit test that monkeypatches `subprocess.run` to return a `CompletedProcess` with `returncode=1` and `stdout="  \n  "` to verify crash detection behavior.
**dedupe_notes**: Aligns with audit packet "Known Residual Risk" item 2.

---

## STT-5

**type**: TRUE_RISK_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `clm_qnight_runner.py:180-181`
**claim**: `QSLEEP_MAX_AUDIT_FAILS` and `QSLEEP_HERMES_TIMEOUT_SEC` are set as `os.environ` keys at lines 180-181 inside the `if name == "qsleep":` block. These are process-global environment variables. If `run_qsleep_loop` is called from a different entry point or if multiple threads run concurrently (unlikely but possible in future), the env vars leak. More critically, `loop_orchestrator.py:122-125` reads `QSLEEP_{phase.upper()}_TIMEOUT_SEC` as a per-phase override, then falls back to `QSLEEP_HERMES_TIMEOUT_SEC`. The phase-specific env var is read inside `_run_hermes` at line 122, which means it's read at call time, not at init. This is correct behavior. However, `clm_qnight_runner.py:181` sets `QSLEEP_HERMES_TIMEOUT_SEC` to 1200 (default), which may override a user-set env var if the user expected a different timeout.
**impact**: If a user sets `QSLEEP_HERMES_TIMEOUT_SEC=600` in their shell, `qnight_runner.py` overwrites it to 1200 (the CLI default). The CLI `--qsleep-hermes-timeout-sec` flag exists to control this, but the env var override is silent.
**suggested_verification**: Check if the CLI arg should only set the env var when explicitly provided (non-default). Or document that CLI always overrides env.
**dedupe_notes**: New finding; env var precedence concern.

---

## STT-6

**type**: TEST_GAP_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `clm_qsleep_small_benchmark.py:126-135` (`post_query`)
**claim**: `post_query` makes HTTP POST to `http://127.0.0.1:8082/query` with a 60-second timeout. If the server is down or returns a non-2xx response, `urlopen` raises `urllib.error.URLError` or `HTTPError`. The caller at line 258 catches `Exception` broadly and sets `latency_ms = None`, `hits = []`, `qerr = str(exc)`. The error is recorded but the benchmark continues. However, the `fetch_points` function at line 138 opens a SQLite connection without checking if `DB` exists. If `librarian.db` is missing, `sqlite3.connect` creates an empty database, and the query returns empty rows. The `expected_points` dict in the row would be empty, which could affect downstream metrics (all cases would show 0 expected points).
**impact**: If the DB is missing or empty, the benchmark would still produce a report with empty `expected_points` and potentially 0 recall scores, but with no explicit error indicating the DB is missing. The report would be misleading.
**suggested_verification**: Add a pre-flight check that `DB.exists()` before running the benchmark, or log a warning if `expected_points` is empty for any case.
**dedupe_notes**: New finding; DB existence check gap.

---

## STT-7

**type**: TRUE_RISK_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `clm_qsleep_small_benchmark.py:151-170` (`find_run`)
**claim**: `find_run` searches `RUNS` directory for matching `cluster_meta.json` files by checking if `cluster_id` starts with the expected key. The function returns the most recent run by `st_mtime` (line 170). If multiple runs share the same cluster ID prefix (possible with retry/archive), this returns the most recently modified, which may not be the "correct" one. Additionally, if `_failed` directory contains old runs, `RUNS.iterdir()` skips directories starting with `_` (line 123 in `qwake.py`), so archived runs are excluded. This is correct.
**impact**: If two valid runs exist for the same cluster (e.g., from a retry), the benchmark picks the most recent. This could lead to inconsistent benchmark results across runs if the cluster was reprocessed.
**suggested_verification**: Verify that the QSleep pipeline ensures at most one valid run per cluster ID. If retries can create duplicates, document the expected behavior.
**dedupe_notes**: New finding; run selection ambiguity.

---

## STT-8

**type**: TRUE_BUG_CANDIDATE
**severity**: P1
**sources**: OpeC4
**evidence**: `clm_qsleep_small_benchmark.py:218-227` (`precision_at_k`)
**claim**: `precision_at_k` counts a hit if either the `id` is in `expected` OR `any_keyword` matches (line 225). This means a hit at position K is counted even if it's a keyword match but not an exact-id match. The metric name `hybrid_precision_at_k` suggests it measures precision of the hybrid system, but the computation conflates exact-id and keyword matches. A result that matches only by keyword (not by exact ID) is counted as "good", which inflates precision.
**impact**: Precision@K is higher than it should be if the goal is to measure exact-id retrieval quality. The metric is useful for a broader "relevance" measure but the name implies exact precision.
**suggested_verification**: Clarify whether `precision_at_k` should count only exact-id matches or also keyword matches. If the intent is broader relevance, rename to `relevance_at_k`.
**dedupe_notes**: New finding; metric definition ambiguity.

---

## STT-9

**type**: TRUE_RISK_CANDIDATE
**severity**: P3
**sources**: OpeC4
**evidence**: `post_process_benchmark.py:35`
**claim**: `boosted_r1` is assigned `exact_topk` (line 35), which is the count of cases where the exact ID appears anywhere in the top-K hits. The report labels this "Client-side boosted exact Recall@1 proof" (line 52). This is the same misleading label as in `clm_qsleep_small_benchmark.py` (STT-3). The post-processed report inherits the same semantic issue.
**impact**: The post-processed report carries the same misleading metric label. Stakeholders reading only the post-processed report would have the same misunderstanding.
**suggested_verification**: Fix both files consistently (see STT-3).
**dedupe_notes**: Derivative of STT-3.

---

## STT-10

**type**: DOCS_OR_ACTIVATION_GAP
**severity**: P3
**sources**: OpeC4
**evidence**: `clm_qnight_runner.py:138-147` (CLI args)
**claim**: The new CLI flags `--qsleep-max-audit-fails` and `--qsleep-hermes-timeout-sec` are not documented in the file docstring (lines 2-5). The docstring only mentions `--skip-qsleep`, `--p2-llm`, `--release-after`. Users running `python clm_qnight_runner.py --help` would see the flags but the purpose description is missing from the module-level docstring.
**impact**: Low. The argparse help strings provide basic descriptions. The docstring is for quick human reference, not machine consumption.
**suggested_verification**: Update the docstring to include the new flags, or accept the argparse help as sufficient documentation.
**dedupe_notes**: New finding; documentation gap.

---

## STT-11

**type**: TRUE_RISK_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `loop_orchestrator.py:69-89` (`_write_phase_log`)
**claim**: `_write_phase_log` truncates output using `_truncate_middle` with a default limit of 500,000 characters (line 58). For very large stdout/stderr (e.g., a Hermes run that produces a massive JSON payload), the log file could be up to ~1MB (500K chars for stdout + 500K for stderr + metadata). The `_phase_log_path` generates filenames with timestamps (line 53-55), so each phase run creates a new file. Over many loop iterations (up to `max_versions=8`), this could accumulate significant disk usage in the run directory.
**impact**: Each QSleep run could produce up to 8 * 3 phases * ~1MB = ~24MB of log files. This is bounded and acceptable for overnight runs but could be a concern for repeated test runs.
**suggested_verification**: Verify that log cleanup happens during orphan GC or manual cleanup. The `_failed` archive path in `qwake.py` would move these logs along with the run directory.
**dedupe_notes**: New finding; disk usage concern.

---

## STT-12

**type**: TEST_GAP_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `clm_qsleep_small_benchmark.py:230-239` (`qsleep_hit`)
**claim**: `qsleep_hit` checks if any QSleep finding's `source_ids` intersect with `expected_ids` (exact match) or if the finding's text matches keywords. However, the function does not check the finding's `point` field for exact text matches — it only checks `point`, `evidence_snippet`, and `subject` via `any_keyword`. The benchmark cases define `expected_ids` as distilled_point IDs, but the QSleep findings' `source_ids` may reference different ID types (raw_turn IDs, rag_chunk IDs). The `find_run` function matches by `cluster_id` prefix, but the findings within a run may reference IDs from different clusters.
**impact**: If QSleep findings reference IDs from a different cluster than the one being tested, the exact-match check would fail even if the finding is correct. This could lead to false negatives in the QSleep exact-source hit metric.
**suggested_verification**: Verify that `expected_ids` in test cases correspond to the same ID type as `source_ids` in QSleep findings. Cross-reference with `cluster_raw_ids` to confirm the cluster-scoping is correct.
**dedupe_notes**: New finding; ID type mismatch risk.

---

## STT-13

**type**: TRUE_RISK_CANDIDATE
**severity**: P2
**sources**: OpeC4
**evidence**: `clm_qnight_runner.py:95-96` (`run_qsleep_loop`)
**claim**: `run_qsleep_loop` processes unprocessed raw_turns in groups of 5 (line 95: `groups = [unproc[k:k + 5] for k in range(0, len(processed), 5)]`). Each group is dispatched as a separate QSleep run via `kick_qsleep.py`. The function uses `QSLEEP_RAW_IDS` env var to pass the group. However, `kick_qsleep.py` is called with the label parameter (line 107) but the label is not used in the env var. The label is `redistill raw 7,11,12` which is informational only. If `kick_qsleep.py` fails to parse the label or the env var, the error handling at line 113-114 catches the exception and records it, but the group is not retried.
**impact**: A transient failure in one group does not affect other groups, which is correct. However, the group is permanently skipped in the current run. If the failure is due to a temporary condition (e.g., DB lock), the raw_turns in that group remain unprocessed until the next `qnight` run.
**suggested_verification**: Verify that `kick_qsleep.py` properly parses `QSLEEP_RAW_IDS` and that transient failures are logged with enough context for manual retry.
**dedupe_notes**: New finding; retry behavior concern.

---

## STT-14

**type**: MISUNDERSTANDING_OR_NEEDS_VERIFICATION
**severity**: P3
**sources**: OpeC4
**evidence**: `loop_orchestrator.py:265-273` (`step_qdreamer1` _norm function)
**claim**: The `_norm` function strips markdown decorators and punctuation for evidence matching (line 266-273). It uses `_re.compile(r'[*`#|>_~\\\[\]()]+')` to strip markdown, then `[^\w\s]` to strip punctuation. This normalization is applied to both the source text and the evidence snippet before substring matching. The concern is that the regex may strip too aggressively — for example, `C:\Users` becomes `CUsers`, and `node_modules` becomes `nodemodules`. This could cause false positives in evidence matching where different paths or identifiers normalize to the same string.
**impact**: Low for the current benchmark cases, which use Vietnamese text. However, for technical evidence containing paths or code identifiers, normalization could mask real mismatches.
**suggested_verification**: Test with evidence snippets containing Windows paths and code identifiers to verify the normalization is appropriate for the domain.
**dedupe_notes**: New finding; normalization edge case.

---

## Summary

| Classification | Count | STT IDs |
|---|---|---|
| TRUE_BUG_CANDIDATE | 3 | STT-2, STT-3, STT-8 |
| TRUE_RISK_CANDIDATE | 5 | STT-1, STT-5, STT-7, STT-11, STT-13 |
| TEST_GAP_CANDIDATE | 3 | STT-4, STT-6, STT-12 |
| DOCS_OR_ACTIVATION_GAP | 1 | STT-10 |
| MISUNDERSTANDING_OR_NEEDS_VERIFICATION | 1 | STT-14 |
| **Total** | **13** | |

---

## Key Observations

1. **Benchmark metric naming**: STT-3 and STT-9 identify that "boosted Recall@1" is actually Recall@K. This is the most actionable finding for report accuracy.
2. **Default value mismatch**: STT-2 finds that `loop_orchestrator.py` standalone default (3) differs from `qnight_runner.py` CLI default (5). This only matters for standalone usage.
3. **hermes_crash unit test gap**: STT-4 aligns with the audit packet's known residual risk. The crash detection is simple but untested.
4. **No destructive action risks identified**: The changes are read-only benchmark and observability additions. No DB mutations, no file deletions, no risky side effects.
5. **Windows path handling**: All files use `Path` objects consistently. No raw string concatenation of Windows paths. Low risk.
6. **Dry-run safety**: `clm_qnight_runner.py` does not have a `--dry-run` flag in this version (the `run_qnight_with_retry.ps1` handles dry-run). The runner itself is a full execution path, not a dry-run tool.
