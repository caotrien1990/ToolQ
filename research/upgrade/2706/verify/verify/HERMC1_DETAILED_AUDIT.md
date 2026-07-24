# HermC1 Detailed Audit — ToolQ QSleep Upgrade 2026-06-27

**Function ID:** `toolq_qsleep_observability_benchmark_upgrade_20260627`
**Date:** 2026-06-27
**HermC1 — Phase 1 Detailed Audit**
**Scope:** Audit only. No fixes applied.

---

## 1. CONTROL FLOW & ERROR HANDLING

### 1.1 `loop_orchestrator.py` — Hermes Timeout Override

**File:** `loop_orchestrator.py`, function `_run_hermes()`, lines 122-125

```python
timeout = int(os.environ.get(
    f'QSLEEP_{phase.upper()}_TIMEOUT_SEC',
    os.environ.get('QSLEEP_HERMES_TIMEOUT_SEC', str(timeout)),
))
```

The environment variable override replaces the function's `timeout` parameter *before* the subprocess call. This means a caller's explicit timeout argument is silently ignored if any env var is set. This is intentional and documented, but `_log_event` at line 127 logs the (possibly overridden) timeout, not the original parameter — so logs are consistent. Design is acceptable, no change needed.

---

### 1.2 `loop_orchestrator.py` — Crash Detection (hermes_crash)

**File:** `loop_orchestrator.py`, lines 147-154

```python
if res.returncode != 0:
    if not (res.stdout or '').strip() and not (res.stderr or '').strip():
        _log_event(run_dir, 'hermes_crash', ...)
        raise RuntimeError('hermes_crash: ...')
    raise RuntimeError('hermes_exit_%s: ...' % (...))
```

**TRUE_RISK_CANDIDATE:** The `hermes_crash` branch fires when stdout AND stderr are both empty/whitespace-only after a non-zero exit. This correctly detects Hermes segfaults/crashes. However, there is a loose interpretation: if stdout/stderr contain only non-printable control characters (e.g. ANSI escape codes or binary noise), `.strip()` returns the modified string which may now appear non-empty, masking a crash. The risk is low because Hermes CLI runs with `-Q` (quiet mode) which minimises output noise.

**TEST_GAP_CANDIDATE:** Per audit packet, `hermes_crash` branch was not unit-tested via monkeypatch. No test injects a zero-length-output subprocess with non-zero exit to verify the branch fires. Recommend a unittest that mocks `subprocess.run` to return `returncode=1, stdout=b'', stderr=b''` and asserts `RuntimeError('hermes_crash: ...')`.

---

### 1.3 `loop_orchestrator.py` — Asymmetric Error Handling (QRemer vs QDreamer)

**File:** `loop_orchestrator.py`, `loop_until_clean()`

| Step | Exception behavior | Lines |
|------|-------------------|-------|
| QRemer (v001) | Graceful bail: sets status=stopped, returns meta | 427-442 |
| QDreamer1 | Re-raises exception after stop check | 445-457 |
| QDreamer2 | Re-raises exception after stop check | 460-473 |

**TRUE_RISK_CANDIDATE:** QDreamer1/2 exceptions are re-raised after check_stop, which means a transient Hermes failure (API glitch, OOM, disk-full) mid-loop crashes the entire orchestrator with no cleanup. The QRemer path handles this gracefully — the QDreamer steps should follow the same pattern. If `check_stop` says "don't stop", the current code crashes instead of bailing gracefully. Consider replacing `raise` with graceful bail (same pattern as QRemer) when `check_stop` returns `should_stop=False`.

---

### 1.4 `loop_orchestrator.py` — QDreamer1 Vector Chunk Evidence Gap

**File:** `loop_orchestrator.py`, `step_qdreamer1()`, line 257

```python
for _grp in ('raw_turns', 'distilled_points', 'rag_chunks'):
```

**TRUE_BUG_CANDIDATE:** The evidence-matching loop iterates **only** `raw_turns`, `distilled_points`, and `rag_chunks` to build `text_by_id`. However, `_get_grounded_ids()` (lines 99-117) also collects `vector_chunk_ids`. If a QDreamer candidate's finding has a `source_id` that belongs to a **vector chunk**, then:

1. `is_grounded` check (line 282) — correctly finds the ID in `grounded` set (since `_get_grounded_ids` includes all types).
2. **Evidence text lookup** (line 284) — `text_by_id.get(s, '')` returns `''` because vector chunk text was never loaded.
3. `src` is empty → `ev_match` is always `False`.
4. Deterministic gate fires:
   - `point_type='extractive'` → `audit_status='fail'` (lines 296-298) — **FALSE FAIL**
   - `point_type='abstractive'/'corrective'` → `audit_status='warn'` (lines 299-301) — false warning

This introduces false audit failures for any finding backed by a vector chunk source. The fix is to add `'vector_chunks'` to the group tuple, mirroring what the raw packet schema provides.

---

### 1.5 `stop_conditions.py` vs `loop_orchestrator.py` — Default Version Count Mismatch

**File:** `stop_conditions.py` line 4 vs `loop_orchestrator.py` line 377

```python
# stop_conditions.py
MAX_VERSIONS = 5

# loop_orchestrator.py
def loop_until_clean(..., max_versions: int = 8):
```

**DOCS_OR_ACTIVATION_GAP:** The module-level default in `stop_conditions.py` is 5, but `loop_orchestrator.py` defaults to 8. The `loop_until_clean` always passes its own `max_versions` into the state dict (line 416: `'max_versions': max_versions`), so the orchestrator's default (8) wins. The `stop_conditions.py` default of 5 is dead code and never applied when invoked from `loop_orchestrator`. This is inconsistent but not a bug; the `stop_conditions.py` value is effectively documentation that has drifted. Update `stop_conditions.py` or remove the constant.

---

### 1.6 `qwake.py` — Asymmetric Error Path in Shutdown Sequence

**File:** `qwake.py`, function `qwake()`, lines 165-177

```python
def qwake(ledger_dir: str, kill_model: bool = True) -> None:
    closeout_all(ledger_dir)
    runs_dir = str(Path(ledger_dir).resolve().parent / "runs")
    gc_orphan_runs(runs_dir)
    if kill_model:
        teardown_model_server(ledger_dir)
```

**TRUE_RISK_CANDIDATE:** If `closeout_all()` raises an exception (e.g. lease file corruption, filesystem error), `gc_orphan_runs()` and `teardown_model_server()` never execute. This leaves orphan runs uncleaned and the model server running. No try/finally wrapper exists. The caller (`main()` or external script) must handle this, but the function itself provides no guaranteed cleanup.

---

## 2. LOGGING & FILE SIDE EFFECTS

### 2.1 `loop_orchestrator.py` — Silent Exception Swallowing in Logging/Progress

**File:** `loop_orchestrator.py`

| Function | Lines | Pattern |
|----------|-------|---------|
| `_log_event()` | 40-49 | `except: pass` |
| `_update_meta()` progress block | 170-185 | `except: pass` |

**TRUE_RISK_CANDIDATE:** Both functions silently swallow ALL exceptions. While this is intentional (logging must never crash the main loop), it means filesystem issues (disk full, permissions, path errors) in the ledger/progress write path produce zero diagnostic output. The only evidence of failure is missing log entries or stale progress files. Consider changing to `except Exception` with a stderr fallback or a secondary log target when the primary ledger write fails.

---

### 2.2 `loop_orchestrator.py` — Phase Log Timestamp Collision (Low Risk)

**File:** `loop_orchestrator.py`, `_phase_log_path()`, line 53

```python
stamp = datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')
```

**TRUE_RISK_CANDIDATE (Low):** Timestamp resolution is 1 second. If two Hermes invocations in the same phase complete within the same second, the second `_write_phase_log()` call overwrites the first's log file. The phases are sequential (not parallel), so this is unlikely, but if `_run_hermes` fails fast (e.g. TimeoutExpired where the process exits instantly), a timeout log could be overwritten by the next invocation's log in rare edge cases. Consider microsecond or UUID suffixes.

---

### 2.3 `qwake.py` — Unused Helper Function (`_ledger_path`)

**File:** `qwake.py`, lines 28-29

```python
def _ledger_path(ledger_dir: str, *parts: str) -> Path:
    return Path(ledger_dir).resolve() / "ledger" / os.path.join(*parts)
```

**DOCS_OR_ACTIVATION_GAP:** This function is defined but never called anywhere in `qwake.py`. All callers construct their own paths inline. Dead code — recommend removal for clarity. Also note the type annotation says `-> str` but returns a `Path` object (minor type hint error).

---

### 2.4 `qwake.py` — `gc_orphan_runs()` Return Dict Has Misleading Key

**File:** `qwake.py`, function `gc_orphan_runs()`, lines 106-146

Return dict structure: `{"archived": [...], "removed": [], "kept_recent": n, "kept_complete": m}`

**DOCS_OR_ACTIVATION_GAP:** The `"removed"` key is always `[]` because the GC now archives to `_failed/` instead of deleting. The key suggests deletion still happens, which is misleading. Either remove the key or rename it to something meaningful like `"errors"` or `"archive_failures"`.

---

## 3. BENCHMARK CORRECTNESS

### 3.1 Metric Verification

| Metric | Result | Verdict |
|--------|--------|---------|
| Cases | 12 | ✅ |
| Hybrid exact Recall@5 | 12/12 | ✅ Perfect |
| Hybrid exact Recall@1 | 5/12 (41.7%) | ⚠️ Low — see 3.2 |
| Client-side boosted Recall@1 proof | 12/12 | ✅ Perfect |
| QSleep exact-source hits | 12/12 | ✅ Perfect |
| Average latency | 333.6 ms | ✅ Acceptable |

### 3.2 Server-Side Ranking Gap

**TRUE_RISK_CANDIDATE:** Server-side `/query` returns the correct answer at rank 1 only 5/12 times (41.7%). The remaining 7 cases require client-side re-ranking to reach rank 1. The rank histogram shows positions {1:5, 2:3, 4:3, 5:1} — notably rank 3 is absent. This pattern (ranks 4 and 5 appearing but not 3) suggests the scoring function may have discontinuities. While the client-side boost proves Recall@1 is achievable, the server gap means any consumer of the raw `/query` results (without boost) gets wrong top-1 answers 58% of the time.

### 3.3 Latency Outliers

| Case | Latency (ms) | vs Average |
|------|-------------|------------|
| A1_stale_ports | 1297.86 | 3.9x avg |
| C2_claude_mem_writer_policy | 478.77 | 1.4x avg |
| A3_codex_claude_mem_install | 682.20 | 2.0x avg |

**TRUE_RISK_CANDIDATE:** A1_stale_ports at ~1.3s is a significant outlier. Under load (24 concurrent QSleep clusters), one slow query could back up the entire batch. The 1-second-at-95th-percentile should be validated under full Qnight load. No timeout is set at the HTTP query layer.

### 3.4 All QSleep at Loop=1

**TEST_GAP_CANDIDATE:** Every benchmark case completed at QSleep loop=1 (single pass, no iteration). The multi-version iteration path (loop 2+) was never exercised in this benchmark. The iteration logic in `step_qdreamer2()` (lines 342-369) and the `check_stop()` conditions remain untested in integration. The `alien_source_id` detection, `json_error_count` escalation, and `audit_fail_count >= max_fail` stop conditions have zero coverage.

---

## 4. DRY-RUN SAFETY

### 4.1 PowerShell Wrapper Dry-Run

**File:** `run_qnight_with_retry.ps1`, lines 29-32

```powershell
if ($DryRun) {
    Write-Output "[qnight-wrapper] dry-run command: python $($args -join ' ')"
    exit 0
}
```

**Verdict:** ✅ Clean. The `-DryRun` switch prints the constructed command and exits 0 without any side effects. Verified by audit packet: actual execution returned exit 0 and did not start Qnight.

### 4.2 No Orchestrator-Level Dry-Run

**File:** `loop_orchestrator.py` — no dry-run mode exists.

**TRUE_RISK_CANDIDATE:** The orchestrator always writes phase logs, creates meta files, spawns Hermes subprocesses, and generates candidate/audit JSON files. There is no `--dry-run` mode. A "preview" of what the loop would do requires actual execution with side effects. For a production system that writes files and starts external processes, a no-op validation mode would be valuable for CI.

---

## 5. WINDOWS / POWERSHELL RISK

### 5.1 `run_qnight_with_retry.ps1` — No try/catch Around Python Invocation

**File:** `run_qnight_with_retry.ps1`, lines 34-35

```powershell
    & python @args *> $log
    $code = $LASTEXITCODE
```

**TRUE_RISK_CANDIDATE:** With `$ErrorActionPreference = "Stop"` (line 8), a PowerShell-terminating error from `python` (e.g. Python not found, script crash that throws a PowerShell-level exception) will **terminate the script immediately** without logging, without retry, and with no exit code. The script only handles exit codes via `$LASTEXITCODE`, not exceptions. A `try/catch` around the `& python` call is needed to guarantee retry behavior even when `python` itself throws.

### 5.2 `run_qnight_with_retry.ps1` — No External Timeout

**TRUE_RISK_CANDIDATE:** The wrapper has no timeout mechanism. If `clm_qnight_runner.py` hangs (e.g. Hermes subprocess deadlock, network stall), the wrapper hangs permanently. For a 24-cluster Qnight, a single stuck runner blocks all retries. Consider adding a `Start-Process -PassThru` with `$process.WaitForExit($timeoutMs)` and `Stop-Process -Force` on timeout.

### 5.3 `run_qnight_with_retry.ps1` — Hardcoded Audit Path

**File:** `run_qnight_with_retry.ps1`, line 11

```powershell
$OutDir = "D:\BR\ToolQ_QSleep_Audit_20260627\run_logs"
```

**DOCS_OR_ACTIVATION_GAP:** The output directory is hardcoded to the audit scratch area `D:\BR\...`. This makes the script unsuitable for production use outside this audit context. Should be parameterized with a default parameter or derived from `$ToolQ`. Currently works for tonight's test.

### 5.4 Retry Logic — Off-by-One in Loop Semantics

**File:** `run_qnight_with_retry.ps1`, lines 15-46

```powershell
$attempt = 0
while ($attempt -le $MaxRetries) {
    $attempt += 1   # first iteration: attempt=1
    ...
    if ($attempt -gt $MaxRetries) {  # after max iterations
```

With `$MaxRetries=2`: attempts run at 1, 2, 3 (three total). The condition `$attempt -le $MaxRetries` with pre-increment means `while (0 ≤ 2) → attempt=1 → while (1 ≤ 2) → attempt=2 → while (2 ≤ 2) → attempt=3 → while (3 ≤ 2) = false → stop`. So max 3 attempts, exit on 3rd failure. The condition `$attempt -gt $MaxRetries` (line 42) correctly fires on attempt 3. While functionally correct, the semantics are confusing: `$attempt` starts at 0, and `$MaxRetries=2` means "2 retries" but actually allows 3 total tries (initial + 2 retries). Consider `$attempt=1; while ($attempt -le ($MaxRetries+1))` for clarity.

---

## 6. ACCIDENTAL DESTRUCTIVE ACTION RISK

### 6.1 `qwake.py` — Archive Instead of Delete

**File:** `qwake.py`, `gc_orphan_runs()`, lines 135-144

```python
failed_root = runs / "_failed"
failed_root.mkdir(exist_ok=True)
dest = failed_root / child.name
if dest.exists():
    dest = failed_root / ("%s-%d" % (child.name, int(now)))
shutil.move(str(child), str(dest))
```

**Verdict:** ✅ The change from deletion to archive under `_failed/` is a significant safety improvement. Key safety properties:

- Directories starting with `_` are skipped (line 123) — safe for `_failed` and `_stale`.
- Name collisions handled via timestamp suffix (lines 138-139).
- `shutil.move` is a rename on same filesystem — atomic and fast.
- On move failure, falls through to `kept_recent += 1` (line 143) — conservative.

**TRUE_RISK_CANDIDATE (Low):** No limit on `_failed/` growth. If many runs fail, the `_failed/` directory accumulates indefinitely with no cleanup/retention policy. Consider a max-age or max-size GC for `_failed/` itself.

### 6.2 `qwake.py` — Closeout/Shutdown Ordering

**File:** `qwake.py`, `closeout_all()`, lines 63-103

Sequence: expired lease rollback → surviving lease rollback → shutdown state → lock delete

**Verdict:** ✅ Correct order. Leases are rolled back first (both expired and surviving), then the shutdown state is written, and the lock file is cleaned up last. The lock file deletion as the final step means any concurrent process seeing no lock but no shutdown state knows something is in progress.

### 6.3 Audit Packet — Prior Incident: Accidental Qnight Start

Per audit packet: Codo accidentally started Qnight due to a wrapper invocation, then manually cleaned up (`qnight_pause.json` cleared, `metadata.running` removed, `qnight_state.json` set to `running:false`).

**TRUE_RISK_CANDIDATE:** The `qnight_state.json` now contains an `aborted` marker from that cleanup. No code path reads or cleans this marker — it's stale state. If any component checks for `aborted` state or if the marker interferes with state machine transitions on next Qnight start, this could cause unexpected behavior. The marker should be explicitly removed or the code should handle it gracefully.

---

## 7. REMAINING TEST GAPS

### 7.1 No Overnight Full Qnight Run

**TEST_GAP_CANDIDATE:** Full Qnight with 24 clusters has not been run. Benchmarks used `--top-k 5` and `--qsleep-max` limited clusters. Realistic concurrency, disk I/O, Hermes queue backpressure, and total wall-clock time are unknown. The overnight run is the true validation — tonight's test is critical.

### 7.2 `hermes_crash` Branch Untested

**TEST_GAP_CANDIDATE:** The `hermes_crash` code path (non-zero exit with empty stdout/stderr) has no unit or integration test. See section 1.2 above. A monkeypatch test is needed before the overnight run.

### 7.3 Multi-Version Loop Not Tested

**TEST_GAP_CANDIDATE:** All 12 benchmark cases converged at loop=1. The iteration logic in `step_qdreamer2()` (QRemer→QDreamer→audit→fix→vNext) has never been exercised end-to-end. The `check_stop()` thresholds (`MAX_CONSECUTIVE_AUDIT_FAIL=3`, `MAX_JSON_ERRORS=3`, `ALIEN_SOURCE_ID_BURST=2`) are untested in integration.

### 7.4 Vector Chunk Evidence Path Not Tested

**TEST_GAP_CANDIDATE:** The benchmark dataset may not have vector chunk source IDs (all 12 cases show QSleep exact-source hits at loop=1). The evidence matching gap for vector chunks (section 1.4) would only manifest with findings that specifically reference vector chunk IDs. Adding test cases with vector-chunk-backed findings would expose the bug.

### 7.5 No Archive Retry Path

**TEST_GAP_CANDIDATE:** Once a run is archived to `_failed/`, there is no mechanism to retry or re-examine it. The archive is purely for forensic preservation. If the overnight run encounters failures, the failed runs are preserved but not automatically retried. No monitoring/alerting exists for `_failed/` growth.

---

## 8. SUMMARY OF FINDINGS

### TRUE_BUG_CANDIDATE

| # | File | Line(s) | Description | Severity |
|---|------|---------|-------------|----------|
| B1 | `loop_orchestrator.py` | 257 | Vector chunk IDs missing from raw packet text lookup → false evidence failures for vector-backed findings | High |
| B2 | `qwake.py` | 28-29 | `_ledger_path` function unused, type annotation says `-> str` returns `Path` | Low |

### TRUE_RISK_CANDIDATE

| # | File | Line(s) | Description | Severity |
|---|------|---------|-------------|----------|
| R1 | `loop_orchestrator.py` | 148-152 | `hermes_crash` detection may miss crashes with only non-printable chars in output | Low |
| R2 | `loop_orchestrator.py` | 457, 473 | QDreamer1/2 exceptions re-raised instead of graceful bail (unlike QRemer) | Medium |
| R3 | `loop_orchestrator.py` | 40-49, 170-185 | Silent exception swallowing in logging/progress writes masks filesystem issues | Medium |
| R4 | `loop_orchestrator.py` | 53 | Phase log filename has 1-second resolution — overwrite risk in edge case | Low |
| R5 | `loop_orchestrator.py` | — | No orchestrator-level dry-run mode | Low |
| R6 | `qwake.py` | 165-177 | `qwake()` has no try/finally — if `closeout_all()` fails, orphan GC and model kill are skipped | Medium |
| R7 | `qwake.py` | 135-144 | `_failed/` archive has no retention/GC policy → indefinite growth | Low |
| R8 | `run_qnight_with_retry.ps1` | 34-35 | No try/catch around `python` invocation — PowerShell `ErrorAction Stop` terminates without retry | High |
| R9 | `run_qnight_with_retry.ps1` | 15-46 | No external timeout — runner hang blocks all retries indefinitely | High |
| R10 | — | — | `qnight_state.json` contains stale `aborted` marker from Codo cleanup; no code handles it | Medium |
| R11 | Benchmark | — | Server-side Recall@1 only 41.7% (5/12); 7/12 require client-side boost | Medium |
| R12 | Benchmark | — | Latency outlier at 1.3s (A1_stale_ports); no query-layer timeout | Medium |

### TEST_GAP_CANDIDATE

| # | Description | Severity |
|---|-------------|----------|
| T1 | Full Qnight overnight with 24 clusters not yet run | High |
| T2 | `hermes_crash` branch not unit-tested via monkeypatch | Medium |
| T3 | Multi-version iteration loop (v002+) never exercised — all benchmarks at loop=1 | Medium |
| T4 | Vector chunk evidence path not covered by benchmark dataset | Medium |
| T5 | Archive retry path — no mechanism to retry failed runs in `_failed/` | Low |
| T6 | No monitoring/alerting for `_failed/` accumulation | Low |

### DOCS_OR_ACTIVATION_GAP

| # | File | Description | Severity |
|---|------|-------------|----------|
| D1 | `stop_conditions.py` | Default `MAX_VERSIONS=5` is dead code; orchestrator defaults to 8 | Low |
| D2 | `qwake.py` | Return dict key `"removed"` is always empty — misleading | Low |
| D3 | `run_qnight_with_retry.ps1` | Hardcoded `$OutDir` to audit scratch area, not parameterized | Low |
| D4 | `run_qnight_with_retry.ps1` | Retry loop semantics (`$attempt=0`, `-le $MaxRetries`) are confusing | Low |

### MISUNDERSTANDING_OR_NEEDS_VERIFICATION

None identified.

---

## 9. TONIGHT-TEST READINESS

**Pre-flight checks for the overnight Qnight run:**

1. **Fix B1** (vector chunk evidence gap) before the run — false audit failures would waste Hermes iterations and possibly trigger `audit_fail_count >= max_fail` stop condition prematurely.
2. **Fix R8** (PowerShell try/catch) — a single python launch error kills the entire retry loop with no feedback.
3. **Verify T1** is the primary objective of tonight — run full 24 QSleep clusters.
4. **Verify T2** before relying on `hermes_crash` detection in production.
5. **Clean R10** — remove the stale `aborted` marker from `qnight_state.json` before Qnight starts to prevent state machine confusion.
6. **Consider R9** — adding a 30-minute timeout per runner attempt would prevent a single hung process from stalling the entire overnight batch.

---

*End of HermC1 Detailed Audit. Audit only — no files were modified.*
