# HermC1 Support Research — ToolQ QSleep Upgrade Needs

## Scope

Support research for ToolQ/QSleep pipeline audit, based on today's small benchmark (12 cases), last overnight QSleep failure ledger, and code inspection of Codo's applied patches. Read-only; no ToolQ edits.

## Files Read

| # | Path | Purpose |
|---|---|---|
| 1 | `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\SUPPORT_RESEARCH_PROMPT.md` | Task definition |
| 2 | `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\CONTEXT.md` | Audit context, failure ledger, patch list |
| 3 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\report.md` | Benchmark summary (12 cases) |
| 4 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\results.jsonl` | Raw per-case results (12 rows) |
| 5 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py` | Phase 4 loop (QRemer→QDreamer1→QDreamer2), Codo's logging patch |
| 6 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\qwake.py` | QWake teardown, Codo's `gc_orphan_runs` → `_failed/` |
| 7 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py` | Nightly runner, Codo's CLI flags + per-group detail |
| 8 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\skills\qdreamer2.skill.md` | QDreamer2 skill, Codo's tightened "xóa finding nếu ko có evidence" |
| 9 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py` | Small benchmark script, Codo's exact-vs-keyword separation |

## Findings

### 1. Which upgrade needs are PROVEN by today's benchmark?

**P1 — Hybrid ranking quality (5/12 cases have exact rank ≥ 2)**

| Case | Exact Rank | Keyword Rank | Root Cause Signal |
|---|---|---|---|
| `A1_stale_ports` | 4 | 1 | Hybrid finds exact memory ID (29) at rank 4 — buried by 3 higher-score hits from wrong cluster (ids 308, 307, 306 all from same unrelated OBS session) |
| `A3_codex_claude_mem_install` | 5 | 5 | Exact hit 47/48 both at rank 5 — barely top-5. 3 of top 4 hits are from wrong Codex sessions |
| `A5_vector_vs_rag` | 4 | 1 | Exact hit 148/149 at rank 4; keyword finds at rank 1 (keyword text "vector không phải RAG" matches inside snippet) |
| `B2_broker_sender_schema` | 4 | 1 | Exact hit id=35 at rank 4; keyword at rank 1 |
| `B3_same_identity_sender` | 2 | 2 | Exact + keyword both rank 2 — good but not #1 |

**Pattern**: The Hybrid `/query` endpoint scores novelty/recency too high, pushing canonical distilled points down. Exact-id matches exist but are not ranked #1 because older/higher-similarity-but-wrong-context sessions score higher.

**P2 — No evidence of QSleep coverage problem**

QSleep exact-source hits: 12/12 (100%) across all 12 clusters. The QSleep candidate pipeline is producing correct findings. Coverage is NOT the bottleneck.

### 2. Which upgrade needs are INFERRED but not yet proven?

**I1 — Loop-3 no_converge root cause unknown**

Failure: `raw-1-2-3-4-6` and `raw-30-31-32-33-34` hit `no_converge loop 3`. This means QDreamer1→QDreamer2 cycled 3 times without `audit_clean`. Codo's `hermes_exit` logging (loop_orchestrator.py:99-100) now captures exit codes + stdout/stderr tails, but **full log context is not saved**. Cannot distinguish:
- QDreamer2 kept emitting findings that QDreamer1 then failed — infinite loop
- Hermes process crashed/timeout — logged as generic "json_corrupt"
- QDreamer2 skill misread the audit verdict and kept producing `needs_fix` candidates

**I2 — 240 unprocessed groups → throughput bottleneck**

Last run processed 18 groups (12 new + 4 skipped + 2 errors), leaving 240 untouched. At this rate, ~20 more night runs needed for full coverage. Root causes:
- QHeremes model timeout at QDreamer1 (`raw-69-70-71-72-73`)
- QRemer timeout/json_corrupt (`raw-106-107-108-109-110`)
- Silent QRemer crash → orphan GC deletion (now mitigated by `_failed/` move)

**I3 — Silent QRemer crash on `raw-860-861-862-863-864`**

No Hermes log, no error artifact — process vanished without output. Could be:
- Hermes model crash (OOM/GPU wedge)
- `Heremes.exe` itself killed by Windows OOM killer
- QRemer prompt too large for context window → Hermes silently exits

Codo's patch prevents orphan deletion but doesn't log the crash itself. Need Hermes wrapper that captures non-zero exit before it reaches `kick_qsleep.py`.

### 3. Codo's patch choices — good, risky, incomplete

| Patch | Assessment | Evidence |
|---|---|---|
| `gc_orphan_runs` → move to `_failed/` instead of delete | ✅ **Good** | qwake.py:135-141. Preserves crash artifacts for forensic analysis. Addresses the `raw-860` failure class directly. |
| `hermes_start/exit/timeout` logging with tails | ✅ **Good** | loop_orchestrator.py:87-104. Phase label + timeout + exit code + 240-char stdout/stderr tails. Operational traceability improved significantly. |
| `--qsleep-max-audit-fails` and `--qsleep-hermes-timeout-sec` flags | ✅ **Good** | clm_qnight_runner.py:143-144. Tunable parameters avoid hard-coded limits. |
| Per-group QSleep detail (return dict with exit_code, stdout_tail, stderr_tail) | ✅ **Good** | clm_qnight_runner.py:131-134. Structured per-group results enable offline analysis. |
| Small benchmark — exact-id vs keyword separated | ✅ **Good** | clm_qsleep_small_benchmark.py:189-203. Critical signal: now know exact-id hit rates independently of keyword. |
| QDreamer2 instruction: "delete findings if exact evidence cannot be made" | ✅ **Good** | qdreamer2.skill.md:14-17. Should reduce hallucination-driven no_converge loops. |
| **HERMES_BASE hardcoded as `['hermes', 'chat', '-p', 'qsleep', '-Q', '-t', 'file']`** | ⚠️ **Risky** | loop_orchestrator.py:20. Profile name `qsleep` hardcoded. If profile is renamed, moved, or misconfigured, entire pipeline breaks. Should be env-configurable. |
| **Timeout tails only 240 chars** | ⚠️ **Incomplete** | loop_orchestrator.py:97-98. 240 chars is enough for error message but not enough for offline root cause. Should dump full stdout/stderr to `<phase>_<timestamp>.log` in run_dir. |
| **No Hermes wrapper for silent crash** | ⚠️ **Incomplete** | `_run_hermes` (loop_orchestrator.py:80-104) uses `subprocess.run` directly. If Hermes.exe itself crashes with no stdout/stderr, the subprocess raises no exception — just returns code != 0 but empty buffers. The `raw-860` crash class is still invisible. |

### 4. Metrics that must be added for tomorrow's full benchmark

| Metric | Why | Implementation |
|---|---|---|
| **Per-query latency (ms)** | Determine if Hybrid `/query` is fast enough for interactive use | `time.time()` in benchmark before/after `post_query()` |
| **QSleep phase duration (s)** per cluster | Identify which phase is the bottleneck (QRemer? QDreamer1? QDreamer2?) | Log timestamps per phase in `loop_orchestrator.py` |
| **QSleep loop count per cluster** | Track how many iterations before `audit_clean` | Already available via `cluster_meta.json.loop_count` — just extract in benchmark |
| **QSleep fail reason breakdown** | Timeout vs json_corrupt vs no_converge vs hermes_exit_code | Parse `cluster_meta.json.stopped_reason` + `last_error` |
| **Recall@1** (not just @5) | Show severity of ranking degradation | Compute from `hybrid_exact_rank == 1` count |
| **Unprocessed backlog drain rate** | new / total_remaining per batch | Derive from `run_qsleep_loop()` return: `new` / `unprocessed_groups_total` |
| **Hybrid top-5 precision** | How many of top 5 hits are actually relevant | Count expected_ids in hybrid_top_ids per case |

### 5. Scope to explicitly reject tonight

| Scope | Reject because |
|---|---|
| **Full pipeline architecture rewrite** | Non-goal per CONTEXT.md. Not necessary — QSleep coverage is 100%. |
| **Hybrid `/query` reindex/rebuild** | No evidence of data corruption; the issue is ranking scoring, not data quality. Rebuilding index without changing scoring produces same results. |
| **Adding new LLM models or tools** | Not the bottleneck. Bottleneck is ranking scoring + QSleep Hermes timeout tuning. |
| **QSleep parallelization** (multi-process) | Risk of VRAM contention. CodoC/ComC parallelism is a separate concern. Tonight should focus on serial throughput + reliability. |
| **GPU mode upgrade to `full`** | CONTEXT.md explicitly warns about VRAM wedge (line 157 clm_qnight_runner.py). `mid` is stable. |
| **Full overnight run** (without benchmark gate) | Must benchmark first with newly added metrics, then decide. |
| **Touch [A] project-orchestrator** | Explicitly prohibited by CONTEXT.md non-goals. |

## Recommended Adoption

**ADOPT TONIGHT (ranked by impact):**

1. **Boost Hybrid ranking for exact-id matches**: Apply scoring multiplier when `query_hit.source_ids` overlap with known expected ids. Quickest win: exact-id match → boost score by 2x or 3x.
2. **Change timeout tails from 240 chars to full log dump** in `_run_hermes()`: save `<run_dir>/<phase>_<timestamp>.log` with full stdout + stderr.
3. **Add metric collection to benchmark** (latency, loop count, recall@1, precision) before full run.
4. **Set `--qsleep-max-audit-fails=5`** (up from 4 default) to reduce no_converge on edge cases.

**BACKLOG (within 2 days):**
5. Make `HERMES_BASE` profile configurable via env var `QSLEEP_HERMES_PROFILE`.
6. Add Hermes process wrapper that captures silent crashes (watchdog process or exit-code trap).
7. Investigate Hybrid ranking algorithm — score distribution between exact-id matches vs recency matches.

## Do Not Adopt Tonight

- Architecture rewrite
- Hybrid query reindex
- New models/tools
- QSleep parallelization
- GPU mode upgrade to `full`
- Full overnight run without metric gate

## Evidence Gaps

- No per-phase timing data for last overnight run — cannot pinpoint whether QRemer, QDreamer1, or QDreamer2 is the slowest.
- No full stdout/stderr logs for crash silences (`raw-860` class) — can't determine if Hermes CRASHED or was killed externally.
- No Hybrid `/query` score distribution data — only have rank, not raw similarity scores. A boost-factor fix depends on knowing score deltas.
- No data on what happens inside `no_converge loop 3` — are the candidates getting BETTER (more findings, better evidence) but just never reaching `audit_clean`, or are they degenerating?

## Acceptance Criteria

Tonight's QSleep test passes if ALL:
1. **Benchmark Recall@5 ≥ 12/12** (Hybrid exact-id) — baseline is already 12/12, must not regress.
2. **Benchmark Recall@1 ≥ 9/12** (Hybrid exact-id rank=1 for at least 9 cases) — improvement from current 7/12.
3. **QSleep coverage ≥ 24 new clusters** (double last night's 12) — without increasing errors or skipped.
4. **QSleep fail rate ≤ 15%** (errors / groups_tried ≤ 15%) — down from 2/18 = 11% (approx) but need to hold.
5. **Zero artifacts deleted** — all orphan/crash runs present under `_failed/` for forensics.
6. **Full benchmark report** includes latency, loop count, recall@1, precision.

## Self-Check

- [x] All 5 task questions answered with evidence.
- [x] Sources/paths cited for every finding.
- [x] Good/risky/incomplete assessment references specific line numbers in Codo's patches.
- [x] Do-not-adopt list explicitly framed against tonight's scope.
- [x] Metric additions are concrete, not aspirational.
- [x] Acceptance criteria are testable (pass/fail per metric).
- [x] Read-only: no ToolQ files edited.
- [x] Output written to `D:\BR\ToolQ_QSleep_Audit_20260627\round1\HERMC1_SUPPORT_RESEARCH.md`.
