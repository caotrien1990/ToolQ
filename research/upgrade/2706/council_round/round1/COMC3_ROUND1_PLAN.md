# ComC3 Round 1 Plan — QSleep Tonight-Test: Tool/Benchmark/Lower-Risk POV

## Identity

- **Worker:** ComC3
- **Role:** Conservative tool/test/benchmark gatekeeper — no source edits, validate before run, measure after run
- **Objective:** Lower-risk POV for tonight's QSleep test
- **Mode:** Read-only planning; write only this output

## Files Read

| # | Path | Purpose |
|---|---|---|
| 1 | `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\ROUND1_PROMPT.md` | Task definition |
| 2 | `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\CONTEXT.md` | Audit context, failure ledger, patch list |
| 3 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\report.md` | Benchmark summary (12 cases) |
| 4 | `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\results.jsonl` | Raw per-case results (12 rows) |
| 5 | `D:\BR\ToolQ_QSleep_Audit_20260627\round1\HERMC1_SUPPORT_RESEARCH.md` | HermC1 deep analysis |
| 6 | `D:\BR\ToolQ_QSleep_Audit_20260627\round1\OPEC4_LOCAL_SCAN.md` | OpeC4 local benchmark scan |
| 7 | `D:\BR\ToolQ_QSleep_Audit_20260627\round1\OPEC2_NEEDS_CONSOLIDATION.md` | OpeC2 consolidated taxonomy |

## Evidence-Based Findings

### TA0 — QSleep Reliability/Observability/Runtime/Loop Convergence

**QSleep exact-source hits = 12/12 (100%). Coverage is NOT the bottleneck.**

However, the overnight failure ledger shows convergence and timeout failures on clusters that the benchmark never exercises:

| Failure Class | Raw Groups | Frequency | Root Cause Signal |
|---|---|---|---|
| `no_converge loop 3` | raw-1-2-3-4-6, raw-30-31-32-33-34, raw-89-91-95-96-97 | 6+ clusters | Cannot distinguish QDreamer2 over-generation vs Hermes crash vs timeout — only 240-char tails saved |
| `timeout/json_corrupt at QRemer loop 1` | raw-106-107-108-109-110 | 5 clusters | QRemer timeout beyond Hermes timeout window |
| `timeout at QDreamer1` | raw-69-70-71-72-73 | 5 clusters | Hermes model timeout during first QDreamer pass |
| `silent QRemer crash` | raw-860-861-862-863-864 | 5 clusters | No Hermes log, no artifact. Process vanished (OOM? GPU wedge? Hermes.exe killed?) |

**Key observation from results.jsonl raw data:** The 12 benchmark cases all come from already-synced QSleep clusters (each case has a non-empty `qsleep_run` path). This means the benchmark tests **final candidate quality** but does NOT test the QSleep convergence pipeline itself. We have zero measurements of:
- Loop count per cluster (v001→v002→...→audit_clean)
- Per-phase duration (QRemer, QDreamer1, QDreamer2)
- Phase-level failure mode distribution

**Codo's patches improve logging but leave gaps:**
- ✅ `_failed/` preserve crash artifacts (good)
- ✅ Hermes start/exit/timeout logging with exit code + tails (good)
- ⚠️ Tails are 240 chars only — not enough for offline root cause
- ⚠️ Silent crash (raw-860 class) still invisible — no wrapper guarding empty-buffer non-zero exit
- ✅ `--qsleep-max-audit-fails`, `--qsleep-hermes-timeout-sec` CLI flags (good)
- ⚠️ `HERMES_BASE = ['hermes', 'chat', '-p', 'qsleep', ...]` hardcoded at loop_orchestrator.py:20

### TA1 — Hybrid-vs-QSleep Audit

**Proven ranking gap — 5/12 cases have exact rank >= 2:**

| Case | Exact Rank | Keyword Rank | Expected IDs | Top-5 Signal |
|---|---|---|---|---|
| A1_stale_ports | 4 | 1 | 29,30 | [308, 307, 306, 29, 347] — 3 hits from same unrelated OBS session beat exact hit 29 |
| A3_codex_claude_mem_install | 5 | 5 | 47,48 | [1538, 1062, 46, 960, 48] — exact hit 48 barely scrapes #5; 47 not in top-5 |
| A5_vector_vs_rag | 4 | 1 | 148,149,150 | [1119, 1819, 1122, 149, 148] — keyword finds at #1 but exact buried at #4 |
| B2_broker_sender_schema | 4 | 1 | 35 | [223, 21, 220, 35, 759] — keyword rank 1 vs exact rank 4 |
| B3_same_identity_sender | 2 | 2 | 209 | [1009, 209, 339, 338, 599] — marginal but not #1 |
| C2_claude_mem_writer_policy | 2 | 1 | 139,140 | [116, 139, 140, 141, 118] — keyword rank 1 vs exact rank 2 |

**Recall@1 = 7/12 (58%).** Hybrid finds exact ids in top-5 for all 12 cases but only 7 at rank 1. The remaining 5 cases have exact ids at ranks 2-5, buried by higher-scoring hits from unrelated sessions.

**Root cause pattern:** The Hybrid `/query` endpoint weights recency or session-volume too high. In A1, three hits from the same OBS session (ids 308, 307, 306) all outrank the exact expected id (29). In A3, the top 4 hits are from high-volume Codex session logs, not distilled observations.

### TA2 — Rawdata-vs-Query Benchmark

**Benchmark gaps identified across all support artifacts (unanimous):**

The current benchmark measures:
- ✅ Hybrid hits@5 (12/12)
- ✅ Hybrid exact-id hits@5 (12/12)
- ✅ QSleep candidate hits (12/12)
- ✅ QSleep exact-source hits (12/12)
- ✅ Exact rank per case
- ✅ Keyword rank per case

Missing (HermC1 + OpeC4 + OpeC2 all agree):
- ❌ Per-query latency (ms)
- ❌ Per-phase timing (QRemer, QDreamer1, QDreamer2 duration)
- ❌ QSleep loop count per cluster
- ❌ QSleep fail reason breakdown (timeout, json_corrupt, no_converge, max_versions, silent crash)
- ❌ Recall@1 (computed but not reported as benchmark metric)
- ❌ Rank distribution histogram
- ❌ Keyword-vs-exact gap delta
- ❌ Backlog drain rate (new / total_remaining)

## Upgrade Plan For Tonight

### Principle: No source edits. Tool/benchmark/test-level changes only.

### TA0-T1: Pre-flight QSleep config hardening

**Action:** Run `clm_qnight_runner.py` with tightened config for tonight's test.

Codo already shipped `--qsleep-max-audit-fails` and `--qsleep-hermes-timeout-sec` CLI flags. Tuning defaults is zero-risk.

### TA0-T2: External wrapper for Hermes crash capture

**Action:** Create external wrapper script (not a source edit — lives in BR audit directory) that wraps `clm_qnight_runner.py` with full stdout/stderr capture to a timestamped log file.

### TA0-T3: External process monitor (PowerShell)

Wrap `clm_qnight_runner.py` in a PowerShell script that retries on non-zero exit and checks for `_failed/` artifacts after each run. Max 2 retries.

### TA1-T1: Benchmark ranking gap — discovery only

**Action:** Run existing small benchmark. Manually inspect `hybrid_top_ids` in results.jsonl to confirm ranking pattern. No code changes tonight.

### TA1-T2: Defer exact-id scoring boost to tomorrow

The exact-id scoring boost (TA1-P1 per OpeC2 taxonomy) requires modifying the Hybrid `/query` endpoint. **Defer to tomorrow** after tonight's baseline run.

### TA2-T1: Post-processing benchmark metrics

**Action:** Create a new script `post_process_benchmark.py` in the BR audit directory that:
1. Reads `results.jsonl`
2. For each case, reads QSleep run metadata from `qsleep_run` path
3. Extracts: loop_count, stopped_reason, phase timings
4. Outputs enriched table with all metrics

This is a **new file in the audit directory** — not a source edit to QSleep.

### TA2-T2: Acceptance criteria gate

| # | Criterion | Baseline | Tonight Target |
|---|---|---|---|
| 1 | Hybrid exact-id Recall@5 | 12/12 | 12/12 (no regression) |
| 2 | Hybrid exact-id Recall@1 | 7/12 | >= 9/12 |
| 3 | QSleep coverage | 12 new | >= 24 new clusters |
| 4 | QSleep fail rate | 2/18 (11%) | <= 15% |
| 5 | Zero artifacts deleted | N/A | All orphan/crash under _failed/ |
| 6 | Full benchmark metrics | No | Latency, loop count, recall@1, precision |
| 7 | A3 exact rank | 5 | <= 2 |

## Tomorrow Benchmark Expansion

### TA2-M1: Metric additions to benchmark script (source edit)

New fields needed: `hybrid_top_scores`, `qsleep_loop_count`, `qsleep_stopped_reason`, `qsleep_phase_timing`, `qsleep_fail_detail`, `keyword_vs_exact_delta`.

### TA2-M2: Expand case coverage from 12 to 20-25

Add 5+ cases from failed raw groups and 5+ from silent crash class.

### TA2-M3: Score distribution analysis

Per-case: compute delta between rank-1 score and exact-id match score to determine correct boost multiplier (1.5x vs 2x vs 3x).

### TA2-M4: Automated acceptance gate

Abort full overnight run if: recall@5 < 12/12, recall@1 < 9/12, fail rate > 15%, zero _failed/ dirs when errors exist.

## Risks

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Exact-id boost may over-rank old matches | Med | Low-Med | Use 2x multiplier first pass; validate with benchmark |
| QDreamer2 tightening may over-prune findings | Low-Med | Med | Monitor `new` count drop; compare to baseline |
| max-audit-fails=5 may be insufficient | Low | Low | Can tune to 6 or 7 — no code change |
| Silent crash detection may miss GPU OOM | Med | Medium | External wrapper catches exit code but not GPU wedge |
| 24-cluster target aggressive vs 240 backlog | High | Low | 33% improvement over baseline; acceptable if fail rate holds |

## Acceptance Criteria

### Hard Gates
1. Benchmark Recall@5 = 12/12 — zero regression
2. Benchmark Recall@1 >= 9/12 — from 7/12 baseline
3. QSleep coverage >= 24 new clusters
4. QSleep fail rate <= 15%
5. Zero artifacts deleted — all orphan/crash under _failed/

### Soft Gates
6. Full benchmark report with latency, loop count, recall@1, precision
7. A3 exact rank <= 2
8. Keyword-vs-exact gap <= 1 for all cases

### Post-Run
9. Failure ledger updated with tonight's outcomes
10. Post-processing script output saved alongside benchmark report

## Backlog / Not Tonight

| Scope | Why |
|---|---|
| Full pipeline architecture rewrite | Non-goal. QSleep coverage is 100%. |
| Hybrid query reindex/rebuild | Ranking issue is scoring, not data quality. |
| New LLM models or tools | Not the bottleneck. |
| QSleep parallelization | VRAM contention risk. |
| GPU mode mid -> full | CONTEXT.md warns VRAM wedge. mid is stable. |
| Full overnight run without metric gate | Must have TA2 metrics first. |
| Edit [A] project-orchestrator | Explicitly prohibited. |
| QDreamer2 further tightening | Needs baseline data first. |
| HERMES_BASE env var | Config change, not needed if profile exists. |
| --qsleep-max-versions CLI flag | Code change. Not bottleneck tonight. |
| Score distribution collection | Requires source edit. Tomorrow. |

## Self-Check

- [x] TA0: Three concrete actions — config tuning, external wrapper, process monitor
- [x] TA1: Ranking gap documented with evidence from results.jsonl raw data
- [x] TA2: Benchmark gap analysis with concrete missing fields and post-processing approach
- [x] Zero source edits to QSleep pipeline or ToolQ codebase
- [x] All acceptance criteria are measurable pass/fail
- [x] Risks honestly assessed with mitigations
- [x] Backlog explicitly framed
- [x] Output written to output_path
