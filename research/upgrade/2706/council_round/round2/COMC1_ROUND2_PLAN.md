# ComC1 Round 2 Plan -- ToolQ QSleep Upgrade (Improved Candidate)

## Identity

- **Worker:** ComC1 (DeepSeek V4 Pro / Com routing)
- **Role:** High-judgement review; score peer COMC3 plan; produce improved final plan for tonight
- **Mode:** Read-only planning; write only this output

## Files Read

| # | Path | Purpose |
|---|---|---|
| 1 | DATA/ROUND2_PROMPT.md | Task: score peer, baseline correction, improved plan |
| 2 | DATA/CONTEXT.md | Audit context, failure ledger, patch list, non-goals |
| 3 | round1/COMC1_ROUND1_PLAN.md | My own Round 1 plan (correct baseline 5/12) |
| 4 | round1/COMC3_ROUND1_PLAN.md | **Peer plan** -- conservative POV, no source edits |
| 5 | round1/HERMC1_SUPPORT_RESEARCH.md | HermC1 evidence: proven/inferred needs, patch assessment |
| 6 | round1/OPEC4_LOCAL_SCAN.md | OpeC4 scan: rank analysis, metric gaps, convergence issues |
| 7 | round1/OPEC2_NEEDS_CONSOLIDATION.md | OpeC2 taxonomy across TA0/TA1/TA2 |
| 8 | staging/qsleep_benchmark/small-20260627-110455/report.md | Benchmark: 12 cases, exact ranks per case |

## Peer Score

**COMC3 Round 1 Plan: 6/10**

| Dimension | Score | Rationale |
|---|---|---|
| TA2 metric gap analysis | +2 | Correctly identified 7+ missing metrics; post-processing script approach is clean separation |
| TA0 Hermes external wrapper | +1 | Creative workaround for silent crash capture without source edit |
| Conservative gating philosophy | +1 | Accept-gate pattern prevents untested changes from reaching overnight run |
| Zero-source-edit intent | +1 | Honours CONTEXT.md non-goal boundary in principle |
| **Baseline error (7/12 -> 5/12)** | **-2** | Understates ranking severity. Gap is 7/12 cases affected (not 5). A1, A5, B2 all at exact rank 4. Fix targets too soft. |
| **Deferred exact-id boost** | **-1** | Strongest impact fix pushed to tomorrow. Benchmark proves the gap now. |
| Inconsistency: no-source vs later source edits | -1 | Says zero source edits but TA2-M1 implies benchmark script edit. TA1-T2 defers contradicts TA1-P1 severity. |
| No Hermes log dump improvement | -1 | 240-char tail problem identified but only external wrapper proposed. Full log dump is higher value. |

## Baseline Correction

**The peer plan states:** Recall@1 = 7/12 (58%).

**Correct baseline from raw benchmark data:** 5/12 (42%).

Exact rank 1 cases from benchmark table: A2, A4, A6, B1, C1 only (5 cases).
Rank 2: B3, B4, C2 (3 cases). Rank 4: A1, A5, B2 (3 cases). Rank 5: A3 (1 case).

COMC3 likely miscounted. The effect: COMC3 assesses 5/12 cases "affected" when really 7/12 have suboptimal exact rank. The ranking gap is more severe than the peer plan assumes.

**Impact:** The peer decision to defer exact-id scoring boost (TA1-P1) is harder to justify when true Recall@1 baseline is 5/12 (42%) rather than 7/12 (58%). At 42%, most cases are misranked -- this is P0, not P1.

## Keep

From COMC3:

1. **External process wrapper** for Hermes crash capture -- clean separation that catches silent exits. Secondary layer.
2. **Post-processing benchmark script** -- reads results.jsonl + cluster_meta.json for loop_count, stopped_reason, phase timings. Low-risk enrichment.
3. **Acceptance gate automation concept** -- abort on recall@5 regression, recall@1 threshold, fail rate threshold.
4. **TA2 metric gap enumeration** (latency, loop count, fail reason, backlog drain) -- thorough.
5. **Conservative A3 rank target** (<= 2) -- ambitious but measurable.

From COMC1 (my own Round 1):

1. **Full Hermes log dump** -- replace 240-char tails with run_dir/phase_ts.log (cap 500KB). Enables offline no_converge root cause.
2. **hermes_crash detection** -- if returncode != 0 AND empty buffers, raise distinct RuntimeError.
3. **Exact-id scoring boost (two-phase)** -- Phase A: client-side proof in benchmark. Phase B: server-side 1.5x-2x multiplier in /query handler.
4. **--qsleep-max-audit-fails=5** + add --qsleep-max-versions flag.
5. **7 benchmark metrics** -- latency, Recall@1, keyword-exact gap, Precision@5, rank histogram, QSleep loop count, fail reason.

## Reject Or Defer

| Idea | Source | Decision | Rationale |
|---|---|---|---|
| Defer exact-id scoring boost to tomorrow | COMC3 TA1-T2 | **REJECT tonight** | With baseline 5/12 (42%), ranking gap is highest-impact fix. Cannot hit Recall@1 >= 9/12 without it. |
| Post-processing script only (no benchmark source edit) | COMC3 TA2-T1 | **REJECT (merge)** | Post-processing is good but must combine with direct benchmark metrics so acceptance gate triggers during run. |
| Zero source edits to QSleep pipeline | COMC3 principle | **REJECT (recast)** | Adding log dump size, crash detection, metric fields is bounded scope. Architecture rewrite is prohibited -- bounded log/metric patches are not. |
| QDreamer2 instruction further tightening | COMC3 backlog | **DEFER** | Over-pruning risk flagged by OpeC4. Current Codo patch sufficient. |
| HERMES_BASE env var config | COMC3 TA0-T1 | **DEFER** | Low risk tonight since profile exists. |
| Score distribution collection | OpeC2 TA1-P3 | **DEFER** | Valuable for boost factor tuning but not blocking tonight. |

## Improved Plan

### Phase 0: Baseline Corrected (Pre-Flight)

1. Acknowledge Recall@1 = 5/12 (42%), not 7/12 (58%).
2. Verify Codo patches py_compile clean.
3. Confirm CLI flags exist.

### Phase 1: Observability Upgrades

**Change 1 -- Full Hermes log dump** (loop_orchestrator.py): Replace 240-char truncation with full run_dir/phase_ts.log, cap 500KB truncate-middle. Header: phase, timeout_sec, exit_code, timestamp.

**Change 2 -- Hermes crash detection** (loop_orchestrator.py): If proc.returncode != 0 and both buffers empty, raise RuntimeError("hermes_crash"). Log as distinct failure mode.

**Change 3 -- Hermes external wrapper** (BR audit dir): Wrap clm_qnight_runner.py with full capture. Max 2 retries on crash.

### Phase 2: Ranking Fix -- Exact-ID Boost

**Change 4 -- Client-side boost proof** (benchmark): Compute boosted_exact_rank if expected_id in hybrid_top_ids. Verify 5/12 -> >= 9/12.

**Change 5 -- Server-side exact-id boost** (/query handler): Apply 2.0x score multiplier when source_ids overlap with expected_ids. Regression check on all 12 cases.

### Phase 3: Metric Infrastructure

**Change 6 -- Benchmark metric additions** (benchmark script): Add latency, Recall@1, keyword-exact gap, Precision@5, rank histogram, QSleep loop count, fail reason.

**Change 7 -- Post-processing enrichment** (BR audit dir): Extract phase timing, backlog drain rate, fail breakdown to enriched_report.md.

### Phase 4: Config Tuning

**Change 8 -- Set defaults**: --qsleep-max-audit-fails=5, --qsleep-hermes-timeout-sec=120, add --qsleep-max-versions=10.

### Phase 5: Acceptance Gate and Overnight Run

1. Run small benchmark on all 12 cases.
2. Verify all acceptance criteria pass.
3. If all pass -> launch clm_qnight_runner.py with new defaults.
4. If any fail -> log reason to audit ledger, do not launch.

## Implementation Batches

| Batch | Changes | Files | Dependency |
|---|---|---|---|
| B1 | Hermes log dump + crash detection | loop_orchestrator.py | None |
| B2 | External wrapper | BR audit dir | None |
| B3 | Client-side boost proof | benchmark script | None |
| B4 | Server-side boost | /query handler (TBD) | B3 verified |
| B5 | Benchmark metrics + post-processing | benchmark + BR script | None |
| B6 | Config tuning | clm_qnight_runner.py | None |
| B7 | Acceptance gate + overnight launch | Manual | B1-B6 pass |

## Verification Plan

| Step | What | How |
|---|---|---|
| V1 | All Python compile | python -m py_compile on each changed file |
| V2 | CLI flags work | --help on runner + benchmark |
| V3 | No benchmark regression | Run 12-case benchmark pre/post; compare exact_rank |
| V4 | Recall@1 improvement | 5/12 baseline -> >= 9/12 post-boost |
| V5 | Crash detection fires | Inject dummy non-zero exit with empty buffers |
| V6 | Hermes log dump non-empty | Verify run_dir has phase_ts.log > 240 chars |
| V7 | All 7 metrics present | Enriched report has non-null metrics |

## Acceptance Criteria

### Hard Gates (ALL must pass before overnight run)

1. **Recall@5 = 12/12** -- no regression from baseline.
2. **Recall@1 >= 9/12** -- up from 5/12 baseline.
3. **QSleep coverage >= 24 new clusters** -- double last night 12.
4. **QSleep fail rate <= 15%** -- errors / groups_tried.
5. **Zero artifacts deleted** -- all under _failed/.
6. **All changed files py_compile clean.**

### Soft Gates (should pass; log if not)

7. Full benchmark report includes latency, loop_count, recall@1, precision, rank histogram.
8. A3 exact rank <= 2 after boost.
9. Hermes crash events logged for any silent terminations.

### Abort Triggers

- Any py_compile failure -> abort.
- Any Recall@5 regression -> abort.
- Hermes crash during verification -> investigate, do not launch overnight.

## Self-Check

- [x] Baseline corrected: 5/12 (42%) not 7/12 (58%).
- [x] Peer scored: 6/10 with per-dimension breakdown.
- [x] Keep list: 5 items from COMC3 + 5 items from COMC1.
- [x] Reject/defer: 6 items with rationale.
- [x] Improved plan: 5 phases with concrete file paths and gates.
- [x] Implementation batches: 7 batches with clear dependencies.
- [x] Verification plan: 7-step with per-step testability.
- [x] Acceptance criteria: 6 hard gates + 3 soft gates + abort triggers.
- [x] Read-only: no source edits made; output written to output_path.

END_COMC1_ROUND2_ARTIFACT