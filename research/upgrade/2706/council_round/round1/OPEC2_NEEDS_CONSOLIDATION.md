# OpeC2 Needs Consolidation — ToolQ QSleep Upgrade Taxonomy

## Scope

Consolidate HermC1 and OpeC4 findings into P0/P1/P2 taxonomy across TA0 (pipeline reliability), TA1 (Hybrid ranking), TA2 (benchmark/gating). Read-only; no source edits.

## Sources

- `HERMC1_SUPPORT_RESEARCH.md` (153 lines)
- `OPEC4_LOCAL_SCAN.md` (107 lines)
- `small-20260627-110455/report.md` (28 lines)
- `small-20260627-110455/results.jsonl` (12 rows)
- `DATA/CONTEXT.md` (90 lines)

## Taxonomy

### TA0 — QSleep Pipeline Reliability

| ID | Severity | Need | Sources | Evidence |
|---|---|---|---|---|
| TA0-P1 | **P1** | `no_converge loop 3` root cause isolation: save full stdout/stderr per phase to `<run_dir>/<phase>_<ts>.log` (not 240-char tail) | HermC1 §I1, §3 (risky/incomplete); OpeC4 §2, §3 (incomplete) | raw-1-2-3-4-6, raw-30-31-32-33-34, raw-89-91-95-96-97 all hit loop-3. Cannot distinguish QDreamer2 over-generation vs Hermes crash vs timeout because only 240-char tails are saved. CONTEXT.md line 44-49 confirms 6+ clusters affected. |
| TA0-P1 | **P1** | Silent QRemer crash capture: wrap `_run_hermes` to detect non-zero exit with empty buffers as distinct `hermes_crash` event | HermC1 §I3, §3 (incomplete) | raw-860-861-862-863-864: no Hermes log, no error artifact, process vanished. Codo's orphan-GC move-to-`_failed` preserves the artifact but does not log the crash cause. |
| TA0-P1 | **P1** | Throughput: 240 unprocessed groups remain, only 18 processed (12 new + 4 skipped + 2 errors). Main bottlenecks: QRemer timeout/json_corrupt (raw-106-110), QDreamer1 timeout (raw-69-73) | HermC1 §I2; OpeC4 §2; CONTEXT.md line 36-41 | `new=12, errors=2, skipped=4, groups_tried=18, unprocessed=240`. At 18/run → ~13 night runs. |
| TA0-P2 | **P2** | Make `HERMES_BASE` profile configurable via env (`QSLEEP_HERMES_PROFILE`). Currently hardcoded `['hermes', 'chat', '-p', 'qsleep', '-Q', '-t', 'file']` at loop_orchestrator.py:20 | HermC1 §3 (risky) | If profile is renamed/moved, entire pipeline breaks. Low-risk tonight because profile exists. |
| TA0-P2 | **P2** | Tune `--qsleep-max-audit-fails` default from 4→5 to reduce edge-case no_converge. Add `--qsleep-max-versions` tunable (currently hardcoded 8) | HermC1 §Adopt 4; OpeC4 §3 (incomplete) | Codo added CLI flag for audit_fails but not for max_versions. HermC1 benchmark AC uses 9/12 recall@1 target. |

### TA1 — Hybrid Query Ranking

| ID | Severity | Need | Sources | Evidence |
|---|---|---|---|---|
| TA1-P1 | **P1** | Boost exact-id match scoring: when `query_hit.source_ids` overlap with known expected_ids from candidate cache, apply 2×–3× score multiplier | HermC1 §Adopt 1; OpeC4 §1; raw results.jsonl | 5/12 cases have exact rank ≥ 2 (A1 rank 4, A3 rank 5, A5 rank 4, B2 rank 4, B3 rank 2, B4 rank 2). Current hybrid Recall@5=12/12 but Recall@1=7/12 (58%). A3 case shows rank 5 for both exact and keyword — worst performer. Keyword rank < exact rank in A1, A5, B2, C2 — suggests non-semantic token overlap boosts keyword scores higher than exact semantic matches. |
| TA1-P2 | **P2** | Investigate A3 (claude-mem install) worst rank 5/5 — exact-id 47 and 48 buried under 3 high-score hits from unrelated Codex sessions (ids 1538, 1062, 46, 960, 48). Query "claude-mem đã install vào Codex chưa?" may need query rewriting or field-weighted search | HermC1 §1 (A3 row); OpeC4 §Adopt 5; results.jsonl row 3 | Root cause: top-4 are not expected ids. The exact hit 48 appears at rank 5 but the source is Codex session log, not distilled observation. May need to filter/source-weight by expected origin. |
| TA1-P3 | **P3** | Collect raw Hybrid `/query` score distribution per case (not just rank) to compute delta between rank-1 score and exact-id score. Required before tuning boost multiplier. | HermC1 §Evidence Gaps | Without score deltas, boost factor (2× vs 3×) is guesswork. |

### TA2 — Benchmark and Gating Infrastructure

| ID | Severity | Need | Sources | Evidence |
|---|---|---|---|---|
| TA2-P1 | **P1** | Add metrics to benchmark: per-query latency (ms), QSleep phase duration, loop count per cluster, fail reason breakdown, Recall@1, Hybrid top-5 precision, backlog drain rate | HermC1 §4 (7 metrics); OpeC4 §4 (5 metrics) | Both reports agree on overlapping metric set. Gap between them: HermC1 adds latency and precision; OpeC4 adds rank distribution histogram and keyword-vs-exact gap delta. |
| TA2-P2 | **P2** | Expand small benchmark from 12 to 20+ cases covering more rank weakness patterns and all 5 failure classes (no_converge, timeout, json_corrupt, max_versions, silent crash) | OpeC4 §Adopt 4 | Current 12 cases are synced QSleep clusters only. Does not test convergence path, silent crash, or non-synced raw groups. |
| TA2-P3 | **P3** | Add acceptance criteria gate to benchmark runner: abort full overnight run if any of: Recall@5 < 12/12, Recall@1 < 9/12, fail rate > 15%, zero artifacts in `_failed/` | HermC1 §Acceptance Criteria; OpeC4 §Acceptance Criteria | HermC1's 6-point AC list is more complete; OpeC4's 4-point AC omits artifact retention. Merge to HermC1's version. |

## Recommended Adoption (Prioritized by P0→P1→P2)

### TONIGHT — Implement before full benchmark

| Order | ID | Task | Why now |
|---|---|---|---|
| 1 | TA1-P1 | Add exact-id score boost (2×–3×) in Hybrid query scoring | Highest user-visible impact. Proven by 5/12 recall@1 gap. Quick win: scoring multiplier, no infra change. |
| 2 | TA2-P1 | Add 7 metrics to benchmark script | Without these metrics, full benchmark cannot gate tonight's run. Blocks AC verification. |
| 3 | TA0-P1 | Change `_run_hermes` 240-char tail to full `<phase>_<ts>.log` dump | Essential for no_converge root cause. Tonight's test will hit convergence cases. |
| 4 | TA0-P1 | Add `hermes_crash` event type for silent crash detection | Catches raw-860 class before tonight's run. Wrapper check: if returncode != 0 and stdout/stderr both empty → `hermes_crash`. |

### TONIGHT — High-value configuration only

| Order | ID | Task | Why now |
|---|---|---|---|
| 5 | TA0-P2 | Set `--qsleep-max-audit-fails=5` (default 4) | Zero risk, reduces no_converge edge cases. |
| 6 | TA0-P2 | Benchmark A3 with exact-id boost to verify rank moves from 5→1 | Before-and-after data point. |

### BACKLOG (within 2 days)

| ID | Task | Depends on |
|---|---|---|
| TA0-P2 | `HERMES_BASE` env-configurable profile | — |
| TA0-P2 | `--qsleep-max-versions` CLI flag | — |
| TA1-P2 | A3 query rewriting / field-weighted search investigation | TA1-P1 boost results |
| TA1-P3 | Score distribution collection in benchmark | TA2-P1 implementation |
| TA2-P2 | Expand benchmark to 20+ cases covering all failure classes | TA2-P1 merged |
| TA2-P3 | Acceptance criteria gate automation | TA2-P1 metrics |

## Do Not Adopt Tonight

| Scope | Reason |
|---|---|
| Full architecture rewrite | Non-goal per CONTEXT.md. QSleep coverage is 100%. |
| Hybrid query reindex/rebuild | Ranking issue is scoring, not data. Same data → same results. |
| New LLM models/tools | Bottleneck is scoring + timeout tuning, not model capability. |
| QSleep parallelization | VRAM contention risk. Serial throughput + reliability first. |
| GPU mode `mid`→`full` | CONTEXT.md warns VRAM wedge. `mid` is stable. |
| Full overnight run without metric gate | Must have TA2-P1 metrics first. |
| Edit [A] project-orchestrator | Explicitly prohibited. |
| QDreamer2 skill instruction further tightening | OpeC4 flagged over-pruning risk. Current patch needs baseline data first. |

## Evidence Gaps

1. No per-phase timing data — cannot pinpoint QRemer vs QDreamer1 vs QDreamer2 bottleneck.
2. No full stdout/stderr for silent crashes (raw-860 class) — `hermes_crash` is inferred, not proven.
3. No Hybrid `/query` score distribution — boost multiplier (2× vs 3×) is heuristic.
4. No convergence loop internal state — candidates may be improving but never reaching `audit_clean`, or degenerating.
5. 12-case benchmark does not test QSleep convergence path at all — only final candidate quality.

## Acceptance Criteria for Tonight

ALL must pass:
1. Benchmark Recall@5 = 12/12 (no regression).
2. Benchmark Recall@1 ≥ 9/12 (7/12 baseline + boost).
3. QSleep coverage ≥ 24 new clusters (double last 12).
4. QSleep fail rate ≤ 15%.
5. Zero artifacts deleted — all orphan/crash runs under `_failed/`.
6. Full benchmark report includes latency, loop count, recall@1, precision.
7. A3 exact rank ≤ 2 after boost.

## Self-Check

- [x] All 5 task questions answered with evidence from both HermC1 and OpeC4.
- [x] P0/P1/P2 taxonomy applied across TA0/TA1/TA2.
- [x] Every recommendation traceable to source evidence (HermC1 section, OpeC4 section, results.jsonl row, CONTEXT.md line).
- [x] No invented evidence; gaps honestly reported.
- [x] Adoption prioritized by impact + dependency order.
- [x] Do-not-adopt list explicitly framed against tonight's scope.
- [x] Acceptance criteria are testable pass/fail per metric.
- [x] Output written to `D:\BR\ToolQ_QSleep_Audit_20260627\round1\OPEC2_NEEDS_CONSOLIDATION.md`.
