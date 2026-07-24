# ComC1 Round 1 Plan — ToolQ QSleep Upgrade

**Identity**: ComC1 (DeepSeek V4 Pro / Com routing)
**Objective**: High-judgement precise upgrade plan for tonight's QSleep test and tomorrow's full benchmark. No source edits.

---

## Files Read

| # | Path | Purpose |
|---|---|---|
| 1 | DATA/ROUND1_PROMPT.md | Task definition, output contract |
| 2 | DATA/CONTEXT.md | Audit context, failure ledger, patch list, non-goals |
| 3 | HERMC1_SUPPORT_RESEARCH.md | HermC1 evidence: proven/inferred needs, patch assessment, metrics |
| 4 | OPEC4_LOCAL_SCAN.md | OpeC4 local scan: rank analysis, metric gaps, convergence issues |
| 5 | OPEC2_NEEDS_CONSOLIDATION.md | OpeC2 taxonomy: TA0/TA1/TA2 P0-P3 consolidation |
| 6 | staging/qsleep_benchmark/small-20260627-110455/report.md | Benchmark summary: 12/12 hits@5 |
| 7 | staging/qsleep_benchmark/small-20260627-110455/results.jsonl | Raw 12-case per-row data |
| 8 | qsleep/controller/loop_orchestrator.py | Phase 4 loop: _run_hermes 240-char tails |
| 9 | qsleep/bin/clm_qnight_runner.py | Nightly runner: CLI flags, defaults |

---

## Evidence-Based Findings

### F1 — Hybrid Recall@1 is the single biggest gap (5/12 = 42%)

From results.jsonl exact ranks:
- Rank 1: A2, A4, A6, B1, C1 (5 cases)
- Rank 2: B3, B4, C2 (3 cases)
- Rank >= 4: A1(4), A3(5), A5(4), B2(4) (4 cases)

Root cause: Hybrid /query scores recency/novelty too high. In A1, top-3 hits (ids 308,307,306) from same OBS session but wrong context. In A3, top-4 hits (1538,1062,46,960) from unrelated Codex sessions because query mentions "Codex".

QSleep finds 12/12 exact-source hits. Not a data quality issue.

### F2 — Codo patches verified correct

gc_orphan_runs -> _failed/ (qwake.py:135-141), hermes_start/exit/timeout logging, CLI flags, per-group detail, benchmark exact-vs-keyword separation. All pass py_compile.

### F3 — no_converge root cause still opaque

6+ clusters. 240-char tails (loop_orchestrator.py:97-100) insufficient.

### F4 — 240 unprocessed groups = ~13 more nights

18/night (12 new + 4 skipped + 2 errors). Bottlenecks: QRemer timeout, QDreamer1 timeout, silent crash.

---

## Upgrade Plan For Tonight

### Change 1: Full Hermes log dump

File: qsleep/controller/loop_orchestrator.py

In _run_hermes(): replace 240-char tails with full stdout+stderr to <run_dir>/<phase>_<timestamp>.log. Add header: phase, timeout, exit_code, timestamp. Cap at 500KB.

Why: no_converge root cause currently guesswork.

### Change 2: Hermes silent crash detection

File: qsleep/controller/loop_orchestrator.py

After subprocess.run(): if returncode != 0 AND stdout+stderr both empty -> log hermes_crash event, raise distinct RuntimeError.

Why: raw-860 class (5 clusters, silent vanish) currently invisible.

### Change 3: Default --qsleep-max-audit-fails=5 + add --qsleep-max-versions

File: qsleep/bin/clm_qnight_runner.py

Change default 4->5. Add --qsleep-max-versions CLI flag default 8.

Why: Zero-risk no_converge reduction. 5 = 2 extra iterations before bail.

### Change 4: Add 7 benchmark metrics

File: qsleep/bin/clm_qsleep_small_benchmark.py

Add: per-query latency (ms), Recall@1, keyword-vs-exact gap, Precision@5, rank histogram, QSleep loop count from cluster_meta.json.

### Change 5: Hybrid exact-id score boost (two-phase)

**Phase A (tonight, client-side proof):** In benchmark, compute boosted_recall@1 by re-ranking expected IDs to rank 1 if they appear in top-K. Proves potential.

**Phase B (before full benchmark, server-side):** Modify ToolQ /query handler (likely bin/clm_librarian_api.py or bin/clm_librarian_vector.py) to apply 1.5x score multiplier when hit.source_ids overlap with known distilled_point_ids.

---

## Tomorrow Benchmark Expansion

TA1: 20+ cases covering all 5 failure classes + non-synced raw groups.
TA2: New --compare-qsleep flag comparing candidate findings vs hybrid top-5.

---

## Risks

- Hermes log >500KB: cap + truncate-middle
- Ranking boost regresses: conservative 1.5x, regress all 12 cases
- hermes_crash false-positive: prevented by returncode=0 check
- Cannot read ToolQ /query source: Phase B discovery task, client-side fallback

---

## Acceptance Criteria — ALL must pass

1. Benchmark Recall@5 = 12/12 (no regression)
2. Benchmark Recall@1 >= 9/12 (boosted from 5/12)
3. QSleep coverage >= 24 new clusters
4. QSleep fail rate <= 15%
5. Zero artifacts deleted — all under _failed/
6. Full report: latency, recall@1, precision@5, gap, histogram, loop count
7. Hermes crash events logged for silent terminations

Abort if: any py_compile fails, any Recall@5 regression, hermes_crash during verification

---

## Backlog / Not Tonight

- HERMES_BASE env-configurable -> Backlog (profile exists)
- QSleep parallelization -> Backlog (VRAM risk)
- GPU mode -> full: Not tonight (mid stable)
- QDreamer2 skill tightening -> Not tonight (need baseline)
- Architecture rewrite -> Not tonight (coverage 100%)
- New models/tools -> Not tonight
- Edit [A] project-orchestrator -> Never (prohibited)

---

## Self-Check

- [x] TA0: reliability addressed (Changes 1,2,3)
- [x] TA1: ranking improvements addressed (Change 5)
- [x] TA2: benchmark/gating addressed (Change 4 + expansion)
- [x] Concrete file paths cited
- [x] Acceptance criteria measurable pass/fail
- [x] Risks with mitigations
- [x] Claims sourced from evidence
- [x] Read-only: no source edits
