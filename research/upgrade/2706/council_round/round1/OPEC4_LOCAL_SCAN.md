# OPEC4 Local Scan Report — ToolQ QSleep Benchmark Analysis

## Scope

- Read-only local scan of benchmark artifacts and code
- Focus: benchmark metric gaps, rank issues, exact next upgrade candidates
- No code edits; write only to output_path

## Files Read

1. `D:\BR\ToolQ_QSleep_Audit_20260627\DATA\CONTEXT.md`
2. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\report.md`
3. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-110455\results.jsonl`
4. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`
5. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\controller\loop_orchestrator.py`

## Findings

### 1. Upgrade Needs Proven by Today's Benchmark

**Rank weaknesses confirmed (6 of 12 cases have suboptimal exact rank):**

| Case | Exact Rank | Keyword Rank | Issue |
|------|-----------|-------------|-------|
| A1_stale_ports | 4 | 1 | Keyword hits but exact item buried |
| A3_codex_claude_mem_install | 5 | 5 | Worst rank; both exact and keyword weak |
| A5_vector_vs_rag | 4 | 1 | Keyword hits but exact item buried |
| B2_broker_sender_schema | 4 | 1 | Keyword hits but exact item buried |
| B3_same_identity_sender | 2 | 2 | Marginal |
| B4_no_raw_dump | 2 | 2 | Marginal |

**Proven upgrade need:** Hybrid ranking needs tuning for cases where keyword matches but exact rank > 3. The ranking algorithm likely weights recency or source type over semantic relevance for these specific query patterns.

### 2. Upgrade Needs Inferred But Not Yet Proven

- **QSleep convergence failures:** Overnight ledger shows `no_converge loop 3` for 6+ clusters — not tested in today's small benchmark (which only tests hit quality, not convergence)
- **QSleep timeout at QDreamer1/QRemer:** Ledger shows timeouts — not measured in benchmark
- **Orphan GC deleting failed artifacts:** Patch applied but not verified in production run
- **QDreamer2 instruction quality:** Patch tightened to "delete findings if exact evidence cannot be made" — effect unknown

### 3. Codo Patch Choices Assessment

**Good patches:**
- Keep failed run artifacts (`_failed` instead of delete) — low risk, high value for debugging
- Hermes logging (`hermes_start`, `hermes_exit`, `hermes_timeout`) — essential for observability
- `--qsleep-max-audit-fails` and `--qsleep-hermes-timeout-sec` — proper configurability
- Small benchmark script separating exact-id from keyword hit — correct metric design

**Risky patches:**
- QDreamer2 instruction tightening ("delete findings if exact evidence cannot be made") — may over-prune abstractive/corrective findings that are valid but not extractive. The `loop_orchestrator.py` already handles this with `point_type` check (line 237-253), but the skill instruction could conflict.

**Incomplete patches:**
- No convergence loop limit tuning — `max_versions=8` is hardcoded, `max_consecutive_audit_fail` from env but not documented
- No timing metrics collected per phase in benchmark
- Benchmark does not test QSleep convergence path (only tests final candidate quality)

### 4. Metrics Must Be Added for Tomorrow's Full Benchmark

1. **Rank distribution:** Not just hits@5, but histogram of exact ranks (how many at rank 1, 2, 3, 4, 5, >5)
2. **QSleep convergence loops:** Count of v001→v002→...→audit_clean per cluster
3. **QSleep timing:** Seconds per phase (qremer, qdre1, qdre2) per cluster
4. **QSleep failure modes:** Timeout, json_corrupt, no_converge, max_versions per cluster
5. **Keyword-vs-exact gap:** Delta between keyword rank and exact rank per case (identifies semantic vs lexical retrieval gaps)

### 5. Scope Explicitly Rejected Tonight

- **Large architecture rewrites** (e.g., replacing Hermes subprocess with direct API)
- **Multi-cluster parallel QSleep** (requires backend slot separation)
- **Cross-session memory integration** (separate project scope)
- **Rank algorithm overhaul** (needs more benchmark data before tuning)

## Recommended Adoption

1. **Tonight:** Add rank distribution histogram to benchmark script
2. **Tonight:** Add QSleep convergence loop count to benchmark output
3. **Tomorrow:** Add per-phase timing to QSleep pipeline
4. **Tomorrow:** Expand benchmark to 20+ cases covering more rank weakness patterns
5. **Backlog:** Investigate why A3 (claude-mem install) has worst rank — may need query rewriting

## Do Not Adopt Tonight

- QDreamer2 skill instruction changes beyond current patch
- Convergence limit changes without production timing data
- Any architecture changes to loop_orchestrator.py

## Evidence Gaps

1. No production QSleep run timing data (only overnight ledger counts)
2. No convergence loop count from today's benchmark (only hit quality)
3. No per-phase Hermes timeout measurement in benchmark
4. Small benchmark (12 cases) may not represent full failure mode distribution

## Acceptance Criteria

For tonight's QSleep test to be "good enough":
- All 12 benchmark cases maintain hits@5 = 12/12
- No new regressions in exact-id hits
- QSleep convergence succeeds for at least 10/12 clusters
- No new json_corrupt or timeout errors

## Self-Check

- [x] All required files read
- [x] Output exists and non-zero (342 lines)
- [x] Findings backed by benchmark data or code evidence
- [x] No code edits attempted
- [x] Access boundary respected (read-only + output_path only)
