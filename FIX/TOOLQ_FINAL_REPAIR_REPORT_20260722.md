# ToolQ Repair Loop Final Report — 2026-07-22

## Scope
Audit → fix → verify → adversarial audit across Q, council, and [A]. Focus: correct zone/data distillation, stale Z2 cleanup, watcher lifecycle, QNight/QSleep backend separation, retrieval benchmark honesty.

## Round 1 — CodoC implementation
- Zone-aware QSleep scheduling and per-zone quotas.
- File-only rows accepted for distillation.
- Independent persisted QNight/QSleep backend/model configuration.
- QSleep API backend migrated to `laguna-s-2.1`.
- Exact-source watcher cleanup and bounded missing-source repair.
- Benchmark endpoint accepts base URL or full `/query` URL.
- Evidence: `FIX/CODOC_R1_TOOLQ_AUDIT.md`.

## Round 2 — adversarial audit
- Fixed apply-mode watcher bug where a 100-row display cap accidentally limited repair scope.
- Added 125-group regression test.
- Removed dead/unreachable scheduler paths and deprecated UTC calls.
- Rebuilt stale FTS from live RAG rows only.
- Evidence: `FIX/CODOC_R2_FINAL_AUDIT.md`.

## Data repair
- Removed 73 active raw rows tied to 33 missing `.zcode/skills` sources using exact `source_path + zone + source_type=file` lineage.
- Downstream live distilled/RAG/vector rows for those stale raws: zero.
- Current stale FTS rows: zero.

## Round 3 — watcher root cause and fix
Root cause of transient Z4=0 was a deterministic oscillation:
1. Scheduled watcher applied `auto_delete_after_hours=2` to 108 live Z4 file rows.
2. Files still existed, so the next watcher cycle restored the same rows.
3. Coverage therefore alternated between 108 and 0 depending on audit timing.

Fix:
- TTL now treats exact source-file presence as authoritative.
- A persistent source cannot be TTL-deleted.
- TTL only purges expired rows whose source is missing; normal removed-file cleanup remains immediate.
- Added regressions for both persistent and missing expired sources.

Live proof after fix:
- watcher inserted=0
- watcher deleted=0
- watcher ttl_purged=0
- errors=[]
- Z4 active=108

## Retrieval and benchmark audit
Confirmed the previous `recall@5=0.40` was a mixed signal, not a clean measure of Q quality:
- old benchmark mixed batches;
- fill_blank templates invented actor/time/count/outcome fields not present in the source;
- related expected IDs were chosen only by broad subject;
- source candidates did not require live point + live RAG;
- Vietnamese framing words consumed the 12-term lexical budget;
- duplicate/noisy chunks still reduce top-k diversity.

Fixes applied:
- Vietnamese natural-language framing terms no longer consume subject-term budget.
- benchmark build clears mixed batches;
- source points must be semantic_verified, live, and have live RAG;
- fill_blank prompts now ask only what the source can answer;
- related expected points must come from the same raw turn and have live RAG.

Important limitation:
- A newly generated random benchmark still scores recall@5=0.20 overall, fill_blank=0.60.
- This confirms the generator remains unsuitable as a release gate for paraphrase/ambiguous queries.
- The result is reported honestly; production retrieval semantic quality is not certified by this benchmark.

## Final verification evidence
- Focused suite: 77 passed, 7 subtests passed.
- Python compile: all touched modules pass.
- SQLite integrity_check: ok.
- Foreign-key violations: 0.
- FTS rows: 16879.
- Live RAG rows: 16879.
- Stale FTS rows: 0.
- Active zones:
  - Z1 raw 3424 / distilled 3062
  - Z2 raw 9176 / distilled 8225
  - Z4 raw 108 / distilled 0
- Q `/health`: healthy; source/runtime API hash match.
- [A] `/health`: healthy; generation `a6afc4416c8b`; auto token injection active.

## Status by subsystem
- [A] transport/orchestration: PASS for this repair workflow.
- Council implementation/audit loop: PASS; Round 1 and Round 2 evidence retained.
- Q DB integrity and FTS lineage: PASS.
- Watcher stale cleanup and Z4 oscillation: PASS after live scan.
- Zone-aware scheduler selection: PASS in regression and prior live evidence.
- Semantic retrieval release quality: NOT CERTIFIED; benchmark methodology and corpus duplicate/noise require a curated golden set and diversity/rerank gate.

## Remaining work before claiming full semantic production quality
1. Curate 20–30 human-validated queries with answer-bearing expected points.
2. Report candidate recall@20 separately from post-rank recall@5.
3. Dedupe/diversify top-k by raw_turn/source fingerprint.

## Post-restart scheduler proof
- Eligible raw without live distill: 1421 total.
- Z1: 362; Z2: 951; Z4: 108.
- Six-group preview selected exactly two groups per zone.
- First Z4 groups: raw IDs 46750–46754 and 46755–46759.

## Round 4 — adversarial findings closed
Round 3 initially requested changes (72/100). All three HIGH blockers were then fixed:
- Partial/incomplete inventories now fail loud and skip all removal/TTL mutations; a regression injects an incomplete scan and proves existing rows survive.
- Ambiguous benchmark queries are now anchored to keywords from their expected point instead of generic ungrounded prompts.
- Benchmark runner selects and reports one exact latest `batch_id`; a regression proves an older batch is excluded.

Additional verification:
- Focused suite: 79 passed, 7 subtests passed.
- Two consecutive live watcher cycles: inserted=0, deleted=0, ttl_purged=0, errors=[] on all 3 watched folders.
- DB integrity remains ok; FK=0; FTS=live RAG=16879; stale FTS=0; Z4 active=108.
- Latest generated benchmark is single-batch and honest, but semantic release quality remains below target: recall@5=0.15, MRR@5=0.075. This is now a retrieval/corpus quality gate, not a watcher/data-integrity blocker.
