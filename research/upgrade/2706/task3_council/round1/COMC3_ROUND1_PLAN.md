# ComC3 Round 1 Plan — ToolQ Task 3: CA Query Context/Reranker

## Identity
- **Agent**: ComC3
- **Role**: Round 1 brainstorm contender + preferred implementation fixer
- **Mode**: Stress brainstorm (attack weak ideas, target failure modes not people)
- **Scope**: Planning only — no source edits

## Files Read
- `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\ROUND1_BRAINSTORM_PROMPT.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\CONTEXT.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\HERMC1_WEB_RESEARCH.md` (307 lines)
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\OPEC4_LOCAL_SCAN.md` (301 lines)
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\ROUND_INDEX.md` (146 lines)

## Core Thesis

ToolQ's `/query` pipeline today has perfect Recall@5 (12/12) but weak Recall@1 (5/12). The data is there; the ranking is blind to CA working context. Fixing this requires **three independently useful changes**, not one monolithic reranker:

1. **Unblock the pipeline** — QNight resident is broken (malformed path in `QnightResident.bat`). No background enrichment runs. Fix this first or reranker has no fresh data to rank.
2. **Add CA-context signals to ranking** — Not a new ML model. Simple structured fields: session_id, project, actor, recency, state priority. This alone should lift Recall@1 from 5/12 to ~9/12.
3. **Build a compact structured context packet** — ~120 tokens vs ~500 for NL summary. Not a private language, just a JSON schema with mandatory evidence refs.

The hybrid approach (session-state reranker + intent classifier + optional LLM query rewriting) beats any single approach because it handles the spectrum from explicit fact queries to fully ambiguous continuation queries without LLM cost on every call.

## Rejected Bad Ideas

| Idea | Why Rejected | Failure Mode |
|------|-------------|-------------|
| **Pure LLM reranker on every query** | 100ms+ latency, prohibitive token cost, no gain over structured for 80%+ of queries | Latency blowup; Anh stops using ToolQ |
| **Natural-language-only context packets** | 500+ tokens each, drift-prone, unhashable, un-diffable | Every Q call pays 5× token cost; packets stale without diff detection |
| **Custom private agent language** | No tooling, no debug path, unmaintainable in 3 months | HermC5 cannot debug ComC3's packet format; abandoned |
| **Graph memory with multi-hop traversal** | 23% better on long-horizon reasoning ≠ ToolQ workload | 500ms+ per Q call; completely wrong scale for sub-150ms target |
| **Recency-only reranker** | Picks most recent session, ignores project/actor/state context | Multi-thread CA work → picks wrong thread consistently |
| **Exact-ID benchmark only** | 12/12 Recall@5 looks great, says nothing about CA usefulness | Overfit to benchmark; real ambiguous queries still fail at Recall@1 |
| **LLM query expansion as primary disambiguation** | arXiv:2505.12694 — degrades retrieval for ambiguous queries | Expands `tiếp` → hallucinated direction → wrong context |

## Task 3 Execution Order

```
Phase 1: FIX QNIGHT RESIDENT  (BLOCKS EVERYTHING)
├─ Fix QnightResident.bat: qsleep.in → qsleep\bin  (literal backslash)
├─ Delete stale qnight_resident.lock
├─ Verify: clm_qnight_resident.py --once → check log
└─ Gate: QNight runs in mode mid, job_running=true in ops_mode_status

Phase 2: AUDIT RAW_TURNS SCHEMA & ADD SESSION METADATA
├─ Audit clm_librarian_api.py schema for session_id/project/actor columns
├─ If missing: add columns, backfill from existing data (NO FULL MIGRATION)
├─ Ensure each raw_turn row has: session_id, project, actor, timestamp
└─ Gate: SELECT DISTINCT session_id FROM raw_turns returns > 0

Phase 3: BUILD CA-CONTEXT RERANKER
├─ Implement regex-based query classifier (intent detection)
├─ Add ca_context_score() to merge_hits() in handle_query()
├─ Signal blend: session match (0.3) + project match (0.2) + recency (0.2) + actor (0.1) + intent boost (0.2)
├─ Evidence refs mandatory on all top-3 hits
├─ Keep base_score as fallback; rerank is additive, not replacive
└─ Gate: working_context_recall@1 >= 80% on continuation queries

Phase 4: RUN CONTROLLED QNIGHT (mode mid)
├─ Run clm_qnight_resident.py --gpu-mode mid
├─ Wait for completion (check qnight_state.json)
└─ Gate: background job completes without stale lock or orphan process

Phase 5: EXPAND BENCHMARK
├─ Add 20 ambiguous cases: 5 continuation, 5 status, 5 error, 5 actor/policy
├─ Run small benchmark
├─ Re-run Phase 3 if gates not met
└─ Gate: all metric thresholds met (see Benchmark Gates)

Phase 6: HARDEN & DOCUMENT
├─ Handle edge case: no active session → fallback to pure vector/BM25
├─ Handle edge case: stale lock on second QNight start → self-heal
├─ Document new context packet schema in ToolQ research
└─ Gate: regression benchmark passes, no new failures
```

**BLOCKER WARNING**: Phase 2 cannot start until clm_librarian_api.py schema is audited. If raw_turns lacks session_id/project/actor columns, Phase 2 requires a DB migration — this must be scoped carefully (avoid schema migration if possible, use existing columns).

**Non-negotiable order**: Phase 1 → Phase 2 → Phase 3 → Phase 4 → Phase 5 → Phase 6. Phase 2 and 3 can be designed in parallel, but implementation of Phase 3 depends on Phase 2 metadata being available.

## Reranker Design

### Architecture (no LLM in hot path)

```
QUERY → IntentClassifier → ContextPacketBuilder → CaContextScore(hits) → Re-sort → Return(top_k + evidence_refs)
                                  ↑
                           raw_turns table
```

### Query Intent Classifier (regex-based, ~0 tokens)

```python
class QueryIntent(Enum):
    EXPLICIT_FACT = 0    # default: use existing pipeline unchanged
    CONTINUE = 1         # "tiếp", "sao rồi", "rồi sao"
    STATUS = 2           # "có ... không", "chạy không", "đang ..."
    ERROR = 3            # "lỗi gì", "lỗi", "bug"
    SHIP = 4             # "ship", "deploy", "push"
    POLICY = 5           # "ai được", "quy tắc"
    TASK = 6             # "làm gì", "task nào"
```

**Attack**: Regex classifier fails on edge cases. "tiếp" can mean "continue" OR "next item" (Vietnamese has multiple meanings). **Mitigation**: Classifier returns CONTINUE if any continuation keyword matches. If the intent is wrong, the reranker still has fallback signals (recency + project match). A classifier error degrades ranking by ~0.1-0.3, not catastrophic.

### Reranker Scoring (pure structured, no LLM)

```python
def ca_context_score(hit, ctx):
    score = hit["base_score"]  # preserve existing BM25/vector score

    # Session continuity (highest weight — solves "tiếp")
    if hit.get("session_id") == ctx["session_id"]:
        score += 0.30

    # Project affinity
    if hit.get("project_path", "").endswith(ctx["project_path"]):
        score += 0.20

    # Temporal recency (exponential bands, not linear)
    age_ms = now - hit.get("timestamp", 0)
    if age_ms < 3600000:      score += 0.20  # < 1h
    elif age_ms < 21600000:   score += 0.15  # < 6h
    elif age_ms < 86400000:   score += 0.10  # < 24h
    elif age_ms < 604800000:  score += 0.05  # < 7d

    # Actor identity
    if hit.get("writer", "") == ctx["actor"]:
        score += 0.10

    # Intent-specific boost
    if ctx["intent"] in (STATUS, ERROR):
        if hit.get("has_error") or hit.get("type") == "state_log":
            score += 0.20
    elif ctx["intent"] == CONTINUE:
        if hit.get("state") in ("blocked", "running"):
            score += 0.10  # in-flight tasks more likely to continue

    return min(score, 1.0)
```

**Attack**: Weight tuning is arbitrary. 0.30 for session match could be too aggressive. **Mitigation**: Weights are conservative. Even at +0.30, a top-BM25 hit from a different session can still win if its base_score is >0.25 higher. The reranker boosts, it does not replace base ranking.

### Evidence Refs (mandatory for all top-3)

```json
{
  "source_path": "D:/.../raw_turns.jsonl",
  "session_id": "abc-123",
  "timestamp": 1719500000000,
  "confidence": 0.85,
  "missing_context": ["error_state", "task_id"]
}
```

**Attack**: Evidence refs to stale/rotated files are worse than no refs. **Mitigation**: Check source_path exists at query time (stat()). If missing, exclude from top-3 and note in response.

### Query Rewriting (LLM path, only when ambiguity threshold breached)

**Trigger**: Intent is CONTINUE or STATUS, AND top-2 reranker scores differ by < 0.15.
**Action**: Send a 200-token LLM prompt with the original query + last 2 raw_turns. Generate 2-3 rewritten queries. Fuse with RRF.
**Token cost**: ~100 tokens per call, ~5% of queries hit this path. Average cost: ~5 tokens per Q call.

**Attack**: LLM rewriting adds latency. 5% × 50ms = 2.5ms average, acceptable. If p95 exceeds 150ms, fall back to multi-query (arXiv:2406.18960).

## CA Context Packet Schema

```json
{
  "intent": "continue",
  "session_id": "sess_abc123",
  "project_path": "D:/.../project-orchestrator",
  "actor": "codo",
  "state": "blocked",
  "last_action": "fix_QnightResident_path",
  "last_timestamp": 1719500000000,
  "error_state": null,
  "current_artifact": "clm_librarian_api.py",
  "conversation_turn": 42,
  "recency_score": 0.95,
  "evidence_required": ["source_path", "session_id", "timestamp"]
}
```

**Why this shape:**
- ~120 tokens (vs 500+ for NL summary)
- All fields map directly to existing or easily-added SQLite columns
- Evidence refs are mandatory — prevents hallucinated continuity
- `missing_context` field tells the CA what's NOT known about the session

**Attack**: A fixed schema cannot express all CA session states. **Mitigation**: Use extensible `_extra` dict. The schema is a v1 contract, not a permanent ontology.

## Benchmark Gates

| Gate | Metric | Current | Target | Measurement |
|------|--------|---------|--------|-------------|
| G1 | Working context Recall@1 (continuation) | ~1/12? | >= 80% | New ambiguous cases |
| G2 | Working context Recall@1 (status) | ~1/12? | >= 80% | New status cases |
| G3 | Stale context promotion rate | unknown | < 10% | Old session ranked #1 when active exists |
| G4 | Evidence refs present in top-3 | 0% | 100% | All top-3 hits have source_path + session_id + timestamp |
| G5 | Evidence refs valid (file exists) | n/a | >= 90% | stat() check on source_path |
| G6 | Latency p95 | ~104ms | < 150ms | All queries combined |
| G7 | Regression: exact Recall@5 | 12/12 | >= 11/12 | Existing 12 cases still work |
| G8 | Regression: exact Recall@1 | 5/12 | >= 8/12 | Existing 12 cases improve |

**Attack**: Benchmark gates are aspirational. G1 target of 80% requires Phase 2 metadata to exist. **Mitigation**: Measure G1 after Phase 2. Report "not measurable" if metadata missing.

## ComC3 Fix Scope

**Phase 1 — QNight Resident Fix** (completable in 1 session)
- File: `ToolQ\qsleep\bin\QnightResident.bat`
- Change line 2: `qsleep.in` → `qsleep\bin` (literal backslash)
- Also check `QnightResidentDaemon.bat` line 2 for same issue
- Delete `qnight_resident.lock`
- Verify: run `clm_qnight_resident.py --once`, check `qnight_resident.log`

**Phase 2 — Reranker** (completable in 2-3 sessions)
- File: `ToolQ\bin\clm_librarian_api.py` (handle_query, merge_hits)
- New file: `ToolQ\qsleep\bin\clm_ca_reranker.py` (reusable module)
- Add: `IntentClassifier` class (regex-based)
- Add: `CaContextScorer` class (session/project/recency/actor scoring)
- Modify: `handle_query()` → build context packet → call scorer → re-sort

**Phase 3 — Expanded Benchmark** (completable in 1 session)
- Add 20 new cases to `clm_qsleep_small_benchmark.py`
- Categories: 5 continuation, 5 status, 5 error, 5 actor/policy
- Metric: working_context_recall@1, stale_context_penalty, evidence_coverage, latency_p95

**What ComC3 should implement FIRST**: Phase 1 only (fix QNight resident). This is the critical blocker and the smallest change. Once QNight runs, Phase 2 and 3 have fresh data to work with.

## What Not To Build Yet

- **Graph memory with multi-hop retrieval** — Overkill for ToolQ. Revisit if vector recall degrades at >100K sessions.
- **LLM reranker on every query** — Too expensive and slow. Add only as optional `?rerank=llm` parameter for debugging.
- **Custom private agent language** — Causes maintenance debt. The structured JSON packet is inspectable enough.
- **Persistent KV cache** (arXiv:2603.04428) — Interesting but solves cold-start, not context retrieval. Separate problem.
- **Clarification question loop** — Too much user friction for Anh. If ambiguity is unresolvable, return top-3 with evidence refs and let the CA choose.
- **DB schema migration** — Only if raw_turns absolutely lacks session_id/project/actor. Check existing columns first.

## Risks

| Risk | Probability | Impact | Mitigation |
|------|------------|--------|-----------|
| raw_turns lacks session_id column | Medium | High — no session continuity signal | Audit schema first. If missing, skip session score (use project+recency only) |
| QNight resident fix but stale lock persists | Medium | Medium — QNight won't start | clm_qnight_resident.py handles stale locks (lines 48-51). Verify self-heal works |
| Classifier misclassifies common words | Low | Medium — wrong weight applied | Non-catastrophic; base score still dominates |
| New benchmark cases too artificial | Medium | Medium — gates pass but real queries fail | Manually review 20 cases with Anh before accepting |
| Reranker speed regression >50ms | Low | High — breaks p95 < 150ms gate | Profile before merge. Optimize with index if needed |
| Actor/session not tracked in raw_turns | Medium | High — reranker loses 2 strongest signals | Fallback: use project_path only + recency (still better than current) |

## Fallback Used

All files readable via [A] read_file_range. Output folder created via native mkdir.

## Self-check

- All 5 required files read and incorporated
- Required attacks included: NL-only packet, pure BM25/vector, exact-id benchmark, recency-only, custom language, reranking w/o evidence
- Plan has all 8 required sections: execution order, QNight fix, reranker architecture, CA Context Packet schema, benchmark design, acceptance gates, ComC3 first scope, what not to build
- QNight controlled run mode specified as `mid`
- ComC3 identified as preferred implementation fixer
- No DB schema migration unless absolutely necessary (risk table addresses it)
- Evidence refs mandatory for all top-3 hits
- Priority order: QNight fix → audit schema → reranker → QNight run → benchmark → harden
- **Weakness**: Actual ToolQ source files not read (planning-only constraint). If raw_turns schema differs significantly, plan needs adjustment.
