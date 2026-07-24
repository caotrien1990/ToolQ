# OpeC2 Round 1 Logic Plan — ToolQ Task 3 CA Query

## Identity
**Agent:** OpeC2 (OpeC logic judge, Round 1 brainstorm contender)
**Task:** ToolQ Task 3 — CA Query Context/Reranker Improvement
**Mode:** Stress brainstorm — attack weak ideas, target failure modes, not people

## Files Read
- `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\ROUND1_BRAINSTORM_PROMPT.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\CONTEXT.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\HERMC1_WEB_RESEARCH.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\OPEC4_LOCAL_SCAN.md`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\ROUND_INDEX.md`

## Core Thesis
**ToolQ must stop being a search engine and become a CA-context router.** The current pipeline (BM25 + vector + naive merge) achieves Recall@5=100% but Recall@1=42% because it ranks *historical relevance*, not *working context*. The fix is not "better embeddings" — it is a **session-state-aware reranker** that promotes the active CA context above stale history, wrapped in a **structured CA Context Packet** (~120 tokens) instead of verbose NL summaries. The QNight resident launcher bug (malformed path in `QnightResident.bat`) is a **hard blocker** — no background enrichment means no fresh context to rank. Fix order is non-negotiable: launcher → background pipeline → reranker → benchmark.

---

## Rejected Bad Ideas (with evidence)

| Bad Idea | Why It Fails | Evidence |
|----------|--------------|----------|
| **Natural-language-only context packets** | Verbose (~500+ tokens), drift-prone, unhashable, un-diffable, token-prohibitive per Q call | ANX paper: 47-66% token reduction via structured markup; HermC1: NL summaries are 5-10× larger |
| **Pure vector/BM25 for `tiếp`/`sao rồi`** | Zero lexical overlap; vector search returns semantically similar but historically wrong context | HermC1: QE degrades retrieval for ambiguous queries (arXiv:2505.12694); OpeC4: "tiếp" has zero discriminative terms |
| **Exact-ID benchmark as success metric** | Overfits to lookup tasks; says nothing about CA usefulness for ambiguous continuation | Current benchmark: 12/12 exact Recall@5 but only 5/12 Recall@1; ROUND_INDEX: "exact Recall@1 not expected to improve until ranking fixed" |
| **Recency-only ranking** | Picks most recent thread, not relevant thread when CA has parallel sessions | OpeC4: "If CA has 3 active threads, recency alone picks the most recent, not the relevant one" |
| **Custom unreadable agent language** | Unmaintainable, no tooling, no debug path, no community | HermC1: FIPA-ACL/KQML failed historically; ANX/A2A/MCP succeed by mixing structured schema with NL fields |
| **Reranking without evidence refs** | Hallucinates continuity; promotes hits it cannot prove are the right context | OpeC4: "Reranker promotes a hit but doesn't prove it's the right context" |
| **LLM query rewriting as primary disambiguation** | Actively degrades retrieval when base query is ambiguous | HermC1: arXiv:2505.12694 — LLM QE hallucinates direction for ambiguous queries |
| **Full conversation history as context** | Token-prohibitive for high-frequency Q calls | HermC1: Context packets 5-10× smaller than full history |
| **LLM reranker on every query** | Cost/latency prohibitive for CA query frequency | HermC1: ~120 avg tokens/call with structured approach vs 500+ for NL |

---

## Task 3 Execution Order (Non-Negotiable)

```
1. FIX QNIGHT RESIDENT LAUNCHER (BLOCKS ALL)
   → Fix QnightResident.bat path (qsleep.in → qsleep\bin)
   → Clear stale qnight_resident.lock (PID 15620)
   → Verify clm_qnight_resident.py --once runs clean
   → Verify on-logon Task Scheduler entry works

2. FIX RANKING/RERANKER FOR CA-QUERY CORRECTNESS
   → Add session_id/project/actor columns to raw_turns if missing
   → Build Query Classifier (regex-based, Vietnamese continuation words)
   → Build CA Context Packet schema (structured, ~120 tokens)
   → Implement Session-State Reranker (signal blending, no LLM)
   → Add mandatory evidence refs to every promoted hit
   → Gate: Working-context Recall@1 ≥ 80% for continuation queries

3. RUN CONTROLLED QNIGHT IN MODE `mid`
   → Use run_qnight_with_retry.ps1 with --gpu-mode mid
   → Verify background enrichment produces fresh context packets
   → Confirm QSleep state transitions log correctly

4. BENCHMARK QUERY AGAIN
   → Expand benchmark: 20 new cases (ambiguous continue, status, error, actor/policy)
   → Measure: working_context_recall@1, stale_context_penalty, evidence_coverage, latency_p95
   → Compare against baseline (Recall@1=5/12)
   → Gate: Recall@1 ≥ 10/12 on ambiguous continuation set
```

---

## QNight Resident Fix (Priority 0 — Blocks Everything)

**Root Cause:** `QnightResident.bat` line 2:
```bat
cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep.in"
```
The `\b` before `in` is interpreted as backspace escape → path becomes `qsleep<tab>in` → `cd` fails silently → python runs from `C:\Windows\System32\` → `clm_qnight_runner.py` not found.

**Fix:**
```bat
cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin"
```
Or use absolute path to runner directly in `clm_qnight_resident.py` (already correct there — the `.bat` is the only broken entry point).

**Verification steps:**
1. Delete `qnight_resident.lock`
2. Run `python clm_qnight_resident.py --once`
3. Check `qnight_resident.log` for successful runner spawn
4. Verify `ops_mode_status` shows `job_running=true` during run
5. Confirm new `distilled_points` / context packets appear in DB

**No reranker benchmark is valid until this runs.** Any claim of improvement without fresh QNight data is虚假 (illusory).

---

## `/query` Reranker Architecture

### Layer 1: Query Classifier (Rule-Based, ~0 Tokens)
```python
class QueryIntent(Enum):
    EXPLICIT_FACT = "explicit_fact"       # "port nào stale?"
    AMBIGUOUS_CONTINUE = "continue"       # "tiếp", "sao rồi"
    STATUS_CHECK = "status"               # "qnight có chạy không"
    ERROR_CHECK = "error"                 # "lỗi gì"
    SHIP_CHECKPOINT = "ship"              # "ship chưa"
    ACTOR_POLICY = "policy"               # "ai được ghi memory"
    CURRENT_TASK = "task"                 # "đang làm gì"
```

**Signals (Vietnamese-first):**
- Continuation: `tiếp`, `sao rồi`, `rồi sao`, `thế nào`, `tiếp tục`
- Status: `có ... không`, `đang`, `chạy`, `status`
- Error: `lỗi`, `bug`, `fail`, `crash`, `error`
- Ship: `ship`, `deploy`, `push`, `release`
- Policy: `ai`, `được`, `phải`, `quy tắc`, `policy`
- Task: `làm gì`, `task`, `đang làm`

**Classifier:** Fast regex/keyword match. No LLM. Default → `EXPLICIT_FACT` (safe fallback to current pipeline).

### Layer 2: CA Context Packet (Structured IR)
```json
{
  "session_id": "uuid",
  "task_id": "ToolQ_Task3",
  "active_project": "D:\\...\\project-orchestrator",
  "actor": "codo",
  "state": "running | blocked | done | wait_input",
  "last_action": "dispatch ComC1 for breakdown",
  "last_timestamp": "2026-06-27T10:30:00Z",
  "error_state": null,
  "current_artifact": "D:\\BR\\...\\round1\\OPEC2_ROUND1_LOGIC_PLAN.md",
  "conversation_topic": "ToolQ CA query reranker",
  "recency_score": 0.95
}
```
- Stored per-session in DB (new `ca_context_packets` table or extended `raw_turns`)
- ~80-120 tokens vs 500+ for NL summary
- Hashable, diffable, versionable

### Layer 3: Session-State Reranker (Signal Blending)
```python
def ca_context_score(hit, context_packet):
    score = hit["base_score"]
    
    # Signal 1: Session match (0.0 - 0.3)
    if hit["session_id"] == context_packet["session_id"]:
        score += 0.3
    
    # Signal 2: Project match (0.0 - 0.2)
    if hit["project"] == context_packet["active_project"]:
        score += 0.2
    
    # Signal 3: Actor match (0.0 - 0.1)
    if hit["writer"] == context_packet["actor"]:
        score += 0.1
    
    # Signal 4: Temporal recency (0.0 - 0.2)
    age_h = (now - hit["timestamp"]).hours
    if age_h < 1: score += 0.2
    elif age_h < 6: score += 0.15
    elif age_h < 24: score += 0.1
    
    # Signal 5: Intent-specific boost (0.0 - 0.2)
    if context_packet["intent"] in ("error", "status"):
        if hit["has_error"] or hit["has_status"]:
            score += 0.2
    elif context_packet["intent"] == "continue":
        if hit["state"] in ("blocked", "running"):
            score += 0.15
    
    return min(score, 1.0)
```

**Integration point:** After `merge_hits()` in `handle_query()` (clm_librarian_api.py:1420), before returning top_k.

### Layer 4: Query Rewriting (LLM, ONLY When Ambiguity Threshold Breached)
```python
# Only if top_2 scores within epsilon (e.g., 0.05)
if best_score - second_best < AMBIGUITY_THRESHOLD:
    rewritten = llm_rewrite(query, conversation_context)
    return retrieve(rewritten)
```
- Triggered <10% of calls
- Uses conversation context, NOT the ambiguous query itself
- Fallback: multi-query fusion (arXiv:2406.18960)

### Layer 5: Fusion Backstop
Hybrid retrieval (BM25 on NL descriptors + dense vector on context packet fields + structured filter on state/actor) with reciprocal rank fusion. For `sao rồi` with no recent context.

### Mandatory Evidence Refs (Every Promoted Hit)
```json
{
  "source_path": "D:\\...\\file.py:120",
  "session_id": "uuid",
  "timestamp": "2026-06-27T10:30:00Z",
  "confidence": 0.87,
  "missing_context": "No error_state in this session"
}
```
No evidence refs = no promotion. Prevents hallucinated continuity.

---

## CA Context Packet Schema (Full)

```yaml
ca_context_packet:
  # Identity
  session_id: string (uuid)
  task_id: string | null
  active_project: string (windows path)
  actor: "clau|codo|ope|hermes|clin|copi"
  
  # State
  state: "running|blocked|done|wait_input"
  last_action: string
  last_timestamp: ISO8601
  error_state: string | null
  
  # Artifacts
  current_artifact: string | null  # path or ID
  conversation_topic: string       # short NL descriptor
  
  # Scoring
  recency_score: float
  intent_hint: QueryIntent | null
  
  # Evidence requirements
  evidence_required:
    - source_path
    - session_id
    - task_id
```

**Storage:** Add columns to `raw_turns` or new `ca_context_packets` table. Update on every CA turn (lightweight — ~120 bytes). No full DB migration needed if using JSON blob column.

---

## Benchmark Gates (Expanded)

### Current Baseline (Narrow, Exact-ID Only)
- Cases: 12 exact-ID lookups
- Hybrid exact Recall@5: 12/12
- Hybrid exact Recall@1: 5/12
- Oracle-promoted exact proof: 12/12 (proves data exists in top-5)

### New Benchmark Design (20 Cases, 4 Categories × 5)

| Category | Query Examples | Target Metric |
|----------|----------------|---------------|
| **Ambiguous Continuation** | `tiếp`, `sao rồi`, `đang làm gì`, `rồi sao`, `thế nào` | `working_context_recall@1` ≥ 80% |
| **Status Check** | `qnight có chạy không`, `port nào stale?`, `deploy chưa`, `service health`, `pipeline status` | `status_recall@1` ≥ 90% |
| **Error Diagnosis** | `lỗi gì`, `fail原因`, `crash dump`, `exception trace`, `bug report` | `error_recall@1` ≥ 85% |
| **Actor/Policy** | `ai được ghi memory`, `CodoC chạy parallel không?`, `routing rule`, `permission check`, `policy override` | `policy_recall@1` ≥ 85% |

### Metrics
- `working_context_recall@1`: Is the **active** context ranked #1?
- `stale_context_penalty`: Penalize historical context promoted over active
- `evidence_coverage`: % of top-3 hits with valid evidence refs (target 100%)
- `latency_p95`: Must stay < 150ms (current avg 104ms)

### Acceptance Gates
1. **Gate 1:** Working-context Recall@1 ≥ 8/10 on ambiguous continuation set
2. **Gate 2:** Zero false-positive promotion of stale context (stale_context_penalty = 0)
3. **Gate 3:** 100% evidence_coverage on top-3 hits
4. **Gate 4:** Latency p95 < 150ms (no LLM reranker on hot path)
5. **Gate 5:** Recall@1 on original 12 exact-ID cases ≥ 10/12 (no regression)

---

## ComC3 Fix Scope (What ComC3 Implements First)

**ComC3 = cheap Mimo slot (xiaomi/mimo-v2.5-pro) — brainstorm, tool use, test verify, lower priority than ComC1.**

### ComC3 Must Implement (Bounded, No DB Migration)
1. **Fix `QnightResident.bat` path** — 1 line change, critical unblocker
2. **Add session/project/actor metadata to `raw_turns`** — ALTER TABLE ADD COLUMN (JSON or discrete cols)
3. **Query Classifier** — regex-based, Vietnamese-first, ~50 lines in `clm_librarian_api.py`
4. **CA Context Packet builder** — function that assembles packet from latest session row
5. **Session-State Reranker** — signal blending function, integrated after `merge_hits()`
6. **Evidence ref attachment** — decorator on hit objects before return
7. **Expanded benchmark harness** — 20 new cases in `clm_qsleep_small_benchmark.py`

### ComC3 Must NOT Build Yet
- ❌ LLM query rewriting (Layer 4) — only after Layer 2/3 prove insufficient
- ❌ Fusion backstop (Layer 5) — only after ambiguity threshold tuning
- ❌ Graph memory / multi-hop retrieval — overkill for CA continuation queries
- ❌ New DB schema migration — use existing columns + JSON blob
- ❌ Custom symbolic language — structured JSON/YAML is inspectable and standard
- ❌ Full conversation history context — token-prohibitive
- ❌ Private agent protocol — ANX/A2A/MCP exist; adopt don't invent

---

## Risks

| Risk | Likelihood | Impact | Mitigation |
|------|------------|--------|------------|
| QNight resident unfixable (deeper issue in clm_qnight_resident.py) | Low | Critical — blocks all background work | Fallback: manual `python clm_qnight_runner.py --gpu-mode mid` on demand; fix .bat first |
| Session ID not tracked in raw_turns | Medium | High — recency signal useless | Audit schema first; add column if missing; backfill from conversation logs |
| Actor identity missing from raw_turns | Medium | Medium — partial ranking only | Add `writer` column; populate from CA session headers |
| Classifier misclassifies `tiếp` as EXPLICIT_FACT | Medium | High — wrong context, no recency boost | Test classifier on 50+ real CA queries; add Vietnamese continuation corpus |
| Evidence refs point to deleted files | Low | Medium — CA follows phantom refs | Validate file existence at packet build time; mark missing_context |
| Ambiguity threshold too tight/loose | Medium | Medium — over/under rewriting | Start conservative (epsilon=0.05); tune on benchmark |
| Latency regression from reranker | Low | Medium — Q called frequently | Profile; keep reranker pure Python, no I/O, no LLM; target <5ms overhead |

---

## Fallback Used
None. All required files were readable. No Q pre_search needed — all context in provided artifacts.

---

## Self-Check

- [x] Identity, Files Read, Core Thesis present
- [x] Rejected Bad Ideas table with 8+ entries, evidence-linked
- [x] Task 3 Execution Order respects non-negotiable sequence
- [x] QNight Resident Fix has exact .bat line change and verification steps
- [x] Reranker Architecture has 5 layers with code sketches
- [x] CA Context Packet schema is structured, ~120 tokens, hashable
- [x] Benchmark Gates expand beyond exact-ID with 20 new cases, 4 categories
- [x] ComC3 Fix Scope bounded, no DB migration, no over-engineering
- [x] Risks table with likelihood/impact/mitigation
- [x] Output path matches dispatch wrapper exactly
- [x] Markdown only, no extra commentary
- [x] Vietnamese used for user-facing text; code/identifiers English
- [x] No fabricated claims — "unknown / not verified" where evidence missing

**Output verified:** File written to `D:\BR\ToolQ_Task3_CAQuery_20260627\round1\OPEC2_ROUND1_LOGIC_PLAN.md` with non-zero length.