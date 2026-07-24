# OPE-C4 LOCAL SCAN: ToolQ CA Query Pipeline

## Files Read

1. `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\LOCAL_SCAN_PROMPT.md`
2. `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\CONTEXT.md`
3. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\ROUND_INDEX.md`
4. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\runtime_logs\qnight_resident.log`
5. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat`
6. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResidentDaemon.bat`
7. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_resident.py`
8. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\bin\clm_librarian_api.py` (lines 1-120, 942-1518)
9. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py` (lines 1-100)
10. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\benchmark\small-20260627-115912\report.md`

## Pipeline Map

### Current `/query` Ranking Pipeline

**Entry**: `handle_query()` at `clm_librarian_api.py:1420`

```
User query
  ├─ query_is_latest_responses() → raw_latest_responses_query() [short-circuit]
  ├─ schema_hint_fast_path() → LIKE-based keyword match with schema hints
  ├─ fts_query() → BM25 full-text search → lexical_score() per hit
  ├─ vector_query() → cosine similarity with angry boost
  └─ merge_hits(schema, fts, vec, top_k)
       ├─ Dedup by id, keep highest score
       ├─ Sort by (score, priority) descending
       └─ Return top_k
           ├─ assist_score lookup from distilled_points
           └─ P3 rerank_cache blend: 0.6*base + 0.4*(1/rerank_rank)
```

**Gating**: `evaluate_hit_gate()` (threshold 0.35) + `negation_gate()`

### Key Weakness: No CA-Context Awareness

Current pipeline is **purely lexical/vector/signal-based**. It does NOT use:
- Session/task recency (which session is CA currently in?)
- Active project context (what project is CA working on?)
- Conversation continuity (what was last discussed?)
- Actor identity (who is asking: Clau? Codo? Ope?)
- State logs (what errors/tasks are in flight?)
- Exact ID signals (explicit references like task IDs, file paths)

This explains why Recall@5 is 12/12 but Recall@1 is only 5/12: the right data exists in top-5, but ranking cannot distinguish the *working context* from *historical context*.

## Resident Finding

### Bug: `QnightResident.bat` Path Failure

**Root Cause**: `QnightResident.bat` line 2 contains:

```bat
cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep.in"
```

The path `qsleep.in` is malformed — should be `qsleep\bin`. The backslash before `b` was interpreted as escape character by the `.bat` file, producing `\bin` → tab character → path becomes `qsleep<tab>in` which resolves to `qsleep.in` directory (nonexistent or wrong location).

**Consequence**: `cd` fails silently, `python clm_qnight_runner.py` runs from `C:\Windows\System32\` (default for Windows system services), producing:

```
can't open file 'C:\Windows\System32\clm_qnight_runner.py': [Errno 2] No such file or directory
```

**Evidence chain**:
- `qnight_resident.log:7` shows the exact error
- `QnightResident.bat:2` has the malformed path
- `QnightResidentDaemon.bat:2` calls `clm_qnight_resident.py` which uses absolute `RUNNER` path (correct)
- But `QnightResident.bat` is called by Task Scheduler or on-logon trigger

**Fix priority**: CRITICAL — this blocks ALL background QNight processing.

### Stale Lock

`qnight_resident.lock` contains PID `15620` but no process matches. The `clm_qnight_resident.py` singleton() handles stale locks on line 48-51 (unlink if process doesn't exist), so the next successful start will self-heal.

## Reranker Proposal

### Architecture: CA-Context Query Reranker

**Goal**: Promote the *working context* (what CA needs NOW) above *historical context* (what CA needed before).

```
Query → Classifier → Context Packet → Reranker → Ranked Results
```

#### 1. Query Classifier

```python
class QueryIntent(Enum):
    EXPLICIT_FACT = "explicit_fact"       # "port nào stale?" → specific answer
    AMBIGUOUS_CONTINUE = "continue"       # "tiếp", "sao rồi" → resume context
    STATUS_CHECK = "status"               # "qnight có chạy không" → current state
    ERROR_CHECK = "error"                 # "lỗi gì" → recent errors
    SHIP_CHECKPOINT = "ship"              # "ship chưa" → deployment state
    ACTOR_POLICY = "policy"               # "ai được ghi memory" → rules
    CURRENT_TASK = "task"                 # "đang làm gì" → active work
```

**Signals for classification**:
- Vietnamese continuation words: "tiếp", "sao rồi", "rồi sao", "thế nào"
- Status verbs: "có ... không", "đang", "chạy"
- Error keywords: "lỗi", "bug", "fail", "crash"
- Ship/deploy: "ship", "deploy", "push", "release"
- Policy: "ai", "được", "phải", "quy tắc"
- Task: "làm gì", "task", "đang"

#### 2. Context Packet / IR Schema

```json
{
  "intent": "continue",
  "session_id": "active_session_id",
  "project_path": "D:\\...\\project-orchestrator",
  "actor": "codo",
  "conversation_turn": 42,
  "last_error": null,
  "active_task_id": "ToolQ_Task3",
  "recency_window_hours": 24,
  "evidence_required": ["source_path", "session_id", "task_id"]
}
```

#### 3. Reranker Signals

```python
def ca_context_score(hit, context_packet):
    score = hit["base_score"]
    
    # Signal 1: Session recency (0.0 - 0.3)
    if hit["session_id"] == context_packet["session_id"]:
        score += 0.3
    
    # Signal 2: Project match (0.0 - 0.2)
    if hit["project"] == context_packet["project_path"]:
        score += 0.2
    
    # Signal 3: Actor match (0.0 - 0.1)
    if hit["writer"] == context_packet["actor"]:
        score += 0.1
    
    # Signal 4: Temporal recency (0.0 - 0.2)
    age_hours = (now - hit["timestamp"]).hours
    if age_hours < 1: score += 0.2
    elif age_hours < 6: score += 0.15
    elif age_hours < 24: score += 0.1
    
    # Signal 5: Error/task proximity (0.0 - 0.2)
    if context_packet["intent"] in ("error", "status"):
        if hit["has_error"] or hit["has_status"]:
            score += 0.2
    
    return min(score, 1.0)
```

#### 4. Evidence Refs

Every reranked hit MUST include:
- `source_path`: exact file location
- `session_id`: which session this came from
- `timestamp`: when it was generated
- `confidence`: reranker confidence (0-1)
- `missing_context`: what's NOT in this hit that the query might need

#### 5. Benchmark Gates

```python
# Gate 1: Working context Recall@1 must be >= 80% for continuation queries
# Gate 2: No false positive promotion of stale context
# Gate 3: Evidence refs must be present for all top-3 hits
# Gate 4: Latency increase must be < 50ms
```

## Benchmark Proposal

### Extend Beyond Exact-ID Cases

Current benchmark: 12 cases, all exact-ID lookup. This overfits.

**New case categories**:

1. **Ambiguous continuation** (5 cases):
   - "tiếp" → should return active task context
   - "sao rồi" → should return recent status
   - "đang làm gì" → should return current work

2. **Status check** (5 cases):
   - "qnight có chạy không" → should return runtime state
   - "port nào stale?" → should return recent port audit
   - "deploy chưa" → should return deployment state

3. **Error diagnosis** (5 cases):
   - "lỗi gì" → should return recent errors
   - "fail原因" → should return failure context

4. **Actor/policy** (5 cases):
   - "ai được ghi memory" → should return policy rules
   - "CodoC chạy parallel không?" → should return routing rules

**Metrics**:
- `working_context_recall@1`: Is the *active* context ranked #1?
- `stale_context_penalty`: Penalize historical context promoted over active
- `evidence_coverage`: % of top-3 hits with valid evidence refs
- `latency_p95`: Must stay under 150ms

## Risks

### Critical Risks

1. **QNight resident completely broken** → No background processing → All QSleep enrichment stops
   - Impact: No new context is generated for reranker to use
   - Fix: Fix `QnightResident.bat` path before anything else

2. **Reranker without fresh data is useless** → Even perfect ranking cannot find what doesn't exist
   - Impact: Benchmark improvements are虚假 (illusory)
   - Fix: Fix launcher, run QNight, THEN benchmark

### Design Risks

3. **Natural-language-only context packets are verbose and drift-prone**
   - A 500-token context packet wastes tokens and may include irrelevant details
   - Fix: Use structured IR schema (binary/state-based) not prose

4. **Pure vector/BM25 search is not enough for `tiếp`/`sao rồi`**
   - "tiếp" has zero lexical overlap with any meaningful context
   - Vector search will return semantically similar but historically wrong context
   - Fix: Classifier must detect continuation intent and force recency weighting

5. **Exact-id benchmarks can overfit**
   - Current 12/12 Recall@5 looks good but says nothing about CA usefulness
   - Fix: Add ambiguous/continuation cases

6. **Recency-only ranking can retrieve the wrong current thread**
   - If CA has 3 active threads, recency alone picks the most recent, not the relevant one
   - Fix: Combine recency with session/project/actor signals

7. **Overly complex symbolic language can become unmaintainable**
   - Custom IR schema may drift from actual data model
   - Fix: Keep IR simple, map to existing SQLite columns

8. **Reranking without evidence refs can hallucinate continuity**
   - Reranker promotes a hit but doesn't prove it's the right context
   - Fix: Mandatory evidence refs in every promoted hit

### Failure Modes

- **Classifier misclassifies "tiếp" as EXPLICIT_FACT** → No recency boost → Wrong context
- **Session ID not tracked** → Recency signal is useless → Fallback to vector only
- **Actor identity not in raw_turns** → Actor match signal is 0 → Partial ranking only
- **Evidence refs point to deleted files** → CA follows phantom references → Drift

## Recommended Next Fixes

### Priority 1: Fix QNight Resident (BLOCKS EVERYTHING)

1. Fix `QnightResident.bat` line 2: escape backslash properly
   - Change: `cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep.in"`
   - To: `cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin"`
   - Or better: use absolute path `cd /d` with proper escaping

2. Clear stale lock: delete `qnight_resident.lock`

3. Verify: run `clm_qnight_resident.py --once` and check log

### Priority 2: Add Session/Project Metadata to raw_turns

Current `raw_turns` table likely lacks:
- `session_id` column (or it's not used in ranking)
- `project` column (exists but not used in reranker)
- `actor`/`writer` column (exists but not weighted)

Action: audit schema, add missing columns if needed, populate from existing data.

### Priority 3: Build Query Classifier (Minimal Viable)

Start with regex-based classifier for Vietnamese continuation words:
- "tiếp" → AMBIGUOUS_CONTINUE
- "sao rồi" → AMBIGUOUS_CONTINUE
- "lỗi gì" → ERROR_CHECK
- "có ... không" → STATUS_CHECK

### Priority 4: Implement Reranker Signal Blending

Add to `handle_query()` after `merge_hits()`:
- Look up session_id/project/actor from `raw_turns` for each hit
- Apply context packet scoring
- Re-sort by blended score

### Priority 5: Expand Benchmark

Add 20 new cases across 4 categories. Measure `working_context_recall@1`.

## Fallback Used

No fallback needed. All required files were readable.

---
*Scan completed by OPE-C4, read-only. No source edits.*
