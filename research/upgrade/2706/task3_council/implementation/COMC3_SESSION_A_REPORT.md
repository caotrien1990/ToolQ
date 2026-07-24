# ComC3 Session A Implementation Report

## Identity
- **Agent**: ComC3
- **Task**: ToolQ Task 3 Session A (Phase 0 + Phase 1 + Phase 1.5)
- **Mode**: Council worker (broker one-shot)
- **Generated**: 2026-06-27T14:15:00Z

---

## Phase 0 — Preflight Schema Audit

### Schema Audit File
`schema_audit.json` written to task3_council directory.

### Key Findings

**raw_turns (1248 rows, 23 columns):**
- `session_id`: 0% NULL, 42 distinct values — fully populated, excellent session signal
- `writer`: 0% NULL — `claude` (631) + `codex` (617) — fully populated actor signal
- `project`: 0% NULL — fully populated despite nullable schema
- `assistant_timestamp`/`user_timestamp`: 0% NULL — full temporal recency signal
- `source_path`: 0% NULL — full evidence source refs
- `turn_index`: 0% NULL

**distilled_points (2013 rows, 22 columns):**
- No direct `writer`/`project` column — linked through `raw_turn_id`
- Has `assist_score`, `session_ids` (JSON array), `last_seen`, `tags`, `mood`, `priority`
- Good enrichment candidate for reranker scoring

**rag_chunks (2013 rows, 18 columns):**
- Has `writer`, `session_id`, `project`, `source_path` — all needed signal fields
- Good for evidence ref building

**rerank_cache (191 rows, 4 columns):**
- TABLE EXISTS with: `query_sha256`, `chunk_id`, `rank`, `created_at`
- P3 rerank_cache blend already wired in `handle_query()` ~L1438-1452
- Session B can hook CA-context reranker here after `merge_hits()`

### /query Wire Format
- **Handler**: `handle_query()` in `clm_librarian_api.py` ~line 1420
- **Merge point**: `merge_hits(schema_hits, fts_hits, vec_hits, top_k=top_k)` ~L1428
- **Reranker hook**: AFTER merge_hits(), BEFORE top-K return — P3 rerank_cache already active
- **Current response**: `{ok, result, query, memory_ids, hits[], hit_gate, negation_gate, hints[], elapsed_ms}`
- **Latency**: ~104ms average (from benchmark)

### Signal Coverage Assessment
| Signal | Status | Usable |
|--------|--------|--------|
| session_id | 0% NULL in raw_turns, rag_chunks | YES |
| writer | 0% NULL | YES |
| project | 0% NULL | YES |
| timestamp | 0% NULL, ISO format | YES |
| source_path | 0% NULL | YES |
| intent_classification | Not implemented | NEEDED for Layer 1 |
| ca_context | Not passed by CA | NEEDED for Session B |
| score_normalization | Partial (base_score exists) | NEEDED for Layer 2 |

### Max Theoretical Recall Risk
- 42 sessions, 1248 turns = ~30:1 ambiguity without session_id
- Session signal is strong (0% null) — risk LOW with CA context, MODERATE with inference-only

---

## Phase 1 — Fix QNight Resident

### File Changed: QnightResident.bat

**Path**: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat`

**Bug**: Byte corruption — path segment `qsleep\bin` had a 0x08 (backspace) byte instead of the literal characters `\bin`. The hex showed:
- `...5c 71 73 6c 65 65 70 08 69 6e...`
- `...\ q s l e e p [BACKSPACE] i n...`
- Resulting path: `qsleep[BACKSPACE]in` instead of `qsleep\bin`

**Fix**: Replaced 0x08 byte with `\b` (two bytes: 0x5c 0x62), yielding correct `qsleep\bin`.

**Before**:
```bat
cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin"
```
(with 0x08 corruption making `\b` → backspace char)

**After**:
```bat
cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin"
```
(proper path — verified via hex dump: no 0x08 bytes remaining)

### File NOT Changed: QnightResidentDaemon.bat
Already correct — uses full absolute path to `clm_qnight_resident.py`.

### File NOT Changed: clm_qnight_resident.py
Singleton/lock self-heal already present (lines 48-51: stale PID detection + lock unlink). No edit needed.

### Stale Lock Cleared
- **File**: `qnight_resident.lock`
- **PID**: 15620
- **Status**: Process not running (confirmed via `tasklist`)
- **Action**: Deleted stale lock file

---

## Phase 1.5 — Verification

### resident --once Verification
- **Command**: `python clm_qnight_resident.py --once`
- **cwd**: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin`
- **Result**: SUCCESS — script detected work and started a QNight low pass from the correct directory
- **No System32 error**: The `C:\Windows\System32\clm_qnight_runner.py` error no longer appears
- **Ops mode**: `mode=low, llama_alive=true, job_running=false` (healthy)

### Controlled QNight mid — DEFERRED
- **Script**: `D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`
- **Default params**: `--gpu-mode mid`, timeout=480min
- **Reason for deferral**: 8-hour run exceeds Session A scope. QNight `--once` verified as working; full mid run belongs in Session B pre-phase.
- **Next command to run** (before Session B):
```powershell
D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1 -GpuMode low -QSleepMax 12 -TimeoutMinutes 120
```
Conservative bounds: gpu-mode `low` instead of `mid`, 120min timeout instead of 480min.

---

## Files Changed
1. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat` — fixed path corruption (0x08 byte replaced)

## Outputs Written
1. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\task3_council\schema_audit.json`
2. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\task3_council\implementation\COMC3_SESSION_A_REPORT.md`

## Next Required Session
Session B — Phase 2 (Minimal CA-Context Reranker):
1. Run controlled QNight mid (conservative bounds) to refresh data
2. Build `clm_ca_reranker.py` (3 layers: intent classifier + context scorer + evidence refs)
3. Hook into `handle_query()` after `merge_hits()`
4. Add `ca_context` response block + `?ca_context=0` kill switch
5. Smoke test with known queries
