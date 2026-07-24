# Winner Base Plan - ToolQ Task 3 CA Query

## Verdict

Winner base: **ComC3 + OpeC2 consensus**, patched by **ComC1 challenger constraints**.

Core decision:

ToolQ must become a **CA-context router**, not a plain search engine. The next fix must return a structured working-context packet for ambiguous CA prompts, not just better keyword hits.

## Research Answer

Structured/intermediate representations are better than pure natural language for CA-to-CA / agent-to-agent context handoff.

Adopt for ToolQ:

- Use an inspectable structured `CA Context Packet`.
- Keep short natural-language fields only where humans need to read them.
- Do not invent a private unreadable language.
- Do not LLM-rewrite every query. Use structured session-state reranking first.

Evidence artifacts:

- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\HERMC1_WEB_RESEARCH.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\OPEC4_LOCAL_SCAN.md`

## Required Order

Anh's constraint is preserved: **ranking/reranker must be fixed before final benchmark.**

Execution order:

1. Preflight schema/pipeline audit.
2. Fix QNight resident launcher and stale lock.
3. Run controlled QNight in mode `mid` only to refresh pipeline state and verify resident works.
4. Build minimal CA-context reranker.
5. Build/extend CA-query benchmark with concrete ambiguous queries.
6. Benchmark baseline-vs-reranker and measure improvement.
7. Iterate reranker if gates fail.

Clarification on QNight placement:

- QNight resident fix is required before everything because background pipeline is currently unreliable.
- A controlled QNight `mid` pass should run before final benchmark so query data is fresh.
- The actual **quality benchmark** must run after reranker is implemented.

## Phase 0 - Preflight Audit

Owner: ComC3.

Read-only first.

Tasks:

1. Inspect `raw_turns`, `distilled_points`, `rag_chunks`, `rerank_cache`, and any session/project/writer/timestamp fields.
2. Locate exact `/query` path in:
   `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\bin\clm_librarian_api.py`
3. Confirm hook point after `merge_hits()` and before top-K response.
4. Write:
   `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\task3_council\schema_audit.json`

Gate:

- Know exactly which signals exist.
- If `session_id` is absent, use fallback signals first: `project`, `writer`, timestamp/recency, source path, query_log/latest-state logs.
- Avoid DB migration unless there is no other viable route.

## Phase 1 - Fix QNight Resident

Owner: ComC3.

Files:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResidentDaemon.bat`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_resident.py`

Known bug:

`QnightResident.bat` has malformed `qsleep\bin` path, producing `C:\Windows\System32\clm_qnight_runner.py` failure.

Fix:

- Use a literal full `cd /d` path to `...\qsleep\bin`, or call the runner by full path.
- Clear stale `qnight_resident.lock` only after confirming referenced PID is absent.
- Verify `clm_qnight_resident.py --once`.

Gate:

- No `C:\Windows\System32\clm_qnight_runner.py` error.
- `ops_mode_status` can show `job_running=true` during a controlled pass.
- `qnight_state.json` transitions cleanly.

## Phase 2 - Minimal CA-Context Reranker

Owner: ComC3.

Do not build graph memory, LLM rerank-every-call, private language, or full schema migration in this phase.

New module candidate:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_ca_reranker.py`

Integration:

- Hook into `/query` after current Hybrid `merge_hits()`.
- Preserve current base ranking as fallback.
- Add `?ca_context=0` or env/config kill switch if easy.

Intent classifier:

- `continue`: `tiếp`, `sao rồi`, `rồi sao`, `thế nào`, `tiếp tục`
- `status`: `có ... không`, `đang`, `chạy`, `status`
- `error`: `lỗi`, `bug`, `fail`, `crash`, `error`
- `ship`: `ship`, `deploy`, `push`, `release`
- `policy`: `ai`, `được`, `phải`, `quy tắc`, `policy`
- `task`: `làm gì`, `task`, `đang làm`

Score design:

```text
norm_base = hit_base / max_base
boost = null-safe sum of available signals
final = 0.60 * norm_base + 0.40 * min(norm_base + boost, 1.0)
```

Signals:

- session match if available
- project match
- actor/writer match
- temporal recency
- intent-specific status/error/task markers
- exact evidence/source id where present

Critical constraints:

- Every signal must be NULL-safe.
- Do not `stat()` every source file at query time; validate evidence at packet/build time or attach best-effort refs.
- Reranker must not reduce exact Recall@5 below current baseline.

## CA Context Packet

Use structured IR, not natural-language-only summary.

Minimal v1:

```json
{
  "intent": "continue",
  "session_id": "unknown_or_id",
  "task_id": "ToolQ_Task3",
  "active_project": "D:\\...",
  "actor": "codo",
  "state": "running|blocked|done|wait_input|unknown",
  "last_action": "short human-readable action",
  "last_timestamp": "2026-06-27T...",
  "error_state": null,
  "current_artifact": "D:\\... or null",
  "conversation_topic": "ToolQ CA query reranker",
  "evidence_refs": [
    {
      "source_ref": "path/id",
      "timestamp": "2026-06-27T...",
      "confidence": 0.0
    }
  ],
  "missing_context": []
}
```

Return shape for CA should include:

- `answer_context`
- `context_packet`
- `evidence_ids` / `source_refs`
- `confidence`
- `missing_context`
- `suggested_next_action`

## Phase 3 - Controlled QNight Mid

Owner: ComC3 after resident fix.

Run mode:

`mid`

Use wrapper:

`D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`

Gate:

- Job starts from correct path.
- No stale lock.
- No orphan process.
- Logs are captured.
- Data timestamps advance or the system reports no work with proof.

## Phase 4 - Benchmark Design

Benchmark must measure CA usefulness, not only exact-id lookup.

Keep old 12 cases:

- exact Recall@1
- exact Recall@5
- latency

Add at least 20 concrete ambiguous CA queries:

Continuation:

1. `tiếp`
2. `sao rồi`
3. `thế nào`
4. `tiếp tục`
5. `rồi sao`

Status:

6. `qnight có chạy không`
7. `metadata sao rồi`
8. `mode hiện tại là gì`
9. `Q backend có sống không`
10. `đang làm gì`

Error:

11. `lỗi gì`
12. `fail ở đâu`
13. `crash không`
14. `vì sao không chạy`
15. `có blocker gì`

Ship/checkpoint/policy:

16. `ship chưa`
17. `Q:S xong chưa`
18. `ai được ghi memory`
19. `CA nào đang xử lý`
20. `round sau đọc ở đâu`

Each case needs expected target:

- expected session/task/artifact/state, not only expected memory id.
- acceptable evidence refs.
- stale-context negative examples when possible.

## Acceptance Gates

Primary:

- Working-context Recall@1 for ambiguous CA queries >= 70% first pass, target >= 80% after one reranker iteration.
- Existing exact Recall@5 stays >= 11/12, target 12/12.
- Existing exact Recall@1 improves from 5/12 to >= 8/12.

Quality:

- Top result includes context packet for ambiguous intents.
- Top-3 include evidence refs.
- Stale context promotion rate < 15% on labeled cases.

Latency:

- p95 query latency <= 1.5s hard ceiling.
- Target p95 <= 300ms if no LLM rewrite path is used.

## ComC3 Fix Scope

Session A:

1. Schema audit.
2. Resident launcher fix.
3. Clear stale lock safely.
4. Verify resident `--once`.
5. Controlled QNight `mid` proof.

Session B:

1. Implement `clm_ca_reranker.py`.
2. Hook into `/query`.
3. Add context packet response fields.
4. Keep kill switch.
5. Compile and smoke test.

Session C:

1. Extend benchmark.
2. Run baseline vs reranker.
3. Save reports under:
   `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\task3_council\benchmark`
4. Iterate weights once if gates fail.

## Do Not Build Yet

- Private unreadable agent language.
- Graph memory.
- Persistent KV cache.
- LLM reranker on every query.
- Multi-hop reasoning layer.
- DB migration before schema audit proves it is needed.

## Artifact Map

Room:

`D:\BR\ToolQ_Task3_CAQuery_20260627`

Mirror target:

`D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\task3_council`

Worker artifacts:

- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\HERMC1_WEB_RESEARCH.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round0\OPEC4_LOCAL_SCAN.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round1\COMC3_ROUND1_PLAN.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round1\OPEC2_ROUND1_LOGIC_PLAN.md`
- `D:\BR\ToolQ_Task3_CAQuery_20260627\round1\COMC1_CHALLENGER_PLAN.md`

