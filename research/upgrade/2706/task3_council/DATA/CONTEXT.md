# ToolQ Task 3 - CA Query Context/Reranker Council Context

## Objective

Improve ToolQ so CA query gets the right working context, not merely keyword search hits.

ToolQ is a memory/query layer for CA work. Success means a CA can ask short or ambiguous prompts such as:

- `tiếp`
- `sao rồi`
- `ship chưa`
- `lỗi gì`
- `qnight có chạy không`

and Q returns the correct task/session/state context needed for the CA to continue without drifting from Anh.

## Non-Negotiable Task Order

1. Fix QNight resident/launcher so background pipeline runs for real.
2. Fix ranking/reranker for CA-query correctness before benchmark.
3. Run controlled QNight in mode `mid`.
4. Benchmark query again and measure improvement.

## Current Baseline

Latest narrow benchmark:

- Report: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\benchmark\small-20260627-115912\report.md`
- Results: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\benchmark\small-20260627-115912\results.jsonl`
- Cases: 12
- Hybrid exact Recall@5: 12/12
- Hybrid exact Recall@1: 5/12
- QSleep candidate hit: 12/12
- QSleep exact-source hit: 12/12

Interpretation: coverage is present in top-K, but the top answer is often not the right working context.

## Runtime Finding

Round 2706 found:

- Qbackend `:8082` alive.
- llama-server/model endpoint `:8088` alive.
- mode `low`.
- `job_running=false`.
- No active `clm_qnight_runner.py`, `clm_qtask_metadata.py`, or `kick_qsleep.py`.
- `qnight_resident.lock` stale: points to PID `15620`, no matching process.
- `qnight_resident.log` includes:
  `can't open file 'C:\Windows\System32\clm_qnight_runner.py': [Errno 2] No such file or directory`
- Suspect file:
  `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat`

## Files To Consider

Primary implementation candidates:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\bin\clm_librarian_api.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_resident.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResident.bat`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\QnightResidentDaemon.bat`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\idle_watcher.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qnight_runner.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qsleep_small_benchmark.py`

Prior round package:

- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\ROUND_INDEX.md`

## Working Hypothesis

The next reranker must optimize for CA working-context retrieval:

- Identify query intent type: explicit factual, ambiguous continuation, status check, error check, ship/checkpoint, actor/CA policy, current task.
- Build a context packet rather than a flat search result.
- Use session/task recency, active project, actor identity, conversation continuity, state logs, source evidence, and exact IDs.
- Return enough context to continue work: answer context, evidence refs, task/session scope, confidence, missing context, next action.

## Research Question

Anh asks whether AI-to-AI communication can use a language/format more efficient than natural language:

- efficient = saves tokens while preserving or improving breadth and depth of information.
- if yes, propose how ToolQ should adopt it.
- do not invent a private unreadable language unless evidence supports it.
- prefer inspectable structured representation if it improves CA context retrieval.

## Stress Brainstorm Mode

Workers must attack weak ideas aggressively, but target ideas and failure modes, not people.

Required critique targets:

- natural-language-only context packets are verbose and drift-prone.
- pure vector/BM25 search is not enough for `tiếp`/`sao rồi`.
- exact-id benchmarks can overfit and miss CA usefulness.
- recency-only ranking can retrieve the wrong current thread.
- overly complex symbolic language can become unmaintainable.
- reranking without evidence refs can hallucinate continuity.

