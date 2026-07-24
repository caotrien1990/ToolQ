# Round 1 Brainstorm Prompt - ToolQ Task 3 CA Query

You are a Round 1 brainstorm contender for ToolQ Task 3.

Broker one-shot: no previous context. Do not rely on chat history.

Read all required files listed in the dispatch wrapper.

## Goal

Design a concrete plan to improve ToolQ query quality for CA work.

ToolQ must not behave like a plain search engine. It must recover the right working context for a CA when Anh says short/ambiguous prompts such as:

- `tiếp`
- `sao rồi`
- `ship chưa`
- `lỗi gì`
- `qnight có chạy không`

The correct output is not "more hits"; it is a compact context packet that lets the CA continue without drifting from Anh.

## Required Findings To Use

From HermC1 web research:

- Structured/compressed agent communication can outperform natural language for AI-to-AI use.
- Best ToolQ direction is a structured CA Context Packet / IR, not an unreadable private language.
- Ambiguous query expansion can degrade retrieval if done blindly.
- Use session-state reranking first; LLM query rewriting only when ambiguity threshold is breached.

From OpeC4 local scan:

- `QnightResident.bat` path is malformed and can run from `C:\Windows\System32`, blocking background QNight.
- Current `/query` ranking has little/no CA-context awareness.
- Recall@5 is already good; Recall@1 and context selection are weak.

## Stress Brainstorm Mode

Attack weak ideas aggressively. Target ideas and failure modes, not people.

Required attacks:

- A natural-language-only packet is too verbose and drift-prone.
- Pure vector/BM25 cannot solve `tiếp` / `sao rồi`.
- Exact-id benchmark alone is fake comfort.
- Recency-only ranking will select wrong active task under multi-session work.
- A custom unreadable agent language will become unmaintainable.
- Reranking without evidence refs invites hallucinated continuity.

## Required Plan Shape

Produce a plan with:

1. Task 3 execution order.
2. QNight resident fix.
3. `/query` reranker architecture.
4. CA Context Packet schema.
5. Benchmark design for ambiguous CA queries.
6. Acceptance gates and expected improvement.
7. What ComC3 should implement first.
8. What not to build yet.

## Constraints

- QNight controlled run mode must be `mid`.
- ComC3 is preferred implementation fixer after planning.
- ComC1 may critique but should not be the main fixer because it tends to be long/drifty.
- Keep implementation bounded; no DB schema migration unless absolutely necessary.
- Use existing ToolQ files where possible.

## Output Contract

Markdown only.

Sections:

- `Identity`
- `Files Read`
- `Core Thesis`
- `Rejected Bad Ideas`
- `Task 3 Plan`
- `Reranker Design`
- `CA Context Packet`
- `Benchmark Gates`
- `ComC3 Fix Scope`
- `Risks`
- `Fallback used`
- `Self-check`

Write to the exact output path listed in the dispatch wrapper.

