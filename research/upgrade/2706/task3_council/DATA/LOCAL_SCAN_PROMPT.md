# Local Scan Prompt - ToolQ CA Query Pipeline

You are local scan and design support for ToolQ Task 3.

Broker one-shot: no previous context. Do not rely on chat history.

Read:

1. `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\CONTEXT.md`
2. `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\ROUND_INDEX.md`

Tasks:

1. Identify where `/query` ranking/reranking likely lives.
2. Identify where CA-query benchmark should be extended beyond exact-id cases.
3. Inspect QNight resident launcher issue from the provided files.
4. Propose a practical architecture for CA-context query:
   - query classifier
   - context packet / IR schema
   - reranker signals
   - evidence refs
   - benchmark gates
5. Critique weak ideas aggressively. Target ideas/failure modes, not people.

Constraints:

- Read-only.
- Do not edit files.
- Keep scans bounded. Do not dump large files.
- Write unknown/not verified when not verified.

Output contract:

- Markdown only.
- Sections: `Files Read`, `Pipeline Map`, `Resident Finding`, `Reranker Proposal`, `Benchmark Proposal`, `Risks`, `Recommended Next Fixes`, `Fallback used`.

Write output to the exact output path listed in the dispatch wrapper.

