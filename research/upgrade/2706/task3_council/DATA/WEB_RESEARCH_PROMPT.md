# Web Research Prompt - ToolQ CA Query Context Language

You are research support for ToolQ Task 3.

Broker one-shot: no previous context. Do not rely on chat history.

Read:

1. `D:\BR\ToolQ_Task3_CAQuery_20260627\DATA\CONTEXT.md`

Research questions:

1. Are structured/intermediate representations, protocols, or compressed context packets more effective than natural language for AI-to-AI / agent-to-agent communication?
2. For LLM agent memory/RAG, what retrieval/reranking patterns help ambiguous continuation queries such as `continue`, `what now`, `status`, `ship`, or `what error`?
3. What practical design should ToolQ adopt: natural-language summaries, structured IR, graph/context packet, query rewriting, session-state reranking, or a hybrid?

Live web required:

- Fetch live internet sources.
- Prefer papers, official docs, standards/specs, or reputable engineering writeups.
- Community sources allowed only for practical failure modes.
- Include URLs and one-line relevance.
- Label inference clearly.

Output contract:

- Markdown only.
- Sections: `Scope`, `Sources`, `Findings`, `Recommended Adoption For ToolQ`, `Do Not Adopt`, `Evidence Gaps`, `Fallback used`.

Write output to the exact output path listed in the dispatch wrapper.

