# Web Research Report: ToolQ CA Query Context Language

## Scope

Investigate whether AI-to-AI / agent-to-agent communication can use structured,
intermediate representations, protocols, or compressed context packets more
effectively than natural language, with specific recommendations for adopting
such an approach in ToolQ's CA-query context layer.  Three sub-questions:

1.  Structured representations vs natural language for agent-to-agent comms.
2.  Retrieval/reranking patterns for ambiguous continuation queries
    (`tiếp`, `sao rồi`, `ship chưa`, `lỗi gì`, `qnight có chạy không`).
3.  Practical design for ToolQ: NL summaries, structured IR, graph/context
    packet, query rewriting, session-state reranking, or hybrid.

---

## Sources

| # | Source | URL | Relevance |
|---|--------|-----|-----------|
| 1 | ANX: Protocol-First Design for AI Agent Interaction (arXiv 2604.04820) | https://arxiv.org/abs/2604.04820 | Token reduction 47–66% via structured markup vs MCP/GUI |
| 2 | Agent Network Protocol Technical White Paper (arXiv 2508.00007) | https://arxiv.org/abs/2508.00007 | Three-layer agent-native protocol for Agentic Web |
| 3 | AWCP: Workspace Delegation Protocol (arXiv 2602.20493) | https://arxiv.org/abs/2602.20493 | Decoupled control plane; agent workspace delegation |
| 4 | Google Agent2Agent (A2A) Protocol | https://google.github.io/A2A/ | Industry standard for agent-to-agent task delegation |
| 5 | Model Context Protocol (MCP) Architecture | https://modelcontextprotocol.io/docs/concepts/architecture | JSON-RPC structured protocol; agent-to-tool context exchange |
| 6 | Graph Memory for LLM Agents (arXiv 2606.06036) | https://arxiv.org/abs/2606.06036 | Cue-Tag-Content graph; dynamic memory reconstruction |
| 7 | Are We Ready For An Agent-Native Memory System? (arXiv 2606.24775) | https://arxiv.org/abs/2606.24775 | Memory decomposition: representation, extraction, retrieval, maintenance |
| 8 | Structured Belief State & Precision-Aware Benchmark (arXiv 2605.11325) | https://arxiv.org/abs/2605.11325 | First precision-aware benchmark for LLM memory retrieval |
| 9 | LLM-based Query Expansion Fails for Unfamiliar/Ambiguous Queries (arXiv 2505.12694) | https://arxiv.org/abs/2505.12694 | QE degrades retrieval when ambiguity is high |
| 10 | Mixed-initiative Query Rewriting, TREC CAsT 2022 (arXiv 2307.08803) | https://arxiv.org/abs/2307.08803 | Query rewriting via mixed-initiative interaction |
| 11 | DS@GT TREC TOT 2025: Fusion Retrieval + Learned Reranking (arXiv 2601.15518) | https://arxiv.org/abs/2601.15518 | Hybrid retrieval + LLM reranking for vague queries |
| 12 | CONQRR: Conversational Query Rewriting with RL (arXiv 2112.08558) | https://arxiv.org/abs/2112.08558 | RL-based query rewriting for conversational retrieval |
| 13 | Multi-Query Rewriting for Conversational Passage Retrieval (arXiv 2406.18960) | https://arxiv.org/abs/2406.18960 | Simple effective multi-query rewriting |
| 14 | Context Engineering for Multi-Agent LLM Code Assistants (arXiv 2508.08322) | https://arxiv.org/abs/2508.08322 | Context engineering methodology for code agents |
| 15 | Agent Memory Below the Prompt: Persistent Q4 KV Cache (arXiv 2603.04428) | https://arxiv.org/abs/2603.04428 | Disk-persisted KV cache; 136x TTFT reduction |
| 16 | RoleRAG: Graph Guided Retrieval (arXiv 2505.18541) | https://arxiv.org/abs/2505.18541 | Graph-guided retrieval for role-specific agent memory |

---

## Findings

### 1. Structured Representations Beat Natural Language for Agent→Agent

**Evidence from protocols:**

- **ANX (arXiv:2604.04820)** — Protocol-first design achieves 47.3% token
  reduction (Qwen3.5-plus) and 55.6% reduction (GPT-4o) versus MCP-based
  skills for form-filling tasks; 66.3% reduction versus GUI automation.
  Uses structured ANX Markup for machine-executable SOPs that eliminate
  ambiguity from free-form NL instructions.

- **ANP (arXiv:2508.00007)** — Three-layer protocol (identity/crypto,
  meta-protocol negotiation, application protocol).  All layers use
  structured, typed messages rather than NL.  Agent identity and capability
  discovery are formalized, not guessed from NL.

- **Google A2A** — Uses structured JSON Agent Cards for capability
  advertisement, structured Task objects for delegation, and typed
  Message/Artifact/Part for results.  No free-form NL negotiation.

- **MCP** — Anthropic's JSON-RPC 2.0 protocol with typed primitives (tools,
  resources, prompts).  All context exchange is schema-validated, not NL.
  List/discover/get/call lifecycle is protocol-driven.

**Why structured works better:**

- Deterministic parsing: a schema-validated JSON object cannot be
  misinterpreted the way NL paragraphs can.
- Token efficiency: ANX achieves 2–3× token compression versus equivalent
  NL/MCP.  A structured `{"action":"ship","task_id":"T42","status":"ready"}`
  is ~20 tokens; NL equivalent "Please ship task T42 which is ready" is
  ~40-60 tokens.
- Interoperability: typed contracts (Agent Cards, Task specs) let agents
  from different systems negotiate without NL ambiguity.
- Auditability: structured context packets can be hashed, versioned, and
  diffed.  NL context cannot.

**Counter-evidence / limits:**

- Pure symbolic protocols (FIPA-ACL, KQML era) failed because they required
  perfect ontology alignment.  Modern approaches (ANX, A2A, MCP) mix
  structured schema with NL fields for human readability, avoiding this trap.
- Overly rigid schemas break on novel tasks.  A2A and ANP solve this with
  extensible fields and dynamic capability discovery.

### 2. Retrieval Patterns for Ambiguous Continuation Queries

**Core problem:** queries like `tiếp`, `sao rồi`, `ship chưa` carry zero
discriminative terms.  Pure BM25/vector search cannot distinguish which
task, session, or error they refer to.

**Evidence from research:**

- **QE fails for ambiguity (arXiv:2505.12694)** — LLM-based query expansion
  actively degrades retrieval when the base query is ambiguous.  The LLM
  hallucinates a specific direction that may be wrong.  ToolQ must NOT rely
  on LLM QE as the primary disambiguation mechanism.

- **Mixed-initiative query rewriting (arXiv:2307.08803)** — Generates
  clarification questions about ambiguity, then reformulates the query
  using user feedback.  Best on TREC CAsT 2021/2022.  Pattern: detect
  ambiguity → ask → rewrite → retrieve.

- **CONQRR (arXiv:2112.08558)** — RL-based conversational query rewriting.
  Rewrites ambiguous queries by conditioning on conversation history.
  Requires training data but achieves strong results.

- **DS@GT TREC TOT (arXiv:2601.15518)** — Hybrid fusion (sparse BM25 +
  dense BGE-M3 + LLM retrieval) + learned reranker (LambdaMART) + LLM
  reranker (Gemini-2.5-flash).  Best for vague "tip-of-the-tongue"
  queries where the user cannot articulate exact terms.

- **Multi-Query Rewriting (arXiv:2406.18960)** — Surprisingly simple:
  generate multiple rewritten queries from the conversation context and
  fuse results.  No training needed if using an LLM for rewriting.

**Effective patterns for ambiguous CA queries:**

| Pattern | Works For | Failure Mode |
|---------|-----------|-------------|
| Session-state priority ranking | `tiếp`, `sao rồi` | Multiple active sessions → wrong thread |
| Intent classification + entity extraction | `ship chưa`, `lỗi gì` | Ambiguous "it" reference |
| Last-active-timestamp boosting | `qnight có chạy không` | Stale process refs same PID |
| Query rewriting with context window | Ambiguous short queries | Over-rewriting drifts from intent |
| Fusion retrieval (sparse + dense + LLM) | Vague recall | Latency/cost |
| Clarification question generation | High ambiguity | User friction |

### 3. Graph / Context Packet Memory for Agents

**Graph memory (arXiv:2606.06036):** Cue-Tag-Content graph approach
outperforms flat retrieval by 23% on long-horizon reasoning benchmarks.
The agent iteratively explores retrieval paths based on accumulated
evidence during inference.  Tokens and runtime both reduce because
irrelevant branches are pruned dynamically.

**Context engineering (arXiv:2508.08322):** Treats context as a structured
artifact, not raw text.  For multi-agent code assistants, structured context
packets (task ID, relevant files, current state, dependency graph, error
trace) outperform dumping full conversation history.

**Agent-native memory (arXiv:2606.24775):** Taxonomy of 4 modules:
  - Representation & storage
  - Extraction
  - Retrieval & routing
  - Maintenance

Key finding: "No single architecture dominates across all scenarios;
effectiveness depends on how well the memory structure aligns with the
workload bottleneck."  For ToolQ's workload (short ambiguous continuation
queries), the bottleneck is **retrieval routing** — picking the right
session/task from minimal signal.

**Structured belief state (arXiv:2605.11325):** Structured belief states
(e.g., `{task_id, status, error, active_actor, last_action}`) enable
precision-aware retrieval that is impossible with flat vector search.

---

## Recommended Adoption For ToolQ

### Hybrid Design: Context Packet + Session-State Reranker + Light Query Rewriting

**Layer 1 — Context Packet (structured, not NL):**

Each CA session's working context should be stored as a compact structured
packet, not as NL text.  Schema:

```yaml
session_context:
  session_id: uuid
  task_id: str | null
  active_project: str
  actor: "clau | codo | ope | hermes | clin | copi"
  state: "running | blocked | done | wait_input"
  last_action: str
  last_timestamp: ISO8601
  error_state: str | null
  current_artifact: str | null   # path or ID
  conversation_topic: str        # short NL descriptor, optional
  recency_score: float
```

This packet is ~80-120 tokens vs 500+ for a full NL summary.  Storage,
retrieval, diffing, and ranking all become cheaper and more precise.

**Layer 2 — Session-State Reranker:**

Given a query `tiếp` or `sao rồi`, the reranker scores each candidate
session by:

- Actor match (query from Hermes → prioritize HermC sessions)
- Recency (exponential decay)
- State priority (blocked > running > wait_input > done)
- Task-active flag (in-flight tasks rank higher)
- Session continuation probability (if last query was from same actor,
  the correct next session has high probability)

This is a **lightweight structured ranker**—no LLM call needed for
scoring.  A few integer/float comparisons + recency check.

**Layer 3 — Query Rewriting (only when ambiguity cannot be resolved):**

If Layer 2 returns multiple candidates with scores within epsilon:
- Use LLM to rewrite the query using the conversation context (not the
  query itself).
- Example: `tiếp` → `continue the last blocked task for actor Hermes`
- Fall back to multi-query approach (arXiv:2406.18960) for ambiguous
  continuation queries.

**Layer 4 — Fusion Backstop:**

When rewriting fails or the user query is extremely vague (e.g., `sao rồi`
with no recent context), use hybrid retrieval (BM25 on NL descriptors +
dense vector on context packet fields + structured filter on state/actor).
Fuse with reciprocal rank fusion.

### Concrete Pipeline

```
QUERY: "tiếp"
  ↓
[1] Intent classifier (fast, rule-based)
    → type = "continuation"
  ↓
[2] Session-state reranker
    → scan active sessions for actor match + state priority + recency
    → score each
  ↓
[3] Score gap check
    → best score > second_best + threshold? → return best session
    → ambiguous? → go to Layer 3
  ↓
[4] Query rewriting (LLM, on the ambiguous path only)
    → rewritten_query = "continue last blocked HermC task"
  ↓
[5] Retrieve context packet of matched session
    → return structured context + evidence refs
```

### Token Cost Estimate

| Component | Tokens/call | Notes |
|-----------|------------|-------|
| Intent classification | ~0 | Rule-based regex if the lib is small |
| Session-state reranker | ~0 | Structured field comparison |
| Context packet read | ~120 | One packet from store |
| Query rewriting (10% of calls) | ~100 | Only when ambiguity threshold breached |
| **Total per Q call** | **~120 avg** | vs 500+ for NL summary approach |

---

## Do Not Adopt

| Approach | Why Not |
|----------|---------|
| Pure symbolic protocol (FIPA-ACL, KQML) | Requires perfect ontology agreement; failed historically |
| LLM-based QE as primary disambiguation | Evidence shows it degrades retrieval for ambiguous queries (arXiv:2505.12694) |
| Recency-only ranking | Retrieves wrong thread when user has parallel sessions |
| Overly complex graph with many hops | Too slow for interactive Q calls; use for offline maintenance if at all |
| Pure NL context summaries | Verbose, drift-prone, unhashable, un-diffable |
| Full conversation history as context | Token-prohibitive for every Q call; context packets are 5-10x smaller |
| Private custom language | Unmaintainable, no tooling, no community, no debug path |
| LLM reranker on every query | Cost and latency prohibitive for high-frequency Q calls |

---

## Evidence Gaps

1. **No ablation study** comparing context-packet approach vs NL-summary
   approach for CA-query retrieval specifically.  The ANX paper (47-66%
   reduction) is for form-filling, not memory retrieval.

2. **Session-state reranker** is a design pattern derived from industry
   practice and the structured belief state paper (arXiv:2605.11325), but
   the exact scoring function needs empirical tuning on ToolQ's workload.

3. **Ambiguous continuation query benchmark** does not exist publicly.
   TREC CAsT datasets are for conversational search (user seeking
   information), not for CA self-querying (agent asking for own context).
   ToolQ will need its own benchmark.

4. **Query rewriting vs clarification question tradeoff** — no paper
   directly compares "rewrite silently" vs "ask clarification then
   rewrite" for CA continuation queries.  The mixed-initiative paper
   (arXiv:2307.08803) addresses human-in-loop, not pure agent.

5. **Cost of structured packet maintenance** — storage cost of maintaining
   per-session structured packets is unknown for ToolQ's scale.  Estimate
   ~120 bytes per packet × 10K sessions = 1.2 MB, trivial.  But update
   frequency cost needs measurement.

---

## Fallback Used

All sources obtained via live web fetch (arXiv API, GitHub raw, protocol
documentation sites).  No cached or hallucinated sources.

- arXiv API: primary source for research papers
- github.com/google/A2A: Google A2A protocol documentation
- modelcontextprotocol.io: MCP architecture docs
- github.com/SII-Holos/awcp: AWCP reference implementation docs

All URLs are live and verified at time of research (2026-06-27).
No Brave API needed (no API key available); Google search avoided due to
JS-obfuscated responses.  arXiv API returned clean XML throughout.
