# ToolQ

Local librarian / retrieval stack for clau-mem ([Q]). See `PROJECT_CONTEXT.md` and `PROJECT_MAP.md` for scope and directory layout, and `DEV_EVIDENCE.md` for the running evidence log.

## Bootstrap after a fresh clone

The repository ships a durable shazam pre-commit hook tracked at
`.githooks/pre-commit`, but `core.hooksPath` lives in local `.git/config`
and is **not** tracked, so a fresh clone runs no hook until you opt in once:

- POSIX / Git Bash: `bash .githooks/setup`
- Windows cmd:      `.githooks\setup.cmd`

The script is idempotent — safe to re-run any time. It sets
`core.hooksPath=.githooks`, verifies the tracked hook still carries the
"shazam" marker (so a later pi-shazam reinstall detects and skips it), and
exits non-zero if anything is off. A fresh-clone regression test lives at
`tests/test_githooks_fresh_clone.py`.

---
# ToolQ System README

Last verified: 2026-08-15 (post-remediation of the 2026-08-14 audit)

ToolQ is the local librarian / second brain for `[Q]`. It captures raw material
from sessions, files and the capture API, distills it into memory with
provenance, indexes it for retrieval, and serves `query` / `pre_search` / `ask`
to Anh and to coding agents. QNight and QSleep run background maintenance,
distillation and audit passes against the configured local or gateway model.

## 1. Current state

All fourteen issues from the 2026-08-14 audit have been remediated and
re-verified against the running system. Evidence lives in
`D:\BR\FIX_UPGRAD_TOOLQ_DISTILL\_VERIFY_COZO_20260814.md`.

| Area | Before | Now |
|---|---|---|
| Semantic retrieval | silently disabled (numpy missing in the serving interpreter) | live; 200 candidates per query; `/health` reports `semantic_ready` |
| Foreign-key integrity | 1,331 violations | 0 |
| Distill state drift | 379 / 63 / 261 / 1 mismatches | 0 / 63 / 0 / 0 (the 63 need re-distillation, not a state edit) |
| Port 8088 recovery | no owner; stayed down until a manual launch | supervisor-owned with backoff; recovery canary passes |
| Test suite | 38 failing | 485 passing, 0 failing |
| Anchor coverage | reported 58.45% against a mixed denominator | 100% of points that fall inside a real symbol |
| Empty `/ask` answers | returned `ok=true` | `ASK_EMPTY_ANSWER` |
| Query latency | unbounded; a 35 s hang was observed while health stayed green | whole-query deadline, default 20 s |

## 2. Architecture

| Layer | Component | Responsibility |
|---|---|---|
| Ingress | watcher, capture API, ingest path | parse/chunk, redact, hash, dedup |
| Extractive distill | `bin/clm_librarian_distill.py` | deterministic fact extraction |
| Q-Agent distill | `q_agent/pipeline.py` | grounded JSON via LLM, stage/commit/lineage |
| Code-distill | classifier, graph adapter, maintenance | classify, anchor to symbol, boost |
| Retrieval | `bin/clm_lib/routes_read.py` | FTS / hash / semantic / sparse / RRF / rerank |
| Answer | `handle_ask` | pre_search, cited context, model synthesis |
| Background | QNight resident/runner | low-mode maintenance and distillation |
| Consolidation | QSleep controller | qremer, qdreamer1 audit, qdreamer2 |
| Runtime | supervisor, watchdogs, launchers | health and restart |
| Storage | `librarian.db` + FTS/vector tables | durable memory |

Flow: raw source -> `raw_turns` -> distill -> `distilled_points` ->
`rag_chunks`/FTS/vector -> hybrid retrieve -> graph/rerank -> answer.

## 3. Services

| Port | Service | Role | Restart owner |
|---:|---|---|---|
| 8082 | clm-librarian-api | capture/query/pre_search/ask | supervisor (scheduled task) |
| 8088 | llama-server (Qwen local) | local generation | **supervisor** via `qsleep/bin/start_qwen.bat` |
| 8089 | BGE-M3 embedding | embeddings | supervisor |
| 8090 | q-agent gateway | cloud/gen gateway | supervisor (SOT, observe-only; no auto-restart) |
| 8093 | reranker | online reranking | supervisor |
| 8094 | sparse retrieval | sparse search | supervisor |

`/health` on 8082 now carries `semantic_ready` and `last_semantic_error`, and
reports `status: degraded` when the semantic channel cannot run. A green health
check alone is no longer taken as proof that retrieval is whole.

## 4. Operational tools

| Tool | Purpose |
|---|---|
| `bin/clm_fk_repair.py` | foreign-key repair; dry-run by default, `--apply` requires `--backup` |
| `bin/clm_distill_reconcile.py` | distill lifecycle reconciliation, same safety contract |
| `bin/clm_anchor_coverage.py` | anchor coverage gate measured against anchorable points only |
| `bin/clm_cd_maintenance.py` | reclassify, regenerate DTO, backfill anchors |
| `bin/clm_real_query_benchmark.py` | retrieval quality/latency benchmark |

Every repair tool is idempotent, refuses to act on a relation it has no policy
for, and verifies the invariant inside the transaction before committing.

## 5. Anchor coverage, measured honestly

`clm_anchor_coverage.py` separates populations that can never carry an anchor
from those that can:

- data/doc files (`package-lock.json`, `*.md`, JSON fixtures) — no symbols exist;
- code files absent from the ToolA DTO;
- lines between symbols (imports, module-level statements, blank space);
- **eligible**: the line falls inside a real function/method/class span.

Current: 3,104 code points, of which 1,273 are eligible and 1,273 are anchored
(100%). The old 58.45% figure divided by all code points and so implied backfill
work that no tool can perform.

## 6. Testing

```
python -m pytest -q            # 485 passed
python bin/clm_anchor_coverage.py
python bin/clm_fk_repair.py --db librarian.db          # dry-run
python bin/clm_distill_reconcile.py --db librarian.db  # dry-run
```

Configuration lives in `pyproject.toml` only; the competing `pytest.ini` was
removed because it silently overrode it. The build backend is
`setuptools.build_meta` — the previous `setuptools.backends._legacy:_Backend`
does not exist in any released setuptools and broke `uv build` outright.

## 7. Known limitations

- 63 distilled points have no RAG chunk. This needs a re-distillation pass, not
  a flag edit, so the reconciler reports them instead of silently "fixing" them.
- 767 raw turns are back in `captured` state awaiting re-distillation (379 of
  them were re-queued by the reconciler after being wrongly marked distilled).
- Query latency is bounded, not fast: median around 10.7 s, p95 around 15 s,
  dominated by the online reranker. Tune `CLM_QUERY_DEADLINE_MS` to trade
  recall for responsiveness.
- 127 code points reference files the ToolA DTO does not cover.
- Model provenance for the local route resolves the served GGUF at runtime; the
  ledger `model` field itself is still empty by design.
