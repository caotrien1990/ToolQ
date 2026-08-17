# ToolQ — CONTEXT BASE (Frozen Reference)

> **Mục đích:** file context cố định để mọi phiên/session sau đọc trước khi làm việc, tránh drift các chức năng đã ổn định. Đây là **canonical contract** — không phải nơi ghi nhật ký thử nghiệm (thử nghiệm → `benchmark/2nd_brain/N1_ROOM.md`).
> **verified_at:** 2026-08-10 (bởi 3 Explore + leader verify live). **Git:** HEAD `fe343e3`, working tree clean.
> ⚠️ Mọi dòng "runtime observation" có timestamp — phải verify độc lập lại trước khi dùng làm căn cứ hành động.

## 1. Purpose
- ToolQ = librarian/RAG memory layer (2nd brain). Production path `:8082`; **benchmark phải dùng `:8184`** (không dùng `:8082` production cho benchmark).
- Đang ở chiến dịch "2nd Brain" N1 (nâng recall@5 0.59→≥0.80).

## 2. FROZEN INVARIANTS (đừng drift — đã ổn định)
- **Retrieval 5-channel**: schema 1.15 / fts 1.0 / hash_vector 0.9 / semantic 1.0 / sparse 0.9 (`routes_read.py:251-257`).
- **RRF**: `k=60`, `top_k=candidate_k`, weighted, fail-open `merge_hits` (`routes_read.py:335-347`).
- **Rerank pool**: `_RERANK_TOPN=30`, baseline order `fts→semantic→schema→hash_vector`, **sparse reserve K=5** (`routes_read.py:355-426`).
- **Flags**: `CLM_SPARSE=1` (ON, fec3e6b), `CLM_BENCH_TRACE=0` (mới fe343e3), `CLM_QUERY_EXPAND=1`, `CLM_QUERY_CANDIDATE_K=50`, rerank timeout 15s.
- **Reranker bounded-admission** (thread-leak fix d8163c8): BoundedSemaphore 24 + 503 khi busy + socket timeout 30s + daemon_threads. Client fail-open circuit breaker (3 fail / 60s cooldown).
- **Sparse**: lazy inverted index `sparse_index_v2.db`, fingerprint cache, encoder circuit breaker, host allowlist loopback.
- **Model convention**: KHÔNG prefix `ltnai/` — `deepseek/deepseek-v4-flash` (qnight) / `deepseek/deepseek-v4-pro` (qsleep audit). base_url `https://ltnproxy.com/v1`.
- **model_registry**: embedding=BGE-M3@q8/dim1024, reranker=BGE-reranker-v2-m3, sparse=BGE-M3@q8.
- **Invariant DB**: `rag_indexed=1 ↔ live chunk tồn tại`. soft_delete_subtree reset `rag_indexed=0`.
- **/query & /pre_search** share `_hybrid_retrieve` — không bao giờ bất đồng.

## 3. Service map (runtime observation — verify lại)
| Port | Service | ghi chú |
|---|---|---|
| 8082 | clm-librarian-api (production) | **chập chờn** (1/3 probe timeout) — đang chẩn đoán |
| 8088/8090/8092 | q_agent gateway/gen/circuit (1 PID) | 8092 `pipeline.paused=true` (intentional) |
| 8089 | BGE-M3 embed | llama.cpp |
| 8093 | bge-reranker-v2-m3 | bounded-admission |
| 8094 | bge-m3 sparse | GPU |

## 4. Benchmark baseline (frozen, fingerprint-pinned)
- Harness `benchmark/bench_second_brain_v1.py` (v1.0.0). Archive `D:\BR\ToolQ_benchmark_archive\2nd_brain\`.
- Baselines in-repo `benchmark/`: sparse_off/on × 85b/115b.
- **Sparse ON 85q**: recall@5 0.5412, MRR 0.4502, nDCG 0.4847 (chạy qua :8184).
- Latency: online_rerank ~7.5-10.2s mean (bottleneck), wall p50 ~8.4-12.5s.

## 5. KNOWN ISSUES (đang mở — không phải invariant)
- **:8082 API chập chờn** (probe timeout rải rác) + QNight `apply err HTTP 500` (p2_dedup_apply failed) + `p1_metadata SQLiteOperationalError` + `_run_post_dedup` lỗi lặp. → investigate trước khi resume/apply.
- **MEDIUM atomicity gap**: `handle_review_apply` dùng implicit Python transaction (không BEGIN IMMEDIATE như backfill) — cần đóng.
- **rag_chunks desync** (follow-up handoff): audit raw_turns↔rag_chunks.
- **Phase2 sparse GPU verify** (ceiling 0.91/e2e 0.70 — verify bench mới).
- **benchmark endpoint**: v2 baselines chạy qua :8184, không đại diện chính xác wiring :8082.
- **Stale doc**: rerank.py docstring nói llama.cpp :8091 (thực tế :8093 bge); supervisor comment CLM_SPARSE default OFF (code ON).

## 6. Active campaign: 2nd Brain N1
- Gate 0 data-safety DONE · Gate 1 reproduce PASS · Gate 2 trace code DONE (commit fe343e3).
- **CÒN**: re-bucket 63 miss → candidate-depth sweep → RRF → reranker policy → held-out 315.
- Exit criteria: recall@5 ≥0.80 + MRR/nDCG ổn định trên corpus ≥300, distill đo được, episodic precision, consolidation, curation UX.
- Active room: `benchmark/2nd_brain/N1_ROOM.md`.

## 7. Verification protocol (bắt buộc)
1. Preflight mỗi phiên: đọc CONTEXT.md + verify live (git HEAD, flags từ runtime, service probe, artifact hash).
2. Contradiction → ghi unresolved, không chọn kết quả thuận tiện.
3. Promote finding → invariant chỉ sau verify độc lập + evidence (file:line/artifact/command).
4. Đừng tin self-report hay room narrative — verify độc lập (bài học).

## 8. DO-NOT-DRIFT
- KHÔNG đổi stable retrieval defaults (section 2) chỉ vì intuition/benchmark nhỏ.
- KHÔNG benchmark qua `:8082` production.
- KHÔNG resume pipeline khi recovery gate chưa pass.
- KHÔNG restart service vô cớ (chờ evidence phân biệt saturation/lock/timeout).
- KHÔNG dùng health snapshot cũ làm current state.