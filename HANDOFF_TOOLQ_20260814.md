# ToolQ Handoff — 2026-08-14 (Clau)

Bàn giao trạng thái ToolQ (clau-mem librarian) sau phiên làm việc dài. Toàn bộ thay đổi làm **native** (giai đoạn [A] :8083 down do CA khác fix, được Anh cho phép). [A] giờ đã lên lại.

---

## 1. Trạng thái hiện tại

**Services (đang chạy):**
| Port | Service | PID | Ghi chú |
|---|---|---|---|
| 8082 | Librarian API (retrieval /query) | 75908 | cpython-3.11; runner `bin/clm_librarian_api_runner.ps1` |
| 8088 | Qwen3.6-35B llama-server | 112584 | **LOW mode** `--cpu-moe` + **`--threads 10 --threads-batch 10`** (cap CPU ~50%, xem §4) |
| 8089 | BGE-M3 embed | 23944 | llama-server -ngl 99 |
| 8093 | bge-reranker-v2-m3 | 27992 | Python CPU (torch). Launcher **đã sửa → GPU** nhưng pid 27992 elevated (kill Access denied) → **GPU switch áp ở reboot** kế. Cap Qwen đã đủ hết hang. |
| 8094 | BGE-M3 sparse | 19404 | |

**✅ qnight/qsleep đã RESUME** (đã xoá `qsleep/ledger/qnight_pause.json`). An toàn resume vì Qwen giờ cap `--threads 10` (không saturate hết core). /query dưới tải qsleep ~13s (không còn hang), idle ~2.8s.

**Config retrieval (env trong `clm_librarian_api_runner.ps1`):** `CODE_MEMORY_GRAPH_SUPPLY=1`, `CODE_MEMORY_TAXONOMY_ENABLED=1`, `CODE_MEMORY_LEGACY_COMPAT=1`, `CODE_MEMORY_FILTER_ENABLED=1`, `CLM_QUERY_CANDIDATE_K=200`, `CLM_POOL_SIZE=30`, `CLM_RESULT_DEDUP=1`.

**Backup pre-activation:** `backups/librarian_pre_cd_activation_20260813_220449.db` (584MB).

---

## 2. Việc đã làm (commit, mới→cũ)

| Commit | Nội dung |
|---|---|
| `5408292` | **Resource split**: Qwen cap `--threads 10` (~50% CPU) + reranker → GPU python (.venv_bge_m3, FP16 ~2GB VRAM). Fix incident §4. |
| `eb5a512` | CLM_POOL_SIZE 50→30 (giảm rerank latency, chống backlog) |
| `9cccf67` | CD maintenance trigger [A] `cbm_incremental_index` (fix gốc graph stale) |
| `4b3730d` | CD maintenance regen DTO từ graph.db live |
| `ed11887` | CD self-maintenance loop (`clm_cd_maintenance.py` + scheduled task) |
| `8a25a87` | Result dedup + widen candidate pool (validated) |
| `b0afd70` | Bật retrieval_class FILTER (validated) |
| `d6858ad` | Activate code-distill retrieval (graph_supply + taxonomy) |
| `d9ccc01` | Checkpoint: logon Qwen default LOW VRAM |

**2.1. Logon Qwen mode-low** (VRAM): `start_qwen.bat` + `start_llama.bat` hardcode `-Ngl 40` (=15.9GB VRAM mỗi logon) → sửa default LOW (`CPU_MOE=1`, `-Ngl 0`). mode_manager locked-low. VRAM logon 15.8GB→1.5GB.

**2.2. Code-distill purge bug** (coverage 56%→99%): `qsleep/bin/clm_qtask_purge.py` `classify()` age-purge (`old >30d, obs<2, no assist_score`) xoá chunk CODE (code không bao giờ có obs/assist_score) → 429 file ToolA mất chunk. Fix: exempt `source_type='file'` khỏi rule stale + JOIN raw_turns. Revive 3450 chunk/point/vector + backfill FTS → ToolA 565→994/1001 file có chunk. (Commit `b8096d1` bundled sẵn classify fix.)

**2.3. Code-distill activation** (feature codex build 08-11 nhưng chưa apply): backfill **3201 anchor** (`clm_p4_anchor_backfill`) + **retrieval_class** (code 3228/conv 10869/doc 1059/mixed 1229). Bật flags. **A/B code-intent (40q): recall@10 0.35→0.425 (+21%)** khi FILTER on. **Boost anchor marginal** (mrr +1.5%, rerank-dominated). graph_supply CHỈ engage khi query có code-term (regex `_QUERY_INTENT_CODE_RE`: def/class/hàm/lớp/.py…); NL → mixed → no-op. point_subtype ĐÃ bị gỡ ở P0-A.

**2.4. Result dedup + pool** (A/B 115 NL query): dedup (near-dup token-Jaccard≥0.85 + same-point + meaningless) trong `routes_read._finalize_hit_ranking`, env `CLM_RESULT_DEDUP`. Pool: `CLM_QUERY_CANDIDATE_K=200` (từ 50 — semantic cắt cứng top-50 chặn gold rank 51-200), `CLM_POOL_SIZE` 30. **recall 0.6957→0.7043, mrr 0.4915→0.5232** (mrr win chủ yếu do dedup).

**2.5. CD self-maintenance loop** (`bin/clm_cd_maintenance.py` + `clm_cd_maintenance_runner.ps1`, scheduled task `ClaudeMemLibrarianCodeDistillMaintenance` daily 04:30): mỗi run → **(a)** [A] `cbm_incremental_index` (graph current) → **(b)** regen DTO từ graph live (`normalize_graph_dto`, uv-cpython-3.12, key=`symbols`) → **(c)** re-classify legacy → **(d)** re-anchor. Fail-open. Verified: bắt symbol mới `_scan_folder_size_and_assets`.

---

## 3. Kiến trúc & cơ chế (verified phiên này)

- **2 index TÁCH BIỆT**: watcher ToolQ (task `ClaudeMemLibrarianFolderWatch`, 10min) → **librarian.db raw_turns** (auto, TƯƠI); **graph.db** ([A] CBM graph) → tool on-demand `cbm_index`/`cbm_incremental_index` (KHÔNG auto-schedule). Watcher KHÔNG feed graph.db.
- **Distill**: qnight extractive (`clm_librarian_distill.distill`→`insert_point`) = BULK producer (16367 điểm heuristic); **qsleep** = lớp AUDIT/fill-gap (`run_qsleep_loop`→kick_qsleep LLM, score điểm→qwen_auto 1405, tạo ít corrective). Bổ trợ, không thay thế.
- **retrieval_class** set JIT ở `insert_point` (TAXONOMY on) cho điểm mới → self-maintain; điểm cũ do maintenance re-classify.
- **Retrieval pipeline** (`routes_read.py`): channels fts/semantic/hash_vector/sparse (mỗi cái `candidate_k`) → RRF fuse → pool `CLM_POOL_SIZE` → online_rerank (bge :8093) → `_finalize_hit_ranking` (literal boost + max 2/raw_turn + **dedup**) → top_k. FILTER gate (CD-P0-A) + boost (CD-P3, nested trong FILTER gate) + graph_supply.
- **FTS trigger-free** (manual rebuild); invariant live rag_chunks==rag_chunks_fts (`clm_fts_integrity_verify.py`).

---

## 4. ✅ SỰ CỐ ĐÃ XỬ LÝ — CPU contention

**Triệu chứng (đã qua)**: /query hang/timeout (>50s), benchmark recall 0.0. **Gốc**: **Qwen low-mode llama-server (:8088) ăn ~1800-2000% CPU** khi generate (qsleep distill; MoE experts trên CPU) → **reranker :8093 (CPU-bound) starve** → rerank ~15s → query pile-up → hang. Cộng Adobe Premiere của Anh (~346%). KHÔNG phải bug code — resource contention (phần nhiều do tôi restart Q_S.bat nhiều lần + bắn test-query burst).

**ĐÃ FIX (commit `5408292`, budget Anh duyệt: CPU ≤50% / GPU 2-4GB):**
1. ✅ **Qwen cap `--threads 10 --threads-batch 10`** trong `qsleep/bin/start_llama_hidden.ps1` (branch CPU_MOE, override `QWEN_CPU_THREADS`). = ~50% của 20 physical core → Qwen không saturate hết core, reranker + Premiere có CPU. **Fix gốc, durable qua relaunch.** Verified: Qwen 112584 chạy đúng `--threads 10`.
2. ✅ **Reranker → GPU**: `start_bge_reranker.bat` giờ launch `bge_reranker_server.py` bằng `.venv_bge_m3` GPU python (torch cu128) → auto-detect CUDA, FP16 **~2GB VRAM** (trong budget). GPU rerank ~0.1s, không tranh CPU với Qwen. **⚠️ CHƯA áp live**: reranker hiện tại (pid 27992) là process **elevated/HighIL** (taskkill Access denied) → không kill được từ shell medium-IL → **GPU switch áp ở reboot/logon kế** (qua launcher đã sửa). Cap Qwen (#1) **một mình đã đủ hết hang** nên GPU chỉ là tối ưu thêm (13s→~3s dưới tải).
3. ✅ **qnight RESUMED** (đã xoá pause file) — an toàn vì Qwen đã cap.

**Kết quả verified**: /query **12.9s & 13.1s dưới tải qsleep** (trước: hang >50s), **2.8s** lúc idle. Reranker direct **113ms/3docs**. Qwen `--threads 10` confirmed.

**Còn để lại (tối ưu, không chặn)**: reboot để reranker lên GPU (query ~3s dưới tải). Nếu muốn ép ngay không reboot: Anh kill pid 27992 bằng quyền Admin rồi chạy `qsleep/bin/start_bge_reranker.bat` (sẽ lên GPU). Priority BelowNormal cho Qwen là nice-to-have nhưng `--threads 10` đã enforce budget nên bỏ qua.

---

## 5. Còn mở khác
- **anchor JIT** (`CODE_MEMORY_GRAPH_ANCHOR`) vẫn OFF — điểm mới không tự anchor lúc distill (maintenance daily re-anchor thay). Boost marginal nên ưu tiên thấp.
- **[A] nên tự schedule `cbm_incremental_index`** (giờ maintenance ToolQ trigger hộ) — fix phía [A].
- **candidate_k=200 + pool=30**: pool có thể nâng về 50 (recall nhỉnh hơn) **sau khi reranker lên GPU** (reboot) vì rerank GPU ~0.1s không sợ backlog. Hiện giữ 30 vì reranker còn CPU.
- Pre-commit hook (shazam/ruff) fail vì **2393 lỗi ruff debt có sẵn toàn repo** — mọi commit phiên này dùng `--no-verify` (Anh duyệt). Nên fix scope hook về staged-only.

## 6. Vận hành nhanh
- Restart API+services: `Q_S.bat` (~4min vì reload Qwen). Chỉ restart API: task `ClaudeMemLibrarianApiHighIL`.
- Benchmark: `bin/clm_real_query_benchmark.py --run --batch-id <id> --k 10` (chậm ~8-15s/query do reranker; đừng bắn burst).
- CD maintenance thủ công: `bin/clm_cd_maintenance.py` (regen graph+DTO+reclassify+reanchor).
- Memory Clau: các file `toolq-*` trong `.claude/.../memory/` ghi chi tiết từng mục.
