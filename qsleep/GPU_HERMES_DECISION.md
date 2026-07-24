# QSleep — Quyết định GPU + Hermes 64K (Anh chốt 2026-06-24, SUPERSEDES CPU_ONLY)

## Lý do đổi
CPU + Hermes không khả thi: **Hermes Agent ép context ≥ 64.000 tokens**; trên CPU, 64K prompt-processing quá chậm. → Anh chốt **chuyển GPU** + giữ **Hermes 64K**.

## Hành động
- **HermC1 tải + cài** llama.cpp CUDA build (Blackwell sm_120, CUDA 12.8+) → `D:\...\DATA\.MODELS\llama_cuda\` (binary + cudart). Đang chạy.
- **Kill llama-server CPU (port 8088, -c 4096) trước khi start bản CUDA.**

## Đảo lại các lựa chọn thời CPU (BẮT BUỘC áp dụng)
1. **Gating VRAM quan hệ lại:** `qsleep_core.gate_all` + Phase 6 phải check VRAM (nvidia-smi) lại — ComC đã build RAM-only (CPU era) → **cần patch thêm VRAM check**. Giữ luôn idle + lock.
2. **Context = 64K cố định (Hermes floor):** bỏ tier-ramp 2k→32k. llama-server `-c 65536`.
3. **VRAM 16GB < model 14GB + KV 64K ~6GB = 20GB** → KHÔNG full offload. Tune `-ngl` partial (phần model GPU, phần CPU) HOẶC KV trên CPU (`--no-kv-offload`) — chọn cấu hình fit + nhanh nhất khi có CUDA build. GPU tăng tốc prompt-processing dù offload một phần.

## Skill: KHÔNG cần register Hermes registry
- `hermes skills install` chỉ nhận registry-id/URL, không nhận local dir tiện. → **Bỏ qua register.**
- Vòng lặp (Phase 4 loop_orchestrator) **đọc skill .md từ `[Q:P]\qsleep\skills\` rồi inline vào prompt `-q`**: `hermes chat -q "<skill_body + task + paths>" -p qsleep -Q -t file`. Self-contained one-shot, không phụ thuộc registry.
- Test inline trước (bmsqg8mio) fail CHỈ vì context 4096<64K — không phải lỗi skill. 64K sẽ chạy.

## Giữ nguyên
- Hermes profile `qsleep` đã configured (provider=custom, base_url :8088/v1, model=Qwen3-Coder-30B...gguf, max_tokens 8192).
- 3 skill .md là prompt template (đã ở [Q:P]\skills\).
- Contract: candidate_only=true + findings source_ids ⊆ grounded; finalize qua /librarian_adjudication.

**END GPU_HERMES_DECISION**
