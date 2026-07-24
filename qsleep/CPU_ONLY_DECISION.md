# QSleep — Quyết định CPU-only (Anh chốt 2026-06-24)

## Bối cảnh
- `llama-server.exe` sẵn có (`…\6. Tr_Rawcut_Bot\2. Rawcut\Source\bin\`) là **build CPU-only**: chỉ `ggml-cpu-*.dll` + `ggml-rpc.dll`, KHÔNG `ggml-cuda.dll`. Không có build CUDA nào trên máy.
- Test thật: model Qwen3-Coder-30B Q3_K_M load OK, `--jinja` tool_calls **PASS** — chạy hoàn toàn trên CPU (CPU_Mapped 14GB, KV/compute CPU). VRAM không đổi (1946 MiB).
- GPU: RTX 5070 Ti 16GB (Blackwell) — cần build CUDA 12 mới, chưa có.

## Quyết định: TIẾP TỤC CPU-ONLY
Lý do: QSleep chạy offline khi PC idle → CPU chấp nhận được; MoE A3B chỉ 3B active/token, CPU 28 threads tải được.

## Ảnh hưởng kiến trúc (BẮT BUỘC áp dụng các phase sau)
1. **Gating Phase 3 (`qsleep_core.gate_all`) + Phase 6: đổi VRAM-gate → RAM/idle-gate.** Bỏ điều kiện nvidia-smi VRAM free; thay bằng: PC idle ≥ ngưỡng + RAM free đủ (model mmap ~14GB) + CPU load thấp + không lock. VRAM check thành optional/no-op.
2. **`measure_vram.py` (P1-T2): không bắt buộc.** Thay bằng quan sát RAM 1 lần; giữ script cho tương lai GPU.
3. **Context tier khẩn trọng: 2k→8k** (prompt-processing CPU chậm ở tier cao; 32k/64k để dành khi có GPU).
4. **GPU swap sau:** chỉ cần đổi env `LLAMA_EXE` sang build CUDA + set `-ngl` cao; logic không đổi.

## Phase 1 status
- P1-T1 server start/health: PASS (CPU). Script `bin/start_llama.bat` (đổi -ngl/exe khi có GPU).
- P1-T3 jinja tool_calls: **PASS**.
- P1-T2 VRAM: N/A (CPU) — RAM-based thay thế ở Phase 3.
- P1-T4 process_guard: built.

**END CPU_ONLY_DECISION**
