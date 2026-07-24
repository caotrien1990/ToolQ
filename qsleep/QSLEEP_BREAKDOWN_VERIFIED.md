# QSLEEP BREAKDOWN — LEADER VERIFY (Bước 4)

**Date:** 2026-06-24 · **Leader:** Clau · **Verify of:** `QSLEEP_BREAKDOWN.md` (ComC, 30 task)

## Verdict: BREAKDOWN APPROVED với 2 correction + deps resolved

### Corrections (Clau bounded-verify)
1. **P1-T1 model path SAI trong breakdown.** ComC ghi `…\1. APP\.MODELS\…` (KHÔNG tồn tại). Path THẬT (verified, 14GB):
   `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf`
2. **P3-T2 + P7-T1 cluster_report/adjudication = HTTP, KHÔNG import.** Q backend (`clm_librarian_api.py`) expose route:
   - `POST http://127.0.0.1:8082/machine_cluster_report` (handle_machine_cluster_report → build_report)
   - `POST http://127.0.0.1:8082/librarian_adjudication` (adjudicate)
   → controller dùng HTTP client tới [Q:A]=8082; bỏ phương án direct python import.

### Dependencies resolved
- `llama-server.exe`: `D:\…\1. APP\6. Tr_Rawcut_Bot\2. Rawcut\Source\bin\llama-server.exe` (verify `--jinja` ở P1-T3).
- Q API 8082: alive (root 404 = up).
- Model GGUF: present (14GB, Q3_K_M).

### Runtime gates (chỉ verify khi chạy thật — không block thiết kế)
- U3: Qwen3-Coder `--jinja` tool_calls → gate P1-T3 (trước khi viết skill P2).
- U4: Hermes `model.max_tokens` bug → set 8192 + monitor truncation ở P2 gate.

### Phân công build (Anh chốt: Clau + ComC)
- **ComC sandbox = [A] dir** → ComC SINH code vào `[A]\.council\tmp_qsleep\build\` → **Clau ghi sang [Q:P]\qsleep\** qua [A] write_new_file (session `qsleep-plan-v2-06240019`).
- Clau: P0-T4 (adjudication smoke), P2-T1→T4 (Hermes profile + 3 skill prompt), P7-T2/T3 (queue + preview) — phần contract/skill/Q-API.
- ComC: 24 task Python controller/test (P0-T1/T2/T3, P1, P3, P4, P5, P6, P7-T1/T4/T5, P8).

### Thứ tự build (critical path, P1∥P2 sau P0)
Phase 0 → (Phase 1 ∥ Phase 2) → Phase 3 → Phase 4 → Phase 5 → Phase 6 → Phase 7 → Phase 8.

**Green-light:** bắt đầu Phase 0.
**END VERIFY**
