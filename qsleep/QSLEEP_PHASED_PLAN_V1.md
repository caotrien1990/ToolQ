# QSLEEP — PHASED IMPLEMENTATION PLAN (V1)

**Status:** APPROVED SCOPE — chưa execute. Greenfield (xác nhận: QSleep ở ideation, `FINAL_PLAN_SEAL.md` = "not implemented"; "task 0" thuộc Q-hardening, không liên quan).
**Date:** 2026-06-23
**Author:** Clau (council leader) · recon: OpeC R1
**Deliverable type:** phased plan chi tiết để Codo/worker execute sau.

---

## 0. Bối cảnh & nguyên tắc

**Mục tiêu:** Pipeline offline tự cải tiến memory. Khi PC rảnh, Qwen3 local (qua Hermes CLI bridge) đọc cụm `raw_turns`, sinh candidate đã audit, đẩy vào hàng đợi adjudication đã lock. Q = controller/state-machine. Mọi output là **candidate-only** — KHÔNG write live DB/Chroma.

**Decisions đã chốt (Anh, 2026-06-23):**
- Loop chỉ có **QRemer → QDreamer1 ↔ QDreamer2** (bỏ QDreamer3; finalize gộp vào QDreamer2 khi audit sạch).
- Context tier bảo thủ: `2k → 8k → 16k → 32k → 64k` (không dùng 32k→256k của idea gốc).

**Nền có sẵn (OpeC verified):**
- [Q:P] = `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ` (claude-mem.db: `raw_turns/vector_chunks/rag_chunks/distilled_points`; librarian.db; chroma).
- Qwen3-Coder-30B GGUF: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf` (locked over Gemma, Phase 3).
- Hermes CLI research PASS: `...\21. ToolQ\staging\q-hardening\qsleep_idea\HERMC1_HERMES_LOCAL_MODEL_SKILL_RESEARCH.md`.
- Q-hardening Phase 2 (machine_cluster_report) → Phase 4 (librarian adjudication) → Phase 5 (candidate queue) → Phase 7 (rollout report_only/queue_only) đã LOCK candidate-only.

**Nguyên tắc tích hợp:** QSleep KHÔNG thay Phase 2-7. Nó là lớp loop chèn giữa: `Phase2 cluster report → QSleep loop → Phase4 adjudication queue`.

**Guardrails xuyên suốt:** candidate-only; skill self-improve chỉ ghi skill-candidate (không auto-promote canonical); KHÔNG dùng thủ thư trong loop (quota 50/ngày), chỉ adjudication hiếm; mọi cụm dở rollback `pending`.

---

## Phase 0 — Foundation & Contracts
**Mục tiêu:** khóa schema + path + ledger trước khi code logic.
- Root mới: `D:\...\21. ToolQ\qsleep\` (tách khỏi `staging\q-hardening`).
- Schema 4 artifact/cụm: `raw_packet.json`, `candidate.vNNN.json`, `audit.vNNN.json`, `cluster_meta.json` (pointer `latest_candidate / latest_audit / status`).
- **Candidate schema = khớp bảng `distilled_points`** để Phase 4 adjudication nuốt được → MUST verify với code Phase 4 thật.
- Ledger: `qsleep_state.json`, `clusters_manifest.jsonl`, `processed_clusters.jsonl`, `cluster_leases/`. `cluster_id = sha256(raw_ids + schema_version + token_budget)`.
- **Gate:** doc schema + 1 JSON hợp lệ mỗi loại; review khớp `distilled_points`.
- **Risk:** candidate lệch schema Phase 4 → reject hàng loạt. Chốt ngay Phase 0.

## Phase 1 — Local model serving (llama-server + Qwen3)
**Mục tiêu:** endpoint OpenAI-compatible ổn định, tool-calling đúng.
- `llama-server.exe -m <Qwen3-Coder-30B...Q3_K_M.gguf> --jinja -c <ctx> --host 127.0.0.1 --port 8088 -ngl <N>`.
- `--jinja` BẮT BUỘC (chat template/tool-calling local Qwen).
- Đo VRAM thực để chốt `-ngl` + tier khả thi.
- **Gate:** curl `/v1/chat/completions` JSON sạch + 1 tool-call mẫu pass; process/VRAM sạch sau tắt.

## Phase 2 — Hermes profile + skill prompts (2 dreamer)
**Mục tiêu:** Hermes làm bridge; Qwen không tự gọi tool.
- Profile `qsleep-qwen`: `provider: custom`, `base_url: http://127.0.0.1:8088/v1`, `api_key: not-needed`, `context_length` = `-c` (lưu ý: chỉ metadata request; context thật do `-c`).
- 3 skill prompt, candidate-only, output schema cố định:
  - `QRemer`: raw cluster → candidate (1 round, không 5).
  - `QDreamer1`: raw + candidate → audit table.
  - `QDreamer2`: raw + candidate + audit → approve/deny/fix → `candidate.vNNN+1`; khi audit sạch thì **finalize luôn** (không tách finalizer).
- Skill self-improve → chỉ skill-candidate.
- **Gate:** `/reload-skills` nhận đủ skill; 1 cụm nhỏ ra JSON đúng schema Phase 0.

## Phase 3 — QSleep controller + ledger chống trùng
**Mục tiêu:** state-machine + lease cơ học (không mất/không trùng cụm).
- Nguồn cluster = TÁI DÙNG output Phase 2 machine_cluster_report đã lock (không tự viết clustering mới).
- QSleep: kiểm VRAM/process/idle/lock-file → tạo `run_id` + scope folder → lease cluster (`pending`→`leased`, có TTL).
- Crash/stop/TTL hết → cụm rollback `pending`.
- **Gate:** simulate crash giữa chừng → cụm về `pending`, không trùng, không mất.

## Phase 4 — Loop roles wiring (QRemer → QDreamer1 ↔ QDreamer2)
**Mục tiêu:** vòng audit-fix hội tụ.
- QRemer → `candidate.v001` → QDreamer1 audit → còn fix point → QDreamer2 → `candidate.v002` → QDreamer1 … → audit sạch → QDreamer2 finalize → `status=audit_clean`.
- **Stop condition:** max version (vd v005) / audit không hội tụ / JSON bẩn / timeout → bail-out + lease rollback.
- **Gate:** 1 cụm thật chạy trọn vòng; `cluster_meta.json` trỏ đúng latest.

## Phase 5 — QWake (teardown / rollback / cleanup)
- User gọi hoặc tự kích khi: hết rawdata / hết giờ / thiếu VRAM / lỗi / user stop.
- Kill llama-server NẾU QSleep là bên start. Đóng job dở theo policy. Cụm leased → `pending`.
- **Gate:** sau QWake không còn process Qwen mồ côi; ledger nhất quán.

## Phase 6 — Cron + idle/VRAM gating
- `hermes cron` hoặc Windows scheduled task gọi QSleep theo lịch PC-idle.
- Gate chạy: idle + đủ VRAM + không lock.
- **Gate:** cron kích đúng; không chạy khi PC bận.

## Phase 7 — Tích hợp Q pipeline đã lock + context-tier benchmark
- Candidate `audit_clean` → đẩy vào Phase 4 librarian adjudication queue (candidate-only, report_only/queue_only như Phase 7 Q-hardening).
- KHÔNG dùng thủ thư trong loop (quota 50/ngày) — chỉ adjudication hiếm.
- Benchmark leo tier `2k→8k→16k→32k→64k`; chỉ tăng nếu JSON sạch + không timeout + VRAM trong ngưỡng + audit không drift.
- **Gate:** candidate vào queue đúng; adjudication không reject vì schema.

## Phase 8 — E2E + guardrails + rollout
- E2E nhiều cụm liên tiếp; đo throughput/độ sạch; no double-process.
- Guardrail tổng: candidate-only; skill-candidate không auto-promote; rollback đầy đủ.
- Rollout từng nấc (giữ `manual_apply/guarded_machine` disabled như Q-hardening).

---

## Điểm còn phải TEST sau khi build (từ idea V1, giữ nguyên)
- `llama-server + --jinja + Qwen3-Coder` tool-calling ổn qua Hermes không.
- Hermes cron trên máy Anh chạy profile `qsleep-qwen` ổn không.
- `context_length` Hermes chỉ là metadata; context thật phụ thuộc `llama-server -c`.

## Nguồn
- Idea: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\Q_idea Qwen Loop candidate.txt`
- Recon: `...\8. ToolA\project-orchestrator\.council\tmp_qsleep\OPEC_QSLEEP_RECON.md`
- Research: `...\21. ToolQ\staging\q-hardening\qsleep_idea\HERMC1_HERMES_LOCAL_MODEL_SKILL_RESEARCH.md`

**END QSLEEP_PHASED_PLAN_V1**
