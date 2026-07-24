# QSLEEP — PHASED IMPLEMENTATION PLAN (V2)

**Status:** APPROVED SCOPE, hiệu chỉnh theo recon council R1 (HermC plug-verify + OpeC Q-context). Thay thế V1.
**Date:** 2026-06-24 · **Leader:** Clau · **Evidence:** `HERMC_PLUG_VERIFY.md`, `OPEC_Q_CONTEXT.md`

---

## 0. Hiệu chỉnh lớn so với V1 (từ recon)

1. **DB đúng = `librarian.db`** (KHÔNG phải claude-mem.db): `D:\...\21. ToolQ\librarian.db`. `distilled_points` (20 cột, 1477 rows) + `raw_turns` (23 cột, 885 rows) đều ở đây.
2. **Nguồn cluster = Phase 2 `machine_cluster_report` (đã lock)** — KHÔNG tự viết clustering. Output 19 keys, `cluster_id="raw-{ids}-{sha10}"`, field `objects{raw_turns[],distilled_points[],rag_chunks[]}` = chính là **raw_packet** cho Qwen.
3. **Finalize = gọi adjudication THẬT, không tự khai "clean":** `POST /librarian_adjudication` body `{machine_report, qwen3_final}` → `{hallucination_risk, approved_candidates[], rejected_candidates[], improvement_candidates}`. **Deterministic, no-LLM** (`adjudicator_mode="deterministic_librarian_precheck"`).
4. **XƯƠNG SỐNG CHỐNG BỊA:** adjudication validate mọi `source_ids` trong finding Qwen phải ⊆ grounded set (`raw_ids ∪ distilled_point_ids ∪ rag_chunk_ids ∪ vector_chunk_ids` của machine_report). Finding có source_id lạ → `rejected` + `hallucinated_source_id` + `hallucination_risk=high`. ⇒ **QRemer/QDreamer prompt BẮT BUỘC ép Qwen chỉ trích source_ids có sẵn trong machine_report.objects.**
5. **Candidate queue format** (`candidate-queue.1`, file JSONL): 7 whitelist `candidate_type` = reindex/redistill/guardrail/prompt/harness_test/schema_hint/manual_capture_required. Item có `payload{candidate_id,confidence,issue_type,evidence_excerpt,source_ids[],suggested_action}`, `status="pending_review"`.
6. **Hermes (HermC verified):** `provider=custom`, `base_url=http://127.0.0.1:8088/v1`, `model.default=qwen3-coder-30b`, **`--jinja` bắt buộc** (tool_calls template); Qwen chỉ sinh JSON tool_calls, Hermes controller thực thi. ⚠️ set `model.max_tokens` cao (bug max_tokens drop với endpoint non-Anthropic). ⚠️ `hermes cron` có **hard-interrupt 3 phút/lần** → KHÔNG dựa cron cho 1 cụm dài; mỗi cron tick chỉ kick QSleep, loop chạy ngoài cron.

**Giữ nguyên từ V1:** candidate-only (no live DB/Chroma write); loop QRemer→QDreamer1↔QDreamer2 (2 dreamer, finalize gộp QDreamer2); context tier `2k→8k→16k→32k→64k`; skill self-improve chỉ skill-candidate; thủ thư không trong loop.

---

## Luồng dữ liệu thật (V2)

```
QSleep tick (cron/idle)
 -> Phase2 machine_cluster_report(query)  => machine_report{19 keys, objects=raw_packet, grounded source_ids}
 -> lease cluster_id (ledger pending->leased)
 -> QRemer(machine_report.objects)        => candidate.v001 (findings, source_ids ⊆ grounded)
 -> QDreamer1 audit(raw vs candidate)      => audit.v001
 -> QDreamer2 fix/approve                  => candidate.vNNN ... (loop tới audit sạch)
 -> POST /librarian_adjudication{machine_report, qwen3_final=candidate}  => approved/rejected/hallucination_risk
 -> approved -> candidate queue item (candidate-queue.1) -> phase5_candidate_queue/
 -> mark processed; lease release
 -> QWake khi hết cụm/giờ/VRAM/lỗi/stop
```

---

## Phase 0 — Foundation & Contracts
- Root: `D:\...\21. ToolQ\qsleep\`.
- Chốt schema 4 artifact/cụm: `raw_packet.json` (= machine_report.objects snapshot), `candidate.vNNN.json` (qwen3_final shape), `audit.vNNN.json`, `cluster_meta.json` (`latest_candidate/latest_audit/status`).
- **`candidate.json` schema = qwen3_final** mà adjudication nhận: findings[] mỗi cái có `source_ids[]` (⊆ grounded), `subject/point/point_type/confidence/evidence_snippet` (khớp distilled_points để redistill được).
- Ledger: `qsleep_state.json`, `clusters_manifest.jsonl`, `processed_clusters.jsonl`, `cluster_leases/`. `cluster_id` = lấy thẳng từ machine_report (`raw-{ids}-{sha10}`) — đồng bộ Phase 2, không tự hash lại.
- **Gate:** 1 JSON mẫu mỗi loại; chạy thử `POST /librarian_adjudication` với candidate mẫu → không bị reject vì schema/source_id.
- **Risk #1:** source_ids không grounded → reject hàng loạt. Test ngay Phase 0.

## Phase 1 — Local model serving (llama-server + Qwen3)
- `llama-server.exe -m "D:\...\DATA\.MODELS\Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf" --jinja -c <ctx> --host 127.0.0.1 --port 8088 -ngl <N>`.
- Đo VRAM thực chốt `-ngl` + tier khả thi.
- **Gate:** curl `/v1/chat/completions` JSON sạch + 1 tool_call mẫu render đúng (nhờ --jinja); process/VRAM sạch sau tắt.

## Phase 2 — Hermes profile + skill prompts (2 dreamer)
- Profile `qsleep-qwen`: `hermes config set model.provider custom` / `model.base_url http://127.0.0.1:8088/v1` / `model.default qwen3-coder-30b` / `model.api_key not-needed` / `model.max_tokens <cao>` / `model.context_length <=-c>`.
- 3 skill candidate-only, output JSON cố định:
  - `QRemer`: machine_report.objects → candidate findings; **mỗi finding PHẢI gắn source_ids lấy từ objects** (cấm bịa id). 1 round.
  - `QDreamer1`: raw(objects) + candidate → audit table (đánh dấu finding nào thiếu/sai source_id, sai evidence).
  - `QDreamer2`: + audit → approve/deny/fix → `candidate.vNNN+1`; audit sạch thì finalize.
- Q gọi Hermes single-shot: `hermes chat -q "<prompt>" -p qsleep -s <skill> -Q` (subprocess, đọc file in/out theo scope).
- **Gate:** `/reload-skills` nhận đủ; 1 cụm nhỏ ra JSON đúng schema Phase 0; source_ids hợp lệ.

## Phase 3 — QSleep controller + ledger chống trùng
- QSleep: kiểm VRAM/process/idle/lock-file → gọi Phase 2 `machine_cluster_report(query)` lấy machine_report → tạo `run_id`+scope folder → lease `cluster_id` (`pending`→`leased`, TTL).
- Crash/stop/TTL hết → rollback `pending`.
- **Gate:** simulate crash → cụm về `pending`, không trùng/không mất.

## Phase 4 — Loop roles wiring (QRemer → QDreamer1 ↔ QDreamer2)
- Loop tới audit sạch → QDreamer2 finalize → `status=audit_clean`.
- **Stop:** max version (vd v005) / không hội tụ / JSON bẩn / source_id lạ lặp lại / timeout → bail-out + rollback.
- **Gate:** 1 cụm thật trọn vòng; `cluster_meta.json` trỏ đúng latest.

## Phase 5 — QWake (teardown/rollback/cleanup)
- Kill llama-server nếu QSleep start. Đóng job dở. Lease → `pending`.
- **Gate:** không process Qwen mồ côi; ledger nhất quán.

## Phase 6 — Cron + idle/VRAM gating
- `hermes cron create "<sched>" "<kick QSleep>" --profile qsleep` HOẶC Windows scheduled task. ⚠️ cron tick chỉ KICK; loop chạy ngoài cron (tránh 3-phút hard interrupt).
- Gate chạy: idle + đủ VRAM + không lock.

## Phase 7 — Tích hợp adjudication + queue + context-tier benchmark
- candidate `audit_clean` → `POST /librarian_adjudication {machine_report, qwen3_final}` → approved → build queue item `candidate-queue.1` → `phase5_candidate_queue/`.
- Dùng `POST /candidate_queue_preview` (read-only) để verify trước.
- KHÔNG dùng thủ thư trong loop (quota 50/ngày).
- Benchmark leo tier `2k→8k→16k→32k→64k`; chỉ tăng nếu JSON sạch + không timeout + VRAM ok + audit không drift + hallucination_risk thấp.
- **Gate:** candidate qua adjudication không reject vì schema/source_id; queue item đúng format.

## Phase 8 — E2E + guardrails + rollout
- E2E nhiều cụm; đo throughput + hallucination_risk + no double-process.
- Guardrail tổng: candidate-only; skill-candidate không auto-promote; rollback đầy đủ; `manual_apply/guarded_machine` disabled như Q-hardening Phase 7.

---

## Điểm còn TEST sau build
- `llama-server + --jinja + Qwen3-Coder` tool_calls ổn qua Hermes (chưa verify với local Qwen — HermC flag).
- `model.context_length` Hermes với local model (HermC chưa verify).
- `hermes cron` 3-phút interrupt ảnh hưởng kick QSleep thực tế.

## Nguồn
- Idea: `D:\...\1. APP\Q_idea Qwen Loop candidate.txt`
- HermC: `...\.council\tmp_qsleep\HERMC_PLUG_VERIFY.md`
- OpeC: `...\.council\tmp_qsleep\OPEC_Q_CONTEXT.md`

**END QSLEEP_PHASED_PLAN_V2**
