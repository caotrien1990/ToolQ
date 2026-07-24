# DEVINE C8 — Outlier Review Packet (cho Anh duyet)
> 2026-07-02T08:16:54.927177
> Anh review cac vung bien de duyet G7_MANUAL_REVIEW (harness_outlier_review + signal_threshold_review).

## A. semantic_verified cham nguong (0.70-0.75) - co bi inflate khong?
(15 rows)
- [0.72] clau-mem/librarian | Codo cũng đã validate pass source + cache. Chỉ còn bước runtime: mở thread Codex mới hoặc restart Codex Deskto
- [0.72] mcp-config | Limit/ToS:** nếu CommandCode không cung cấp API key, dùng CLI như API nội bộ có thể nằm vùng xám tùy điều khoả
- [0.72] clau-mem/librarian | Hiện corpus Codo vừa tạo chủ yếu lấy từ observations đã có, mà DB hiện phần lớn là `claude`. Codex Desktop chư
- [0.72] workflow-loop-guardrails | Nếu có các field này, thủ thư có thể vừa trả lời “đã làm gì”, vừa biết “cái gì còn đúng”, “cái gì đã cũ”, “khi
- [0.72] mcp-config | Claude không nên hỏi memory mọi lúc. Nên query khi có trigger:
- [0.72] workflow-loop-guardrails | `2_Data` là knowledge cho CA học nhanh để làm project sau**, không phải output project. Ví dụ: README tổ chức 
- [0.72] workflow-loop-guardrails | `1_History` là file tạm / trung gian / log / round artifact không còn cần đọc tới**, sinh ra trong quá trình w
- [0.72] workflow-loop-guardrails | Mục tiêu: verify/cross-audit/fix bản breakdown đã draft
- [0.72] workflow-loop-guardrails | vai trò: UI/UX prompt discipline, schema/guardrail detail, practical breakdown
- [0.72] workflow-loop-guardrails | Codo nhận sai, Anh. Codo sẽ quay lại đọc đúng loop build devine plan 5 round: prompt round, scoring, scoreboar
- [0.72] workflow-loop-guardrails | Rõ Anh. Codo tiếp tục từ trạng thái hiện tại: retry `comc2` Round 1 trước để đủ 3 worker, sau đó chạy Round 2-
- [0.72] [A]/council | Rõ Anh. Codo sẽ chạy hai nhánh song song: một nhánh direct ComC CLI `MiniMax-M3-FREE` để draft artifact bằng q
- [0.72] workflow-loop-guardrails | Codo chốt project breakdown plan cho Anh. Em sẽ cập nhật trạng thái project done: output đã nằm ở `4_Output`, 
- [0.72] workflow-loop-guardrails | Codo sẽ bàn đúng hướng trước, chưa dispatch ComC hay tạo file. Vì đây là việc chạm vào council/[A], em nạp cor
- [0.72] [A]/council | Codo tiến hành. Em sẽ tạo project room riêng cả trong `D:\BR` và `[A]\.council`, stage prompt/context trong `[

## B. needs_review bien tren (0.60-0.70) - co nen promote?
(15 rows)
- [0.68] workflow-loop-guardrails | Ví dụ: skill, workflow, edge cases, scoring method, cleanup/timeline conventions, reusable templates
- [0.68] workflow-loop-guardrails | Rõ Anh. Codo sẽ chỉ chốt cập nhật workflow + ghi nguyên nhân đã biết vào ledger, kiểm nhanh OpeC report có kịp
- [0.68] workflow-loop-guardrails | Anh đúng, Codo nhận lỗi. Broker one-shot không có context thì mọi dispatch phải đưa đủ full path + prompt/inpu
- [0.68] workflow-loop-guardrails | Codo sẽ lập kế hoạch chạy `loop_feedback_plan`, chưa dispatch worker trong Plan Mode. Em đọc lại draft + ledge
- [0.68] [A]/council | Đọc các điểm RCA + chạy 1 test read-only quyết định để phân biệt nguyên nhân
- [0.68] [A]/council | Tool-name nhiều token** (R102 category discovery) → **CHƯA** (đã hoãn
- [0.68] workflow-loop-guardrails | Lúc nãy** Codo chạy ở **Codex.exe (app riêng)** — ô input nhận Enter = gửi, nên synthetic Ctrl+V + Enter của t
- [0.68] mcp-config | Cline CLI vừa cài → clin thành member thứ 5. Trước tiên dò lệnh + cách set model (deepseek-4-flash):
- [0.68] frontend/design | Ope vẫn đang research nguồn quota (background `b37vcqezc`). Chờ Ope xong → tôi gộp tất cả (token/quota/%-còn-l
- [0.68] frontend/design | Tôi sẽ đưa yêu cầu này vào spec dashboard cho Codo cùng lúc với token/quota/context (bỏ STATE panel, poll 30s
- [0.68] frontend/design | Codo MSG-015 xong (CORE_RULE đã có transport-guidance line 32 ✓). Đọc RES-015:
- [0.68] [A]/council | Anh, Clau (council leader) đây. Xử lý 2 việc: **dừng ope** + **giao codo tổng hợp báo cáo theo session ID**. T
- [0.68] [A]/council | codo "no working"** → có thể `metrics_codo.json` chưa được lật sang `working` (Clau dispatch codex nhưng chưa 
- [0.68] workflow-loop-guardrails | Query default**: chỉ load `global/policy` + 1 slice mục tiêu (`project/a` HOẶC `project/rawcut`); tối đa 3 cor
- [0.68] [A]/council | EXECUTE — nhiều phần. Anh giao: fix #1/#2, thêm lại **reasoning panel** mỗi agent, điều tra clauC-worker tự dừ

## C. quarantine bien (0.30-0.40) - co bi oan?
(12 rows)
- [0.35] [A]/council | | **HermC** | Web/external research | Không cần cho task này |
- [0.35] workflow-loop-guardrails | Còn vài field nên thêm để session mới thật sự “khôn” hơn, Anh:
- [0.35] mcp-config | Hiện Codo đã thêm được một phần:
- [0.35] [A]/council | ĐÃ NẮM CONTEXT, ĐỢI CHỈ THỊ, Anh
- [0.35] frontend/design | Codo clarify lại việc cần làm:
- [0.35] [A]/council | `comc2_Round1.md`: chưa có, lỗi do CommandCode server transient down
- [0.35] workflow-loop-guardrails | Mọi dispatch broker**, không chỉ helper, đều phải:
- [0.35] workflow-loop-guardrails | Không dùng “current loop”, “failed dispatch”, “existing artifact”
- [0.35] workflow-loop-guardrails | Không dựa vào context chat trước
- [0.35] [A]/council | Tool cần biết output chuẩn:
- [0.35] [A]/council | Theo report ClauC, đã cập nhật:
- [0.35] workflow-loop-guardrails | File tổng hợp draft sau 5 round là:

## Quyet dinh cua Anh
- [ ] Threshold 0.70/0.40 hop ly? (signal_threshold_review)
- [ ] Cac outlier tren co verdict dung? (harness_outlier_review)
- Neu OK: bao Clau ghi evidence harness_outlier_review + signal_threshold_review = PASS -> C8 PASS.