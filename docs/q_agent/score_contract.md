# Score contract — ToolQ ask path (S01)

**Nhà duy nhất (single home) của hợp đồng thang điểm.** Mọi producer mới phải khai
thang của nó trong cùng đợt/commit với code. Không sprint nào tự định nghĩa
fallback riêng. Mọi trích dẫn file:line trong doc này được đọc tươi (verify
fresh) tại pin thi hành: repo HEAD `0ccf5520a61808a00a176616e55670f33ac53485`,
Stage-2 plan v26 (SHA-256
`9bcab65f6f0335ccf98a131f7d2ab647741d6c99d535712e7743e228866492ad`).
Trích dẫn đọc tại pin khác phải re-verify trước khi dùng.

**Trạng thái:** S01 land (Wave A, Stage 3). Doc-only — không đổi behavior.
Flag: không. Các mục (6)–(10) là late-fill slots (xem §6–§10 + luật late-fill
cuối doc). Mục (4) đã định nghĩa đầy đủ, số đo chờ probe (o).

**Cập nhật chéo doc P0 §6 — KHÔNG THỰC HIỆN (STOP: nội dung không khớp, đã leo thang).**
Plan S01 nêu "kèm cập nhật doc P0 §6 trong cùng đợt" với filename resolve tại
Step 0 từ handover M-7, không giả định. ĐÍNH CHÍNH (G3b Wave A, §2.5): target
ĐỊNH VỊ ĐƯỢC — `41. CLAUDELTNAI\CODO_PACKAGE_UI_PROVIDER_20261115\design-decision-v35.md`
(cây lồng `5. VIBE APP\1. APP\41. CLAUDELTNAI`, 3444 dòng, SHA `B36D47AC…`),
cùng hồ sơ handover M-7 (`BATCHC_REWORK2_M5_M7_20261116.md`,
`BATCHC_REWORK_B13_M1-M7_20261116.md`) — nhưng NỘI DUNG KHÔNG KHỚP: §6
(L1989–2048) là triển khai/migration/rollback, KHÔNG có score contract, KHÔNG
có thang điểm; phạm vi M-7 là khoảng trống test + danh sách rollback §6.
Theo luật STOP của plan (STOP bao cả mismatch nội dung), cập nhật chéo KHÔNG
được thực hiện và mismatch được ghi rõ tại đây; tiền đề của plan (doc v35
"mang score contract") là SAI. Kết quả NOT-PERFORMED giữ nguyên, trên cơ sở
mismatch (không phải "không định vị được" như ghi trước đây). Mục này giữ
trạng thái OPEN chờ disposition của coordinator/parent về khiếm khuyết tiền đề;
im lặng ở đây KHÔNG nghĩa là đã xong.

---

## 1. Thang điểm từng field + hàm chuẩn hóa đường cache + gate-delta + P0 surface pin

### 1.1 Xương sống: một field, một thang, một ý nghĩa

| Field | Thang | Ý nghĩa |
|---|---|---|
| `score` | [0,1] đã chuẩn hóa | Bằng chứng kênh tốt nhất. Ngoại lệ DUY NHẤT có ghi rõ: đường cache — `score` = rank position map về [0,1] (xem §1.3), KHÔNG phải bằng chứng kênh. |
| `rrf_score` | Giá trị fusion theo rank | Chỉ dùng để sắp xếp. KHÔNG BAO GIỜ so với ngưỡng tuyệt đối. |
| `ranking_score` | Thang cộng, KHÔNG bị chặn trên | Output cuối của finalizer; thành phần đầu của total-order key mà merge sort theo. KHÔNG BAO GIỜ so với ngưỡng tuyệt đối. |
| `online_rerank_score` | [0,1] trên cả hai đường cache/online | Không bao giờ là số thô 1..N. Boundary thuộc S05. |

Quy tắc presence (định nghĩa duy nhất, dùng chung với §2 và S09): MISSING →
`FALLBACK_SCORE` (§2); ZERO (0.0) → giữ 0.0; NEGATIVE → giữ nguyên (bằng
chứng chống). Presence = key `score` có mặt VÀ giá trị là số HỮU HẠN
(int/float hữu hạn, kể cả 0.0 và âm); None / không-phải-số / thiếu key /
không hữu hạn (NaN/inf) = absent.

Gate đọc `score` đã chuẩn hóa [0,1] với GIÁ TRỊ HIỆU DỤNG của ngưỡng — KHÔNG
đọc `ranking_score` (O-18). Code gate: `evaluate_hit_gate` tại
`bin/clm_librarian_api.py:1901-1922` (lấy max `score`, so với
`WEAK_HIT_SCORE_THRESHOLD`; list rỗng → `no_hits`, không pass).

### 1.2 Giá trị hiệu dụng của ngưỡng (import-time binding, DNC-5)

- Default code 0.35: `WEAK_HIT_SCORE_THRESHOLD =
  float(os.environ.get("CLM_LIBRARIAN_WEAK_HIT_SCORE_THRESHOLD", "0.35"))`
  tại `bin/clm_lib/config.py:23`, đọc tại lúc import nếu env set.
- Giá trị hiệu dụng là giá trị CỦA PROCESS import `bin/clm_lib/config.py`;
  process khác nhau import tại thời điểm env khác nhau có giá trị hiệu dụng
  khác nhau. Step 0 ghi rõ process nào (tên + PID + thời điểm import) mang
  giá trị hiệu dụng dùng cho bench.
- Thời điểm import xác định bằng spawn timestamp của process (PID + thời điểm
  spawn trong Step-0 record). Env đổi TRONG cửa sổ spawn-tới-import → giá trị
  tại import KHÔNG kết luận được từ spawn timestamp → STOP + điều tra.
  Cửa sổ TỐI ĐA bằng giá trị lớn nhất của thời gian khởi động đo qua MỌI lần
  chạy đo trên cùng process + cùng môi trường, cộng margin đã ghi; một lần đo
  duy nhất KHÔNG đủ, PHẢI đo lặp.
- Timestamp import PHẢI ghi trong run log cho MỌI lần chạy; lần chạy thiếu
  timestamp import → STOP + điều tra, spawn timestamp KHÔNG dùng làm proxy.
  Step 0 ghi lịch sử thay đổi env (giá trị tại spawn + mọi lần đổi sau spawn
  kèm thời điểm + giá trị mới); đọc biến mà không có lịch sử → KHÔNG kết luận
  → STOP + điều tra. Không có nguồn quan sát nào khác được chấp nhận.
- Verifier xác minh tại điểm import bằng đọc code điểm import + đối chiếu
  spawn timestamp với timestamp trong run record; lệch → KHÔNG kết luận →
  STOP + điều tra. Xác nhận bổ sung = timestamp process trong Windows Event
  Log khớp spawn timestamp (chỉ xác nhận tính nhất quán, không phải nguồn
  thay thế); không có xác nhận bổ sung → ghi rõ + G3b review quyết.
- Env đổi KHÔNG đổi giá trị hiệu dụng của process đang chạy; đo lại đòi
  restart process đó; re-import trong cùng process KHÔNG đổi giá trị hiệu
  dụng. Giá trị mới ghi lại vào Step-0 record + G3b review. Mọi nơi nêu
  "0.35" trong hợp đồng này đều nghĩa là giá trị hiệu dụng, không phải
  literal bắt buộc khi env đã set. DNC-5: không đổi operating point.
- Giá trị hiệu dụng cho mẫu probe (m) đóng băng: **0.35** (ghi trong run
  headers của cả hai lần re-collection với sparse; env
  `CLM_LIBRARIAN_WEAK_HIT_SCORE_THRESHOLD` unset trong process PS tươi đo
  tại S01 Step 0, phù hợp default code).

### 1.3 Thang từng producer (đọc tươi từ code)

| Producer (channel) | Builder + emit site | Thang theo code |
|---|---|---|
| schema | `schema_hint_fast_path`, `bin/clm_librarian_api.py:1609-1614` qua `row_to_hit` (`:1626-1630`, `"score": round(float(score), 4)`); hằng số `bin/clm_lib/config.py:32-35` (base 0.65, term +0.08, tools +0.12, payload +0.08) | [0.65, 1.0], luôn present, hữu hạn. `score = min(1.0, 0.65 + 0.08*len(matched))` + bonus, mỗi bước `min(1.0, …)`. Chỉ nhánh raw (`bin/clm_lib/routes_read.py:739-743`). |
| fts | `fts_query`, `bin/clm_librarian_api.py:1246-1248`; `lexical_score` (`:1296-1323`) | (0, 1], luôn present, hữu hạn. `lexical_score` trả [0,1] (`round(min(score, 1.0), 4)`), 0.0 khi không khớp; caller chỉ emit khi `score > 0`. |
| hash_vector | `vector_query`, `bin/clm_librarian_api.py:1405-1410` | ≥ `VECTOR_SCORE_MIN` (default 0.12, `bin/clm_lib/config.py:29`, env đọc tại import), không chặn trên, luôn present. `score = float(dot)`, ×1.35 khi angry-mood match; chỉ giữ khi `score >= VECTOR_SCORE_MIN`. 0.0/âm chỉ tới được nếu env `VECTOR_SCORE_MIN` ≤ 0. |
| semantic | `semantic_search`, `bin/clm_semantic_embed.py:1426-1559` (clip [-1,1] + round 4: matrix `:1530`/`:1539`, row-loop `:1550`/`:1552`); rebuild tại `_semantic_hits`, `bin/clm_lib/routes_read.py:1518-1534` (`"score": float(sem_row["score"])` tại `:1521`, không filter, không `chunk_id`); guard hữu hạn `_as_unit_vec` (`bin/clm_semantic_embed.py:541-546`) | [-1, 1], luôn present, hữu hạn. KHÔNG có floor/threshold. Âm và 0.0 đều tới được (top-k theo score desc; tập toàn âm vẫn emit âm). |
| sparse | `sparse_query`, `bin/clm_lib/sparse.py:233-258`, emit inline tại `:254` (`"score": float(score)`) | Thang không chặn, dấu không bị ràng buộc bởi code, luôn present. Tổng float từ `_rank`; không rounding, không threshold, không `row_to_hit`, không floor gate tương tự `VECTOR_SCORE_MIN`. Min quan sát được tới từ top-50 selection (chỉ 50 hit sparse tốt nhất mỗi call tới fuse) — ghi chú của probe (m). |

Fuse: `_rrf_fuse` gọi tại `bin/clm_lib/routes_read.py:908-916` (k=60, qua
`clm_lib/embed.py`); per-list sort tại `bin/clm_semantic_embed.py:1604`
(`float(h.get("score", 0))`); `rrf_score` gán tại `:1620`; score surfaced =
best original (`:1623-1629`, fallback scaled-RRF khi best orig ≤ 0).
Trọng số kênh: `channel_weights` tại `bin/clm_lib/routes_read.py:717-723`
(schema 1.15, fts 1.0, hash_vector 0.9, semantic 1.0, sparse 0.9).

Finalizer: `_finalize_hit_ranking` tại `bin/clm_lib/routes_read.py:1644-1714`.
`ranking_score` = `rrf_score` + `online_rerank_score` (nếu có) + 0.018×số
phrase khớp + 0.006×số identifier khớp + `0.015/rerank_rank` (dead term,
guard `:1686`, đọc `:1677` — DNC-6, KHÔNG xóa) + recency boost tối đa 0.02
(`CLM_RECENCY_BOOST`, half-life 30 ngày); gán tại `:1706`; sort key
(`ranking_score`, `rrf_score`, `priority`) desc tại `:1707-1714`, chưa có
`chunk_id` (S07 owns total-order key).

`online_rerank_score` được gán tại `bin/clm_lib/routes_read.py:1241`
(`round(float(_sc), 6)`) từ output của reranker; finalizer cộng nó như tín
hiệu [0,1] (`bin/clm_lib/routes_read.py:1679-1683`, comment "(0..1)").
Hợp đồng này ghim [0,1] cho field này trên cả hai đường; việc verify
boundary thuộc S05 (sweep định vị boundary function tại Step 0 của S05).

### 1.4 Hàm chuẩn hóa đường cache (min-max) — định nghĩa duy nhất

Áp dụng cho score rank-derived của cache list
(`float(_total - pos)` tại `bin/clm_lib/routes_read.py:1165`, branch
`cache_full` tại `:1154-1168`; comment uniformity `:1155-1158` — S08(d) sửa
comment này sau chuẩn hóa):

- `normalized = (x - min) / (max - min)` trên các giá trị của list cache
  ĐÃ EMIT (population = giá trị quan sát được của list emit, KHÔNG phải
  khoảng lý thuyết [1, `_total`]).
- Suy biến min == max (gồm list 1 item — reachable tại
  `bin/clm_lib/routes_read.py:1154-1168`) → **0.5** (midpoint, không thông
  tin rank; KHÔNG 0.0/1.0).
- List n < 3 mang CẢNH BÁO instability trong hợp đồng này + gate-delta báo
  cáo (xem §1.5).
- List RỖNG → giá trị báo cáo 0.0 + ghi rõ list rỗng trong run record. 0.0
  là giá trị CHẨN ĐOÁN ghi vào run record, KHÔNG phải score: không chảy vào
  gate, không tạo hit giả. Gate nhận list rỗng → refuse-or-hedge + ghi rõ
  list rỗng; gate KHÔNG pass trên list rỗng, KHÔNG tạo hit, KHÔNG suy score
  từ list rỗng; không dùng 0.5, không cảnh báo thay cho giá trị.
- Ý nghĩa ghi rõ: score đường cache = vị trí rank map về [0,1], KHÔNG phải
  bằng chứng kênh — ngoại lệ có ghi rõ, có giới hạn, CHỈ cho đường cache.

### 1.5 Gate-delta báo cáo (S08(a))

Hàm chuẩn hóa đổi gate outcome, nên so order-only là KHÔNG đủ. Khi S08 land,
gate pass-rate delta (đường cache cold vs warm) PHẢI được báo cáo; delta nằm
trong tolerance ghi tại S08 Step 0 TRƯỚC khi test chạy, G3b review.
List n < 3 → cảnh báo instability ghi + gate-delta báo cáo (cùng cổng).

### 1.6 P0 surface pin (nhà của pin là doc này)

Contract gốc là docstring trong `rrf_fuse` tại
`bin/clm_semantic_embed.py:1584-1587` (đọc tươi):

> P0 surface (2026-07-14): RRF raw values (~1/(k+rank) ≈ 0.016) used to
> overwrite lexical/vector scores and trip WEAK_HIT_SCORE_THRESHOLD (0.35)
> even for usable dialog. Keep RRF for *ordering* only; surface the best
> original list score as `score` so /query gate matches /pre_search scale.

Pin: RRF chỉ dùng để sắp xếp; `score` surfaced là best original list score
để gate của /query khớp thang của /pre_search. KHÔNG có test nào ghim
behavior 0.016/surface (sweep probe (k): `tests/test_rrf_fuse.py` chỉ assert
ordering) — doc này là nhà của pin; S09 chịu trách nhiệm backstop bằng test
mới (FLAG-(k)-2). S09 chỉ thay fallback scaled-RRF bằng `FALLBACK_SCORE` cho
nhánh missing/≤0; best-original surfacing cho hit present-positive PHẢI giữ.

---

## 2. FALLBACK_SCORE — định nghĩa duy nhất, PER-LIST

### 2.1 Định nghĩa

`FALLBACK_SCORE` của mỗi FUSE-INPUT LIST (mỗi list trong `hit_lists` đưa vào
`_rrf_fuse`) = minimum trên các score present KHÔNG ÂM của list đó trong mẫu
observed values RIÊNG THEO LIST của bảng probe (m) (lược đồ producer × shape
× list — mỗi fuse-input list một mẫu riêng). Missing → list minimum, không 0.
KHÔNG min toàn cục: min toàn cục gồm số âm sẽ gán điểm âm cho hit missing, và
min toàn cục trên nhiều list phá hướng per-list. Score âm bị loại khỏi phép
lấy min của từng list. Không sprint nào tự định nghĩa fallback riêng.

Quy tắc nhánh: expansion BẬT mặc định (`CLM_QUERY_EXPAND`, default True tại
`bin/clm_lib/routes_read.py:698-705`); `build_search_branches` tại
`bin/clm_query_expand.py:78-92` trả nhánh raw duy nhất khi không có expansion
terms, raw + `domain_expansion` (weight 0.25) khi có terms; vòng lặp channel
chạy THEO NHÁNH (`bin/clm_lib/routes_read.py:725`); schema fast path CHỈ
nhánh raw (`:739-750`); fuse nhận 5 list (chỉ raw) hoặc 9 list (raw 5 +
expansion 4). `CLM_SPARSE=0` loại list sparse qua flag block
(`bin/clm_lib/routes_read.py:839`) hoặc budget-skip CẤP NHÁNH làm giảm số
list (`:729-737`, `continue`); budget-skip cấp stage append list rỗng — số
list không đổi. Early return `_partial` (nhãn DUY NHẤT trong plan cho các
return này) tại `bin/clm_lib/routes_read.py:787` + `:837` + `:880` + `:906`
cũng làm giảm số list thực tế. Stage blocks: schema/fts/hash_vector
`:739-750`, semantic head `:791`, sparse head `:841`; fuse call `:908-916`
trên MỌI list, rank từng list riêng
(`bin/clm_semantic_embed.py:1601-1604`).

Mẫu đóng băng: probe (m) mở rộng, 185 fuse calls / 43,226 observations
(Reading B primary theo quyết định (m)-1 của coordinator, dual recording bắt
buộc; Reading A suy ra bằng group theo branch). Aggregator output
`probe-m-extended.json` (233,267 B). Chỉ đúng MỘT shape được quan sát:
`positive`, toàn float. Missing/None/non-numeric/NaN/inf/zero/negative đều
KHÔNG QUAN SÁT ĐƯỢC (không chứng minh vắng mặt).

### 2.2 Giá trị từng list (đo được, không suy đoán)

Ngưỡng hiệu dụng dùng cho cột verdict: 0.35 (§1.2).

| Fuse-input list | FALLBACK_SCORE | n qualifying | Presented | Presented-empty | < 0.35? |
|---|---|---|---|---|---|
| raw.schema | 0.81 | 100 | 185 | 183 | KHÔNG — VI PHẠM (§2.3) |
| raw.fts | 0.0553 | 8,488 | 185 | 13 | Có |
| raw.hash_vector | 0.1204 | 9,088 | 185 | 0 | Có |
| raw.semantic | 0.5382 | 9,050 | 185 | 4 | KHÔNG — VI PHẠM (§2.3) |
| raw.sparse | 0.062900739 | 2,650 | 185 | 132 | Có |
| domain_expansion.fts | 0.1063 | 4,050 | 83 | 2 | Có |
| domain_expansion.hash_vector | 0.1502 | 4,150 | 83 | 0 | Có |
| domain_expansion.semantic | 0.5922 | 4,150 | 83 | 0 | KHÔNG — VI PHẠM (§2.3) |
| domain_expansion.sparse | 0.13455607790000002 | 1,500 | 83 | 53 | Có |

Caveat mẫu: `raw.schema` mỏng (n=100, chỉ 2 calls trong mẫu filed, P04 duy
nhất; 183/185 presentations rỗng vì schema chỉ emit khi `SCHEMA_HINT_RE`
khớp). Mẫu đã ĐÓNG BĂNG theo quyết định coordinator — không mở rộng thêm,
không re-derive lặng. Ghi chú nhất quán code: hash_vector min 0.1204 nằm
ngay trên `VECTOR_SCORE_MIN` 0.12; schema min 0.81 = 0.65 + 0.08×2.

### 2.3 Ràng buộc ngưỡng — BA VI PHẠM, KHÔNG EXCEPTION NÀO ĐƯỢC GRANT

Ràng buộc: `FALLBACK_SCORE` của mỗi list PHẢI < giá trị hiệu dụng của ngưỡng
gate — missing score không bao giờ được pass gate như bằng chứng mạnh (harm
D14). Nếu min của list ≥ ngưỡng hiệu dụng → STOP + ghi rõ + exception CHỈ
khi đủ 3 tiêu chí (plan S01 mục (2)).

Áp dụng machinery tại S01 Step 0 cho cả 3 list vi phạm (ngưỡng hiệu dụng
0.35, re-derive tại §1.2):

| List | Min | Overshoot (min − 0.35) | (a) Zero-missing + n≥30/cell | (b) Path-complete proof | (c) Overshoot ≤ 0.10 | Exception? |
|---|---|---|---|---|---|---|
| raw.schema | 0.81 | 0.46 | KHÔNG ĐẠT sạch (xem dưới) | KHÔNG THỰC HIỆN | FAIL (0.46 > 0.10) | KHÔNG GRANT |
| raw.semantic | 0.5382 | 0.1882 | KHÔNG ĐẠT sạch (xem dưới) | KHÔNG THỰC HIỆN | FAIL (0.1882 > 0.10) | KHÔNG GRANT |
| domain_expansion.semantic | 0.5922 | 0.2422 | KHÔNG ĐẠT sạch (xem dưới) | KHÔNG THỰC HIỆN | FAIL (0.2422 > 0.10) | KHÔNG GRANT |

- Tiêu chí (a): mẫu đóng băng có ZERO missing trên toàn bộ 43,226 quan sát
  (chỉ shape `positive`), và n cấp list đều ≥ 30 (100 / 9,050 / 4,150).
  NHƯNG tiêu chí đòi n ≥ 30 cho MỖI cell producer×shape×list: mỗi list chỉ
  có đúng 1 cell được populate (shape `positive`); 7 shape-cell còn lại của
  mỗi list có n=0 < 30. Theo đọc per-cell, (a) KHÔNG ĐẠT cho mọi list; theo
  đọc mẫu-riêng-của-list, clause zero-missing đạt nhưng clause n-per-cell
  vẫn không đạt. Cả hai đọc đều được ghi; không đọc nào được chọn lặng để
  pass (a). Mẫu chỉ CORROBORATE, không chứng minh (n ≥ 30 là sàn áp dụng
  của rule-of-three, bound trên 95% tại 0/30 là 10%).
- Tiêu chí (b): CHỨNG MINH PATH-COMPLETE mức code rằng producer luôn emit
  score HỮU HẠN cho MỌI producer trong inventory (cả 5 channel), theo thủ
  tục liệt kê của plan + G3b review xác minh enumeration. KHÔNG được thực
  hiện tại S01 và KHÔNG được grant: bằng chứng code-level hiện có (các
  builder luôn emit score hữu hạn qua đường riêng của chúng — §1.3) chỉ là
  corroboration, và probe (m) đã ghi rõ absent shapes vẫn có thể tới fuse
  input qua đường cache/backfill/pool ngoài các builder. (b) không được
  khẳng định, và cũng không thể cứu được thất bại của (c).
- Tiêu chí (c): cả 3 overshoot đều > 0.10 → exception KHÔNG KHẢ DỤNG cho cả
  3 list ("vượt → STOP, không exception"). Ngưỡng sai thì re-derive ngưỡng
  (đo lại + ghi giá trị hiệu dụng — KHÔNG BAO GIỜ chọn lại ngưỡng; DNC-5
  giữ operating point), không exception.

HẬU QUẢ GHI RÕ: ba giá trị trên được ghi là list minima ĐO ĐƯỢC, mang trạng
thái VI PHẠM ràng buộc ngưỡng, KHÔNG có exception. Cổng S09 Test + INV-40
(assert đúng giá trị đã ghi VÀ (< ngưỡng hiệu dụng re-derive tại thời điểm
đánh giá HOẶC exception đã grant với đủ 3 tiêu chí + G3b review)) KHÔNG THỂ
pass trên ba giá trị này khi chúng còn đứng. Disposition thuộc coordinator /
G3b (không thuộc thẩm quyền S01; S01 không redesign, không chọn lại ngưỡng,
không grant exception). Cơ chế giải thích (không phải carve-out): các min
cao vì mẫu là top-k selection — semantic/sparse chỉ emit các hit tốt nhất,
nên min quan sát được bị cắt trên; plan không có carve-out cho cơ chế này.

### 2.4 Các STOP-rule còn lại của mục này

- Nếu mọi score present của list đều âm → STOP + ghi rõ, không chọn fallback
  lặng. (Không xảy ra trong mẫu đóng băng.)
- Nếu bảng không có score present nào (empty table) → STOP + ghi rõ (minimum
  trên tập rỗng không định nghĩa được). (Không xảy ra: cả 9 list đều defined.)
- Ngưỡng hiệu dụng PHẢI re-derive tại S09 Step 0 (ghi giá trị + nguồn: env
  lúc import / default code, theo DNC-5) và INV-40 đánh giá trên ngưỡng hiệu
  dụng tại final-suite time (ghi giá trị + nguồn). S09 Test + INV-40 assert
  đúng giá trị đã ghi tại §2.2 VÀ (dưới ngưỡng hiệu dụng re-derive HOẶC
  exception đã grant — xem carve-out tại INV-40).

---

## 3. Generation contract (PKG-D1 single-pass)

- Single-pass = một lần resolve backend + một lần enrichment + một lần
  serialization cho mỗi query.
- Pass = một lượt đi qua pipeline từ request tới response.
- Payload unification = mọi leg ghi cùng shape (fields, thang, provenance)
  trước serialization.
- SSE và JSON render cùng resolved payload qua MỘT serializer (xem
  S25 / DEC-8 / RC-10 / RC-13).

---

## 4. Band operating-point (cho S18(a) / probe (o)) — ĐỊNH NGHĨA ĐẦY ĐỦ, SỐ ĐO CHỜ PROBE (o)

- Thống kê = (tỷ lệ pass/fail của gate trên P0-B) + (phân vị p5/p50/p95 của
  top `score`).
- Aggregation = pooled trên P0-B + tách class latest-mode (post-S11, xem
  P0-6(o)). Query thuộc class latest-mode iff nó chạm đường
  `latest_responses` (call sites `bin/clm_lib/routes_read.py:2412` +
  `:2558`); query không phân được → STOP + ghi rõ, không gộp mù.
- Width = khoảng p5–p95 của baseline probe (o) ± dung sai ghi tại P0 record.
- WIDTH = 0 → DUNG SAI 0 CHO THỐNG KÊ SCORE (hệ quả trực tiếp của công thức
  phân số × width; không dung sai ẩn). Câu này CHỈ áp dụng cho thống kê
  score; dung sai pass rate theo quy tắc riêng dưới đây.
- Dung sai theo từng statistic (mỗi thống kê có mẫu số riêng): thống kê
  score (p50 top-score) — dung sai = PHÂN SỐ của width p5–p95; pass rate —
  dung sai = CÙNG PHÂN SỐ × tỷ lệ pass baseline (probe (o) cho MỘT tỷ lệ
  gộp từ MỘT lần chạy — không có width p5–p95 cho pass rate).
- Tỷ lệ baseline = 0 → dung sai tuyệt đối = PHÂN SỐ ĐÃ GHI TRƯỚC × 1.0
  (phân số đọc như điểm phần trăm; giá trị này không phụ thuộc kết quả đo
  nên ghi được tại P0-5 entry 1 CÙNG phân số, trước khi đo — nhánh khai
  báo, KHÔNG phải ngoại lệ lặng).
- Phân số GHI TRƯỚC: **0.10** (P0 record Entry 1, chọn 2026-11-18T08:43:12Z
  bởi Stage-3 coordinator, G3b review CHECK-1 PASS 2026-11-18T08:44:18Z;
  nhánh baseline = 0 suy ra cơ học = 0.10). Cap: phân số ≤ 25% (vượt cap →
  G3b từ chối — không tolerance-shopping). Cap ràng buộc PHÂN SỐ, không
  ràng buộc dung sai tuyệt đối đã suy ra.
- Gián đoạn đã khai báo: dung sai nhảy từ (phân số × baseline) sang
  (phân số × 1.0) khi baseline chạm 0 (vd phân số 0.25: baseline 0.01 →
  0.0025, baseline 0 → 0.25 — gấp 100×). Gián đoạn là HỆ QUẢ có chủ đích
  của việc baseline 0 không có thang để lấy phân số — nhánh đã khai báo +
  G3b review tại entry 1. Executor KHÔNG làm mượt gián đoạn bằng nội suy
  (nội suy = chọn lại dung sai sau khi phép đo baseline đã chạy xong, vi
  phạm pre-registration).
- Giá trị tuyệt đối tính từ baseline spread / tỷ lệ baseline tại probe-(o)
  execution — tức S18 Step-0 measurement step, KHÔNG phải Step 0 của S01 —
  không đoán trước.
- Decision rule = PER-STATISTIC: pass rate so với band pass-rate (tỷ lệ
  baseline ± dung sai), p50 top-score so với band score (khoảng p5–p95 ±
  dung sai) — mỗi thống kê so với band của chính nó, không so pass rate
  với khoảng score; lệch ngoài band của chính thống kê đó → STOP, trong
  band = pass, mọi lệch ghi vào shadow log.
- Đo: probe (o) chạy tại S18 Step-0 measurement step, SAU khi Wave C đóng
  (S07+S08+S09+S10+S11) + S13/S16 đã land (owner: executor S18(a)). Nếu
  S13/S16 land sau probe (o) → re-measure, band cũ ghi superseded trong P0
  record, không dùng. MỌI lần chạy lại probe (o) DÙNG LẠI phân số entry 1;
  đổi phân số sau phép đo đầu tiên CẦN DEC/amendment + G3b review theo
  chuẩn bằng chứng tại P0-6(o). Kết quả ghi thêm vào P0 record qua two-entry
  procedure tại P0-5 (entry 2: kết quả + dung sai tuyệt đối đã tính).

| Số đo band | Giá trị |
|---|---|
| Tỷ lệ pass/fail baseline (P0-B) | PENDING — probe (o) chưa chạy |
| p5 / p50 / p95 top `score` baseline | PENDING — probe (o) chưa chạy |
| Dung sai tuyệt đối (score + pass rate) | PENDING — tính tại probe-(o) execution từ phân số 0.10 |
| Band latest-mode riêng | PENDING — cùng probe (o) |

Doc review kiểm mục này ở trạng thái "định nghĩa đầy đủ, đo chờ (o)" —
không FAIL vì thiếu số đo, FAIL nếu thiếu định nghĩa.

---

## 5. DEC-4 bench metric (zone-selection accuracy)

- Định nghĩa: zone-selection accuracy = tỷ lệ query trên P0-B có zone set
  suy ra khớp đúng zone set kỳ vọng ĐÃ GHI NHÃN (exact-match, per-query).
- Ground-truth labels: labeling là deliverable của P0-6(j) (labeler độc lập
  ghi zone set kỳ vọng cho mỗi query, reviewer thứ hai rà soát,
  disagreement → STOP + design record — mirror S11/S17 labeling procedure).
  Corpus P0-B: N=60 (negation 24, idiom 12, latest 12, general 12),
  handwritten, labels trước mọi run; second review ALL-AGREE (60/60 subset
  + 60/60 zone labels, 0 disagreement). S16 Step 0 verify labels đầy đủ
  trước khi bench (vẫn bắt buộc).
- Decision rule DEC-4 (pairwise, margin-based; THỨ TỰ ĐÁNH GIÁ): mỗi ứng
  viên (heuristic-extension, mention-match) đo accuracy trên P0-B so với
  baseline no-inference VÀ so với nhau.
  - BƯỚC 1 — loại ứng viên KHÔNG vượt baseline một MARGIN ('vượt một MARGIN'
    = hiệu số ≥ margin — tại hiệu số ĐÚNG BẰNG margin, ứng viên ĐƯỢC GIỮ;
    strict `>` BỊ CẤM cho so sánh margin) hoặc vượt latency tolerance (veto
    dưới); không còn ứng viên → none; CÒN ĐÚNG MỘT ứng viên → chọn ứng viên
    đó (BƯỚC 2/2a/3 chỉ áp dụng khi còn HAI ứng viên).
  - BƯỚC 2 — trong số còn lại, chọn ứng viên có accuracy cao nhất NẾU vượt
    ứng viên còn lại một MARGIN (cùng margin + cùng toán tử ≥; tại hiệu số
    đúng bằng margin, ứng viên accuracy cao hơn THẮNG; bare `>` KHÔNG đủ).
  - BƯỚC 2a (DOMINANCE) — nếu một ứng viên còn lại có accuracy NGHIÊM NGẶT
    CAO HƠN (chênh > 0, bất kỳ độ chênh nào) VÀ latency regression NGHIÊM
    NGẶT THẤP HƠN (chênh > 0) so với ứng viên kia → chọn ứng viên đó
    (dominance thắng tie-break; không cần đạt margin/epsilon). HÒA TRÊN BẤT
    KỲ CHIỀU NÀO (chênh = 0 trên accuracy hoặc latency regression) → KHÔNG
    có dominance → rơi xuống BƯỚC 3.
  - BƯỚC 3 (TIE-BREAK) — nếu không ứng viên nào vượt ứng viên còn lại một
    margin → chọn ứng viên có latency regression thấp hơn; nếu chênh
    latency regression ≤ EPSILON → none (bench không kết luận — ghi rõ, cần
    evidence mới hoặc DEC mới, không chọn mù).
- Margin: ghi số cụ thể DƯƠNG (margin > 0 — margin ≤ 0 → STOP + re-derive)
  tại Step 0 của S16 TRƯỚC khi bench chạy, G3b review. SÀN ĐỘ LỚN: margin
  PHẢI ≥ 1/N (N = số query P0-B; margin dưới một-query → STOP + re-derive);
  corpus amendment ĐỔI N → margin re-derive + re-check sàn (margin cũ KHÔNG
  tự giữ hiệu lực). LÀM TRÒN: margin ghi tới 3 chữ số thập phân, CHẾ ĐỘ
  half-up (0.0005 → 0.001; mọi harness dùng chung chế độ; lệch chế độ →
  bench assert FAIL). BIỂU DIỄN SỐ: MỌI phép tính trong pipeline độ chính
  xác dùng số thập phân (decimal — không dùng float nhị phân); float→decimal
  PHẢI qua chuỗi thập phân (`str(float)` rồi Decimal, KHÔNG qua
  Decimal(float)); phép chia thực thi trên decimal với `getcontext().prec
  ≥ 28` (ghi vào P0 record tại Step 0; prec < 28 → FAIL setup); kiểm tra
  chế độ bằng vector cố định + vector tie-đúng (dựng từ chuỗi) + vector
  xuyên pipeline với kỳ vọng tính độc lập bằng Fraction (dựng từ chuỗi
  thập phân) ghi TRƯỚC khi pipeline chạy — đặc tả đầy đủ tại plan v26
  S01 mục (5), áp dụng nguyên văn. HIỆU SỐ tính trên GIÁ TRỊ ĐÃ GHI của cả
  hai cánh, so với margin ĐÃ GHI; so sánh trên giá trị thô BỊ CẤM. KIỂM
  TRA TẠI BENCH: harness assert margin trong bench config = margin MỚI
  NHẤT đã G3b-review VÀ margin > 0 VÀ margin ≥ sàn (lệch → bench KHÔNG
  chạy). BƯỚC 2a dominance exception giữ nguyên margin-free theo thiết kế.
- Latency: latency regression = p50 latency per-query end-to-end trên P0-B
  trừ p50 baseline no-inference (cùng input + harness với bench accuracy).
  EPSILON = 5% của p50 baseline, ghi tại Step 0 của S16 cùng margin +
  tolerance, G3b review. LATENCY LÀ VETO: tolerance latency ghi số cụ thể
  tại Step 0 của S16 (cùng record với margin, TRƯỚC khi bench chạy, G3b
  review) — ứng viên vượt tolerance (trên cùng thống kê p50 regression) bị
  LOẠI dù accuracy cao nhất.
- Bench đo MỌI arm mà DEC-4 có thể chọn (heuristic-extension có arm riêng +
  design record riêng — xem S16(c)).

---

## 6. SLOT — S29 bound (TRỐNG, owner S29)

- Trạng thái: TRỐNG. Owner: S29. Deadline điền: S29 Step 0, TRƯỚC write_fix
  code đầu tiên của S29 (Step-0 exit check + countersign độc lập — xem luật
  late-fill). Slot trống quá deadline → S29 STOP.
- Nội dung sẽ điền (sau khi S29 đo baseline): variance metric (inversion
  count) + bound hai thành phần (base_bound + recency_allowance NET — phần
  vượt trên base_bound của cặp ON/OFF; additivity là GIẢ ĐỊNH có falsifier,
  không phải định lý) + freeze mechanism (`CLM_RECENCY_BOOST` max→0) +
  observation window + recency measurement. Xem S29.

## 7. SLOT — S07 sentinel (ĐÃ ĐIỀN, owner S07)

- Trạng thái: ĐÃ ĐIỀN tại S07 Step 0 (Wave C part-1 executor, 2026-11-19 +07).
  BACKFILL này xong TRƯỚC khi S07 code; S07 code cần countersign độc lập
  của exit record (xem Luật late-fill). Xem S07 Step-0 record.
- Sentinel cho hit thiếu id: chuỗi 1 ký tự, literal Python `"\U0010FFFF"`
  (U+10FFFF, scalar Unicode lớn nhất). Áp dụng khi hit thiếu CẢ BA field
  theo thứ tự `_ID_FIELDS = ("chunk_id", "id", "raw_turn_id")` — id dùng
  trong key là field đầu tiên có mặt; hit thiếu `chunk_id` nhưng có `id`
  thì dùng `id`, KHÔNG dùng sentinel. S12 carry-through làm `chunk_id` có
  mặt trên đường live — sentinel chỉ cho hit ngoài đường S12.
- Derivation: chân id trong key so sánh sau khi normalize về str (plan:
  mixed-type không so trực tiếp); so sánh str trong Python là lexicographic
  theo code point; U+10FFFF là scalar lớn nhất nên chuỗi bắt đầu bằng nó
  xếp sau MỌI chuỗi khác — gồm mọi chuỗi số (id int trên đường live) và
  mọi id dạng str. Sentinel số (max+1) BỊ LOẠI: dưới so sánh str,
  `str(10**20)` < `str(2)` (`'1' < '2'`) nên số lớn nhất không đảm bảo
  xếp cuối. Không có tiền lệ trong code (sweep sentinel/maxsize/inf/10FFFF
  trên `bin/` + `q_agent/`: 0 quy ước sentinel-id).
- Phạm vi: sentinel CHỈ là giá trị chân id trong phép tính key sort (xếp
  cuối); KHÔNG BAO GIỜ ghi vào `hit["id"]`, `hit["chunk_id"]`, hay bất kỳ
  field nào của hit. Hit thiếu id KHÔNG tới được fuse `hid = int(hit["id"])`
  (`clm_semantic_embed.py:1606`) trên đường production (Step-0 CONFIRM có
  evidence: mọi builder đều gán `"id"`, một caller fuse duy nhất) nên
  sentinel không cần tương thích int và không cần guard tại `:1606`. Vắng
  id ghi vào run log. Hai hit cùng mang sentinel thì hòa chân id → phân
  biệt bằng chân thứ năm (số thứ tự input) rồi thứ tự liệt kê input + sort
  ổn định.
- KHÔNG nhầm với sentinel số thứ tự (chân thứ năm): số nguyên max+1 / 0
  cho tập rỗng — định nghĩa trong S07, KHÔNG phải slot này. Fuse keys theo
  từng sort + joint-fix plan tại finalizer: xem S07 Step-0 record.
- Repro Step-0 (sandbox, `repro_s07.py`, RUN_ID `20261118T192221Z-52032-600000-s07-repro`):
  RED 8/17 FAIL đúng 8 chân defect (finalizer: chunk_id asc, permutation,
  missing-id sort-last, mixed-type; fuse: `:1604`, `:1615` first-wins,
  `:1615` counterexample, `:1618`); CONTROL flag-off 17/17 PASS.

## 8. SLOT — S13 threshold T (ĐÃ ĐIỀN 2026-11-19, owner S13)

- Trạng thái: ĐÃ ĐIỀN tại S13 Step-0. Countersign độc lập: CHƯA CÓ —
  S13 code CẤM cho tới khi countersign lands. Xem S13 Step-0 record.
- Công thức (code `bin/clm_lib/routes_read.py:1014`, re-ground 2026-11-19):
  T = `_RERANK_TOPN` = `max(int(top_k or 0), _cfg_pool)`.
- Tham số: `_cfg_pool` từ env `CLM_POOL_SIZE` (mặc định `"30"`, `:1008`);
  `_cfg_pool = _pool_size_cfg if _pool_size_cfg in (30, 50) else 30` (`:1011`),
  nên `_cfg_pool` chỉ nhận 30 hoặc 50, mặc định 30.
- Giá trị tại thời điểm đo (Step-0 RED, `top_k` = 8, `CLM_POOL_SIZE` unset):
  T = max(8, 30) = 30. T là HÀM của top_k/env, không phải số trần;
  top_k > 30 → T = top_k; `CLM_POOL_SIZE=50` → T = max(top_k, 50).
- KHÔNG từ recipe M-B13 (M-B13 là cut recipe, không phải pool threshold).
  Xem S13.

## 9. SLOT — S28 deadline (TRỐNG, owner S28)

- Trạng thái: TRỐNG. Owner: S28. Deadline điền: S28 Step-0 record capture,
  BACKFILL BẮT BUỘC vào doc này TRƯỚC khi S28 code (Step-0 exit check +
  countersign độc lập). Slot trống quá deadline → S28 STOP.
- Nội dung sẽ điền: deadline value + measurement procedure. Xem S28.

## 10. SLOT — S06 instruction text (ĐÃ ĐIỀN, owner S06)

- Trạng thái: ĐÃ ĐIỀN tại S06 Step 0 (Wave B executor, 2026-11-19 +07).
  BACKFILL này xong TRƯỚC khi S06 code; S06 code cần countersign độc lập
  của exit record (xem Luật late-fill). Xem S06 Step-0 record.
- Instruction text — CHÈN NGUYÊN VĂN, GIỐNG HỆT tại cả hai sys_prompt site
  (ask_prepare, routes_read.py:3208-3211; handle_ask, routes_read.py:3293-3296,
  số dòng tại thời điểm Step 0; neo bằng tên hàm khi re-ground). KHÔNG thống
  nhất ký tự '-'/'—' lệch giữa hai site — đó là việc của S25. Vị trí chèn
  khuyến nghị: sau câu "không đủ dữ liệu", trước câu "Trả lời tiếng Việt".

  > Một số trích dẫn trong CONTEXT đã bị cắt ngắn tại ranh giới câu hoặc chunk và mang dấu '…' ở cuối. Đoạn trích mang dấu '…' là chưa đầy đủ: không trích dẫn hay suy luận nội dung nằm sau dấu cắt, và nếu phần bị cắt là cần thiết cho câu trả lời thì nói thẳng là không đủ dữ liệu.

- Marker: mọi excerpt bị cắt mang dấu '…' (U+2026) ở cuối; excerpt không bị
  cắt KHÔNG mang dấu. Cắt ở ranh giới câu/chunk hợp lệ, không cắt giữa
  từ/ký tự (một hàm truncation duy nhất — choke-point; enumeration đầy đủ
  trong Step-0 record).
- F-C6: nếu một chunk bị cắt mà consumer đọc được nội dung đã cắt → FAIL.
  Probe Step-0 (sandbox, chunk 181): NO-LEAK, 11 field, 0 marker pre-fix —
  defect là cắt CÂM (không dấu), không phải rò rỉ nội dung đã cắt.

### Luật late-fill (áp dụng cho mọi slot)

Doc này là nhà duy nhất (single home); Step-0 record chỉ là điểm capture.
Mọi slot late-fill — (4) điền khi probe (o) chạy (governed P0-5), (6) điền
tại S29 Step 0, (7)–(10) điền tại Step 0 của sprint chủ — PHẢI backfill vào
doc này trước khi sprint chủ code. STEP-0 EXIT CHECK (bắt buộc): trước
write_fix CODE ĐẦU TIÊN của sprint chủ, executor verify slot đã backfill
vào doc VÀ agent độc lập (không phải executor — G3b reviewer hoặc agent thứ
hai) COUNTERSIGN exit record sau khi đọc doc + verify backfill — chưa
backfill hoặc chưa countersign → KHÔNG code. Doc-completeness re-check gate
tại G3b là backstop (sprint không đóng khi slot của nó còn trống trong doc).
Late-fill = append có G3b review, không sửa lặng định nghĩa đã chốt. Doc
được phép trống slot ở P0 CHỈ khi slot có owner + deadline điền đã ghi.

---

## D3 trap note — ĐỪNG SỬA (all-None order-preserve)

`_zone_weight` tại `qsleep/bin/clm_qtask_rerank.py:66-69` + `ZONE_WEIGHTS`
tại `:37` (`{"Z1": 1.0, "Z2": 0.8, "Z3": 0.6}`): zone None → weight 1.0, nên
khi mọi zone đều None, `apply_zone_weights` giữ nguyên thứ tự (pin test tại
`qsleep/bin/clm_qtask_rerank_zone_test.py:24-27`). Đây là behavior ĐÚNG có
chủ đích — trap: "đừng sửa". Không sprint nào sửa file này (DNC-3).
CẢNH BÁO NHẦM: tồn tại `_zone_weight` THỨ HAI tại
`qsleep/bin/clm_qnight_runner.py:2037` (đường qnight, hàm khác) — không nhầm
lẫn. Evidence: wave-4 B F-B22 (ID F-B22 trùng với wave-3 F-B22 conflict
raise — hai finding khác nhau); SOT-only, đã sweep tươi tại S01 Step 0.

## (20) plan-doc scope-gap closure

M20 là documentation gap (carried unrefuted ở wave 4, evidence 2-wave):
scope mà code đã vượt khỏi những gì design doc ghi — cụ thể là ngữ nghĩa và
thang của các score field trên đường /ask (các fact tại §1–§5 của doc này,
mỗi fact kèm cite file:line đọc tươi). Fix của (20) là docs, không phải
code: doc này đóng gap bằng cách ghi rõ các thang/ngữ nghĩa đó thành hợp
đồng duy nhất. Ngoại lệ ghi rõ: cập nhật chéo doc P0 §6 vẫn OPEN (xem đầu
doc) — closure này không khẳng định cập nhật đó đã xong.

## 11. Rerank taxonomy (S05)

Thuật ngữ rerank trong codebase này — ghi theo code đọc tươi sau khi S05
land (cites là số dòng hậu-landing; cites của §1 giữ pin Wave A của
chúng, không sửa).
Ranh giới duy nhất của field `online_rerank_score` là `_hybrid_retrieve`
(`bin/clm_lib/routes_read.py:594`); cả hai endpoint `/query`
(`handle_query`, `:2561`) và `/pre_search` (`handle_pre_search`, `:2381`)
đều đi qua nó (hai call site duy nhất `:2486`, `:2609`), nên MỘT
boundary S05 bao cả hai đường.

### 11.1 Single-shot (online) vs multi-shot (offline P3)

- Single-shot: mỗi request, `_hybrid_retrieve` gọi `rerank()` ĐÚNG MỘT
  lần (`:1226`, `top_n=len(_docs)`) tới BGE server cục bộ `:8093`
  (model `BAAI/bge-reranker-v2-m3`). Server chấm toàn bộ pool trong một
  job (`qsleep/bin/bge_reranker_server.py:165-185`) và trả
  `relevance_score` đã qua `sigmoid(logits)` (`:139-140`) — thang (0,1)
  theo cấu tạo của server. Client (`bin/clm_lib/rerank.py:106-187`)
  truyền score qua không chặn/không chuẩn hóa (chỉ kiểm tra hữu hạn).
  Fail-open: mọi lỗi → `None`, thứ tự RRF-fused đứng nguyên; kill-switch
  `CLM_RERANK_DISABLED=1` bỏ qua reranker hoàn toàn (`:1164-1170`).
- Multi-shot: `qsleep/bin/clm_qtask_rerank.py` (phase P3 của qnight)
  xếp hạng THEO TỪNG query cluster: `rank_qwen` (`:134-206`) gọi Qwen
  listwise một lần cho mỗi query, trả mảng thứ tự → rank 1-based
  (`:206`), ghi vào bảng `rerank_cache`
  (`ensure_cache`, `:47-51`). Đường online ĐỌC cache này qua
  `_read_rerank_cache` (`:384-438`, TTL 24h, key `sha256(query)`); khi
  đủ hàng cho cả pool (`cache_full`), `_ranked` được dựng lại từ rank
  cache thành score tổng hợp N..1 (`:1190-1194`) — đây là nguồn của
  thang 1..N thô mà S05 chuẩn hóa ở boundary (khối gán `:1267-1278` +
  clamp sau border boost tại `:1313-1322`, trước `hits = _cand` tại
  `:1323`). Khi cache thiếu/một
  phần, đường online vẫn chạy và KHÔNG trộn hàng cache vào kết quả
  online (`:1199-1202`, hai thang không trộn được).
- Idiom chung: `apply_zone_weights` (`qsleep/bin/clm_qtask_rerank.py:72-81`)
  cũng đổi rank → score tổng hợp (`total - rank + 1`) rồi xếp lại —
  cùng idiom với đường cache-full; idiom này chỉ đúng khi score tổng
  hợp KHÔNG rời khỏi tầng xếp hạng mà chưa chuẩn hóa.

### 11.2 Consumers của `/query` (field `online_rerank_score`)

- In-process: `_finalize_hit_ranking` (`:1690-1760`) cộng field này vào
  `ranking_score` (`:1725-1729`) và comment tại `:1727-1728` đã GIẢ
  ĐỊNH thang (0..1) — S05 làm giả định này thành đúng trên cả hai
  đường. Field cũng rời khỏi process qua JSON của `/query` và
  `/pre_search` tới mọi consumer ngoài.
- Bench: `benchmark/bench_second_brain_v1.py:342` đọc field để ghi
  bench output.
- KHÔNG có consumer trong `q_agent/` hay `bin/clm_lib/ask_planner.py`
  (sweep tại Step 0 của S05: 0 hit cho field này ở cả hai cây; legs
  của ask tiêu thụ hits qua `/pre_search`/`/query`, không đọc field
  trực tiếp).
- `online_rerank_pos` là VỊ TRÍ (0-based) trong output của reranker,
  không phải score — S05 không đụng tới.

### 11.3 `rerank_rank` column contract — field KHÔNG có producer

- Field hit-dict `rerank_rank`: KHÔNG CÓ producer nào trong toàn bộ
  tracked code (sweep tại Step 0 của S05: chỉ có điểm ĐỌC tại
  `:1723` / `:1732-1733` trong finalizer, bản mirror trong fixture
  `tests/fixtures/fix277_routes_read.py`, và một docstring test).
  KHÔNG CÓ cột nào tên `rerank_rank` trong bất kỳ bảng nào.
- Số hạng `0.015/rerank_rank` tại `:1732-1733` là DEAD TERM (field
  không bao giờ present → guard `:1732` không bao giờ kích) và được
  bảo vệ bởi DNC-6: KHÔNG xóa cho tới khi falsifier đóng.
- Cột rank DUY NHẤT có hiệu lực là `rerank_cache.rank`
  (`INTEGER NOT NULL`, PK `(query_sha256, chunk_id)`): 1-based,
  nhỏ-hơn-tốt-hơn, do P3 ghi, do `_read_rerank_cache` đọc. ĐỪNG nhầm
  `rerank_rank` (field chết, không producer) với `rerank_cache.rank`
  (cột thật), hay với `assist_rerank_rank` (chỉ xuất hiện trong văn
  xuôi của `qsleep/DEVINE_REPORT.md`, không phải code).
- Hợp đồng: `rerank_rank` được định nghĩa là VẮNG MẶT. Mọi producer
  tương lai (nếu có) phải tuân thủ ngữ nghĩa 1-based nhỏ-hơn-tốt-hơn
  của `rerank_cache.rank` và phải qua falsifier của DNC-6 trước khi
  số hạng dead term được coi là sống.

*— S05, Wave B, askfix Stage 3. Plan v26 §S05. Taxonomy chỉ ghi lại
hành vi đo được từ code; thang [0,1] của §1.1 giữ nguyên, boundary
thuộc S05 (flag `CLM_ASKFIX_S05`, mặc định 0, flip chờ G3b).*

---

## Chỉ mục trích dẫn (đọc tươi tại pin thi hành)

- Ngưỡng + hằng số: `bin/clm_lib/config.py:23`, `:29`, `:32-35`.
- Nhánh/kênh/fuse: `bin/clm_lib/routes_read.py:698-705`, `:717-723`, `:725`,
  `:729-737`, `:739-750`, `:787`, `:837`, `:880`, `:906`, `:791`, `:839-841`,
  `:908-916`; `bin/clm_query_expand.py:78-92`.
- Fuse/sort/fallback: `bin/clm_semantic_embed.py:541-546`, `:1527-1555`,
  `:1567-1631` (docstring `:1584-1587`, sort `:1604`, tie `:1615`,
  `rrf_score` `:1620`, fallback `:1623-1629`).
- Producer: `bin/clm_librarian_api.py:1246-1248`, `:1296-1323`, `:1405-1410`,
  `:1609-1614`, `:1626-1630`, `:1901-1922`; `bin/clm_lib/sparse.py:233-258`
  (emit `:254`); `bin/clm_lib/routes_read.py:1518-1534` (rebuild `:1521`).
- Cache/finalizer/rerank: `bin/clm_lib/routes_read.py:1154-1168`,
  `:1173-1176`, `:1239-1242`, `:1644-1714` (dead term `:1686-1687`,
  `ranking_score` `:1706`, sort `:1707-1714`).
- D3: `qsleep/bin/clm_qtask_rerank.py:37`, `:66-69`;
  `qsleep/bin/clm_qtask_rerank_zone_test.py:24-27`.
- Đo lường: P0 record (Entry 1 + §(m) + SUPERSEDE + READY), probe (m)
  addendum §7 (mẫu đóng băng 185 calls / 43,226 observations), corpus P0-B
  + second review ALL-AGREE.

*— S01, Wave A, askfix Stage 3. Plan v26 §S01. Không behavior change.*
