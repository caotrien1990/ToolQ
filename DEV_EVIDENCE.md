# DEV Evidence Log — ToolQ

## lint/type fix round (2026-08-01)

Files touched (all absolute paths):
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qtask_metadata.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qtask_dedup.py`
- `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin\clm_qtask_rerank.py`

Scope: pre-commit hook (`shazam`) reported pyright=17, ruff=6 on the 3 staged qtask files after the bounded retry-401 edit round. Fix ONLY lint/type errors; retry logic preserved verbatim.

Edits applied (no behavior change):
- Move `import urllib.request`, `import urllib.error`, `time` from inside `enrich_one` / `llm_same` / `rank_qwen` up to the module-top import block (kept comma-form style, `ruff --fix` split them onto separate lines).
- Add `# type: ignore[union-attr]` to `sys.stdout.reconfigure(...)` in `_configure_stdout` across the 3 files (pyright doesn't see `reconfigure` on `TextIO`).
- Guard `float(_retry_after)` in all 3 retry paths: branch `if _retry_after is not None: try float(...) except: fallback` / `else: fallback`; clamp `0..60` preserved.
- In `rank_qwen` (rerank): initialize `response = None` before loop, post-loop `if response is None: raise P3Error(...)` to satisfy pyright "possibly unbound".
- In `llm_same` (dedup): initialize `txt = None` before loop, post-loop `if txt is None: raise RuntimeError(...)` to satisfy pyright "possibly unbound".
- In `enrich_one` (metadata): same `txt = None` init + `if txt is None: return None` guard.
- `float(obj.get("confidence"))` in `enrich_one` (metadata) was also flagged (None → float); wrapped with `if _conf_raw is not None else 0.6`.
- Add `# noqa: E402` to the two `from clm_qnight_common import ...` lines (metadata/rerank) — these imports must follow `sys.path.insert(...)` by design; dedup already carried its own noqa.
- Expand E701 (`if ch == "{": depth += 1`) onto two lines in `enrich_one` (metadata) — pre-existing style nit, fixed since ruff now enforces it.

### Validation commands & outputs

```
$ python -m py_compile qsleep/bin/clm_qtask_rerank.py
$ python -m py_compile qsleep/bin/clm_qtask_metadata.py
$ python -m py_compile qsleep/bin/clm_qtask_dedup.py
=== py_compile: ALL 3 OK ===

$ npx --yes pyright qsleep/bin/clm_qtask_metadata.py qsleep/bin/clm_qtask_dedup.py qsleep/bin/clm_qtask_rerank.py
0 errors, 0 warnings, 0 informations

$ python -m ruff check qsleep/bin/clm_qtask_metadata.py qsleep/bin/clm_qtask_dedup.py qsleep/bin/clm_qtask_rerank.py
All checks passed!

$ python -m pytest -q --basetemp=pytest_tmp_lintfix -p no:cacheprovider \
    tests/test_p1_metadata_drain_regressions.py \
    tests/test_p2_dedup_retry_regressions.py \
    tests/test_p3_rerank_regressions.py
39 passed in 0.69s
```

Summary counts: pyright 17 → **0**, ruff 6 → **0**, py_compile OK on 3 files, regression **39/39 passed**. Retry semantics unchanged (401/429/5xx retry with Retry-After clamp 0..60, fallback backoff `min(12, 3*attempt)`). No other files modified.

## P6 — Physical Purge + VACUUM (2026-08-04 ~01:35 ICT)

### P6-S1 Backup
- `backups/pre_p6_20260803T175647Z/librarian.db` (1164.6MB) — quick_check + integrity_check both "ok"

### P6-S2 Purge (233,046 rows physical delete)
- Soft-deleted pending: raw 71,564 · points 73,656 · chunks 73,501 · vec_semantic 12,668 · vec_v2 721 · vec 990
- **Gateway /filter_purge FAILED** nhiều lần: "database is locked" / HTTP timeout 300s.
- **Root cause**: handler xoá 233k rows + FTS rebuild mất >5 phút → vượt timeout HTTP → client disconnect → handler chết giữa chừng (chạy chậm, không treo). Các attempt sau xung đột lock với attempt trước. Pre-check BEGIN IMMEDIATE OK (không có writer ngoài giữ lock) chứng minh lỗi nằm trong handler, không phải writer.
- **Giải pháp**: purge trực tiếp ngoài gateway (1 transaction, busy_timeout 30s, không FTS rebuild trong txn) — 24.1s.
- Purged: vector_chunks_semantic 12,668 · vector_chunks_v2 721 · vector_chunks 990 · rag_chunks 73,474 · distilled_points 73,629 · raw_turns 71,564 → **total 233,046**
- Logged filter_events action=purge (purge_direct_...)

### P6-S3 VACUUM
- 1.1GB → **299MB** (-74%), 9.4s

### Post-purge verify
- Live: raw 11,325 · points 13,967 · chunks 13,847 (soft_deleted = 0 mọi bảng)
- vec_semantic 12,566 · vec_v2 1,178 · vec 1,118
- FTS: 13,847 = chunks, orphan 0
- **integrity_check: ok**
- DB 313MB (WAL 315MB chờ checkpoint)

### .bak files (P6 companion)
- Moved 3 × 974MB → `archive/campaign_bak_20260803T180810Z/` + MANIFEST.txt (reversible)
- Giữ `backups/pre_p6_.../librarian.db` làm rollback cho tới khi verify đầy đủ

### Note QNight
- qjobs metadata vẫn fail: meta-b453 MODEL_REQUEST_FAILURES attempted=1 (LTNAI transient 503, đã biết)

## Fix: LTNAI base_url + model id (2026-08-04 ~10:30 ICT)

### Triệu chứng
ToolQ không kết nối được khi đổi model id sang cú pháp mới `<provider>/<vendor>/<id>` (hoạt động trên ZCode).

### Root cause (đã probe trực tiếp)
1. q-agent (port 8092/8088/8090, PID 39232) vẫn trỏ **proxy CŨ** `https://ltnaidevservices.ltnclaudeproxy.shop/api/llmprovider/anthropic/v1` — trả **404 "Không tìm thấy API endpoint"** (đã ngừng hoạt động).
2. Proxy MỚI `https://api.ltnclaudeproxy.shop/v1` yêu cầu model id **full path** `<provider>/<vendor>/<id>` (vd `ltnai/deepseek/deepseek-v4-flash`). Model bare `deepseek-v4-flash` → **"Model does not exist"**.
3. q-agent truyền `cfg["model"]` nguyên si lên proxy (không tự map prefix - đã verify provider.py/gateway.py), nên phải đổi model cùng base_url.

### Fix (qua API chuẩn PUT /api/v2/provider/config, có probe trước khi lưu)
- target=qnight: base_url=`https://api.ltnclaudeproxy.shop/v1`, model=`ltnai/deepseek/deepseek-v4-flash` (tự sync default, state_version 15)
- target=qsleep: base_url mới, model=`ltnai/deepseek/deepseek-v4-pro`
- Key DPAPI cũ vẫn decryptable (ko cần đổi key)
- Backup trước: `q_agent/state/backup_prebaseurl_20260804T032924Z/`

### Verify
- GET /api/v2/provider/models → catalog 69 models (trước: 422)
- Test :8090 (ToolQ endpoint) model `ltnai/deepseek/deepseek-v4-flash` → **OK 1.6s, resp "HI"**

### Files modified (config, ko code)
- `q_agent/state/config.json` (default, sv15)
- `q_agent/state/config.qnight.json` (sv12)
- `q_agent/state/config.qsleep.json` (sv11)

### Bổ sung: model full-path ở fallback + ledger backend (2026-08-04 ~10:36 ICT)
- Đổi model full-path cho nhất quán ở 3 ledger: qnight_backend.json, qgen_backend.json (flash), qsleep_backend.json (pro). Backup: qsleep/ledger/backup_modelpath_20260804T033537Z/
- Fix 2 fallback hardcode code (proxy từ chối model thiếu prefix khi env trống):
  - `qsleep/controller/loop_orchestrator.py:564` `deepseek/deepseek-v4-pro` -> `ltnai/deepseek/deepseek-v4-pro`
  - `qsleep/bin/clm_qnight_resident.py:220` `deepseek-v4-flash` -> `ltnai/deepseek/deepseek-v4-flash`
  - py_compile passed. Backup: qsleep/backup_modelpath_code_20260804T033633Z/
- No daemon resident/controller đang chạy (chỉ idle_watcher 9224) -> code mới tự nạp ở lần phase chạy tới, không cần restart [Q:S].
- Verify final: total ToolQ = 8.02GB (giảm 7.1GB, từ 15.13GB). Còn: .venv_bge_m3 5.2GB (sparse chưa dùng), pre_p6 1.1GB, staging 0.87GB, db 306MB.
