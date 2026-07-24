# LOCK - ToolQ QSleep Preflight 2026-06-27

Status: PASS_FOR_TONIGHT_PREFLIGHT

Not a full production pass. The 24-cluster overnight run is still pending.

Locked evidence:

- Final plan: `D:\BR\ToolQ_QSleep_Audit_20260627\final\FINAL_UPGRADE_PLAN.md`
- Verify summary: `D:\BR\ToolQ_QSleep_Audit_20260627\verify\FIX_VERIFY_SUMMARY.md`
- Latest benchmark report: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-115912\report.md`
- Latest post-process report: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\staging\qsleep_benchmark\small-20260627-115912\post_processed_report.md`
- QNight wrapper: `D:\BR\ToolQ_QSleep_Audit_20260627\tools\run_qnight_with_retry.ps1`

Primary next upgrade after overnight evidence:

1. Add server-side exact/evidence-id reranking or calibrated query boost.
2. Add full-run QSleep failure taxonomy from phase logs.
3. Add benchmark gates for exact Recall@1, exact Recall@5, latency, and loop-depth distribution.

