# Phase Pause And CBM/CG Intake - 2026-06-27

## Status

- ToolQ QSleep/QNight/reranker phase is temporarily paused by Anh.
- Last known ToolQ status before pause:
  - `mode=low`
  - `job_running=false`
  - `qsleep.running=false`
  - benchmark small run after partial QNight: exact Recall@5 `12/12`, exact Recall@1 `5/12`
- Previous run summary:
  `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\research\upgrade\2706\qnight_mid_run\QNIGHT_MID_RUN_SUMMARY_20260627.md`

## New Task Intake

- Anh asked Codo to read only this report, without scanning the two repos:
  `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator\research\CBM_CG\A_Q_RESEARCH_REPORT_OPEC4.md`
- Codo read exactly the report file and did not scan:
  - `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator\research\CBM_CG\CBM`
  - `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\8. ToolA\project-orchestrator\research\CBM_CG\CG`

## Report Understanding Snapshot

- Report compares [A] and [Q] against CBM and CodeGraph.
- Main thesis:
  - Graph does not replace RAG; graph adds structural code understanding.
  - [A] currently has regex/text/limited AST tools but lacks real graph, BFS call chain, LSP/type-aware resolution, route detection, dead-code detection, architecture overview, diff impact mapping, and cross-service linking.
  - [Q] remains semantic/memory layer but should gain BM25/FTS5 and possibly structural graph merge.
  - Recommended approach is not direct extraction/wrapping of C or TypeScript runtimes; instead study algorithms and reimplement in Python with tree-sitter bindings and SQLite/FTS5.

## Next Intended Step

- Use `council-brainstorm-loop` after clarification:
  - verify OpeC4 report claims;
  - identify risks/unknowns from report-only evidence;
  - produce a detailed upgrade plan for [A]/[Q] integration;
  - keep boundary clear: no scanning CBM/CG repos unless Anh explicitly authorizes it.
