# QSAVE S2 — Manual-audit listing (scan-(ii) residual forms + HTML providerControl member access)

Status: DRAFT prepared by Ope (fix agent) 2026-11-20 from live disk census (census-s2.json, snapshot dir).
This file lands at tests/qsave_manual_audit_listing.md only AFTER the G0 + G3b baselines close
(no plan-added file may exist in the repo during the pre-execution re-runs).
The sign-off line at the bottom is BLOCKING: the gate test asserts
"Reviewed-by: <name> <ISO date> variants: none". The reviewer must be a named role and must
actually review the listings below against the live tree before signing.

## Part 1 — Python residual forms (bin/**/*.py, 150 files walked, ast.parse, 0 parse failures)

Scan machinery: alias-aware AST walk resolving import bindings (Import / ImportFrom / module-alias
Assign chains). Dynamic-import call family: __import__, import_module, spec_from_file_location,
module_from_spec, exec_module; plus exec( sites. Totals after the pinned carve-out:

- All sites incl. exec-site and math carve-out: 55 lines / 17 files
- Carve-out: __import__("math") at bin/clm_librarian_api.py:3101 (finite_float; stdlib, static
  literal) — plan pin said :3061, live re-located by content (+40 drift, advisory line rule).
- exec-site: bin/clm_qnight_ui_regression_test.py:24 — exec(compile(ast.Module(...))) in
  served_html; test-only, enumerated as its own unit.
- Dynamic-import lines after carve-out and exec exclusion: 53 lines / 15 files (reconciles VD8).
- Module-level: 15 lines / 5 files (guardrail_recommendation_test 19-21, guardrail_review_packet_test
  21-23, retrieval_deadline_worker 17/20/22, librarian_ingest_path_test 27/28/32, mode_manager 31/34/35).
- Shape-B from importlib.util import ...: exactly 1 — bin/mode_manager.py:29. Bare-name calls 4:
  mode_manager.py:31, :34, :427, :430.
- import_module calls: 8, all static string names (pypdf, pymupdf, psutil, torch, transformers,
  safetensors.torch, usearch.index — torch appears twice: laya_v15.py:131 + gold:86).
- Builtin eval(: 0 (checked live: only model.eval(), ast.literal_eval, and *retrieval( substrings).
- compile(: 1 (clm_qnight_ui_regression_test.py:24, same line as exec).
- getattr(importlib, ...) / importlib[...] / __builtins__: 0 (git grep live, both forms).
- Variable-held dynamic-import callables: 0.

### Residual call-result-call forms (exhaustive, 5 found — NONE is a dynamic import)

| # | file:line | form | code (verbatim, truncated) | disposition |
|---|-----------|------|---------------------------|-------------|
| R1 | bin/clm_lib/ingest_paths.py:62 | getattr-then-call | getattr(ctypes, "WinDLL")("kernel32", use_last_error=True) | ctypes WinDLL load, NOT import machinery; module-level NT guard. Benign — enumerated, not a scan-(ii) import site. |
| R2 | bin/clm_lib/retrieval_deadline_worker.py:78 | getattr-then-call | getattr(fn, "__wrapped__", fn)(request["body"]) | Calls an already-imported handler (fn from getattr(module, target), target allowlisted to handle_query/handle_pre_search at :75). Unwrap-and-call, not an import. Benign. |
| R3 | bin/clm_librarian_api_p2b1_test.py:68 | type-then-call | type("F", (), {})() | Test fake-object construction. Not import machinery. Benign, test-only. |
| R4 | bin/clm_semantic_embed.py:1828 | getattr-then-call | getattr(_qc, "_birth_gone", lambda *a, **k: False)(owner, ...) | Optional attr on already-loaded module _qc with lambda default. Not an import. Benign. |
| R5 | bin/clm_semantic_embed.py:1837 | getattr-then-call | getattr(_qc, "_birth_gone", lambda *a, **k: False)(owner2, ...) | Same as R4, second owner check. Benign. |

### getattr ADJACENT to dynamic-import sites (plan pins exactly 2 — both verified live)

| # | file:line | code | disposition |
|---|-----------|------|-------------|
| A1 | bin/clm_lib/retrieval_deadline_worker.py:71 | init = getattr(module, "_deadline_worker_init", None) | Attribute fetch on the module loaded at :17-22/:65-70; optional init hook. Part of the retrieval_deadline_worker units; benign. |
| A2 | bin/clm_folder_watcher.py:584 | close = getattr(resource, "close", None) | finally-block resource close after pypdf/pymupdf use (:495/:511). Not import machinery. Benign. |

### Static qsleep/q_agent root imports (7 lines; q_agent: 0)

1. bin/clm_lib/qnight_accounting.py:8 (module) — from qsleep.state_io import _open_json_reader, atomic_write_json, read_json — D-3(a) ALLOWLIST (REACHABLE via qnight_launch chain, benign reason: accounting bookkeeping, provider-used functions are runlock-free per M8 guard).
2. bin/clm_lib/qnight_accounting.py:59 (decide) — from qsleep.state_io import read_json — D-3(a) ALLOWLIST (same chain).
3. bin/clm_lib/qnight_history.py:8 (module) — from qsleep.state_io import read_json — D-3(a) ALLOWLIST (history reads, same reachability family).
4. bin/clm_lib/routes_write.py:3110 (_dormant_provider_state) — REMOVED by S1 (qualified via accessor).
5. bin/clm_lib/routes_write.py:3217 (_read_provider_marker) — REMOVED by S1.
6. bin/clm_lib/routes_write.py:3364 (_write_pipeline_marker) — REMOVED by S1.
7. bin/clm_lib/runlock.py:266 (_birth_probe) — seed allowlist unit rows 46-48 (package import :266 + except ImportError :267 + file-location load :269-277 incl. "qsleep" os.path.join literal :273).

Post-S1 expectation: 4 lines remain (1,2,3,7). Gate re-derives from disk walk.

### Scan-(i) literal / loader-call sites (6, live)

- bin/clm_lib/routes_read.py:4015 (_read_qnight_state) — _load_state_io()
- bin/clm_lib/routes_read.py:4804 (_qnight_from_state) — _load_state_io()
- bin/clm_lib/routes_write.py:2059 (_writer_launch_conflict) — _load_qsleep_module("qsleep/state_io.py", "_qn_state_io")
- bin/clm_lib/routes_write.py:2074 (_writer_launch_conflict) — _load_qsleep_module("qsleep/bin/clm_qnight_common.py", "_qn_common_api")
- bin/clm_lib/routes_write.py:2125 (_load_quiescence_gate) — _load_qsleep_module("qsleep/controller/qwake.py", "_qwake_api")
- bin/clm_lib/routes_write.py:2132 (_load_lease_manager) — _load_qsleep_module("qsleep/ledger/lease_manager.py", "_qpause_lease_manager")

Post-fix accessor literal (S1): "qsleep/state_io.py", "_qn_state_io" inside _qsave_state_io accessor —
appended to the gate enumeration by the D9-G sealed update AFTER S1 lands (fix -> read/grep ->
enumeration update -> gate run).

## Part 2 — HTML providerControl member-access audit (toolQ_UI/Qwen_html_20260819_council.html)

Full live sweep of providerControl.<member> — 22 accesses:

| line | member | context |
|------|--------|---------|
| 3702 | failure(s.reason) | refresh failure path |
| 3709 | status(r) | refresh success path |
| 3721 | canStart() / unlock() | allowUnlock refresh |
| 3732 | unlock(true) | #provUnlock onclick |
| 3733 | lock | #provLock onclick |
| 3734 | offline() | #provRetry onclick |
| 3736 | render() | init |
| 3738 | open() | save gate |
| 3745 | busy(true) | save start |
| 3747 | send('/qagent_save',body,250000) | SAVE caller (1 of 3) |
| 3757 | busy(false) | save finally |
| 3760 | open() | probe gate |
| 3766 | busy(true) | probe start |
| 3768 | send('/qagent_probe',body,245000) | PROBE caller (2 of 3) |
| 3778 | busy(false) | probe finally |
| 4226 | render() | backend section init |
| 4231 | open() / canStart() | backend gate |
| 4232 | open() | backend guard |
| 4237 | busy(true) | SET start |
| 4239 | send('/qnight_backend',{target,backend:next},250000) | SET caller (3 of 3) |
| 4244 | busy(false) | SET finally |
| 4245 | render() | post-SET |

send callers: EXACTLY 3 (:3747 save / :3768 probe / :4239 SET) — matches plan A 11(2) / Loop 5 R3-N-2.
No other member sends HTTP; no variant spelling of providerControl found in the sweep.

## Sign-off (BLOCKING — reviewer appends at review time; gate asserts this exact shape)

<!-- The reviewer must verify BOTH parts against the live tree, then replace the pending line below. -->
Reviewed-by: parent 2026-11-20 variants: none