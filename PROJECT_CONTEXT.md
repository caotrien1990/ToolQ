# Project Context

This file is generated for CA routing. Read it before opening source files.

- Root: `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ`
- Generated: 2026-07-24T22:00:39
- Files indexed: 9189

## First Actions

1. `cache_status` -> `get_project_summary` -> (if has_session_log) `get_usage_stats`
2. Navigate: `find_symbol(name)` -> lay range_id -> `read_file_range` (<=200 lines)
3. KHONG doc `.orchestrator_cache/INDEX.json` raw -- dung tool query
4. Sau write: `validate_file` -> `cache_delta`

## Search Routing

| Goal | Tool | Use search_code when |
|------|------|----------------------|
| Find function/class def | `find_symbol` | find_symbol misses |
| Filter files by group/LOC | `query_index` | -- |
| Find callers/imports | `search_code` | always valid |
| Regex pattern search | `search_code` | always valid |

Guardrail: NOT first tool in session -- NOT replacing find_symbol for defs -- escape `.()+-` in regex

## Groups

- `config`: 8289 files, 910251 LOC
- `doc`: 521 files, 31642 LOC
- `script`: 42 files, 1425 LOC
- `source`: 205 files, 43669 LOC
- `test`: 21 files, 3603 LOC
- `unknown`: 111 files, 10024 LOC

## Highest Value Files

- `bin/clm_librarian_api.py` | group `source` | lang `python` | LOC 3298 | weight 15: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_lib/routes_write.py` | group `source` | lang `python` | LOC 1763 | weight 15: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_lib/routes_read.py` | group `source` | lang `python` | LOC 1432 | weight 15: large_file: use symbols, search, or bounded ranges before full read
- `qsleep/bin/clm_qnight_runner.py` | group `source` | lang `python` | LOC 769 | weight 15: large_file: use symbols, search, or bounded ranges before full read
- `qsleep/controller/loop_orchestrator.py` | group `source` | lang `python` | LOC 808 | weight 15: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_folder_watcher.py` | group `source` | lang `python` | LOC 613 | weight 14: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_librarian_capture.py` | group `source` | lang `python` | LOC 647 | weight 14: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_gemma_cluster_candidate.py` | group `source` | lang `python` | LOC 539 | weight 13: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_gemma_audit.py` | group `source` | lang `python` | LOC 710 | weight 13: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_qwen_verify_runner.py` | group `source` | lang `python` | LOC 604 | weight 13: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_zone_migration.py` | group `source` | lang `python` | LOC 464 | weight 12: symbol_routed: use function/class refs from INDEX first
- `bin/clm_librarian_distill.py` | group `source` | lang `python` | LOC 624 | weight 12: large_file: use symbols, search, or bounded ranges before full read
- `staging/q-hardening/retro_lock_1_1_to_1_4/context_benchmark/OPEC1_TEMP_FULL.json` | group `config` | lang `json` | LOC 3127 | weight 11: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_machine_cluster_report.py` | group `source` | lang `python` | LOC 464 | weight 11: symbol_routed: use function/class refs from INDEX first
- `bin/clm_librarian_vector.py` | group `source` | lang `python` | LOC 484 | weight 11: symbol_routed: use function/class refs from INDEX first
- `bin/clm_librarian_ingest_path_test.py` | group `source` | lang `python` | LOC 759 | weight 11: large_file: use symbols, search, or bounded ranges before full read
- `staging/q-hardening/retro_lock_1_1_to_1_4/context_benchmark/OPEC1_TEMP_RESULTS.json` | group `config` | lang `json` | LOC 5077 | weight 10: large_file: use symbols, search, or bounded ranges before full read
- `bin/clm_guardrail_recommendation.py` | group `source` | lang `python` | LOC 417 | weight 10: symbol_routed: use function/class refs from INDEX first
- `bin/clm_guardrail_review_packet.py` | group `source` | lang `python` | LOC 422 | weight 10: symbol_routed: use function/class refs from INDEX first
- `staging/q-hardening/retro_lock_1_1_to_1_4/context_benchmark/run_hermc2_benchmark.py` | group `source` | lang `python` | LOC 401 | weight 10: symbol_routed: use function/class refs from INDEX first

## Entrypoints


## Hotspots

- `bin/clm_librarian_api.py`: complexity 513, 3298 LOC, group `source`
- `bin/clm_lib/routes_write.py`: complexity 422, 1763 LOC, group `source`
- `bin/clm_lib/routes_read.py`: complexity 288, 1432 LOC, group `source`
- `qsleep/bin/clm_qnight_runner.py`: complexity 249, 769 LOC, group `source`
- `qsleep/controller/loop_orchestrator.py`: complexity 184, 808 LOC, group `source`
- `staging/q-hardening/retro_lock_1_1_to_1_4/context_benchmark/OPEC1_TEMP_FULL.json`: complexity 161, 3127 LOC, group `config`
- `bin/clm_folder_watcher.py`: complexity 133, 613 LOC, group `source`
- `bin/clm_librarian_capture.py`: complexity 108, 647 LOC, group `source`
- `bin/clm_gemma_cluster_candidate.py`: complexity 107, 539 LOC, group `source`
- `bin/clm_gemma_audit.py`: complexity 99, 710 LOC, group `source`

## Deterministic Rules

- No internal AI/model/proxy tools are required.
- No crawler tools are part of this workflow.
- Preserve human-language text unless the user requests rewriting or translation.
- Treat files over 500 LOC as large: read symbols or bounded ranges first.
- Never read `.orchestrator_cache/INDEX.json` raw -- use `get_project_summary` or `query_index`.
- Use `find_symbol` before `read_file_range` for large files (>500 LOC).
