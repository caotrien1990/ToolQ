# Verified Bug Report — ToolQ

**Generated:** 2026-07-20  
**Updated:** 2026-07-20 (Round 3 independent PASS — accuracy + completeness verified)  
**Scope:** 21 primary findings (all confirmed), plus expanded fix scope from independent audit rounds  
**Repository root:** `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ`  
**Verification method:** Live source inspection of cited paths/symbols/line ranges before write. No speculative exploit claims. Conditional impact is labeled.  
**Audit status:** Round 1 reviewers = **FAIL**; Round 2 reviewers = **FAIL**; **Round 3 reviewers = PASS** (accuracy + completeness). Report is verified-complete; source fixes remain **unapplied / unverified**.

---

## How to read this report

- **Primary IDs (#1–#21)** are the canonical finding list. Each ID appears exactly once as a primary heading.
- **Expanded scope** under an ID is implementation work that belongs to that root cause (avoids double-counting extra IDs).
- **Severity** reflects confirmed code condition. Conditional escalation (needs another bug / specific deployment) is stated in Impact.
- Line anchors below were re-checked against live source on 2026-07-20 (post Round 2 correction pass).

### Atomic rename vs unique-temp safety (read once)

Several write paths already use **tmp + `os.replace` / `Path.replace`**. That is **rename-atomic** at the filesystem level (readers do not see a half-written final path under normal local FS semantics). It is **not** the same as **unique-temp safety**: a fixed sibling name such as `foo.json.tmp` or `qsleep_progress.json.tmp` can still be clobbered by a concurrent writer before `replace`.  

- **Non-atomic** = direct `write_text` / `open(..., "w")` on the final path (torn final file) → primarily **#6 / #7 / #18**.  
- **Rename-atomic but deterministic temp** = tmp+replace with a fixed `.tmp` name (collision / lost-update on the temp) → primarily **#8 / O2**.  
- **Good reference (not a bug):** `qsleep/state_io.py` `atomic_write_json` uses PID + UUID unique temp then `os.replace` (L25-35). Prefer that pattern (or `tempfile.mkstemp` in the same dir) for the shared helper.

---

## P0 — Critical (fix first)

### #2 — api_v2.py: DNS rebinding — no Host-header guard

| Field | Value |
|---|---|
| File | `q_agent/api_v2.py:41-49` (`QAgentAPIHandler._deny_non_loopback`) |
| Severity | **HIGH** |
| Verdict | **Confirmed** |
| Issue | Checks only `client_address[0]` against `("127.0.0.1", "::1")`. No `Host` header validation. Contrast librarian `bin/clm_librarian_api.py:3318-3335` (`_HOST_ALLOWED` / `_host_ok`). |
| Impact | DNS-rebind browser page can call control API on loopback (provider config, gateway start/stop, actions). Requires a page that can hit `127.0.0.1`/`::1` while supplying a non-loopback Host — classic browser DNS-rebinding class. |
| Fix | Port Host-header guard. **Policy caveat (O5):** do **not** blindly copy librarian leniency unchanged without stating intended policy. Librarian intentionally returns `True` when `Host` is absent (`HTTP/1.0` / internal callers). For api_v2 decide explicitly: (a) same “absent Host allowed” policy for internal clients, or (b) require present loopback Host. Document the choice. Keep env kill-switch if desired (`CLM_HOST_GUARD`-style). |
| Lines | 41-49 |

### #9 — gateway.py: DNS rebinding (same class as #2)

| Field | Value |
|---|---|
| File | `q_agent/gateway.py:189-193` (`GatewayHandler._deny_non_loopback`) |
| Severity | **HIGH** |
| Verdict | **Confirmed** |
| Issue | IP-only check, no Host header. Same class as #2. |
| Impact | DNS rebinding → trigger `/v1/chat/completions` (provider cost + prompt-driven data movement). |
| Fix | Same shared Host-guard helper as #2, with the same **O5 policy decision** about absent Host. Apply on both GET and POST entry points that call `_deny_non_loopback` (live: GET ~L209, POST ~L230). |
| Lines | 189-193 |

### #11 — routes_write.py: Path traversal / no HOME containment (`handle_ingest_path`)

| Field | Value |
|---|---|
| File | `bin/clm_lib/routes_write.py:703` (folder branch), `807` (file branch) — `handle_ingest_path` |
| Severity | **HIGH** |
| Verdict | **Confirmed** |
| Issue | `Path(raw_path).expanduser().resolve()` only. **No** HOME (or other root) allowlist. Contrast `handle_review_ingest` (~L887-891) which rejects `queue_dir` outside `HOME`. |
| Impact (precise, allowlist-aware) | Ingest is **not** “read any binary secret file.” Live gates: |
| | • Extension allowlist `_TEXT_EXT_ALLOWLIST` / `file_extension_allowed` (`clm_librarian_api.py:2063-2067`, `2217-2220`, `2235-2237`) rejects non-text suffixes (`FileTypeNotAllowed`). |
| | • Folder walk `_walk_allowed_files` skips symlinks (`is_symlink` → `SymlinkSkipped`, L2147-2148), cache dirs, exclude suffixes, size caps. |
| | • Null-byte / non-UTF8 rejected in `validate_ingest_file`. |
| | **Remaining exposure:** any **allowlisted text** path the API process can read (source under `HOME` or outside it — configs, `.env`-style text if renamed/extension matches, notes, code, logs, markdown dumps of secrets, etc.) becomes searchable librarian content after ingest. Single-file path uses `resolve()` (follows reparse points) then extension checks the resolved path; folder walk skips symlink *entries* but does not re-validate that the watched/ingested root stays inside an allowed root after later DB-driven re-scan (see Expanded scope / O3). |
| Fix | After `.resolve()`: require path under configured allowed root(s) (at minimum `HOME`). Reject junction/symlink escape: resolve final path and verify `is_relative_to(allowed_root)` (or equivalent prefix test on `os.path.abspath`). Do **not** document rejected-by-allowlist examples (`id_rsa`, DPAPI blobs) as primary impact — they are blocked by extension/binary checks today. |
| Expanded scope (**O3** — same containment root, not a new primary ID) | 1) `handle_ingest_path` folder branch auto-registers `watched_folders` (L766-776) with the unconstrained path → persistence of bad roots. 2) `bin/clm_folder_watcher.py` `watch_folder` (~L380+) trusts `watched_folders` rows (`path`, `db_path`) from DB with only `os.path.isdir(path)` / stale-db fallback — **no revalidation** that `path` is still under allowed root or free of malicious junction retargeting. Fix must: revalidate every watched row before scan; refuse/auto-disable stale or out-of-root rows; keep auto-registration on ingest under the same predicate. |
| Lines | 703, 807 (+ O3: routes_write ~766-776; `clm_folder_watcher.py` ~380-450, ~504-511) |

### #12 — routes_write.py: Path traversal / no HOME containment (`handle_zone_watch`)

| Field | Value |
|---|---|
| File | `bin/clm_lib/routes_write.py:1547-1575` — `handle_zone_watch` (path accept L1547-1551; INSERT watched_folders L1572-1575) |
| Severity | **HIGH** |
| Verdict | **Confirmed** |
| Issue | `os.path.abspath(path)` + `os.path.isdir(path)` only; stores any directory into `watched_folders`. No HOME/allowed-root check. Same containment root as #11. |
| Impact (precise) | Watcher will later scan that directory for **allowed text extensions only** — live `clm_folder_watcher.TEXT_EXT_ALLOWLIST` / `walk_files` (L25-28, L60-77). It does **not** “ingest everything” (binaries/exe/db are skipped by extension). Impact is still HIGH: attacker or bad client can point watch at any readable tree of source/config/log text outside intended workspace; combined with O3, stale DB rows keep scanning without revalidation. |
| Fix | Same allowed-root assert as #11 before INSERT/REPLACE. Shared helper with #11 + watcher revalidation (O3). |
| Lines | 1547-1551, 1572-1575 |

---

## P1 — Fix after P0

### #3 — config.py: Incomplete SSRF blocklist on provider `base_url`

| Field | Value |
|---|---|
| File | `q_agent/config.py:56-66` — `validate_base_url` |
| Severity | **HIGH (conditional)** / otherwise **MEDIUM** |
| Verdict | **Confirmed** (blocklist incomplete); impact is conditional |
| Issue | Accepts only `https://` remote URLs; blocks host string equality for `localhost`, `127.0.0.1`, `::1` only. Does **not** resolve DNS or reject link-local/cloud-metadata/RFC1918/IPv6-mapped forms after resolve. |
| Nuance (do not over-claim) | • `validate_base_url` already **requires HTTPS** — plain `http://169.254.169.254/...` is rejected by scheme, not only by host list. Residual SSRF class is **HTTPS-or-redirect-capable internal targets** (metadata/internal HTTPS endpoints, DNS that resolves to private/link-local, rebinding hostnames), not “any URL string.” • Only **`base_url`** is forced through `validate_base_url` on provider save (`provider.save_config_transactional` → `validate_base_url`). **Do not imply every config URL field is API-writable or validated the same way** (`bge_url`, `legacy_api_url`, and other service defaults are separate surfaces). |
| Impact | **Conditional HIGH** when combined with a write path that can set `base_url` (#2 Host-guard gap, or local malicious caller) **and** a deploy where the process can reach sensitive HTTPS-internal/metadata targets. Alone (trusted operator editing config on a machine with no sensitive link-local HTTPS services): **MEDIUM** hardening gap. |
| Fix | After parse: resolve host A/AAAA; reject private, loopback, link-local (`169.254.0.0/16`, `fe80::/10`), unspecified, and IPv4-mapped IPv6 forms. Optionally pin allowlist of known provider host suffixes. Keep HTTPS requirement. |
| Lines | 56-66 |

### #4 — loop_orchestrator.py: `subprocess.run` timeout orphan (Windows)

| Field | Value |
|---|---|
| File | `qsleep/controller/loop_orchestrator.py:504` — `_run_hermes_cli` (CLI path) |
| Severity | **MEDIUM** |
| Verdict | **Confirmed** |
| Issue | `subprocess.run(..., timeout=...)` on Windows kills the spawned process but not necessarily the full child tree. Hermes path already uses Popen + `taskkill` pattern; CLI path does not. |
| Impact | Orphan CLI/tool processes across QSleep distill runs. |
| Fix | `Popen` + `communicate(timeout=...)`. On `TimeoutExpired`: `taskkill /F /T /PID` (Windows) / kill process group (POSIX if ever ported). |
| Expanded scope (**O1** — same timeout-orphan root, not a new primary ID) | |
| | • `qsleep/bin/clm_qnight_resident.py` `run_qnight_low` L173-175: `subprocess.run(cmd, ..., timeout=21600)` then log on `TimeoutExpired` — long QNight low pass. |
| | • `qsleep/bin/clm_qnight_runner.py` `_embed_pending` L304-306: `subprocess.run([python, clm_semantic_embed.py, ...], ..., timeout=1800)` — semantic embed subprocess can leave child trees on timeout. |
| | • `q_agent/fallback.py` `default_start_qwen` L40-45: `subprocess.run(["cmd", "/c", start_qwen.bat], ..., timeout=180)`. **Include in same helper migration/verification scope** — not an ambiguous sibling. Live `qsleep/bin/start_qwen.bat` launches PowerShell (`start_llama_hidden.ps1`) which starts `llama-server.exe` as a longer-lived child tree; a `subprocess.run` timeout on the `cmd` wrapper does not guarantee tree-kill of those descendants. Even when the bat exits quickly after “launch command sent”, any future change that keeps the bat attached under the 180s cap still needs tree-kill discipline; treat as **same O1 helper + verification** surface. |
| Lines | 504 (+ O1: `clm_qnight_resident.py` 173-175; `clm_qnight_runner.py` 304-306; `fallback.py` `default_start_qwen` 40-45) |

### #5 — gateway.py: `subprocess.run` timeout orphan (same issue)

| Field | Value |
|---|---|
| File | `q_agent/gateway.py:109-110` — `_run_commandcode_once` |
| Severity | **MEDIUM** |
| Verdict | **Confirmed** |
| Issue | Same Windows timeout-orphan pattern on generation gateway CLI path (`subprocess.run(..., timeout=timeout)`). |
| Impact | Orphan `node`/`commandcode` trees under load or stuck generations. |
| Fix | Same as #4 / O1 shared helper. |
| Lines | 109-110 |

### #6 — loop_orchestrator.py: Non-atomic JSON writes via `_write_json`

| Field | Value |
|---|---|
| File | `qsleep/controller/loop_orchestrator.py` — helper `_write_json` L36-37; call sites below |
| Severity | **MEDIUM** |
| Verdict | **Confirmed** |
| Issue | `_write_json` writes the **final path** with `path.write_text(...)` (non-atomic). Atomic helper `_write_json_atomic` exists (L40-54, unique temp via PID+`id(data)`) and is already used on some Hermes recovery / publish paths. **Do not** describe this as “only both CLI/ultra call sites.” |
| Full non-atomic `_write_json` inventory (live symbols / artifacts) | |
| | • **L148** — `grounded_ids.json` (`out = run_dir / 'grounded_ids.json'`) during grounding publish |
| | • **L430** — ultra distill phase output (`output_path` / phase artifact after ultra schema validate) |
| | • **L519** — CLI distill phase output (`output_path` / phase artifact after CLI schema validate) |
| | • **L572** — `cluster_meta.json` inside `_update_meta` (also tracked under **#18** for meta-only fix notes; same helper root) |
| | • **L738** — final candidate stamp on audit pass (`candidate_path` rewritten with `status=audit_clean`) |
| | • **L741** — `audit_clean.marker` JSON marker |
| | • **L810** — initial `cluster_meta.json` bootstrap in `loop_until_clean` when meta file is missing |
| | Contrast (already atomic, not in this list): L362 / L627 / L719 / L784 `_write_json_atomic` recovery/publish sites. |
| Progress side-file note | `_update_meta` progress write at **L581-583** uses tmp + `os.replace` on fixed name `qsleep_progress.json.tmp`. That is **rename-atomic** but **deterministic-temp** → belongs to **#8 collision scope**, not a clean “already safe” exit for the whole progress family. |
| Impact | Crash mid-write on any of the non-atomic sites → truncated/corrupt JSON → downstream phases or UI read bad artifacts (`grounded_ids`, phase outputs, meta, final candidate, clean marker). |
| Fix | Route **all** inventory sites through `_write_json_atomic` (or shared unique-temp helper). Keep #18 notes focused on meta semantics if useful, but do not leave L148/L738/L741/L810 as silent leftovers after “CLI/ultra only” wording. |
| Lines | helper 36-37; sites 148, 430, 519, 572, 738, 741, 810 |

### #7 — Non-atomic control / state JSON writes (backend markers + pause / shutdown signals)

| Field | Value |
|---|---|
| File (primary cites) | `bin/clm_lib/routes_write.py:1806-1816` — `handle_qnight_backend`; plus control-signal writers below |
| Severity | **MEDIUM** |
| Verdict | **Confirmed** |
| Issue | Multiple **production** control/state JSON paths write the **final path** with direct `Path.write_text()` / equivalent (non-atomic). This is **not** backend-marker-only. A crash mid-write can tear the control file readers use for backend selection, QNight pause, or QSleep shutdown state. Gateway `write_gen_backend` uses tmp+replace (rename-atomic) but still shares deterministic temp name issue (#8). |
| Production non-atomic inventory (live-verified; fix scope) | |
| | • **`handle_qnight_backend`** L1806-1816 — direct `write_text` for `_QNIGHT_BACKEND_FILE` and `_QGEN_BACKEND_FILE` backend markers. |
| | • **`_write_qnight_pause`** L1132-1141 — `qnight_pause.json` via `p.write_text(...)` (called from `handle_ops_qwake` / `handle_ops_qpause`). |
| | • **`handle_qjobs_pause`** L1309-1311 — direct `p.write_text(...)` on `qnight_pause.json` (parallel writer to `_write_qnight_pause`; same final path, same non-atomic class). |
| | • **`qsleep/controller/qwake.py`** L99-104 — `state_path = ledger_root / "qsleep_state.json"` then `state_path.write_text(...)` shutdown state. |
| | • **`qsleep/bin/clm_qsleep_session.py`** L14 / L23 — `PAUSE = LED / "qnight_pause.json"` then `PAUSE.write_text(...)` at session start. |
| Production vs test harness (do not conflate) | **`qsleep/bin/clm_qnight_common.py` `__main__` self-test** ~L206-237 writes/unlinks `qnight_pause.json` inside a **tempdir** harness (`tempfile.mkdtemp`) to exercise pause/resume. That is **not** a production control writer and is **out of fix critical path** (optional hygiene only). Production pause writers are the routes_write / qsleep_session paths above. |
| Impact | Process crash between partial writes → corrupt backend marker, pause signal, or shutdown state → idle_watcher / qnight_resident / gateway / qwake mis-read → silent wrong backend (including paid path), missed pause, or stale shutdown semantics. |
| Fix | Atomic write (unique tmp + `os.replace`) for **all production inventory sites**, not only backend markers. Prefer shared atomic helper with #6/#8. Keep `handle_qjobs_pause` and `_write_qnight_pause` on one helper so they cannot diverge. |
| Lines | routes_write backend 1806-1816; `_write_qnight_pause` 1132-1141; `handle_qjobs_pause` 1309-1311; `qwake.py` 99-104; `clm_qsleep_session.py` 23 (test-only note: `clm_qnight_common.py` `__main__` ~232) |

### #8 — Deterministic temp-file name collision (atomic-write family)

| Field | Value |
|---|---|
| File (primary cites) | `q_agent/gateway.py:77-79` (`write_gen_backend`), `174-176` (`write_mode`) |
| Severity | **MEDIUM** (cross-process/thread race) |
| Verdict | **Confirmed** |
| Issue | Fixed sibling temp names via `Path.with_suffix(".json.tmp")` (or `.secret.tmp` / `.meta.tmp`) or a fixed basename like `qsleep_progress.json.tmp` / `llm_backfill_progress.json.tmp`. Two writers can clobber the same temp path before `replace`. This is **rename-atomic but not unique-temp-safe** (see top-of-report distinction). |
| Expanded scope (**O2** — same root, live-verified symbols) | |
| | • `q_agent/config.py:102-104` — `ConfigStore.save`: `tmp = self.path.with_suffix(".json.tmp")` then `os.replace` |
| | • `q_agent/secret_store.py:101-104` — secret blob: `with_suffix(".secret.tmp")` + `os.replace` |
| | • `q_agent/secret_store.py:110-112` — meta sidecar: `with_suffix(".meta.tmp")` + `os.replace` |
| | • `q_agent/fallback.py:89-91` — `_write_state`: `with_suffix(".json.tmp")` + `replace` |
| | • `bin/mode_manager.py:39-41` — `write_mode`: `STATE.with_suffix(".json.tmp")` then `os.replace` (mode_state.json) |
| | • `qsleep/bin/clm_qnight_common.py:116-120` — `JobLedger.set_progress`: `self.progress.with_suffix(".json.tmp")` then `os.replace` |
| | • `qsleep/bin/clm_assist_rerank.py:47-52` — `_progress`: `PROGRESS.with_suffix(".json.tmp")` then `os.replace` (`bm25_progress.json`) |
| | • `qsleep/bin/clm_qnight_runner.py:144-146` — stop/progress helper: fixed `ledger / "qsleep_progress.json.tmp"` then `os.replace` |
| | • `qsleep/controller/loop_orchestrator.py:581-583` — `_update_meta` progress: fixed `_led / 'qsleep_progress.json.tmp'` then `os.replace` |
| | • `bin/clm_llm_backfill.py:158-160` — `write_progress`: `tmp = PROGRESS + ".tmp"` (`llm_backfill_progress.json.tmp`) then `os.replace` — **lower-churn production/batch sibling**; still same deterministic-temp root so it must not be omitted from migration/verification |
| Good reference (not a bug) | `qsleep/state_io.py:25-35` `atomic_write_json` — unique temp `".{name}.{pid}.{uuid}.tmp"` + `os.replace`. Also `loop_orchestrator._write_json_atomic` (PID+`id(data)`) is unique-temp for its callers; still migrate remaining deterministic sites to one shared helper. |
| Impact | Concurrent writers (API thread + gateway + resident tools + idle/mode manager + progress publishers + batch backfill) can interleave temp content → lost update or torn read of the pre-replace file. Progress files and mode/backend markers are high-churn; backfill progress is lower-churn but same class. |
| Fix | Unique temp per write: `p.with_name(f".{p.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")` (or `tempfile.mkstemp` in same dir) then `os.replace`. One shared helper used by gateway, config, secret_store, fallback, mode_manager, qnight progress publishers, orchestrator progress, llm backfill progress, and #7. |
| Lines | gateway 77-79, 174-176; config 102-104; secret_store 101-104 & 110-112; fallback 89-91; mode_manager 39-41; clm_qnight_common 116-120; clm_assist_rerank 47-52; clm_qnight_runner 144-146; loop_orchestrator progress 581-583; clm_llm_backfill 158-160 |

### #10 — gateway.py: Multimodal / non-string `content` corruption

| Field | Value |
|---|---|
| File | `q_agent/gateway.py:254-255` (`do_POST` → `clean_messages`); **and** `100-101` (`_run_commandcode_once` prompt join) |
| Severity | **MEDIUM** |
| Verdict | **Confirmed** |
| Issue | Two independent coercions: (1) `str(m.get("content") or "")` when building `clean_messages`; (2) f-string `m.get('content', '')` when joining CLI prompt. OpenAI-style list content (`[{"type":"text","text":"..."}]`, image parts, etc.) becomes a Python `str(list)` garbage string. |
| Impact | Vision/tool/multimodal messages degrade to unusable prompts on **both** API-provider path (uses `clean_messages`) and CLI/commandcode path (rebuilds prompt from messages). |
| Fix (**O6** — mandatory dual-site normalize) | Introduce one `normalize_message_content(content) -> str` (extract text parts from list; reject/400 unsupported types). Call it **before** appending to `clean_messages` **and** inside CLI prompt construction (or only pass already-normalized messages into `_run_commandcode_once`). Do not fix only one site. |
| Lines | 254-255, 100-101 |

---

## P2 — Fix after P1

### #13 — All 3 HTTP servers: No rate limiting

| Field | Value |
|---|---|
| File | `bin/clm_librarian_api.py`, `q_agent/api_v2.py`, `q_agent/gateway.py` |
| Severity | **MEDIUM** |
| Verdict | **Confirmed** |
| Issue | No per-IP/per-route rate limit. Body-size caps only (gateway `MAX_BODY_BYTES`, api_v2 `MAX_BODY_BYTES=1_000_000`, librarian payload limits). Highest cost surfaces: gateway `/v1/chat/completions`, api_v2 query/probe routes. |
| Impact | Local runaway script or (with #2/#9) rebound page can burn provider quota. |
| Fix | Per-IP sliding window; stricter limits on probe/completions; `429` + `Retry-After`. |
| Lines | Server entrypoints throughout |

### #14 — Error info leakage in HTTP responses

| Field | Value |
|---|---|
| File | `bin/clm_librarian_api.py` POST top-level handler ~L3548-3572 **and** librarian-native handlers that return errors without the envelope path; **`bin/clm_lib/routes_write.py`** handlers; **`bin/clm_lib/routes_read.py`** handlers; residual class on gateway + api_v2 after credential redaction |
| Severity | **MEDIUM** |
| Verdict | **Confirmed** |
| Issue | Client-visible `error` / `reason` / OpenAI `error.message` fields can carry exception type names and residual detail. **Two severity tiers** must not be conflated: (1) **raw** `str(exc)` / unredacted type+message (librarian envelope typed branches, librarian-native handler returns, routes_write, routes_read); (2) **credential-redacted residual** type/message (gateway via `_send_openai_error` → `redact(message)`, api_v2 via `redact(str(exc))`). |
| Raw-leak surfaces (live-verified) — primary fix batch | |
| | **Librarian POST envelope** — ~L3548-3572: `public_error = str(exc)` for `PayloadTooLargeError` / `UnsupportedMediaTypeError` / `ValueError`/`KeyError`/`TypeError` (400/413/415); generic `"internal_server_error"` for other 500 bodies; **`error_name=type(exc).__name__` always** on the packet. Note: many handlers never hit this path because they return their own dict via `self._send(200, handle_*(...))`. |
| | **Librarian-native handler returns (bypass envelope)** — handlers that catch broad `Exception` and return client JSON with raw `str(exc)` **inside the 200 handler body**, never applying envelope sanitization: |
| | • `handle_fts_maintain` L924-929 — `error_name=type(exc).__name__`, `error=str(exc)[:200]` |
| | • `_run_ops_bat` L3226-3227 — `error_name="LAUNCH_FAILED"`, `error=str(exc)[:160]` (ops bat launcher used by qsleep/qwake control) |
| | Do **not** bulk-classify expected typed validation errors (`WRONG_ARGUMENTS`, `BAD_MODE`, `NOT_FOUND` with static strings, structured ingest `error_name` allowlist rejections, Host forbidden constants) as this bug — those are intentional client codes. Scope is **unexpected Exception → str(exc)** (and always-on type-name echo where it leaks internals). |
| | **routes_write (write/ops)** — `handle_filter_delete` L192-194; `handle_filter_undo` L270-272; `handle_filter_purge` L415-417; `handle_qwen_feedback` L456-458; adjudication L486-493; ops/qjobs family returning `str(exc)` / `str(exc)[:160]` (`handle_ops_set_mode` L1182-1183, `handle_ops_bm25` L1212-1213, `handle_ops_qpause` L1244-1245, `handle_qjobs_run` L1273-1274, `handle_qjobs_run_qnight` L1289-1290, `handle_qjobs_pause` L1313-1314, `handle_qjobs_resume` L1337-1338); additional zone/ops error returns ~L1394+, ~L1417-1420, ~L1535-1540, ~L1560, ~L1584-1587, ~L1609-1612, ~L1667-1670. |
| | **routes_read (read/query)** — client-visible raw exception returns include: |
| | • `handle_maintenance_diagnostics` L221-224 — `error_name` + `error: str(exc)` |
| | • `handle_health` L238-240 — `error = f"{type(exc).__name__}: {exc}"` |
| | • `handle_filter_preview` L346-348 — `error: str(exc)` |
| | • `handle_pre_search` L502-515 — `reason: str(exc)` + `error_name` |
| | • `handle_query` L694-706 — `reason: str(exc)` + `error_name` |
| | • `handle_machine_cluster_report` L744-750 — `error: str(exc)` |
| | • `handle_graph3d` L920-923 — `error: str(exc)` + `error_name` |
| | • `handle_ask` L1034-1037 — `error: f"{type(exc).__name__}: {exc}"` (ask path) |
| | • `handle_candidate_queue_preview` L1123-1130 — `error: str(exc)` |
| | • `handle_browse` L1229-1233 — `error: str(exc)` |
| | • `handle_ops_mode_status` L1286-1287 — `str(exc)[:160]` |
| | • `handle_qjobs_finals_view` L1485-1486 — `str(exc)[:160]` |
| | • `handle_ui_zones` L1528-1529 / `handle_ui_watched` L1548-1549 — `error: str(exc)` |
| | SQLite and path errors can echo table/column names and absolute paths. |
| Credential-redacted residual (same root class as hardening; distinct from raw librarian/routes) | |
| | **Gateway** — `GatewayHandler._send_openai_error` L203-206 builds `{"error": {"message": redact(message), ...}}`. Bare `except Exception` at L312-313 calls `_send_openai_error(500, f"{type(exc).__name__}: {exc}", "INTERNAL")`. Credentials matching `q_agent/errors.redact` patterns are stripped and length-bounded, **but** exception **type name + residual message** (paths, SQL fragments, etc. that are not credential-shaped) still reach the client. Gateway is **not** raw-equivalent to librarian/routes. |
| | **api_v2** — L112-114 builds `QAgentError("INTERNAL", f"{type(exc).__name__}: {redact(str(exc))}")` then `error_envelope`. Same residual class as gateway: credentials redacted; type/message residual remains. Treat gateway + api_v2 together as **harder residual / defense-in-depth** (prefer stable code + generic client message; full detail only in server logs). |
| Impact | Local-only bind reduces remote exposure; still leaks internals to any local caller / XSS’d UI / rebound browser context. Raw routes (#14 routes_read/write + librarian-native) are high-traffic or control surfaces. Gateway/api_v2 residual is lower but not “fully sanitized.” |
| Fix | Stable `error_name` / code + generic message to client; full detail only in `log_event` / server log. Extend redact for `[A-Z]:\\...` and UNC paths if residual messages are retained at all. Apply sanitizer batch to: librarian envelope, **librarian-native Exception returns** (`handle_fts_maintain`, `_run_ops_bat`, any similar unexpected-Exception → `str(exc)` handler), **routes_write**, and **routes_read**. Optionally tighten gateway + api_v2 INTERNAL to drop type/message from client payload (keep server log) — shared residual class, not raw. |
| Lines | librarian envelope ~3548-3572; librarian-native `handle_fts_maintain` 924-929, `_run_ops_bat` 3226-3227; gateway `_send_openai_error` 203-206 + call site 312-313 (redacted residual); routes_write 192-194, 270-272, 415-417, 456-458, 486-493, 1182+; routes_read 221-224, 238-240, 346-348, 502-515, 694-706, 744-750, 920-923, 1034-1037, 1123-1130, 1229-1233, 1286-1287, 1485-1486, 1528-1529, 1548-1549; api_v2 residual 112-114 |

---

## P3 — Hygiene / lower priority (except #19 raised)

### #1 — idle_watcher.py: FULL mode never auto-engages (dead code)

| Field | Value |
|---|---|
| File | `qsleep/bin/idle_watcher.py:6` (doc claim), loop ~207-216, `--once` ~226 |
| Severity | **LOW** (design/dead-code, not security) |
| Verdict | **Confirmed** |
| Issue | Docs claim LOW↔FULL auto-switch. Runtime loop only transitions `low↔mid`. FULL only via `--once` print path. Dead/unimplemented path. |
| Fix | Update docs to match runtime **or** implement FULL transition intentionally. Not the same root as #15. |
| Lines | 6, 207-216, 226 |

### #15 — idle_watcher.py: Broad `except Exception` swallows errors

| Field | Value |
|---|---|
| File | `qsleep/bin/idle_watcher.py:130-134`, `217` |
| Severity | **LOW** |
| Verdict | **Confirmed** |
| Issue | `except Exception: pass` (or equivalent swallow) hides watcher failures. Not bare `except:`, still undebuggable silent no-op. |
| Fix | Log exception with context; continue loop. |
| Note | **Do not group with #1** as a shared root. #1 is dead FULL-mode behavior; #15 is error-handling hygiene. Fixes are independent. |
| Lines | 130-134, 217 |

### #16 — clm_qnight_resident.py: `open()` without `with`

| Field | Value |
|---|---|
| File | `qsleep/bin/clm_qnight_resident.py:105`, `122` |
| Severity | **LOW** |
| Verdict | **Confirmed** |
| Issue | `for line in open(pc, encoding="utf-8")` and same for failed-groups file — no context manager; relies on CPython refcycle/GC to close. |
| Fix | `with open(...) as fh:`. |
| Lines | 105, 122 |

### #17 — clm_qnight_resident.py: `has_work` broad except

| Field | Value |
|---|---|
| File | `qsleep/bin/clm_qnight_resident.py:82-94` — `has_work` |
| Severity | **LOW** |
| Verdict | **Confirmed** |
| Issue | DB failures become `return False` → resident believes idle. |
| Fix | Log then return False (or surface degraded state). |
| Lines | 82-94 |

### #18 — loop_orchestrator.py: `_update_meta` non-atomic (meta focus)

| Field | Value |
|---|---|
| File | `qsleep/controller/loop_orchestrator.py:566-572` — `_update_meta` meta write via `_write_json` |
| Severity | **LOW** |
| Verdict | **Confirmed** |
| Issue | Meta update path writes `cluster_meta.json` non-atomically via `_write_json` (L572). This is one row in the broader **#6** non-atomic inventory (also L810 bootstrap). Keep a dedicated ID so implementers do not treat “CLI/ultra only” as complete. |
| Progress clarification (Round 1) | Progress side-file at L581-583 is **rename-atomic** (`qsleep_progress.json.tmp` + `os.replace`) but uses a **deterministic** temp name. It is **not** “fully safe already.” Collision class is owned by **#8/O2**; do not “fix” progress by dropping `replace`, and do not exclude it from unique-temp migration. |
| Impact | Overlapping `_update_meta` calls can lose fields or tear `cluster_meta.json`; rare under single orchestrator but same helper as other #6 sites. |
| Fix | `_write_json_atomic` (or shared unique-temp helper) for meta at L572 and bootstrap L810; migrate progress temp under #8 unique-temp helper. |
| Lines | 566-572 (meta); progress reference 581-583 → **#8** collision scope |

### #19 — LIKE wildcards not escaped in filter target resolution (data integrity)

| Field | Value |
|---|---|
| File | `bin/clm_librarian_api.py:689-713` — `resolve_filter_targets` (primary); also `schema_hint_fast_path` L1404 strips `%` only |
| Severity | **MEDIUM** (data integrity) — **raised from LOW** |
| Verdict | **Confirmed** |
| Issue | `resolve_filter_targets` builds `like = f"%{query}%"` and binds to SQL `LIKE` **without** escaping `%` or `_` and without `ESCAPE`. `schema_hint_fast_path` strips `%` via `term.replace('%', '')` but still leaves `_` as a single-char wildcard. Parameterization prevents injection; over-match remains. |
| Destructive consumers (**O4**) | `resolve_filter_targets` feeds: |
| | • `handle_filter_delete` (`routes_write.py:149`) → soft-delete across `raw_turns` / `distilled_points` / `rag_chunks` / `vector_chunks` + `zone_index` delete |
| | • Preview/read path also calls it (`routes_read.py` ~327) |
| | • Purge/undo operate on `filter_events.affected_json` produced from a prior delete match (`handle_filter_undo` L196+, `handle_filter_purge` L274+) — over-broad delete therefore widens undo/purge blast radius |
| | • Automation: `clm_zone_pilot_midmode.py` calls delete+purge with explicit ids (lower risk) but any client passing `query`/`q` hits LIKE |
| Impact | Query text containing `_` or `%` can soft-delete (then purge) **far more rows** than the operator intended. Not SQL injection; **data-integrity / accidental mass-delete** class. |
| Fix | Escape `\`, `%`, `_` in user query; use `LIKE ? ESCAPE '\\'` (or equivalent) in **both** `resolve_filter_targets` and `schema_hint_fast_path`. Add tests: `_` and `%` literal match only. Consider requiring explicit ids for delete when match count > N. |
| Lines | 698-713 (filter); 1402-1404 (schema hint) |

### #20 — secret_store.py: DPAPI decrypt on every status/metadata read

| Field | Value |
|---|---|
| File | `q_agent/secret_store.py:122-143` — `metadata` |
| Severity | **LOW** |
| Verdict | **Confirmed** |
| Issue | Status/diagnostics paths decrypt via DPAPI to compute `decryptable`, placing clear material in process memory briefly even though API response omits the key. |
| Fix | Persist `decryptable` (and key id/thumbprint) at `protect()` time in meta sidecar; metadata reads become meta-only. |
| Lines | 122-143 |

### #21 — clm_librarian_api.py: CSP allows `unsafe-inline`

| Field | Value |
|---|---|
| File | `bin/clm_librarian_api.py:3284-3298` — `_send_html` CSP |
| Severity | **LOW** |
| Verdict | **Confirmed** |
| Issue | `script-src` includes `'unsafe-inline'` and jsDelivr without SRI. Loopback bind mitigates remote drive-by; local XSS still relevant if HTML reflects unsanitized data. |
| Fix | Externalize inline scripts, drop `'unsafe-inline'`, pin CDN SRI (or self-host). |
| Lines | 3284-3298 |

---

## Consolidated Fix Order

| Priority | IDs | Theme | Est. Effort |
|---|---|---|---|
| **P0** | #2, #9, #11, #12 | Host guard (with O5 policy) + path containment (+ O3 watcher/ingest registration revalidation) | ~60–90 lines + tests |
| **P1** | #3, #4, #5, #6, #7, #8, #10 | Conditional SSRF harden; timeout orphans (+ O1 resident/runner embed/fallback start_qwen); full non-atomic `_write_json` inventory; **control JSON** non-atomic (#7 root-wide: backend + pause + shutdown); deterministic temps (+ O2 incl. llm_backfill); multimodal normalize both sites (O6) | ~140 lines + tests |
| **P2** | #13, #14 | Rate limiting; error hygiene across librarian envelope + **librarian-native handlers** + **routes_write + routes_read**; gateway+api_v2 residual (redacted type/message) optional strip | ~90 lines + tests |
| **P3** | #1, #15, #16, #17, #18, #20, #21 | Hygiene / dead code / meta atomicity / DPAPI metadata / CSP | ~50 lines |
| **P3★ (raised)** | **#19** | LIKE escape for destructive filter resolve (+ O4 consumers) — treat with data-integrity urgency, ideally with P1/P2 delete-path work | ~30 lines + tests |

Suggested implementation batches (shared roots):

1. **Host guard helper** → #2 + #9 (decide O5 absent-Host policy once).
2. **Allowed-root path helper** → #11 + #12 + O3 (ingest register + watcher revalidate).
3. **Windows subprocess tree-kill helper** → #4 + #5 + O1 (`clm_qnight_resident`, `clm_qnight_runner` embed, `fallback.default_start_qwen` verification).
4. **Unique atomic write helper** → #6 (all `_write_json` sites: 148, 430, 519, 572, 738, 741, 810) + **#7 production control JSON** (backend markers, `_write_qnight_pause`, `handle_qjobs_pause`, `qwake` `qsleep_state.json`, `clm_qsleep_session` PAUSE) + #8/O2 (gateway/config/secret_store/fallback/**mode_manager**/qnight progress publishers/orchestrator progress/**clm_llm_backfill** progress) + #18 meta. Use `state_io.atomic_write_json` as the reference shape.
5. **Message content normalizer** → #10 both call sites (O6).
6. **LIKE escape helper** → #19 filter + schema_hint (O4 awareness).
7. **Public error sanitizer** → #14 librarian envelope + **librarian-native** (`handle_fts_maintain`, `_run_ops_bat`) + **routes_write + routes_read** batch; gateway + api_v2 residual INTERNAL type/message strip (defense-in-depth; already credential-redacted).

---

## Shared Roots (consolidate fixes)

| Root | IDs / scope | Notes |
|---|---|---|
| Host-header guard missing | #2, #9 | Shared helper; **O5** absent-Host policy must be explicit when porting librarian behavior |
| Unauthorized path I/O (no allowed-root containment) | #11, #12 | Includes **O3**: `watched_folders` revalidation + ingest auto-registration |
| Windows `subprocess.run` timeout orphan | #4, #5 | Includes **O1**: `clm_qnight_resident.run_qnight_low`; `clm_qnight_runner._embed_pending` semantic embed; `fallback.default_start_qwen` (bat→PS→llama child tree) |
| Non-atomic final-path JSON writes | #6, #7, #18 | Full `_write_json` inventory (not CLI/ultra only) + **#7 control signals** (backend markers, qnight pause writers, qwake shutdown state, qsleep_session PAUSE) — not backend-only |
| Deterministic temp + rename-atomic family | #8 (+ progress sites formerly mislabeled “already atomic”) | **O2** expands to config/secret_store/fallback/**mode_manager**/qnight_common/`assist_rerank`/qnight_runner/orchestrator progress/**`clm_llm_backfill.write_progress`**. `state_io.atomic_write_json` is the good reference |
| Multimodal content not normalized | #10 | **O6**: both `clean_messages` and CLI prompt join |
| LIKE wildcard over-match on destructive resolve | #19 | **O4**: delete/undo/purge blast radius |
| Rate limit absence | #13 | All three servers |
| Client-visible exception strings | #14 | **Raw:** librarian envelope + librarian-native handler returns + routes_write + routes_read. **Redacted residual:** gateway `_send_openai_error(redact(...))` + api_v2 `redact(str(exc))` still leak type/message residue |

**Removed incorrect grouping:** `#1` + `#15` are **not** a shared root. #1 = unfinished FULL mode; #15 = swallowed exceptions. Track and fix separately.

**Removed incorrect slogans (Round 1 + Round 2):**  
- “only both call sites” for #6  
- “routes_write-only sanitizer scope” for #14  
- “progress already atomic” without collision/unique-temp qualification for #8/#18  
- raw-equivalent / unredacted gateway for #14 — gateway and api_v2 apply credential `redact`; residual type/message only  
- “#7 backend-marker only” — production pause/shutdown control JSON is same non-atomic root 

---

## Omitted-scope checklist (merged into IDs above)

| Omit ID | Merged into | What implementers must not miss |
|---|---|---|
| **O1** | #4 (also lists with #5 helper) | `qsleep/bin/clm_qnight_resident.py` `run_qnight_low` ~173-175; `qsleep/bin/clm_qnight_runner.py` `_embed_pending` semantic embed ~304-306; `q_agent/fallback.py` `default_start_qwen` ~40-45 (bat launches PS/llama child tree — same helper migration/verification) |
| **O2** | #8 | `q_agent/config.py` `ConfigStore.save`; `q_agent/secret_store.py` protect temps; `q_agent/fallback.py` `_write_state`; **`bin/mode_manager.py` `write_mode`**; **`qsleep/bin/clm_qnight_common.py` `set_progress`**; **`qsleep/bin/clm_assist_rerank.py` `_progress`**; **`qsleep/bin/clm_qnight_runner.py` progress tmp**; **`loop_orchestrator._update_meta` progress tmp**; **`bin/clm_llm_backfill.py` `write_progress` ~158-160** (lower-churn batch sibling) |
| **O3** | #11/#12 | `clm_folder_watcher.watch_folder` row revalidation; `handle_ingest_path` watched_folders auto-register |
| **O4** | #19 | Destructive consumers of `resolve_filter_targets` (delete → event → undo/purge) |
| **O5** | #2/#9 | Librarian permits missing Host by design; porting requires an intentional policy statement |
| **O6** | #10 | Normalize multimodal content before **both** `clean_messages` and CLI prompt construction |

---

## Audit history / completeness

| Round | What it contributed | Status |
|---|---|---|
| **Initial consolidation** | 21 findings from `findings-consolidated.md`; primary IDs, severities, first-pass anchors and fix notes | Accepted — all 21 remain **Confirmed** |
| **Pre-round polish (A/B merge)** | Stale line anchors; #11/#12 impact overstatements; #3 SSRF nuance; #1+#15 false shared root; host-guard port caveat; #10 second site; partial #14 routes_write; #19 severity + O4; O1–O3; progress atomic note | Corrections **merged** earlier |
| **Audit Round 1 (two independent reviewers)** | Both returned **FAIL**. Blockers corrected: (A) #8/O2 inventory gaps + rename-atomic vs unique-temp distinction + `state_io` as reference not bug; (B) #6 full `_write_json` site list + progress collision ownership under #8; (C) #14 **routes_read** raw leaks + sanitizer batch + api_v2 redacted residual distinguished; (D) live anchors refreshed for #2/#5/#9 and edited sections; (E) #7 truncation allegation checked — body intact (reviewer output artifact only) | **FAIL recorded**; corrections **applied**. **Final pass not claimed.** |
| **Audit Round 2 (technical + backlog)** | Both/combined returned **FAIL**. Blockers corrected in this file: (A) #14 gateway misclassified as raw/unredacted — live `_send_openai_error` applies `redact(message)` at L203-206; reclassify gateway **with** api_v2 as residual exception type/message **after** credential redaction; raw class remains librarian + routes (+ librarian-native); (B) #7 non-atomic control JSON scope expanded beyond backend markers to `_write_qnight_pause` ~1139, `handle_qjobs_pause` ~1310, `qwake.py` `qsleep_state.json` ~99-104, `clm_qsleep_session.py` PAUSE ~23; distinguish `clm_qnight_common` `__main__` test harness; (C) #4/O1 add `clm_qnight_runner.py` semantic embed timeout ~304-306 and `fallback.default_start_qwen` timeout ~40-45 (child-tree via start_qwen.bat); (D) #14 librarian-native bypass returns (`handle_fts_maintain` ~929, `_run_ops_bat` ~3227) without bulk-classifying typed validation errors; (E) backlog: `bin/clm_llm_backfill.py` progress deterministic temp ~158-160 under #8/O2 | **FAIL recorded**; corrections **applied** below in body. **Final pass not claimed.** |
| **Audit Round 3 (independent accuracy + completeness)** | Both reviewers returned **PASS**. Accuracy reviewer: no blockers (editorial line drift only). Completeness reviewer: zero material blockers, backlog complete for implementation. Report verified as authoritative fix-scope baseline. | **PASS recorded**. Source fixes remain **unapplied / unverified** — this document is a **fix-scope** report only. |
| **Final fix-verification pass** | End-to-end retest after patches, regression suite, residual-risk sign-off | **Not claimed yet** — depends on future source-code patches and retest |

### Round 1 corrections applied (summary)

1. Expanded **#8/O2** with `mode_manager.write_mode`, `clm_qnight_common.set_progress`, `clm_assist_rerank._progress`, `clm_qnight_runner` progress temp, `loop_orchestrator` progress temp; documented atomic-rename ≠ unique-temp; cited `state_io.atomic_write_json` as good reference.
2. Expanded **#6** `_write_json` inventory to live sites **148, 430, 519, 572, 738, 741, 810** with artifact names; removed “only both call sites” framing; pointed progress tmp+replace to **#8**.
3. Expanded **#14** to **routes_read** handlers (filter_preview, maintenance_diagnostics, graph3d, ask, query/pre_search, browse, UI/ops reads, etc.); sanitizer batch includes read+write routes; api_v2 redacted type/message noted as residual defense-in-depth only.
4. Refreshed anchors: **#2** → `api_v2.py:41-49`; **#5** → `gateway.py:109-110`; **#9** remains `gateway.py:189-193` (GET/POST call sites noted).
5. Validated **#7** and all primary heading bodies are complete (no real truncation).

### Round 2 corrections applied (summary)

1. **#14 gateway + api_v2 residual:** Removed incorrect gateway raw/unredacted classification. Live `gateway._send_openai_error` L203-206 applies `redact(message)`; L312-313 routes through it. Gateway grouped with api_v2 as **credential-redacted residual type/message**. Raw class = librarian envelope + librarian-native + routes_write + routes_read. Severity nuance and fix batch updated.
2. **#7 control JSON root-wide:** Title/body no longer backend-only. Production inventory adds `_write_qnight_pause` L1132-1141, `handle_qjobs_pause` L1309-1311, `qwake.py` `qsleep_state.json` L99-104, `clm_qsleep_session.py` PAUSE L23. Explicitly excludes `clm_qnight_common` `__main__` tempdir self-test (~L232) from production fix critical path.
3. **#4/O1 timeout orphans:** Added `clm_qnight_runner._embed_pending` semantic embed `subprocess.run` timeout L304-306. Included `fallback.default_start_qwen` L40-45 in same helper migration/verification scope because `start_qwen.bat` spawns PowerShell/`llama-server` child trees.
4. **#14 librarian-native bypass:** Documented `handle_fts_maintain` L924-929 and `_run_ops_bat` L3226-3227 Exception→client `str(exc)` returns that bypass the POST envelope. Did **not** bulk-classify static/typed validation errors.
5. **#8/O2 backlog sibling:** Added `bin/clm_llm_backfill.py` `write_progress` L158-160 (`PROGRESS + ".tmp"` + `os.replace`) as lower-churn production/batch sibling.
6. Updated consolidated fix order, shared-root table, O1/O2 checklist, quick index, and slogans list. Round 2 status recorded as **FAIL** — final PASS not claimed.

### Round 3 independent verification (PASS)

**Accuracy reviewer:** PASS — no blockers. Only editorial line-drift observations noted (not material to findings or fix scope).

**Completeness reviewer:** PASS — zero material blockers. Backlog (O1–O6 expansions, #6 inventory, #7 control-signal scope, #8/O2 deterministic-temp siblings, #14 route coverage, #19 LIKE-escape consumers) is complete and ready for implementation.

**Outcome:** Report is verified as the authoritative fix-scope baseline. No corrections were required in this round; the Round 2 body stands as-is.

### Completeness statement

- All **21** primary finding IDs are present exactly once.
- Expanded scopes (O1–O6) are attached to existing IDs to keep implementation unambiguous without double-counting.
- Priorities, shared roots, and fix order above include Round 2 #4/#7/#8/#14 scope expansions.
- Cited paths/symbols were spot-checked against live ToolQ source before this write; if code moves, re-anchor before coding.
- Round 1 and Round 2 audit status remain **FAIL** (historical). Round 3 independent review returned **PASS** on both accuracy and completeness; this report is the authoritative fix-scope baseline. Source fixes remain **unapplied / unverified**.

### Intentionally out of scope for this document

- Writing or applying patches
- Runtime exploit PoCs
- Claiming production residual risk is zero
- Claiming final **fix-verification** PASS (code-level retest) — only report-level audit PASS is claimed (Round 3)

---

## Quick ID index

| ID | Sev | One-line |
|---|---|---|
| #1 | LOW | idle_watcher FULL mode dead/unimplemented |
| #2 | HIGH | api_v2 no Host guard |
| #3 | HIGH cond. / MED | `validate_base_url` incomplete post-resolve SSRF harden |
| #4 | MED | orchestrator CLI subprocess timeout orphan (+ O1 resident/runner embed/fallback start_qwen) |
| #5 | MED | gateway commandcode subprocess timeout orphan |
| #6 | MED | non-atomic `_write_json` sites (grounded_ids/ultra/cli/meta/final/marker/bootstrap) |
| #7 | MED | non-atomic **control JSON** (backend markers + qnight pause + qwake shutdown + qsleep_session PAUSE) |
| #8 | MED | deterministic `.tmp` names (+ O2 mode_manager/progress family + llm_backfill) |
| #9 | HIGH | gateway no Host guard |
| #10 | MED | multimodal `str(content)` at clean_messages **and** CLI join |
| #11 | HIGH | ingest_path no allowed-root (+ O3 register) |
| #12 | HIGH | zone_watch no allowed-root (text allowlist scan only) |
| #13 | MED | no rate limits |
| #14 | MED | raw `str(exc)` librarian(+native) + routes; gateway/api_v2 redacted residual type/msg |
| #15 | LOW | idle_watcher swallowed exceptions (not shared with #1) |
| #16 | LOW | resident `open` without `with` |
| #17 | LOW | resident `has_work` silent false |
| #18 | LOW | `_update_meta` non-atomic; progress rename-atomic but #8 collision |
| #19 | **MED** | LIKE `_`/`%` over-match on filter resolve (destructive) |
| #20 | LOW | DPAPI decrypt on metadata read |
| #21 | LOW | CSP `unsafe-inline` |
