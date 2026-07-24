# Q Agent Cloud Pipeline Design

**Date:** 2026-07-17  
**Status:** Approved design, pending written-spec review  
**Target:** ToolQ  
**Selected approach:** New Q Agent core with a legacy compatibility shell and staged cutover to port 8082

## 1. Purpose

Replace the current ToolQ backend and resident local-Qwen dependency with a modular Q Agent that:

- owns an independent LTNAI provider configuration, protected API key, and one selected model;
- continuously processes the pipeline from raw input through distillation, audit, chunking, embedding, and indexing;
- answers queries through retrieval-augmented generation with verifiable citations;
- keeps local BGE-M3 for 1024-dimensional embeddings;
- keeps Qwen only as a manually enabled emergency fallback;
- eventually replaces the current backend on port 8082 while preserving existing UI and API contracts during migration;
- runs independently of A and its council.

The normal operating state must not keep Qwen loaded. This reduces GPU contention and avoids local llama-server interference with Hermes.

## 2. Confirmed Product Decisions

1. Q owns its LTNAI provider configuration and secret. A is not the secret source of truth.
2. A council is not on the new runtime critical path.
3. LTNAI is the primary generation provider.
4. One operator-selected LTNAI model is used for all generation stages in the first release.
5. BGE-M3 remains local on port 8089 and remains the sole embedding model.
6. Q Agent API and resident distillation run continuously, including when the UI is closed.
7. There is no internal daily token or cost cap. Technical rate limits, bounded retries, and provider backoff still apply.
8. Qwen on port 8088 is a manual emergency fallback, never an automatic fallback.
9. The agent follows guarded-pipeline permissions: approved pipeline jobs may run automatically, but repair, purge, migration, and bulk rewrite require dry-run and confirmation.
10. The new core replaces the existing port-8082 backend only after staged verification.
11. Existing endpoint and UI contracts remain compatible while callers migrate to API v2.

## 3. Scope

### 3.1 In scope

- Immediate correction of the misleading `FAILED: HTTP 200` diagnostics rendering.
- A modular Q Agent core and thin HTTP handlers.
- LTNAI model discovery, provider probing, chat-completions generation, and circuit breaking.
- A Windows-protected, write-only secret store owned by Q.
- Durable resident jobs with leases, idempotency, checkpoints, retries, and quarantine.
- Distill, validate, audit, persist, chunk, embed, and index flow.
- Retrieval, evidence assembly, answer generation, and citation validation.
- Local BGE-M3 lifecycle/readiness integration.
- Manually confirmed Qwen emergency fallback.
- API v2 plus legacy compatibility adapters.
- Operations UI for provider, pipeline, jobs, diagnostics, embedding, and fallback.
- Staging, shadow comparison, canary, cutover, and rollback.

### 3.2 Out of scope

- Building or extending A council consensus.
- Passing Q's LTNAI key to A.
- Cloud embeddings in the first release.
- Multiple generation models per pipeline stage.
- Automatic model routing.
- Arbitrary model-controlled tool execution.
- Automatic Qwen startup after a cloud failure.
- Automatic repair of the 2,714 currently observed orphaned distilled points.
- Destructive database migrations or a forced vector-index rebuild.

## 4. Architecture

```text
+---------------------- ToolQ UI -----------------------+
| Ask | Operations | Jobs | Diagnostics | Settings      |
+-----------------------------+--------------------------+
                              | same origin
                              v
+----------------------- Q Agent API --------------------+
| Legacy compatibility shell                             |
|   - preserves existing routes and response contracts   |
|   - delegates to API v2/core                           |
|                                                        |
| API v2                                                  |
|   - status, provider, query, jobs, diagnostics          |
|   - guarded actions and fallback control                |
|                                                        |
| Agent core                                              |
|   - provider router and circuit breaker                 |
|   - resident job engine and durable state machine       |
|   - distill/audit/persist pipeline                      |
|   - retrieval/answer/citation pipeline                  |
|   - mutation guard and operation ledger                 |
|   - redacted telemetry                                  |
+-------------------+------------------+-----------------+
                    |                  |
                    v                  v
           LTNAI cloud          BGE-M3 localhost:8089
           one model            embedding dimension 1024

          Manual emergency fallback only
                    |
                    v
             Qwen localhost:8088
```

### 4.1 Module boundaries

The new implementation must not add substantial provider, job, or lifecycle logic to `clm_librarian_api.py`.

Required bounded components:

- **HTTP layer:** parse requests, authenticate local access, call services, serialize envelopes.
- **Compatibility layer:** adapt legacy payloads and responses without duplicating business logic.
- **Provider service:** model discovery, probes, chat completion, redaction, retries, and circuit state.
- **Secret service:** protect, replace, inspect metadata, and delete the LTNAI credential.
- **Job service:** state transitions, idempotency, leases, checkpoints, cancellation, and recovery.
- **Pipeline service:** select inputs, build prompts, validate outputs, stage, commit, and verify lineage.
- **Retrieval service:** lexical/vector retrieval, filtering, reranking, deduplication, and evidence budgeting.
- **Answer service:** generation and citation validation.
- **Embedding service:** BGE identity/probe, prioritized queues, and dimension validation.
- **Fallback controller:** manually start, probe, route to, drain, and stop Qwen.
- **Diagnostics service:** database, lineage, provider, process, and index health.
- **Operation guard:** dry-run plans, confirmation tokens, impact summaries, and undo artifacts.

Each component must expose a stable interface and be testable without a live provider or live database.

## 5. Deployment and Process Ownership

### 5.1 Development and migration

- The existing backend continues to own port 8082 during early phases.
- Q Agent runs on a staging port.
- Shadow requests compare old and new behavior without changing user-visible responses or canonical data.
- Legacy endpoints are migrated to compatibility adapters incrementally.

### 5.2 Final runtime

After cutover, Q Agent owns port 8082 and serves both the existing same-origin UI and API v2. The existing scheduled-task, single-flight mutex, and health-gated restart boundary remain authoritative until deliberately replaced and equivalently tested.

### 5.3 Resident operation

The API and scheduler run 24/7 under a dedicated, known Windows task identity. The same identity must be able to decrypt Q's provider secret. The UI is not required to remain open.

On startup, Q Agent performs a preflight:

1. verify that the protected secret is decryptable;
2. verify the configured provider and selected model;
3. verify database access and expected schema state;
4. verify BGE model identity and embedding dimension;
5. recover expired leases and resumable checkpoints;
6. publish readiness and allowed actions.

A failed generation preflight does not prevent read-only API startup. The service starts degraded, exposes diagnostics and retrieval where possible, and pauses generation jobs.

## 6. Provider Configuration and Secret Management

### 6.1 LTNAI adapter

Initial provider characteristics:

- provider ID: `ltnai`;
- API style: OpenAI-compatible chat completions;
- model discovery: `GET /models`;
- generation: `POST /chat/completions`;
- embeddings are not expected at the configured LTNAI base path;
- one selected model is used throughout the first release.

The base URL is configurable rather than hard-coded into pipeline logic. Only HTTPS remote provider URLs are accepted.

Saving a provider configuration is transactional:

1. validate the URL and fields;
2. use the submitted key in memory to authenticate;
3. confirm that the selected model exists in the live catalog;
4. run a bounded generation probe;
5. protect the key;
6. atomically write secret and non-secret configuration;
7. publish a new state version.

If any probe fails, the active configuration remains unchanged.

The runtime never silently changes the selected model when the catalog changes. A missing selected model opens the circuit and requires operator selection.

### 6.2 Secret storage

The API key must not be stored in the content SQLite database, plaintext JSON, `.env`, source files, process command lines, test fixtures, or logs.

The implementation uses a Windows-protected secret mechanism, such as DPAPI or Credential Manager, bound to the scheduled-task identity. The secret file or credential entry must have restrictive ACLs and use atomic replacement.

The browser may submit a new key over loopback same-origin transport. If the API is ever bound beyond loopback, TLS is mandatory before accepting a secret.

Secret APIs are write-only. A read response may expose only:

```json
{
  "configured": true,
  "fingerprint": "...7A3F",
  "updated_at": "2026-07-17T00:00:00Z",
  "decryptable": true
}
```

The clear key is never returned. Diagnostics exports must redact credentials, authorization headers, upstream bodies that may echo credentials, and sensitive configuration paths.

### 6.3 Circuit breaker

Circuit states are `closed`, `open`, and `half_open`.

- `401` or `403`: open immediately and pause generation jobs until configuration changes or an explicit successful probe closes the circuit.
- `429`: honor `Retry-After` when present; otherwise use exponential backoff with jitter.
- network error, timeout, or `5xx`: retry a bounded number of times, then open the circuit.
- invalid model output: quarantine the attempt; do not classify it as provider outage.
- selected model missing: open and require a new explicit selection.

When open, query requests do not create an upstream request storm. Half-open permits one probe at a time.

## 7. Continuous Pipeline

### 7.1 Distill-to-index flow

```text
raw_turns
  -> select eligible records
  -> create immutable job/input snapshot
  -> acquire lease
  -> LTNAI distillation
  -> parse and schema validation
  -> grounding and audit
  -> stage candidate rows
  -> atomic canonical commit
  -> deterministic chunking
  -> BGE embedding
  -> atomic index upsert
  -> lineage and coverage verification
```

### 7.2 Eligibility and repeat safety

The scanner selects only records whose required lineage is absent or whose explicit prompt/index version requires a controlled refresh. It must not repeatedly process canonical-complete rows.

Every job records:

- job ID and idempotency key;
- immutable input IDs and input hash;
- provider, model, and prompt version;
- stage checkpoints;
- output hashes;
- attempt history and terminal reason;
- resulting canonical IDs and index version.

Retrying the same logical job must not create duplicate canonical rows or vectors.

### 7.3 Validation and commit

Provider output never writes directly to canonical tables. It first passes:

- JSON and schema validation;
- source-ID grounding validation;
- content and required-field checks;
- caller-specific audit policy;
- staging persistence.

Canonical writes occur in small atomic batches. Invalid output is quarantined with sanitized diagnostics and does not enter an infinite retry loop.

If distillation commits but embedding fails, the job becomes `partial/index_pending`. The committed distilled result remains valid and indexing resumes from its checkpoint.

### 7.4 Throughput policy

The first release uses:

- one resident scanner;
- one generation batch at a time;
- no internal token or monetary budget cap;
- bounded retry per attempt;
- provider-compliant rate limiting;
- interactive query priority over background distillation;
- a separate prioritized BGE queue so query embeddings outrank batch indexing.

Concurrency can be increased only after measured safety and database/provider validation.

## 8. Query and Answer Flow

```text
question
  -> normalize and policy check
  -> BGE query embedding
  -> vector plus lexical retrieval
  -> source/metadata/subzone filters
  -> rerank and deduplicate
  -> token-bounded evidence packet
  -> LTNAI answer generation
  -> citation validation
  -> response
```

A successful v2 response includes an answer, resolvable citations, model identity, retrieval summary, index version, and request ID.

Example:

```json
{
  "ok": true,
  "answer": "...",
  "citations": [
    {
      "source_id": 123,
      "chunk_id": 456,
      "quote": "...",
      "score": 0.91
    }
  ],
  "provider": "ltnai",
  "model": "selected-model",
  "retrieval": {
    "candidates": 40,
    "used": 8,
    "index_version": "..."
  },
  "request_id": "..."
}
```

Citation validation rejects or marks claims whose cited chunk/source does not exist or whose quoted text cannot be resolved. The system must return a degraded or failed result instead of inventing evidence.

### 8.1 Degraded behavior

| LTNAI | BGE | Qwen fallback | Result |
|---|---|---|---|
| healthy | healthy | off | Vector/lexical retrieval plus cloud answer |
| unavailable | healthy | off | Evidence packet plus `generation_unavailable`; offer manual fallback |
| unavailable | healthy | ready | Evidence plus local answer labeled `local-fallback` |
| healthy | unavailable | off | Lexical retrieval plus cloud answer labeled degraded |
| unavailable | unavailable | off | Structured failure; no fabricated answer |

## 9. Job State Machine

```text
queued
  -> running
  -> validating
  -> staged
  -> committing
  -> indexing
  -> verifying
  -> completed

Any applicable stage may transition to:
  -> retry_wait
  -> failed
  -> cancelled

Additional controlled states:
  -> partial/index_pending
  -> approval_required
  -> quarantined
```

Server code validates every transition. UI badges never determine legal transitions.

State-changing commands require an idempotency key and expected state version. Duplicate keys return the original operation result. Stale state versions return conflict without mutation.

Workers publish heartbeats and hold expiring leases. Recovery may take over only an expired lease. Lock removal occurs only after active-lease rollback/reconciliation and terminal-state persistence.

Pause stops acquisition of new work and checkpoints the active batch at a safe boundary. Resume continues from durable state rather than restarting the full pipeline.

## 10. Guarded Actions

| Action | Policy |
|---|---|
| Query and retrieval | Automatic |
| Approved resident distill/chunk/embed | Automatic |
| Bounded retry of transient failures | Automatic |
| Repair orphan records | Dry-run, impact report, and confirmation |
| Bulk rewrite or re-distillation | Dry-run, impact report, and confirmation |
| Purge or delete | Strong confirmation and undo/backup marker |
| Schema migration | Clone verification, backup, and confirmation |
| Enable Qwen fallback | Manual confirmation |
| Run resident distillation through Qwen | Not allowed by default; separate explicit approval required if added later |

Dangerous action execution requires a short-lived confirmation token bound to the dry-run hash, action, expected state version, and affected scope. A changed plan invalidates the token.

## 11. Local BGE-M3

BGE-M3 remains on port 8089 and remains the only embedding implementation in the first release.

Readiness requires:

1. expected model identity;
2. a real embedding probe;
3. exactly 1024 output dimensions;
4. acceptable bounded response behavior.

Port ownership or `/health` alone is insufficient.

Keeping the model and dimension preserves vector compatibility and avoids an initial full re-embedding migration. If BGE is unavailable, completed distillation may remain `index_pending`; lexical retrieval may continue in degraded mode.

## 12. Manual Qwen Emergency Fallback

Qwen is stopped during normal operation. A cloud failure opens the LTNAI circuit and pauses background generation; it does not start Qwen.

The UI presents the provider failure and explicit actions:

- retry cloud;
- configure provider;
- enable Qwen fallback.

Enabling fallback requires operator confirmation. The fallback controller must:

1. preserve QNight pause semantics;
2. prevent competing lifecycle owners;
3. start the expected model with an emergency-low profile;
4. verify model identity and perform a real generation probe;
5. route only new eligible query requests to local generation;
6. label every local response `provider=local-fallback`;
7. leave resident distillation in `retry_wait` by default.

The emergency-low profile uses concurrency 1 and bounded context/output settings. A listening port is not readiness.

Returning to cloud drains the active local request, sends new work to LTNAI, and then stops Qwen. QNight must not relaunch Qwen unless the operator-controlled fallback state permits it.

## 13. API v2

Initial endpoint groups:

```text
GET    /api/v2/status
GET    /api/v2/provider/config
PUT    /api/v2/provider/config
DELETE /api/v2/provider/config
GET    /api/v2/provider/models
POST   /api/v2/provider/probe
POST   /api/v2/query

GET    /api/v2/jobs
GET    /api/v2/jobs/{id}
POST   /api/v2/jobs/{id}/cancel
POST   /api/v2/pipeline/pause
POST   /api/v2/pipeline/resume

GET    /api/v2/diagnostics
POST   /api/v2/actions/dry-run
POST   /api/v2/actions/execute

GET    /api/v2/fallback/status
POST   /api/v2/fallback/enable
POST   /api/v2/fallback/disable
```

### 13.1 Declarative status

`GET /api/v2/status` returns one coherent snapshot containing:

- API version, readiness, and state version;
- LTNAI configured/reachable/model/circuit state;
- pipeline running/paused/current job/backlog;
- BGE identity/probe/queue/index freshness;
- Qwen stopped/starting/ready/degraded;
- database/schema/lineage health;
- allowed actions.

UI controls derive enabled and disabled states from `allowed_actions`.

### 13.2 Commands

A state-changing request includes:

```json
{
  "idempotency_key": "uuid",
  "expected_state_version": 42,
  "confirmation_token": "required-for-guarded-actions"
}
```

Long operations return HTTP `202` and an operation ID. They do not hold a browser request open for model startup or a batch pipeline.

### 13.3 Error envelope

```json
{
  "ok": false,
  "error": {
    "code": "PROVIDER_AUTH_FAILED",
    "message": "LTNAI rejected the configured credential.",
    "retryable": false,
    "details": {
      "provider": "ltnai"
    }
  },
  "request_id": "...",
  "state_version": 42
}
```

Representative HTTP semantics:

- `400`: malformed request;
- `401`/`403`: ToolQ access failure;
- `409`: stale or conflicting state;
- `422`: valid request whose content fails validation;
- `429`: local throttling;
- `502`/`503`/`504`: upstream unavailable/failure/timeout;
- `202`: asynchronous command accepted.

Upstream headers and bodies are sanitized before being exposed.

### 13.4 Diagnostics semantics and UI correction

A diagnostics request may return HTTP `200` with `ok:false` and `status:"degraded"` or `status:"failed"` because the diagnostic operation itself completed and found application-level problems.

The shared frontend request wrapper must synthesize `HTTP <status>` only for a non-successful HTTP status. It must not manufacture `HTTP 200` when a valid application payload has `ok:false`.

The diagnostics panel must surface the actual details, including integrity result, foreign-key violations, orphan counts, coverage ratios, source contamination, and schema issues. The current live baseline includes 2,714 orphaned distilled points and degraded raw-to-distilled and RAG-to-vector coverage; phase 0 reports these accurately but does not repair them.

## 14. Legacy Compatibility

Existing UI and callers continue to use current routes during migration. Compatibility handlers preserve legacy payload/response shapes but delegate to the same core services used by API v2.

The migration must preserve:

- current same-origin UI and asset routes;
- `/health` behavior required by scheduled-task startup;
- QSleep/QWake/QPause semantics until all consumers move;
- `qnight_pause.json`, `qsleep.lock`, lease rollback, shutdown-state ordering, and incomplete-run recovery;
- expected-model identity checks;
- single-flight API restart and health gating.

Legacy route usage is measured so removal is evidence-based. No route is removed in the initial 8082 cutover.

## 15. Operations UI

Operations contains these panels:

1. **Q Agent:** API readiness, resident pipeline state, backlog, current stage, throughput, pause, and resume.
2. **Cloud provider:** base URL, write-only key input, catalog refresh, one model selector, probe, and save.
3. **Embedding:** BGE identity, dimension, probe latency, queue depth, and index freshness.
4. **Emergency fallback:** cloud/circuit status, Qwen status, confirmed enable/disable, and GPU/Hermes impact warning.
5. **Diagnostics:** integrity, foreign keys, orphan counts, coverage, contamination, and schema issues.
6. **Jobs:** queued/running/retry/quarantined/completed jobs, stages, attempts, latency, validation errors, and allowed controls.

The UI preserves existing workspace navigation, accessibility, live-region announcements, focus handling, responsive behavior, and reduced-motion rules. Busy states prevent duplicate submissions.

## 16. Rollout

### Phase 0: Correct current behavior and capture baseline

- Fix `FAILED: HTTP 200` rendering.
- Capture API contracts, DB/schema/hash, diagnostics, query behavior, process/model identities, and QSleep/QNight state.
- Freeze unrelated lifecycle changes.
- Do not repair pre-existing orphan records.

### Phase 1: Foundation on staging

- Add modular core, configuration, secret service, error envelope, job state machine, idempotency, and leases.
- Run API v2 on a staging port.
- Use mocks; no real key is required for unit/contract implementation.

### Phase 2: Query path

- Add BGE adapter, prioritized queue, retrieval, evidence packet, LTNAI answer, and citation validation.
- Shadow queries against the old path.
- Compare latency, evidence, grounding, citations, and error behavior before switching UI traffic.

### Phase 3: Resident distill and index

- Implement lineage-based scanning, staging, validation, atomic commits, checkpoints, and quarantine.
- Run against a cloned database first.
- Run one explicitly approved live canary batch.
- Enable continuous operation only after proving no new duplicates or orphans and non-regressing coverage.

### Phase 4: Compatibility migration

- Convert legacy endpoints to thin core adapters.
- Migrate Ask, Operations, diagnostics, and jobs.
- Preserve old routes and signal files for a release window.

### Phase 5: Qwen fallback

- Establish one lifecycle controller.
- Add emergency-low launch, identity/generation probes, manual confirmation, drain, and stop.
- Verify cloud outage through recovery without enabling Qwen for resident distillation.

### Phase 6: Port-8082 cutover

1. pause writes and drain active work;
2. capture final state and hash snapshot;
3. smoke-test the staging service;
4. stop the old listener through the authoritative lifecycle path;
5. make the scheduled task launch Q Agent on port 8082;
6. verify health, contracts, DB state, LTNAI, and BGE;
7. resume the resident pipeline.

The UI URL and same-origin behavior do not change.

## 17. Rollback

Rollback triggers include:

- startup or health-gate failure;
- schema or legacy contract mismatch;
- new duplicate or orphan records;
- citation or grounding gate failure;
- unrecoverable lease state;
- latency or error rate beyond the accepted baseline;
- secret exposure or redaction failure.

Rollback procedure:

1. pause Q Agent and stop workers at a safe checkpoint;
2. preserve operation ledgers and staged data;
3. never blindly delete committed canonical rows;
4. restore the former runtime owner on port 8082;
5. start it through the scheduled task and verify `/health`, contracts, and DB hashes;
6. restore Qwen/BGE lifecycle state from the pre-cutover snapshot;
7. analyze and repair through explicit undo artifacts or a separately approved data action.

Database changes must be forward-compatible. Destructive schema migration is prohibited in this rollout.

## 18. Verification

### 18.1 Unit tests

- provider authentication, model discovery, redaction, and error mapping;
- secret protection/replacement/decryption under the task identity;
- circuit state and bounded backoff;
- job transition table, idempotency, leases, and recovery;
- parsing, schema, grounding, and citation validation;
- dry-run token binding and stale confirmation rejection.

### 18.2 Contract tests

- API v2 and legacy adapters;
- diagnostics HTTP-200 application-failure semantics;
- invalid commands do not mutate state;
- status and `allowed_actions` consistency;
- UI IDs, assets, accessibility, busy states, and mobile behavior.

### 18.3 Integration tests

- mocked LTNAI streaming, non-streaming, malformed JSON, `401`, `403`, `429`, `5xx`, timeout, and recovery;
- BGE wrong identity, wrong dimension, timeout, and query-priority behavior;
- restart at every durable job stage;
- quarantine, checkpoint resume, and index-pending recovery;
- QNight pause, lock, lease rollback, and lifecycle single-flight behavior.

### 18.4 Clone-database tests

- complete resident batch;
- lineage/count/hash invariants;
- no new orphan or duplicate rows;
- index dimension and source resolution;
- citations resolve to actual source/chunk content.

### 18.5 Controlled live canary

- one distillation batch;
- one cloud query;
- simulated cloud outage;
- manually confirmed Qwen start/query/return-to-cloud/stop;
- BGE degraded mode;
- scheduled-task restart and lease recovery.

### 18.6 Soak

- at least 24 hours on staging;
- at least one controlled resident live backlog cycle;
- no secret leakage, deadlock, unbounded retry, duplicate processing, or unexplained memory growth.

## 19. Acceptance Criteria

The design is complete when all of the following are demonstrated:

1. Q Agent owns port 8082 and the existing UI remains usable.
2. Legacy contracts pass during the migration window.
3. Distillation and indexing run continuously and recover after restart.
4. LTNAI is the normal generation provider using one explicit model.
5. Q's API key is absent from source, content DB, logs, diagnostics, command lines, and browser read responses.
6. BGE-M3 continues to produce 1024-dimensional embeddings without forcing an initial rebuild.
7. Qwen remains stopped during normal operation and starts only after manual confirmation.
8. Hermes no longer competes with resident Qwen in normal operation.
9. The pipeline creates no new orphan or duplicate records.
10. Query responses contain resolvable citations or an explicit degraded/error result.
11. `FAILED: HTTP 200` no longer masks application diagnostics.
12. The old port-8082 runtime can be restored through a verified rollback smoke test.

## 20. Known Risks and Mitigations

| Risk | Mitigation |
|---|---|
| Split lifecycle ownership among batch files, API, and QNight | One controller; preserve signals until every consumer migrates |
| Provider outage creates request storm | Circuit breaker, one half-open probe, bounded retries |
| Continuous distillation creates uncontrolled duplicate work | Immutable snapshots, lineage eligibility, idempotency, leases |
| Invalid model output corrupts canonical data | Validation, audit, staging, atomic commit, quarantine |
| Background BGE indexing blocks query | Separate prioritized embedding queue |
| Wrong process owns 8088/8089 | Expected-model identity plus real inference probes |
| Qwen fallback recreates Hermes contention | Manual confirmation, emergency-low profile, query-only default |
| Secret is exposed through UI/logs/errors | Write-only API, protected store, central redaction, leak tests |
| Compatibility shell becomes permanent duplicate logic | Thin adapters, shared core, usage telemetry, deprecation criteria |
| Big-bang cutover damages live runtime | Staging, shadow, clone tests, canary, health gates, rollback |

## 21. Implementation Constraints

- No real API key is required or accepted in source-control artifacts or tests.
- Live provider configuration occurs only after provider/secret implementation and leak tests pass.
- Live database mutation requires the designated guarded phase and explicit approval.
- Existing QSleep/QNight behavior is not casually refactored while compatibility depends on it.
- Existing unrelated work must be reconciled before edits to overlapping files.
- The project directory is not currently a Git repository; this specification cannot be committed there unless repository metadata or an authorized parent repository is identified.
