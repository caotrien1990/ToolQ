# Q-5 — Retrieval Feedback Logging Foundation (FixA2507 R1)

**Worker:** KiloC
**Mode:** EXECUTE (Anh "tien hanh toan bo")
**Date:** 2026-07-25
**Scope:** retrieval→distillation feedback (FOUNDATION only).
Posterior-confidence math / aging is **deferred to Q-8**.

---

## 1. Goal

The store cannot learn without recording *which* points retrieval actually
returned. Q-5 lays the foundation: add additive schema fields and a small
log table, and hook cheap, non-fatal logging into the retrieval/query path.

## 2. Schema additions (owner = `bin/clm_lib/schema.py`)

`ensure_schema()` is the single owner. All changes are additive and
idempotent (guarded by `PRAGMA table_info` column checks inside
`ensure_schema`, plus a new top-level `retrieval_log` table created via
`IF NOT EXISTS`).

**`distilled_points` — two new columns:**

| column            | type    | default | purpose                          |
|-------------------|---------|---------|----------------------------------|
| `retrieval_hits`  | INTEGER | `0`     | monotonic counter per hit        |
| `last_retrieved_at` | TEXT  | `NULL`  | ISO-8601 UTC timestamp of last hit |

Added via the existing `COLUMNS["distilled_points"]` map, so existing DBs
get an idempotent `ALTER TABLE ADD COLUMN`. No schema duplication outside
`schema.py`.

**New table `retrieval_log`:**

```sql
CREATE TABLE IF NOT EXISTS retrieval_log(
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    point_id  INTEGER NOT NULL,
    query     TEXT    NOT NULL DEFAULT '',
    rank      INTEGER NOT NULL DEFAULT 0,
    used      INTEGER NOT NULL DEFAULT 0,
    ts        TEXT    NOT NULL
);
```

No FK to `distilled_points` on purpose: a deleted point can still have a
historical retrieval trace, and a logging failure inside the FK must
never break retrieval (the helper swallows exceptions anyway).

`SCHEMA_VERSION` bumped `2026072501 → 2026072502`.

## 3. Logging hook (where it lives)

New helper `_record_retrieval_feedback(hits, query)` in
`bin/clm_lib/routes_read.py`. It is called **once per retrieval** at the
two single exit points where `hits` is finalized and the `with
connect_readonly()` block has just closed:

* `handle_pre_search()` — after `enrich_query_hits(...)`, before
  `graph_presearch(...)`.
* `handle_query()` — after the final `enrich_query_hits(...)`, before
  `graph_presearch(query, top_k)`.

The hook:

1. Resolves `chunk_id → point_id` via `rag_chunks` (best-effort; hits
   with no live chunk are silently dropped — the chunk may have been
   tombstoned mid-flight).
2. Inserts one row per hit into `retrieval_log(point_id, query, rank, used, ts)`.
3. `UPDATE distilled_points SET retrieval_hits = COALESCE(retrieval_hits,0)+1,
   last_retrieved_at = ? WHERE id IN (...) AND COALESCE(deleted_at,'')=''`.
4. Opens its **own** short-lived RW connection via `clm_lib.store.connect`
   so it doesn't fight the enclosing readonly `connect_readonly()` block.
5. Wraps the entire body in a single `try/except Exception: return`. A
   logging failure is **NEVER** allowed to surface into the retrieval
   response.

`used` defaults to `False`; callers can set `hit["used"]=True` later when
a downstream "this answer used point P" signal arrives (Q-8 will fill
this in). The column is in place today so the schema is forward-compatible.

## 4. Tests (`tests/test_q5_retrieval_feedback.py`)

Four SQLite-backed regressions, no embeddings/BGE required:

| test | asserts |
|------|---------|
| `test_retrieval_feedback_increments_hits_and_logs` | after a retrieval returning chunk C, the owning point has `retrieval_hits=1`, `last_retrieved_at` set, `retrieval_log` has a row with the right `query`/`rank`/`used`; a never-retrieved point stays at 0 / NULL. |
| `test_retrieval_feedback_increments_on_repeat` | 3 calls → `retrieval_hits=3` and 3 `retrieval_log` rows. |
| `test_retrieval_feedback_swallows_logging_failure` | patching `store.connect` to raise must not propagate; the point's `retrieval_hits` stays at 0. |
| `test_retrieval_feedback_empty_hits_is_noop` | empty/None `hits` short-circuits before any IO. |

## 5. Command + Result

```
py -3.14 -m pytest "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\tests\test_q5_retrieval_feedback.py" -v
```

```
============================= test session starts =============================
platform win32 -- Python 3.14.3, pytest-9.1.1, pluggy-1.6.0
cachedir: .pytest_cache
rootdir: D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP
collecting ... collected 4 items

..\..\21. ToolQ\tests\test_q5_retrieval_feedback.py::test_retrieval_feedback_increments_hits_and_logs PASSED [ 25%]
..\..\21. ToolQ\tests\test_q5_retrieval_feedback.py::test_retrieval_feedback_increments_on_repeat PASSED [ 50%]
..\..\21. ToolQ\tests\test_q5_retrieval_feedback.py::test_retrieval_feedback_swallows_logging_failure PASSED [ 75%]
..\..\21. ToolQ\tests\test_q5_retrieval_feedback.py::test_retrieval_feedback_empty_hits_is_noop PASSED [100%]

============================== 4 passed in 0.22s ==============================
```

## 6. Files changed (full paths)

* `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\bin\clm_lib\schema.py`
  — added `retrieval_log` table SQL, two new `distilled_points` columns
  in `COLUMNS`, bumped `SCHEMA_VERSION` to `2026072502`.
* `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\bin\clm_lib\routes_read.py`
  — added `_record_retrieval_feedback()` helper; called from
  `handle_pre_search` and `handle_query` immediately after the
  `enrich_query_hits` step inside the retrieval path.
* `D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\tests\test_q5_retrieval_feedback.py`
  — new file, 4 regression tests.

No pre-existing dirty files were touched. No service was restarted. No
MCP or network was used. Schema is owned by `clm_lib/schema.py` only.

## 7. Residual risk

* `used` is always 0 in this PR (no caller sets it). Q-8 will set it
  when the consumer signals "the answer used point P". The column is
  forward-compatible — no future migration needed.
* `_record_retrieval_feedback` opens an extra RW connection per
  retrieval. On a hot path this is one extra WAL append + UPDATE; WAL
  keeps it cheap. If it ever shows up in profiles, the natural next
  step is to batch via a queue.
* `retrieval_log` is unbounded; Q-8 / Q-9 may add a TTL/rotation
  policy. For Q-5 the table is the ground-truth audit trail.

## 8. Explicit Q-8 deferral

> **Posterior-confidence / aging math is DEFERRED to Q-8.**
> Q-5 only records *that* a point was returned, *with what query*, and
> *at what rank*. It does not compute any posterior over
> `retrieval_hits`, age, or any other signal. Q-8 owns that
> calculation; the columns added here are the substrate Q-8 will read.

END_KILO_Q5
