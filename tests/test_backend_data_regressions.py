# pyright: reportAttributeAccessIssue=false

from __future__ import annotations

import importlib.util
import inspect
import json
import sqlite3
import time
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"


def load_module(name: str, relative: str):
    spec = importlib.util.spec_from_file_location(name, BIN / relative)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_real_query_benchmark_falls_back_to_api_query_on_404():
    mod = load_module("real_query_benchmark_contract_test", "clm_real_query_benchmark.py")
    calls = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            return json.dumps({"ok": True, "hits": [{"id": 7, "point_id": 70}]}).encode("utf-8")

    def fake_urlopen(request, timeout=0):
        calls.append(request.full_url)
        if len(calls) == 1:
            raise mod.urllib.error.HTTPError(request.full_url, 404, "missing", None, None)
        return Response()

    old_urlopen = mod.urllib.request.urlopen
    try:
        mod.urllib.request.urlopen = fake_urlopen
        hits = mod.hybrid_search("zone", top_k=1, api="http://127.0.0.1:8082")
    finally:
        mod.urllib.request.urlopen = old_urlopen

    assert calls == ["http://127.0.0.1:8082/query", "http://127.0.0.1:8082/api/query"]
    assert hits == [{"id": 7, "point_id": 70}]


def test_benchmark_runner_locks_latest_batch():
    mod = load_module("real_query_benchmark_batch_test", "clm_real_query_benchmark.py")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    mod.init_table(conn)
    conn.executescript(
        """
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, raw_turn_id INTEGER);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER);
        INSERT INTO distilled_points VALUES(1,1),(2,2);
        INSERT INTO rag_chunks VALUES(10,1,1),(20,2,2);
        """
    )
    conn.executemany(
        f"INSERT INTO {mod.REAL_TABLE}(query_text,expected_point_ids,qtype,source_point_id,built_at,batch_id) "
        "VALUES(?,?,?,?,?,?)",
        [
            ("old", "[1]", "paraphrase", 1, "2026-01-01", "old-batch"),
            ("new", "[2]", "fill_blank", 2, "2026-02-01", "new-batch"),
        ],
    )
    conn.commit()  # type: ignore
    mod.source_provenance = lambda _conn, point_id: {  # type: ignore[reportAttributeAccessIssue]
        "point_id": point_id, "raw_turn_id": point_id, "source_traceable": True,  # type: ignore[reportAttributeAccessIssue]
    }  # type: ignore[reportAttributeAccessIssue]
    mod.hybrid_search_with_status = lambda query, top_k, api: {
        "ok": True, "hits": [{"point_id": 2, "id": 20}],
        "url": api, "tried": [api], "error": None,
    }

    latest = mod.run_benchmark(conn, k=5)
    explicit = mod.run_benchmark(conn, k=5, batch_id="old-batch")

    assert latest["batch_id"] == "new-batch"
    assert latest["n_queries"] == 1
    assert latest["per_query"][0]["query_text"] == "new"
    assert explicit["batch_id"] == "old-batch"
    assert explicit["per_query"][0]["query_text"] == "old"
    conn.close()

def _seed_raw_grounded_benchmark(conn: sqlite3.Connection, count: int = 5) -> None:
    conn.executescript(
        """
        CREATE TABLE raw_turns(
          id INTEGER PRIMARY KEY, user_prompt TEXT, assistant_response TEXT,
          prompt_sha256 TEXT, response_sha256 TEXT, content_hash TEXT,
          redacted INTEGER, deleted_at TEXT
        );
        CREATE TABLE distilled_points(
          id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT, point TEXT,
          subtopic TEXT, evidence_snippet TEXT, qwen_verify_status TEXT, deleted_at TEXT
        );
        CREATE TABLE rag_chunks(
          id INTEGER PRIMARY KEY, point_id INTEGER, raw_turn_id INTEGER,
          chunk_text TEXT, deleted_at TEXT
        );
        """
    )
    for index in range(1, count + 1):
        raw_text = (f"shared{index} anchor{index} detail{index} "
                    + (f"context{index} " * 30))
        point_text = (f"shared{index} anchor{index} detail{index} "
                      + (f"context{index} " * 35))
        conn.execute(
            "INSERT INTO raw_turns VALUES(?,?,?,?,?,?,?,?)",
            (index, raw_text, raw_text, f"p{index}", f"r{index}",
             f"content{index}", 0, None),
        )
        conn.execute(
            "INSERT INTO distilled_points VALUES(?,?,?,?,?,?,?,?)",
            (index, index, f"subject{index}", point_text, f"sub{index}",
             f"shared{index} anchor{index}", "semantic_verified", None),
        )
        conn.execute(
            "INSERT INTO rag_chunks VALUES(?,?,?,?,?)",
            (100 + index, index, index, point_text, None),
        )
    conn.commit()


def test_benchmark_build_is_exact_five_raw_grounded_and_history_preserving():
    mod = load_module("real_query_benchmark_build_test", "clm_real_query_benchmark.py")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    mod.init_table(conn)
    _seed_raw_grounded_benchmark(conn, 5)
    conn.execute(
        f"INSERT INTO {mod.REAL_TABLE}(query_text,expected_point_ids,qtype,source_point_id,built_at,batch_id) "
        "VALUES(?,?,?,?,?,?)",
        ("history", "[999]", "paraphrase", 999, "old", "old-batch"),
    )
    conn.commit()

    built = mod.build_real_set(conn)
    rows = conn.execute(
        f"SELECT expected_point_ids,qtype,source_point_id FROM {mod.REAL_TABLE} "
        "WHERE batch_id=? ORDER BY id", (built["batch_id"],),
    ).fetchall()

    assert built["built"] == 5
    assert built["history_before"] == 1 and built["history_after"] == 6
    assert built["history_preserved"] is True
    assert [row["qtype"] for row in rows] == [
        "paraphrase", "paraphrase", "fill_blank", "fill_blank", "ambiguous",
    ]
    assert all(json.loads(row["expected_point_ids"]) == [row["source_point_id"]]
               for row in rows)
    assert all(len(words) >= 2 for words in built["shared_keywords"])
    assert conn.execute(
        f"SELECT COUNT(*) FROM {mod.REAL_TABLE} WHERE batch_id='old-batch'"
    ).fetchone()[0] == 1
    conn.close()

    insufficient = sqlite3.connect(":memory:")
    insufficient.row_factory = sqlite3.Row
    mod.init_table(insufficient)
    _seed_raw_grounded_benchmark(insufficient, 4)
    try:
        mod.build_real_set(insufficient)
    except RuntimeError as exc:
        assert "insufficient fresh raw-grounded candidates" in str(exc)
    else:
        raise AssertionError("insufficient benchmark candidates must fail loud")
    assert insufficient.execute(f"SELECT COUNT(*) FROM {mod.REAL_TABLE}").fetchone()[0] == 0
    insufficient.close()


def test_benchmark_repeats_separate_api_errors_exact_and_same_raw():
    mod = load_module("real_query_benchmark_repeat_test", "clm_real_query_benchmark.py")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    mod.init_table(conn)
    _seed_raw_grounded_benchmark(conn, 5)
    built = mod.build_real_set(conn)
    query_rows = conn.execute(
        f"SELECT query_text,source_point_id FROM {mod.REAL_TABLE} WHERE batch_id=?",
        (built["batch_id"],),
    ).fetchall()
    sibling_by_query = {}
    for query_row in query_rows:
        source_id = int(query_row["source_point_id"])
        sibling_id = 1000 + source_id
        raw_id = source_id
        point_text = f"sibling for source {source_id} " + ("detail " * 40)
        conn.execute(
            "INSERT INTO distilled_points VALUES(?,?,?,?,?,?,?,?)",
            (sibling_id, raw_id, "sibling", point_text, "sub", "evidence",
             "semantic_verified", None),
        )
        chunk_id = 2000 + source_id
        conn.execute("INSERT INTO rag_chunks VALUES(?,?,?,?,?)",
                     (chunk_id, sibling_id, raw_id, point_text, None))
        sibling_by_query[query_row["query_text"]] = (sibling_id, chunk_id)
    conn.commit()
    calls = {"count": 0}

    def fake_search(query, top_k, api):
        calls["count"] += 1
        if calls["count"] == 1:
            return {"ok": False, "hits": [], "url": None,
                    "tried": [api], "error": "timeout"}
        sibling_id, chunk_id = sibling_by_query[query]
        return {"ok": True, "hits": [{"point_id": sibling_id, "id": chunk_id}],
                "url": api, "tried": [api], "error": None}
  # type: ignore[reportAttributeAccessIssue]
    mod.hybrid_search_with_status = fake_search
    result = mod.run_benchmark(conn, k=5, batch_id=built["batch_id"], repeats=3)

    assert result["n_attempts"] == 15 and calls["count"] == 15
    assert result["api_error_count"] == 1
    assert result["retrieval_miss_count"] == 14
    assert result["end_to_end_failure_count"] == 15
    assert len(result["api_failures"]) == 1
    assert all(item["status"] == "ok" for item in result["retrieval_misses"])
    assert result["successful_only"]["recall_at_5"] == 0.0
    assert result["successful_only"]["same_raw_hit_at_5"] == 1.0
    assert mod.run_benchmark(conn, use_api=False)["error_name"] == "DIRECT_MODE_UNSUPPORTED"
    conn.close()

def test_apply_all_terminal_rejects_stale_targets_and_fails_retryable_errors(tmp_path):
    from datetime import datetime, timezone

    mod = load_module('routes_write_review_queue_test', 'clm_lib/routes_write.py')
    db = tmp_path / 'review.db'
    conn = sqlite3.connect(db)
    conn.execute('CREATE TABLE review_queue (queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT, payload_json TEXT, source_refs_json TEXT, status TEXT, ingested_at TEXT, decided_at TEXT, decided_by TEXT, applied_point_id INTEGER)')
    conn.execute('CREATE TABLE distilled_points (id INTEGER PRIMARY KEY, deleted_at TEXT)')
    rows = [
        ('stale-1', 'metadata_enrich', json.dumps({'target_id': 91}), '[]', 'pending', '2026-01-01'),
        ('stale-2', 'metadata_enrich', json.dumps({'target_id': 92}), '[]', 'pending', '2026-01-02'),
    ]
    conn.executemany('INSERT INTO review_queue(queue_id,candidate_type,payload_json,source_refs_json,status,ingested_at) VALUES(?,?,?,?,?,?)', rows)
    conn.commit()
    conn.close()

    logs = []  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.connect = lambda: sqlite3.connect(db)  # type: ignore[reportAttributeAccessIssue]
    mod._ensure_review_table = lambda _conn: None  # type: ignore[reportAttributeAccessIssue]
    mod.datetime = datetime  # type: ignore[reportAttributeAccessIssue]
    mod.timezone = timezone  # type: ignore[reportAttributeAccessIssue]
    mod.json = json  # type: ignore[reportAttributeAccessIssue]
    mod._apply_log = logs.append  # type: ignore[reportAttributeAccessIssue]
    mod.HOME = tmp_path  # type: ignore[reportAttributeAccessIssue]
    mod.SERVER_GENERATION = 'live-gen-1'
    (tmp_path / 'qsleep' / 'ledger').mkdir(parents=True)

    result = mod.handle_qjobs_apply_all({'candidate_type': 'metadata_enrich', 'limit': 10, 'generation': 'live-gen-1'})
    assert result['ok'] is True
    assert result['applied'] == 0 and result['rejected'] == 2 and result['failed'] == 0
    conn = sqlite3.connect(db)
    assert conn.execute('SELECT DISTINCT status FROM review_queue').fetchall() == [('rejected',)]
    conn.execute('UPDATE review_queue SET status=?', ('pending',))
    conn.commit()
    conn.close()  # type: ignore[reportAttributeAccessIssue]
    mod.handle_review_apply = lambda _body: {'ok': False, 'error_name': 'SQLITE_BUSY'}
    retryable = mod.handle_qjobs_apply_all({'candidate_type': 'metadata_enrich', 'limit': 10, 'generation': 'live-gen-1'})
    assert retryable['ok'] is False
    assert retryable['failed'] == 2
    assert retryable['error_name'] == 'APPLY_ALL_FAILED'
def test_model_sync_watchdog_converges_atomically_and_fails_loud(tmp_path, monkeypatch):
    # Run as a script, the watchdog's own directory is sys.path[0], which is where
    # `_qbackend_shim` lives. load_module adds no path, so the test used to pass only
    # after another module had inserted qsleep/bin at import time (collection order).
    monkeypatch.syspath_prepend(str(ROOT / "qsleep" / "bin"))
    mod = load_module('model_sync_watchdog_test', '../qsleep/bin/model_sync_watchdog.py')
    home = tmp_path / 'toolq'
    ledger = home / 'qsleep' / 'ledger'
    state = home / 'q_agent' / 'state'
    ledger.mkdir(parents=True)
    state.mkdir(parents=True)  # type: ignore[reportAttributeAccessIssue]
    mod.HOME = home  # type: ignore[reportAttributeAccessIssue]
    mod.LED = ledger  # type: ignore[reportAttributeAccessIssue]
    mod.STATE_DIR = state  # type: ignore[reportAttributeAccessIssue]
    mod.LOG_FILE = ledger / 'watchdog.log'  # type: ignore[reportAttributeAccessIssue]
    mod.QNIGHT_BACKEND = ledger / 'qnight_backend.json'  # type: ignore[reportAttributeAccessIssue]
    mod.QSLEEP_BACKEND = ledger / 'qsleep_backend.json'  # type: ignore[reportAttributeAccessIssue]
    mod.QGEN_BACKEND = ledger / 'qgen_backend.json'  # type: ignore[reportAttributeAccessIssue]
    mod.CFG_QNIGHT = state / 'config.qnight.json'  # type: ignore[reportAttributeAccessIssue]
    mod.CFG_QSLEEP = state / 'config.qsleep.json'  # type: ignore[reportAttributeAccessIssue]
    mod.CFG_DEFAULT = state / 'config.json'

    def write(path, data):
        path.write_text(json.dumps(data), encoding='utf-8')
    write(mod.QNIGHT_BACKEND, {'backend': 'api', 'model': 'night-new'})
    write(mod.QSLEEP_BACKEND, {'backend': 'api', 'model': 'sleep-new'})
    write(mod.QGEN_BACKEND, {'backend': 'api', 'model': 'night-old'})
    base = {'base_url': 'https://api.example.com/v1', 'state_version': 4}
    write(mod.CFG_QNIGHT, dict(base, model='night-old'))
    write(mod.CFG_QSLEEP, dict(base, model='sleep-old'))
    write(mod.CFG_DEFAULT, dict(base, model='default-old'))

    assert mod.main() == 0
    qnight = json.loads(mod.CFG_QNIGHT.read_text(encoding='utf-8'))
    qsleep = json.loads(mod.CFG_QSLEEP.read_text(encoding='utf-8'))
    default = json.loads(mod.CFG_DEFAULT.read_text(encoding='utf-8'))
    qgen = json.loads(mod.QGEN_BACKEND.read_text(encoding='utf-8'))
    assert (qnight['model'], default['model'], qgen['model']) == ('night-new', 'night-new', 'night-new')
    assert qsleep['model'] == 'sleep-new'
    assert (qnight['state_version'], qsleep['state_version'], default['state_version']) == (5, 5, 5)
    assert mod.main() == 0
    assert json.loads(mod.CFG_DEFAULT.read_text(encoding='utf-8'))['state_version'] == 5

    mod.QNIGHT_BACKEND.unlink()
    assert mod._run() == 1


def create_ingest_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE raw_turns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            writer TEXT NOT NULL,
            session_id TEXT,
            project TEXT,
            source_path TEXT,
            source_line_start INTEGER,
            source_line_end INTEGER,
            source_user_id TEXT,
            source_assistant_id TEXT,
            turn_index INTEGER,
            user_timestamp TEXT,
            assistant_timestamp TEXT,
            user_prompt TEXT,
            assistant_response TEXT,
            prompt_sha256 TEXT,
            response_sha256 TEXT,
            content_hash TEXT UNIQUE,
            redacted INTEGER,
            status TEXT,
            created_at TEXT,
            zone TEXT,
            source_type TEXT,
            deleted_at TEXT,
            deleted_by TEXT,
            deleted_reason TEXT
        );
        CREATE TABLE zone_index (
            raw_turn_id INTEGER NOT NULL,
            zone TEXT NOT NULL,
            subzone TEXT,
            ingested_at TEXT NOT NULL,
            PRIMARY KEY(raw_turn_id, zone)
        );
        """
    )


def test_ingest_identity_is_session_independent_and_retry_is_idempotent():
    mod = load_module("routes_write_ingest_test", "clm_lib/routes_write.py")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    create_ingest_schema(conn)
    def upsert_zone_index(c, raw_id, zone, subzone, ts):
        c.execute("DELETE FROM zone_index WHERE raw_turn_id=?", (raw_id,))
        c.execute(
            "INSERT INTO zone_index(raw_turn_id,zone,subzone,ingested_at) VALUES(?,?,?,?)",
            (raw_id, zone, subzone, ts),
        )
  # type: ignore[reportAttributeAccessIssue]
    mod._upsert_zone_index = upsert_zone_index
    kwargs = dict(
        writer="A",
        project="project",
        source_type="file",
        source_path=r"C:\docs\memory.txt",
        line_start=1,
        line_end=10,
        turn_index=0,
        created_at="2026-07-16T00:00:00+00:00",
        text="same chunk",
        prompt_hash="abc123",
        zone="Z3",
        subzone=None,
    )
    first, first_id = mod._insert_ingest_chunk(conn, session_id="generated-1", **kwargs)
    second, second_id = mod._insert_ingest_chunk(conn, session_id="generated-2", **kwargs)
    assert first is True
    assert second is False
    assert first_id == second_id
    assert conn.execute("SELECT COUNT(*) FROM raw_turns").fetchone()[0] == 1

    conn.execute(
        "UPDATE raw_turns SET deleted_at='2026-07-16', deleted_by='test' WHERE id=?",
        (first_id,),
    )
    restored, restored_id = mod._insert_ingest_chunk(
        conn, session_id="generated-3", **kwargs
    )
    assert restored is True
    assert restored_id == first_id
    row = conn.execute(
        "SELECT deleted_at, session_id FROM raw_turns WHERE id=?", (first_id,)
    ).fetchone()
    assert row["deleted_at"] is None
    assert row["session_id"] == "generated-3"


def test_read_routes_never_open_writer_and_scoped_search_expands_before_limit():
    mod = load_module("routes_read_scope_test", "clm_lib/routes_read.py")
    for handler in (
        mod.handle_pre_search,
        mod.handle_query,
        mod.handle_filter_preview,
    ):
        source = inspect.getsource(handler)
        assert "refresh_rule_bridge" not in source
        assert "with connect()" not in source
        assert "ensure_filter_schema" not in source
    assert "_ensure_review_table" not in inspect.getsource(mod.handle_review_list)

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, deleted_at TEXT)")
    conn.executemany(
        "INSERT INTO rag_chunks(id,deleted_at) VALUES(?,NULL)",
        [(idx,) for idx in range(1, 21)],
    )
    # Unscoped search deliberately expands to the candidate floor
    # (CLM_QUERY_CANDIDATE_K, default 50) so RRF/rerank can still recover a
    # relevant rank-12 memory; cutting every channel at the small requested
    # top_k was the Recall@5=0.40 regression this P6 upgrade fixes.
    assert mod._scoped_candidate_limit(conn, 3, [], []) == 50
    # P2#7: scoped search shares the bounded channel pool; no full-table COUNT
    # is allowed on the request path just to choose the candidate budget.
    assert mod._scoped_candidate_limit(conn, 3, ["Z1"], []) == 50


def test_pre_search_and_query_share_hybrid_retrieval_core():
    # P6 unify: /pre_search and /query MUST retrieve through the same engine so
    # they never disagree for the same question. Both delegate to
    # _hybrid_retrieve (multi-branch + live-chain semantic + weighted RRF +
    # rerank cache + finalize); the old per-chunk merge_hits fan-out is gone.
    mod = load_module("routes_read_unify_test", "clm_lib/routes_read.py")
    pre = inspect.getsource(mod.handle_pre_search)
    qry = inspect.getsource(mod.handle_query)
    assert "_hybrid_retrieve(" in pre
    assert "_hybrid_retrieve(" in qry
    assert "hit_groups" not in pre
    assert callable(mod._hybrid_retrieve)
def test_ask_propagates_retrieval_error_and_uses_hit_id_as_chunk_id():
    mod = load_module("routes_read_ask_test", "clm_lib/routes_read.py")  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.time = time  # type: ignore[reportAttributeAccessIssue]
    mod.clean_space = lambda value: " ".join(str(value or "").split())  # type: ignore[reportAttributeAccessIssue]
    mod.clamp_int = lambda value, default, low, high: default  # type: ignore[reportAttributeAccessIssue]
    mod.handle_pre_search = lambda body: {
        "ok": False,
        "result": "error",
        "error_name": "DatabaseError",
        "reason": "read failed",
    }
    result = mod.handle_ask({"question": "test"})
    assert result["ok"] is False
    assert result["error_name"] == "DatabaseError"
    planner = Path(__file__).resolve().parents[1] / "bin" / "clm_lib" / "ask_planner.py"
    planner_src = planner.read_text(encoding="utf-8")
    assert 'h.get("chunk_id") or h.get("id")' in planner_src


def test_ask_no_context_emits_quality_fields_not_coverage():
    mod = load_module("routes_read_ask_diag_test", "clm_lib/routes_read.py")
    pre_src = inspect.getsource(mod.handle_pre_search)
    assert 'body.get("fts_only")' in pre_src
    assert 'globals().get("fts_query")' in pre_src
    assert "_hybrid_retrieve(" in pre_src
    assert "retrieval_trace" in pre_src
    assert "run_channel_bounded(" in pre_src
    fields_src = inspect.getsource(mod._ask_fields)
    assert "ask_quality" in fields_src
    assert '"coverage"' not in fields_src
    assert "coverage_pct" not in fields_src  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.time = time  # type: ignore[reportAttributeAccessIssue]
    mod.clean_space = lambda value: " ".join(str(value or "").split())
    seen: list[dict] = []

    def fake_pre(body):
        seen.append(dict(body))
        return {
            "ok": True,
            "hits": [],
            "hit_gate": {"reason_code": "no_hits", "accepted": False},
            "retrieval_trace": {"query_budget_ms": 15000, "retrieve_stage": "S0"},
        }
  # type: ignore[reportAttributeAccessIssue]
    mod.handle_pre_search = fake_pre
    result = mod.handle_ask({"question": "xyzzy-unknown-ask-kpi-token"})
    assert result["ok"] is True
    assert result["result"] == "no_context"
    assert result["hit_count"] == 0
    assert result["gate_reason"] == "no_hits"
    assert result["query_budget_ms"] == 15000
    assert result["fallback_used"] is False
    assert result["retrieve_stage"] == "S0"
    quality = result["ask_quality"]
    assert quality["result"] == "no_context"
    assert quality["hit_count"] == 0
    assert quality["fallback_used"] is False
    assert "coverage" not in quality
    assert "coverage_pct" not in quality
    assert "coverage_percent" not in result
    assert any(body.get("fts_only") for body in seen)

def create_browse_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE raw_turns(
            id INTEGER PRIMARY KEY, writer TEXT, session_id TEXT, project TEXT,
            turn_index INTEGER, user_prompt TEXT, assistant_response TEXT,
            status TEXT, created_at TEXT, zone TEXT, deleted_at TEXT
        );
        CREATE TABLE distilled_points(
            id INTEGER PRIMARY KEY, raw_turn_id INTEGER, subject TEXT, point TEXT,
            confidence REAL, verify_status TEXT, rag_indexed INTEGER, deleted_at TEXT
        );
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, deleted_at TEXT);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY, deleted_at TEXT);
        """
    )
    conn.executemany(
        "INSERT INTO raw_turns VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        [
            (1, "A", "s", "p", 0, "live z1", "", "captured", "now", "Z1", None),
            (2, "A", "s", "p", 1, "deleted z1", "", "captured", "now", "Z1", "gone"),
            (3, "A", "s", "p", 2, "live z2", "", "captured", "now", "Z2", None),
        ],
    )
    conn.executemany(
        "INSERT INTO distilled_points VALUES(?,?,?,?,?,?,?,?)",
        [
            (1, 1, "live", "point", 1.0, "ok", 1, None),
            (2, 2, "deleted", "point", 1.0, "ok", 1, "gone"),
            (3, 3, "other zone", "point", 1.0, "ok", 1, None),
        ],
    )
    conn.execute("INSERT INTO rag_chunks VALUES(1,NULL)")
    conn.execute("INSERT INTO vector_chunks VALUES(1,NULL)")
    conn.commit()
    conn.close()


def test_browse_filters_zone_and_deleted_rows_then_fails_loud(tmp_path: Path):
    mod = load_module("routes_read_browse_test", "clm_lib/routes_read.py")
    db = tmp_path / "browse.db"
    create_browse_db(db)  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.connect_readonly = lambda: sqlite3.connect(db)  # type: ignore[reportAttributeAccessIssue]
    mod._zone_index_available = lambda conn: False  # type: ignore[reportAttributeAccessIssue]
    mod.log_event = lambda event: None  # type: ignore[reportAttributeAccessIssue]
    mod.exception_event = lambda kind, exc, **fields: {"kind": kind, **fields}

    result = mod.handle_browse({"zone": "Z1", "limit": 20, "scan": True})
    assert result["ok"] is True
    assert [row["id"] for row in result["recent_raw_turns"]] == [1]
    assert [row["id"] for row in result["recent_distilled"]] == [1]
    assert result["counts"]["raw_turns"] == 2
    conn = sqlite3.connect(db)
    conn.execute("DROP TABLE vector_chunks")
    conn.commit()
    conn.close()
    failed = mod.handle_browse({"zone": "Z1", "scan": True})
    assert failed["ok"] is False
    assert failed["error_name"] == "RuntimeError"


def test_browse_default_serves_the_snapshot_and_shares_the_scan_slot(tmp_path: Path, monkeypatch):
    # Dashboard polls read the publisher snapshot (Point 2); only JSON true scans. A
    # browse scan takes the one request-scan slot the maintenance probe takes too,
    # and answers degraded when its budget runs out.
    mod = load_module("routes_read_browse_default_test", "clm_lib/routes_read.py")
    import clm_lib.dashboard_publisher as pub

    reads = []

    class _Snapshot:
        def read(self, kind, body):
            reads.append(kind)
            return {"status": "snapshot"}

    def _no_db():
        raise AssertionError("browse read opened the DB")

    monkeypatch.setattr(pub, "get_publisher", lambda home, database: _Snapshot())
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.HOME, mod.DB_PATH = tmp_path, tmp_path / "db"  # type: ignore[reportAttributeAccessIssue]
    mod.connect_readonly = _no_db  # type: ignore[reportAttributeAccessIssue]
    for body in ({}, None, {"scan": "true"}, {"scan": 1}, {"zone": "Z1", "limit": 20}):
        assert mod.handle_browse(body) == {"status": "snapshot"}, body
    assert reads == ["browse"] * 5
    assert mod._REQUEST_SCAN.acquire(blocking=False)
    try:
        busy = mod.handle_browse({"scan": True})
    finally:
        mod._REQUEST_SCAN.release()
    assert busy == {"ok": False, "result": "browse", "status": "degraded",
                    "read_only": True, "reason": "request_scan_in_progress"}
    db = tmp_path / "browse.db"
    create_browse_db(db)
    mod.connect_readonly = lambda: sqlite3.connect(db)  # type: ignore[reportAttributeAccessIssue]
    mod._zone_index_available = lambda conn: False  # type: ignore[reportAttributeAccessIssue]
    done = mod.handle_browse({"scan": True})
    assert [row["id"] for row in done["recent_raw_turns"]] == [3, 1]
    assert [row["id"] for row in done["recent_distilled"]] == [3, 1]
    conn = sqlite3.connect(db)
    conn.executemany("INSERT INTO raw_turns(id, zone) VALUES(?, 'Z1')", [(i,) for i in range(10, 5010)])
    conn.commit()
    conn.close()
    mod._scan_budget = lambda body: 0.0  # type: ignore[reportAttributeAccessIssue]
    assert mod.handle_browse({"scan": True}) == {
        "ok": False, "result": "browse", "status": "degraded", "read_only": True,
        "reason": "request_scan_budget_exhausted", "budget_s": 0.0}
    assert mod._REQUEST_SCAN.acquire(blocking=False)
    mod._REQUEST_SCAN.release()


def test_maintenance_diagnostics_and_accepted_review_are_read_only(tmp_path: Path):
    mod = load_module("routes_read_diagnostics_test", "clm_lib/routes_read.py")
    db = tmp_path / "diagnostics.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,writer TEXT,zone TEXT,deleted_at TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY,raw_turn_id INTEGER,vector_eligible INTEGER,deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY,point_id INTEGER,deleted_at TEXT);
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY,chunk_id INTEGER);
        CREATE TABLE zone_index(raw_turn_id INTEGER,zone TEXT);
        CREATE TABLE review_queue(queue_id TEXT,cluster_id TEXT,candidate_type TEXT,payload_json TEXT,
          source_refs_json TEXT,status TEXT,ingested_at TEXT,decided_at TEXT,decided_by TEXT,applied_point_id INTEGER);
        INSERT INTO raw_turns VALUES(1,'claude','Z1',NULL),(2,NULL,NULL,NULL);
        INSERT INTO distilled_points VALUES(1,1,1,NULL);
        INSERT INTO rag_chunks VALUES(1,1,NULL);
        INSERT INTO vector_chunks VALUES(1,1);
        INSERT INTO review_queue VALUES('q','c','x','{"zone":"Z1"}','[]','applied','now',NULL,NULL,NULL);
        """
    )
    conn.commit()
    conn.close()  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.connect_readonly = lambda: sqlite3.connect("file:%s?mode=ro" % db.as_posix(), uri=True)

    result = mod.handle_maintenance_diagnostics({"scan": True})
    assert result["status"] == "degraded"
    assert result["query_only"] is True
    assert result["coverage"]["distilled_to_rag"]["ratio"] == 1.0
    assert result["contamination"]["unknown_source"] == 1
    assert result["review"]["accepted_only"] == {"status": "applied", "count": 1}
    review = mod.handle_review_list({"accepted_only": True, "zone": "Z1"})
    assert review["accepted_only"] is True
    assert [item["queue_id"] for item in review["items"]] == ["q"]


def test_maintenance_diagnostics_counts_all_foreign_keys_and_deleted_parents(tmp_path: Path):
    mod = load_module("routes_read_integrity_test", "clm_lib/routes_read.py")
    db = tmp_path / "integrity.db"
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA foreign_keys=OFF")
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,writer TEXT,zone TEXT,deleted_at TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY,raw_turn_id INTEGER,vector_eligible INTEGER,
          deleted_at TEXT,FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id));
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY,point_id INTEGER,deleted_at TEXT,
          FOREIGN KEY(point_id) REFERENCES distilled_points(id));
        CREATE TABLE vector_chunks(id INTEGER PRIMARY KEY,chunk_id INTEGER,
          FOREIGN KEY(chunk_id) REFERENCES rag_chunks(id));
        INSERT INTO raw_turns VALUES(1,'claude','Z1','deleted');
        INSERT INTO distilled_points VALUES(1,1,1,'deleted');
        INSERT INTO distilled_points VALUES(2,1,1,NULL);
        INSERT INTO rag_chunks VALUES(1,1,NULL);
        INSERT INTO vector_chunks VALUES(1,99);
        INSERT INTO vector_chunks VALUES(2,98);
        INSERT INTO vector_chunks VALUES(3,97);
        """
    )
    conn.commit()
    conn.close()  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.connect_readonly = lambda: sqlite3.connect("file:%s?mode=ro" % db.as_posix(), uri=True)

    result = mod.handle_maintenance_diagnostics({"scan": True, "samples": 1})
    assert result["status"] == "failed"
    assert result["foreign_key_violations"]["count"] == 3
    assert len(result["foreign_key_violations"]["sample"]) == 1
    assert result["orphans"]["rag_chunks"] == 1
    assert result["orphans"]["distilled_points"] == 1

def create_purge_db(path: Path) -> None:
    from clm_lib.schema import ensure_schema, soft_delete_subtree
    from test_schema_cascade_contract import _seed_lineage
    with sqlite3.connect(path) as conn:
        ensure_schema(conn)
        ids = _seed_lineage(conn)
        affected = {}
        soft_delete_subtree(conn, raw_turn_ids=[ids[0]], actor="filter:evt", reason="test",
                            stamp="gone", affected=affected)
        conn.execute(
            "INSERT INTO filter_events(event_id,action,actor,reason,created_at,match_json,affected_json) VALUES(?,?,?,?,?,?,?)",
            ("evt", "delete", "test", "test", "gone",
             json.dumps({"delete_owner": "filter:evt"}), json.dumps(affected)),
        )
    conn.close()


def test_filter_purge_removes_all_vector_namespaces(tmp_path: Path):
    mod = load_module("routes_write_purge_test", "clm_lib/routes_write.py")
    db = tmp_path / "purge.db"
    create_purge_db(db)

    def connect():
        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row
        return conn
  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.connect = connect  # type: ignore[reportAttributeAccessIssue]
    mod.ensure_filter_schema = lambda conn: None  # type: ignore[reportAttributeAccessIssue]
    mod.clean_space = lambda value: str(value or "").strip()  # type: ignore[reportAttributeAccessIssue]
    mod.norm_actor = lambda value: str(value or "test")  # type: ignore[reportAttributeAccessIssue]
    mod.quote_ident = lambda value: '"' + value.replace('"', '""') + '"'  # type: ignore[reportAttributeAccessIssue]
    mod._rebuild_rag_fts = lambda conn: None  # type: ignore[reportAttributeAccessIssue]
    mod.utc_now = lambda: "2026-07-16T00:00:00+00:00"  # type: ignore[reportAttributeAccessIssue]
    mod.log_event = lambda event: None  # type: ignore[reportAttributeAccessIssue]
    mod.json = json  # type: ignore[reportAttributeAccessIssue]
    mod.uuid = uuid  # type: ignore[reportAttributeAccessIssue]
    mod.time = time

    result = mod.handle_filter_purge(
        {"event_id": "evt", "confirm": "PURGE", "actor": "test"}
    )
    assert result["ok"] is True
    conn = sqlite3.connect(db)
    for table in (
        "vector_chunks",
        "vector_chunks_v2",
        "vector_chunks_semantic",
        "rag_chunks",
        "distilled_points",
        "raw_turns",
    ):
        assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
    conn.close()


def test_zone_delete_refuses_non_purge_when_references_exist(tmp_path: Path, monkeypatch):
    # Built from the real schema: #106 snapshots zones.description/subzones_json before the
    # guard, so the hand-rolled tables failed with NameError/OperationalError and left
    # ZoneInUse with no live gate (FIX_TOOLQ_1809).
    monkeypatch.syspath_prepend(str(BIN))
    from clm_lib.schema import ensure_schema

    mod = load_module("routes_write_zone_guard_test", "clm_lib/routes_write.py")
    db = tmp_path / "zone.db"
    conn = sqlite3.connect(db)
    ensure_schema(conn)
    conn.execute("INSERT INTO zones(name,created_at) VALUES('CUSTOM','now')")
    conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,"
        "source_line_end,turn_index,user_prompt,assistant_response,prompt_sha256,"
        "response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','s','p','f',1,2,1,'q','a','p','r','h','now','CUSTOM')"
    )
    conn.commit()
    conn.close()
    mod._bind_api_globals = lambda: None
    mod.clean_space = lambda value: str(value or "").strip()
    mod.connect = lambda: sqlite3.connect(db)
    # Same body as clm_librarian_api.ensure_filter_schema, including its pre-BEGIN commit.
    mod.ensure_filter_schema = lambda connection: (ensure_schema(connection), connection.commit())
    result = mod.handle_zone_delete({"name": "CUSTOM", "purge_data": False})
    assert result["ok"] is False, result
    assert result["error_name"] == "ZoneInUse"
    assert result["references"]["active_raw_turns"] == 1
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM zones WHERE name='CUSTOM'").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM raw_turns WHERE deleted_at IS NULL").fetchone()[0] == 1
    conn.close()


def test_ask_routes_through_librarian_and_selected_model_slot(tmp_path):
    mod = load_module("routes_read_ask_slot_test", "clm_lib/routes_read.py")
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text(
        json.dumps({"backend": "api", "model": "laguna-s-2.1"}), encoding="utf-8")  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.HOME = tmp_path  # type: ignore[reportAttributeAccessIssue]
    mod.time = time  # type: ignore[reportAttributeAccessIssue]
    mod.clean_space = lambda value: " ".join(str(value or "").split())  # type: ignore[reportAttributeAccessIssue]
    mod.clamp_int = lambda value, default, low, high: default  # type: ignore[reportAttributeAccessIssue]
    mod.handle_pre_search = lambda body: {  # type: ignore[reportAttributeAccessIssue]
        "ok": True, "hits": [{"id": 9, "point": "fact", "snippet": "evidence", "zone": "Z1"}]}  # type: ignore[reportAttributeAccessIssue]
    mod.log_event = lambda event: None
    captured = {}

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self, *args):
            return json.dumps({
                "model": "laguna-s-2.1",
                "choices": [{"message": {"content": "answer [1]"}}],
                "usage": {"total_tokens": 7},
            }).encode("utf-8")

    import urllib.request
    old_urlopen = urllib.request.urlopen
    try:
        def fake_urlopen(request, timeout=0):
            captured["headers"] = {key.lower(): value for key, value in request.header_items()}
            return Response()
        urllib.request.urlopen = fake_urlopen
        result = mod.handle_ask({"question": "test", "backend": "auto",
                                 "model_target": "qnight"})
    finally:
        urllib.request.urlopen = old_urlopen

    assert result["ok"] is True
    assert result["retrieval"] == "librarian/pre_search"
    assert result["model_target"] == "qnight"
    assert result["model"] == "laguna-s-2.1"
    assert captured["headers"]["x-qgen-target"] == "qnight"
    assert captured["headers"]["x-qgen-model"] == "laguna-s-2.1"


def test_ask_rejects_unknown_model_slot():
    mod = load_module("routes_read_ask_bad_slot_test", "clm_lib/routes_read.py")  # type: ignore[reportAttributeAccessIssue]
    mod._bind_api_globals = lambda: None  # type: ignore[reportAttributeAccessIssue]
    mod.time = time  # type: ignore[reportAttributeAccessIssue]
    mod.clean_space = lambda value: " ".join(str(value or "").split())  # type: ignore[reportAttributeAccessIssue]
    mod.clamp_int = lambda value, default, low, high: default  # type: ignore[reportAttributeAccessIssue]
    mod.handle_pre_search = lambda body: {"ok": True, "hits": [{"id": 1, "point": "x"}]}
    result = mod.handle_ask({"question": "test", "model_target": "other"})
    assert result["ok"] is False
    assert result["error_name"] == "ASK_TARGET_INVALID"


def test_fts_rebuild_paths_index_aliases_not_just_tags():
    # P6 Phase-1 #2: every FTS rebuild/re-index path must fold aliases_json into
    # the FTS `tags` column. Otherwise a rebuild (full/incremental/distill/qnight)
    # silently drops the aliases metadata_enrich indexed, so "same meaning, other
    # words" search misses. Pin the alias-aware rebuild in each source of truth.
    import pathlib
    root = pathlib.Path(__file__).resolve().parents[1]
    api = (root / "bin" / "clm_librarian_api.py").read_text(encoding="utf-8")
    qn = (root / "qsleep" / "bin" / "clm_qnight_runner.py").read_text(encoding="utf-8")
    ds = (root / "bin" / "clm_librarian_distill.py").read_text(encoding="utf-8")
    assert api.count("|| ' ' || COALESCE(aliases_json,'')") >= 2
    assert "COALESCE(r.aliases_json,'')" in api  # stale-detection stays in sync
    assert qn.count("|| ' ' || COALESCE(aliases_json,'')") >= 3
    assert "COALESCE(aliases_json,'')" in ds and "(row[5] or '')" in ds


def test_finalize_ranking_prefers_online_reranker_score():
    # P6 Phase-2 wiring: when the local Qwen3 reranker scored the candidates its
    # relevance score dominates the final ordering (RRF + literal boosts become
    # tie-breakers), and _hybrid_retrieve actually calls the online reranker.
    mod = load_module("routes_read_rerank_test", "clm_lib/routes_read.py")
    hits = [
        {"id": 1, "rrf_score": 0.9, "raw_turn_id": 11, "online_rerank_score": 0.10},
        {"id": 2, "rrf_score": 0.1, "raw_turn_id": 12, "online_rerank_score": 0.99},
    ]
    out = mod._finalize_hit_ranking(hits, "capital of China", top_k=2)
    assert [h["id"] for h in out] == [2, 1]
    assert "_online_rerank(" in inspect.getsource(mod._hybrid_retrieve)
