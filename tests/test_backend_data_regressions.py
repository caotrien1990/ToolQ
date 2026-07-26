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
    conn.executemany(
        f"INSERT INTO {mod.REAL_TABLE}(query_text,expected_point_ids,qtype,source_point_id,built_at,batch_id) "
        "VALUES(?,?,?,?,?,?)",
        [
            ("old", "[1]", "paraphrase", 1, "2026-01-01", "old-batch"),
            ("new", "[2]", "fill_blank", 2, "2026-02-01", "new-batch"),
        ],
    )
    conn.commit()
    mod.hybrid_search = lambda query, top_k, api: [{"point_id": 2, "id": 20}]

    result = mod.run_benchmark(conn, k=5)

    assert result["batch_id"] == "new-batch"
    assert result["n_queries"] == 1
    assert result["per_query"][0]["query_text"] == "new"
    conn.close()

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
    assert mod._scoped_candidate_limit(conn, 3, [], []) == 3
    assert mod._scoped_candidate_limit(conn, 3, ["Z1"], []) == 20


def test_ask_propagates_retrieval_error_and_uses_hit_id_as_chunk_id():
    mod = load_module("routes_read_ask_test", "clm_lib/routes_read.py")
    mod._bind_api_globals = lambda: None
    mod.time = time
    mod.clean_space = lambda value: " ".join(str(value or "").split())
    mod.clamp_int = lambda value, default, low, high: default
    mod.handle_pre_search = lambda body: {
        "ok": False,
        "result": "error",
        "error_name": "DatabaseError",
        "reason": "read failed",
    }
    result = mod.handle_ask({"question": "test"})
    assert result["ok"] is False
    assert result["error_name"] == "DatabaseError"
    assert 'h.get("chunk_id") or h.get("id")' in inspect.getsource(mod.handle_ask)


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
    create_browse_db(db)
    mod._bind_api_globals = lambda: None
    mod.connect_readonly = lambda: sqlite3.connect(db)
    mod._zone_index_available = lambda conn: False
    mod.log_event = lambda event: None
    mod.exception_event = lambda kind, exc, **fields: {"kind": kind, **fields}

    result = mod.handle_browse({"zone": "Z1", "limit": 20})
    assert result["ok"] is True
    assert [row["id"] for row in result["recent_raw_turns"]] == [1]
    assert [row["id"] for row in result["recent_distilled"]] == [1]
    assert result["counts"]["raw_turns"] == 2

    conn = sqlite3.connect(db)
    conn.execute("DROP TABLE vector_chunks")
    conn.commit()
    conn.close()
    failed = mod.handle_browse({"zone": "Z1"})
    assert failed["ok"] is False
    assert failed["error_name"] == "RuntimeError"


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
    conn.close()
    mod._bind_api_globals = lambda: None
    mod.connect_readonly = lambda: sqlite3.connect("file:%s?mode=ro" % db.as_posix(), uri=True)

    result = mod.handle_maintenance_diagnostics({})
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
    conn.close()
    mod._bind_api_globals = lambda: None
    mod.connect_readonly = lambda: sqlite3.connect("file:%s?mode=ro" % db.as_posix(), uri=True)

    result = mod.handle_maintenance_diagnostics({"samples": 1})
    assert result["status"] == "failed"
    assert result["foreign_key_violations"]["count"] == 3
    assert len(result["foreign_key_violations"]["sample"]) == 1
    assert result["orphans"]["rag_chunks"] == 1
    assert result["orphans"]["distilled_points"] == 1


def create_purge_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, deleted_at TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY, deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY, deleted_at TEXT);
        CREATE TABLE vector_chunks(
            id INTEGER PRIMARY KEY, chunk_id INTEGER, deleted_at TEXT
        );
        CREATE TABLE vector_chunks_v2(
            id INTEGER PRIMARY KEY, chunk_id INTEGER
        );
        CREATE TABLE vector_chunks_semantic(
            id INTEGER PRIMARY KEY, chunk_id INTEGER
        );
        CREATE TABLE filter_events(
            event_id TEXT PRIMARY KEY, action TEXT, actor TEXT, reason TEXT,
            query TEXT, match_json TEXT, affected_json TEXT,
            affected_count INTEGER, created_at TEXT
        );
        """
    )
    conn.execute("INSERT INTO raw_turns VALUES(1,'gone')")
    conn.execute("INSERT INTO distilled_points VALUES(1,'gone')")
    conn.execute("INSERT INTO rag_chunks VALUES(1,'gone')")
    conn.execute("INSERT INTO vector_chunks VALUES(1,1,'gone')")
    conn.execute("INSERT INTO vector_chunks_v2 VALUES(1,1)")
    conn.execute("INSERT INTO vector_chunks_semantic VALUES(1,1)")
    affected = {
        "raw_turns": [1],
        "distilled_points": [1],
        "rag_chunks": [1],
        "vector_chunks": [1],
    }
    conn.execute(
        "INSERT INTO filter_events(event_id,action,affected_json) VALUES(?,?,?)",
        ("evt", "delete", json.dumps(affected)),
    )
    conn.commit()
    conn.close()


def test_filter_purge_removes_all_vector_namespaces(tmp_path: Path):
    mod = load_module("routes_write_purge_test", "clm_lib/routes_write.py")
    db = tmp_path / "purge.db"
    create_purge_db(db)

    def connect():
        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row
        return conn

    mod._bind_api_globals = lambda: None
    mod.connect = connect
    mod.ensure_filter_schema = lambda conn: None
    mod.clean_space = lambda value: str(value or "").strip()
    mod.norm_actor = lambda value: str(value or "test")
    mod.quote_ident = lambda value: '"' + value.replace('"', '""') + '"'
    mod._rebuild_rag_fts = lambda conn: None
    mod.utc_now = lambda: "2026-07-16T00:00:00+00:00"
    mod.log_event = lambda event: None
    mod.json = json
    mod.uuid = uuid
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


def test_zone_delete_refuses_non_purge_when_references_exist(tmp_path: Path):
    mod = load_module("routes_write_zone_guard_test", "clm_lib/routes_write.py")
    db = tmp_path / "zone.db"
    conn = sqlite3.connect(db)
    conn.executescript(
        """
        CREATE TABLE zones(name TEXT PRIMARY KEY);
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, zone TEXT, deleted_at TEXT);
        CREATE TABLE zone_index(
            raw_turn_id INTEGER, zone TEXT, subzone TEXT, ingested_at TEXT
        );
        CREATE TABLE watched_folders(path TEXT, zone TEXT);
        """
    )
    conn.execute("INSERT INTO zones VALUES('CUSTOM')")
    conn.execute("INSERT INTO raw_turns VALUES(1,'CUSTOM',NULL)")
    conn.commit()
    conn.close()

    mod._bind_api_globals = lambda: None
    mod.clean_space = lambda value: str(value or "").strip()
    mod.connect = lambda: sqlite3.connect(db)
    result = mod.handle_zone_delete({"name": "CUSTOM", "purge_data": False})
    assert result["ok"] is False
    assert result["error_name"] == "ZoneInUse"
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM zones").fetchone()[0] == 1
    conn.close()


def test_ask_routes_through_librarian_and_selected_model_slot(tmp_path):
    mod = load_module("routes_read_ask_slot_test", "clm_lib/routes_read.py")
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text(
        json.dumps({"backend": "api", "model": "laguna-s-2.1"}), encoding="utf-8")
    mod._bind_api_globals = lambda: None
    mod.HOME = tmp_path
    mod.time = time
    mod.clean_space = lambda value: " ".join(str(value or "").split())
    mod.clamp_int = lambda value, default, low, high: default
    mod.handle_pre_search = lambda body: {
        "ok": True, "hits": [{"id": 9, "point": "fact", "snippet": "evidence", "zone": "Z1"}]}
    mod.log_event = lambda event: None
    captured = {}

    class Response:
        def read(self):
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
    mod = load_module("routes_read_ask_bad_slot_test", "clm_lib/routes_read.py")
    mod._bind_api_globals = lambda: None
    mod.time = time
    mod.clean_space = lambda value: " ".join(str(value or "").split())
    mod.clamp_int = lambda value, default, low, high: default
    mod.handle_pre_search = lambda body: {"ok": True, "hits": [{"id": 1, "point": "x"}]}
    result = mod.handle_ask({"question": "test", "model_target": "other"})
    assert result["ok"] is False
    assert result["error_name"] == "ASK_TARGET_INVALID"
