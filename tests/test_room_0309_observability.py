"""Unknown stays unknown; typed provenance never scans counts or writes the corpus."""
import importlib.util
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

REPO = next(p for p in Path(__file__).resolve().parents if (p / "pyproject.toml").exists())
ROOT = Path(os.environ.get("TOOLQ_OBSERVE_SOURCE", str(REPO))).resolve()
spec = importlib.util.spec_from_file_location("observe_isolated", ROOT / "bin/clm_lib/observability.py")
assert spec and spec.loader
obs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(obs)


def test_missing_snapshot_does_not_create_db_or_fake_zero(tmp_path):
    result = obs.snapshot(tmp_path)
    assert result["status"] == "unknown" and result["stale"]
    assert result["counts"] == {} and not list(tmp_path.iterdir())


@pytest.mark.parametrize("stamp,stale", [
    ("2026-09-13T00:00:00+00:00", False),
    ("2026-09-12T23:40:00+00:00", False),  # 1200s old: one producer cadence (~20m), fresh
    ("2026-09-12T23:30:00+00:00", False),  # 1800s old: 1.5 cadences, boundary stays fresh
    ("2026-09-12T23:20:00+00:00", True),   # 2400s old: producer missed its rhythm, stale
    ("2026-09-12T00:00:00+00:00", True),
    ("2026-09-14T00:00:00+00:00", True),
    ("2026-09-13T00:00:00", True),
    (None, True),
])
def test_snapshot_timestamp_and_unknowns(tmp_path,stamp,stale):
    folder = tmp_path / "metrics"
    folder.mkdir()
    (folder / "metrics.json").write_text(json.dumps({
        "measurement_contract":"S2.3-R4","ts_utc":stamp,"db":{"raw_turns":{"rowcount":None}},
        "coverage":{"_vector_chunks":3,"_total_chunks":4,"_verified_points":True,"_total_points":4}
    }),encoding="utf-8")
    result = obs.snapshot(tmp_path,now=datetime(2026,9,13,tzinfo=timezone.utc))
    assert result["stale"] is stale
    assert result["counts"]["raw_turns"] is None
    assert result["coverage"]["rag_to_vector"]["ratio"] == .75
    assert result["coverage"]["point_verify_status"]["ratio"] is None
    assert result["coverage"]["raw_to_distilled"]["ratio"] is None


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    c.executescript("""
        CREATE TABLE raw_turns(id INTEGER PRIMARY KEY,source_path TEXT,deleted_at TEXT,prompt_sha256 TEXT,user_prompt TEXT);
        CREATE TABLE distilled_points(id INTEGER PRIMARY KEY,raw_turn_id INTEGER,subject TEXT,deleted_at TEXT);
        CREATE TABLE rag_chunks(id INTEGER PRIMARY KEY,point_id INTEGER,raw_turn_id INTEGER,deleted_at TEXT);
        INSERT INTO raw_turns VALUES(1,'file.py',NULL,'content-hash','private text');
        INSERT INTO raw_turns VALUES(2,'old.py','deleted','other','old text');
        INSERT INTO distilled_points VALUES(1,1,'live',NULL),(2,2,'dead raw',NULL),(3,999,'orphan',NULL);
        INSERT INTO rag_chunks VALUES(1,1,1,NULL),(2,2,1,NULL);
    """)
    c.commit()
    yield c
    c.close()


def test_typed_lineage_reports_real_denominator(conn):
    before = conn.total_changes
    sql = []
    conn.set_trace_callback(sql.append)
    result = obs.provenance(conn,{"refs":[{"kind":kind,"id":ident} for kind,ident in [
        ("point",1),("point",2),("point",3),("point",999),("chunk",1),("chunk",2)]]})
    assert result["ok"] and result["measured"] == {"sample":6,"resolved":2,"failed":4}
    assert result["items"][0]["source_path"] == "file.py"
    assert result["items"][0]["source_sha256"] is None
    assert result["items"][0]["content_sha256"] == "content-hash"
    assert "private text" not in json.dumps(result)
    assert conn.total_changes == before and not conn.in_transaction
    assert not any("COUNT(" in statement.upper() or "SELECT *" in statement.upper() for statement in sql)


@pytest.mark.parametrize("refs",[[{"kind":"point","id":True}],[{"kind":"point","id":1.5}],
    [{"kind":"point","id":2**80}],[{"kind":"raw_turns;DROP","id":1}],[{"kind":"point","id":1}]*31])
def test_bad_refs_fail_closed(conn,refs):
    assert obs.provenance(conn,{"refs":refs})["ok"] is False
    assert conn.execute("SELECT id FROM raw_turns WHERE id=1").fetchone() == (1,)


def test_keyset_page_and_caller_transaction_preserved(conn):
    conn.execute("BEGIN")
    result = obs.provenance(conn,{"limit":2})
    assert [i["id"] for i in result["items"]] == [3,2]
    assert result["next_before_id"] == 2 and conn.in_transaction
    assert obs.provenance(conn,{"before_id":2})["items"][0]["id"] == 1


def test_routes_wired_without_diagnostics_fallback():
    api = (ROOT / "bin/clm_librarian_api.py").read_text(encoding="utf-8-sig")
    assert 'self._send(200, handle_observability(body))' in api
    assert 'self._send(200, handle_provenance(body))' in api

def test_real_http_handlers_on_clone_only(tmp_path,monkeypatch):
    import sys
    import threading
    import urllib.request
    from http.server import ThreadingHTTPServer
    from typing import Any
    import clm_lib
    repo = next(p for p in ROOT.parents if (p / "pyproject.toml").exists()) if not (ROOT / "pyproject.toml").exists() else ROOT
    clm_lib.__path__.append(str(repo / "bin/clm_lib"))
    api_spec = importlib.util.spec_from_file_location("observe_http_api", ROOT / "bin/clm_librarian_api.py")
    assert api_spec and api_spec.loader
    api: Any = importlib.util.module_from_spec(api_spec)
    sys.modules[api_spec.name] = api
    api_spec.loader.exec_module(api)
    from clm_lib import routes_read
    assert Path(routes_read.__file__).resolve() == (ROOT / "bin/clm_lib/routes_read.py").resolve()
    db = tmp_path / "http-clone.db"
    with sqlite3.connect(db) as c:
        api.ensure_schema(c)
        c.execute("INSERT INTO raw_turns(id,writer,session_id,source_path,content_hash,created_at) VALUES(1,'A','test','file.py','h','now')")
        c.execute("INSERT INTO distilled_points(id,raw_turn_id,point,created_at) VALUES(1,1,'known','now')")
    monkeypatch.setattr(api,"HOME",tmp_path)
    # log_event() returns True only after a durable write; a None stub reads as an audit
    # failure, so every POST answered 503 AUDIT_UNAVAILABLE before its handler ran (POINT14).
    monkeypatch.setattr(api,"log_event",lambda *a,**k:True)
    monkeypatch.setattr(routes_read,"_active_api_module",lambda:api)
    def readonly():
        c = sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)
        c.execute("PRAGMA query_only=ON")
        return c
    monkeypatch.setattr(routes_read,"connect_readonly",readonly,raising=False)
    server = ThreadingHTTPServer(("127.0.0.1",0),api.Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        def post(route,body):
            req=urllib.request.Request("http://127.0.0.1:"+str(server.server_port)+route,
                data=json.dumps(body).encode(),headers={"Content-Type":"application/json"})
            with urllib.request.urlopen(req,timeout=3) as response:
                return json.load(response)
        observed=post("/observability",{})
        assert observed["result"]=="observability" and observed["status"]=="unknown"
        resolved=post("/provenance",{"refs":[{"kind":"point","id":1}]})
        assert resolved["measured"]=={"sample":1,"resolved":1,"failed":0}
        assert resolved["items"][0]["source_path"]=="file.py"
        def unavailable():
            raise sqlite3.OperationalError("clone connection unavailable")
        monkeypatch.setattr(routes_read, "connect_readonly", unavailable)
        unavailable_result = post("/provenance", {"refs": [{"kind": "raw", "id": 1}]})
        assert unavailable_result["partial"] and not unavailable_result["ok"]
        assert unavailable_result["measured"] == {"sample": 0, "resolved": 0, "failed": 0}
        assert unavailable_result["degraded"][0].startswith("provenance_unavailable:")
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()


def test_quality_snapshot_contract_and_populations(tmp_path):
    spec = importlib.util.spec_from_file_location("scheduled_metrics", ROOT / "scripts/metrics_snapshot.py")
    assert spec and spec.loader
    metrics = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(metrics)
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE raw_turns(id INTEGER, encoding TEXT, language TEXT, deleted_at TEXT);
            INSERT INTO raw_turns VALUES(1,'utf-8','vi',NULL),(2,NULL,'unknown',NULL),(3,'utf-8','en','dead');
            CREATE TABLE distilled_points(verify_status TEXT, deleted_at TEXT, created_at TEXT);
            INSERT INTO distilled_points VALUES('suspect',NULL,'2026-01-01T00:00:00Z'),
                ('verified',NULL,'2026-01-01T00:00:00Z'),('suspect','dead','2026-01-01T00:00:00Z');
        """)
        q = metrics.collect_quality(db)
    for key in ("suspect_ratio", "encoding", "language"):
        assert q[key]["numerator"] == 1 and q[key]["denominator"] == 2
        assert q[key]["ratio"] == .5 and q[key]["status"] == "measured"
    folder = tmp_path / "metrics"
    folder.mkdir()
    payload = {"db": {}, "quality": q, "measurement_contract": "S2.3-R4",
               "ts_utc": "2026-09-13T00:00:00Z",
               "coverage": {"_vector_chunks": 7}, "context": {"corpus_epoch": "c1", "vector_index_epoch": "v1"},
               "zones": [{"zone": "Z1", "raw_turns": 2}], "source_breakdown": [{"source": "writer", "raw_turns": 2}]}
    (folder / "metrics.json").write_text(json.dumps(payload), encoding="utf-8")
    result = obs.snapshot(tmp_path, now=datetime(2026,9,13,tzinfo=timezone.utc))
    assert result["status"] == "snapshot"
    assert result["quality"]["encoding"]["ratio"] == .5
    assert result["counts"]["vector_chunks"] == 7
    assert result["zones"] == payload["zones"]
    assert result["context"]["corpus_epoch"] == "c1"
    assert result["context"]["zone"] == "*"


def test_missing_quality_schema_and_legacy_scalar_stay_unknown(tmp_path):
    spec = importlib.util.spec_from_file_location("scheduled_metrics_missing", ROOT / "scripts/metrics_snapshot.py")
    assert spec and spec.loader
    metrics = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(metrics)
    with sqlite3.connect(":memory:") as db:
        q = metrics.collect_quality(db)
        assert all(q[key]["status"] == "unknown" for key in ("suspect_ratio","encoding","language"))
    folder = tmp_path / "metrics"
    folder.mkdir()
    (folder / "metrics.json").write_text(json.dumps({"db": {}, "quality": {"suspect_ratio": 50},
        "ts_utc": "2026-09-13T00:00:00Z"}), encoding="utf-8")
    result = obs.snapshot(tmp_path, now=datetime(2026,9,13,tzinfo=timezone.utc))
    assert result["quality"]["suspect_ratio"]["ratio"] is None
    assert "legacy_metrics_contract" in result["degraded"]
    assert "quality_encoding_unknown" in result["degraded"]
    assert result["status"] == "degraded"


def test_citation_positive_and_negative_sets_are_explicit(conn):
    good = obs.provenance(conn, {"refs": [{"kind": "raw", "id": 1}, {"kind": "chunk", "id": 1}]})
    assert good["measured"] == {"sample": 2, "resolved": 2, "failed": 0}
    assert not good["partial"]
    bad = obs.provenance(conn, {"refs": [{"kind": "raw", "id": 2}, {"kind": "point", "id": 3}]})
    assert bad["partial"] and bad["measured"] == {"sample": 2, "resolved": 0, "failed": 2}
    assert bad["degraded"] == ["unresolved_ancestry"]
    assert all(item["reason"] == "dead_or_missing_ancestor" for item in bad["items"])


def test_provenance_schema_failure_is_partial_with_measurement():
    with sqlite3.connect(":memory:") as db:
        result = obs.provenance(db, {"refs": [{"kind": "point", "id": 1}]})
    assert result["ok"] is False and result["partial"]
    assert result["measured"] == {"sample": 0, "resolved": 0, "failed": 0}


def test_scheduled_dimensions_schema_and_membership():
    spec = importlib.util.spec_from_file_location("scheduled_dimensions", ROOT / "scripts/metrics_snapshot.py")
    assert spec and spec.loader
    metrics = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(metrics)
    with sqlite3.connect(":memory:") as db:
        missing = metrics.collect_dimensions(db)
        assert "zones_schema_unavailable" in missing["degraded"]
        assert missing["contamination"]["unknown_source"] is None
        db.executescript("""
            CREATE TABLE raw_turns(id INTEGER, writer TEXT, source_path TEXT, source_type TEXT, deleted_at TEXT);
            CREATE TABLE zone_index(raw_turn_id INTEGER, zone TEXT);
            INSERT INTO raw_turns VALUES(1,'A','file.py','code',NULL),(2,'B','','unknown',''),(3,'B','','unknown','dead');
            INSERT INTO zone_index VALUES(1,'Z1'),(1,'Z2'),(2,'Z2'),(3,'Z2');
        """)
        dims = metrics.collect_dimensions(db)
    assert dims["zones"] == [{"zone":"Z1","raw_turns":1},{"zone":"Z2","raw_turns":2}]
    assert dims["source_breakdown"] == [{"source":"A","raw_turns":1},{"source":"B","raw_turns":1}]
    assert dims["contamination"] == {"unknown_source":1,"orphan_total":None}
    assert dims["degraded"] == ["orphan_total_not_measured"]
