"""Cap and timeout contracts exercised against isolated files and disposable SQLite."""
from __future__ import annotations
import importlib.util
import os
from pathlib import Path
import sqlite3
import sys
import threading
from types import SimpleNamespace
import pytest

REPO = next(p for p in Path(__file__).resolve().parents if (p / "pyproject.toml").exists())
SOURCE = Path(os.environ.get("TOOLQ_B123_SOURCE", str(REPO)))

def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, SOURCE / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.__file__ and Path(mod.__file__).resolve() == (SOURCE / rel).resolve()
    return mod

@pytest.fixture
def modules(monkeypatch, tmp_path):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for rel in ("bin", "qsleep", "qsleep/bin", "tests"):
        monkeypatch.syspath_prepend(str(REPO / rel))
    monkeypatch.setattr(sys.stdout, "reconfigure", lambda **kw: None, raising=False)
    return SimpleNamespace(
        dedup=load("b123_dedup", "qsleep/bin/clm_qtask_dedup.py"),
        wall=load("b123_wall", "bin/clm_lib/retrieval_deadline.py"),
        sem=load("b123_sem", "bin/clm_semantic_embed.py"))

@pytest.fixture
def pair(tmp_path):
    from test_qnight_p2_p4_regressions import _create_db, _insert_point
    db = tmp_path / "pair.db"
    _create_db(db)
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    _insert_point(conn, 1, point="alpha beta gamma delta")
    _insert_point(conn, 2, point="alpha beta gamma echo")
    conn.commit()
    yield conn
    conn.close()

@pytest.mark.parametrize("elapsed", [10.0, 11.0])
def test_expired_cap_never_calls_model(modules, pair, monkeypatch, elapsed):
    d = modules.dedup
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 100 + elapsed))
    monkeypatch.setattr(d, "llm_same", lambda *a, **kw: pytest.fail("cap bypass"))
    job = SimpleNamespace(_max_sec=10, _cap_started=100, cap_reached=lambda: False, log=lambda s: None)
    candidates, stats = d.make_process_fn("unused", {"c":[1,2]}, False, job)(pair,"c")
    assert not candidates and stats["stopped_by_cap"]
    assert "cluster_failed" not in stats
    assert pair.execute("SELECT queue_id FROM review_queue").fetchall() == []

@pytest.mark.parametrize("left", [.01, .25, .999, 1.25])
def test_fractional_cap_is_not_rounded_or_extended(modules, pair, monkeypatch, left):
    d = modules.dedup
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 110 - left))
    seen = []
    monkeypatch.setattr(d, "llm_same", lambda *a, timeout: seen.append(timeout) or False)
    job = SimpleNamespace(_max_sec=10, _cap_started=100, log=lambda s: None)
    _, stats = d.make_process_fn("unused", {"c":[1,2]}, False, job)(pair,"c")
    assert seen == pytest.approx([left]) and "cluster_failed" not in stats

def test_timeout_at_cap_is_a_budget_stop(modules, pair, monkeypatch):
    d = modules.dedup
    clock = [109.8]
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: clock[0]))
    def expire(*a, **kw):
        clock[0] = 110
        raise TimeoutError("DEDUP_REQUEST_DEADLINE")
    monkeypatch.setattr(d, "llm_same", expire)
    job = SimpleNamespace(_max_sec=10, _cap_started=100, log=lambda s: None)
    _, stats = d.make_process_fn("unused", {"c":[1,2]}, False, job)(pair,"c")
    # stopped_by_cap is the key clm_qnight_common.run_clusters (:858) reads; the old
    # stopped_on_budget was a dedup-only spelling no consumer ever looked at, so a
    # mid-cluster cap stop counted as a completed cluster instead of breaking.
    assert stats["stopped_by_cap"] and "cluster_failed" not in stats

def test_deadline_firing_early_is_still_a_budget_stop(modules, pair, monkeypatch):
    # The deadline handed to llm_same came from the pass cap (remaining < 120s), so a
    # TimeoutError against it is a cap stop even though the wall clock has NOT reached
    # max_sec yet. Before the fix this fell through and blamed the cluster
    # (DEDUP_LLM_FAILURE + retryable) for the pass running out of time.
    d = modules.dedup
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 109.0))
    def expire(*a, **kw):
        raise TimeoutError("DEDUP_REQUEST_DEADLINE")
    monkeypatch.setattr(d, "llm_same", expire)
    job = SimpleNamespace(_max_sec=10, _cap_started=100, log=lambda s: None)
    _, stats = d.make_process_fn("unused", {"c":[1,2]}, False, job)(pair,"c")
    assert stats["stopped_by_cap"] is True and "cluster_failed" not in stats

def test_per_call_timeout_below_cap_still_blames_the_cluster(modules, pair, monkeypatch):
    # Mirror image, and the reason the fix above is narrow: the 120s per-call budget
    # expired while the pass cap still had hours left, so the model IS the cause.
    # Without this the fix could quietly turn every model timeout into a budget stop.
    d = modules.dedup
    monkeypatch.setattr(importlib.import_module("_qnight_budget"), "time",
                        SimpleNamespace(monotonic=lambda: 100.0))
    def expire(*a, **kw):
        raise TimeoutError("DEDUP_REQUEST_DEADLINE")
    monkeypatch.setattr(d, "llm_same", expire)
    job = SimpleNamespace(_max_sec=100000, _cap_started=100, log=lambda s: None)
    _, stats = d.make_process_fn("unused", {"c":[1,2]}, False, job)(pair,"c")
    assert "stopped_by_cap" not in stats
    assert stats["cluster_failed"].startswith("DEDUP_LLM_FAILURE")
    assert stats["retryable"]

@pytest.mark.parametrize("raw,expected", [(None,40),("",40),("  ",40),("bad",40),("2000",2),("999999",120),("5000",5)])
def test_output_inner_and_outer_budget_agree(modules, monkeypatch, raw, expected):
    import clm_lib
    from tests.helpers.route_deadline_setup import SETUP
    monkeypatch.setenv("CLM_STAGE_BUDGET", "0")
    if raw is None: monkeypatch.delenv("CLM_QUERY_DEADLINE_MS", raising=False)
    else: monkeypatch.setenv("CLM_QUERY_DEADLINE_MS", raw)
    monkeypatch.setenv("CLM_RERANK_DISABLED", "1")
    monkeypatch.setenv("CODE_MEMORY_FILTER_ENABLED", "0")
    monkeypatch.setitem(sys.modules, "clm_lib.retrieval_deadline", modules.wall)
    monkeypatch.setattr(clm_lib, "retrieval_deadline", modules.wall, raising=False)
    assert modules.wall.budget_seconds() == expected
    from typing import Any
    namespace: dict[str, Any] = {"ROUTES": str(SOURCE / "bin/clm_lib/routes_read.py")}
    exec(SETUP, namespace)
    result = namespace["handle_query"]({})
    assert result["retrieval_trace"]["query_budget_ms"] == expected * 1000

def test_legacy_llm_stage_cannot_shorten_quality_retrieval_wall(modules, monkeypatch):
    from clm_lib import stage_budget
    monkeypatch.delenv("CLM_QUERY_DEADLINE_MS", raising=False)
    monkeypatch.setattr(stage_budget, "stage_budget_enabled", lambda: True)
    monkeypatch.setattr(stage_budget, "get_budget", lambda: SimpleNamespace(pre_search_s=5, rerank_s=3))
    assert modules.wall.budget_seconds() == 40
    monkeypatch.setenv("CLM_QUERY_DEADLINE_MS", "12000")
    assert modules.wall.budget_seconds() == 12

def test_p5_real_connection_has_60s_wait_and_no_store_import(modules, tmp_path, monkeypatch):
    import builtins
    sem=modules.sem
    original_import=builtins.__import__
    def checked(name,*a,**kw):
        assert name != "clm_lib.store"
        return original_import(name,*a,**kw)
    real_connect=sqlite3.connect
    calls=[]
    def connect(*a,**kw):
        calls.append(kw["timeout"])
        return real_connect(*a,**kw)
    monkeypatch.setattr(builtins,"__import__",checked)
    monkeypatch.setattr(sem.sqlite3,"connect",connect)
    conn=sem._connect_embed_db(tmp_path/"embed.db")
    try:
        assert calls == [60.0]
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 60000
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    finally: conn.close()

def test_p5_failed_initialization_closes_connection(modules, tmp_path, monkeypatch):
    sem=modules.sem
    real_connect=sqlite3.connect
    opened=[]
    def connect(*a,**kw):
        conn=real_connect(*a,**kw);opened.append(conn);return conn
    monkeypatch.setattr(sem.sqlite3,"connect",connect)
    def fail(*a,**kw): raise sqlite3.OperationalError("not a lock")
    monkeypatch.setattr(sem,"_exec_busy",fail)
    with pytest.raises(sqlite3.OperationalError,match="not a lock"):
        sem._connect_embed_db(tmp_path/"broken.db")
    with pytest.raises(sqlite3.ProgrammingError,match="closed"):
        opened[0].execute("SELECT 1")

def test_p5_writer_waits_for_released_lock(modules,tmp_path):
    path=tmp_path/"contention.db"
    blocker=sqlite3.connect(path,check_same_thread=False)
    blocker.execute("PRAGMA journal_mode=WAL")
    blocker.execute("CREATE TABLE probe(value)")
    blocker.commit()
    writer=modules.sem._connect_embed_db(path)
    blocker.execute("BEGIN IMMEDIATE")
    release=threading.Timer(.08,blocker.rollback)
    release.start()
    try:
        writer.execute("INSERT INTO probe VALUES(1)")
        writer.commit()
        assert writer.execute("SELECT value FROM probe").fetchone()[0]==1
    finally:
        release.join(1)
        writer.close()
        blocker.close()
