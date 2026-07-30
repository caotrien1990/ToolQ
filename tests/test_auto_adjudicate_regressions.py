"""Pins the closed-loop self-adjudication gate (auto_adjudicate)."""
import importlib.util
import pathlib
import sqlite3

_ROOT = pathlib.Path(__file__).resolve().parents[1]


def _load():
    spec = importlib.util.spec_from_file_location(
        "auto_adjudicate_under_test", _ROOT / "bin" / "clm_lib" / "auto_adjudicate.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _db():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE raw_turns(id INTEGER PRIMARY KEY, user_prompt TEXT, "
              "assistant_response TEXT, deleted_at TEXT)")
    c.execute("INSERT INTO raw_turns VALUES(1,'PID is 30560','the pid was 30560',NULL)")
    c.execute("INSERT INTO raw_turns VALUES(2,'gone','gone','2026-01-01')")
    return c


def test_self_adjudication_gate():
    A = _load()
    c = _db()
    faithful = lambda q, docs, top_n=None: [(0, 0.9)]
    unfaithful = lambda q, docs, top_n=None: [(0, 0.05)]
    # approve: grounded + confident + faithful
    d = A.score_redistill_candidate(c, "PID 30560", [1], 0.95, rerank_fn=faithful)
    assert d["approve"] is True and d["grounded"] is True
    # reject: only source is soft-deleted -> ungrounded
    d = A.score_redistill_candidate(c, "PID 30560", [2], 0.95, rerank_fn=faithful)
    assert d["approve"] is False and d["reason"] == "no_live_source"
    # reject: confidence below threshold
    d = A.score_redistill_candidate(c, "PID 30560", [1], 0.30, rerank_fn=faithful)
    assert d["approve"] is False and d["reason"] == "low_confidence"
    # reject: content not supported by raw (unfaithful)
    d = A.score_redistill_candidate(c, "PID 30560", [1], 0.95, rerank_fn=unfaithful)
    assert d["approve"] is False and d["reason"] == "unfaithful"
    # reject: empty content
    assert A.score_redistill_candidate(c, "   ", [1], 0.95, rerank_fn=faithful)["approve"] is False
    # FAIL-CLOSED: reranker unavailable (returns None) -> never approve
    d = A.score_redistill_candidate(c, "PID 30560", [1], 0.95, rerank_fn=lambda *a, **k: None)
    assert d["approve"] is False and d["reason"] == "reranker_unavailable"