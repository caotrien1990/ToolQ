"""WHY: admission contracts must describe real work, and receipt scans cannot grow per checkpoint."""
import ast
import inspect
import json
import logging
import sqlite3
from contextlib import ExitStack
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from clm_lib import interactive_hold as hold

ROOT = Path(__file__).resolve().parents[1]


def begin_function():
    source = ROOT / "bin/clm_lib/routes_write.py"
    node = next(n for n in ast.parse(source.read_text(encoding="utf-8-sig")).body
                if isinstance(n, ast.FunctionDef) and n.name == "_begin_immediate_with_retry")
    namespace: dict[str, Any] = {"Any": object}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(source), "exec"), namespace)
    return namespace[node.name]


def test_begin_exposes_one_acquisition_not_a_fictitious_retry_policy():
    begin = begin_function()
    assert list(inspect.signature(begin).parameters) == ["conn"]
    conn = MagicMock()
    conn.execute.side_effect = sqlite3.OperationalError("database is locked")
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        begin(conn)
    conn.execute.assert_called_once_with("BEGIN IMMEDIATE")


def test_reader_does_not_publish_a_removed_phase_as_measured_zero(tmp_path):
    db = tmp_path / "reader.sqlite"
    sqlite3.connect(db).close()
    with hold.InteractiveHold(path=tmp_path / "gate.json", db_path=db) as reader:
        result = reader.wait_for_writer_yield(max_wait=.1)
    assert result["safe"], result
    assert "gate_wait_seconds" not in result
    assert result["waited_seconds"] >= result["reservation_wait_seconds"] >= 0


@pytest.mark.parametrize("wrapper", [False, True], ids=["lease", "qnight"])
def test_wait_requires_an_explicit_bound_even_when_gate_is_clear(monkeypatch, wrapper):
    node = next(n for n in ast.parse((ROOT / "qsleep/bin/clm_qnight_common.py")
                                    .read_text(encoding="utf-8-sig")).body
                if isinstance(n, ast.FunctionDef) and n.name == "wait_interactive_hold")
    namespace = {"INTERACTIVE_GATE": hold.GATE_PATH, "Path": Path, "_interactive_hold": lambda: hold}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "common", "exec"), namespace)
    monkeypatch.setattr(hold, "active", lambda *a: False)
    monkeypatch.setattr(hold, "recently_released", lambda *a, **kw: False)
    wait = namespace[node.name] if wrapper else hold.wait_clear
    with pytest.raises(TypeError, match="max_wait"):
        wait()


@pytest.mark.parametrize("invalid", [-1., float("nan"), float("inf"), True])
def test_bad_budget_cannot_accidentally_create_an_unbounded_park(monkeypatch, invalid):
    monkeypatch.setattr(hold, "active", lambda *a: False)
    with pytest.raises(ValueError, match="max_wait"):
        hold.wait_clear(max_wait=invalid)


def test_bounded_wait_retains_trace_when_caller_ignores_return(monkeypatch, caplog):
    monkeypatch.setattr(hold, "active", lambda *a: True)
    monkeypatch.setattr(hold, "_poll", lambda: .5)
    clock = [0.0]
    monkeypatch.setattr(hold.time, "monotonic", lambda: clock[0])
    def sleep(seconds):
        clock[0] += seconds
    with caplog.at_level(logging.INFO, logger=hold.__name__):
        hold.wait_clear(max_wait=.03, sleep_fn=sleep)
    assert any("interactive_wait" in r.message and "budget_exhausted" in r.message
               and "waited_seconds=0.03" in r.message for r in caplog.records)


def test_embed_yield_does_not_hide_a_broken_gate(monkeypatch):
    import clm_semantic_embed as embed
    def fail(*a, **kw):
        raise OSError("gate unreadable")
    monkeypatch.setattr(hold, "active", fail)
    with pytest.raises(OSError, match="gate unreadable"):
        embed._yield_if_interactive_hold()


@pytest.mark.parametrize("explicit,existing,canonical,expected", [
    (False, False, False, "ok"),
    (True, False, True, "ok"),
    (False, True, False, "already_processed"),
    (True, True, True, "queue_already_published"),
    (True, True, False, "ok"),
])
def test_receipt_decisions_share_one_scan_without_changing_replay(
        tmp_path, monkeypatch, explicit, existing, canonical, expected):
    from test_dra0203_ownership import kick, _kick_happy_patches
    monkeypatch.setenv("QSLEEP_RAW_IDS", "1" if explicit else "")
    lm = MagicMock()
    lm.acquire.return_value = lm.renew.return_value = lm.release.return_value = True
    ledger = tmp_path / "ledger" / "processed_clusters.jsonl"
    queue = tmp_path / "queue"
    calls = []
    original = kick._processed_entries
    def scan(path):
        calls.append(path)
        yield from original(path)
    with ExitStack() as stack:
        for item in _kick_happy_patches(tmp_path, lm):
            stack.enter_context(item)
        stack.enter_context(patch.object(kick, "_processed_entries", side_effect=scan))
        stack.enter_context(patch.object(kick.queue_builder, "build_queue_items",
                                         return_value=[{"queue_id": "q1"}]))
        ledger.parent.mkdir(parents=True, exist_ok=True)
        if existing:
            ledger.write_text(json.dumps({"cluster_id": "X", "idempotency_key": "A:X"}) + "\n",
                              encoding="utf-8")
        if canonical:
            queue.mkdir(parents=True, exist_ok=True)
            (queue / "X.queue.jsonl").write_text(json.dumps({"queue_id": "q1"}) + "\n", encoding="utf-8")
        result = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(queue))
    assert (result.get("ok") is True if expected == "ok" else result.get("skipped") == expected), result
    assert len(calls) == 1, "one immutable receipt view per cluster invocation, not per check"
    if expected == "ok":
        rows = [json.loads(line) for line in ledger.read_text(encoding="utf-8").splitlines()]
        assert sum(row.get("idempotency_key") == "A:X" for row in rows) == 1
