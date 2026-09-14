"""Real production entry points must respect the default-off candidate boundary."""
import argparse
import sqlite3
from types import SimpleNamespace

import pytest
import clm_librarian_distill as distill
from clm_lib import routes_read
from clm_lib.p3_ask_adapter import AskAdapter
from test_qnight_runner_p5_regressions import runner


def forbidden(*args, **kwargs):
    raise AssertionError("unexpected legacy I/O")


def test_distill_real_entry_candidate_path_no_sql(monkeypatch):
    monkeypatch.setenv("CLM_P3_DISTILL", "1")
    monkeypatch.setattr(distill, "load_raw_turns", forbidden)
    turn = distill.RawTurn(1, "claude", "s", "p", "notes.md", 1, 1, "", "question", "Keep port 8082 for the librarian.")
    emitted = []
    conn = sqlite3.connect(":memory:")
    conn.set_authorizer(lambda *args: sqlite3.SQLITE_DENY)
    try:
        args = argparse.Namespace(p3_turns=[turn], p3_judge=lambda value: {"verdict": "accept", "grounded": True},
                                  p3_candidate_sink=lambda ident, value: emitted.append((ident, value)))
        result = distill.distill(conn, args)
        assert result["points_created"] == result["chunks_indexed"] == 0
        assert result["candidates_emitted"] > 0 and emitted[0][0] == 1
        with pytest.raises(ValueError, match="DEPENDENCIES_REQUIRED"):
            distill.distill(conn, argparse.Namespace())
    finally:
        conn.close()


def test_distill_flag_off_does_not_touch_candidate_callbacks(monkeypatch):
    monkeypatch.delenv("CLM_P3_DISTILL", raising=False)
    monkeypatch.setattr(distill, "load_raw_turns", lambda *args: [])
    monkeypatch.setattr(distill, "has_qwen_gate_columns", lambda conn: False)
    result = distill.distill(None, argparse.Namespace(limit=1, include_distilled=False,
                            dry_run=True, p3_judge=forbidden, p3_candidate_sink=forbidden))
    assert result["raw_seen"] == 0 and "candidates_emitted" not in result


@pytest.mark.parametrize("pass_local,expected", [(True, 9), (1, 1), (False, 1), (None, 1)])
def test_qnight_real_normalizer_preserves_checkpoint_on_unconfirmed_pass(monkeypatch, pass_local, expected):
    monkeypatch.setenv("CLM_P3_DELTA", "1")
    identity = {"corpus_epoch": "c", "vector_epoch": "v", "source_sha256": "a" * 64, "policy": "p"}
    original = {"ok": True, "errors": 0, "remaining": 0, "pass_local": pass_local,
        "p3_checkpoint": {"before": identity, "after": identity, "watermark": 1, "observed": 9, "deferred": 0}}
    result = runner._normalize_phase_result(original)
    assert result["p3_watermark"] == expected
    assert result["drained"] is (pass_local is True)
    assert "p3_watermark" not in original


def test_qnight_missing_context_cannot_claim_drain_and_flag_off_is_legacy(monkeypatch):
    original = {"ok": True, "drained": True}
    monkeypatch.setenv("CLM_P3_DELTA", "1")
    assert runner._normalize_phase_result(original)["drained"] is False
    monkeypatch.delenv("CLM_P3_DELTA")
    assert runner._normalize_phase_result(original) == original


class Ticket:
    def __init__(self):
        self.released = False
    def remaining(self):
        return 2.0
    def release(self):
        self.released = True


@pytest.fixture
def ask_context(monkeypatch):
    from clm_lib import admission
    ticket = Ticket()
    api = SimpleNamespace(P3_ASK_ADAPTER=None)
    monkeypatch.setattr(routes_read, "_bind_api_globals", lambda: api)
    monkeypatch.setattr(routes_read, "_active_api_module", lambda: api)
    monkeypatch.setattr(routes_read, "clean_space", lambda v: str(v).strip(), raising=False)
    monkeypatch.setattr(admission, "get_pool", lambda: SimpleNamespace(acquire=lambda name: ticket))
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setenv("CLM_P3_ADAPTIVE", "1")
    return api, ticket


def test_ask_http_body_cannot_install_callback_and_missing_adapter_is_deferred(ask_context):
    result = routes_read.handle_ask({"question": "port?", "P3_ASK_ADAPTER": {"url": "https://example.org"}})
    assert result["executed"] is False and result["reason"] == "trusted_async_adapter_unavailable"


def test_real_ask_entry_runs_local_async_adapter_and_releases_admission(ask_context):
    api, ticket = ask_context
    async def retrieve(body, outputs, cap):
        assert body["question"] == "port?" and 0 < cap <= 2
        return {"port": 8082}
    async def answer(body, outputs, cap):
        return str(outputs["pre_search"]["port"])
    api.P3_ASK_ADAPTER = AskAdapter("http://127.0.0.1:8088/v1", (("pre_search", retrieve), ("llm", answer)))
    result = routes_read.handle_ask({"question": "port?", "backend": "local"})
    assert result["state"] == "completed" and result["outputs"]["llm"] == "8082"
    assert result["adaptive"]["status"] == "unknown" and ticket.released


def test_cloud_adapter_rejected_before_callback_and_ticket_released(ask_context):
    api, ticket = ask_context
    async def no_call(*args):
        raise AssertionError("cloud callback invoked")
    api.P3_ASK_ADAPTER = AskAdapter("https://example.org", (("llm", no_call),))
    result = routes_read.handle_ask({"question": "port?"})
    assert result["error_name"] == "P3_ASK_ADAPTER_INVALID" and ticket.released


def test_ask_flag_off_uses_existing_retrieval(ask_context, monkeypatch):
    from clm_lib import ask_planner
    monkeypatch.delenv("CLM_P3_BACKGROUND")
    seen = []
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: seen.append(True) or {
        "ok": False, "pre": {"error_name": "FIXTURE_LEGACY_PATH"}})
    result = routes_read.handle_ask({"question": "port?"})
    assert result["error_name"] == "FIXTURE_LEGACY_PATH" and seen