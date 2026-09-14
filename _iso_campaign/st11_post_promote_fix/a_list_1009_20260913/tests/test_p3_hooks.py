"""P3 production boundaries and fixed-cohort citation verification on fixtures."""
import asyncio
import sqlite3
import time
from contextlib import contextmanager

import pytest
from clm_lib import p3_hooks
from clm_lib.observability import provenance
from clm_lib.ret_ui_snapshot_gate import WindowProof


def forbidden(*args, **kwargs):
    raise AssertionError("disabled path performed work")


def test_default_off_never_calls_adapters(monkeypatch):
    for name in ("DISTILL", "DELTA", "BACKGROUND", "ADAPTIVE", "SNAPSHOT"):
        monkeypatch.delenv("CLM_P3_" + name, raising=False)
    assert not p3_hooks.distill_candidate("text", forbidden)["executed"]
    assert not p3_hooks.delta_candidate(None, None)["executed"]
    assert not asyncio.run(p3_hooks.background_candidate("http://example.org", []))["executed"]
    assert p3_hooks.adaptive_candidate("S0", None)["status"] == "unknown"


@pytest.mark.parametrize("active", [True, None, 1, "false"])
def test_p5_blocks_snapshot_even_when_flag_on(monkeypatch, active):
    monkeypatch.setenv("CLM_P3_SNAPSHOT", "1")
    result = p3_hooks.scheduled_snapshot(scheduled=True, p5_active=active,
        acquire_window=forbidden, build=forbidden, publish=forbidden)
    assert result == {"status": "DEFERRED", "executed": False, "reason": "p5_active_or_unknown"}


def test_missing_coordinator_and_request_path_never_build(monkeypatch):
    monkeypatch.setenv("CLM_P3_SNAPSHOT", "1")
    assert p3_hooks.scheduled_snapshot(scheduled=True, p5_active=False,
        build=forbidden, publish=forbidden)["reason"] == "exclusive_writer_coordinator_unavailable"
    assert p3_hooks.scheduled_snapshot(p5_active=False, acquire_window=forbidden)["reason"] == "scheduled_only"


def test_scheduled_envelope_inside_held_window(monkeypatch):
    monkeypatch.setenv("CLM_P3_SNAPSHOT", "1")
    held = []
    published = []
    @contextmanager
    def window():
        held.append(True)
        try:
            yield WindowProof("test", "lease", True, 0, time.monotonic(), lambda: bool(held))
        finally:
            held.clear()
    def build():
        assert held
        return ({"db": {}}, {"task_epoch": 3, "source_head": "fixture",
            "dirty_files": {}, "duration_seconds": 0.01})
    def publish(body):
        assert held
        published.append(body)
    assert p3_hooks.scheduled_snapshot(scheduled=True, p5_active=False,
        acquire_window=window, build=build, publish=publish)["executed"]
    assert published[0]["measurement_contract"] == "S2.3-R4"
    assert published[0]["task_epoch"] == 3 and not held


def test_fixed_citations_resolve_and_tombstone_is_not_hidden():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE raw_turns(id PRIMARY KEY, deleted_at, source_path, source_sha256);
        CREATE TABLE distilled_points(id PRIMARY KEY,raw_turn_id,deleted_at,point);
        CREATE TABLE rag_chunks(id PRIMARY KEY,point_id,raw_turn_id,deleted_at);
        INSERT INTO raw_turns VALUES(101,NULL,'fixture.txt','fixture-sha');
        INSERT INTO distilled_points VALUES(201,101,NULL,'fixture fact');
        INSERT INTO rag_chunks VALUES(301,201,101,NULL);
    """)
    refs = [{"kind": "raw", "id": 101}, {"kind": "point", "id": 201}, {"kind": "chunk", "id": 301}]
    try:
        result = provenance(conn, {"refs": refs})
        assert result["measured"] == {"sample": 3, "resolved": 3, "failed": 0}
        assert all(row["source_path"] == "fixture.txt" for row in result["items"])
        conn.execute("UPDATE raw_turns SET deleted_at='gone' WHERE id=101")
        conn.commit()
        assert provenance(conn, {"refs": refs})["measured"] == {"sample": 3, "resolved": 0, "failed": 3}
    finally:
        conn.close()

def test_candidate_api_executes_only_explicit_opt_in(monkeypatch):
    from types import SimpleNamespace
    from clm_lib import p3_candidates
    from clm_lib.p3_delta import Identity
    turn = SimpleNamespace(source_type="file", user_prompt="- Keep port 8082 for the local librarian.", assistant_response="")
    monkeypatch.setenv("CLM_P3_DISTILL", "1")
    result = p3_candidates.distill_preview(turn, lambda item: {"verdict": "accept", "grounded": True})
    assert result["decisions"] and all(d["status"] == "accepted" for d in result["decisions"])
    monkeypatch.setenv("CLM_P3_DELTA", "1")
    identity = Identity("c", "v", "a" * 64, "policy")
    result = p3_candidates.qnight_checkpoint(identity, identity, watermark=1, observed=9,
        remaining=0, errors=0, deferred=0, pass_local=1)
    assert result["watermark"] == 1 and not result["drained"]
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    with pytest.raises(ValueError, match="LOCAL_ONLY"):
        asyncio.run(p3_candidates.ask_background("https://example.org", []))
    monkeypatch.setenv("CLM_P3_ADAPTIVE", "1")
    assert p3_candidates.adaptive_stage("S0", None)["status"] == "unknown"


def test_candidate_owned_outputs_stay_disabled(monkeypatch):
    from clm_lib import p3_candidates
    monkeypatch.delenv("CLM_P3_FREEZE", raising=False)
    monkeypatch.delenv("CLM_P3_COHORT", raising=False)
    assert not p3_candidates.freeze_cohort(None, owner_root=None)["executed"]
    assert not p3_candidates.cohort_metrics(None, None)["executed"]
