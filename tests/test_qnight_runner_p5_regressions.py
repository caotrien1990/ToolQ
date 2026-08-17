"""Regression coverage for QNight runner and P5 stability contracts.

These tests encode why a phase may be marked complete: telemetry must be
machine-readable and explicit, pause/backlog must stay resumable, and a P5
near-duplicate must receive an idempotent disposition before it leaves the
pending queue.
"""
from __future__ import annotations

import importlib.util
import inspect
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
RUNNER_PATH = ROOT / "qsleep" / "bin" / "clm_qnight_runner.py"
SEMANTIC_PATH = ROOT / "bin" / "clm_semantic_embed.py"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


runner = _load_module("test_qnight_runner_p5_runner", RUNNER_PATH)
semantic = _load_module("test_qnight_runner_p5_semantic", SEMANTIC_PATH)


def test_multiline_paused_phase_is_structured_and_cannot_reach_done_gate():
    """A child prints pretty JSON; pause must survive parsing and run before completion."""
    output = "phase log\n{\n  \"ok\": true,\n  \"paused\": true,\n  \"incomplete\": true,\n  \"remaining\": 9\n}\n"

    payload = runner._normalize_phase_result(output)

    assert payload == {
        "ok": True,
        "paused": True,
        "incomplete": True,
        "remaining": 9,
    }
    assert runner._phase_failed(payload) is False

    source = inspect.getsource(runner.main)
    pause_gate = source.index('if phase_result.get("paused")')
    incomplete_gate = source.index('if phase_result.get("incomplete")')
    done_gate = source.index("done.append(name)")
    assert pause_gate < incomplete_gate < done_gate


@pytest.mark.parametrize(
    ("raw", "expected_error"),
    [
        ("err: child exit=1", "err: child exit=1"),
        ("plain stdout without telemetry", "invalid_phase_result"),
        ('{"paused": true}', "invalid_phase_result"),
    ],
)
def test_invalid_or_error_phase_telemetry_fails_loud(raw, expected_error):
    """Exit-like text or JSON without explicit ok must never masquerade as success."""
    payload = runner._normalize_phase_result(raw)

    assert payload["ok"] is False
    assert expected_error in payload["error"]
    assert runner._phase_failed(payload) is True


def test_semantic_python_prefers_project_venv_with_numpy(monkeypatch, tmp_path):
    """P5 uses its NumPy-capable project venv, not the resident interpreter."""
    suffix = Path("Scripts/python.exe") if runner.os.name == "nt" else Path("bin/python")
    semantic_python = tmp_path / ".venv_bge_m3" / suffix
    semantic_python.parent.mkdir(parents=True)
    semantic_python.touch()
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.delenv("QNIGHT_SEMANTIC_PYTHON", raising=False)
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner.subprocess, "run", fake_run)

    assert runner._semantic_python() == str(semantic_python)
    assert calls == [[str(semantic_python), "-c", "import numpy"]]


def test_semantic_python_override_fails_loud_without_numpy(monkeypatch, tmp_path):
    semantic_python = tmp_path / "python.exe"
    semantic_python.touch()
    monkeypatch.setenv("QNIGHT_SEMANTIC_PYTHON", str(semantic_python))
    monkeypatch.setattr(
        runner.subprocess, "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=1, stdout="", stderr="missing numpy"),
    )

    with pytest.raises(RuntimeError, match="cannot import numpy"):
        runner._semantic_python()


def test_embed_pending_parses_full_multiline_json(monkeypatch):
    """P5 runner must parse the complete pretty-printed CLI payload, not its last brace."""
    stdout = "embed trace\n" + json.dumps(
        {
            "ok": True,
            "errors": 0,
            "pending_total": 12,
            "remaining": 7,
            "incomplete": True,
            "drained": False,
        },
        indent=2,
    )
    commands = []

    def fake_run(command, **kwargs):
        commands.append(command)
        return SimpleNamespace(returncode=0, stdout=stdout, stderr="")

    monkeypatch.setattr(runner, "_semantic_python", lambda: "semantic-python")
    monkeypatch.setattr(runner.subprocess, "run", fake_run)

    result = runner._embed_pending(":memory:")

    assert result["ok"] is True
    assert result["pending_total"] == 12
    assert result["remaining"] == 7
    assert result["incomplete"] is True
    assert result["drained"] is False
    assert commands[0][0] == "semantic-python"


@pytest.mark.parametrize(
    "completed",
    [
        SimpleNamespace(returncode=0, stdout="not-json", stderr=""),
        SimpleNamespace(
            returncode=0,
            stdout=json.dumps(
                {
                    "ok": True,
                    "errors": 2,
                    "pending_total": 3,
                    "remaining": 2,
                    "incomplete": True,
                    "drained": False,
                },
                indent=2,
            ),
            stderr="two chunks failed",
        ),
    ],
)
def test_embed_pending_rejects_invalid_or_error_telemetry(monkeypatch, completed):
    """A zero process exit is insufficient when telemetry is invalid or reports errors."""
    monkeypatch.setattr(runner, "_semantic_python", lambda: "semantic-python")
    monkeypatch.setattr(runner.subprocess, "run", lambda *args, **kwargs: completed)

    result = runner._embed_pending(":memory:")

    assert result["ok"] is False
    assert result.get("error")


def _selection(groups, pending_total):
    return {
        "groups": groups,
        "eligible_groups_total": pending_total,
        "eligible_raw_total": pending_total * 5,
        "eligible_by_zone": {"Z4": pending_total * 5},
        "selected_by_zone": {"Z4": len(groups) * 5},
        "zone_quota_default": 1,
        "zone_quotas": {"Z4": 1},
        "group_size": 5,
    }


def _patch_qsleep_environment(monkeypatch, tmp_path, selection):
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner, "LEDGER", tmp_path / "ledger")
    monkeypatch.setattr(runner, "_load_processed_raw_ids", lambda path: set())
    monkeypatch.setattr(runner, "_load_deferred_raw", lambda path: set())
    monkeypatch.setattr(runner, "_select_qsleep_groups", lambda *args, **kwargs: selection)
    monkeypatch.setattr(runner, "_resolve_distill_env", lambda: ({}, "api", "deepseek-v4-flash"))

    # run_qsleep_loop posts review_ingest + qjobs/apply_all to the live librarian
    # API (clm_qnight_runner.py:1288/1296). Without this stub the test hits
    # 127.0.0.1:8082 for real, so it fails whenever the API is busy or the apply
    # errors -> errors+=1 -> ok=False. Stub both to a benign success.
    def _fake_ka_post(url, body, timeout):
        if url.endswith("/review_ingest"):
            return b'{"ok":true,"result":"review_ingest","ingested":0}'
        if url.endswith("/qjobs/apply_all"):
            return b'{"ok":true,"applied":0,"rejected":0,"failed":0}'
        raise AssertionError(f"unexpected HTTP call: {url}")

    monkeypatch.setattr(runner, "_ka_post", _fake_ka_post)


def test_qsleep_pause_preserves_all_remaining_work(monkeypatch, tmp_path):
    """Pause before a group must return resumable telemetry, never a drained result."""
    selection = _selection(
        [{"raw_ids": [1, 2, 3, 4, 5], "zone": "Z4"}],
        pending_total=3,
    )
    _patch_qsleep_environment(monkeypatch, tmp_path, selection)
    monkeypatch.setattr(runner, "qpause_requested", lambda: True)

    result = runner.run_qsleep_loop(max_clusters=1)

    assert result["ok"] is True
    assert result["paused"] is True
    assert result["new"] == 0


def test_qsleep_quota_reports_backlog_instead_of_completion(monkeypatch, tmp_path):
    """Processing one selected group cannot complete a five-group warehouse backlog."""
    selection = _selection(
        [{"raw_ids": [11, 12, 13, 14, 15], "zone": "Z4"}],
        pending_total=5,
    )
    _patch_qsleep_environment(monkeypatch, tmp_path, selection)
    # run_qsleep_loop calls _select_qsleep_groups twice: once to pick the group,
    # then again after apply to recompute remaining from DB truth. Simulate the
    # backlog shrinking by one processed group (5 -> 4) across the two calls.
    post_selection = _selection([], pending_total=4)
    selections = iter([selection, post_selection])
    monkeypatch.setattr(
        runner, "_select_qsleep_groups",
        lambda *args, **kwargs: next(selections, post_selection),
    )
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    monkeypatch.setattr(
        runner,
        "_run_capture_tree",
        lambda *args, **kwargs: (0, '{"ok": true, "cluster_id": "cluster-1", "approved": 5}', "", None),
    )

    result = runner.run_qsleep_loop(max_clusters=1)

    assert result["ok"] is True
    assert result["new"] == 1
    assert result["remaining"] == 4
    assert result["drained"] is False
    assert result["incomplete"] is True
    assert result["paused"] is False


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _seed_lineage(
    conn: sqlite3.Connection,
    *,
    point_text: str,
    observation_count: int,
    salt: str,
) -> tuple[int, int, int]:
    now = _utcnow()
    raw = conn.execute(
        "INSERT INTO raw_turns(writer,session_id,project,source_path,source_line_start,source_line_end,"
        "turn_index,user_prompt,assistant_response,prompt_sha256,response_sha256,content_hash,created_at,zone) "
        "VALUES('codex','sess','project','source',1,2,1,'q','a','p','r',?,?,'Z4')",
        (f"runner_p5_{salt}", now),
    )
    raw_id = int(raw.lastrowid)  # type: ignore[arg-type]
    point = conn.execute(
        "INSERT INTO distilled_points(raw_turn_id,subject,point,confidence,observation_count,"
        "last_seen,vector_eligible,verify_status,created_at) "
        "VALUES(?,?,?,?,?,?,1,'ok',?)",
        (raw_id, "subject", point_text, 0.8, observation_count, now, now),
    )
    point_id = int(point.lastrowid)  # type: ignore[arg-type]
    chunk = conn.execute(
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at) "
        "VALUES(?,?,?,?,?,?,?)",
        (point_id, raw_id, "codex", "sess", "subject", f"chunk {point_text}", now),
    )
    return raw_id, point_id, int(chunk.lastrowid)  # type: ignore[arg-type]


def test_p5_near_duplicate_disposition_is_idempotent(monkeypatch):
    """Indexing twice may increment the survivor once and must drain the source once."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    semantic.ensure_table(conn)
    _, survivor_id, survivor_chunk_id = _seed_lineage(
        conn,
        point_text="canonical fact",
        observation_count=2,
        salt="survivor",
    )
    _, source_id, source_chunk_id = _seed_lineage(
        conn,
        point_text="paraphrase of canonical fact",
        observation_count=1,
        salt="source",
    )
    base = np.ones(semantic.DIM, dtype=np.float32)
    base /= np.linalg.norm(base)
    conn.execute(
        "INSERT INTO vector_chunks_semantic(chunk_id,point_id,embedding,dim,model_version,created_at) "
        "VALUES(?,?,?,?,?,?)",
        (
            survivor_chunk_id,
            survivor_id,
            base.tobytes(),
            semantic.DIM,
            semantic.MODEL_VERSION,
            _utcnow(),
        ),
    )
    conn.commit()
    monkeypatch.setattr(semantic, "embed_text", lambda *args, **kwargs: base.copy())

    first = semantic.index(conn, apply=True, limit=100)
    count_after_first = conn.execute(
        "SELECT observation_count FROM distilled_points WHERE id=?", (survivor_id,)
    ).fetchone()[0]
    disposition = conn.execute(
        "SELECT deleted_at,deleted_by,deleted_reason FROM vector_chunks_semantic "
        "WHERE chunk_id=? AND point_id=? AND model_version=?",
        (source_chunk_id, source_id, semantic.MODEL_VERSION),
    ).fetchone()

    second = semantic.index(conn, apply=True, limit=100)
    count_after_second = conn.execute(
        "SELECT observation_count FROM distilled_points WHERE id=?", (survivor_id,)
    ).fetchone()[0]

    assert first["merged"] == 1
    assert first["remaining"] == 0
    assert first["drained"] is True
    assert count_after_first == 3
    assert disposition is not None
    assert disposition["deleted_at"]
    assert disposition["deleted_by"] == "q7_near_dup_merge"
    assert disposition["deleted_reason"] == f"near_duplicate_of:{survivor_id}"
    assert second["pending_total"] == 0
    assert second["merged"] == 0
    assert count_after_second == count_after_first
    assert semantic.select_pending(conn, semantic.MODEL_VERSION) == []


def test_semantic_cli_returns_nonzero_when_index_reports_errors(monkeypatch, capsys):
    """The P5 CLI exit code must carry row failures to the runner watchdog."""
    args = SimpleNamespace(
        db=":memory:",
        search=None,
        index=True,
        apply=True,
        limit=10,
        model_url="unused",
    )
    monkeypatch.setattr(semantic, "parse_args", lambda argv=None: args)
    monkeypatch.setattr(
        semantic,
        "index",
        lambda *args, **kwargs: {
            "ok": False,
            "errors": 1,
            "pending_total": 1,
            "remaining": 1,
            "incomplete": True,
            "drained": False,
        },
    )

    exit_code = semantic.main([])
    printed = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert printed["errors"] == 1
    assert printed["ok"] is False

def test_semantic_cli_configures_30_second_sqlite_busy_timeout(monkeypatch):
    """P5 must wait on the shared writer policy instead of failing after 3 seconds."""
    calls = {}

    class FakeConnection:
        row_factory = None

        def execute(self, statement):
            calls.setdefault("statements", []).append(statement)
            return self

        def close(self):
            calls["closed"] = True

    def fake_connect(db, *, timeout):
        calls["connect"] = (db, timeout)
        return FakeConnection()

    args = SimpleNamespace(
        db=":memory:", search=None, index=False, apply=False, limit=10, model_url="unused"
    )
    monkeypatch.setattr(semantic, "parse_args", lambda argv=None: args)
    monkeypatch.setattr(semantic.sqlite3, "connect", fake_connect)
    monkeypatch.setattr(semantic, "ensure_table", lambda conn: None)

    assert semantic.main([]) == 0
    assert calls["connect"] == (":memory:", 30.0)
    assert calls["statements"] == ["PRAGMA busy_timeout=30000"]
    assert calls["closed"] is True


def test_runner_orders_cleanup_and_redistill_before_p5():
    """Embeddings must reflect data after maintenance and QSleep redistillation."""
    source = inspect.getsource(runner.main)
    sequence_line = next(line for line in source.splitlines() if line.strip().startswith("seq ="))

    assert sequence_line.index('("maintenance", None)') < sequence_line.index('("qsleep", None)')
    assert sequence_line.index('("qsleep", None)') < sequence_line.index('("p5_embed", None)')


def _prepare_runner_main(monkeypatch, tmp_path, p1_result):
    """Replace runtime edges while executing the real main phase/apply gates."""
    args = SimpleNamespace(
        skip_qsleep=True,
        p2_llm=False,
        release_after=False,
        qsleep_max=1,
        qsleep_max_audit_fails=1,
        qsleep_hermes_timeout_sec=10,
        gpu_mode="low",
        no_auto_apply=False,
    )
    states = []
    apply_calls = []

    monkeypatch.setattr(runner.argparse.ArgumentParser, "parse_args", lambda self: args)
    monkeypatch.setattr(runner, "acquire_singleton_lock", lambda *args, **kwargs: object())
    monkeypatch.setattr(runner, "qpause_requested", lambda *args, **kwargs: False)
    monkeypatch.setattr(runner, "read_json", lambda path: {})
    monkeypatch.setattr(runner, "_state", lambda payload: states.append(dict(payload)))
    monkeypatch.setattr(runner, "LEDGER", tmp_path / "ledger")
    monkeypatch.setattr(runner, "_semantic_python", lambda: sys.executable)
    monkeypatch.setattr(runner, "_maintenance", lambda *_: {"ok": True})
    monkeypatch.setattr(runner, "_embed_pending", lambda *_: {"ok": True})
    monkeypatch.setattr(
        runner,
        "_run_phase_with_retry",
        lambda *args, **kwargs: (dict(p1_result), 0, [dict(p1_result)]),
    )

    def fake_post(url, body, timeout):
        if url.endswith("/ops_mode_status"):
            # llama_alive is required: the runner treats a mode as unconfirmed
            # unless the model is actually up (clm_qnight_runner.py:1218-1226).
            return b'{"state":{"mode":"low"},"llama_alive":true}'
        if url.endswith("/ops_set_mode"):
            # FixQ-2622 (ISSUE-05): the runner pins the GPU mode through
            # /ops_set_mode (clm_qnight_runner.py:1222/1287). This stub predates
            # that call, so it raised and the runner aborted with
            # gpu_mode_switch_failed long before the behaviour under test ran.
            return b'{"ok":true,"state":{"mode":"low"}}'
        if url.endswith("/qjobs/apply_all"):
            apply_calls.append(json.loads(body.decode("utf-8")))
            return b'{"ok":true,"failed":0,"applied":1,"rejected":0}'
        raise AssertionError(f"unexpected HTTP call: {url}")

    monkeypatch.setattr(runner, "_ka_post", fake_post)
    return states, apply_calls


def test_runner_applies_p1_before_returning_partial(monkeypatch, tmp_path, capsys):
    """Generated P1 candidates need one apply pass even when more source backlog remains."""
    states, apply_calls = _prepare_runner_main(
        monkeypatch,
        tmp_path,
        {"ok": True, "candidates": 1, "incomplete": True, "remaining": 4, "drained": False},
    )

    result = runner.main()
    printed = json.loads(capsys.readouterr().out)

    assert result is None
    assert apply_calls == [{"candidate_type": "metadata_enrich", "limit": 5000}]
    assert printed["partial"] is True
    assert printed["incomplete"] is True
    assert printed["stopped_before"] == "p1_metadata"
    assert printed["done"] == []
    assert states[-1]["partial"] is True
    assert states[-1]["done"] == []


def test_runner_pause_never_auto_applies(monkeypatch, tmp_path, capsys):
    """Paused P1 output is resumable and must not mutate review candidates."""
    states, apply_calls = _prepare_runner_main(
        monkeypatch,
        tmp_path,
        {"ok": True, "paused": True, "incomplete": True, "remaining": 4},
    )

    runner.main()
    printed = json.loads(capsys.readouterr().out)

    assert apply_calls == []
    assert printed["paused"] is True
    assert printed["done"] == []
def test_runner_failed_p1_never_auto_applies(monkeypatch, tmp_path, capsys):
    """A failed phase continues independent work but makes the final pass fail."""
    states, apply_calls = _prepare_runner_main(
        monkeypatch,
        tmp_path,
        {"ok": False, "error": "MODEL_REQUEST_FAILURES"},
    )

    result = runner.main()
    printed = json.loads(capsys.readouterr().out.splitlines()[-1])

    assert result == 1
    assert printed["ok"] is False
    assert "p1_metadata" in printed["failed_phases"]
    assert all(c.get("candidate_type") != "metadata_enrich" for c in apply_calls)
    assert any(s.get("last_failed") == "p1_metadata" for s in states)
    assert states[-1]["failed"] is True
    assert "p1_metadata" in printed["failed_phases"]
    assert all(c.get("candidate_type") != "metadata_enrich" for c in apply_calls)
    assert any(s.get("last_failed") == "p1_metadata" for s in states)
    assert states[-1]["failed"] is True
def test_semantic_python_env_override_honors_configured_path(monkeypatch, tmp_path):
    """Env override QNIGHT_SEMANTIC_PYTHON points to an existing interpreter that can import numpy -> used."""
    configured = tmp_path / "custom_python.exe"
    configured.touch()
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setenv("QNIGHT_SEMANTIC_PYTHON", str(configured))
    monkeypatch.setattr(runner.subprocess, "run", fake_run)

    assert runner._semantic_python() == str(configured)
    assert calls == [[str(configured), "-c", "import numpy"]]


def test_semantic_python_env_override_numpy_probe_fails(monkeypatch, tmp_path):
    """Env override path exists but probe cannot import numpy -> RuntimeError 'cannot import numpy'."""
    configured = tmp_path / "broken_python.exe"
    configured.touch()
    monkeypatch.setenv("QNIGHT_SEMANTIC_PYTHON", str(configured))
    monkeypatch.setattr(
        runner.subprocess, "run",
        lambda *a, **kw: SimpleNamespace(returncode=1, stdout="", stderr="ModuleNotFoundError: No module named 'numpy'"),
    )
    with pytest.raises(RuntimeError, match="cannot import numpy"):
        runner._semantic_python()


def test_semantic_python_env_override_path_not_found(monkeypatch):
    """Env override path does not exist (is_file false) -> RuntimeError 'not found'. """
    monkeypatch.setenv("QNIGHT_SEMANTIC_PYTHON", "/nonexistent/python.exe")
    with pytest.raises(RuntimeError, match="not found"):
        runner._semantic_python()


def test_semantic_python_default_venv_bge_m3_when_env_unset(monkeypatch, tmp_path):
    """Env not set -> default to HOME/.venv_bge_m3/<Scripts|bin>/python."""
    suffix = Path("Scripts/python.exe") if runner.os.name == "nt" else Path("bin/python")
    default_python = tmp_path / ".venv_bge_m3" / suffix
    default_python.parent.mkdir(parents=True)
    default_python.touch()
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.delenv("QNIGHT_SEMANTIC_PYTHON", raising=False)
    monkeypatch.setattr(runner, "HOME", tmp_path)
    monkeypatch.setattr(runner.subprocess, "run", fake_run)

    assert runner._semantic_python() == str(default_python)
    assert calls == [[str(default_python), "-c", "import numpy"]]


def test_main_p5_embed_carries_semantic_python_in_command0():
    """main() p5_embed job resolves _semantic_python() at construction time
    (regression: previously inherited PY=sys.executable for the P5 semantic worker)."""
    source = inspect.getsource(runner.main)
    marker = "p5_embed"
    line = next((line for line in source.splitlines() if marker in line), None)
    assert line is not None
    assert "_semantic_python()" in line
    assert "PY" not in line
