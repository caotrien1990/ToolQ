"""Regression coverage for QNight runner and P5 stability contracts.

These tests encode why a phase may be marked complete: telemetry must be
machine-readable and explicit, pause/backlog must stay resumable, and a P5
near-duplicate must receive an idempotent disposition before it leaves the
pending queue.
"""
from __future__ import annotations

import importlib.util
import inspect
import io
import socket
import json
import os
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


@pytest.fixture(autouse=True)
def isolated_runner_environment(monkeypatch):
    monkeypatch.setattr(runner, "HOME", ROOT)
    def forbidden_network(*args, **kwargs):
        raise AssertionError("regression tests must not contact live services")
    monkeypatch.setattr(socket, "create_connection", forbidden_network)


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
    assert calls == [[str(semantic_python), "-c", "import numpy, psutil"]]


def test_semantic_python_override_fails_loud_without_numpy(monkeypatch, tmp_path):
    semantic_python = tmp_path / "python.exe"
    semantic_python.touch()
    monkeypatch.setenv("QNIGHT_SEMANTIC_PYTHON", str(semantic_python))
    monkeypatch.setattr(
        runner.subprocess, "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=1, stdout="", stderr="missing numpy"),
    )

    with pytest.raises(RuntimeError, match="cannot import numpy, psutil"):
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
    # run_qsleep_loop calls wait_interactive_hold() once per selected group. It is
    # imported by value from clm_qnight_common, whose INTERACTIVE_GATE binds the LIVE
    # ledger at import time (runner.HOME patching cannot rebind it). Stub the
    # runner-namespace reference to a no-op so the live gate file is never read.
    monkeypatch.setattr(runner, "wait_interactive_hold", lambda *a, **k: 0.0)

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
        "INSERT INTO rag_chunks(point_id,raw_turn_id,writer,session_id,subject,chunk_text,created_at,source_line_end,source_line_start,source_path,tags_json,token_estimate) "
        "VALUES(?,?,?,?,?,?,?,2,1,'f','[]',0)",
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
        max_seconds=None,
        # Fix-L 2026-08-20: main() doc args.force de goi _acquire_embed_slot(force=...).
        force=False,
    )
    monkeypatch.setattr(semantic, "parse_args", lambda argv=None: args)
    # Guard tuan tu (Fix-L/O + Codo #5 fail-closed) khong phai thu dang test o day.
    # Stub mot slot thanh cong (Path gia) de main() van vao index() va kiem exit code.
    # KHONG dung reason "qnight_common ..." - nhanh fail-open do da bi go.
    monkeypatch.setattr(semantic, "_acquire_embed_slot",
                        lambda force=False: (Path(":memory:slot"), ""))
    monkeypatch.setattr(semantic, "_release_embed_slot", lambda flag: None)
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

        def execute(self, statement, parameters=()):
            calls.setdefault("statements", []).append(statement)
            return self

        def close(self):
            calls["closed"] = True

    def fake_connect(db, *, timeout, writer):
        calls["connect"] = (db, timeout)
        return FakeConnection()

    args = SimpleNamespace(
        db=":memory:", search=None, index=True, apply=True, limit=10,
        model_url="unused", max_seconds=None, force=False
    )
    monkeypatch.setattr(semantic, "parse_args", lambda argv=None: args)
    from clm_lib import writer_admission
    monkeypatch.setattr(writer_admission, "connect_writer", fake_connect)
    monkeypatch.setattr(semantic, "ensure_table", lambda conn: None)
    monkeypatch.setattr(semantic, "_acquire_embed_slot", lambda **kwargs: ("owned", ""))
    monkeypatch.setattr(semantic, "_release_embed_slot", lambda slot: None)
    monkeypatch.setattr(semantic, "index", lambda *args, **kwargs: {"ok": True})

    assert semantic.main([]) == 0
    assert calls["connect"] == (":memory:", 60.0)
    # Fix-S 2026-08-21: synchronous=NORMAL di kem busy_timeout - FULL fsync moi
    # commit xuong HDD D: giu write-lock lau hon 30s va gay 'database is locked'.
    # busy_timeout PHAI la lenh dau tien (dat truoc moi truy van thuc).
    assert calls["statements"][0] == "PRAGMA busy_timeout=60000"
    assert "PRAGMA synchronous=NORMAL" in calls["statements"]
    assert calls["closed"] is True


def test_runner_orders_cleanup_and_redistill_before_p5():
    """Embeddings must reflect data after maintenance and QSleep redistillation."""
    source = inspect.getsource(runner.main)
    sequence_line = next(line for line in source.splitlines() if line.strip().startswith("seq ="))

    assert sequence_line.index('("maintenance", None)') < sequence_line.index('("p5_embed", None)')
    assert sequence_line.index('("p5_embed", None)') < sequence_line.index('("qsleep", None)')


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
        p5_only=False,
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
    monkeypatch.setattr(runner, "_probe_local_model_state", lambda *a, **k: ("ready", "fixture-model"))
    monkeypatch.setattr(runner, "_resolve_local_model_provenance", lambda: {"model": "fixture-model", "provider_id": "local-fixture"})
    # Fix-V 2026-08-21: main() goi _embed_pending(db, budget_sec=<con lai cua pass>),
    # nen stub phai nhan keyword - `lambda *_` cu raise TypeError va lam ca test do.
    monkeypatch.setattr(runner, "_embed_pending", lambda *_, **__: {"ok": True})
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
    """Generated P1 candidates need one apply pass even when more source backlog remains.

    Fix-AAM 2026-08-23: test nay viet cho hanh vi TRUOC Fix-AAC (commit f1347e5).
    Hoi do `incomplete` lam main() `return` ngay tai phase do, nen assert cu la
    result is None / stopped_before == "p1_metadata" / done == []. Fix-AAC da co y
    doi dieu do: p1_metadata co remaining = 455,152 diem (62.7 s/diem = 330 ngay)
    nen no VINH VIEN incomplete; neu return thi maintenance/qsleep/p5_embed CHUA
    BAO GIO chay - bang chung trong ledger/qnight_resident.log. Nay `incomplete`
    la steady state: pass di tiep va bao cao that qua partial_phases.

    Bat bien GOC cua test van duoc giu nguyen va la phan quan trong nhat:
    ung vien p1 da sinh ra PHAI duoc apply mot luot du con backlog.
    """
    states, apply_calls = _prepare_runner_main(
        monkeypatch,
        tmp_path,
        {"ok": True, "candidates": 1, "incomplete": True, "remaining": 4, "drained": False},
    )

    result = runner.main()
    printed = json.loads(capsys.readouterr().out)

    # Bat bien goc: apply cua p1 xay ra, va xay ra TRUOC cac apply sau no.
    assert apply_calls[0]["candidate_type"] == "metadata_enrich"
    assert apply_calls[0]["limit"] == 5000
    # Fix-AAC: pass khong dung o p1 nua -> khong con stopped_before, khong con return None.
    assert result == 0
    assert printed["ok"] is True
    assert "stopped_before" not in printed
    assert printed["done"] == ["p1_metadata", "p2_dedup", "p3_rerank", "p4_purge",
                               "maintenance", "p5_embed"]
    # Backlog con lai duoc bao cao that, khong bi im lang.
    p1_partial = [p for p in printed["partial_phases"] if p["phase"] == "p1_metadata"]
    assert p1_partial == [{"phase": "p1_metadata", "remaining": 4, "stopped_by_cap": False}]
    assert states[-1]["finished"] is True
    assert "p1_metadata" in states[-1]["done"]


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
    assert calls == [[str(configured), "-c", "import numpy, psutil"]]


def test_semantic_python_env_override_numpy_probe_fails(monkeypatch, tmp_path):
    """Env override path exists but probe cannot import numpy -> RuntimeError 'cannot import numpy'."""
    configured = tmp_path / "broken_python.exe"
    configured.touch()
    monkeypatch.setenv("QNIGHT_SEMANTIC_PYTHON", str(configured))
    monkeypatch.setattr(
        runner.subprocess, "run",
        lambda *a, **kw: SimpleNamespace(returncode=1, stdout="", stderr="ModuleNotFoundError: No module named 'numpy'"),
    )
    with pytest.raises(RuntimeError, match="cannot import numpy, psutil"):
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
    assert calls == [[str(default_python), "-c", "import numpy, psutil"]]


def test_main_p5_embed_carries_semantic_python_in_command0():
    """The P5 semantic worker must run on _semantic_python(), never on PY=sys.executable.

    Fix-V 2026-08-21 moved p5_embed out of the `seq` command tuples: main() now
    dispatches it as `_embed_pending(db, budget_sec=_left)` so the phase can take
    the REMAINING pass budget instead of a hard --limit. The interpreter choice
    therefore lives in _embed_pending, and that is where this regression is
    guarded now. main() must still hand p5_embed no PY-based command.
    """
    embed_src = inspect.getsource(runner._embed_pending)
    assert "_semantic_python()" in embed_src
    assert "PY," not in embed_src and "[PY" not in embed_src

    main_src = inspect.getsource(runner.main)
    dispatch = next((line for line in main_src.splitlines()
                     if "_embed_pending(" in line), None)
    assert dispatch is not None
    assert "PY" not in dispatch


def test_loading_model_waits_without_relaunch(monkeypatch):
    """A real 503 Loading transition must never call /ops_set_mode."""
    monkeypatch.setattr(
        runner, "_read_pipeline_config", lambda target: {"backend": "local"}
    )
    monkeypatch.setattr(
        runner, "_configured_local_model", lambda target: "expected.gguf"
    )
    states = iter([
        ("loading", "http_503_loading_model"),
        ("ready", "model=expected.gguf"),
    ])
    monkeypatch.setattr(
        runner, "_probe_local_model_state", lambda expected: next(states)
    )
    monkeypatch.setattr(runner, "qpause_requested", lambda: False)
    monkeypatch.setattr(runner.time, "sleep", lambda seconds: None)
    calls = []

    def ops_call(path, body, timeout):
        calls.append(path)
        assert path == "/ops_mode_status"
        return {"state": {"mode": "low"}, "llama_alive": False}

    result = runner._ensure_local_model_mode(
        ops_call, "low", "qnight", loading_grace_sec=60, poll_sec=0
    )

    assert result["ok"] is True
    assert result["state"] == "ready"
    assert "/ops_set_mode" not in calls


def test_non_loading_503_is_not_classified_as_loading(monkeypatch):
    """Only a 503 body that explicitly says Loading model gets loading grace."""
    class NonLoading503(Exception):
        code = 503

        @staticmethod
        def read():
            return b'{"error":"backend unavailable"}'

    def fail_urlopen(*args, **kwargs):
        raise NonLoading503()

    monkeypatch.setattr(runner, "urlopen_deadline", fail_urlopen)

    state, detail = runner._probe_local_model_state("expected.gguf")

    assert state == "down"
    assert "http_503" in detail


def test_ready_requires_the_configured_model_identity(monkeypatch):
    """HTTP 200 is ready only when /v1/models serves the configured model."""
    class ModelResponse(io.BytesIO):
        status = 200

        def __init__(self):
            super().__init__(json.dumps({
                "object": "list",
                "data": [{"id": "expected.gguf", "object": "model"}],
            }).encode("utf-8"))

    monkeypatch.setattr(
        runner, "urlopen_deadline", lambda *args, **kwargs: ModelResponse()
    )

    assert runner._probe_local_model_state("expected.gguf")[0] == "ready"
    assert runner._probe_local_model_state("foreign.gguf")[0] == "foreign"


def test_split_backends_only_ensure_the_local_pipeline(monkeypatch):
    """QNight API plus QSleep local must re-ensure only the QSleep route."""
    monkeypatch.setattr(
        runner,
        "_read_pipeline_config",
        lambda target: {"backend": "api" if target == "qnight" else "local"},
    )
    monkeypatch.setattr(
        runner, "_configured_local_model", lambda target: "expected.gguf"
    )
    monkeypatch.setattr(
        runner,
        "_probe_local_model_state",
        lambda expected: ("ready", "model=expected.gguf"),
    )
    calls = []

    def ops_call(path, body, timeout):
        calls.append(path)
        return {"state": {"mode": "low"}, "llama_alive": True}

    qnight = runner._ensure_local_model_mode(ops_call, "low", "qnight")
    qsleep = runner._ensure_local_model_mode(ops_call, "low", "qsleep")

    assert qnight["state"] == "not_required"
    assert qsleep["ok"] is True
    assert calls == ["/ops_mode_status"]

    source = inspect.getsource(runner.main)
    qsleep_block = source[
        source.index('if name == "qsleep"'):
        source.index('elif name == "maintenance"')
    ]
    assert '_ensure_local_model_mode(\n                _ops_call, args.gpu_mode, "qsleep"' in qsleep_block
    assert '_read_pipeline_config("qnight")' not in qsleep_block


def test_embed_slot_import_fail_does_not_index(monkeypatch, capsys):
    """Codo #5: qnight_common import fail must refuse index (fail-closed)."""
    indexed = {"n": 0}
    args = SimpleNamespace(
        db=":memory:", search=None, index=True, apply=True, limit=10,
        model_url="unused", max_seconds=None, force=False,
    )
    monkeypatch.setattr(semantic, "parse_args", lambda argv=None: args)
    monkeypatch.setattr(
        semantic, "_load_qnight_common",
        lambda: (_ for _ in ()).throw(ImportError("boom")),
    )
    monkeypatch.setattr(
        semantic, "index",
        lambda *a, **k: indexed.__setitem__("n", indexed["n"] + 1) or {"ok": True},
    )
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    code = semantic.main([])
    printed = json.loads(capsys.readouterr().out)
    assert code == 1
    assert indexed["n"] == 0
    assert printed["ok"] is False
    assert str(printed["blocked_by"]).startswith("fail_closed")


def test_embed_slot_live_flag_exclusive_create_fails(monkeypatch, tmp_path, capsys):
    """Codo #5: existing live embed.running => exclusive create fails, no index."""
    indexed = {"n": 0}
    flag = tmp_path / "embed.running"
    flag.write_text(json.dumps({"pid": os.getpid(), "job": "embed", "started": 1}),
                    encoding="utf-8")
    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: None,
        _flag_pid=lambda fp: os.getpid(),
        _proc_alive=lambda pid: True,
    )
    args = SimpleNamespace(
        db=":memory:", search=None, index=True, apply=True, limit=10,
        model_url="unused", max_seconds=None, force=False,
    )
    monkeypatch.setattr(semantic, "parse_args", lambda argv=None: args)
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setattr(
        semantic, "index",
        lambda *a, **k: indexed.__setitem__("n", indexed["n"] + 1) or {"ok": True},
    )
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    code = semantic.main([])
    printed = json.loads(capsys.readouterr().out)
    assert code == 1
    assert indexed["n"] == 0
    assert printed["ok"] is False
    assert "exclusive create" in str(printed["blocked_by"])
    assert flag.exists()
    body = json.loads(flag.read_text(encoding="utf-8"))
    assert body["pid"] == os.getpid()


def test_embed_slot_public_force_still_marks_flag(monkeypatch, tmp_path, capsys):
    """Codo #5: public --force without CLM_EMBED_SEQ still exclusive-creates a pid flag."""
    indexed = {"n": 0, "seen": None}
    flag = tmp_path / "embed.running"

    def _index(*a, **k):
        indexed["n"] += 1
        if flag.exists():
            indexed["seen"] = json.loads(flag.read_text(encoding="utf-8"))
        return {
            "ok": True, "errors": 0, "pending_total": 0, "remaining": 0,
            "incomplete": False, "drained": True,
        }

    fake_qc = SimpleNamespace(
        LEDGER=str(tmp_path),
        other_job_running=lambda self_job: "metadata(pid=1)",
        _flag_pid=lambda fp: None,
        _proc_alive=lambda pid: False,
    )
    args = SimpleNamespace(
        db=":memory:", search=None, index=True, apply=True, limit=10,
        model_url="unused", max_seconds=None, force=True,
    )
    monkeypatch.setattr(semantic, "parse_args", lambda argv=None: args)
    monkeypatch.setattr(semantic, "_load_qnight_common", lambda: fake_qc)
    monkeypatch.setattr(semantic, "index", _index)
    monkeypatch.delenv("CLM_EMBED_SEQ", raising=False)
    monkeypatch.setenv("CLM_EMBED_YIELD_WAIT_SEC", "0")

    code = semantic.main([])
    printed = json.loads(capsys.readouterr().out)
    # Public --force alone must NOT skip other_job_running => yield, no index.
    assert code == 0
    assert indexed["n"] == 0
    assert printed.get("yielded") is True
    assert printed["blocked_by"] == "metadata(pid=1)"
    assert not flag.exists()

    # Seq + --force skips other_job_running but still writes a pid-marked flag
    # before index(); _release may unlink after, so snapshot during index.
    monkeypatch.setenv("CLM_EMBED_SEQ", "1")
    code2 = semantic.main([])
    printed2 = json.loads(capsys.readouterr().out)
    assert code2 == 0
    assert indexed["n"] == 1
    assert printed2["ok"] is True
    assert indexed["seen"] is not None
    assert indexed["seen"]["pid"] == os.getpid()
    assert indexed["seen"]["job"] == "embed"


def test_semantic_python_rejects_missing_psutil(monkeypatch, tmp_path):
    """NumPy alone cannot establish the process identity used by writer admission."""
    candidate = tmp_path / "python.exe"
    candidate.touch()
    monkeypatch.setenv("QNIGHT_SEMANTIC_PYTHON", str(candidate))
    calls = []

    def probe(command, **kwargs):
        calls.append(command)
        missing = "psutil" in command[-1]
        return SimpleNamespace(returncode=1 if missing else 0, stdout="",
                               stderr="No module named 'psutil'" if missing else "")

    monkeypatch.setattr(runner.subprocess, "run", probe)
    with pytest.raises(RuntimeError, match="numpy.*psutil"):
        runner._semantic_python()
    assert len(calls) == 1


@pytest.fixture
def writer_gate_case(monkeypatch, tmp_path):
    """Own the complete hold seam so admission tests never inspect live process state."""
    db = tmp_path / "writer_gate.sqlite3"
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    semantic.ensure_table(conn)
    for n in range(3):
        _seed_lineage(conn, point_text=f"gate fact {n}", observation_count=1,
                      salt=f"writer_gate_{n}")
    conn.commit()
    calls = []
    state = SimpleNamespace(allowed=True, error=None)

    def active():
        if state.error is not None:
            raise state.error
        return not state.allowed

    # Exercise the pre-write lease check after HTTP, independently of parking.
    fake = SimpleNamespace(active=active, wait_clear=lambda *a, **k: None)
    monkeypatch.setattr(semantic, "_park_if_interactive_hold", lambda *a, **k: False)
    monkeypatch.setitem(sys.modules, "clm_lib.interactive_hold", fake)
    monkeypatch.setenv("CLM_EMBED_HEARTBEAT_FLAG", "")

    def embed(text, *args, **kwargs):
        calls.append(text)
        vec = np.zeros(semantic.DIM, dtype=np.float32)
        vec[len(calls) - 1] = 1.0
        return vec

    monkeypatch.setattr(semantic, "embed_text", embed)
    case = SimpleNamespace(conn=conn, db=db, calls=calls, gate=state)
    try:
        yield case
    finally:
        conn.close()


@pytest.mark.parametrize("error", [RuntimeError("admission unavailable"), RuntimeError()],
                         ids=["message", "empty_message"])
def test_writer_gate_exception_stops_batch(writer_gate_case, capsys, error):
    """One broken admission gate must fail the batch before any write or later HTTP call."""
    case = writer_gate_case
    case.gate.error = error
    stats = semantic.index(case.conn, apply=True, limit=3)
    assert stats["errors"] == 1
    assert stats["error_name"] == "WRITER_GATE_UNAVAILABLE"
    assert stats["error"] == f"WRITER_GATE_UNAVAILABLE: RuntimeError: {error}"
    assert stats["ok"] is False
    assert len(case.calls) == 1
    assert stats["remaining"] == 3
    assert stats["incomplete"] is True and stats["drained"] is False
    assert case.conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic").fetchone()[0] == 0
    assert capsys.readouterr().err.splitlines() == [f"[WARN] {stats['error']}"]


def test_writer_gate_refusal_defers_pending_rows(writer_gate_case):
    """A hold is a counted deferral, not a writer failure or a drained batch."""
    case = writer_gate_case
    case.gate.allowed = False
    stats = semantic.index(case.conn, apply=True, limit=3)
    assert stats["hold_deferred"] == 3
    assert stats["errors"] == 0 and stats["ok"] is True
    assert len(case.calls) == 3
    assert stats["pending_total"] == stats["remaining"] == 3
    assert stats["incomplete"] is True and stats["drained"] is False
    assert case.conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic").fetchone()[0] == 0


def test_writer_gate_admitted_rows_are_written(writer_gate_case):
    """Positive control: isolated admission permits ordinary embedding writes."""
    case = writer_gate_case
    stats = semantic.index(case.conn, apply=True, limit=3)
    assert stats["inserted"] == 3
    assert stats["hold_deferred"] == stats["errors"] == 0
    assert stats["ok"] is True and stats["drained"] is True
    assert stats["remaining"] == 0
    assert len(case.calls) == 3
    assert case.conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic").fetchone()[0] == 3


def test_writer_gate_cli_failure_preserves_runner_contract(writer_gate_case, monkeypatch, capsys, tmp_path):
    """The CLI must expose the failed gate to QNight instead of returning success."""
    case = writer_gate_case
    case.gate.error = RuntimeError("cli admission unavailable")
    monkeypatch.setattr(semantic, "_acquire_embed_slot", lambda **kw: (tmp_path / "embed.running", ""))
    monkeypatch.setattr(semantic, "_release_embed_slot", lambda flag: None)
    rc = semantic.main(["--index", "--apply", "--db", str(case.db), "--limit", "3"])
    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert rc == 1
    assert payload["error_name"] == "WRITER_GATE_UNAVAILABLE"
    assert {"errors", "pending_total", "remaining", "incomplete", "drained"} <= payload.keys()
    assert payload["ok"] is False and payload["errors"] == 1
    assert payload["pending_total"] == payload["remaining"] == 3
    assert payload["incomplete"] is True and payload["drained"] is False
    assert len(case.calls) == 1
    assert case.conn.execute("SELECT COUNT(*) FROM vector_chunks_semantic").fetchone()[0] == 0
