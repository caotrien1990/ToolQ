"""Sprint 18 (C8): watchdog returns stdout JSON verbatim, rc-aware defer.

Plan v8 S18: ``_run_with_watchdog`` returns stdout JSON VERBATIM on rc!=0
when it parses as a FAILURE phase payload, else today's ``err:`` string.
The watchdog annotates the verbatim dict with ``_watchdog_rc`` (DEC-A3);
the defer gate defers only if the payload is deferred-shaped AND
``_watchdog_rc`` is absent or == 0. ``_normalize_phase_result`` is
UNTOUCHED; the S18 predicate is STRICTER than ``_parse_json`` (DEC-C18)
and mirrors ``_phase_failed`` for the failure shape (DEC-G4).

Children are REAL subprocesses (``sys.executable -c``) driven through the
real watchdog; no live ledger is touched (tmp ledger dirs only).

Gate-outcome note: the defer gate is inline in the runner's pass loop and
cannot be invoked in isolation. ``_would_defer`` replicates its boolean
expression verbatim from the gate site (deferred-shape + admission set +
rc clause); the G3b audit verifies the production gate by reading the
code. Every test below runs the full watchdog -> normalize -> gate-input
path on REAL watchdog output.

Tests: the 8 plan-named tests + ``test_benchmark_watchdog_contract``
(the plan Benchmark bullet: 4-phase fixture + full
``_run_phase_with_retry`` replay, <60s).
"""
from __future__ import annotations

import importlib.util
import json
import sys
import time
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
RUNNER_PATH = ROOT / "qsleep" / "bin" / "clm_qnight_runner.py"
_RUNNER_NAME = "s18_watchdog_runner"

_DEFER_NAMES = ("WRITER_BUSY", "MODEL_LOADING", "MODEL_UNAVAILABLE",
                "REVIEW_INGEST_DEADLINE")


def _load_runner() -> Any:
    spec = importlib.util.spec_from_file_location(_RUNNER_NAME, RUNNER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[_RUNNER_NAME] = module
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(_RUNNER_NAME, None)
    return module


@pytest.fixture
def runner(monkeypatch, tmp_path):
    mod = _load_runner()
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    monkeypatch.setattr(mod, "LEDGER", ledger)
    monkeypatch.setattr(mod, "qpause_requested", lambda: False)
    monkeypatch.delenv("CLM_P3_DELTA", raising=False)
    return mod


def _print_cmd(text: str, rc: int, stderr_text: str | None = None) -> list[str]:
    """Child argv: print exactly ``text`` to stdout, optional stderr, exit rc."""
    parts = ["import sys"]
    if stderr_text is not None:
        parts.append("sys.stderr.write(%r)" % stderr_text)
    parts.append("print(%r)" % text)
    parts.append("sys.exit(%d)" % rc)
    return [sys.executable, "-c", "; ".join(parts)]


def _json_cmd(payload: dict, rc: int, stderr_text: str | None = None) -> list[str]:
    return _print_cmd(json.dumps(payload, ensure_ascii=False), rc, stderr_text)


def _file_cmd(path: Path, rc: int) -> list[str]:
    """Child argv: dump a file to stdout (avoids the 32K argv limit)."""
    code = ("import sys; sys.stdout.write(open(sys.argv[1], encoding='utf-8').read()); "
            "sys.exit(%d)" % rc)
    return [sys.executable, "-c", code, str(path)]


def _watch(runner: Any, cmd: list[str], tmp_path: Path) -> Any:
    return runner._run_with_watchdog(cmd, "s18unit", str(tmp_path), poll_sec=0.05)


def _fast_poll_watchdog(runner: Any, monkeypatch) -> None:
    """Route _run_phase_with_retry's watchdog calls through the REAL watchdog
    with a short poll interval: the 30s default would idle every
    short-lived child through a full poll sleep."""
    orig = runner._run_with_watchdog
    monkeypatch.setattr(runner, "_run_with_watchdog",
                        lambda *a, **k: orig(*a, **{**k, "poll_sec": 0.05}))


def _would_defer(phase_result: dict) -> bool:
    """Replicates the defer-gate condition verbatim (see module docstring)."""
    reason = str(phase_result.get("reason") or "")
    is_admission = (phase_result.get("error_name") in _DEFER_NAMES
                    or reason.startswith("DISK_PRESSURE")
                    or reason.startswith("BOOT_WRITER_STAGGER"))
    return bool(phase_result.get("deferred") and is_admission
                and phase_result.get("_watchdog_rc", 0) == 0)


def test_watchdog_preserves_json_payload_on_rc_nonzero(runner, tmp_path):
    payload = {"ok": False, "error": "boom", "candidates": 3, "errors": 1}
    result = _watch(runner, _json_cmd(payload, 1), tmp_path)
    assert result == {**payload, "_watchdog_rc": 1}
    assert runner._normalize_phase_result(result) == result
    assert runner._phase_failed(result) is True
    # ok True + non-None error is failure-shaped (_phase_failed mirror): verbatim.
    payload2 = {"ok": True, "error": "late-failure", "candidates": 1}
    result2 = _watch(runner, _json_cmd(payload2, 1), tmp_path)
    assert result2 == {**payload2, "_watchdog_rc": 1}
    assert runner._phase_failed(result2) is True


def test_watchdog_falls_back_to_err_string(runner, tmp_path):
    # Unparseable stdout -> today's err: string, phase fails.
    result = _watch(runner, _print_cmd("boom", 7), tmp_path)
    assert result == "err: exit=7 boom"
    assert runner._phase_failed(result) is True
    assert runner._normalize_phase_result(result) == {"ok": False, "error": result}
    # stderr-preferred tail: (err or out) preserved for the non-JSON path.
    result2 = _watch(runner, _print_cmd("STDOUT-NOISE", 3, "STDERR-TEXT\n"), tmp_path)
    assert result2 == "err: exit=3 STDERR-TEXT"
    # JSON without "ok" is not a phase payload -> fallback.
    result3 = _watch(runner, _json_cmd({"error": "x"}, 1), tmp_path)
    assert isinstance(result3, str) and result3.startswith("err: exit=1")
    # Non-dict JSON -> fallback.
    result4 = _watch(runner, _print_cmd("[1, 2]", 1), tmp_path)
    assert isinstance(result4, str) and result4.startswith("err: exit=1")
    # Empty stdout + empty stderr -> err: string with an empty tail.
    result5 = _watch(runner, [sys.executable, "-c", "import sys; sys.exit(5)"], tmp_path)
    assert result5 == "err: exit=5 "


def test_watchdog_ok_true_payload_on_rc_nonzero_falls_back(runner, tmp_path):
    # DEC-G4: rc!=0 + success payload -> today's err: string, phase fails,
    # apply never runs (the _phase_failed branch continues before apply).
    for payload in ({"ok": True, "candidates": 2},
                    {"ok": True, "error": None, "candidates": 2}):
        result = _watch(runner, _json_cmd(payload, 1), tmp_path)
        assert isinstance(result, str) and result.startswith("err: exit=1"), result
        phase_result = runner._normalize_phase_result(result)
        assert phase_result["ok"] is False
        assert runner._phase_failed(phase_result) is True
        assert _would_defer(phase_result) is False


def test_watchdog_predicate_rejects_brace_extractable_tail(runner, tmp_path):
    payload = {"ok": False, "error": "x"}
    text = json.dumps(payload, ensure_ascii=False)
    # (a) Fragment embedded in surrounding garbage: _parse_json extracts it,
    # the strict S18 predicate rejects it.
    noisy = "TRACEBACK noise\n" + text + "\nTRAILING BYTES"
    assert runner._parse_json(noisy) == payload
    result = _watch(runner, _print_cmd(noisy, 1), tmp_path)
    assert isinstance(result, str) and result.startswith("err: exit=1"), result
    # (b) Oversized stdout: the 16KB tail itself holds an extractable
    # fragment plus garbage (ASCII fixture, so bytes == chars).
    big = "A" * 5000 + text + "B" * 12000
    assert len(big) > 16000
    tail = big[-16000:]
    assert runner._parse_json(tail) == payload
    big_path = tmp_path / "big_stdout.txt"
    big_path.write_text(big, encoding="utf-8")
    result2 = _watch(runner, _file_cmd(big_path, 1), tmp_path)
    assert isinstance(result2, str) and result2.startswith("err: exit=1"), result2


def test_defer_rule_unchanged(runner, tmp_path):
    deferred = {"ok": False, "deferred": True, "error_name": "MODEL_UNAVAILABLE",
                "reason": "transport_other streak=3", "candidates": 0,
                "incomplete": True, "drained": False}
    # (a) Exit 0 + deferred still defers; no annotation on the rc==0 path.
    result0 = _watch(runner, _json_cmd(deferred, 0), tmp_path)
    assert isinstance(result0, str)
    phase0 = runner._normalize_phase_result(result0)
    assert "_watchdog_rc" not in phase0
    assert _would_defer(phase0) is True
    # (b) rc!=0 + deferred-shaped payload does NOT defer; the annotation
    # survives the double normalize of the pass loop to the gate.
    result1 = _watch(runner, _json_cmd(deferred, 1), tmp_path)
    assert result1 == {**deferred, "_watchdog_rc": 1}
    phase1 = runner._normalize_phase_result(
        runner._normalize_phase_result(result1))
    assert phase1.get("_watchdog_rc") == 1
    assert _would_defer(phase1) is False
    assert runner._phase_failed(phase1) is True
    # (c) Control: deferred-shaped but not admission-shaped never defers.
    other = dict(deferred, error_name="SOMETHING_ELSE", reason="plain")
    result2 = _watch(runner, _json_cmd(other, 1), tmp_path)
    assert runner._normalize_phase_result(result2).get("_watchdog_rc") == 1
    assert _would_defer(runner._normalize_phase_result(result2)) is False


def test_writer_busy_retry_engages_on_verbatim_job_running(runner, monkeypatch, tmp_path):
    marker = tmp_path / "spawned.marker"
    code = (
        "import sys, json, os\n"
        "m = sys.argv[1]\n"
        "first = not os.path.exists(m)\n"
        "open(m, 'w').write('x')\n"
        "if first:\n"
        "    sys.stderr.write('busy-stderr\\n')\n"
        "    print(json.dumps({'ok': False, 'skipped': 'job_running:folder_watcher(pid=1)'}))\n"
        "    sys.exit(1)\n"
        "print(json.dumps({'ok': True, 'candidates': 2}))\n"
    )
    cmd = [sys.executable, "-c", code, str(marker)]
    # Real clock on purpose: a fake clock races ahead of real child startup
    # and the watchdog hardcaps the child before it can exit (one 5s wait).
    monkeypatch.setattr(runner, "_qc_other_job_running", lambda *a, **k: None,
                        raising=False)
    _fast_poll_watchdog(runner, monkeypatch)
    out, retries, attempts = runner._run_phase_with_retry(
        cmd, "metadata", "p1_metadata", lambda _: None,
        hard_cap_sec=100, budget_left_cb=lambda: 1000)
    assert marker.exists()
    assert retries == 1
    assert len(attempts) == 2
    # First attempt is the VERBATIM dict (non-empty stderr: today's flattening
    # would lose the payload and no retry would occur).
    assert attempts[0] == {"ok": False, "skipped": "job_running:folder_watcher(pid=1)",
                           "_watchdog_rc": 1}
    assert runner._normalize_phase_result(out)["ok"] is True


def test_verdict_payload_size_at_max_scale(runner, tmp_path):
    # Pinned max-scale shape (DEC-B29 + DEC-C19): 20 failed clusters x 10
    # error entries x 300-char excerpts, plus 20 x 300 first-error fields.
    failed = [{"cluster": "c%d" % i, "error": "E" * 300,
               "errors": [{"point_ref": j, "error_class": "k%d" % (j % 3),
                           "excerpt": "x" * 300} for j in range(10)],
               "error_kinds": ["k0", "k1", "k2"], "errors_truncated": 0}
              for i in range(20)]
    payload = {"ok": False, "error": "fail", "failed_clusters": failed}
    excerpt_chars = sum(len(e["excerpt"]) for c in failed for e in c["errors"])
    first_err_chars = sum(len(c["error"]) for c in failed)
    assert excerpt_chars == 60000 and first_err_chars == 6000
    serialized = json.dumps(payload, ensure_ascii=False)
    # Measured size: at least the 66,000-char exact lower bound, exceeding
    # the 16KB tail; bytes >= chars under ensure_ascii=False.
    assert len(serialized) >= 66000, len(serialized)
    assert len(serialized) > 16000
    assert len(serialized.encode("utf-8")) >= len(serialized)
    # Truncation fallback: the max-scale payload does NOT survive verbatim.
    payload_path = tmp_path / "max_payload.json"
    payload_path.write_text(serialized, encoding="utf-8")
    result = _watch(runner, _file_cmd(payload_path, 1), tmp_path)
    assert isinstance(result, str) and result.startswith("err: exit=1"), type(result)


def test_verdict_keys_survive_normalize(runner, tmp_path):
    # S19 verdict keys (DEC-D6) ride the verbatim payload through normalize.
    payload = {"ok": False, "error": "fail", "error_name": "CLUSTER_FAILURES",
               "committed_queue_items": 11, "failed_cluster_committed": 11,
               "metadata_parked_count": 2, "metadata_parked_points": [7, 9],
               "subjects_dropped": 3, "error_cause": "CLUSTER_FAILURES"}
    result = _watch(runner, _json_cmd(payload, 1), tmp_path)
    assert result == {**payload, "_watchdog_rc": 1}
    phase_result = runner._normalize_phase_result(
        runner._normalize_phase_result(result))
    for key in ("committed_queue_items", "failed_cluster_committed",
                "metadata_parked_count", "metadata_parked_points",
                "subjects_dropped", "error_cause"):
        assert phase_result[key] == payload[key]
    assert phase_result.get("_watchdog_rc") == 1
    assert runner._phase_failed(phase_result) is True


def test_benchmark_watchdog_contract(runner, monkeypatch, tmp_path):
    started = time.monotonic()
    # 4-phase fixture: failure JSON rc=1 / ok-True JSON rc=1 / garbage rc=1 /
    # clean rc=0.
    verbatim = _watch(runner, _json_cmd({"ok": False, "error": "x"}, 1), tmp_path)
    assert verbatim == {"ok": False, "error": "x", "_watchdog_rc": 1}
    fallback = _watch(runner, _json_cmd({"ok": True}, 1), tmp_path)
    assert isinstance(fallback, str) and fallback.startswith("err: exit=1")
    garbage = _watch(runner, _print_cmd("not json", 1), tmp_path)
    assert isinstance(garbage, str) and garbage.startswith("err: exit=1")
    clean = _watch(runner, _json_cmd({"ok": True}, 0), tmp_path)
    assert json.loads(clean) == {"ok": True}
    # Full _run_phase_with_retry replay: stubbed worker binary emitting
    # failure-shaped JSON (ok False) + rc=1.
    _fast_poll_watchdog(runner, monkeypatch)
    out, retries, attempts = runner._run_phase_with_retry(
        _json_cmd({"ok": False, "error": "x", "candidates": 5}, 1),
        "metadata", "p1_metadata", lambda _: None, hard_cap_sec=100)
    assert attempts == [{"ok": False, "error": "x", "candidates": 5, "_watchdog_rc": 1}]
    assert retries == 0 and out == attempts[0]
    assert runner._phase_failed(out) is True
    assert time.monotonic() - started < 60
