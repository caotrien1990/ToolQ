"""B28a L5: a test file must not probe production, and must assert what ships.

Three defects of the same shape, all measured on a clean clone of master:

  1. bin/clm_endpoint_harness_test.py hard-coded 127.0.0.1:8082 and a fixed
     output path, so merely collecting it fired real HTTP at the live librarian
     API -- including the "MUTATING" invalid-payload probes -- and overwrote one
     shared baseline file. Live traffic now needs --live --target explicitly,
     mutating probes need --include-mutating on top, and the output is created
     exclusively so an existing baseline is never clobbered.
  2. bin/clm_qnight_ui_regression_test.py grepped the PYTHON source of
     clm_librarian_api.py for handler names the UI no longer uses, so it could
     not see the HTML the server actually serves. It now exercises the serving
     method itself; tests/test_campaign_g1c_test_contracts.py stopped skipping
     its five contract cases as a result.
  3. bin/test_qsleep_timeout_defer.py still asserted the prefix-glob cleanup
     that qsleep/bin/clm_qnight_runner.py had already replaced with an
     owner-checked defer, so it failed for asserting a contract that was gone.

Plus one hygiene item: a non-raw docstring in bin/clm_llm_backfill.py carried
an invalid escape, which Python reports on every single import of the module.
"""
from __future__ import annotations

import json
import sys
import tempfile
import warnings
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _harness():
    import clm_endpoint_harness_test as harness

    return harness


def test_harness_has_no_hardcoded_target_or_output():
    harness = _harness()
    for name in ("BASE_HOST", "BASE_PORT", "RESULTS_OUT"):
        assert not hasattr(harness, name), (
            f"{name} makes one fixed production target the default")


def test_harness_without_live_is_inert():
    # The shape that matters: a plain collection run resolves to "no requests".
    assert _harness()._parse_config([]) is None


def test_harness_requires_live_and_target_together():
    harness = _harness()
    for argv in (["--live"], ["--target", "127.0.0.1:8082"]):
        with pytest.raises(SystemExit):
            harness._parse_config(argv)


def test_harness_mutating_probes_need_their_own_opt_in():
    harness = _harness()
    with pytest.raises(SystemExit):
        harness._parse_config(["--include-mutating"])
    config = harness._parse_config(["--live", "--target", "127.0.0.1:8082"])
    assert config["include_mutating"] is False
    opted = harness._parse_config(
        ["--live", "--target", "127.0.0.1:8082", "--include-mutating"])
    assert opted["include_mutating"] is True


def test_harness_refuses_to_overwrite_an_existing_baseline():
    harness = _harness()
    with tempfile.TemporaryDirectory(prefix="b28a_harness_") as directory:
        existing = Path(directory) / "harness_results.json"
        existing.write_text(json.dumps({"keep": "me"}), encoding="utf-8")
        with pytest.raises(SystemExit):
            harness._parse_config(
                ["--live", "--target", "127.0.0.1:8082", "--output", str(existing)])
        assert json.loads(existing.read_text(encoding="utf-8")) == {"keep": "me"}


def test_harness_rejects_a_malformed_target():
    harness = _harness()
    for target in ("127.0.0.1", "127.0.0.1:0", "127.0.0.1:70000",
                   "127.0.0.1:http", "ho st:8082", "a/b:8082"):
        with pytest.raises(SystemExit):
            harness._parse_config(["--live", "--target", target])


def test_ui_regression_reads_the_html_the_server_serves():
    import clm_qnight_ui_regression_test as ui

    served = ui.SOURCE
    assert "<" in served and "TQ.api.post(" in served, (
        "SOURCE must be the served HTML, not the python source of the API")
    assert "def do_GET" not in served, "this is the python source, not the asset"
    assert ui.function_body("runNightNow")
    assert ui.api_routes(ui.function_body("pauseJobs"), "post") == {"/qjobs/pause"}


def test_ui_regression_function_body_is_not_fooled_by_a_quoted_brace():
    # Lexical, not regex: a brace inside a string or a comment must not end a
    # function body, or the route assertions read the wrong slice.
    import clm_qnight_ui_regression_test as ui

    tokens = ui._tokens('function f(){ var a = "}"; /* } */ TQ.api.post("/x"); }')
    assert ui.api_routes(tokens[tokens.index("{") + 1:], "post") == {"/x"}


def test_qsleep_cleanup_test_asserts_the_shipped_contract():
    sys.path.insert(0, str(ROOT / "qsleep" / "bin"))
    import clm_qnight_runner as runner

    out = runner._cleanup_kick_timeout(ROOT / "nowhere", [30, 31], "kick_timeout")
    assert out["cleanup_deferred"] is True and out["raw_ids"] == [30, 31]
    body = (ROOT / "bin" / "test_qsleep_timeout_defer.py").read_text(encoding="utf-8")
    assert "cleanup_deferred" in body, "the test must assert the defer it ships with"
    assert "assert not target.exists()" not in body, (
        "the removed prefix-glob cleanup is still being asserted")


def test_llm_backfill_imports_without_an_invalid_escape_warning():
    source = (ROOT / "bin" / "clm_llm_backfill.py").read_text(encoding="utf-8")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        compile(source, "clm_llm_backfill.py", "exec")
    escapes = [w for w in caught if "invalid escape sequence" in str(w.message)]
    assert not escapes, [str(w.message) for w in escapes]
