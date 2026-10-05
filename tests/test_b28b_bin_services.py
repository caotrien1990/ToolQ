"""B28b L3: service modules must observe without starting anything.

Why these tests exist:
  * routes_read publishes reranker throughput from the reranker's own /v1/stats.
    Without that route the UI had no live sample to draw and the panel showed a
    placeholder forever.
  * idle_watcher read a tasklist failure as 'the lock owner is dead' and stole a
    LIVE watcher's lock. runlock.pid_state is tri-state: unknown must keep it.
  * measure_vram ran profile() at import-as-script and drove the SHARED
    start_llama.bat / stop_llama.bat, so merely running the file killed the
    machine's live llama-server and overwrote config/vram_profile.json.
  * q_agent.errors.redact anchored on an unquoted value, so a quoted credential
    containing a space, or one cut short by an upstream body limit, leaked.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
QBIN = ROOT / "qsleep" / "bin"


def _load(name, path):
    for extra in (str(QBIN), str(ROOT / "bin"), str(ROOT)):
        if extra not in sys.path:
            sys.path.insert(0, extra)
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def vram():
    return _load("measure_vram_b28b", QBIN / "measure_vram.py")


def test_measure_vram_is_inert_without_benchmark(vram, tmp_path, monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("measure_vram must not start a process")

    monkeypatch.setattr(vram.subprocess, "Popen", refuse)
    monkeypatch.setattr(vram.subprocess, "run", refuse)
    assert vram.main([]) == 0
    assert vram.main(["--executable", str(tmp_path / "x"), "--port", "1"]) == 0


def test_measure_vram_benchmark_demands_every_input(vram):
    with pytest.raises(ValueError):
        vram.main(["--benchmark"])


def test_measure_vram_refuses_to_overwrite_the_canonical_profile(vram, tmp_path):
    exe = tmp_path / "server.exe"
    exe.write_bytes(b"")
    model = tmp_path / "m.gguf"
    model.write_bytes(b"")
    with pytest.raises(ValueError, match="canonical vram profile"):
        vram._validate_benchmark_inputs(exe, model, 8099, vram.PROFILE_PATH)
    with pytest.raises(FileNotFoundError):
        vram._validate_benchmark_inputs(tmp_path / "nope.exe", model, 8099,
                                        tmp_path / "out.json")


def test_measure_vram_no_longer_drives_the_shared_llama_scripts():
    # Look at CODE, not prose: the module docstring still NAMES the old scripts
    # so the next reader knows what was removed and why.
    import ast
    src = (QBIN / "measure_vram.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    strings = [n.value for n in ast.walk(tree)
               if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    docstring = ast.get_docstring(tree) or ""
    assert "start_llama.bat" in docstring, "keep the WHY for the removal"
    raw_doc = tree.body[0].value.value if (
        tree.body and isinstance(tree.body[0], ast.Expr)
        and isinstance(tree.body[0].value, ast.Constant)) else None
    code_strings = [s for s in strings if s is not raw_doc]
    for script in ("start_llama", "stop_llama"):
        assert not any(script in s for s in code_strings), script
    assert "shell=True" not in src, "a shell launch cannot be scoped to one handle"
    assert src.rstrip().endswith("raise SystemExit(main())")


def test_idle_watcher_keeps_the_lock_when_liveness_is_unknown(monkeypatch):
    import ast
    src = (QBIN / "idle_watcher.py").read_text(encoding="utf-8")
    from test_b28b_lock_and_retry import code_only
    code = code_only(QBIN / "idle_watcher.py")
    assert "tasklist" not in code, "idle_watcher must not spawn tasklist"
    assert "tasklist" in src, "keep the WHY naming the probe that was removed"
    assert "from clm_lib.runlock import pid_state" in code, "only the tri-state probe may supply liveness"
    tree = ast.parse(src)
    fn = [n for n in ast.walk(tree)
          if isinstance(n, ast.FunctionDef) and n.name == "_pid_alive"]
    assert len(fn) == 1, fn
    body = ast.unparse(fn[0])
    # `is not False` is the whole point: None (unknown) must answer True.
    assert "is not False" in body, body
    doc = ast.get_docstring(fn[0]) or ""
    assert "os.kill" in doc, "keep the WHY: os.kill(pid, 0) kills on Windows"


def test_reranker_publishes_stats_and_separates_errors_from_pairs():
    import ast
    src = (QBIN / "bge_reranker_server.py").read_text(encoding="utf-8")
    assert "path == \"/v1/stats\"" in src, "routes_read reads pairs_per_s from this route"
    tree = ast.parse(src)
    names = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
    assert {"_record_rerank_stats", "_stats_snapshot"} <= names, sorted(names)
    rec = [n for n in ast.walk(tree)
           if isinstance(n, ast.FunctionDef) and n.name == "_record_rerank_stats"][0]
    body = ast.unparse(rec)
    # A failed rerank must not inflate pairs or the latency average.
    assert "is_error" in body and "errors" in body
    assert "_stats_lock" in body, "the counters are touched from handler threads"


@pytest.fixture()
def redact():
    for extra in (str(ROOT),):
        if extra not in sys.path:
            sys.path.insert(0, extra)
    from q_agent.errors import redact as fn
    return fn


def test_quoted_credential_with_a_space_is_masked(redact):
    # The old pattern stopped at the first space, so everything after it leaked.
    out = redact('{"Authorization": "Bearer tok en value", "x": 1}')
    assert "tok en value" not in out
    assert "***" in out


def test_truncated_credential_is_masked(redact):
    # An upstream body limit cuts the closing quote off; the value still leaks.
    out = redact('headers={"authorization": "Bearer abcdefghijklmnop')
    assert "abcdefghijklmnop" not in out, out


def test_short_sk_key_is_masked(redact):
    assert "sk-abc123" not in redact("token sk-abc123 used")


def test_redaction_keeps_the_scheme_and_bounds_length(redact):
    out = redact("Authorization: Bearer abcdefghijklmnop")
    assert out.lower().startswith("authorization")
    assert "abcdefghijklmnop" not in out
    assert len(redact("x" * 5000)) == 400


def test_quoted_value_stays_visibly_quoted(redact):
    # Measured gap: the old lambda also hides the value, so nothing tested the
    # one thing the mask closure adds. Collapsing the quotes turns a redaction
    # into a shape change and a log reader can no longer tell a masked value
    # from a key that never had one.
    probe = '{"authorization": "Bearer abc def"}'
    out = redact(probe)
    assert 'abc def' not in out, out
    assert out.count(chr(34)) >= 4, out
    assert '***' in out, out


def test_reranker_error_path_never_inflates_pairs_or_latency():
    # Measured gap: nothing pinned WHERE the pairs/latency update lives. A
    # failed rerank that still counts its documents inflates throughput and
    # the dashboard reads a rate the service never achieved.
    import ast
    src = (QBIN / 'bge_reranker_server.py').read_text(encoding='utf-8')
    fn = [n for n in ast.walk(ast.parse(src))
          if isinstance(n, ast.FunctionDef) and n.name == '_record_rerank_stats']
    assert len(fn) == 1, fn
    branches = [n for n in ast.walk(fn[0]) if isinstance(n, ast.If)]
    assert branches, 'the error path must be a branch, not a comment'
    hit = [b for b in branches if ast.unparse(b.test) == 'is_error']
    assert len(hit) == 1, [ast.unparse(b.test) for b in branches]
    body = "\n".join(ast.unparse(s) for s in hit[0].body)
    orelse = "\n".join(ast.unparse(s) for s in hit[0].orelse)
    assert 'pairs' not in body and 'latency' not in body, body
    assert 'pairs' in orelse and 'latency' in orelse, orelse
    # A pairs update ANYWHERE outside the else counts a failed rerank too, so
    # require exactly one and require it to be the one inside the else.
    whole = ast.unparse(fn[0])
    assert whole.count("['pairs'] +=") == 1, whole
    assert orelse.count("['pairs'] +=") == 1, orelse
