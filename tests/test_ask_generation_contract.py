"""Shared generation contract gates (spec §5 D): /ask parity + P3 seam contract.

WHY: the extraction into clm_lib.ask_generation must be BEHAVIOR-PRESERVING
for /ask (same wire payload, same labels, same error names, same 9-tuple), and
the P3 seam must honor the same contract plus env token clamp and fail-loud
shadow citation validation (V3). The legacy OFF path must stay byte-identical.
"""
from __future__ import annotations

import io
import json
import threading
import time
from types import SimpleNamespace
from typing import Any

import pytest

from clm_lib import admission, ask_generation, backend_guard, p3_local_lease
from clm_lib import routes_read
from clm_lib.ask_generation import ask_max_tokens, build_local_payload, post_and_parse

_REAL_RESOLVE = backend_guard.resolve_backend


class _FakeResp(io.BytesIO):
    status = 200


def _resp(obj):
    return _FakeResp(json.dumps(obj).encode("utf-8"))


def _answer(content="Tra loi [1].", reasoning="", finish="stop", model="qwen-local"):
    return {"model": model,
            "choices": [{"message": {"content": content, "reasoning_content": reasoning},
                         "finish_reason": finish}],
            "usage": {"total_tokens": 7}}


def test_payload_is_verbatim_local_contract():
    """WHY: one wire payload for /ask and P3; thinking must stay ON or the
    think block eats the token budget and content comes back empty."""
    p = build_local_payload("sys", "user", 2048)
    assert p == {"model": "qwen-local",
                 "messages": [{"role": "system", "content": "sys"},
                              {"role": "user", "content": "user"}],
                 "temperature": 0.3, "max_tokens": 2048,
                 "chat_template_kwargs": {"enable_thinking": True}}
    assert list(p.keys()) == ["model", "messages", "temperature", "max_tokens",
                              "chat_template_kwargs"]


@pytest.mark.parametrize("raw,expected", [
    (None, 2048), ("4096", 4096), ("99999", 8192), ("1", 128), ("bad", 2048),
])
def test_token_clamp_matches_routes_read_formula(raw, expected):
    """WHY: the seam must honor the SAME env token clamp as /ask (default 2048, 128..8192); a forked clamp would silently change generation length."""
    assert ask_max_tokens(raw) == expected


def test_labels_final_reasoning_fallback_truncated(monkeypatch):
    """WHY: label policy is the extracted /ask behavior, shared with P3."""
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen",
                        lambda *a, **k: _resp(_answer()))
    ok, ans, mu, en, er, usage, kind, rc, finish = post_and_parse(
        "http://127.0.0.1:9/v1/chat/completions", {}, {}, 5, backend_label="local")
    assert ok and kind == "final" and finish == "stop" and mu == "qwen-local"
    long_rc = "x" * 2000
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen",
                        lambda *a, **k: _resp(_answer(content="", reasoning=long_rc)))
    ok, ans, *_rest, kind, rc, finish = post_and_parse(
        "http://127.0.0.1:9/v1/chat/completions", {}, {}, 5, backend_label="local")
    assert ok and kind == "reasoning_fallback"
    assert ans == "(model chua chot cau tra loi cuoi - phan suy luan):" + chr(10) + long_rc[-1200:]
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen",
                        lambda *a, **k: _resp(_answer(finish="length")))
    ok, ans, mu, en, er, usage, kind, rc, finish = post_and_parse(
        "http://127.0.0.1:9/v1/chat/completions", {}, {}, 5, backend_label="local")
    assert ok and kind == "truncated"


def test_badshape_and_empty_fail_loud(monkeypatch):
    """WHY: a malformed or empty provider message must fail loud (ASK_BAD_RESPONSE / ASK_EMPTY_ANSWER), never surface as a silent empty answer."""
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen",
                        lambda *a, **k: _resp({"choices": [{"message": {"content": 3}}]}))
    ok, ans, mu, en, *_ = post_and_parse("http://127.0.0.1:9/x", {}, {}, 5, backend_label="local")
    assert not ok and en == "ASK_BAD_RESPONSE"
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen",
                        lambda *a, **k: _resp(_answer(content="   ", reasoning="")))
    ok, ans, mu, en, er, usage, kind, rc, finish = post_and_parse(
        "http://127.0.0.1:9/x", {}, {}, 5, backend_label="local")
    assert not ok and en == "ASK_EMPTY_ANSWER" and mu == "qwen-local"


def test_error_mapping_per_backend_label(monkeypatch):
    """WHY: each backend leg keeps its distinct error name (QWEN_UNAVAILABLE / ASK_API_ERROR / ASK_CLI_ERROR) so the auto-chain and operators can tell which leg failed."""
    def boom(*a, **k):
        raise OSError("connection refused")
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", boom)
    events = []
    for label, en in (("local", "QWEN_UNAVAILABLE"), ("api", "ASK_API_ERROR"), ("cli", "ASK_CLI_ERROR")):
        ok, ans, mu, got, detail, *_ = post_and_parse(
            "http://127.0.0.1:9/x", {}, {}, 5, backend_label=label,
            route_log=events.append, log_meta={"model_target": "qnight"})
        assert not ok and got == en
    assert [e["error_name"] for e in events] == ["QWEN_UNAVAILABLE", "ASK_API_ERROR", "ASK_CLI_ERROR"]
    assert all(e["kind"] == "ask_leg_failed" for e in events)


def _sources():
    return [
        {"n": 1, "raw_turn_id": 11, "chunk_id": 101, "zone": "work", "score": 0.9,
         "source_ref": "note.md:3", "source_path": "note.md", "source_line_start": 3,
         "writer": "user", "snippet": "su kien A"},
        {"n": 2, "raw_turn_id": 12, "chunk_id": None, "zone": None, "score": None,
         "source_ref": "raw:12", "source_path": None, "source_line_start": None,
         "writer": "user", "snippet": "su kien B", "source": "raw_latest_responses"},
        {"n": "G1", "chunk_id": None, "zone": None, "score": None,
         "source_ref": "mod.py:10", "source_path": "mod.py", "source_line_start": 10,
         "writer": "graph", "snippet": "symbol foo"},
    ]


def test_citation_graph_mixed_shadow_mapping():
    """WHY (V3): public numbering (numeric AND G<n>) is never renumbered; the
    shadow dense ids exist only for the validator. [G1] must validate against
    the graph entry, [2] against the S12 chunk_id-None entry."""
    from clm_lib.p3_seam import validate_ask_citations
    v = validate_ask_citations("Theo [1] va [G1], dung.", _sources())
    assert v["status"] == "ok"
    assert v["used"] == ["1", "G1"]
    assert v["scope"] == "marker_membership_only"
    refs = {c["n"]: c["source_ref"] for c in v["citations"]}
    assert refs == {"1": "note.md:3", "G1": "mod.py:10"}
    assert v["citations"][1]["chunk_id"] is None  # S12 semantics preserved


def test_citation_unknown_markers_wide_scan():
    """WHY: the validator regex only sees 1-2 digit numbers; the wide scan
    must catch [100] and [G99] as invalid instead of silently ignoring them."""
    from clm_lib.p3_seam import SeamFailure, validate_ask_citations
    with pytest.raises(SeamFailure) as ei:
        validate_ask_citations("Xem [100] va [G99].", _sources())
    assert ei.value.error_name == "ASK_CITATION_INVALID"
    assert "100" in ei.value.extra["citation_validation"]["invalid"]
    assert "G99" in ei.value.extra["citation_validation"]["invalid"]


def test_citation_declared_no_answer_passes_but_invalid_marker_still_fails():
    """WHY: the no-answer exception excuses an UNCITED answer only; an invalid marker like [999] must still fail (never laundered)."""
    from clm_lib.p3_seam import SeamFailure, validate_ask_citations
    v = validate_ask_citations("khong du du lieu.", _sources())
    assert v["status"] == "ok" and v["declared_no_answer"] is True
    with pytest.raises(SeamFailure) as ei:
        validate_ask_citations("khong du [999]", _sources())
    assert ei.value.error_name == "ASK_CITATION_INVALID"


def test_citation_uncited_answer_fails():
    """WHY: an answer with zero valid citations and no no-answer declaration is rejected (uncited_answer), enforcing grounding."""
    from clm_lib.p3_seam import SeamFailure, validate_ask_citations
    with pytest.raises(SeamFailure) as ei:
        validate_ask_citations("Tra loi khong trich dan.", _sources())
    assert ei.value.error_name == "ASK_CITATION_INVALID"
    assert ei.value.extra["citation_validation"]["status"] == "uncited_answer"


def test_citation_duplicate_label_different_identity_fails():
    """WHY: a duplicate public label pointing at two identities makes the CONTEXT ambiguous; no answer can be validated against it (fail loud)."""
    from clm_lib.p3_seam import SeamFailure, validate_ask_citations
    dup = _sources() + [{"n": 1, "raw_turn_id": 99, "chunk_id": 999, "score": 0.1,
                         "source_ref": "other.md:1", "snippet": "khac"}]
    with pytest.raises(SeamFailure) as ei:
        validate_ask_citations("Theo [1].", dup)
    assert ei.value.error_name == "ASK_CITATION_CONTEXT_INVALID"


def test_citation_over_99_sources_fails_loud():
    """WHY: more than 99 sources exceeds the citation marker bound; fail loud instead of truncating evidence silently."""
    from clm_lib.p3_seam import SeamFailure, validate_ask_citations
    many = [{"n": i, "raw_turn_id": i, "chunk_id": i, "score": 0.5,
             "source_ref": "r:%d" % i, "snippet": "s"} for i in range(1, 101)]
    with pytest.raises(SeamFailure) as ei:
        validate_ask_citations("Theo [1].", many)
    assert ei.value.error_name == "ASK_CITATION_CONTEXT_INVALID"


def test_import_seam_spawns_no_thread_or_network():
    """WHY (gate G, R12-N03 + R13-N01): the seam modules must cold-import with
    NO network side effect, NO thread started and NO q_agent load. R11's gate
    was false-green (cached imports, thread-name compare, ``or True``). R12's
    gate was STILL false-green for a TRANSIENT thread: it compared thread
    identities AFTER import, so a mutant that starts a worker and join()s it
    inside the import left new_threads=[] although the worker really executed
    (auditor R12 measured executed_import_worker_ids=[11656], gate PASS).
    A post-hoc snapshot can only see threads still alive; it is structurally
    blind to born-and-died threads. This gate therefore RECORDS thread starts
    as they happen: the child wraps threading.Thread.start AND
    _thread.start_new_thread BEFORE the import, so every birth is logged even
    if the thread dies before the report. Socket audit hook, -I -B cold
    subprocess and the q_agent lazy check are unchanged."""
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    for name in ("clm_lib.ask_generation", "clm_lib.p3_deadline",
                 "clm_lib.p3_local_lease", "clm_lib.p3_seam"):
        report = _run_import_gate_child(root, name)
        assert report["import_error"] is None, ("cold import failed", name, report)
        assert report["events"] == [], ("cold import opened sockets", name, report)
        assert report["started_threads"] == [], (
            "cold import started a thread (even a transient one)", name, report)
        assert report["new_threads"] == [], ("cold import left threads alive", name, report)
        assert report["q_loaded"] is False, ("q_agent must stay lazy at import", name)
    # lazy import happens only when validation runs (positive control: the
    # validator itself DOES load q_agent.answer, so the gate above is not
    # vacuously true because q_agent can never load).
    from clm_lib.p3_seam import validate_ask_citations
    validate_ask_citations("khong du du lieu.", _sources())
    import sys as _sys
    assert "q_agent.answer" in _sys.modules


def _run_import_gate_child(root, module_name):
    """Run the cold-import gate child against `module_name` under `root/bin`.

    WHY: ONE mechanism shared by the stored gate and its mutant census, so the
    census exercises the REAL gate, not a re-implementation that could drift.
    The child records socket audit events (any load path: disk or in-memory),
    EVERY thread start during the import window (R13-N01: a start-time record,
    not a post-import snapshot -- a thread born and joined inside the import
    must still be seen; R14-N01: ALL _thread.start* names are enumerated via
    dir(), not a hardcoded alias list -- start_new and start_new_thread are
    distinct attributes on Py3.11 and a fixed list drifts per version), the
    residual thread-identity delta, import exceptions and q_agent load state.
    Known limit (recorded R13, kept): threads created by C extensions outside
    _thread are not observable here; the seam modules are pure Python."""
    import subprocess
    import sys
    child = (
        "import sys, json, threading, importlib\n"
        "import _thread as _r13_raw\n"
        "sys.path.insert(0, sys.argv[1])\n"
        "events = []\n"
        "started_threads = []\n"
        "def _audit(event, args):\n"
        "    if event.startswith('socket.'):\n"
        "        events.append(event)\n"
        "sys.addaudithook(_audit)\n"
        "# R13-N01: record thread BIRTHS, not survivors. A mutant that starts a\n"
        "# worker and joins/exits inside import leaves a record here even though\n"
        "# no thread is alive afterwards.\n"
        "# R14-N01: ENUMERATE every _thread.start* entry point instead of a\n"
        "# hardcoded alias list. WHY: on Py3.11.15 start_new and start_new_thread\n"
        "# are DISTINCT attributes (measured identity False even before wrapping),\n"
        "# so wrapping one leaves the other unobserved; a hardcoded list drifts\n"
        "# with every interpreter version. dir() enumeration covers all current\n"
        "# and future start* names. threading._start_new_thread (the cached\n"
        "# module-level reference Thread.start uses) is wrapped too.\n"
        "_orig_start = threading.Thread.start\n"
        "def _rec_start(self, *a, **k):\n"
        "    started_threads.append({'via': 'Thread.start', 'name': self.name})\n"
        "    return _orig_start(self, *a, **k)\n"
        "threading.Thread.start = _rec_start\n"
        "_orig_raw = _r13_raw.start_new_thread\n"
        "def _rec_raw(func, args, kwargs=None):\n"
        "    started_threads.append({'via': 'start_new_thread',\n"
        "                            'name': getattr(func, '__name__', repr(func))})\n"
        "    if kwargs is None:\n"
        "        return _orig_raw(func, args)\n"
        "    return _orig_raw(func, args, kwargs)\n"
        "for _r14_name in dir(_r13_raw):\n"
        "    if _r14_name.startswith('start') and callable(getattr(_r13_raw, _r14_name)):\n"
        "        setattr(_r13_raw, _r14_name, _rec_raw)\n"
        "threading._start_new_thread = _rec_raw\n"
        "before = {t.ident for t in threading.enumerate()}\n"
        "try:\n"
        "    importlib.import_module(sys.argv[2])\n"
        "    err = None\n"
        "except BaseException as exc:\n"
        "    err = type(exc).__name__\n"
        "after = {t.ident for t in threading.enumerate()}\n"
        "print(json.dumps({'events': events, 'started_threads': started_threads,\n"
        "                  'new_threads': sorted(after - before),\n"
        "                  'import_error': err,\n"
        "                  'q_loaded': any(k == 'q_agent' or k.startswith('q_agent.')\n"
        "                                  for k in sys.modules)}))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-I", "-B", "-c", child, str(root / "bin"), module_name],
        capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, (module_name, proc.stderr)
    return json.loads(proc.stdout.strip().splitlines()[-1])


def test_import_gate_kills_real_network_mutant(tmp_path):
    """WHY (R12-N03 + R13-N01 + R14-N01 anti-false-green census): four hostile
    imports against the STORED gate child (extracted from _run_import_gate_child,
    not re-typed), all behind the auditor's meta-path loader executing the REAL
    p3_seam source plus one side effect:
    (a) network: socket connect/send at import -- the audit hook must record
        socket.connect even though the connect fails (port 9, discard);
    (b) transient Thread.start (R12-N01): start a worker, PROVE it executed,
        join() it inside the import -- the post-import snapshot is empty, so
        only the start-time record can kill it;
    (c) transient _thread.start_new (R13-N01): the alias is a DISTINCT
        attribute on Py3.11; the worker runs and EXITS before import return
        (Event + sys._current_frames drain) -- snapshot empty, birth record
        must still see it;
    (d) ThreadPoolExecutor: submit a real task and shutdown(wait=True) inside
        the import -- workers born via Thread.start, all dead before the
        snapshot; the birth record must see them.
    Each census asserts the side effect REALLY happened (executed ids /
    worker_gone) AND the gate recorded it. Healthy control through the same
    child must report zero events/starts. Production import behavior is NOT
    modified; mutants live only in child memory."""
    import ast
    import subprocess
    import sys
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    # extract the REAL gate child source from the stored helper (single SOT)
    test_src = Path(__file__).read_text(encoding="utf-8-sig")
    tree = ast.parse(test_src)
    helper = next(n for n in tree.body if isinstance(n, ast.FunctionDef)
                  and n.name == "_run_import_gate_child")
    child_src = None
    for node in ast.walk(helper):
        if (isinstance(node, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == "child" for t in node.targets)):
            child_src = ast.literal_eval(node.value)
    assert isinstance(child_src, str) and "addaudithook" in child_src
    real_seam = root / "bin" / "clm_lib" / "p3_seam.py"
    marker = "before = {t.ident for t in threading.enumerate()}"
    assert marker in child_src

    def run_mutant(hostile_tail, extra_report=""):
        loader_setup = (
            "import importlib.abc, importlib.util\n"
            "_src = open(sys.argv[3], encoding='utf-8-sig').read() + " + repr(hostile_tail) + "\n"
            "class _L(importlib.abc.Loader):\n"
            "    def create_module(self, spec):\n"
            "        return None\n"
            "    def exec_module(self, module):\n"
            "        module.__file__ = sys.argv[3]\n"
            "        exec(compile(_src, sys.argv[3], 'exec'), module.__dict__)\n"
            "class _F(importlib.abc.MetaPathFinder):\n"
            "    def find_spec(self, fullname, path=None, target=None):\n"
            "        if fullname == 'clm_lib.p3_seam':\n"
            "            return importlib.util.spec_from_loader(fullname, _L())\n"
            "        return None\n"
            "sys.meta_path.insert(0, _F())\n"
        )
        mutant_child = child_src.replace(marker, loader_setup + marker, 1)
        if extra_report:
            mutant_child = mutant_child.replace(
                "'q_loaded': any(k == 'q_agent' or k.startswith('q_agent.')",
                extra_report + "\n                  'q_loaded': any(k == 'q_agent' or k.startswith('q_agent.')")
        proc = subprocess.run(
            [sys.executable, "-I", "-B", "-c", mutant_child, str(root / "bin"),
             "clm_lib.p3_seam", str(real_seam)],
            capture_output=True, text=True, timeout=60)
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout.strip().splitlines()[-1])

    # healthy control through the SAME extracted child: zero events/starts
    healthy_proc = subprocess.run(
        [sys.executable, "-I", "-B", "-c", child_src, str(root / "bin"),
         "clm_lib.p3_seam"],
        capture_output=True, text=True, timeout=60)
    assert healthy_proc.returncode == 0, healthy_proc.stderr
    healthy = json.loads(healthy_proc.stdout.strip().splitlines()[-1])
    assert healthy["events"] == [] and healthy["import_error"] is None, healthy
    assert healthy["started_threads"] == [] and healthy["new_threads"] == [], healthy
    # (a) network mutant: audit hook must see the socket attempt
    network_tail = (
        "\nimport socket as _r12_sock\n"
        "try:\n"
        "    _r12_c = _r12_sock.create_connection(('127.0.0.1', 9), timeout=0.2)\n"
        "    _r12_c.sendall(b'R12_IMPORT_MUTANT')\n"
        "    _r12_c.close()\n"
        "except OSError:\n"
        "    pass\n"
    )
    mem = run_mutant(network_tail)
    assert "socket.connect" in mem["events"], (
        "stored gate audit hook must kill the in-memory loader mutant", mem)
    # (b) transient-thread mutant (R12-N01): worker executes and is joined
    # INSIDE the import; the after-snapshot is empty by construction.
    transient_tail = (
        "\nimport threading as _r13_th\n"
        "import builtins as _r13_b\n"
        "_r13_executed = []\n"
        "def _r13_worker():\n"
        "    _r13_executed.append(_r13_th.get_ident())\n"
        "_r13_t = _r13_th.Thread(target=_r13_worker, name='r13-import-transient')\n"
        "_r13_t.start()\n"
        "_r13_t.join()\n"
        "_r13_b._r13_executed_import_worker_ids = list(_r13_executed)\n"
    )
    trans = run_mutant(
        transient_tail,
        extra_report="'executed': __import__('builtins').__dict__.get('_r13_executed_import_worker_ids', []),")
    assert trans["executed"], ("the transient worker must REALLY execute", trans)
    assert trans["new_threads"] == [], (
        "census precondition: the thread died before the snapshot", trans)
    assert any(s.get("name") == "r13-import-transient"
               for s in trans["started_threads"]), (
        "start-time record must kill the born-and-died import thread", trans)
    # (c) _thread.start_new transient mutant (R13-N01): on Py3.11 start_new and
    # start_new_thread are DISTINCT attributes (measured: identity False even
    # before wrapping). The worker really runs and EXITS before import return
    # (auditor mechanism: Event + sys._current_frames drain), so the snapshot
    # is empty and only the enumerated start-hook can kill it.
    alias_tail = (
        "\nimport _thread as _r14_raw, threading as _r14_th, builtins as _r14_b, sys as _r14_sys, time as _r14_time\n"
        "_r14_b._r14_alias_ids = []\n"
        "_r14_evt = _r14_th.Event()\n"
        "def _r14_alias_worker():\n"
        "    _r14_b._r14_alias_ids.append(_r14_raw.get_ident())\n"
        "    _r14_evt.set()\n"
        "_r14_raw.start_new(_r14_alias_worker, ())\n"
        "assert _r14_evt.wait(2)\n"
        "while _r14_b._r14_alias_ids[0] in _r14_sys._current_frames():\n"
        "    _r14_time.sleep(0.001)\n"
        "_r14_b._r14_alias_gone = True\n"
    )
    alias = run_mutant(
        alias_tail,
        extra_report=("'alias_ids': __import__('builtins').__dict__.get('_r14_alias_ids', []),\n"
                      "                  'alias_gone': __import__('builtins').__dict__.get('_r14_alias_gone', False),"))
    assert alias["alias_ids"] and alias["alias_gone"], (
        "the start_new worker must REALLY run and exit before import return", alias)
    assert alias["new_threads"] == [], (
        "census precondition: the thread died before the snapshot", alias)
    assert any(s.get("name") == "_r14_alias_worker"
               for s in alias["started_threads"]), (
        "enumerated _thread.start* hooks must kill the start_new transient", alias)
    # (d) ThreadPoolExecutor at import: submits a real task and shuts down
    # (wait=True) INSIDE the import; its workers are born via Thread.start and
    # are all dead before the snapshot. The birth record must still see them.
    pool_tail = (
        "\nfrom concurrent.futures import ThreadPoolExecutor as _r14_pool\n"
        "import builtins as _r14_b2, threading as _r14_th2\n"
        "_r14_b2._r14_pool_ids = []\n"
        "def _r14_pool_task():\n"
        "    _r14_b2._r14_pool_ids.append(_r14_th2.get_ident())\n"
        "    return 1\n"
        "_r14_ex = _r14_pool(max_workers=1, thread_name_prefix='r14-import-pool')\n"
        "assert _r14_ex.submit(_r14_pool_task).result(5) == 1\n"
        "_r14_ex.shutdown(wait=True)\n"
    )
    pool = run_mutant(
        pool_tail,
        extra_report="'pool_ids': __import__('builtins').__dict__.get('_r14_pool_ids', []),")
    assert pool["pool_ids"], ("the executor task must REALLY execute", pool)
    assert pool["new_threads"] == [], (
        "census precondition: executor workers died before the snapshot", pool)
    assert any(str(s.get("name", "")).startswith("r14-import-pool")
               for s in pool["started_threads"]), (
        "birth record must kill import-time ThreadPoolExecutor workers", pool)


@pytest.fixture
def isolated_ask(monkeypatch, tmp_path):
    """Same isolation pattern as tests/test_ask_local_busy_gate.py."""
    monkeypatch.delenv("CLM_P3_BACKGROUND", raising=False)
    monkeypatch.delenv("CLM_ASK_P3_CONTRACT", raising=False)
    monkeypatch.delenv("CLM_ASK_SLOTS_GATE", raising=False)
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name in (*backend_guard.BACKEND_ENV_NAMES, *backend_guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    events = []
    for name, value in {
        "_bind_api_globals": lambda: None, "HOME": tmp_path, "time": time,
        "clean_space": lambda v: " ".join(str(v or "").split()),
        "clamp_int": lambda v, d, lo, hi: d, "log_event": lambda e: events.append(e),
    }.items():
        monkeypatch.setattr(routes_read, name, value, raising=False)
    from clm_lib import ask_planner
    monkeypatch.setattr(ask_planner, "run_planned_retrieval", lambda *a, **k: {
        "ok": True, "pre": {}, "hits": [{"id": 1}], "ctx_lines": ["[1] synthetic"]})
    monkeypatch.setattr(routes_read, "_ask_fields", lambda *a: {})
    releases = []
    monkeypatch.setattr(admission, "get_pool", lambda: SimpleNamespace(
        acquire=lambda kind, **kw: SimpleNamespace(remaining=lambda: 120,
                                                   release=lambda: releases.append(kind))))
    ledger = tmp_path / "qsleep" / "ledger"
    ledger.mkdir(parents=True)
    (ledger / "qnight_backend.json").write_text('{"backend":"local","model":"test"}')
    p3_local_lease.reset_for_tests()
    yield SimpleNamespace(releases=releases, events=events)
    p3_local_lease.reset_for_tests()


def test_ask_json_local_wire_and_envelope_parity(isolated_ask, monkeypatch):
    """WHY (gate D): the extraction must keep /ask byte-identical: same wire
    payload dict, same envelope keys/values, same release accounting."""
    captured = {}

    def ok(req: Any, *a, **k):
        url = getattr(req, "full_url", "")
        if "/slots" in url:
            return _resp([{"is_processing": False}])
        data = getattr(req, "data", b"") or b""
        captured["payload"] = json.loads(data.decode("utf-8"))
        captured["timeout"] = k.get("timeout")
        captured["headers"] = dict(req.header_items()) if hasattr(req, "header_items") else {}
        return _resp(_answer(content="Dung [1]."))

    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", ok)
    # the R4 /slots pre-check reads the live gate by default; force idle so
    # the parity test exercises the local POST path deterministically.
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False)
    reply = routes_read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is True and reply["result"] == "answer", reply
    assert reply["answer"] == "Dung [1]."
    assert reply["answer_kind"] == "final" and reply["backend"] == "local"
    assert reply["auto_chain"] == ["local"]
    assert isolated_ask.releases == ["ask"]
    p = captured["payload"]
    assert p["model"] == "qwen-local" and p["temperature"] == 0.3
    assert p["max_tokens"] == 2048
    assert p["chat_template_kwargs"] == {"enable_thinking": True}
    assert p["messages"][0]["role"] == "system"
    assert "second brain" in p["messages"][0]["content"]
    assert captured["timeout"] == 45  # R5 formula unchanged


def test_ask_json_error_envelope_parity(isolated_ask, monkeypatch):
    """WHY: the extraction must keep the /ask error envelope and ask_leg_failed event byte-identical, including the backend-specific error name."""
    def boom(req, *a, **k):
        url = getattr(req, "full_url", req if isinstance(req, str) else "")
        if "/slots" in url:
            return _resp([{"is_processing": False}])
        raise OSError("synthetic refusal")
    monkeypatch.setattr(ask_generation.urlrequest, "urlopen", boom)
    monkeypatch.setattr(routes_read, "_local_slots_busy", lambda url: False)
    reply = routes_read.handle_ask({"question": "synthetic", "backend": "local"})
    assert reply["ok"] is False and reply["error_name"] == "QWEN_UNAVAILABLE"
    assert reply["auto_chain"] == ["local"]
    assert isolated_ask.releases == ["ask"]
    fails = [e for e in isolated_ask.events if e.get("kind") == "ask_leg_failed"]
    assert len(fails) == 1 and fails[0]["backend"] == "local"
    assert fails[0]["model_target"] == "qnight"
    assert "routing_backend" in fails[0] and "exception_type" in fails[0]


@pytest.fixture
def owned_env(monkeypatch, tmp_path):
    monkeypatch.setenv("CLM_P3_BACKGROUND", "1")
    monkeypatch.setenv("CLM_ASK_P3_CONTRACT", "1")
    monkeypatch.delenv("CLM_P3_ADAPTIVE", raising=False)
    monkeypatch.setenv("CLM_ASK_SLOTS_GATE", "0")
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    for name in (*backend_guard.BACKEND_ENV_NAMES, *backend_guard.URL_ENV_NAMES):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(routes_read, "_bind_api_globals", lambda: None)
    monkeypatch.setattr(routes_read, "log_event", lambda e: None, raising=False)
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()
    pool = admission.AdmissionPool(max_active=1, budget_sec=600.0)
    from p3_seam_support import FakeLocalServer
    srv = FakeLocalServer()
    monkeypatch.setattr(backend_guard, "resolve_backend",
                        lambda *a, **k: {"backend": "local", "url": srv.url,
                                         "cloud": False, "headers": {},
                                         "call_context": "ask", "target": "qnight",
                                         "model": "", "cloud_signals": []})
    yield pool, srv
    srv.stop()
    p3_local_lease.reset_for_tests()
    admission.reset_pool_for_tests()


def test_seam_env_token_clamp_and_labels(owned_env, monkeypatch):
    """WHY: the seam must honor CLM_ASK_MAX_TOKENS (legacy P3 hardcoded 2048)
    and carry reasoning/finish labels like /ask."""
    from clm_lib import p3_ask_adapter
    from p3_seam_support import prepared_fixture, wait_no_seam_threads
    pool, srv = owned_env
    monkeypatch.setenv("CLM_ASK_MAX_TOKENS", "4096")
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool, receipt=time.monotonic())
    assert reply["state"] == "completed"
    assert srv.posts[0]["payload"]["max_tokens"] == 4096
    assert reply["answer_kind"] == "final" and reply["finish_reason"] == "stop"
    assert reply["citation_validation"]["status"] == "ok"
    assert pool.snapshot()["active_generations"] == 0
    assert wait_no_seam_threads(2.0)


def test_seam_conflict_fail_closed_releases_ticket(owned_env, monkeypatch):
    """WHY: under the contract flag, cloud signals must fail closed through
    the SAME resolve_backend decision point as /ask (legacy P3 POSTed straight
    to :8088 regardless). The ticket must not leak."""
    from clm_lib import p3_ask_adapter
    from p3_seam_support import prepared_fixture, wait_no_seam_threads
    pool, srv = owned_env
    monkeypatch.setenv("QBACKEND", "api")
    # use the REAL resolver so cloud signals raise BackendConflictError
    monkeypatch.setattr(backend_guard, "resolve_backend", _REAL_RESOLVE)
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool, receipt=time.monotonic())
    assert reply["ok"] is False and reply["state"] == "failed"
    assert reply["error_name"] == "BACKEND_CONFLICT"
    assert len(srv.posts) == 0
    assert pool.snapshot()["active_generations"] == 0
    assert wait_no_seam_threads(2.0)


def test_seam_bad_citation_fails_loud(owned_env, monkeypatch):
    """WHY: under the contract flag an invalid citation must fail loud (ASK_CITATION_INVALID) and return NO answer, with the ticket released."""
    from clm_lib import p3_ask_adapter
    from p3_seam_support import prepared_fixture, wait_no_seam_threads
    pool, srv = owned_env
    srv.url += "?mode=normal"
    monkeypatch.setattr(routes_read, "ask_prepare", lambda body: prepared_fixture())
    adapter = p3_ask_adapter.install_trusted_p3_ask_adapter()
    # fake server content cites [9] while sources only have [1]
    import p3_seam_support
    orig = p3_seam_support.FakeLocalServer._generate

    def bad_content(self, conn, mode, delay, interval, linger, req_payload):
        req_payload["_test_content"] = "Theo [9] thi sai."
        return orig(self, conn, mode, delay, interval, linger, req_payload)

    monkeypatch.setattr(p3_seam_support.FakeLocalServer, "_generate", bad_content)
    reply = p3_ask_adapter.run(adapter, {"question": "q"}, pool, receipt=time.monotonic())
    assert reply["ok"] is False and reply["error_name"] == "ASK_CITATION_INVALID"
    assert "answer" not in reply
    assert pool.snapshot()["active_generations"] == 0
    assert wait_no_seam_threads(2.0)


def test_capacity_two_p3_legs_plus_query_share_semaphore(monkeypatch):
    """WHY (gate E): the owned seam keeps retrieval in-process, so the landed
    retrieval semaphore (2) is NOT duplicated. Two P3 pre_search legs plus a
    normal /query leg must never exceed 2 concurrent retrieval slots."""
    from clm_lib import retrieval_deadline
    sem = retrieval_deadline._SLOTS
    inflight = {"now": 0, "max": 0}
    lock = threading.Lock()
    release = threading.Event()

    def leg():
        acquired = sem.acquire(blocking=True, timeout=5)
        assert acquired
        try:
            with lock:
                inflight["now"] += 1
                inflight["max"] = max(inflight["max"], inflight["now"])
            release.wait(5.0)
        finally:
            with lock:
                inflight["now"] -= 1
            sem.release()

    threads = [threading.Thread(target=leg) for _ in range(3)]
    for th in threads:
        th.start()
    time.sleep(0.3)
    release.set()
    for th in threads:
        th.join(8)
    assert inflight["max"] <= 2, inflight


def test_capacity_production_retrieval_path(monkeypatch, tmp_path):
    """F-06 (spec §5 E) + R6-N06 + R11-N05: two P3 retrieval legs plus a normal
    /query leg share the SAME landed capacity semaphore (<=2) through the
    PRODUCTION execute_route with a REAL routes module + blocking retrieval.

    R6-N06 anti-false-green: each handler writes a checkpoint BEFORE blocking;
    the gate asserts all 3 checkpoints, acq/rel==3/3, and REAL execute_route.
    R11-N05 stability: the child startup (imports/SQLite/Python/BLAS) was
    measured at ~1.8s for the first two legs and ~3.3s for the third (queued
    behind the 2-slot semaphore). A 1.0s budget reaped children BEFORE they
    reached the handler under full-suite load -> flaky missing checkpoints.
    The budget is now 4.0s (>= measured worst startup 3.3s + margin) and the
    block is 5.0s, so EVERY route reaches its handler and writes a checkpoint
    deterministically; the landed wall still reaps the blocking child. The
    checkpoint barrier is polled until all 3 exist (bounded), not raced."""
    import textwrap
    from clm_lib import retrieval_deadline
    rd = tmp_path / "routes_mod"
    rd.mkdir()
    ck_dir = tmp_path / "checkpoints"
    ck_dir.mkdir()
    (rd / "real_routes.py").write_text(textwrap.dedent("""
        import time, pathlib
        def _ck(name):
            d = pathlib.Path(__file__).parent.parent / "checkpoints"
            d.mkdir(exist_ok=True)
            (d / name).write_text("reached", encoding="utf-8")
        def handle_pre_search(body):
            _ck("pre_search_" + str(body.get("leg", "x")))
            time.sleep(5)
            return {"ok": True, "hits": [], "result": "answer"}
        def handle_query(body):
            _ck("query_" + str(body.get("leg", "x")))
            time.sleep(5)
            return {"ok": True, "hits": [], "result": "answer"}
    """), encoding="utf-8")
    routes_path = str(rd / "real_routes.py")
    calls = {"n": 0, "ok": 0, "real": 0}
    real_execute = retrieval_deadline.execute_route
    def counting_execute(*a, **k):
        calls["n"] += 1
        calls["real"] += 1
        out = real_execute(*a, **k)
        if isinstance(out, dict) and out.get("ok"):
            calls["ok"] += 1
        return out
    monkeypatch.setattr(retrieval_deadline, "execute_route", counting_execute)
    inflight = {"now": 0, "max": 0, "acq": 0, "rel": 0}
    lock = threading.Lock()
    orig_acquire = retrieval_deadline._SLOTS.acquire
    orig_release = retrieval_deadline._SLOTS.release
    def counting_acquire(*a, **k):
        got = orig_acquire(*a, **k)
        if got:
            with lock:
                inflight["now"] += 1
                inflight["acq"] += 1
                inflight["max"] = max(inflight["max"], inflight["now"])
        return got
    def counting_release(*a, **k):
        with lock:
            inflight["now"] = max(0, inflight["now"] - 1)
            inflight["rel"] += 1
        return orig_release(*a, **k)
    monkeypatch.setattr(retrieval_deadline._SLOTS, "acquire", counting_acquire)
    monkeypatch.setattr(retrieval_deadline._SLOTS, "release", counting_release)

    def leg(endpoint, leg_id):
        # budget 4.0s >= measured worst child startup (~3.3s) + margin; block
        # 5.0s so the landed wall reaps the child AFTER it checkpoints.
        retrieval_deadline.execute_route(routes_path, endpoint, {"leg": leg_id}, 4.0, wait_for_slot=6.0)
    threads = [threading.Thread(target=leg, args=("handle_pre_search", "a")),
               threading.Thread(target=leg, args=("handle_pre_search", "b")),
               threading.Thread(target=leg, args=("handle_query", "c"))]
    for th in threads:
        th.start()
    # R11-N05: poll the checkpoint barrier until all 3 exist (bounded), so the
    # assertion is not a race against child startup.
    end = time.monotonic() + 15.0
    while time.monotonic() < end:
        if len(list(ck_dir.iterdir())) >= 3:
            break
        time.sleep(0.05)
    for th in threads:
        th.join(20)
    assert calls["n"] == 3, ("production execute_route must be called", calls)
    assert calls["real"] == 3, ("REAL execute_route must run (no stub)", calls)
    checkpoints = sorted(p.name for p in ck_dir.iterdir())
    assert checkpoints == ["pre_search_a", "pre_search_b", "query_c"], (
        "route must reach the real blocking handler (checkpoint proof)", checkpoints)
    assert inflight["acq"] == 3 and inflight["rel"] == 3, inflight
    assert inflight["max"] <= 2, inflight


# ---------------------------------------------------------------------------
# P1c (2026-12-01, Anh approved): CLM_ASK_ENABLE_THINKING env gate on the
# owned-seam payload. Default True keeps production byte-identical; only the
# measurement API process sets it to "0" (runner). These gates pin: the
# default wire parity, the flag semantics copied from routes_read._env_flag,
# and direct parity with the REAL _env_flag so the leaf copy cannot drift.
# ---------------------------------------------------------------------------


def test_p1c_unset_payload_byte_identical_to_pre_change():
    """WHY (P1c parity oracle): with CLM_ASK_ENABLE_THINKING unset the payload
    must stay byte-identical to the pre-change wire contract (captured live
    from HEAD eb5e318 before the flag existed) -- default True must not alter
    production behavior for any consumer of build_local_payload."""
    import hashlib
    import os
    assert "CLM_ASK_ENABLE_THINKING" not in os.environ
    p = build_local_payload("sys prompt", "user", 128)
    assert p["chat_template_kwargs"] == {"enable_thinking": True}
    assert list(p.keys()) == ["model", "messages", "temperature", "max_tokens",
                              "chat_template_kwargs"]
    wire = json.dumps(p)
    # pre-change oracle, measured on HEAD eb5e318 with the env unset
    assert hashlib.sha256(wire.encode("utf-8")).hexdigest() == (
        "44acb7bf4390354e867d4c0de327e1f9312d964eeb9d2e21837ac8ca0665f205")
    p2 = build_local_payload("sys prompt", "user", 2048)
    assert hashlib.sha256(json.dumps(p2).encode("utf-8")).hexdigest() == (
        "fdd156bb17546377be456ece8d89470514109ce88da8c806fddf8076bc853fda")


def test_p1c_zero_disables_thinking(monkeypatch):
    """WHY: the measurement API process sets CLM_ASK_ENABLE_THINKING=0 so the
    128-token budget lands in message.content instead of reasoning (the
    measured host-gate blocker); every other payload key must stay identical."""
    monkeypatch.setenv("CLM_ASK_ENABLE_THINKING", "0")
    p = build_local_payload("sys", "user", 128)
    assert p["chat_template_kwargs"] == {"enable_thinking": False}
    assert p["max_tokens"] == 128 and p["temperature"] == 0.3
    assert p["model"] == "qwen-local"
    assert p["messages"] == [{"role": "system", "content": "sys"},
                             {"role": "user", "content": "user"}]
    assert list(p.keys()) == ["model", "messages", "temperature", "max_tokens",
                              "chat_template_kwargs"]


@pytest.mark.parametrize("raw", ["1", "true", "on", "yes", "TRUE", "Yes", " true ", " 1 "])
def test_p1c_truthy_values_keep_thinking_on(monkeypatch, raw):
    """WHY: the truthy set must match routes_read._env_flag exactly (raw
    stripped + lowercased, membership in 1/true/on/yes), so operators can use
    any conventional spelling without changing behavior."""
    monkeypatch.setenv("CLM_ASK_ENABLE_THINKING", raw)
    p = build_local_payload("sys", "user", 128)
    assert p["chat_template_kwargs"] == {"enable_thinking": True}


@pytest.mark.parametrize("raw,expected", [
    ("0", False), ("false", False), ("off", False), ("no", False), ("", False),
    ("2", True), ("abc", True), ("maybe", True),
])
def test_p1c_falsy_and_unknown_values_follow_env_flag_default_true(monkeypatch, raw, expected):
    """WHY: _env_flag(default=True) semantics are pinned, not invented: the
    explicit falsy set (0/false/off/no/empty-after-strip) turns thinking OFF,
    while an UNKNOWN value falls through to the default True -- a typo like
    '2' must NOT silently disable thinking on a production process."""
    monkeypatch.setenv("CLM_ASK_ENABLE_THINKING", raw)
    p = build_local_payload("sys", "user", 128)
    assert p["chat_template_kwargs"] == {"enable_thinking": expected}


@pytest.mark.parametrize("raw", [
    None, "1", "true", "on", "yes", "0", "false", "off", "no", "",
    "2", "abc", " true ", " 1 ", "TRUE", "Yes", "OFF", " no ",
])
def test_p1c_local_env_flag_parity_with_routes_read(monkeypatch, raw):
    """WHY: ask_generation is a leaf module and keeps a LOCAL copy of
    _env_flag (importing routes_read would drag the API surface into every
    consumer). This gate compares the copy against the REAL
    routes_read._env_flag on the same value set so the two can never drift;
    the import of routes_read lives in the TEST, never in the leaf module."""
    if raw is None:
        monkeypatch.delenv("P1C_PARITY_PROBE", raising=False)
    else:
        monkeypatch.setenv("P1C_PARITY_PROBE", raw)
    assert ask_generation._env_flag("P1C_PARITY_PROBE", True) == (
        routes_read._env_flag("P1C_PARITY_PROBE", True))
    # default-False lane too: the copy must be identical for BOTH defaults
    assert ask_generation._env_flag("P1C_PARITY_PROBE", False) == (
        routes_read._env_flag("P1C_PARITY_PROBE", False))


def test_p1c_flag_read_per_call_not_import_time(monkeypatch):
    """WHY: process env is fixed at launch, but tests and future callers must
    see the CURRENT env on every build_local_payload call -- caching the flag
    at import would make the runner setter and monkeypatch-based gates lie."""
    monkeypatch.setenv("CLM_ASK_ENABLE_THINKING", "0")
    assert build_local_payload("s", "u", 128)["chat_template_kwargs"] == {"enable_thinking": False}
    monkeypatch.setenv("CLM_ASK_ENABLE_THINKING", "1")
    assert build_local_payload("s", "u", 128)["chat_template_kwargs"] == {"enable_thinking": True}
    monkeypatch.delenv("CLM_ASK_ENABLE_THINKING")
    assert build_local_payload("s", "u", 128)["chat_template_kwargs"] == {"enable_thinking": True}
