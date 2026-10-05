# -*- coding: utf-8 -*-
# pyright: reportAttributeAccessIssue=false
"""TQ10: DS-01 local pin, DS-02 audit coverage, DS-03 semantic preserve,
DS-04 score point, DS-05 resume overall=pass, DS-07 lease owner fence.
"""
from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOOP = ROOT / "qsleep" / "controller" / "loop_orchestrator.py"
KICK = ROOT / "qsleep" / "controller" / "kick_qsleep.py"
LEASE = ROOT / "qsleep" / "ledger" / "lease_manager.py"
WRITE = ROOT / "bin" / "clm_lib" / "routes_write.py"


def _src(path: Path) -> str:
    return path.read_text(encoding="utf-8-sig")


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_ds01_local_backend_skips_cli_ultra():
    src = _src(LOOP)
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_run_hermes")
    text = ast.get_source_segment(src, fn) or ""
    assert "DS-01" in text
    assert "not in ('local', 'hermes', '')" in text or 'not in ("local", "hermes", "")' in text
    gate = None
    for node in ast.walk(fn):
        if not isinstance(node, ast.If):
            continue
        test = node.test
        # if distill_backend not in (...)
        if isinstance(test, ast.Compare) and any(
            isinstance(op, ast.NotIn) for op in test.ops
        ):
            gate = node
            break
    assert gate is not None, "DS-01 skip-CLI/ultra gate missing"
    gate_src = ast.get_source_segment(src, gate) or ""
    assert "_cli_enabled" in gate_src
    assert "_ultra_enabled" in gate_src
    # R31-01: local/hermes/empty must take the HTTP path used by _run_api_model.
    assert "_run_api_model" in text
    assert "in ('local', 'hermes', '')" in text or 'in ("local", "hermes", "")' in text
    local_idx = text.find("in ('local', 'hermes', '')")
    if local_idx < 0:
        local_idx = text.find('in ("local", "hermes", "")')
    api_after_local = text.find("_run_api_model", local_idx)
    hermes_after_local = text.find("HERMES_BASE", local_idx)
    assert api_after_local != -1
    assert hermes_after_local == -1 or api_after_local < hermes_after_local


def test_ds02_missing_audit_is_needs_fix():
    src = _src(LOOP)
    assert "incomplete_findings_audit" in src
    assert "missing findings_audit entry" in src
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "step_qdreamer1")
    text = ast.get_source_segment(src, fn) or ""
    assert "DS-02" in text
    assert "needs_fix" in text


def test_ds03_preserves_semantic_audit_status():
    src = _src(LOOP)
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "step_qdreamer1")
    text = ast.get_source_segment(src, fn) or ""
    assert "semantic_audit_status" in text
    assert "DS-03" in text
    # Preserve happens before deterministic overwrite of audit_status.
    assert text.find("semantic_audit_status") < text.find("source_ids not grounded")


def test_ds04_scorer_uses_point_first():
    src = _src(WRITE)
    assert 'content = pl.get("point") or pl.get("evidence_excerpt") or ""' in src
    # Must not still prefer excerpt first on the score path.
    assert 'content = pl.get("evidence_excerpt") or pl.get("point")' not in src


def test_ds05_resume_requires_overall_pass():
    src = _src(LOOP)
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_resume_artifacts")
    text = ast.get_source_segment(src, fn) or ""
    assert "DS-05" in text
    assert "overall" in text and "pass" in text


def test_ds07_release_foreign_run_id_keeps_lease(tmp_path):
    if str(ROOT / "qsleep" / "ledger") not in sys.path:
        sys.path.insert(0, str(ROOT / "qsleep" / "ledger"))
    from lease_manager import LeaseManager

    mgr = LeaseManager(str(tmp_path))
    assert mgr.acquire("c1", "run-owner", ttl=600) is True
    assert mgr.release("c1", status="done", run_id="run-foreign") is False
    assert mgr.is_leased("c1") is True
    assert mgr.release("c1", status="done", run_id="run-owner") is True
    assert mgr.is_leased("c1") is False


def test_ds07_rollback_foreign_run_id_keeps_lease(tmp_path):
    if str(ROOT / "qsleep" / "ledger") not in sys.path:
        sys.path.insert(0, str(ROOT / "qsleep" / "ledger"))
    from lease_manager import LeaseManager

    mgr = LeaseManager(str(tmp_path))
    assert mgr.acquire("c2", "run-owner", ttl=600) is True
    assert mgr.rollback_pending("c2", run_id="run-foreign") is False
    assert mgr.is_leased("c2") is True
    assert mgr.rollback_pending("c2", run_id="run-owner") is True
    assert mgr.is_leased("c2") is False


# Positional slot of run_id per LeaseManager method (release takes status second).
_RUN_ID_POS = {"acquire": 1, "renew": 1, "rollback_pending": 1, "release": 2}


def _lease_calls(src):
    return [n for n in ast.walk(ast.parse(src))
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
            and isinstance(n.func.value, ast.Name) and n.func.value.id == "mgr"
            and n.func.attr in _RUN_ID_POS]


def _run_id_arg(call):
    kw = next((k.value for k in call.keywords if k.arg == "run_id"), None)
    pos = _RUN_ID_POS[call.func.attr]
    return kw if kw is not None else (call.args[pos] if len(call.args) > pos else None)


def _is_scope_run_id(node):
    # scope["run_id"] or scope.get("run_id", ...): the run's own id either way.
    if isinstance(node, ast.Subscript):
        key = node.slice
    elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
          and node.func.attr == "get" and node.args):
        node, key = node.func, node.args[0]
    else:
        return False
    return (isinstance(node.value, ast.Name) and node.value.id == "scope"
            and isinstance(key, ast.Constant) and key.value == "run_id")


def test_ds07_kick_passes_run_id():
    # DS-07 fences a lease by run, so every lease call in kick must carry the
    # scope's run_id, and acquire/renew the configured TTL. This pins WHAT is
    # passed, not its spelling: acquire refuses "" and release/renew/rollback fall
    # back to the acquired owner, so scope["run_id"] and scope.get("run_id", "")
    # fence alike. The old pins demanded scope["run_id"] on release and
    # rollbacks, which neither HEAD nor the working tree spells, so they were red.
    calls = _lease_calls(_src(KICK))
    names = [c.func.attr for c in calls]
    assert names.count("acquire") >= 1 and names.count("release") >= 1
    assert names.count("renew") >= 3 and names.count("rollback_pending") >= 3
    for call in calls:
        assert _is_scope_run_id(_run_id_arg(call)), ast.unparse(call)
        if call.func.attr in ("acquire", "renew"):
            ttl = next(k.value for k in call.keywords if k.arg == "ttl")
            assert isinstance(ttl, ast.Name) and ttl.id == "lease_ttl", ast.unparse(call)
