"""Collection and shared-fixture contracts introduced by G1-C."""
# pyright: reportAttributeAccessIssue=false
from __future__ import annotations

import ast
import copy
import importlib.abc
import importlib.util
import runpy
import sys
from importlib.machinery import ModuleSpec
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HELPERS = (
    ROOT / "tests" / "helpers" / "matrix_snapshot.py",
    ROOT / "tests" / "helpers" / "filter_events.py",
)


def _imported_modules(tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            yield node.module


def test_shared_helpers_do_not_depend_on_test_modules():
    """Fixtures must stay usable when either consumer runs in isolation."""
    for helper in HELPERS:
        tree = ast.parse(helper.read_text(encoding="utf-8"))
        imports = tuple(_imported_modules(tree))
        assert all(
            not module.startswith("test_") and ".test_" not in module
            for module in imports
        ), (helper, imports)


def _load_test(relative, monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))
    return runpy.run_path(str(ROOT / relative))


def _require_test_module(relative):
    """Companion-change gate.

    These contracts mutate a SIBLING test module. When that module is not
    tracked at this commit, runpy.run_path raises FileNotFoundError and the
    whole parametrised contract errors on a clean checkout. Skip with the
    missing path named instead, so the contract starts running by itself
    once the companion test module lands.
    """
    if not (ROOT / relative).exists():
        pytest.skip("contract needs %s, which is not tracked at this commit" % (relative,))

def _require_tq_api_ui(check):
    """Companion-change gate for the qnight UI mutation contracts.

    At this commit bin/clm_qnight_ui_regression_test.py pins
    clm_librarian_api.py, whose handlers call qnightAction. The TQ.api.post
    served-HTML variant that these contracts mutate lands with the UI
    change, so a str.replace of that marker is a silent no-op and the
    after-differs-from-before assertion fails for the wrong reason. Probe
    the fixture input and skip, naming the marker.
    """
    source = check.__globals__["SOURCE"]
    if "TQ.api.post(" not in source:
        pytest.skip("UI regression SOURCE carries no TQ.api.post handler at this commit")


def test_metadata_target_load_is_fixture_bound(monkeypatch):
    """Collection must not request the target loader at all."""
    original = importlib.util.spec_from_file_location

    def guard(name, path, *args, **kwargs):
        assert Path(path).name != "clm_qtask_metadata.py", "target loaded during collection"
        return original(name, path, *args, **kwargs)

    monkeypatch.setattr(importlib.util, "spec_from_file_location", guard)
    _load_test("tests/test_p1_metadata_drain_regressions.py", monkeypatch)


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("fails", [False, True])
def test_metadata_fixture_restores_module_slot(monkeypatch, tmp_path, existing, fails):
    namespace = _load_test("tests/test_p1_metadata_drain_regressions.py", monkeypatch)
    name = namespace["_METADATA_MODULE_NAME"]
    prior = object()
    if existing:
        monkeypatch.setitem(sys.modules, name, prior)
    else:
        monkeypatch.delitem(sys.modules, name, raising=False)

    class Loader(importlib.abc.Loader):
        def create_module(self, spec):
            return None

        def exec_module(self, module):
            if fails:
                raise RuntimeError("injected import failure")
            module.require_local = lambda *args: None

    monkeypatch.setattr(
        importlib.util, "spec_from_file_location",
        lambda *args, **kwargs: ModuleSpec(name, Loader()),
    )
    # The fixture is metadata(monkeypatch, tmp_path); pass both, not monkeypatch alone.
    fixture = namespace["metadata"].__wrapped__(monkeypatch, tmp_path)
    if fails:
        with pytest.raises(RuntimeError, match="injected import failure"):
            next(fixture)
    else:
        module = next(fixture)
        assert sys.modules[name] is module
        fixture.close()
    if existing:
        assert sys.modules[name] is prior
    else:
        assert name not in sys.modules


class _DropPauseRecheck(ast.NodeTransformer):
    def visit_If(self, node):
        test = node.test
        if isinstance(test, ast.Call) and isinstance(test.func, ast.Name) and test.func.id == "qpause_requested":
            return None
        return self.generic_visit(node)


@pytest.mark.parametrize("position", ["unchanged", "outside", "paused", "inline", "recheck"])
def test_pause_contract_rejects_unguarded_mutation(monkeypatch, position):
    _require_test_module("tests/test_tq10_ds0811.py")
    namespace = _load_test("tests/test_tq10_ds0811.py", monkeypatch)
    target = ROOT / "qsleep/bin/clm_qnight_runner.py"
    original = Path.read_text
    tree = ast.parse(original(target, encoding="utf-8-sig"))
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    function = functions["run_qsleep_loop"]
    drain = functions["_drain_published_queues"]
    gate = next(n for n in function.body if isinstance(n, ast.If) and isinstance(n.test, ast.Name) and n.test.id == "paused")
    if position == "recheck":
        # R31-04: the helper no longer rechecks pause before apply_all.
        _DropPauseRecheck().visit(drain)
    elif position == "inline":
        # A mutation POST written straight into the pass, bypassing the helper.
        post = next(n for n in ast.walk(drain) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "_admitted_post")
        function.body.insert(0, ast.Expr(value=copy.deepcopy(post)))
    elif position != "unchanged":
        call = next(n for n in ast.walk(function) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "_drain_published_queues")
        statements = function.body if position == "outside" else gate.body
        statements.insert(0, ast.Expr(value=copy.deepcopy(call)))
    mutated = ast.unparse(ast.fix_missing_locations(tree))

    def read_text(path, *args, **kwargs):
        return mutated if path == target else original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_text)
    if position == "unchanged":
        # Positive control: the unparse route alone must not trip the contract.
        namespace["test_ds08_pause_skips_mutate_posts"]()
        return
    # Each mutation must trip its own ds08 assert, not just any failure:
    # the raise has to carry that variant's assert message.
    expected_messages = {
        "inline": "mutation call outside _drain_published_queues",
        "recheck": "must recheck pause before apply_all",
        "paused": "paused branch must not drain",
        "outside": "drain call outside the pause gate",
    }
    with pytest.raises(AssertionError, match=expected_messages[position]):
        namespace["test_ds08_pause_skips_mutate_posts"]()


def test_release_contract_rejects_missing_owner(monkeypatch):
    _require_test_module("tests/test_tq11_ds07_callers.py")
    namespace = _load_test("tests/test_tq11_ds07_callers.py", monkeypatch)
    target = ROOT / "qsleep/controller/lease_orchestrator.py"
    original = Path.read_text
    tree = ast.parse(original(target, encoding="utf-8"))
    function = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "process_cluster")
    calls = [n for n in ast.walk(function) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "release"]
    assert calls
    for call in calls:
        call.keywords = [keyword for keyword in call.keywords if keyword.arg != "run_id"]
    mutated = ast.unparse(ast.fix_missing_locations(tree))

    def read_text(path, *args, **kwargs):
        return mutated if path == target else original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_text)
    with pytest.raises(AssertionError):
        namespace["test_tq11_source_release_has_run_id_param"]()


@pytest.mark.parametrize("route", ["/qjobs/run_qnight", "/qjobs/pause", "/qjobs/resume", "/service_health"])
def test_ui_contract_rejects_wrong_routes(monkeypatch, route):
    namespace = _load_test("bin/clm_qnight_ui_regression_test.py", monkeypatch)
    check = namespace["test_health_probe_is_same_origin"] if route == "/service_health" else namespace["test_qnight_handlers_use_matching_routes"]
    method = "get" if route == "/service_health" else "post"
    _require_tq_api_ui(check)
    before = check.__globals__["SOURCE"]
    after = before.replace(f"TQ.api.{method}('{route}'", f"TQ.api.{method}('//foreign.invalid{route}'")
    assert after != before
    monkeypatch.setitem(check.__globals__, "SOURCE", after)
    with pytest.raises(AssertionError):
        check()


def test_ui_contract_ignores_quoted_braces_comments_and_spacing(monkeypatch):
    namespace = _load_test("bin/clm_qnight_ui_regression_test.py", monkeypatch)
    check = namespace["test_qnight_handlers_use_matching_routes"]
    _require_tq_api_ui(check)
    before = check.__globals__["SOURCE"]
    after = before.replace(
        "async function pauseJobs(btn){",
        'async function pauseJobs ( btn ) { const brace = "}"; /* } fake */',
    ).replace("TQ.api.post('/qjobs/pause'", "TQ . api . post ( '/qjobs/pause'")
    assert after != before
    monkeypatch.setitem(check.__globals__, "SOURCE", after)
    check()
