"""Canonical schema failures must not silently activate a weaker queue parser."""
import builtins
import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load_builder():
    spec = importlib.util.spec_from_file_location("queue_contract_59", ROOT / "qsleep/controller/queue_builder.py")
    # WHY: spec_from_file_location returns None for an unknown extension and
    # loader is Optional; pyright needs the narrowing before module_from_spec.
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("error", [
    ModuleNotFoundError("canonical missing", name="clm_candidate_queue"),
    ModuleNotFoundError("transitive missing", name="schema_dependency"),
    ImportError("canonical symbol missing"),
    RuntimeError("canonical initialization failed"),
    SyntaxError("canonical damaged"),
])
def test_canonical_import_failure_is_not_downgraded(monkeypatch, error):
    original = builtins.__import__
    def guarded(name, *args, **kwargs):
        if name == "clm_candidate_queue":
            raise error
        return original(name, *args, **kwargs)
    monkeypatch.setattr(builtins, "__import__", guarded)
    with pytest.raises(type(error)) as caught:
        load_builder()
    assert caught.value is error


@pytest.mark.parametrize("value", [
    {"kind": "raw", "id": True},
    {"kind": "unexpected", "id": "1"},
    {"kind": "raw", "id": "1", "raw_turn_id": -1},
    True,
    {"kind": "raw", "id": "1", "hash": []},
])
def test_invalid_typed_refs_use_canonical_rejection(value):
    builder = load_builder()
    import clm_candidate_queue as canonical
    assert builder._canon_parse_ref is canonical.parse_source_ref
    assert builder._canon_parse_ref(value) is None


def test_valid_typed_ref_preserves_canonical_metadata():
    builder = load_builder()
    value = {"kind": "raw", "id": "123", "raw_turn_id": 123,
             "source": r"C:\capture\turn.json", "version": "v1", "hash": "a:b"}
    parsed = builder._canon_parse_ref(value)
    rendered = builder._canon_format_ref(parsed)
    assert rendered == value


def test_validation_and_normalization_are_same_canonical_functions():
    builder = load_builder()
    import clm_candidate_queue as canonical
    assert builder._canon_validate is canonical.validate_queue_item
    assert builder._canon_normalize_refs is canonical.normalize_refs
    assert builder._canon_stable_id is canonical.stable_id
    with pytest.raises(ValueError):
        builder._canon_validate({"queue_id": "x"})
