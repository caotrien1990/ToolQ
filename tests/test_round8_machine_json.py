"""JSON layout must not decide whether generated state becomes knowledge."""
import json

import pytest
from clm_lib.code_classifier import classify_record, is_machine_structured

MACHINE = {"generated_at": "2026-10-09", "metrics": {"count": 15263, "ratio": .17},
           "agents": [{"id": "worker", "enabled": True, "pid": 1234}],
           "status": "The task has completed successfully. This is generated status."}

@pytest.mark.parametrize("indent", [None, 0, 2, 4])
def test_machine_state_is_layout_invariant(indent):
    text = json.dumps(MACHINE, indent=indent)
    assert is_machine_structured(text)
    assert classify_record(writer="A", source_type="file", source_path="metrics.json", text=text).cls == "code_dump"

@pytest.mark.parametrize("value", [{"enabled": True}, {"count": 3}, [1, 2, 3]])
def test_small_generated_state_does_not_need_ten_lines(value):
    assert is_machine_structured(json.dumps(value))

def test_human_json_document_keeps_prose():
    text = json.dumps({"title": "Design notes", "body":
        "We must preserve the original source because readers need to verify the evidence. "
        "The design separates ingestion from retrieval so failures can be retried safely."})
    assert not is_machine_structured(text)

def test_prose_with_json_example_is_not_a_machine_document():
    text = "This example explains how to configure retry and why the budget is bounded.\n" + json.dumps(MACHINE, indent=2)
    assert not is_machine_structured(text)

def test_manual_and_curated_overrides_remain_explicit():
    text = json.dumps(MACHINE)
    assert classify_record(source_type="manual", text=text).cls == "knowledge"
    assert classify_record(writer="A", source_type="file", source_path="docs/guide.md", text=text).cls == "curated_allowlist"

def test_deep_or_malformed_json_does_not_crash():
    assert isinstance(is_machine_structured("[" * 2000 + "0" + "]" * 2000), bool)
