"""Candidate provenance must survive normalization; publishing cannot truncate old data."""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bin"))
import clm_candidate_queue as q  # noqa: E402


@pytest.mark.parametrize("value", ["raw:", "raw:12:raw_turn_id=abc", "cluster:", True, False, {"kind":"raw","id":True}, {"kind":"raw","id":"1","raw_turn_id":False}, {"kind":"raw","id":"1","raw_turn_id":1.5}, {"kind":"alien","id":"x"}, 1.5, float("inf")])
def test_invalid_explicit_refs_cannot_become_cluster_fallback(value):
    with pytest.raises(ValueError, match="ref"):
        q.normalize_refs(value, "valid-cluster")


@pytest.mark.parametrize(("text","key","expected"), [
    ("chunk:doc:12", "id", "doc:12"),
    ("raw:5:hash=sha256:abcdef", "hash", "sha256:abcdef"),
    ("point:7:version=2026-09-06T10:00:00Z", "version", "2026-09-06T10:00:00Z"),
    ("raw:5:source=D:\\data\\file.txt:hash=sha256:abcdef", "source", "D:\\data\\file.txt"),
])
def test_ref_values_with_colons_are_preserved(text, key, expected):
    assert q.parse_source_ref(text)[key] == expected


def test_integral_float_keeps_untyped_identity():
    assert q.normalize_refs(12.0, "cluster") == ["12"]


@pytest.mark.parametrize("payload", [
    {"candidate_only":True, "cluster_id":""},
    {"candidate_only":True, "cluster_id":"x", "approved_candidates":{}},
    {"candidate_only":True, "cluster_id":"x", "approved_candidates":[None]},
    {"candidate_only":True, "cluster_id":"x", "improvement_candidates":[]},
    {"candidate_only":True, "cluster_id":"x", "improvement_candidates":{"p":[1]}},
])
def test_wrong_input_shape_fails_loud(payload):
    with pytest.raises(ValueError):
        q.build_queue_items(payload)


def item():
    return q.item_from_candidate("cluster", {"source_ids":["raw:1"], "point":"valid"})


def test_serialization_failure_preserves_existing_queue(tmp_path):
    path = tmp_path / "queue.jsonl"
    path.write_text("previous-good-queue", encoding="utf-8")
    bad = item()
    bad["payload"]["not_json"] = object()
    with pytest.raises((TypeError, ValueError)):
        q.write_queue([item(), bad], path)
    assert path.read_text(encoding="utf-8") == "previous-good-queue"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["queue.jsonl"]


def test_queue_rejects_nonfinite_json_before_replacing(tmp_path):
    path = tmp_path / "queue.jsonl"
    bad = item()
    bad["payload"]["confidence"] = float("nan")
    with pytest.raises(ValueError):
        q.write_queue([bad], path)
    assert not path.exists()


def test_queue_validates_external_items_before_publish(tmp_path):
    path = tmp_path / "queue.jsonl"
    bad = item()
    bad["source_refs"] = [True]
    with pytest.raises(ValueError):
        q.write_queue([bad], path)
    assert not path.exists()


def test_legacy_opaque_and_bare_refs_stay_untyped_for_apply_gate():
    assert q.normalize_refs(["capture-note", "12", "cluster:legacy"], "") == ["capture-note","12","cluster:legacy"]


def test_atomic_queue_success_is_roundtrippable(tmp_path):
    path = tmp_path / "queue.jsonl"
    data = item()
    q.write_queue([data], path)
    assert json.loads(path.read_text(encoding="utf-8")) == data
