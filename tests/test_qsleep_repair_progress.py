"""WHY: unchanged audited faults must not consume every remaining model round."""
from copy import deepcopy
import json
import subprocess

import pytest

from test_qsleep_audit_clean_lease_ttl import _fixture_run, _write, lo, sc


def failed():
    candidate = sc.make_mock_candidate(grounded_ids={"raw:1"})
    audit = sc.make_mock_audit()
    audit["overall"] = "needs_fix"
    audit["findings_audit"][0].update(
        audit_status="fail", evidence_matches=False,
        notes="extractive evidence_snippet not found in source content")
    return candidate, audit


def test_repair_loop_stops_unchanged_evidence_before_another_model_round(tmp_path, monkeypatch):
    run = _fixture_run(tmp_path, stamp_marker=False, stamp_meta_clean=False)
    candidate, audit = failed()
    _write(run / "candidate.v001.json", candidate)
    _write(run / "audit.v001.json", audit)
    calls = []
    monkeypatch.setattr(lo, "_load_skill", lambda *args: "")
    def model(prompt, run_dir, phase):
        calls.append(phase)
        task = json.loads(prompt.split("=== NHIEM VU ===\n", 1)[1])
        if phase == "qdreamer2":
            updated = deepcopy(task["current_candidate"])
            updated["version"] = task["output_file"].split(".")[1]
            updated["generated_at"] = "new timestamp"
            updated["findings"][0]["confidence"] = .99
            updated["findings"][0]["point"] = "cosmetic rewrite of the claim"
            result = updated
        else:
            version = task["candidate_path"].split(".")[-2]
            result = sc.make_mock_audit(version)
            result["audit_version"] = version
        return subprocess.CompletedProcess(["fake-model"], 0, json.dumps(result), "")
    monkeypatch.setattr(lo, "_run_hermes", model)
    result = lo.loop_until_clean(run, run)
    assert calls.count("qdreamer2") == 1, "same failed evidence cannot buy another repair"
    assert result["status"] == "stopped"
    assert result["stopped_reason"] == "no_converge"
    assert result["repair_stall"] == "unchanged_failed_findings"
    assert not (run / "audit_clean.marker").exists()
    assert (run / "candidate.v002.json").exists(), "keep rejected repair for audit"


@pytest.mark.parametrize("change", ["evidence", "source", "type", "remove"])
def test_material_repair_gets_another_audit(change):
    candidate, audit = failed()
    updated = deepcopy(candidate)
    if change == "evidence":
        updated["findings"][0]["evidence_snippet"] = "actual source"
    elif change == "source":
        updated["findings"][0]["source_ids"] = ["raw:2"]
    elif change == "type":
        updated["findings"][0]["point_type"] = "abstractive"
    else:
        updated["findings"] = []
    assert not lo._repair_stalled(candidate, updated, audit), "real changes still require audit"


def test_reorder_and_new_findings_do_not_hide_unchanged_failed_evidence():
    candidate, audit = failed()
    unrelated = deepcopy(candidate["findings"][0])
    unrelated.update(source_ids=["raw:2"], evidence_snippet="a different quote")
    updated = deepcopy(candidate)
    updated["version"] = "v099"
    updated["findings"].insert(0, unrelated)
    assert lo._repair_stalled(candidate, updated, audit)


def test_partial_progress_is_not_misclassified_as_stall():
    candidate, audit = failed()
    other = deepcopy(candidate["findings"][0])
    other["source_ids"] = ["raw:2"]
    candidate["findings"].append(other)
    second = deepcopy(audit["findings_audit"][0])
    second["finding_index"] = 1
    audit["findings_audit"].append(second)
    updated = deepcopy(candidate)
    updated["findings"].pop()
    assert not lo._repair_stalled(candidate, updated, audit)


def test_semantic_failure_requires_content_change_not_a_new_version():
    candidate, audit = failed()
    audit["findings_audit"][0].update(evidence_matches=True, notes="semantic contradiction")
    updated = deepcopy(candidate)
    updated["version"] = "v002"
    assert lo._repair_stalled(candidate, updated, audit)
    updated["findings"][0]["point"] = "corrected meaning"
    assert not lo._repair_stalled(candidate, updated, audit)


def test_pass_or_unindexed_audit_cannot_trigger_stall():
    candidate, audit = failed()
    audit["overall"] = "pass"
    assert not lo._repair_stalled(candidate, deepcopy(candidate), audit)
    audit["overall"] = "needs_fix"
    audit["findings_audit"][0]["finding_index"] = 99
    assert not lo._repair_stalled(candidate, deepcopy(candidate), audit)
