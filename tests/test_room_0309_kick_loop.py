"""QSLEEP semantic gates and publication boundaries; all artifacts live in TEMP."""
from __future__ import annotations

from contextlib import ExitStack
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from test_dra0203_ownership import kick, queue_builder, _kick_happy_patches
import loop_orchestrator as lo


def invoke_audit(tmp_path, monkeypatch, *, ptype="abstractive", semantic="fail",
                 claimed=None, index=0, raw=None, evidence="a paraphrase"):
    candidate = tmp_path / "candidate.v001.json"
    packet = tmp_path / "raw_packet.json"
    candidate.write_text(json.dumps({"findings": [{"point_type": ptype, "point": "a new fact",
                                                  "source_ids": ["raw:1"], "evidence_snippet": evidence}]}), encoding="utf-8")
    packet.write_text(json.dumps(raw or {"raw_turns": [{"id": 1, "user_prompt": "source content"}]}), encoding="utf-8")
    entry = {"finding_index": index, "source_ids_grounded": True, "evidence_matches": True,
             "audit_status": semantic, "notes": "model verdict"}
    if claimed is not None:
        entry["semantic_audit_status"] = claimed
    audit = {"candidate_version": "v001", "audit_version": "v001", "overall": "needs_fix",
             "findings_audit": [entry]}
    monkeypatch.setattr(lo, "_load_skill", lambda *a: "")
    monkeypatch.setattr(lo, "_update_meta", lambda *a, **k: {})
    monkeypatch.setattr(lo, "_get_grounded_ids", lambda *a: ["raw:1"])
    monkeypatch.setattr(lo, "_run_hermes", lambda *a, **k: None)
    monkeypatch.setattr(lo, "_load_or_recover_hermes_output", lambda *a, **k: audit)
    # Test the gate directly; schema validation has its separate suite.
    monkeypatch.setattr(lo, "_require_valid_artifact", lambda data, *a: data)
    out = lo.step_qdreamer1(tmp_path, candidate, packet, tmp_path)
    return json.loads(out.read_text(encoding="utf-8"))


@pytest.mark.parametrize("ptype", ["abstractive", "corrective", "extractive"])
def test_semantic_rejection_cannot_be_revived(tmp_path, monkeypatch, ptype):
    result = invoke_audit(tmp_path, monkeypatch, ptype=ptype)
    assert result["overall"] == "needs_fix"
    assert result["findings_audit"][0]["audit_status"] == "fail"


def test_model_cannot_forge_preserved_semantic_pass(tmp_path, monkeypatch):
    result = invoke_audit(tmp_path, monkeypatch, ptype="extractive", claimed="pass", evidence="source content")
    assert result["overall"] == "needs_fix"
    assert result["findings_audit"][0]["semantic_audit_status"] == "fail"


def test_boolean_index_does_not_count_as_audit_coverage(tmp_path, monkeypatch):
    result = invoke_audit(tmp_path, monkeypatch, semantic="pass", index=False, evidence="source content")
    assert result["overall"] == "needs_fix"
    assert result["terminal_reason"] == "incomplete_findings_audit"


def test_nested_source_with_alternate_id_is_checked(tmp_path, monkeypatch):
    result = invoke_audit(tmp_path, monkeypatch, ptype="extractive", semantic="pass",
                          raw={"raw_turns": [{"_id": 1, "content": {"text": "verified source content"}}]},
                          evidence="verified source content")
    assert result["overall"] == "pass"


def test_no_source_text_is_not_evidence_of_truth(tmp_path, monkeypatch):
    result = invoke_audit(tmp_path, monkeypatch, ptype="extractive", semantic="pass",
                          raw={"raw_turns": [{"id": 1}]}, evidence="invented fact")
    assert result["overall"] == "needs_fix"


def test_loop_cancellation_stops_before_model_dispatch(tmp_path, monkeypatch):
    (tmp_path / "raw_packet.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(lo, "step_qremer", lambda *a: pytest.fail("dispatch after lease lost"))
    result = lo.loop_until_clean(tmp_path, tmp_path, should_abort=lambda: True)
    assert result["status"] == "stopped"
    assert result["stopped_reason"] == "lease_lost"


def test_receipt_failure_after_publish_is_not_rolled_back(tmp_path, monkeypatch):
    lm = MagicMock()
    lm.acquire.return_value = lm.renew.return_value = lm.release.return_value = True
    with ExitStack() as stack:
        for item in _kick_happy_patches(tmp_path, lm):
            stack.enter_context(item)
        stack.enter_context(patch.object(kick.queue_builder, "build_queue_items", return_value=[{"queue_id": "q1"}]))
        real_publish = kick.queue_builder.publish_staged_queue
        def publish(*args):
            path = real_publish(*args)
            # Fail the receipt write only after the canonical queue exists.
            monkeypatch.setattr(kick.os, "fsync", lambda *a: (_ for _ in ()).throw(OSError("receipt disk full")))
            return path
        stack.enter_context(patch.object(kick.queue_builder, "publish_staged_queue", side_effect=publish))
        result = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(tmp_path / "queue"))
    assert result.get("ok") is False
    assert result.get("published") is True
    assert result.get("receipt_pending") is True
    assert Path(result["queue_path"]).exists()
    lm.rollback_pending.assert_not_called()


def test_processed_jsonl_scalar_does_not_crash_skip_scan(tmp_path):
    lm = MagicMock()
    lm.acquire.return_value = lm.renew.return_value = lm.release.return_value = True
    with ExitStack() as stack:
        for item in _kick_happy_patches(tmp_path, lm):
            stack.enter_context(item)
        stack.enter_context(patch.object(kick.queue_builder, "build_queue_items", return_value=[{"queue_id": "q1"}]))
        (tmp_path / "ledger" / "processed_clusters.jsonl").write_text('null\n[]\n42\n', encoding="utf-8")
        result = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(tmp_path / "queue"))
    assert result.get("ok") is True


def test_adjudication_is_covered_by_lease_heartbeat(tmp_path):
    lm = MagicMock()
    lm.acquire.return_value = lm.renew.return_value = lm.release.return_value = True
    # Observe the real thread object without starting any model or network.
    observed = []
    import threading
    real_thread = threading.Thread
    def new_thread(*a, **k):
        thread = real_thread(*a, **k)
        observed.append(thread)
        return thread
    with ExitStack() as stack:
        for item in _kick_happy_patches(tmp_path, lm):
            stack.enter_context(item)
        stack.enter_context(patch.object(kick.queue_builder, "build_queue_items", return_value=[{"queue_id": "q1"}]))
        stack.enter_context(patch.object(kick.threading, "Thread", side_effect=new_thread))
        def adjudicate(*a, **k):
            assert observed and observed[0].is_alive()
            return {"ok": True, "hallucination_risk": "low", "approved_candidates": [{"id": 1}]}
        stack.enter_context(patch.object(kick.adjudication_client, "adjudicate", side_effect=adjudicate))
        result = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(tmp_path / "queue"))
    assert result.get("ok") is True
    assert not observed[0].is_alive()


@pytest.mark.parametrize("cid", ["../outside", "..\\outside", "C:stream", "/absolute", "", "a/b"])
def test_queue_identifier_cannot_escape_directory(tmp_path, cid):
    with pytest.raises(ValueError):
        queue_builder.write_queue_staging([{"queue_id": "1"}], str(tmp_path / "queue"), cid)
    assert not (tmp_path / "outside.queue.jsonl").exists()


def test_publish_race_never_replaces_other_queue(tmp_path, monkeypatch):
    queue = tmp_path / "queue"
    stage = queue_builder.write_queue_staging([{"queue_id": "ours"}], str(queue), "c1")
    dest = queue / "c1.queue.jsonl"
    original_exists = Path.exists
    def exists(path):
        if path == dest and not original_exists(dest):
            dest.write_text('{"queue_id":"other"}\n', encoding="utf-8")
            return False
        return original_exists(path)
    monkeypatch.setattr(Path, "exists", exists)
    # Creation occurs at the final publication syscall as well, so both the
    # check-then-replace and exclusive-link implementation face the same race.
    original_link = queue_builder.os.link
    def link(source, target, *a, **k):
        if not original_exists(dest):
            dest.write_text('{"queue_id":"other"}\n', encoding="utf-8")
        return original_link(source, target, *a, **k)
    monkeypatch.setattr(queue_builder.os, "link", link)
    with pytest.raises(FileExistsError):
        queue_builder.publish_staged_queue(stage, str(queue), "c1")
    assert json.loads(dest.read_text(encoding="utf-8"))["queue_id"] == "other"


def test_preview_preserves_server_rejection(tmp_path, monkeypatch):
    import io
    monkeypatch.setattr(queue_builder.request, "urlopen", lambda *a, **k: io.BytesIO(b'{"ok":false,"error":"invalid"}'))
    result = queue_builder.preview([])
    assert result["ok"] is False


def test_two_process_queue_publish_has_one_complete_winner_on_d_ntfs():
    import ctypes
    import subprocess
    import sys
    import tempfile
    import time
    root = Path(__file__).resolve().parents[1]
    # Portable: the race needs an NTFS volume (atomic os.link within one dir),
    # not a specific drive letter. Skip cleanly when not on Windows/NTFS instead
    # of hard-asserting drive D:, which fails on any clone/CI on another drive.
    if sys.platform != "win32":
        pytest.skip("NTFS two-process queue race is Windows-only")
    filesystem = ctypes.create_unicode_buffer(32)
    if not ctypes.windll.kernel32.GetVolumeInformationW(root.anchor, None, 0, None, None, None, filesystem, len(filesystem)):
        pytest.skip("cannot query filesystem for %s" % (root.anchor,))
    if filesystem.value.upper() != "NTFS":
        pytest.skip("requires NTFS, got %s" % (filesystem.value,))
    scratch = root / ".orchestrator_cache" / "ntfs_lease_race"
    scratch.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="queue-recipe-b-", dir=scratch))
    script = work / "queue_racer.py"
    script.write_text("import json, sys, time\nfrom pathlib import Path\nsys.path.insert(0, sys.argv[1])\nfrom queue_builder import write_queue_staging, publish_staged_queue\nwork=Path(sys.argv[2]); owner=sys.argv[3]\nitems=[{'queue_id':owner+'-'+str(i),'payload':{'text':owner*100}} for i in range(30)]\nstage=write_queue_staging(items,str(work),'cluster',run_id=owner)\n(work/(owner+'.ready')).write_text(stage,encoding='utf-8')\ndeadline=time.monotonic()+20\nwhile not (work/'go').exists():\n    if time.monotonic()>deadline: raise TimeoutError('barrier deadline')\n    time.sleep(.01)\ntry:\n    publish_staged_queue(stage,str(work),'cluster')\n    result='won'\nexcept FileExistsError:\n    result='lost'\nprint(json.dumps({'owner':owner,'result':result}),flush=True)\n", encoding="utf-8")
    procs = [subprocess.Popen([sys.executable, str(script), str(root / "qsleep" / "controller"), str(work), owner],
             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
             creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
             for owner in ("ownerA", "ownerB")]
    deadline = time.monotonic() + 15
    while not all((work / (owner + ".ready")).exists() for owner in ("ownerA", "ownerB")) and time.monotonic() < deadline:
        time.sleep(.02)
    ready = all((work / (owner + ".ready")).exists() for owner in ("ownerA", "ownerB"))
    (work / "go").write_text("publish", encoding="utf-8")
    outcomes = []
    for proc in procs:
        out, err = proc.communicate(timeout=25)
        assert proc.returncode == 0, (out, err)
        outcomes.append(json.loads(out))
    assert ready, "both processes must reach the publication barrier"
    assert sorted(r["result"] for r in outcomes) == ["lost", "won"], outcomes
    winner = next(r["owner"] for r in outcomes if r["result"] == "won")
    records = [json.loads(line) for line in (work / "cluster.queue.jsonl").read_text(encoding="utf-8").splitlines()]
    assert records == [{"queue_id":winner+"-"+str(i),"payload":{"text":winner*100}} for i in range(30)]
    loser = next(r["owner"] for r in outcomes if r["result"] == "lost")
    loser_stage = Path((work / (loser + ".ready")).read_text(encoding="utf-8"))
    assert loser_stage.exists()
    assert not list(work.glob("*.tmp"))
    print("NTFS_QUEUE_RACE_EVIDENCE=" + str(work))
