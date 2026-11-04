"""WHY: frozen final labels and complete file bytes, not pool aliases or truncation, define evaluation."""
import hashlib
import json
from types import SimpleNamespace

import pytest

import clm_laya_v15_gold as gold


@pytest.fixture
def final_gold(tmp_path, monkeypatch):
    rows = [
        {"file_id":"V1","sha256":hashlib.sha256("keep\u2028full".encode()).hexdigest(),
         "pool":"D2","label":"SAVE","source":"agreed"},
        {"file_id":"V2","sha256":hashlib.sha256(b"trash").hexdigest(),
         "pool":"T2","label":"DECLINE","source":"adjudicated"},
    ]
    texts = ["keep\u2028full", "trash"]
    inputs = [{"set":"v2","file_id":row["file_id"],"pool":row["pool"],
               "gold_label":row["label"],"text":text,"text_sha256":row["sha256"]}
              for row,text in zip(rows,texts)]
    label_path, input_path = tmp_path/"gold_final_v2.jsonl", tmp_path/"infer_input_final.jsonl"
    label_path.write_text("".join(json.dumps(r,ensure_ascii=False)+"\n" for r in rows),encoding="utf-8")
    input_path.write_text("".join(json.dumps(r,ensure_ascii=False)+"\n" for r in inputs),encoding="utf-8")
    monkeypatch.setattr(gold,"GOLD_PINS",{"v2":hashlib.sha256(label_path.read_bytes()).hexdigest()},raising=False)
    monkeypatch.setattr(gold,"INPUT_SHA",hashlib.sha256(input_path.read_bytes()).hexdigest(),raising=False)
    return tmp_path, rows, inputs


def test_final_labels_include_agent_adjudication_and_all_text(final_gold):
    root, rows, _ = final_gold
    actual = list(gold.whole_files(root, "v2"))
    assert [r["label"] for r,_ in actual] == ["SAVE","DECLINE"]
    assert actual[0][1] == "keep\u2028full"
    assert actual[1][0]["source"] == "adjudicated"


def test_census_distinguishes_finite_t2_from_deployment_gate(final_gold):
    root, _, _ = final_gold
    census = gold.summarize(root, "v2")
    assert census["counts"] == {"SAVE":1,"DECLINE":1}
    assert census["binding_stratum"] == {"pool":"T2","decline_files":1,
                                         "minimum_for_population_estimate":200,"adequate_for_population_estimate":False}
    assert not census["sample_support_ready"]
    assert census["deployment_ready"] is False


def test_pinned_input_tampering_fails_before_loading_model(final_gold):
    root, _, _ = final_gold
    with (root/"infer_input_final.jsonl").open("a",encoding="utf-8") as stream:
        stream.write(" ")
    with pytest.raises(ValueError,match="PIN_MISMATCH"):
        list(gold.whole_files(root,"v2"))


@pytest.mark.parametrize("change",["label","text","missing","duplicate"])
def test_join_mismatch_is_loud_even_when_fixture_pin_is_valid(final_gold,monkeypatch,change):
    root, _, inputs = final_gold
    if change=="label":inputs[0]["gold_label"]="DECLINE"
    if change=="text":inputs[0]["text"]="wrong"
    if change=="missing":inputs.pop()
    if change=="duplicate":inputs.append(inputs[0])
    path=root/"infer_input_final.jsonl"
    path.write_text("".join(json.dumps(row)+"\n" for row in inputs),encoding="utf-8")
    monkeypatch.setattr(gold,"INPUT_SHA",hashlib.sha256(path.read_bytes()).hexdigest())
    with pytest.raises(ValueError):
        list(gold.whole_files(root,"v2"))


def test_measurement_runs_under_background_load_without_quiet_veto(final_gold,monkeypatch,capsys):
    root, _, _=final_gold
    configured=[]
    monkeypatch.setattr(gold,"configure_background",lambda:configured.append(True) or {"threads":2},raising=False)
    def obsolete():
        raise AssertionError("Background jobs cannot veto an offline measurement")
    monkeypatch.setattr(gold,"quiet_reason",obsolete,raising=False)
    class Proposer:
        def __init__(self,*args,**kwargs):
            assert kwargs.get("before_batch") is None
        def propose(self,text):
            return {"status":"KEEP","chunks":1,"predictions":[0],"authority":"proposer_only"}
    monkeypatch.setattr(gold,"PinnedV15",Proposer)
    assert gold.main(["--gold",str(root),"--evaluate"])==0
    assert configured==[True]
    output=[json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert output[-1]["coverage_complete"] and output[-1]["files"]==2


def test_background_resource_control_is_local_to_measurement(monkeypatch):
    actions=[]
    psutil=SimpleNamespace(BELOW_NORMAL_PRIORITY_CLASS=16384,Process=lambda:SimpleNamespace(nice=lambda p:actions.append(("priority",p))))
    torch=SimpleNamespace(set_num_threads=lambda n:actions.append(("threads",n)))
    monkeypatch.setattr(gold.importlib,"import_module",lambda name:{"psutil":psutil,"torch":torch}[name])
    result=gold.configure_background()
    assert ("threads",2) in actions
    assert any(k=="priority" for k,_ in actions)
    assert result["threads"]==2
