"""WHY: automatic Laya heartbeats are not knowledge, but user prose and incidents are."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

import clm_folder_watcher as watcher
import clm_librarian_distill as distill
from clm_lib import ingest_content_policy as policy

CASES = [
    ("gpu_train_watch.log", "[2026-10-13 22:38:29] khong co train nao chay - khong lam gi"),
    ("service_watchdog.log", "2026-10-15 08:08:02 ca 4 services song - khong lam gi"),
]


def turn(path, text, writer="A", source_type="file"):
    return distill.RawTurn(2865397, writer, "watch-76f13598bfd9", "ToolQ", str(path),
                          1, 2, "2026-10-16", text, "", source_type)


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setenv("CLM_CODE_DUMP_FILTER", "0")
    return tmp_path


@pytest.mark.parametrize("name,text", CASES)
def test_h5_existing_raw_turn_cannot_become_heartbeat_points(home, name, text):
    item = turn(home / "laya/data/logs" / name, text)
    assert distill.detect_subject(text) == "general-session-memory"
    assert distill._turn_is_code_dump(item) == (True, "operational_heartbeat")
    assert distill.distill_turn(item, 3) == []


@pytest.mark.parametrize("name,text", CASES)
@pytest.mark.parametrize("contract", [False, True])
@pytest.mark.parametrize("snapshot", [False, True])
def test_h5_watcher_drops_heartbeat_before_any_ingest(home, monkeypatch, name, text, contract, snapshot):
    from clm_lib import input_contract, input_pipeline
    monkeypatch.setattr(input_contract, "contract_enabled", lambda: contract)
    monkeypatch.setattr(watcher, "_read_file", lambda path: text)
    monkeypatch.setattr(input_pipeline, "submit", lambda *a, **k: pytest.fail("heartbeat queued"))
    conn = SimpleNamespace(execute=lambda *a, **k: pytest.fail("heartbeat written"))
    assert watcher.ingest_file(conn, str(home / "laya/data/logs" / name),
                               "Z1", None, "ToolQ", content=text if snapshot else None) == 0


@pytest.mark.parametrize("name,text", CASES)
def test_h5_mixed_incident_keeps_knowledge_without_heartbeat(home, name, text):
    incident = "A bounded retry releases the writer before sleeping to preserve interactive latency."
    body = text + "\n" + incident
    item = turn(home / "laya/data/logs" / name, body)
    assert not distill._turn_is_code_dump(item)[0]
    points = distill.distill_turn(item, 3)
    assert points
    assert all("khong lam gi" not in p.point for p in points)
    assert any("bounded retry" in p.point for p in points)


@pytest.mark.parametrize("change", ["writer", "session", "path", "sibling", "name", "subject", "quoted", "prose"])
def test_h5_provenance_and_exact_shape_are_required(home, change, monkeypatch):
    name, text = CASES[0]
    item = turn(home / "laya/data/logs" / name, text)
    if change == "writer":
        item = replace(item, writer="codex")
    elif change == "session":
        item = replace(item, source_type="session", user_prompt="", assistant_response=text)
    elif change == "path":
        item = replace(item, source_path=str(home / "docs" / name))
    elif change == "sibling":
        item = replace(item, source_path=str(home / "laya/data/logs2" / name))
    elif change == "name":
        item = replace(item, source_path=str(home / "laya/data/logs/design.md"))
    elif change == "subject":
        monkeypatch.setattr(distill, "detect_subject", lambda _: "human-design")
    elif change == "quoted":
        item = replace(item, user_prompt='The monitor printed "' + text + '" as an example.')
    elif change == "prose":
        item = replace(item, user_prompt="hom nay toi khong lam gi vi dang cho ket qua kiem thu")
    assert not distill._turn_is_code_dump(item)[0]
    assert distill.distill_turn(item, 3), "WHY: never remove human discussion by phrase alone"


def test_h5_filter_preserves_line_numbers_and_subject_boundary(home):
    name, text = CASES[0]
    path = str(home / "laya/data/logs" / name)
    body = text + "\r\nA meaningful incident needs investigation.\r\n"
    kept = policy.strip_operational_heartbeats(path, body, writer="A", subject="general-session-memory")
    assert kept == "\r\nA meaningful incident needs investigation.\r\n"
    assert policy.strip_operational_heartbeats(path, body, writer="A", subject="other") == body


@pytest.mark.parametrize("mixed", [False, True])
def test_h5_contract_normalize_applies_same_gate(home, monkeypatch, mixed):
    from clm_lib import input_pipeline, ingest_paths
    name, text = CASES[0]
    path = home / "laya/data/logs" / name
    path.parent.mkdir(parents=True)
    text += "\nA bounded retry releases the writer before sleeping." if mixed else ""
    path.write_text(text, encoding="utf-8")
    from contextlib import nullcontext
    monkeypatch.setattr(ingest_paths, "open_contained", lambda path: nullcontext())
    body = {"source_type": "file", "path": str(path), "zone": "Z1", "writer": "A"}
    if mixed:
        result = input_pipeline.normalize(body, snapshot=text.encode("utf-8"))
        assert "bounded retry" in result["content"]
        assert "khong lam gi" not in result["content"]
    else:
        with pytest.raises(ValueError, match="INPUT_OPERATIONAL_HEARTBEAT"):
            input_pipeline.normalize(body, snapshot=text.encode("utf-8"))
