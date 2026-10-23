"""Operational output is not knowledge; documents describing logs still are."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

import clm_folder_watcher as watcher
import clm_librarian_distill as distill


def turn(path, body, source_type="file"):
    return distill.RawTurn(1, "folder_watcher", "watch-one", "ToolQ", str(path),
                           1, 2, "2026-10-11", body, "", source_type)


@pytest.mark.parametrize("route", ["legacy", "contract"])
def test_direct_ingest_cannot_bypass_operational_root(monkeypatch, tmp_path, route):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    monkeypatch.setenv("CLM_INPUT_CONTRACT", "1" if route == "contract" else "0")
    from clm_lib import input_contract, input_pipeline
    monkeypatch.setattr(input_contract, "contract_enabled", lambda: route == "contract")
    monkeypatch.setattr(input_pipeline, "submit", lambda *a, **k: pytest.fail("runtime file reached queue"))
    conn = SimpleNamespace(execute=lambda *a, **k: pytest.fail("runtime file reached raw_turns"))
    result = watcher.ingest_file(conn, str(tmp_path / "qsleep/ledger/rerank.log"),
                                 "Z1", None, "ToolQ",
                                 content="The process has finished its current phase successfully.")
    assert result == 0


@pytest.mark.parametrize("path", ["qsleep/ledger/state.jsonl", "logs/worker.log", "qsleep/queue/raw.txt"])
def test_distill_blocks_operational_provenance_even_when_prose(tmp_path, monkeypatch, path):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path))
    item = turn(tmp_path / path, "The process has finished its current phase successfully.")
    assert distill._turn_is_code_dump(item)[0]
    assert distill.distill_turn(item, 3) == [], "WHY: direct callers must not bypass the gate"


@pytest.mark.parametrize("body", [
    "[20:01:02] failed pass #14; retry after 3600s\n[20:03:02] deferred(backoff)",
    '{"timestamp":"2026-10-10T20:01:02","level":"INFO","message":"the scan has finished"}\n'
    '{"timestamp":"2026-10-10T20:03:02","level":"INFO","message":"the scan has finished"}',
])
def test_operational_content_not_promoted_through_main_or_fallback(tmp_path, body):
    item = turn(tmp_path / "import/session-copy.txt", body)
    assert distill._turn_is_code_dump(item)[0]
    assert distill.distill_turn(item, 3) == []


@pytest.mark.parametrize("path,body", [
    ("docs/logging.md", "# Logging design\nThe retry budget must be bounded to preserve interactive latency."),
    ("logs/design.txt", "A retry must release its database transaction before waiting for the next attempt."),
    ("notes.txt", "Use bounded retries because readers need predictable latency and writers must release transactions."),
])
def test_legitimate_documents_keep_points(tmp_path, path, body):
    item = turn(tmp_path / path, body)
    assert not distill._turn_is_code_dump(item)[0]
    assert distill.distill_turn(item, 3)


def test_session_discussion_of_logs_is_not_a_file_dump(tmp_path):
    item = replace(turn(tmp_path / "chat.jsonl", ""), source_type="session",
                   assistant_response="The log shows a retry loop. We should cap attempts and release the transaction.")
    assert not distill._turn_is_code_dump(item)[0]
    assert distill.distill_turn(item, 3)


def test_external_home_is_filtered_at_inventory_boundary(tmp_path, monkeypatch):
    monkeypatch.setenv("CLAUDE_MEM_HOME", str(tmp_path / "home"))
    assert watcher._is_self_log(str(tmp_path / "home/qsleep/ledger"))
    assert not watcher._is_self_log(str(tmp_path / "home2/qsleep/ledger"))
    assert not watcher._is_self_log(str(tmp_path / "home/docs"))


def test_log_examples_in_documentation_are_not_an_event_stream(tmp_path):
    from clm_lib.ingest_content_policy import operational_file_reason
    body = "# Retry policy\nA bounded retry releases the writer before sleeping.\n"
    body += "[20:01:02] failed pass #14; retry after 3600s\n"
    body += "This example explains why backoff is necessary for interactive requests."
    assert operational_file_reason(str(tmp_path / "docs/retry.md"), body) is None
