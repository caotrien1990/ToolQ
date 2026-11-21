"""WHY: a failed group needs producer evidence; text alone cannot identify a timeout."""
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from importlib import import_module

import pytest

from test_ws2_distill_pending import runner, compact, kick, loop, adjudication, _qsleep_pass  # noqa: F401


def test_new_ledger_row_has_workflow_attribution_without_guessing_endpoint(runner, tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "_RUN_ID", "qnight-fixture")
    path = tmp_path / "failed.jsonl"
    runner._defer_group(path, [7], "HTTP_REQUEST_DEADLINE", kind="recoverable")
    record = json.loads(path.read_text())
    assert record["run_id"] == "qnight-fixture"
    assert record["stage"] == "qsleep.cluster"
    assert record["endpoint"] is None and record["request_id"] is None


def test_failed_ledger_append_is_loud(runner, tmp_path):
    # A missing directory must not turn a lost record into a successful deferral.
    with pytest.raises(RuntimeError, match="FAILED_GROUP_LEDGER_WRITE"):
        runner._defer_group(tmp_path / "absent" / "failed.jsonl", [7], "no_converge")


@pytest.mark.parametrize("outcome", [
    {"ok": False, "error": "HTTP_REQUEST_DEADLINE", "retry_kind": "recoverable"},
    {"bail": "no_converge"},
    {"ok": True, "approved": 0},
])
def test_runner_injects_provenance_for_every_defer_branch(runner, monkeypatch, tmp_path, outcome):
    monkeypatch.setattr(runner, "_RUN_ID", "night-real-owner")
    outcome["provenance"] = {"stage": "adjudication", "endpoint": "http://127.0.0.1:8082/librarian_adjudication",
                             "request_id": "wire1", "request_attempt": 2, "run_id": "wrong-child-id"}
    _, _, _, records = _qsleep_pass(runner, monkeypatch, tmp_path, [outcome])
    assert len(records) == 1
    row = records[0]
    assert row["run_id"] == "night-real-owner"
    assert row["stage"] == "adjudication" and row["endpoint"].endswith("/librarian_adjudication")
    assert row["request_id"] == "wire1" and row["request_attempt"] == 2
    assert row["attempt_id"] and row["attempt_count"] == 1


def test_nested_failure_and_successful_loop_decision_are_distinct(kick, monkeypatch):
    trace = import_module("qsleep_attempt_trace")
    monkeypatch.setenv("QSLEEP_WORKFLOW_RUN_ID", "night")
    monkeypatch.setenv("QSLEEP_ATTEMPT_ID", "group1")

    @trace.trace_stage("model", endpoint=lambda a: a["url"])
    def model(url):
        headers = trace.trace_headers(attempt=2)
        assert headers["X-QSleep-Attempt-ID"] == "group1"
        raise TimeoutError("HTTP_REQUEST_DEADLINE")

    @trace.trace_stage("model_loop")
    def loop():
        try:
            model("https://user:secret@host.test/v1/chat?api_key=secret#fragment")
        except TimeoutError:
            return {"bail": "api_timeout"}

    @trace.attempt_scope
    def run():
        return loop()

    result = run()["provenance"]
    assert result["stage"] == "model" and result["request_attempt"] == 2
    assert result["endpoint"] == "https://host.test/v1/chat" and result["request_id"]
    assert "secret" not in json.dumps(result)

    @trace.trace_stage("model_loop", failed_result=lambda result: bool(result.get("bail")))
    def decided():
        return {"bail": "no_converge"}

    @trace.attempt_scope
    def run_decision():
        return decided()

    decision = run_decision()["provenance"]
    assert decision["stage"] == "model_loop" and decision["endpoint"] is None
    assert decision["request_id"] is None  # no stale failed HTTP from the prior attempt


def test_framework_context_is_thread_local(kick):
    trace = import_module("qsleep_attempt_trace")

    @trace.trace_stage(lambda args: args["name"], failed_result=lambda result: bool(result.get("error")))
    def step(name):
        return {"error": "fixture"}

    @trace.attempt_scope
    def run(name):
        return step(name)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, ["phase-a", "phase-b"]))
    assert [r["provenance"]["stage"] for r in results] == ["phase-a", "phase-b"]
    assert results[0]["provenance"]["attempt_id"] != results[1]["provenance"]["attempt_id"]


def test_compactor_preserves_attribution_on_slim_keep_and_archive(compact, monkeypatch, tmp_path):
    ledger = tmp_path / "failed.jsonl"
    archive = tmp_path / "archive"
    context = {"run_id": "night", "stage": "model_loop", "endpoint": None,
               "attempt_id": "group", "request_id": None}
    records = [
        {**context, "raw_ids": [1, 2], "reason": "no_converge", "failed_at": 10, "next_retry_at": 100},
        {**context, "raw_ids": [3], "reason": "no_converge", "failed_at": 10, "next_retry_at": 100},
        {**context, "raw_ids": [99], "reason": "no_converge", "failed_at": 10, "next_retry_at": 100},
    ]
    ledger.write_text("".join(json.dumps(r)+"\n" for r in records), encoding="utf-8")
    monkeypatch.setattr(compact, "ARCHIVE_DIR", archive)
    monkeypatch.setattr(compact, "_load_db_state", lambda _: ({1, 2, 3}, set(), {2}))
    monkeypatch.setattr(compact.sys, "argv", ["compact", "--apply", "--ledger", str(ledger), "--db", str(tmp_path/"fixture.db")])
    compact.main()
    kept = [json.loads(line) for line in ledger.read_text().splitlines()]
    saved = [json.loads(line) for p in archive.glob("*.jsonl") for line in p.read_text().splitlines()]
    assert [r["raw_ids"] for r in kept] == [[1], [3]]
    assert [r["raw_ids"] for r in saved] == [[99]]
    assert all(all(r[k] == v for k, v in context.items()) for r in kept + saved)


def test_real_cluster_client_reports_the_wire_request(kick, monkeypatch):
    from importlib import import_module
    # Controller bootstrap owns this bare module name; use the same loaded seam.
    _http_deadline = import_module("_http_deadline")
    trace = import_module("qsleep_attempt_trace")
    seen = []

    def fail(request, deadline):
        seen.append(dict((k.lower(), v) for k, v in request.header_items()))
        raise TimeoutError("HTTP_REQUEST_DEADLINE")

    monkeypatch.setattr(_http_deadline, "urlopen_deadline", fail)

    @trace.attempt_scope
    def run():
        try:
            kick.cluster_runner.call_machine_cluster_report("fixture", url="https://cluster.test/machine_cluster_report")
        except TimeoutError:
            return {"error": "HTTP_REQUEST_DEADLINE"}
        pytest.fail("fixture must fail before a network call")

    result = run()["provenance"]
    assert result["stage"] == "cluster_report"
    assert result["endpoint"] == "https://cluster.test/machine_cluster_report"
    assert result["request_id"] == seen[0]["x-request-id"]
    assert result["attempt_id"] == seen[0]["x-qsleep-attempt-id"]
    assert result["request_attempt"] == 1


def test_real_model_client_records_final_retry_not_group_retry(loop, monkeypatch, tmp_path: Path):
    from importlib import import_module
    _http_deadline = import_module("_http_deadline")
    trace = import_module("qsleep_attempt_trace")
    seen = []

    def fail(request, deadline):
        seen.append(dict((k.lower(), v) for k, v in request.header_items()))
        raise TimeoutError("HTTP_REQUEST_DEADLINE")

    monkeypatch.setenv("QSLEEP_API_ATTEMPTS", "2")
    monkeypatch.setenv("QSLEEP_MODEL_URL", "https://model.test/v1/chat/completions")
    monkeypatch.setattr(_http_deadline, "urlopen_deadline", fail)
    monkeypatch.setattr(loop, "_extract_task_from_prompt", lambda _: {})
    monkeypatch.setattr(loop, "_api_prompt_with_context", lambda *args: "fixture")
    monkeypatch.setattr(loop, "_log_event", lambda *args, **kwargs: None)
    monkeypatch.setattr(loop.time, "sleep", lambda _: None)

    @trace.attempt_scope
    def run():
        try:
            loop._run_api_model("fixture", tmp_path, 60, "qdreamer1")
        except TimeoutError:
            return {"error": "HTTP_REQUEST_DEADLINE"}
        pytest.fail("fixture must fail before a network call")

    result = run()["provenance"]
    assert result["stage"] == "model.qdreamer1"
    assert result["endpoint"] == "https://model.test/v1/chat/completions"
    assert result["request_attempt"] == len(seen) == 2
    assert result["request_id"] == seen[1]["x-request-id"] != seen[0]["x-request-id"]


def test_adjudication_caught_transport_error_keeps_wire_identity(adjudication, monkeypatch):
    trace = import_module("qsleep_attempt_trace")
    seen = []

    class Connection:
        sock = None

        def request(self, method, path, *, body, headers):
            seen.append(headers)
            raise TimeoutError("HTTP_REQUEST_DEADLINE")

        def close(self):
            pass

    monkeypatch.setattr(adjudication, "_KA_POOL", {})
    monkeypatch.setattr(adjudication, "HTTPConnection", lambda *args, **kwargs: Connection())

    @trace.attempt_scope
    def run():
        return adjudication.adjudicate({}, {}, base_url="http://127.0.0.1:65531")

    result = run()
    assert result["ok"] is False
    context = result["provenance"]
    assert context["stage"] == "adjudication"
    assert context["endpoint"] == "http://127.0.0.1:65531/librarian_adjudication"
    assert context["request_id"] == seen[0]["X-Request-ID"]


def test_successful_rpc_does_not_get_blamed_for_later_uninstrumented_failure(kick):
    trace = import_module("qsleep_attempt_trace")

    @trace.trace_stage("adjudication", endpoint="http://fixture.test/adjudication",
                       failed_result=lambda result: result.get("ok") is not True)
    def rpc():
        trace.trace_headers()
        return {"ok": True}

    @trace.attempt_scope
    def run():
        rpc()
        return {"error": "queue_publish_failed"}

    context = run()["provenance"]
    assert context["stage"] == "qsleep.cluster"
    assert context["endpoint"] is None and context["request_id"] is None
