"""WHY: losing an HTTP response must never authorize replaying a mutation."""
from __future__ import annotations

import importlib
import sqlite3
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
KEY = "ck_0123456789abcdef0123456789abcdef"


@pytest.fixture
def outcomes(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "bin"))
    module = importlib.import_module("clm_lib.review_outcomes")
    return module, module.OutcomeStore(tmp_path)


def success():
    return {"ok": True, "result": "review_ingest", "ingested": 1,
            "committed_batches": 1}


def test_response_lost_then_both_handles_return_same_durable_outcome(outcomes):
    module, store = outcomes
    reply = module.execute_ingest(store, KEY, {"queue_dir": "fixture"}, success)
    # Discard the POST response as a disconnected client would.
    reopened = module.OutcomeStore(store.home)
    by_key = reopened.get(client_key=KEY)
    by_id = reopened.get(defer_id=reply["defer_id"])
    assert by_key == by_id
    assert by_key["state"] == "commit" and by_key["outcome"]["ingested"] == 1


def test_replay_never_runs_new_queue_work(outcomes):
    module, store = outcomes
    module.execute_ingest(store, KEY, {"queue_dir": "fixture"}, success)
    def forbidden():
        pytest.fail("same intent cannot execute again even if queue contents changed")
    replay = module.execute_ingest(store, KEY, {"queue_dir": "fixture"}, forbidden)
    assert replay["replayed"] and replay["state"] == "commit"


def test_same_key_different_request_rejected_before_callback(outcomes):
    module, store = outcomes
    module.execute_ingest(store, KEY, {"queue_dir": "one"}, success)
    reply = module.execute_ingest(store, KEY, {"queue_dir": "two"}, lambda: pytest.fail("collision"))
    assert reply["_http_status"] == 409
    assert reply["error_name"] == "KEY_REUSE_MISMATCH"


def test_concurrent_duplicate_is_pending_not_second_mutation(outcomes):
    module, store = outcomes
    entered, release = threading.Event(), threading.Event()
    replies = []
    def callback():
        entered.set()
        assert release.wait(5)
        return success()
    worker = threading.Thread(target=lambda: replies.append(
        module.execute_ingest(store, KEY, {"queue_dir": "fixture"}, callback)))
    worker.start()
    try:
        assert entered.wait(5)
        duplicate = module.execute_ingest(store, KEY, {"queue_dir": "fixture"},
                                          lambda: pytest.fail("duplicate executed"))
        assert duplicate["_http_status"] == 409
        assert duplicate["state"] == "pending"
        assert duplicate["retry_after_s"] == 2
    finally:
        release.set()
        worker.join(5)
    assert not worker.is_alive()
    assert duplicate["defer_id"] == replies[0]["defer_id"]


def test_expired_key_is_tombstone_not_permission_to_reexecute(outcomes, monkeypatch):
    module, store = outcomes
    monkeypatch.setattr(module, "_utc_now", lambda: 1000.)
    module.execute_ingest(store, KEY, {}, success)
    monkeypatch.setattr(module, "_utc_now", lambda: 1000. + module.RETENTION_S)
    reply = module.execute_ingest(store, KEY, {}, lambda: pytest.fail("expired replay"))
    assert reply["_http_status"] == 410
    assert store.get(client_key=KEY)["_http_status"] == 410


def test_unknown_and_namespace_validation_do_not_create_database(outcomes):
    _, store = outcomes
    assert store.get(client_key=KEY)["_http_status"] == 404
    assert store.get(defer_id=KEY)["_http_status"] == 400
    assert store.get(client_key=KEY, defer_id="di_" + "a" * 32)["_http_status"] == 400
    assert not store.database.exists()


def test_dead_or_reused_pid_is_indeterminate_without_auto_retry(outcomes, monkeypatch):
    module, store = outcomes
    monkeypatch.setattr(module, "_owner_identity", lambda: (123, 456.))
    row, fresh = store.reserve(KEY, {})
    assert fresh
    monkeypatch.setattr(module, "_owner_alive", lambda pid, born: False)
    observed = store.get(defer_id=row["defer_id"])
    assert observed["state"] == "indeterminate"
    assert observed["error_name"] == "OUTCOME_OWNER_LOST"
    reply = module.execute_ingest(store, KEY, {}, lambda: pytest.fail("unknown commit"))
    assert reply["state"] == "indeterminate"


def test_store_unavailable_never_starts_mutation(outcomes, monkeypatch):
    module, store = outcomes
    def unavailable(*args):
        raise sqlite3.OperationalError("fixture busy")
    monkeypatch.setattr(store, "reserve", unavailable)
    reply = module.execute_ingest(store, KEY, {}, lambda: pytest.fail("no durable receipt"))
    assert reply["error_name"] == "OUTCOME_STORE_UNAVAILABLE"
    assert not reply["retryable"]


@pytest.mark.parametrize("result,state", [
    ({"ok": False, "deferred": True, "incomplete": True, "committed_batches": 0}, "rollback"),
    ({"ok": False, "deferred": True, "incomplete": True, "committed_batches": 1}, "commit"),
    ({"ok": False, "outcome_uncertain": True, "committed_batches": 0}, "indeterminate"),
    ({"ok": True, "committed_batches": 0}, "commit"),
])
def test_partial_commit_is_not_mislabeled_rollback(outcomes, result, state):
    module, store = outcomes
    reply = module.execute_ingest(store, KEY, {}, lambda: result)
    assert reply["state"] == state
    assert reply["retryable"] is False
    assert store.get(client_key=KEY)["state"] == state


def test_unexpected_callback_exception_is_durable_indeterminate(outcomes):
    module, store = outcomes
    def fail():
        raise RuntimeError("after commit unknown")
    reply = module.execute_ingest(store, KEY, {}, fail)
    assert reply["state"] == "indeterminate"
    assert store.get(client_key=KEY)["state"] == "indeterminate"


def test_terminal_persistence_failure_never_reports_clean_rollback(outcomes, monkeypatch):
    module, store = outcomes
    def fail(*args):
        raise sqlite3.OperationalError("disk unavailable after mutation")
    monkeypatch.setattr(store, "finish", fail)
    reply = module.execute_ingest(store, KEY, {}, success)
    assert reply["state"] == "indeterminate"
    assert reply["error_name"] == "OUTCOME_PERSIST_FAILED"
    assert reply["defer_id"].startswith("di_")
    assert store.get(client_key=KEY)["state"] == "indeterminate"


def test_server_handle_without_client_key_is_explicitly_not_disconnect_safe(outcomes):
    module, store = outcomes
    reply = module.execute_ingest(store, None, {}, success)
    assert reply["defer_id"].startswith("di_")
    assert reply["disconnect_recovery"] == "defer_id_only_if_received"


def test_thread_abort_releases_pending_ownership(outcomes):
    module, store = outcomes
    def abort():
        raise SystemExit("request thread aborted")
    with pytest.raises(SystemExit):
        module.execute_ingest(store, KEY, {}, abort)
    assert store.get(client_key=KEY)["state"] == "indeterminate"


def test_reservation_close_failure_does_not_leave_live_pending(outcomes, monkeypatch):
    module, store = outcomes
    original = module.connect_writer
    class CloseFailure:
        def __init__(self, conn):
            object.__setattr__(self, "conn", conn)
        def __getattr__(self, key):
            return getattr(self.conn, key)
        def __setattr__(self, key, value):
            setattr(self.conn, key, value)
        def close(self):
            self.conn.close()
            raise sqlite3.OperationalError("reserved receipt close failed")
    monkeypatch.setattr(module, "connect_writer", lambda *a, **k: CloseFailure(original(*a, **k)))
    reply = module.execute_ingest(store, KEY, {}, lambda: pytest.fail("reservation not acknowledged"))
    assert reply["error_name"] == "OUTCOME_STORE_UNAVAILABLE"
    assert store.get(client_key=KEY)["state"] == "indeterminate"
