"""Shutdown must keep admission closed until its heartbeat is proven stopped."""
from contextlib import ExitStack
from unittest.mock import MagicMock, patch
import pytest
from test_dra0203_ownership import kick, _kick_happy_patches


@pytest.mark.parametrize("failure", [False, True])
@pytest.mark.parametrize("shutdown", ["stopped", "timeout", "join_error", "start_error"])
def test_shutdown_precedes_lock_release(tmp_path, failure, shutdown):
    events = []
    lm = MagicMock()
    lm.acquire.return_value = lm.renew.return_value = lm.release.return_value = True

    class Beat:
        def start(self):
            events.append("start")
            if shutdown == "start_error":
                raise RuntimeError("start failed")
        def join(self, timeout):
            events.append("join")
            assert timeout == 1.0
            if shutdown == "start_error":
                pytest.fail("join before successful start")
            if shutdown == "join_error":
                raise RuntimeError("join failed")
        def is_alive(self):
            events.append("alive")
            return shutdown in {"timeout", "join_error"}

    with ExitStack() as stack:
        for item in _kick_happy_patches(tmp_path, lm):
            stack.enter_context(item)
        stack.enter_context(patch.object(kick.threading, "Thread", return_value=Beat()))
        stack.enter_context(patch.object(kick.queue_builder, "build_queue_items", return_value=[{"queue_id":"q1"}]))
        if failure:
            stack.enter_context(patch.object(kick.adjudication_client, "adjudicate", side_effect=RuntimeError("adjudication failed")))
        stack.enter_context(patch.object(kick.qsleep_core, "remove_lock", side_effect=lambda *a: events.append("remove")))
        result = kick.run_one_cluster("test", str(tmp_path), str(tmp_path), str(tmp_path / "queue"))
    if shutdown in {"timeout", "join_error"}:
        assert "remove" not in events
        assert result["ok"] is False
        assert result.get("heartbeat_shutdown_error")
        if failure:
            assert result["error"] == "adjudication failed"
        else:
            assert result["published"] is True
            assert result["queue_path"]
    elif shutdown == "start_error":
        assert result["ok"] is False
        assert result["error"] == "start failed"
        assert "join" not in events
        assert events[-1] == "remove"
    else:
        assert events[-1] == "remove"
        assert events.index("join") < events.index("alive") < events.index("remove")
        assert result["ok"] is not failure
