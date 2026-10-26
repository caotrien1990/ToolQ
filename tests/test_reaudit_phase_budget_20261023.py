"""WHY: waiting and running share one phase wall; reserving the whole wall starves the last phase."""
from test_qnight_writer_admission import runner  # noqa: F401

BUSY = '{"ok":false,"skipped":"job_running:folder_watcher"}'


def test_last_phase_can_wait_then_run_with_remainder(runner, monkeypatch):
    caps = []
    def watchdog(*a, **kw):
        caps.append(kw["hard_cap_sec"])
        return BUSY if len(caps) == 1 else '{"ok":true}'
    monkeypatch.setattr(runner, "_run_with_watchdog", watchdog)
    out, retries, _ = runner._run_phase_with_retry(["fixture"], "metadata", "p1_metadata",
        lambda _: None, hard_cap_sec=100, budget_left_cb=lambda: 100 - runner.test_clock[0])
    assert runner._normalize_phase_result(out)["ok"] and retries == 1
    assert caps == [100, 95], "five seconds waiting must consume the same phase wall"


def test_pass_remaining_caps_initial_child(runner, monkeypatch):
    caps = []
    monkeypatch.setattr(runner, "_run_with_watchdog",
        lambda *a, **kw: caps.append(kw["hard_cap_sec"]) or '{"ok":true}')
    runner._run_phase_with_retry(["fixture"], "metadata", "p1_metadata",
        lambda _: None, hard_cap_sec=100, budget_left_cb=lambda: 20)
    assert caps == [20], "the first child must not overrun a nearly finished pass"


def test_child_runtime_and_wait_cannot_reset_phase_clock(runner, monkeypatch):
    caps = []
    def watchdog(*a, **kw):
        caps.append(kw["hard_cap_sec"])
        runner.test_clock[0] += 7
        return BUSY
    monkeypatch.setattr(runner, "_run_with_watchdog", watchdog)
    monkeypatch.setattr(runner, "_qc_other_job_running", lambda *a, **kw: "folder_watcher")
    out, _, _ = runner._run_phase_with_retry(["fixture"], "metadata", "p1_metadata",
        lambda _: None, hard_cap_sec=10, budget_left_cb=lambda:1000)
    assert out["deferred"] and runner.test_clock[0] <= 10
    assert caps == [10]


def test_small_remaining_budget_reaches_child_without_sixty_second_floor(runner, monkeypatch):
    captured = []
    runner.time.time = lambda: 1700000000.
    def spawn(*a, **kw):
        captured.append(kw["env"])
        raise OSError("fixture: no child launched")
    monkeypatch.setattr(runner, "_spawn_bounded", spawn)
    runner._run_with_watchdog(["fixture"], "metadata", ".", hard_cap_sec=20)
    assert 0 < float(captured[0]["QNIGHT_PHASE_MAX_SEC"]) < 20
