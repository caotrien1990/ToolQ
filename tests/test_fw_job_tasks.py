"""FW v15 §2/§8: the four job tasks are created DISABLED, and --job reaches the FW.

WHY these tests exist: the plan's scheduling mechanism is a CLI flag, not an env
var (an env var is invisible in the Task Scheduler UI), and step 1 creates all
four tasks disabled while the monolith keeps running. Both halves are easy to
get silently wrong - a wrapper that drops -Job, or an installer that registers
an ENABLED task and starts double-writing the librarian DB. SE (claim:16) adds
the fourth task: the weekly --full-rescan reconciler, which is a MODE of Job 1
rather than a fifth job, so it needs its own wrapper and its own pins here.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "bin"
# §2 pins exactly THREE job selectors; SE adds a FOURTH TASK that reuses Job 1's
# selector in --full-rescan mode. JOBS is the FW enum, TASKS is the scheduler
# surface. Conflating the two is precisely how the weekly task got dropped.
JOBS = ("inventory", "processor", "purge")
TASKS = (
    {"job": "inventory", "name": "ClaudeMemLibrarianFWInventory",
     "wrapper": "clm_folder_watcher_job_inventory.ps1", "schedule": "repetition"},
    {"job": "processor", "name": "ClaudeMemLibrarianFWProcessor",
     "wrapper": "clm_folder_watcher_job_processor.ps1", "schedule": "repetition"},
    {"job": "purge", "name": "ClaudeMemLibrarianFWPurge",
     "wrapper": "clm_folder_watcher_job_purge.ps1", "schedule": "repetition"},
    {"job": "inventory", "name": "ClaudeMemLibrarianFWFullRescan",
     "wrapper": "clm_folder_watcher_job_inventory_rescan.ps1", "schedule": "weekly"},
)
TASK_NAMES = {t["name"] for t in TASKS}


def _powershell():
    exe = shutil.which("powershell")
    if exe is None:
        pytest.skip("Windows PowerShell required")
    return exe


def _run(args, env=None, timeout=120):
    return subprocess.run(args, capture_output=True, text=True, env=env, timeout=timeout)


def _json_objects(stdout):
    decoder = json.JSONDecoder()
    objs = []
    rest = stdout.lstrip()
    while rest:
        obj, end = decoder.raw_decode(rest)
        objs.append(obj)
        rest = rest[end:].lstrip()
    return objs


def _task_state_snapshot():
    """The scheduler's own view of the four task names, one PowerShell round-trip.

    WHY a snapshot instead of an "=ABSENT" count: this test's contract is that
    print-only has ZERO scheduler contact, and zero contact is a DIFFERENCE of
    nothing, not an absolute absence -- the machine moves through three rollout
    steps and the test must mean the same thing in all of them.

    The value is Settings.Enabled, not State: a task that is legitimately due can
    be mid-run between the two snapshots, so State would make this test race the
    schedule it refuses to depend on. Enabled cannot change by itself, and the
    pair (present?, enabled?) is exactly what an unauthorised register, delete,
    enable or disable would move.
    """
    query = "; ".join(
        "if (Get-ScheduledTask -TaskName '%s' -ErrorAction SilentlyContinue) "
        "{ '%s=' + (Get-ScheduledTask -TaskName '%s').Settings.Enabled } "
        "else { '%s=ABSENT' }" % (name, name, name, name) for name in sorted(TASK_NAMES))
    result = _run([_powershell(), "-NoProfile", "-Command", query])
    assert result.returncode == 0, result.stderr
    return sorted(line.strip() for line in result.stdout.splitlines() if line.strip())


def test_installer_print_only_creates_nothing_and_disables_every_task():
    # WHY: step 1 ships the definitions, not the enablement. Print-only must
    # have ZERO scheduler contact, and every definition must be disabled.
    # SE: the surface is FOUR tasks over THREE jobs, so the assertion is on the
    # task list, not on the job enum - pinning jobs here is how the fourth task
    # would have been lost again.
    before = _task_state_snapshot()
    result = _run([_powershell(), "-NoProfile", "-ExecutionPolicy", "Bypass",
                   "-File", str(BIN / "FW_install_job_tasks.ps1")])
    assert result.returncode == 0, result.stderr
    objs = _json_objects(result.stdout)
    assert [o["task_name"] for o in objs] == [t["name"] for t in TASKS]
    assert [o["job"] for o in objs] == [t["job"] for t in TASKS]
    assert [o["schedule"] for o in objs] == [t["schedule"] for t in TASKS]
    for obj, spec in zip(objs, TASKS):
        assert obj["enabled"] is False, "a step-1 task must be created disabled"
        assert obj["execute"] == "wscript.exe"
        assert "clm_run_hidden.vbs" in obj["arguments"]
        assert spec["wrapper"] in obj["arguments"]
        assert obj["arguments"].endswith("/wait"), "LastTaskResult must be the job's own exit code"
        assert obj["multiple_instances"] == "IgnoreNew"
        assert obj["full_rescan"] is (spec["schedule"] == "weekly")
    # The three repeating tasks repeat indefinitely, exactly like the monolith task.
    for obj in objs[:3]:
        assert obj["repetition_duration"] == "", "repetition must be indefinite, like the monolith task"
    assert [o["repetition_interval"] for o in objs[:3]] == ["PT10M", "PT10M", "PT60M"]
    # Job 2 is offset 5 minutes from Job 1 - the offset the 240s claim deadline
    # is derived from (300s - 60s margin).
    assert objs[1]["start_boundary"] != objs[0]["start_boundary"]
    assert objs[1]["start_boundary"].endswith("T00:05:00")
    # No scheduler contact: the four tasks are EXACTLY as the snapshot found them.
    # Diff, not "=ABSENT": the box is at step 2 of the rollout, so the tasks exist
    # and an ABSENT count measures the schedule instead of the installer (three
    # independent runs on 2026-11-23 gave "assert 0 == 4" with print-only behaving
    # correctly). A diff holds at step 1, step 2 and step 3 alike, which is why it
    # can replace the assert without weakening it: print-only still has to leave
    # ZERO trace, and it now has to leave the same trace whatever the machine's
    # state is.
    assert _task_state_snapshot() == before, (
        "print-only touched the scheduler: " + repr(before) + " -> " + repr(_task_state_snapshot()))


def test_installer_never_enables_a_task():
    source = (BIN / "FW_install_job_tasks.ps1").read_text(encoding="utf-8-sig")
    assert "Enable-ScheduledTask" not in source
    assert "-Disable" in source
    assert "Register-ScheduledTask" in source
    # Registration is opt-in, and it refuses to overwrite an existing task.
    assert "[switch]$Register" in source
    assert "never overwrites" in source


@pytest.mark.parametrize("spec", TASKS, ids=lambda t: t["name"])
def test_job_wrapper_forwards_job_and_propagates_exit_code(tmp_path, spec):
    # WHY: clm_run_hidden.vbs forwards only the script path, so the wrapper is
    # the one place -Job can be lost. A lost -Job would run the MONOLITH under a
    # job task's name - the double-writer the whole plan exists to prevent.
    # SE adds the second half: -FullRescan lives in exactly ONE wrapper, and a
    # wrapper that drops it silently turns the weekly reconciler into Job 1.
    wrapper = tmp_path / spec["wrapper"]
    shutil.copy2(BIN / wrapper.name, wrapper)
    marker = tmp_path / "job_seen.txt"
    (tmp_path / "clm_folder_watcher_runner.ps1").write_text(
        'param([string]$Job = "", [switch]$FullRescan)\n'
        'Set-Content -LiteralPath "' + str(marker) + '" -Value "$Job|$FullRescan" -Encoding ascii\n'
        'exit 7\n', encoding="utf-8")
    result = _run([_powershell(), "-NoProfile", "-ExecutionPolicy", "Bypass",
                   "-File", str(wrapper)])
    assert result.returncode == 7, (result.stdout, result.stderr)
    job, rescan = marker.read_text(encoding="utf-8").strip().split("|")
    assert job == spec["job"]
    assert (rescan.lower() == "true") is (spec["schedule"] == "weekly")


@pytest.mark.parametrize("job,contract,run_max", [
    ("", "0", "540"),          # the monolith task keeps its pinned policy
    ("inventory", "1", "300"),
    ("processor", "1", "300"),
    ("purge", "0", "300"),
])
def test_runner_passes_job_flag_and_job_policy(tmp_path, job, contract, run_max):
    # WHY: --job is the only dispatch mechanism (§2 forbids env-var dispatch),
    # and a job's run budget IS its lock hold - 540s would overrun the 5-minute
    # offset between Jobs 1 and 2. Queue jobs have no legacy fallback, so the
    # input contract must be ON for inventory/processor.
    runner = (BIN / "clm_folder_watcher_runner.ps1").read_text(encoding="utf-8-sig")
    runner = "\n".join(("$PY = '" + sys.executable.replace("'", "''") + "'")
                       if line.startswith("$PY =") else line for line in runner.splitlines())
    script = tmp_path / "runner.ps1"
    script.write_text(runner, encoding="utf-8-sig")
    (tmp_path / "clm_folder_watcher.py").write_text(
        "import os, sys, json\n"
        "print(json.dumps({'argv': sys.argv[1:], 'contract': os.environ.get('CLM_INPUT_CONTRACT'),\n"
        "                  'run_max': os.environ.get('CLM_WATCHER_RUN_MAX_SEC')}))\n",
        encoding="utf-8")
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__",
                "CLM_WATCHER_RUN_MAX_SEC", "CLM_WATCHER_YIELD_MAX_SEC", "CLM_INPUT_CONTRACT"):
        env.pop(key, None)
    env["CLAUDE_MEM_HOME"] = str(tmp_path)
    args = [_powershell(), "-NoProfile", "-NonInteractive", "-File", str(script)]
    if job:
        args += ["-Job", job]
    result = _run(args, env=env, timeout=60)
    assert result.returncode == 0, (result.stdout, result.stderr)
    log = (tmp_path / "clm_folder_watcher.log").read_text(encoding="utf-8-sig")
    payload = next(json.loads(line) for line in log.splitlines() if line.strip().startswith("{"))
    assert payload["contract"] == contract
    assert payload["run_max"] == run_max
    if job:
        assert payload["argv"][payload["argv"].index("--job") + 1] == job
    else:
        assert "--job" not in payload["argv"]


def test_runner_rejects_an_unknown_job(tmp_path):
    # WHY: an unknown --job value must be a USAGE error, never a silent fall
    # through to the monolith (§2). The wrapper's ValidateSet is the first gate.
    runner = (BIN / "clm_folder_watcher_runner.ps1").read_text(encoding="utf-8-sig")
    script = tmp_path / "runner.ps1"
    script.write_text(runner, encoding="utf-8-sig")
    result = _run([_powershell(), "-NoProfile", "-NonInteractive", "-File", str(script),
                   "-Job", "bogus"], timeout=60)
    assert result.returncode != 0


def _runner_argv_with(extra):
    work = Path(tempfile.mkdtemp())
    runner = (BIN / "clm_folder_watcher_runner.ps1").read_text(encoding="utf-8-sig")
    runner = "\n".join(("$PY = '" + sys.executable.replace("'", "''") + "'")
                       if line.startswith("$PY =") else line for line in runner.splitlines())
    script = work / "runner.ps1"
    script.write_text(runner, encoding="utf-8-sig")
    (work / "clm_folder_watcher.py").write_text(
        "import sys, json\nprint(json.dumps({'argv': sys.argv[1:]}))\n", encoding="utf-8")
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__",
                "CLM_WATCHER_RUN_MAX_SEC", "CLM_WATCHER_YIELD_MAX_SEC", "CLM_INPUT_CONTRACT"):
        env.pop(key, None)
    env["CLAUDE_MEM_HOME"] = str(work)
    result = _run([_powershell(), "-NoProfile", "-NonInteractive", "-File", str(script)] + list(extra),
                  env=env, timeout=60)
    assert result.returncode == 0, (result.stdout, result.stderr)
    log = (work / "clm_folder_watcher.log").read_text(encoding="utf-8-sig")
    return next(json.loads(line) for line in log.splitlines() if line.strip().startswith("{"))["argv"]


def test_weekly_rescan_task_is_pinned_to_sunday_0200():
    # WHY (SE, claim:16): the finding was that --full-rescan exists in the FW but
    # NOTHING schedules it, so the §5 rescan bound has no cadence. A fourth task
    # that fires on the wrong day is the same bug wearing a hat.
    #
    # The LOCAL wall-clock start is what the operator sees in the Task UI, so that
    # is what gets pinned. The raw trigger boundary is UTC-normalised by the
    # cmdlet (measured: local 02:00 at UTC+7 -> ...T19:00:00Z), so it is checked
    # for being the SAME INSTANT rather than for a literal string - a hard-coded
    # UTC hour would break on another operator timezone.
    result = _run([_powershell(), "-NoProfile", "-ExecutionPolicy", "Bypass",
                   "-File", str(BIN / "FW_install_job_tasks.ps1")])
    assert result.returncode == 0, result.stderr
    weekly = [o for o in _json_objects(result.stdout) if o["schedule"] == "weekly"]
    assert len(weekly) == 1, "SE adds exactly one weekly task"
    obj = weekly[0]
    assert obj["task_name"] == "ClaudeMemLibrarianFWFullRescan"
    assert obj["job"] == "inventory", "the reconciler reuses Job 1's entry point (§4)"
    assert obj["full_rescan"] is True
    assert obj["days_of_week"] == "Sunday"
    assert obj["start_boundary"].endswith("T02:00:00"), obj["start_boundary"]
    assert obj["repetition_interval"] is None, "a weekly trigger carries no Repetition element"
    assert obj["repetition_duration"] is None
    local = datetime.fromisoformat(obj["start_boundary"]).astimezone()
    assert local.weekday() == 6, "the weekly reconciler fires on Sunday"
    utc = datetime.strptime(obj["trigger_start_boundary"], "%Y-%m-%dT%H:%M:%SZ")
    drift = (local.astimezone(timezone.utc).replace(tzinfo=None) - utc).total_seconds()
    assert abs(drift) < 1, (obj["start_boundary"], obj["trigger_start_boundary"])


def test_full_rescan_reaches_the_fw_alongside_the_inventory_job():
    # WHY (SE): the FW guard rejects --full-rescan unless --job inventory
    # (clm_folder_watcher.py:5301-5302), so the runner must emit BOTH or the
    # weekly task dies with a USAGE error every Sunday.
    argv = _runner_argv_with(["-Job", "inventory", "-FullRescan"])
    assert "--full-rescan" in argv, argv
    assert argv[argv.index("--job") + 1] == "inventory", argv


def test_full_rescan_never_leaks_into_the_monolith_or_other_jobs():
    # WHY: --full-rescan on every 10-minute tick turns the weekly reconciler into
    # the standing inventory pass - the double-work §2's cutover exists to avoid,
    # and it would blow Job 1's 240s walk deadline on the monolith's own budget.
    assert "--full-rescan" not in _runner_argv_with([]), "monolith tick"
    assert "--full-rescan" not in _runner_argv_with(["-Job", "purge"]), "purge tick"
    assert "--full-rescan" not in _runner_argv_with(["-Job", "processor"]), "processor tick"
