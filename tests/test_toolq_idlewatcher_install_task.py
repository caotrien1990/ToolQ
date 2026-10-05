"""Contract pins for bin\\ToolQ_IdleWatcher_install_task.ps1 (-PrintOnly branch only).

The installer's SOT is an XML template, so -PrintOnly prints the EXACT XML that would be
registered; these tests parse that stdout and pin it element by element. The registration
branch is never executed by tests.
"""
from __future__ import annotations

import os
import re
import subprocess
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
POWERSHELL = "powershell.exe"
INSTALLER = ROOT / "bin" / "ToolQ_IdleWatcher_install_task.ps1"
VBS_SUFFIX = "bin\\clm_run_hidden.vbs"
RUNNER_SUFFIX = "qsleep\\bin\\IdleWatcherRunner.ps1"
EXPECTED_SETTINGS_CHILDREN = {
    "DisallowStartIfOnBatteries",
    "StopIfGoingOnBatteries",
    "MultipleInstancesPolicy",
    "IdleSettings",
    "UseUnifiedSchedulingEngine",
}


def _env():
    env = os.environ.copy()
    for name in ("PYTHONPATH", "PYTHONHOME", "PYTHONUSERBASE", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
        env.pop(name, None)
    return env


def _local(tag):
    # WHY: every element carries the task namespace; pins must compare local names only.
    return tag.split("}")[-1]


def _find(elem, name) -> ET.Element | None:
    for node in elem:
        if _local(node.tag) == name:
            return node
    return None


def _child(elem, name) -> ET.Element:
    node = _find(elem, name)
    # WHY fail loud: a missing element must fail naming itself, not as a later NoneType error.
    if node is None:
        raise AssertionError(f"missing <{name}> under <{_local(elem.tag)}>")
    return node


def _parse(stdout):
    # WHY strip the declaration: ET.fromstring on a str rejects an encoding declaration,
    # and the template declares UTF-16 to match the live export byte-for-byte.
    return ET.fromstring(re.sub(r"^\s*<\?xml[^>]*\?>", "", stdout))


@pytest.fixture(scope="module")
def printed():
    result = subprocess.run(
        [POWERSHELL, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
         str(INSTALLER), "-PrintOnly"],
        env=_env(), capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=120,
    )
    # WHY: -PrintOnly is the read-only branch; any nonzero exit means the installer broke
    # before printing (e.g. fail-loud on a missing target file).
    assert result.returncode == 0, result.stdout + result.stderr
    root = _parse(result.stdout)
    # WHY: the root must be the task definition itself, or every pin below reads the wrong tree.
    assert _local(root.tag) == "Task"
    return root


def test_exactly_one_logon_trigger_with_delay_pt1m(printed):
    root = printed
    triggers = _child(root, "Triggers")
    kids = list(triggers)
    # WHY: the live task has exactly ONE trigger; a second one would fire the watcher twice.
    assert len(kids) == 1, [_local(k.tag) for k in kids]
    # WHY: it must be the LogonTrigger kind, matching the live task's trigger type.
    assert _local(kids[0].tag) == "LogonTrigger"
    delay = _child(kids[0], "Delay")
    # WHY: Delay PT1M is the measured fix for D: re-mounting ~9s after resume-logon.
    assert delay is not None and delay.text == "PT1M"


def test_action_is_wscript_with_both_existing_target_paths(printed):
    root = printed
    exec_node = _child(_child(root, "Actions"), "Exec")
    # WHY: the live action launches wscript.exe (hidden), not powershell or python directly.
    assert _child(exec_node, "Command").text == "wscript.exe"
    args = _child(exec_node, "Arguments").text or ""
    quoted = re.findall(r'"([^"]+)"', args)
    # WHY: Arguments must carry exactly two quoted paths (helper vbs + runner ps1); an
    # unquoted path with spaces would reach wscript truncated at the first space.
    assert len(quoted) == 2, args
    # WHY: the first quoted path must be the hidden-run helper the live task uses.
    assert quoted[0].endswith(VBS_SUFFIX), quoted[0]
    # WHY: the second must be the idle-watcher runner the live task uses.
    assert quoted[1].endswith(RUNNER_SUFFIX), quoted[1]
    # WHY: registering a task pointing at missing files is the failure this SOT must prevent.
    assert Path(quoted[0]).exists(), quoted[0]
    assert Path(quoted[1]).exists(), quoted[1]


def test_principal_interactive_token_without_runlevel(printed):
    root = printed
    principal = _child(_child(root, "Principals"), "Principal")
    # WHY: live principal runs as InteractiveToken; a different logon type changes when it fires.
    assert _child(principal, "LogonType").text == "InteractiveToken"
    # WHY: live principal has NO RunLevel element (limited, not highest); adding one silently
    # elevates the watcher and must fail this pin.
    assert _find(principal, "RunLevel") is None
    # WHY: UserId must be a SID (live stores a SID); a hardcoded name would drift on rename.
    assert re.fullmatch(r"S-1-5-21(-\d+){3}-\d+", _child(principal, "UserId").text or "")


def test_battery_flags_reproduce_live_true(printed):
    root = printed
    settings = _child(root, "Settings")
    # WHY: live has DisallowStartIfOnBatteries=true; the AutoStart regression proved a silent
    # default flip here is real, so the SOT value is pinned as measured.
    assert _child(settings, "DisallowStartIfOnBatteries").text == "true"
    # WHY: live has StopIfGoingOnBatteries=true; flipping it is a separate decision, not a
    # template accident.
    assert _child(settings, "StopIfGoingOnBatteries").text == "true"


def test_multiple_instances_ignore_new(printed):
    root = printed
    settings = _child(root, "Settings")
    # WHY: IgnoreNew + idle_watcher.py's own singleton lock is the live duplicate-launch guard.
    assert _child(settings, "MultipleInstancesPolicy").text == "IgnoreNew"


def test_settings_child_set_is_pinned_no_hidden_default(printed):
    root = printed
    settings = _child(root, "Settings")
    names = {_local(node.tag) for node in settings}
    # WHY: pinning the SET (not chosen fields) is the "no hidden default" contract -- adding
    # an element (e.g. ExecutionTimeLimit) or dropping one fails, which a field-by-field
    # -PrintOnly pin (the AutoStart mistake) would never catch.
    assert names == EXPECTED_SETTINGS_CHILDREN, names ^ EXPECTED_SETTINGS_CHILDREN


def test_printonly_exit_comes_before_register_in_source():
    source = INSTALLER.read_text(encoding="utf-8-sig")
    # WHY: exactly one registration call must exist, or the index pin below proves nothing.
    assert source.count("Register-ScheduledTask") == 1
    register_at = source.index("Register-ScheduledTask")
    printonly_at = source.index("if ($PrintOnly)")
    exit_at = source.index("exit 0", printonly_at)
    # WHY: the -PrintOnly branch must leave the script BEFORE the first Register-ScheduledTask
    # occurrence, proving print mode can never reach the scheduler.
    assert printonly_at < exit_at < register_at


def test_action_arguments_carry_no_wait_flag(printed):
    root = printed
    exec_node = _child(_child(root, "Actions"), "Exec")
    args = _child(exec_node, "Arguments").text or ""
    # B12: IdleWatcherRunner.ps1 is a launcher (Start-Process, no -Wait, returns in
    # <1s) with no child exit code to propagate, so this action deliberately keeps
    # the default fire-and-forget: no /wait flag, exactly the two quoted paths.
    assert "/wait" not in args, args
    assert args.strip().endswith('"'), args
