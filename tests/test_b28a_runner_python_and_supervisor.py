"""B28a L4: the writers run the PINNED interpreter, and :8090 has a real owner.

PATH python is not the contract. It resolved to a pythoncore-3.14 shim with no
psutil while the pinned uv 3.11 had it, so clm_lib/disk_pressure.py could not
sample the disk, its fail-closed branch forced pressure=True, and every writer
deferred for 7.008 days -- while every process still printed ok:true. bin/
clm_python.ps1 (at HEAD) is the one answer; these three runners must dot-source
it and must not keep a PATH lookup, because the PATH lookup IS the drift.

The supervisor half: :8090 was declared observe-only, so a local-down :8090 was
logged and never restarted after the competing QAgentWatchdog was retired. It
now has qsleep/bin/QAgentRecovery.ps1 as its launcher -- a .ps1, so it has to be
dispatched through powershell.exe -File, not as a bare command. The last test is
the one this layer FIXED: the prose above the map still claimed observe-only, so
the file documented the opposite of what it did.
"""
from __future__ import annotations

from pathlib import Path

import pytest

NL = chr(10)

ROOT = Path(__file__).resolve().parents[1]
RUNNERS = (
    "bin/clm_librarian_capture_runner.ps1",
    "bin/clm_librarian_distill_runner.ps1",
    "bin/clm_model_sync_watchdog_runner.ps1",
)
SUPERVISOR = ROOT / "bin" / "clm_service_supervisor.ps1"


def _text(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_the_shared_resolver_exists_and_refuses_a_path_fallback():
    # Positive control: the thing the runners dot-source is present and is the
    # no-silent-fallback version, not a copy of the PATH shape it replaced.
    helper = _text("bin/clm_python.ps1")
    assert "function Resolve-ClmPython" in helper
    code = NL.join(line for line in helper.split(NL)
                   if not line.lstrip().startswith("#"))
    assert "Get-Command python" not in code, (
        "the resolver itself must not fall back to PATH; its comments may"
        " name the shape it replaced")
    assert "NO silent fallback" in helper


@pytest.mark.parametrize("runner", RUNNERS)
def test_runner_dot_sources_the_shared_resolver(runner):
    body = _text(runner)
    assert "clm_python.ps1" in body, runner
    assert "Resolve-ClmPython" in body, runner


@pytest.mark.parametrize("runner", RUNNERS)
def test_runner_keeps_no_path_python_lookup(runner):
    body = _text(runner)
    assert "Get-Command python" not in body, (
        f"{runner} resolves python from PATH again; that lookup IS the 7-day defer")


@pytest.mark.parametrize("runner", RUNNERS)
def test_runner_says_why_it_does_not_use_path(runner):
    # The next editor must find the reason in the file, not in a campaign log.
    body = _text(runner)
    assert "clm_python.ps1" in body
    assert any(word in body for word in ("PATH python is NOT the contract",
                                         "PATH-drift", "PATH drift")), runner


def _port_owner_block(body: str) -> str:
    """The map own lines only. A per-port `@{ ... }` closes on the SAME
    line, so the first `}` after the header is NOT the end of the map."""
    lines = body.split(NL)
    start = next(i for i, line in enumerate(lines)
                 if line.startswith("$PortOwners = @{"))
    end = next(i for i in range(start + 1, len(lines))
               if lines[i].rstrip() == "}")
    return NL.join(lines[start + 1:end])


def test_supervisor_gives_8090_a_real_launcher():
    body = SUPERVISOR.read_text(encoding="utf-8")
    block = _port_owner_block(body)
    assert "8090" in block and "QAgentRecovery.ps1" in block
    assert "supervisor-observe" not in block, ":8090 is owned now, not observed"
    launcher = ROOT / "qsleep" / "bin" / "QAgentRecovery.ps1"
    assert launcher.is_file(), "a port owner must name a launcher that exists"
    assert "[switch]$Recover" in launcher.read_text(encoding="utf-8")


def test_supervisor_dispatches_the_ps1_launcher_through_powershell():
    # cmd /c "<path>.ps1" does not RUN a script; it opens or refuses it. The
    # 8090 branch exists because its launcher is a script, not an executable.
    body = SUPERVISOR.read_text(encoding="utf-8")
    assert "powershell.exe -NoProfile -ExecutionPolicy Bypass -File" in body
    assert "' -Recover'" in body


def test_supervisor_treats_a_loading_gateway_as_not_down():
    # A Qwen gateway answers 503 "Loading model" for ~13.5 minutes after launch.
    # Reading that as DOWN restacks the launcher on top of a healthy load.
    body = SUPERVISOR.read_text(encoding="utf-8")
    probe = body[body.index("function Test-Up("):body.index("function Invoke-SupervisorHttp(")]
    assert "Get-GwHealth" in probe
    assert ".loading" in probe and ".local_up" in probe
    assert "Invoke-WebRequest" not in probe, "Test-Up must read the structured health"


def test_supervisor_prose_does_not_contradict_the_port_owner_map():
    """The FIX in this layer: the WT change gave :8090 a launcher but left the
    paragraph above the map saying ':8090 is observe-only ... not
    auto-restarted'. A reader trusting the comment would conclude the restart
    they are watching cannot happen. Whichever side is edited next, the pair
    must stay consistent, so this gate reads BOTH.
    """
    body = SUPERVISOR.read_text(encoding="utf-8")
    has_launcher = "QAgentRecovery.ps1" in _port_owner_block(body)
    comments = "\n".join(line for line in body.split("\n") if line.lstrip().startswith("#"))
    claims_observe_only = any(claim in comments for claim in (
        ":8090 is observe-only",
        "local-down is logged, not auto-restarted",
    ))
    assert not (has_launcher and claims_observe_only), (
        "the comments still describe :8090 as observe-only while the port-owner "
        "map restarts it")
    assert has_launcher, "this layer is the one that gives :8090 an owner"
    assert "RESTARTED" in comments or "is now restarted" in comments, (
        "the new ownership must be stated where the old claim was")


def test_test_up_still_documents_its_return_contract():
    # The replaced comment also carried "Returned as bool for restart gates",
    # which is still true and is the only note that the callers below are gates.
    body = SUPERVISOR.read_text(encoding="utf-8")
    header = body[:body.index("function Test-Up(")]
    assert "bool" in header.rsplit("# LOCAL liveness", 1)[-1]
