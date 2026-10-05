"""B21(3): execute only the supervisor tick with process/log commands mocked."""
from __future__ import annotations
import json
import os
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "bin/ToolQStartupRunner.ps1"


@pytest.mark.parametrize("launch_fails", [False, True])
@pytest.mark.parametrize("log_fails", [False, True])
@pytest.mark.parametrize("startup_rc", [0, 23])
def test_b21_supervisor_tick_preserves_startup_contract(tmp_path, launch_fails, log_fails, startup_rc):
    install = tmp_path / "install with spaces"
    data = tmp_path / "data home"
    install.mkdir()
    data.mkdir()
    harness = tmp_path / "tick_probe.ps1"
    harness.write_text(r'''
$ErrorActionPreference = "Stop"
$tokens=$null; $errors=$null
$tree=[System.Management.Automation.Language.Parser]::ParseFile($env:B21_SOURCE,[ref]$tokens,[ref]$errors)
if($errors.Count){throw "ParseInput failed: $errors"}
$nodes=@($tree.FindAll({param($n) $n -is [System.Management.Automation.Language.AssignmentStatementAst] -and $n.Left.Extent.Text -eq '$Supervisor'},$true))
if($nodes.Count -ne 1){throw "Expected one supervisor tick"}
$text=Get-Content -LiteralPath $env:B21_SOURCE -Raw
$fragment=$text.Substring($nodes[0].Extent.StartOffset)
if(([regex]::Matches($fragment,'(?m)^exit \$proc\.ExitCode\s*$')).Count -ne 1){throw "Expected startup exit propagation"}
$InstallRoot=$env:B21_INSTALL
$MemHome=$env:B21_DATA
$Log=Join-Path $MemHome "logs\toolq_startup.log"
$stamp="fake-stamp"
$proc=[pscustomobject]@{ExitCode=[int]$env:B21_RC}
$global:B21Events=[System.Collections.Generic.List[object]]::new()
function Start-Process {
    param([string]$FilePath,[object[]]$ArgumentList,[string]$WindowStyle,[switch]$Wait)
    $global:B21Events.Add(@{kind="start";file=$FilePath;args=$ArgumentList;window=$WindowStyle;wait=[bool]$Wait})
    if($env:B21_LAUNCH_FAIL -eq "1"){throw "fake launch denied"}
}
function Out-File {
    param([Parameter(ValueFromPipeline=$true)]$InputObject,[string]$FilePath,[switch]$Append,[string]$Encoding)
    process {
        $global:B21Events.Add(@{kind="log";path=$FilePath;text=[string]$InputObject;append=[bool]$Append;encoding=$Encoding})
        if($env:B21_LOG_FAIL -eq "1"){throw "fake log denied"}
    }
}
function Write-Warning { param([string]$Message) $global:B21Events.Add(@{kind="warning";text=$Message}) }
$probe='[Console]::WriteLine((ConvertTo-Json -InputObject @($global:B21Events.ToArray()) -Depth 8 -Compress))' + [Environment]::NewLine
$fragment=$fragment.Replace('exit $proc.ExitCode',$probe+'exit $proc.ExitCode')
& ([scriptblock]::Create($fragment))
''', encoding="utf-8-sig")
    env = dict(os.environ)
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV", "__PYVENV_LAUNCHER__"):
        env.pop(key, None)
    env.update(B21_SOURCE=str(RUNNER), B21_INSTALL=str(install), B21_DATA=str(data),
               B21_RC=str(startup_rc), B21_LAUNCH_FAIL=str(int(launch_fails)),
               B21_LOG_FAIL=str(int(log_fails)))
    child = subprocess.run(["powershell.exe", "-NoProfile", "-File", str(harness)],
                           capture_output=True, text=True, env=env, timeout=20)
    assert child.returncode == startup_rc, child.stdout + child.stderr
    events = json.loads(child.stdout.strip().splitlines()[-1])
    starts = [e for e in events if e["kind"] == "start"]
    assert len(starts) == 1
    launch = starts[0]
    assert launch["file"] == "powershell.exe"
    assert launch["window"] == "Hidden" and launch["wait"] is False
    assert launch["args"] == ["-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                              '"' + str(install / "bin/clm_service_supervisor.ps1") + '"']
    logs = [e for e in events if e["kind"] == "log"]
    assert len(logs) == 1
    assert logs[0]["path"] == str(data / "logs/toolq_startup.log")
    assert logs[0]["append"] and logs[0]["encoding"] == "utf8"
    expected = "launch FAILED: fake launch denied" if launch_fails else "launched hidden"
    assert expected in logs[0]["text"]
    warnings = [e for e in events if e["kind"] == "warning"]
    assert bool(warnings) is log_fails
