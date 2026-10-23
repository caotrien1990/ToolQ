"""The periodic writer must retry admission inside its slice, not lose every tick."""
import os
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("mode,expected", [("released", "0|2"), ("busy", "75|1"), ("failure", "9|1"), ("worked", "0|1")])
def test_scheduled_writer_admission_retry(tmp_path, mode, expected):
    if os.name != "nt":
        pytest.skip("PowerShell")
    source = str(ROOT/"bin/clm_librarian_distill_runner.ps1").replace("'", "''")
    out = str(tmp_path/"out.json").replace("'", "''")
    script = """
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SOURCE',[ref]$tokens,[ref]$errors)
$f=$ast.Find({param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq 'Invoke-WriterProcess'},$true)
if (-not $f) { throw 'missing bounded writer admission' }
Invoke-Expression $f.Extent.Text
$script:attempts=0
$LogPath='OUT.log'
function Start-Sleep { param($Seconds) }
function Invoke-HiddenProcess {
 param($FilePath,$Arguments,$StdOutPath,$StdErrPath)
 $script:attempts++
 $skip=($env:CASE -eq 'busy' -or ($env:CASE -eq 'released' -and $script:attempts -eq 1))
 [IO.File]::WriteAllText($StdOutPath, ('{"ok":true,"skipped_overlap":' + $skip.ToString().ToLower() + '}'))
 if ($env:CASE -eq 'failure') { return 9 }
 return 0
}
$budget=if ($env:CASE -eq 'busy') { 0 } else { 360 }
$rc=Invoke-WriterProcess -FilePath 'fixture' -Arguments @('fixture') -StdOutPath 'OUT' -StdErrPath 'OUT.err' -WaitBudgetSec $budget
Write-Output "$rc|$script:attempts"
""".replace("SOURCE", source).replace("OUT", out)
    harness = tmp_path/"check.ps1"
    harness.write_text(script, encoding="utf-8")
    env = dict(os.environ, CASE=mode)
    p = subprocess.run(["powershell.exe","-NoProfile","-NonInteractive","-File",str(harness)],
                       env=env,capture_output=True,text=True,timeout=15)
    assert p.returncode == 0, p.stderr
    assert p.stdout.strip() == expected
