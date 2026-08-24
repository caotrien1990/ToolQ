from __future__ import annotations

import json
import os
import pathlib
import subprocess

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
CANONICAL = ROOT / "qsleep" / "bin" / "start_qwen.bat"
SHIM = ROOT / "qsleep" / "bin" / "start_llama.bat"
HIDDEN = ROOT / "qsleep" / "bin" / "start_llama_hidden.ps1"
EXPECTED_MODEL = "Qwen3.6-35B-A3B-MXFP4_MOE.gguf"


def test_start_llama_is_a_strict_exit_code_preserving_shim():
    source = SHIM.read_text(encoding="utf-8")
    lowered = source.lower()
    assert 'call "%~dp0start_qwen.bat" %*' in source
    assert 'set "_QWEN_RC=%ERRORLEVEL%"' in source
    assert "exit /b %_QWEN_RC%" in source
    assert "powershell" not in lowered
    assert "curl " not in lowered
    assert "qwen_probe_8088" not in lowered
    assert "qbackend_" not in lowered


def test_canonical_launcher_has_bounded_fail_closed_contract():
    source = CANONICAL.read_text(encoding="utf-8")
    lowered = source.lower()
    assert "qbackend_cloud.flag" in source
    assert "qbackend_mode.json" in source
    assert source.count("--recover-pid") == 1
    assert source.count("--recover-generation") == 1
    assert source.count("--expected-model") == 1
    assert source.count("-RecoverPid") >= 2
    assert source.count("-RecoverGeneration") >= 2
    assert source.count("-ExpectedModel") >= 3
    assert EXPECTED_MODEL in source
    assert 'set "_LAUNCH_RC=!ERRORLEVEL!"' in source
    assert "exit /b !_LAUNCH_RC!" in source
    assert source.index('set "_LAUNCH_RC=!ERRORLEVEL!"') < source.index("waiting for exact model readiness")
    assert "qwen_probe_8088" not in lowered
    assert "qwen_health_8088" not in lowered
    assert "taskkill" not in lowered
    assert "-enforce" not in lowered
    assert "-probeonly" in lowered
    assert 'if not defined CPU_MOE if not defined N_CPU_MOE set "CPU_MOE=1"' in source
    assert 'if defined N_CPU_MOE set "QWEN_NGL=40"' in source


def test_hidden_launcher_revalidates_exact_generation_before_recovery():
    source = HIDDEN.read_text(encoding="utf-8")
    lowered = source.lower()
    stop = source.index("Stop-Process -Id $RecoverPid")
    final_loading_check = source.index("$stillLoading = Test-ConfirmedLoading $Port")
    second_identity = source.index("$again = Get-ListenerIdentity", final_loading_check)
    assert source.count("Stop-Process -Id $RecoverPid") == 1
    assert "taskkill" not in lowered
    assert final_loading_check < second_identity < stop
    assert "Test-SameGeneration $again $RecoverPid $RecoverGeneration $ExpectedModel" in source
    assert "Local\\ToolQ_Llama_Launch_{0}" in source
    assert '[string]$Identity.process_name -ine "llama-server.exe"' in source
    assert "IndexOf($ExpectedModelId" in source
    assert '$probe.status -eq 503' in source
    assert '"(?i)Loading model"' in source
    assert source.index("$finalOwner = Get-ListenerIdentity") < source.index("$proc = Start-Process")
    assert 'generation = ("{0}:{1}" -f $proc.Id, $startedUtc)' in source
    assert "process_start_utc = $startedUtc" in source
    assert "model = $modelLeaf" in source


def _run_powershell_function_contract(tmp_path: pathlib.Path) -> dict:
    ps_path = tmp_path / "launcher_contract.ps1"
    source_path = str(HIDDEN).replace("'", "''")
    script = f"""
$ErrorActionPreference='Stop'
$tokens=$null;$errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('{source_path}',[ref]$tokens,[ref]$errors)
if($errors.Count -gt 0){{throw ($errors|ForEach-Object{{$_.Message}}|Out-String)}}
$wanted=@('Test-CompatibleQwenOwner','Test-SameGeneration','Test-ConfirmedLoading')
$defs=$ast.FindAll({{param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $wanted -contains $n.Name}},$true)
foreach($def in $defs){{Invoke-Expression $def.Extent.Text}}
$model='{EXPECTED_MODEL}'
$good=[pscustomobject]@{{known=$true;pid=123;process_name='llama-server.exe';model=$model;generation='123:boot-a'}}
$foreign=[pscustomobject]@{{known=$true;pid=123;process_name='python.exe';model=$model;generation='123:boot-a'}}
$changed=[pscustomobject]@{{known=$true;pid=124;process_name='llama-server.exe';model=$model;generation='124:boot-b'}}
function script:Invoke-LocalHttp([int]$ListenPort,[string]$Path){{[pscustomobject]@{{status=503;content='{{"error":{{"message":"Loading model"}}}}'}}}}
$loading=Test-ConfirmedLoading 8088
function script:Invoke-LocalHttp([int]$ListenPort,[string]$Path){{[pscustomobject]@{{status=503;content='{{"error":"overloaded"}}'}}}}
$overloaded=Test-ConfirmedLoading 8088
[pscustomobject]@{{
  parse_errors=$errors.Count
  compatible=(Test-CompatibleQwenOwner $good $model)
  foreign=(Test-CompatibleQwenOwner $foreign $model)
  same=(Test-SameGeneration $good 123 '123:boot-a' $model)
  changed=(Test-SameGeneration $changed 123 '123:boot-a' $model)
  loading=$loading
  overloaded=$overloaded
}}|ConvertTo-Json -Compress
"""
    ps_path.write_text(script, encoding="utf-8-sig")
    proc = subprocess.run(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(ps_path)],
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def test_hidden_launcher_identity_and_loading_functions(tmp_path):
    result = _run_powershell_function_contract(tmp_path)
    assert result == {
        "parse_errors": 0,
        "compatible": True,
        "foreign": False,
        "same": True,
        "changed": False,
        "loading": True,
        "overloaded": False,
    }


@pytest.mark.skipif(os.name != "nt", reason="Windows batch contract")
def test_batch_argument_refusal_and_shim_exit_code_propagation():
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    unknown = subprocess.run(
        ["cmd.exe", "/d", "/c", str(CANONICAL), "--unknown"],
        capture_output=True,
        text=True,
        timeout=10,
        creationflags=flags,
    )
    incomplete = subprocess.run(
        ["cmd.exe", "/d", "/c", str(CANONICAL), "--recover-pid", "123"],
        capture_output=True,
        text=True,
        timeout=10,
        creationflags=flags,
    )
    shim = subprocess.run(
        ["cmd.exe", "/d", "/c", str(SHIM), "--unknown"],
        capture_output=True,
        text=True,
        timeout=10,
        creationflags=flags,
    )
    assert unknown.returncode == 64
    assert incomplete.returncode == 64
    assert shim.returncode == 64
