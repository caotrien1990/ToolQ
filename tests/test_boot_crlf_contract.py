"""Real cmd.exe parsing of checkout bytes, with process boundaries stubbed."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
BATS = ["Q_S.bat", "toolq_startup.bat", "qsleep/QWake.bat",
        "qsleep/bin/start_bge_m3_sparse.bat", "qsleep/bin/start_qagent.bat"]


@pytest.fixture(scope="module")
def boot_tree(tmp_path_factory):
    if os.name != "nt":
        pytest.skip("cmd.exe contract")
    home = tmp_path_factory.mktemp("boot-crlf")
    compiler = Path(os.environ["WINDIR"]) / "Microsoft.NET/Framework64/v4.0.30319/csc.exe"
    if not compiler.is_file():
        pytest.skip("Windows .NET compiler for inert process stubs")
    source = home / "stub.cs"
    source.write_text("""
using System;
using System.IO;
class Stub {
 static int Main(string[] args) {
  string name = Path.GetFileNameWithoutExtension(Environment.GetCommandLineArgs()[0]).ToLowerInvariant() + ".exe";
  File.AppendAllText(Environment.GetEnvironmentVariable("BOOT_TRACE"), name + "\\n");
  if (name == "netstat.exe") Console.WriteLine("TCP 127.0.0.1:8092 0.0.0.0:0 LISTENING 1234");
  return 0;
 }
}
""", encoding="utf-8")
    stub = home / "powershell.exe"
    built = subprocess.run([str(compiler), "/nologo", "/out:" + str(stub), str(source)],
                           capture_output=True, text=True, timeout=30)
    assert built.returncode == 0, built.stdout + built.stderr
    for name in ("schtasks.exe", "netstat.exe", "python.exe", "pythonw.exe", "ping.exe"):
        shutil.copyfile(stub, home / name)
    for rel in BATS:
        target = home / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / rel).read_bytes())
    for rel in ("bin/clm_librarian_api_runner.ps1", "bin/Q_S_task_action.ps1",
                "qsleep/bin/probe_model_service.ps1"):
        target = home / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("# inert fixture\n", encoding="utf-8")
    for name in ("start_qwen.bat", "start_bge_m3.bat", "start_bge_reranker.bat"):
        (home / "qsleep/bin" / name).write_bytes(b"@exit /b 0\r\n")
    (home / "logs").mkdir()
    return home


@pytest.mark.parametrize("rel", BATS)
def test_boot_cmd_runs_checkout_bytes_without_parse_errors(boot_tree, rel):
    trace = boot_tree / ("trace-" + Path(rel).name + ".txt")
    env = dict(os.environ, CLAUDE_MEM_HOME=str(boot_tree), CLM_PY=str(boot_tree / "python.exe"),
               APPDATA=str(boot_tree), BOOT_TRACE=str(trace),
               PATH=str(boot_tree) + os.pathsep + os.environ["PATH"])
    run = subprocess.run([os.environ["COMSPEC"], "/d", "/c", str(boot_tree / rel)],
                         cwd=boot_tree, env=env, capture_output=True, timeout=20)
    output = (run.stdout + run.stderr).decode("utf-8", errors="replace")
    assert run.returncode == 0, output
    assert "not recognized" not in output.lower(), output
    assert "unexpected" not in output.lower(), output
    calls = trace.read_text().splitlines()
    if rel in ("Q_S.bat", "toolq_startup.bat"):
        assert "schtasks.exe" in calls and "netstat.exe" in calls, (calls, output)
        assert "Composite readiness failed" not in output
        assert "API, Qwen, BGE and sparse are ready" in output
    elif rel == "qsleep/QWake.bat":
        assert "python.exe" in calls
    else:
        assert "powershell.exe" in calls


@pytest.mark.parametrize("rel", BATS)
def test_bat_checkout_and_git_attribute_require_crlf(rel):
    raw = (ROOT / rel).read_bytes()
    assert raw.count(b"\n") > 0
    assert raw.count(b"\r\n") == raw.count(b"\n"), rel
    assert b"\r\r" not in raw
    p = subprocess.run(["git", "check-attr", "eol", "--", rel], cwd=ROOT,
                       capture_output=True, text=True, check=True)
    assert p.stdout.strip().endswith(": crlf"), p.stdout
