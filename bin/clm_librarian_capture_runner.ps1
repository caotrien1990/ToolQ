$ErrorActionPreference = "Stop"

$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$env:CLAUDE_MEM_HOME = $ClaudeMemHome
$ScriptPath = Join-Path $InstallRoot "bin\clm_librarian_capture.py"
$LogDir = Join-Path $ClaudeMemHome "logs"
$LogPath = Join-Path $LogDir "librarian-capture.log"
$ClaudeRoot = Join-Path $env:USERPROFILE ".claude\projects"
$CodexRoot = Join-Path $env:USERPROFILE ".codex\sessions"

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

function Invoke-HiddenProcess {
  param(
    [Parameter(Mandatory=$true)][string]$FilePath,
    [Parameter(Mandatory=$true)][string[]]$Arguments,
    [Parameter(Mandatory=$true)][string]$StdOutPath,
    [Parameter(Mandatory=$true)][string]$StdErrPath
  )
  $psi = [System.Diagnostics.ProcessStartInfo]::new()
  $psi.FileName = $FilePath
  $psi.Arguments = (($Arguments | ForEach-Object {
    if ($_ -match '[\s"]') { '"' + ($_ -replace '"', '\"') + '"' } else { $_ }
  }) -join ' ')
  $psi.UseShellExecute = $false
  $psi.CreateNoWindow = $true
  $psi.RedirectStandardOutput = $true
  $psi.RedirectStandardError = $true
  $proc = [System.Diagnostics.Process]::new()
  $proc.StartInfo = $psi
  [void]$proc.Start()
  $stdout = $proc.StandardOutput.ReadToEnd()
  $stderr = $proc.StandardError.ReadToEnd()
  $proc.WaitForExit()
  [System.IO.File]::WriteAllText($StdOutPath, $stdout, [System.Text.UTF8Encoding]::new($false))
  [System.IO.File]::WriteAllText($StdErrPath, $stderr, [System.Text.UTF8Encoding]::new($false))
  return $proc.ExitCode
}

# PATH python is NOT the contract: it drifted to a 3.14 shim without psutil and
# deferred this writer for 7 days under ok:true. See bin\clm_python.ps1.
. (Join-Path $PSScriptRoot "clm_python.ps1")
$Python = Resolve-ClmPython
$Timestamp = Get-Date -Format "yyyy-MM-ddTHH:mm:ssK"
$StdOut = Join-Path $LogDir "librarian-capture.stdout.tmp"
$StdErr = Join-Path $LogDir "librarian-capture.stderr.tmp"
Remove-Item -LiteralPath $StdOut,$StdErr -Force -ErrorAction SilentlyContinue

# Bound this append-only log so it can never grow without limit again (it had
# reached 145MB / 3.6M lines). Keep the most recent 2000 lines when it exceeds 20MB.
try {
  if ((Test-Path -LiteralPath $LogPath) -and ((Get-Item -LiteralPath $LogPath).Length -gt 20MB)) {
    $keep = Get-Content -LiteralPath $LogPath -Tail 2000
    Set-Content -LiteralPath $LogPath -Value $keep -Encoding utf8
  }
} catch { }

"[$Timestamp] librarian capture start" | Out-File -FilePath $LogPath -Append -Encoding utf8
$ExitCode = Invoke-HiddenProcess -FilePath $Python -Arguments @($ScriptPath, "--since-days", "3", "--limit-files", "20", "--max-file-mb", "100", "--oversize-policy", "tail-window", "--skip-prune", "--claude-root", $ClaudeRoot, "--codex-root", $CodexRoot) -StdOutPath $StdOut -StdErrPath $StdErr
if (Test-Path -LiteralPath $StdOut) { Get-Content -LiteralPath $StdOut -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
if (Test-Path -LiteralPath $StdErr) { Get-Content -LiteralPath $StdErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
Remove-Item -LiteralPath $StdOut,$StdErr -Force -ErrorAction SilentlyContinue
"[$Timestamp] librarian capture end" | Out-File -FilePath $LogPath -Append -Encoding utf8
exit $ExitCode
