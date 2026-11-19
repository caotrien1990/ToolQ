$ErrorActionPreference = "Stop"

$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$env:CLAUDE_MEM_HOME = $ClaudeMemHome
$ScriptPath = Join-Path $InstallRoot "bin\clm_librarian_distill.py"
$VectorPath = Join-Path $InstallRoot "bin\clm_librarian_vector.py"
$LogDir = Join-Path $ClaudeMemHome "logs"
$LogPath = Join-Path $LogDir "librarian-distill.log"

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
  $stdoutTask = $proc.StandardOutput.ReadToEndAsync()
  $stderrTask = $proc.StandardError.ReadToEndAsync()
  $proc.WaitForExit()
  $stdout = $stdoutTask.GetAwaiter().GetResult()
  $stderr = $stderrTask.GetAwaiter().GetResult()
  [System.IO.File]::WriteAllText($StdOutPath, $stdout, [System.Text.UTF8Encoding]::new($false))
  [System.IO.File]::WriteAllText($StdErrPath, $stderr, [System.Text.UTF8Encoding]::new($false))
  return $proc.ExitCode
}

function Invoke-WriterProcess {
  param(
    [string]$FilePath, [string[]]$Arguments,
    [string]$StdOutPath, [string]$StdErrPath,
    [ValidateRange(0,360)][int]$WaitBudgetSec = 360
  )
  # A rejected child has exited and released its singleton before we wait.
  # Retry admission only; never replay actual work or a failed mutation.
  $clock = [Diagnostics.Stopwatch]::StartNew()
  while ($true) {
    $code = Invoke-HiddenProcess -FilePath $FilePath -Arguments $Arguments -StdOutPath $StdOutPath -StdErrPath $StdErrPath
    if ($code -ne 0) { return $code }
    try { $result = Get-Content -LiteralPath $StdOutPath -Raw | ConvertFrom-Json -ErrorAction Stop }
    catch { return $code }
    if ($result.skipped_overlap -ne $true) { return $code }
    $left = $WaitBudgetSec - $clock.Elapsed.TotalSeconds
    if ($left -le 0) {
      "writer admission deferred after $WaitBudgetSec seconds" | Out-File -FilePath $LogPath -Append -Encoding utf8
      return 75
    }
    Start-Sleep -Seconds ([Math]::Min(15, [Math]::Ceiling($left)))
  }
}
# PATH python is NOT the contract: it drifted to a 3.14 shim without psutil and
# deferred distill AND vector for 7 days under ok:true. See bin\clm_python.ps1.
. (Join-Path $PSScriptRoot "clm_python.ps1")
$Python = Resolve-ClmPython
$Timestamp = Get-Date -Format "yyyy-MM-ddTHH:mm:ssK"
$env:PYTHONIOENCODING = "utf-8"
# CD-P2 per-fragment anchor fix (2026-11-19, ANCHOR_CLAIM_OPE verified):
# enable JIT symbol anchoring at distill-insert time. Rollback = set the
# two flags back to "0" (flags-off path is a byte-identical no-op). The
# DTO is kept fresh by clm_cd_maintenance; the D2 live-file cross-check
# guards revision drift before any stamp.
$env:CODE_MEMORY_GRAPH_ANCHOR = "1"
$env:CODE_MEMORY_GRAPH_ENABLED = "1"
$env:CODE_MEMORY_GRAPH_DTO_PATH = Join-Path $InstallRoot "dto\toola_orchestrator_cbm_graph_current.json"
$DistillOut = Join-Path $LogDir "librarian-distill.stdout.tmp"
$DistillErr = Join-Path $LogDir "librarian-distill.stderr.tmp"
$VectorOut = Join-Path $LogDir "librarian-vector.stdout.tmp"
$VectorErr = Join-Path $LogDir "librarian-vector.stderr.tmp"
Remove-Item -LiteralPath $DistillOut,$DistillErr,$VectorOut,$VectorErr -Force -ErrorAction SilentlyContinue

# Metrics has its own bounded read transaction. Run it before the write pipeline:
# overlap/failed distill or a long vector pass must not suppress fresh telemetry.
$MetricsOut = Join-Path $LogDir "librarian-metrics.stdout.tmp"
$MetricsErr = Join-Path $LogDir "librarian-metrics.stderr.tmp"
$MetricsPath = Join-Path $InstallRoot "scripts\metrics_snapshot.py"
$MetricsExitCode = Invoke-HiddenProcess -FilePath $Python -Arguments @($MetricsPath, "--scheduled-readonly") -StdOutPath $MetricsOut -StdErrPath $MetricsErr
"[$Timestamp] metrics exit=$MetricsExitCode" | Out-File -FilePath $LogPath -Append -Encoding utf8
Get-Content -LiteralPath $MetricsOut,$MetricsErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8

"[$Timestamp] librarian distill start" | Out-File -FilePath $LogPath -Append -Encoding utf8
$DistillExitCode = Invoke-WriterProcess -FilePath $Python -Arguments @($ScriptPath, "--limit", "500", "--max-points-per-turn", "3") -StdOutPath $DistillOut -StdErrPath $DistillErr
if (Test-Path -LiteralPath $DistillOut) { Get-Content -LiteralPath $DistillOut -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
if (Test-Path -LiteralPath $DistillErr) { Get-Content -LiteralPath $DistillErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
$VectorExitCode = Invoke-WriterProcess -FilePath $Python -Arguments @($VectorPath, "--limit", "2000") -StdOutPath $VectorOut -StdErrPath $VectorErr
if (Test-Path -LiteralPath $VectorOut) { Get-Content -LiteralPath $VectorOut -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
if (Test-Path -LiteralPath $VectorErr) { Get-Content -LiteralPath $VectorErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
Remove-Item -LiteralPath $DistillOut,$DistillErr,$VectorOut,$VectorErr -Force -ErrorAction SilentlyContinue
"[$Timestamp] librarian distill end" | Out-File -FilePath $LogPath -Append -Encoding utf8
if ($DistillExitCode -ne 0) { exit $DistillExitCode }
exit $VectorExitCode
