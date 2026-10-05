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
  $stdout = $proc.StandardOutput.ReadToEnd()
  $stderr = $proc.StandardError.ReadToEnd()
  $proc.WaitForExit()
  [System.IO.File]::WriteAllText($StdOutPath, $stdout, [System.Text.UTF8Encoding]::new($false))
  [System.IO.File]::WriteAllText($StdErrPath, $stderr, [System.Text.UTF8Encoding]::new($false))
  return $proc.ExitCode
}

# PATH python is NOT the contract: it drifted to a 3.14 shim without psutil and
# deferred distill AND vector for 7 days under ok:true. See bin\clm_python.ps1.
. (Join-Path $PSScriptRoot "clm_python.ps1")
$Python = Resolve-ClmPython
$Timestamp = Get-Date -Format "yyyy-MM-ddTHH:mm:ssK"
$env:PYTHONIOENCODING = "utf-8"
$DistillOut = Join-Path $LogDir "librarian-distill.stdout.tmp"
$DistillErr = Join-Path $LogDir "librarian-distill.stderr.tmp"
$VectorOut = Join-Path $LogDir "librarian-vector.stdout.tmp"
$VectorErr = Join-Path $LogDir "librarian-vector.stderr.tmp"
Remove-Item -LiteralPath $DistillOut,$DistillErr,$VectorOut,$VectorErr -Force -ErrorAction SilentlyContinue

"[$Timestamp] librarian distill start" | Out-File -FilePath $LogPath -Append -Encoding utf8
$DistillExitCode = Invoke-HiddenProcess -FilePath $Python -Arguments @($ScriptPath, "--limit", "500", "--max-points-per-turn", "3") -StdOutPath $DistillOut -StdErrPath $DistillErr
if (Test-Path -LiteralPath $DistillOut) { Get-Content -LiteralPath $DistillOut -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
if (Test-Path -LiteralPath $DistillErr) { Get-Content -LiteralPath $DistillErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
$VectorExitCode = Invoke-HiddenProcess -FilePath $Python -Arguments @($VectorPath, "--limit", "2000") -StdOutPath $VectorOut -StdErrPath $VectorErr
if (Test-Path -LiteralPath $VectorOut) { Get-Content -LiteralPath $VectorOut -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
if (Test-Path -LiteralPath $VectorErr) { Get-Content -LiteralPath $VectorErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
Remove-Item -LiteralPath $DistillOut,$DistillErr,$VectorOut,$VectorErr -Force -ErrorAction SilentlyContinue
"[$Timestamp] librarian distill end" | Out-File -FilePath $LogPath -Append -Encoding utf8
if ($DistillExitCode -ne 0) { exit $DistillExitCode }
exit $VectorExitCode
