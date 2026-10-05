# Hidden runner for the code-distill maintenance scheduled task
# (ClaudeMemLibrarianCodeDistillMaintenance). Invoked via clm_run_hidden.vbs so
# no console flashes. Runs bin/clm_cd_maintenance.py and appends the JSON line to
# logs/cd_maintenance.log. Errors are logged AND surfaced as this runner's exit
# code, so clm_run_hidden.vbs /wait reports them as the task's LastTaskResult.
$ErrorActionPreference = "Stop"

$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent (Split-Path -Parent $PSCommandPath) }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$env:CLAUDE_MEM_HOME = $MemHome
$Script = Join-Path $InstallRoot "bin\clm_cd_maintenance.py"
$LogDir = Join-Path $MemHome "logs"
$Log    = Join-Path $LogDir "cd_maintenance.log"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

# I2 độc lập hermes (2026-08-14, Anh): dùng base CPython 3.11 của uv trực tiếp —
# KHÔNG còn trỏ hermes-agent\venv (hermes có thể bị gỡ). Đây chính là base mà venv
# stub của hermes chỉ wrap quanh (xem QnightResidentRunner.ps1 / IdleWatcherRunner.ps1).
# Fallback py/python trên PATH nếu base uv vắng.
$Py = "C:\Users\ADMIN\AppData\Roaming\uv\python\cpython-3.11-windows-x86_64-none\python.exe"
if (-not (Test-Path -LiteralPath $Py)) {
    $pc = Get-Command py -ErrorAction SilentlyContinue
    if (-not $pc) { $pc = Get-Command python -ErrorAction SilentlyContinue }
    $Py = if ($pc) { $pc.Source } else { "py" }
}

$psi = [System.Diagnostics.ProcessStartInfo]::new()
$psi.FileName               = $Py
$psi.Arguments              = '"' + $Script + '"'
$psi.WorkingDirectory       = (Join-Path $InstallRoot "bin")
$psi.UseShellExecute        = $false
$psi.CreateNoWindow         = $true
$psi.RedirectStandardOutput = $true
$psi.RedirectStandardError  = $true

$stamp = Get-Date -Format "yyyy-MM-ddTHH:mm:ssK"
$code = 1
try {
    $proc = [System.Diagnostics.Process]::new()
    $proc.StartInfo = $psi
    [void]$proc.Start()
    $out = $proc.StandardOutput.ReadToEnd()
    $err = $proc.StandardError.ReadToEnd()
    $proc.WaitForExit()
    $code = $proc.ExitCode
    "[$stamp] cd_maintenance exit=$code" | Out-File -FilePath $Log -Append -Encoding utf8
    if ($out) { $out.Trim() | Out-File -FilePath $Log -Append -Encoding utf8 }
    if ($err) { "[stderr] $($err.Trim())" | Out-File -FilePath $Log -Append -Encoding utf8 }
} catch {
    "[$stamp] cd_maintenance FATAL $($_.Exception.Message)" | Out-File -FilePath $Log -Append -Encoding utf8
}

# B12: exit with the child's code (1 when the launch itself died) so that
# clm_run_hidden.vbs /wait turns it into an honest LastTaskResult. Nothing else
# consumes this runner's exit code; logging behaviour is unchanged.
exit $code
