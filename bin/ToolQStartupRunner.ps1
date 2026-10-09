# FixQ-2607 - hidden launcher for the ToolQ logon startup.
#
# The ToolQ-AutoStart task ran `cmd.exe /c toolq_startup.bat` directly, so Task
# Scheduler opened a visible console at every logon and kept it up for as long as
# Q_S.bat took to bring the API, Qwen and BGE servers online. Same treatment as the
# other ToolQ tasks: wscript -> hidden PowerShell -> child with CreateNoWindow, and
# the output lands in a log instead of on the desktop.
$ErrorActionPreference = "Stop"

$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$env:CLAUDE_MEM_HOME = $MemHome
$Bat    = Join-Path $InstallRoot "toolq_startup.bat"
$LogDir = Join-Path $MemHome "logs"
$Log    = Join-Path $LogDir "toolq_startup.log"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

$psi = [System.Diagnostics.ProcessStartInfo]::new()
$psi.FileName               = "$env:ComSpec"
$psi.Arguments              = '/c "' + $Bat + '"'
$psi.WorkingDirectory       = $MemHome
$psi.UseShellExecute        = $false
$psi.CreateNoWindow         = $true
$psi.RedirectStandardOutput = $true
$psi.RedirectStandardError  = $true

$proc = [System.Diagnostics.Process]::new()
$proc.StartInfo = $psi
[void]$proc.Start()
# Fix 2026-10-09: was ReadToEnd deadlock. Now timeout 60s.
if (-not $proc.WaitForExit(60000)) {
  try { $proc.Kill(); $proc.WaitForExit(5000) } catch { }
  $stdout = ""
  $stderr = "TIMEOUT after 60s"
} else {
  $stdout = $proc.StandardOutput.ReadToEnd()
  $stderr = $proc.StandardError.ReadToEnd()
}

$stamp = Get-Date -Format "yyyy-MM-ddTHH:mm:ssK"
"[$stamp] toolq_startup exit=$($proc.ExitCode)" | Out-File -FilePath $Log -Append -Encoding utf8
if ($stdout) { $stdout | Out-File -FilePath $Log -Append -Encoding utf8 }
if ($stderr) { $stderr | Out-File -FilePath $Log -Append -Encoding utf8 }

# Immediate supervisor tick at logon; code belongs to the installation.
$Supervisor = Join-Path $InstallRoot "bin\clm_service_supervisor.ps1"
try {
    $supervisorArgs = @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ('"{0}"' -f $Supervisor))
    Start-Process -FilePath "powershell.exe" -ArgumentList $supervisorArgs -WindowStyle Hidden | Out-Null
    $supervisorStatus = "supervisor launched hidden"
} catch {
    $supervisorStatus = "supervisor launch FAILED: $($_.Exception.Message)"
}
try {
    "[$stamp] $supervisorStatus" | Out-File -FilePath $Log -Append -Encoding utf8
} catch {
    Write-Warning "supervisor log FAILED: $($_.Exception.Message)"
}
exit $proc.ExitCode
