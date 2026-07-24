param(
    [int]$QSleepMax = 24,
    [int]$MaxRetries = 2,
    [string]$GpuMode = "mid",
    [int]$TimeoutMinutes = 480,
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$ToolQ = "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ"
$Runner = Join-Path $ToolQ "qsleep\bin\clm_qnight_runner.py"
$OutDir = "D:\BR\ToolQ_QSleep_Audit_20260627\run_logs"
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

$attempt = 0
while ($attempt -le $MaxRetries) {
    $attempt += 1
    $stamp = Get-Date -Format "yyyyMMdd-HHmmss"
    $log = Join-Path $OutDir "qnight_attempt_${attempt}_${stamp}.log"
    Write-Output "[qnight-wrapper] attempt=$attempt log=$log"

    $args = @(
        $Runner,
        "--gpu-mode", $GpuMode,
        "--qsleep-max", "$QSleepMax",
        "--qsleep-max-audit-fails", "5",
        "--qsleep-hermes-timeout-sec", "1200"
    )

    if ($DryRun) {
        Write-Output "[qnight-wrapper] dry-run command: python $($args -join ' ')"
        exit 0
    }

    $errLog = "$log.err"
    try {
        $proc = Start-Process -FilePath "python" -ArgumentList $args -RedirectStandardOutput $log -RedirectStandardError $errLog -PassThru -WindowStyle Hidden
        $finished = $proc.WaitForExit($TimeoutMinutes * 60 * 1000)
        if (-not $finished) {
            Write-Output "[qnight-wrapper] timeout after ${TimeoutMinutes}m; killing pid=$($proc.Id)"
            Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue
            $code = 124
        } else {
            $code = $proc.ExitCode
        }
        if (Test-Path $errLog) {
            Add-Content -Path $log -Value "`n--- STDERR ---"
            Get-Content $errLog -Raw -ErrorAction SilentlyContinue | Add-Content -Path $log
            Remove-Item $errLog -Force -ErrorAction SilentlyContinue
        }
    } catch {
        $code = 125
        Add-Content -Path $log -Value ("[qnight-wrapper] launch_error: " + $_.Exception.Message)
    }
    Write-Output "[qnight-wrapper] exit=$code"

    if ($code -eq 0) {
        exit 0
    }

    if ($attempt -gt $MaxRetries) {
        Write-Output "[qnight-wrapper] failed after $attempt attempts"
        exit $code
    }
}
