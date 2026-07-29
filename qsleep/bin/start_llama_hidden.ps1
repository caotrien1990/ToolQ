param(
    [string]$ExePath,
    [string]$ModelPath,
    [int]$Port,
    [int]$Ngl = 40,
    [string]$ExtraArgs = "",
    [int]$Ctx = 32768,
    [string]$FitTarget = ""
)

# Build argument list với proper escaping
$argList = @(
    "-m", "`"$ModelPath`"",
    "--host", "127.0.0.1",
    "--port", "$Port",
    "-c", "$Ctx",
    "-ngl", "$Ngl",
    "--cache-ram", "0"
)

# Mode env vars from mode_manager (low/mid/full):
#   CPU_MOE=1    -> --cpu-moe (all experts CPU, minimal VRAM)
#   N_CPU_MOE=N  -> --n-cpu-moe N (N experts on CPU, rest GPU)
if ($env:CPU_MOE -eq "1") {
    $argList += "--cpu-moe"
} elseif ($env:N_CPU_MOE) {
    $argList += "--n-cpu-moe", "$env:N_CPU_MOE"
}

# Parse ExtraArgs thành array
if ($ExtraArgs) {
    $extraArray = $ExtraArgs -split '\s+'
    $argList += $extraArray
}

# Optional GPU-fit hint (appended after ExtraArgs handling)
if ($FitTarget) {
    $argList += "--fit-target", "$FitTarget"
}

# Start process hidden
try {
    Start-Process -FilePath $ExePath -ArgumentList $argList -WindowStyle Hidden -ErrorAction Stop
    Write-Host "Started hidden on port $Port"
    exit 0
} catch {
    Write-Host "ERROR: $($_.Exception.Message)"
    exit 1
}