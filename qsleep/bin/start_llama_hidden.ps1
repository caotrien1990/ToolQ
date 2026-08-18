param(
    [string]$ExePath,
    [string]$ModelPath,
    [int]$Port,
    [int]$Ngl = 40,
    [string]$ExtraArgs = "",
    [int]$Ctx = 32768,
    [string]$FitTarget = "",
    [string]$MmprojPath = ""
)

# R (2026-08-12): PowerShell 5.1 `Start-Process -ArgumentList <array>` mangles array
# elements that carry embedded quotes around a space-bearing path (the model lives under
# "D:\0. TRIEN\..."). llama-server then saw the path split into broken argv and exited
# immediately with `error: invalid argument: TRIEN\1.` - a SILENT failure because the old
# launcher never captured the server's stderr. Two fixes:
#   1. Build ONE argument STRING with the model path double-quoted inline, so the
#      space-path survives as a single token (verified working against llama-server 9726).
#   2. Redirect stdout/stderr to a per-port log so a failed load is diagnosable, not silent.

$argString = "-m `"$ModelPath`" --host 127.0.0.1 --port $Port -c $Ctx -ngl $Ngl --cache-ram 0"

# Mode env vars from mode_manager (low/mid/full):
#   CPU_MOE=1    -> --cpu-moe   (all MoE experts on CPU, minimal VRAM; needed because the
#                                21.7GB model does not fit the 16GB GPU)
#   N_CPU_MOE=N  -> --n-cpu-moe N (N expert layers on CPU, the rest on GPU)
if ($env:CPU_MOE -eq "1") {
    # CPU_MOE means ALL MoE experts on CPU — no GPU layers needed.
    # Override -ngl Ngl to 0 so we don't double-book VRAM (hybrid + cpu-moe).
    $argString = $argString -replace '-ngl \d+', '-ngl 0'
    $argString += " --cpu-moe"
    # 2026-08-14 (Anh: ToolQ CPU <=50%): cap CPU threads so low-mode Qwen (experts
    # on CPU) does not saturate all 20 physical cores and starve the reranker /
    # Premiere. ~50% of physical cores. Override via QWEN_CPU_THREADS.
    $_qthr = if ($env:QWEN_CPU_THREADS) { $env:QWEN_CPU_THREADS } else { "10" }
    $argString += " --threads $_qthr --threads-batch $_qthr"
} elseif ($env:N_CPU_MOE) {
    $argString += " --n-cpu-moe $env:N_CPU_MOE"
}

if ($ExtraArgs) { $argString += " $ExtraArgs" }
# Vision (2026-08-18): quote the mmproj path inline exactly like -m ModelPath so
# the space-bearing ".MODELS" path survives as one argv token. --mmproj-offload
# puts the ~0.88GB CLIP tower on GPU (mmproj is small; --cpu-moe keeps experts on CPU).
if ($MmprojPath) { $argString += " --mmproj `"$MmprojPath`" --mmproj-offload" }
if ($FitTarget) { $argString += " --fit-target $FitTarget" }

# Post-mortem logs: one file per port, overwritten each launch (no spam accumulation).
$logDir = Join-Path $PSScriptRoot "..\ledger"
$errLog = Join-Path $logDir ("llama_server_{0}.err.log" -f $Port)
$outLog = Join-Path $logDir ("llama_server_{0}.out.log" -f $Port)

try {
    Start-Process -FilePath $ExePath -ArgumentList $argString `
        -RedirectStandardError $errLog -RedirectStandardOutput $outLog `
        -WindowStyle Hidden -ErrorAction Stop
    Write-Host "Started hidden on port $Port"
    Write-Host "args: $argString"
    exit 0
} catch {
    Write-Host "ERROR: $($_.Exception.Message)"
    exit 1
}
