$modelPath = "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3-Coder-30B-A3B-Instruct-Q3_K_M.gguf"
$exePath = "C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"

if (-not (Test-Path $modelPath)) {
    Write-Host "[Qwen] ERROR: Model not found: $modelPath"
    exit 1
}

# Check port
$portInUse = Get-NetTCPConnection -LocalPort 8188 -ErrorAction SilentlyContinue
if ($portInUse) {
    Write-Host "[Qwen] Already running on :8188 - skip"
    exit 0
}

# Start hidden
$argList = @(
    "-m", "$modelPath",
    "--jinja",
    "-c", "8192",
    "--host", "127.0.0.1",
    "--port", "8188",
    "--temp", "0.5",
    "-ngl", "20",
    "--cache-ram", "0"
)

Start-Process -FilePath $exePath -ArgumentList $argList -WindowStyle Hidden
Write-Host "[Qwen] Started hidden on :8188"

# Wait and verify
Start-Sleep -Seconds 8
$check = Get-NetTCPConnection -LocalPort 8188 -ErrorAction SilentlyContinue
if ($check) {
    Write-Host "[Qwen] OK: Port 8188 is listening (hidden)"
    exit 0
} else {
    Write-Host "[Qwen] WARNING: Port 8188 not listening after 8s"
    exit 1
}
