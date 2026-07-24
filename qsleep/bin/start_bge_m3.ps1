$modelPath = "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\bge-m3-Q8_0.gguf"
$exePath = "C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"

if (-not (Test-Path $modelPath)) {
    Write-Host "[bge-m3] ERROR: Model not found: $modelPath"
    exit 1
}

# Check port
$portInUse = Get-NetTCPConnection -LocalPort 8089 -ErrorAction SilentlyContinue
if ($portInUse) {
    Write-Host "[bge-m3] Already running on :8089 - skip"
    exit 0
}

# Start hidden
$argList = @(
    "-m", "$modelPath",
    "--embedding",
    "--port", "8089",
    "--host", "127.0.0.1",
    "-c", "8192",
    "-ngl", "99",
    "--cache-ram", "0"
)

Start-Process -FilePath $exePath -ArgumentList $argList -WindowStyle Hidden
Write-Host "[bge-m3] Started hidden on :8089"

# Wait and verify
Start-Sleep -Seconds 5
$check = Get-NetTCPConnection -LocalPort 8089 -ErrorAction SilentlyContinue
if ($check) {
    Write-Host "[bge-m3] OK: Port 8089 is listening (hidden)"
    exit 0
} else {
    Write-Host "[bge-m3] WARNING: Port 8089 not listening after 5s"
    exit 1
}
