@echo off
REM === BGE-M3 Embedding Server Launcher ===
REM Tách riêng để tránh ^ continuation bug với path có dấu cách
REM Chạy độc lập hoặc được gọi từ Q_S.bat

set "MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\bge-m3-Q8_0.gguf"
set "EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"

if not exist "%MODEL%" (
    echo [bge-m3] ERROR: Model not found: %MODEL%
    exit /b 1
)

REM Kiểm tra port 8089 đã có process chưa
netstat -ano | findstr ":8089 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    echo [bge-m3] Already running on :8089 - skip
    exit /b 0
)

REM GỘP THÀNH 1 DÒNG DUY NHẤT (KHÔNG dùng ^)
start "bge-m3-embed" /min "%EXE%" -m "%MODEL%" --embedding --port 8089 --host 127.0.0.1 -c 8192 -ngl 99 --cache-ram 0

echo [bge-m3] Started on :8089 (waiting for model load)
REM 2026-07-11 fix: timeout /nobreak needs console stdin; ping does not.
set "_UP="
for /L %%i in (1,1,12) do (
    if not defined _UP (
        ping -n 6 127.0.0.1 >nul
        netstat -ano | findstr ":8089 " | findstr "LISTENING" >nul 2>&1
        if not errorlevel 1 set "_UP=1"
    )
)
if not defined _UP (
    echo [bge-m3] WARNING: Port 8089 not listening after 60s
    exit /b 1
) else (
    echo [bge-m3] OK: Port 8089 is listening
    exit /b 0
)