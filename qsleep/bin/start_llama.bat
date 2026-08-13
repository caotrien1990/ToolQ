@echo off
REM A1 guard: this build runs generation on the LTNAI cloud gateway, so a local Qwen is
REM pure VRAM cost - a Q3_K_M 35B leaves nothing for BGE-M3 on :8089 that retrieval needs.
REM Q_S.bat already skips start_qwen.bat on this marker; this is the last choke point for
REM every OTHER caller (QSleep.bat, measure_vram.py, manual runs).
REM Delete qsleep\ledger\qbackend_cloud.flag to run a genuine local build.
if exist "%~dp0..\ledger\qbackend_cloud.flag" (
    echo [Qwen] SKIP: cloud-only build; VRAM reserved for BGE-M3 :8089
    exit /b 0
)
REM === Qwen Generative Server Launcher (HIDDEN WINDOW) ===
set "MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
set "EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"

if not exist "%MODEL%" (
    echo [Qwen] ERROR: Model not found: %MODEL%
    exit /b 1
)

REM Port 8088: LISTENING alone is NOT enough (root-cause #2, Anh 13-07).
REM A hung/zombie llama-server keeps the port LISTENING but never serves, and
REM the old "skip on LISTENING" meant QWake could never restart it. Probe the
REM health endpoint; only skip when it is a real OpenAI /v1/models response.
REM Foreign holders (Premiere CEPHtmlEngine) answer HTTP 200 with an empty body,
REM so verify the JSON actually contains "models", else kill + restart.
netstat -ano | findstr ":8088 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    curl -s --max-time 8 "http://127.0.0.1:8088/v1/models" > "%TEMP%\qwen_probe_8088.json" 2>nul
    findstr /C:"models" "%TEMP%\qwen_probe_8088.json" >nul 2>&1
    if not errorlevel 1 (
        echo [Qwen] Healthy on :8088 - skip
        exit /b 0
    )
    echo [Qwen] :8088 LISTENING but NOT an OpenAI model endpoint - killing zombie/foreign then restart
    del "%TEMP%\qwen_probe_8088.json" >nul 2>&1
    for /f "tokens=5" %%p in ('netstat -ano ^| findstr ":8088 " ^| findstr "LISTENING"') do taskkill /F /PID %%p >nul 2>&1
    ping -n 3 127.0.0.1 >nul
)

REM Dùng PowerShell script ẩn hoàn toàn window (doc: start_llama_hidden.ps1).
REM -Ngl 40 = partial GPU offload (Qwen3.6-35B 15.94GB fits 16GB GPU via partial).
REM CPU_MOE/N_CPU_MOE env (set by mode_manager) is read inside the .ps1 -> --cpu-moe/--n-cpu-moe.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%EXE%" -ModelPath "%MODEL%" -Port 8088 -Ngl 40

echo [Qwen] Started hidden on :8088 (waiting for model load)
REM 2026-07-11 fix: timeout /nobreak needs console stdin; ping does not.
REM Retry up to 120s (35B partial offload loads slowly).
set "_UP="
for /L %%i in (1,1,24) do (
    if not defined _UP (
        ping -n 6 127.0.0.1 >nul
        netstat -ano | findstr ":8088 " | findstr "LISTENING" >nul 2>&1
        if not errorlevel 1 set "_UP=1"
    )
)
if not defined _UP (
    echo [Qwen] WARNING: Port 8088 not listening after 120s
    exit /b 1
) else (
    echo [Qwen] OK: Port 8088 is listening (hidden)
    exit /b 0
)