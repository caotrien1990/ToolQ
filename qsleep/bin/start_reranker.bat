@echo off
setlocal enabledelayedexpansion
REM Reranker launcher. Readiness means /v1/models returns the expected model id,
REM not merely that an arbitrary process owns TCP 8091.
set "RERANK_MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\qwen3-reranker-0.6b-q8_0.gguf"
set "RERANK_EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"
set "RERANK_EXPECTED=qwen3-reranker-0.6b-q8_0.gguf"

call :probe_model
if not errorlevel 1 (
    echo [reranker] Expected model is already healthy on :8091
    exit /b 0
)

if not exist "%RERANK_MODEL%" (
    echo [reranker] ERROR: Model not found: %RERANK_MODEL%
    exit /b 1
)
if not exist "%RERANK_EXE%" (
    echo [reranker] ERROR: Server executable not found: %RERANK_EXE%
    exit /b 1
)

netstat -ano | findstr ":8091 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    echo [reranker] ERROR: Port 8091 is occupied but expected model identity is unavailable
    exit /b 2
)

echo [reranker] Starting expected model hidden via PowerShell...
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%RERANK_EXE%" -ModelPath "%RERANK_MODEL%" -Port 8091 -Ngl 99 -Ctx 4096 -FitTarget "1024" -ExtraArgs "--reranking --pooling rank --embd-normalize -1"
if errorlevel 1 (
    echo [reranker] ERROR: Launcher returned exit=%ERRORLEVEL%
    exit /b 1
)

echo [reranker] Launch command sent; waiting for identity readiness...
set "_UP="
for /L %%i in (1,1,12) do (
    if not defined _UP (
        ping -n 6 127.0.0.1 >nul
        call :probe_model
        if !ERRORLEVEL! EQU 0 set "_UP=1"
    )
)
if not defined _UP (
    echo [reranker] ERROR: Expected model did not become ready on :8091 within 60s
    exit /b 1
)

echo [reranker] Expected model healthy on :8091
exit /b 0

:probe_model
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop';try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:8091/v1/models' -TimeoutSec 5;$match=$false;foreach($m in @($r.data)){if(([string]$m.id) -eq '%RERANK_EXPECTED%'){$match=$true}};if($match){exit 0};exit 2}catch{exit 1}" >nul 2>&1
exit /b %ERRORLEVEL%