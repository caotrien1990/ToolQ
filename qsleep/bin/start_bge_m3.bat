@echo off
setlocal enabledelayedexpansion
REM BGE-M3 launcher. Readiness means /v1/models returns the expected model id,
REM not merely that an arbitrary process owns TCP 8089.
set "BGE_MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\bge-m3-Q8_0.gguf"
set "BGE_EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"
set "BGE_EXPECTED=bge-m3-Q8_0.gguf"

call :probe_model
if not errorlevel 1 (
    echo [bge-m3] Expected model is already healthy on :8089
    exit /b 0
)

if not exist "%BGE_MODEL%" (
    echo [bge-m3] ERROR: Model not found: %BGE_MODEL%
    exit /b 1
)
if not exist "%BGE_EXE%" (
    echo [bge-m3] ERROR: Server executable not found: %BGE_EXE%
    exit /b 1
)

netstat -ano | findstr ":8089 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    echo [bge-m3] ERROR: Port 8089 is occupied but expected model identity is unavailable
    exit /b 2
)

echo [bge-m3] Starting expected model hidden via PowerShell...
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%BGE_EXE%" -ModelPath "%BGE_MODEL%" -Port 8089 -ExtraArgs "--embedding"
if errorlevel 1 (
    echo [bge-m3] ERROR: Launcher returned exit=%ERRORLEVEL%
    exit /b 1
)

echo [bge-m3] Launch command sent; waiting for identity readiness...
set "_UP="
for /L %%i in (1,1,12) do (
    if not defined _UP (
        ping -n 6 127.0.0.1 >nul
        call :probe_model
        if !ERRORLEVEL! EQU 0 set "_UP=1"
    )
)
if not defined _UP (
    echo [bge-m3] ERROR: Expected model did not become ready on :8089 within 60s
    exit /b 1
)

echo [bge-m3] Expected model healthy on :8089
exit /b 0

:probe_model
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop';try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:8089/v1/models' -TimeoutSec 5;$match=$false;foreach($m in @($r.data)){if(([string]$m.id) -eq '%BGE_EXPECTED%'){$match=$true}};if($match){exit 0};exit 2}catch{exit 1}" >nul 2>&1
exit /b %ERRORLEVEL%
