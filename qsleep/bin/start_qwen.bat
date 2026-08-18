@echo off
setlocal enabledelayedexpansion
REM Cloud-mode guard (2026-07-17): khi Q Agent gateway so huu :8188 (marker
REM qbackend_mode.json mode=cloud) thi KHONG khoi dong Qwen local — moi caller
REM van goi :8188 nhu cu, prompt duoc Q dieu phoi len cloud.
if exist "%~dp0..\ledger\qbackend_mode.json" (
    findstr /C:"\"mode\": \"cloud\"" "%~dp0..\ledger\qbackend_mode.json" >nul 2>&1
    if not errorlevel 1 (
        echo [Qwen] Cloud mode active - Q Agent gateway owns :8188, skip local Qwen
        exit /b 0
    )
)
REM Qwen launcher. Readiness means /v1/models returns the expected model id,
REM not merely that an arbitrary process owns TCP 8188.
set "QWEN_MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
set "QWEN_MMPROJ=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\mmproj-F16.gguf"
set "QWEN_EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"
set "QWEN_EXPECTED=Qwen3.6-35B-A3B-MXFP4_MOE.gguf"

call :probe_model
if not errorlevel 1 (
    echo [Qwen] Expected model is already healthy on :8188
    exit /b 0
)

if not exist "%QWEN_MODEL%" (
    echo [Qwen] ERROR: Model not found: %QWEN_MODEL%
    exit /b 1
)
if not exist "%QWEN_EXE%" (
    echo [Qwen] ERROR: Server executable not found: %QWEN_EXE%
    exit /b 1
)

REM Port 8188: LISTENING alone is NOT proof of a healthy Qwen. A foreign holder
REM (e.g. Adobe Premiere CEPHtmlEngine, or a wedged zombie llama) can own the
REM socket and answer 404/empty, which is exactly what silently broke metadata /
REM /ask / vision (2026-08-18). The probe_model above already confirmed the
REM expected model is NOT healthy, so anything holding :8188 now is foreign or
REM dead — reclaim it instead of giving up. This is the fix that makes the port
REM conflict self-heal (previously only start_llama.bat killed foreign holders,
REM but the supervisor/Q_S launch this script, so the kill never ran).
netstat -ano | findstr ":8188 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    echo [Qwen] :8188 occupied but NOT a healthy Qwen endpoint - reclaiming foreign/zombie holder
    for /f "tokens=5" %%p in ('netstat -ano ^| findstr ":8188 " ^| findstr "LISTENING"') do taskkill /F /PID %%p >nul 2>&1
    ping -n 3 127.0.0.1 >nul
)

echo [Qwen] Starting expected model hidden via PowerShell...
REM Fix 2026-08-13 (Anh): default to LOW VRAM at logon. This logon Qwen launcher
REM (Q_S.bat -> start_qwen.bat) hardcoded -Ngl 40 = partial GPU offload ~15.94GB VRAM
REM spike at every logon. ToolQ is locked to low (mode_manager MODE_LOCKED_LOW_ONLY),
REM so force CPU_MOE=1 -> start_llama_hidden.ps1 emits -ngl 0 --cpu-moe (experts on CPU).
set "CPU_MOE=1"
REM Vision (2026-08-18 Anh): load Qwen-VL projector so :8188 accepts images.
REM --mmproj-offload puts the ~0.88GB CLIP tower on GPU while --cpu-moe keeps the
REM MoE experts on CPU (low-mode -ngl 0 unchanged). Only if the mmproj file exists.
if exist "%QWEN_MMPROJ%" (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8188 -Ngl 0 -MmprojPath "%QWEN_MMPROJ%" -ExtraArgs "--jinja --temp 0.5"
) else (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8188 -Ngl 0 -ExtraArgs "--jinja --temp 0.5"
)
if errorlevel 1 (
    echo [Qwen] ERROR: Launcher returned exit=%ERRORLEVEL%
    exit /b 1
)

echo [Qwen] Launch command sent; waiting for identity readiness...
set "_UP="
for /L %%i in (1,1,24) do (
    if not defined _UP (
        ping -n 6 127.0.0.1 >nul
        call :probe_model
        if !ERRORLEVEL! EQU 0 set "_UP=1"
    )
)
if not defined _UP (
    echo [Qwen] ERROR: Expected model did not become ready on :8188 within 120s
    exit /b 1
)

echo [Qwen] Expected model healthy on :8188
exit /b 0

:probe_model
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop';try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:8188/v1/models' -TimeoutSec 5;$match=$false;foreach($m in @($r.data)){if(([string]$m.id) -eq '%QWEN_EXPECTED%'){$match=$true}};if($match){exit 0};exit 2}catch{exit 1}" >nul 2>&1
exit /b %ERRORLEVEL%
