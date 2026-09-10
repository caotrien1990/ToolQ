@echo off
setlocal EnableExtensions EnableDelayedExpansion
REM Canonical Qwen launcher. It never replaces an unknown/foreign/ready owner.
set "QWEN_MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
set "QWEN_MMPROJ=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\mmproj-F16.gguf"
set "QWEN_EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"
set "QWEN_EXPECTED=Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
set "BACKEND_FLAG=%~dp0..\ledger\qbackend_cloud.flag"
set "BACKEND_MODE=%~dp0..\ledger\qbackend_mode.json"
set "RECOVER_PID="
set "RECOVER_GENERATION="
set "RECOVER_MODEL="

:parse_args
if "%~1"=="" goto :args_done
if /I "%~1"=="--recover-pid" goto :arg_recover_pid
if /I "%~1"=="--recover-generation" goto :arg_recover_generation
if /I "%~1"=="--expected-model" goto :arg_expected_model
echo [Qwen] ERROR: Unknown launcher argument: %~1
exit /b 64

:arg_recover_pid
if "%~2"=="" exit /b 64
set "RECOVER_PID=%~2"
shift
shift
goto :parse_args

:arg_recover_generation
if "%~2"=="" exit /b 64
set "RECOVER_GENERATION=%~2"
shift
shift
goto :parse_args

:arg_expected_model
if "%~2"=="" exit /b 64
set "RECOVER_MODEL=%~2"
shift
shift
goto :parse_args

:args_done
set "_RECOVERY_COUNT=0"
if defined RECOVER_PID set /a _RECOVERY_COUNT+=1
if defined RECOVER_GENERATION set /a _RECOVERY_COUNT+=1
if defined RECOVER_MODEL set /a _RECOVERY_COUNT+=1
if not "%_RECOVERY_COUNT%"=="0" if not "%_RECOVERY_COUNT%"=="3" (
    echo [Qwen] ERROR: Recovery requires PID, generation, and expected model together.
    exit /b 64
)
if defined RECOVER_MODEL if /I not "%RECOVER_MODEL%"=="%QWEN_EXPECTED%" (
    echo [Qwen] REFUSE: recovery model does not match canonical Qwen identity.
    exit /b 65
)
set "QWEN_NGL=0"
if defined N_CPU_MOE set "QWEN_NGL=40"
if not defined CPU_MOE if not defined N_CPU_MOE set "CPU_MOE=1"
if "%CPU_MOE%"=="1" set "QWEN_NGL=0"

REM Both historical backend markers are interpreted here, and nowhere in the shim.
if exist "%BACKEND_FLAG%" (
    echo [Qwen] Cloud-only build marker active - skip local Qwen.
    exit /b 0
)
if exist "%BACKEND_MODE%" (
    powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop';try{$m=Get-Content -LiteralPath '%BACKEND_MODE%' -Raw | ConvertFrom-Json;if(([string]$m.mode) -ieq 'cloud'){exit 0}}catch{};exit 1" >nul 2>&1
    if not errorlevel 1 (
        echo [Qwen] Cloud gateway mode active - skip local Qwen.
        exit /b 0
    )
)

if not exist "%QWEN_MODEL%" (
    echo [Qwen] ERROR: Model not found: %QWEN_MODEL%
    exit /b 1
)
if not exist "%QWEN_EXE%" (
    echo [Qwen] ERROR: Server executable not found: %QWEN_EXE%
    exit /b 1
)

call :probe_model
set "_MODEL_RC=!ERRORLEVEL!"
if "!_MODEL_RC!"=="0" goto :already_ready

call :invoke_hidden
set "_LAUNCH_RC=!ERRORLEVEL!"
if "!_LAUNCH_RC!"=="10" (
    echo [Qwen] Confirmed Loading model on exact owner - leave it running.
    exit /b 0
)
if not "!_LAUNCH_RC!"=="0" (
    echo [Qwen] ERROR: Hidden launcher refused/failed with exit=!_LAUNCH_RC!
    exit /b !_LAUNCH_RC!
)

echo [Qwen] Launch accepted; waiting for exact model readiness...
set "_UP="
for /L %%i in (1,1,36) do (
    if not defined _UP (
        ping -n 11 127.0.0.1 >nul
        call :probe_model
        if !ERRORLEVEL! EQU 0 set "_UP=1"
    )
)
if defined _UP (
    echo [Qwen] Expected model healthy on :8088
    exit /b 0
)

call :probe_loading_owner
set "_LOADING_RC=!ERRORLEVEL!"
if "!_LOADING_RC!"=="10" (
    echo [Qwen] Model remains in confirmed Loading state after 360s - leave it running.
    exit /b 0
)
echo [Qwen] ERROR: Expected model did not become ready and Loading was not confirmed.
exit /b 1

:already_ready
call :probe_capped
set "_CAP=!ERRORLEVEL!"
if "!_CAP!"=="0" (
    echo [Qwen] Expected model is already healthy and capped on :8088.
    exit /b 0
)
if "!_CAP!"=="4" (
    echo [Qwen] REFUSE: exact endpoint is served by an unexpected process owner.
    exit /b 2
)
echo [Qwen] Expected model is healthy but cap identity is not verified; leave it running.
exit /b 0

:invoke_hidden
if exist "%QWEN_MMPROJ%" goto :invoke_hidden_mmproj
if defined RECOVER_PID (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8088 -Ngl %QWEN_NGL% -ExtraArgs "--jinja --temp 0.5 --no-mmap" -RecoverPid %RECOVER_PID% -RecoverGeneration "%RECOVER_GENERATION%" -ExpectedModel "%RECOVER_MODEL%"
) else (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8088 -Ngl %QWEN_NGL% -ExtraArgs "--jinja --temp 0.5 --no-mmap"
)
exit /b %ERRORLEVEL%

:invoke_hidden_mmproj
if defined RECOVER_PID (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8088 -Ngl %QWEN_NGL% -MmprojPath "%QWEN_MMPROJ%" -ExtraArgs "--jinja --temp 0.5 --no-mmap" -RecoverPid %RECOVER_PID% -RecoverGeneration "%RECOVER_GENERATION%" -ExpectedModel "%RECOVER_MODEL%"
) else (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8088 -Ngl %QWEN_NGL% -MmprojPath "%QWEN_MMPROJ%" -ExtraArgs "--jinja --temp 0.5 --no-mmap"
)
exit /b %ERRORLEVEL%

:probe_model
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop';try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:8088/v1/models' -TimeoutSec 5;$match=$false;foreach($m in @($r.data)){if(([string]$m.id) -eq '%QWEN_EXPECTED%'){$match=$true}};if($match){exit 0};exit 2}catch{exit 1}" >nul 2>&1
exit /b %ERRORLEVEL%

:probe_loading_owner
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8088 -Ngl %QWEN_NGL% -ExpectedModel "%QWEN_EXPECTED%" -ProbeOnly >nul 2>&1
exit /b %ERRORLEVEL%

:probe_capped
if not exist "%~dp0check_llama_capped.ps1" exit /b 5
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0check_llama_capped.ps1" -Port 8088 >nul 2>&1
exit /b %ERRORLEVEL%
