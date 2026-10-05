@echo off
chcp 65001 >nul 2>&1
setlocal enableextensions

REM ToolQ startup has one lifecycle owner: Q_S.bat.
REM Q_S starts/verifies API :8082, Qwen :8088, BGE :8089 and sparse :8094.
REM Composite status includes sparse. Do not launch the model servers here as well.
echo [%DATE% %TIME%] [STARTUP] Starting ToolQ service group through Q_S...
call "%~dp0Q_S.bat"
set "RC=%ERRORLEVEL%"

if "%RC%"=="0" (
  echo [%DATE% %TIME%] [STARTUP][OK] ToolQ service group ready
) else (
  echo [%DATE% %TIME%] [STARTUP][ERROR] ToolQ readiness failed with exit=%RC%
)
exit /b %RC%
