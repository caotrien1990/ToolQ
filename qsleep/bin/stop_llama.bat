@echo off
setlocal enabledelayedexpansion

rem ============================================================
rem stop_llama.bat ??? stop llama-server via PID file
rem Env override: LEDGER_DIR
rem ============================================================

set "BASE_DIR=%~dp0"
if "%LEDGER_DIR%"=="" set "LEDGER_DIR=%BASE_DIR%..\ledger"
set "PID_FILE=%LEDGER_DIR%\llama.pid"

if not exist "%PID_FILE%" (
    echo [stop_llama] PID file not found at %PID_FILE% ??? nothing to stop
    exit /b 0
)

set /p PID=<"%PID_FILE%"
echo [stop_llama] Killing process PID=%PID%
taskkill /F /PID %PID% 2>nul
if errorlevel 1 (
    echo [stop_llama] taskkill failed (process may already be dead)
) else (
    echo [stop_llama] Process %PID% terminated
)

del "%PID_FILE%" 2>nul
echo [stop_llama] PID file cleaned
exit /b 0
