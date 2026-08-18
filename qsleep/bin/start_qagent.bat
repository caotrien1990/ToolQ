@echo off
REM Q Agent staging API (:8092). Marker cloud -> __main__ tu bat gateway :8088.
REM Single lifecycle: chi start khi 8092 chua listening.
netstat -ano | findstr ":8092 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    echo [q-agent] Already running on :8092 - skip
    exit /b 0
)
set "Q_HOME=%~dp0..\.."
pushd "%Q_HOME%"
set "Q_ABS=%CD%"
popd
set "PYW=%APPDATA%\uv\python\cpython-3.11-windows-x86_64-none\pythonw.exe"
if not exist "%PYW%" set "PYW=pythonw.exe"
REM Launch the known ToolQ-compatible Python without a console window.
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
start "q-agent" /b /D "%Q_ABS%" "%PYW%" -m q_agent --home "%Q_ABS%\q_agent" --port 8092
REM 2026-07-11 pattern: ping thay timeout (khong can console stdin); preflight
REM (BGE probe + lease recovery); 2026-08-07: widen readiness 12s -> ~30s for slow cold start.
for /L %%i in (1,1,15) do (
    ping -n 3 127.0.0.1 >nul
    netstat -ano | findstr ":8092 " | findstr "LISTENING" >nul 2>&1
    if not errorlevel 1 (
        echo [q-agent] OK: listening on :8092
        exit /b 0
    )
)
echo [q-agent] WARNING: chua listening sau ~30s - kiem tra python env / log
exit /b 1
