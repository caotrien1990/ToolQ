@echo off
REM Q Agent staging API (:8092) + generation gateway (:8090). Marker cloud -> __main__ tu mo gateway :8088.
REM Health-based liveness (2026-09-22): socket :8092 LISTENING alone is NOT healthy (wedge).
REM Single lifecycle: skip chi khi :8090/health OK (+ :8092 listening); wedge -> recovery tap trung.
if /i not "%~1"=="-Recover" (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "try { $r = Invoke-WebRequest -Uri 'http://127.0.0.1:8090/health' -TimeoutSec 3 -UseBasicParsing; if ($r.StatusCode -ge 200 -and $r.StatusCode -lt 300) { exit 0 } else { exit 1 } } catch { exit 1 }" >nul 2>&1
    if not errorlevel 1 (
        netstat -ano | findstr ":8092 " | findstr "LISTENING" >nul 2>&1
        if not errorlevel 1 (
            echo [q-agent] healthy :8090, :8092 listening - skip
            exit /b 0
        )
    )
)
REM Wedge recovery: :8092 listening nhung :8090 unhealthy -> recovery tap trung.
netstat -ano | findstr ":8092 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    echo [q-agent] :8092 listening but :8090 unhealthy - recovering
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0QAgentRecovery.ps1" -Recover
    exit /b %ERRORLEVEL%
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
