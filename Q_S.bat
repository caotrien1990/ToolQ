@echo off
chcp 65001 >nul 2>&1
setlocal enableextensions
REM Q:S entrypoint: restart API :8082 once, then ensure Qwen, BGE and sparse
REM (:8094) are ready. Composite RC = API+Qwen+BGE+sparse. Reranker stays soft.
if defined CLAUDE_MEM_HOME (
  set "Q_HOME=%CLAUDE_MEM_HOME%"
) else (
  set "Q_HOME=%~dp0."
)
set "Q_CODE=%~dp0."
set "Q_RUNNER=%Q_CODE%\bin\clm_librarian_api_runner.ps1"
set "Q_ACTION=%Q_CODE%\bin\Q_S_task_action.ps1"
set "Q_LOG=%Q_HOME%\logs\q_s_restart.log"
set "Q_NAMEFILE=%Q_HOME%\Q_S_task_name.txt"
set "Q_INSTALL=%Q_CODE%\bin\Q_S_install_task.ps1"
set "Q_TASK=ClaudeMemLibrarianApiHighIL"
set "Q_HASNAME=0"

if not exist "%Q_NAMEFILE%" goto AFTERNAME
set "Q_HASNAME=1"
for /f "usebackq delims=" %%N in ("%Q_NAMEFILE%") do set "Q_TASK=%%N"
:AFTERNAME

if not exist "%Q_RUNNER%" (
  echo [Q:S][ERROR] Missing runner: "%Q_RUNNER%"
  exit /b 2
)
if not exist "%Q_ACTION%" (
  echo [Q:S][ERROR] Missing task action: "%Q_ACTION%"
  exit /b 2
)

if not exist "%Q_HOME%\logs" mkdir "%Q_HOME%\logs" >nul 2>&1
echo [%DATE% %TIME%] [Q:S] restart requested >> "%Q_LOG%"

REM FixQ-2607 P1-4: remember who owns :8082 BEFORE the restart is triggered, so the
REM health gate can tell a genuinely new process from the outgoing one still replying.
REM Written to a file, not captured through `for /f`: the FOR parser mangles the pipe
REM inside a backticked command and the capture silently yielded 0.
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$v='query_failed'; try{. '%Q_CODE%\bin\clm_port_identity.ps1'; $v=[string](Get-PortOwnerPid 8082)}catch{$v='query_failed'}; Set-Content -LiteralPath '%Q_HOME%\logs\q_s_oldpid.txt' -Value $v -Encoding ascii"

REM Preserve prior crash tmp logs before the runner rotates/removes them.
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$ld='%Q_HOME%\logs'; $ts=Get-Date -Format 'yyyyMMdd-HHmmss'; foreach($n in 'stdout','stderr'){$src=Join-Path $ld ('librarian-api-service.'+$n+'.tmp.log'); $dst=Join-Path $ld ('librarian-api-service.'+$n+'.'+$ts+'.log'); if(Test-Path -LiteralPath $src){try{Copy-Item -LiteralPath $src -Destination $dst -Force -ErrorAction Stop; Write-Output ('[Q:S] preserved '+$n+' -> '+$dst)}catch{Write-Output ('[Q:S] preserve FAILED '+$n+': '+$_.Exception.Message)}}else{Write-Output ('[Q:S] no prior '+$n+' tmp log (missing)')}}" >> "%Q_LOG%" 2>&1

schtasks /query /tn "%Q_TASK%" >nul 2>&1
if not errorlevel 1 goto RUNTASK
if "%Q_HASNAME%"=="1" goto NOINLINE_QUERY

echo [Q:S][WARN] Task '%Q_TASK%' not installed - using inline task action.
echo [%DATE% %TIME%] [Q:S] task not installed - inline task action >> "%Q_LOG%"
goto INLINE

:NOINLINE_QUERY
echo [Q:S][ERROR] Expected HighIL task '%Q_TASK%' but schtasks /query failed.
echo [Q:S][ERROR] Repair: powershell -ExecutionPolicy Bypass -File "%Q_INSTALL%"
echo [%DATE% %TIME%] [Q:S] ABORT expected task query failed >> "%Q_LOG%"
exit /b 3

:RUNTASK
echo [Q:S] Task '%Q_TASK%' - restart HighIL through Task Scheduler...
echo [%DATE% %TIME%] [Q:S] using HighIL task '%Q_TASK%' >> "%Q_LOG%"
REM Never pre-empt an in-flight task action. Task Scheduler plus the action's
REM named mutex provide single-flight behavior.
schtasks /run /tn "%Q_TASK%" >nul 2>&1
if not errorlevel 1 goto TASKSETTLE
echo [Q:S][ERROR] Task '%Q_TASK%' is installed but /run failed. No inline fallback.
echo [Q:S][ERROR] Repair: powershell -ExecutionPolicy Bypass -File "%Q_INSTALL%"
echo [%DATE% %TIME%] [Q:S] ABORT /run failed on installed task >> "%Q_LOG%"
exit /b 4

:TASKSETTLE
echo [%DATE% %TIME%] [Q:S] waiting for single-flight task health >> "%Q_LOG%"
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "Start-Sleep -Seconds 2" >nul 2>&1
goto HEALTH

:INLINE
echo [Q:S] Inline fallback through the same single-flight task action...
echo [%DATE% %TIME%] [Q:S] inline task action >> "%Q_LOG%"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%Q_ACTION%" >> "%Q_LOG%" 2>&1
echo [%DATE% %TIME%] [Q:S] inline task action exit=%ERRORLEVEL% >> "%Q_LOG%"
goto HEALTH

:HEALTH
REM FixQ-2607 P1-4: the old loop accepted the FIRST ok health response, which the
REM pre-restart process happily served for a few seconds. The gate below also demands
REM a new owning pid and runtime-sha == source-sha before calling the restart healthy.
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%Q_CODE%\bin\Q_S_health_gate.ps1" -OldPidFile "%Q_HOME%\logs\q_s_oldpid.txt" -Port 8082 -TimeoutSeconds 90
set "API_RC=%ERRORLEVEL%"
echo [%DATE% %TIME%] [Q:S] api health exit=%API_RC% >> "%Q_LOG%"

REM Q_S is the sole startup owner for the two model services. Each launcher
REM validates /v1/models and the expected model identity, not only a TCP port.
set "QWEN_RC=0"
if exist "%Q_HOME%\qsleep\ledger\qbackend_cloud.flag" goto qwen_cloud_skip
call "%Q_CODE%\qsleep\bin\start_qwen.bat" >> "%Q_LOG%" 2>&1
set "QWEN_RC=%ERRORLEVEL%"
echo [%DATE% %TIME%] [Q:S] qwen identity health exit=%QWEN_RC% >> "%Q_LOG%"
goto qwen_done
:qwen_cloud_skip
echo [%DATE% %TIME%] [Q:S] cloud-mode (qbackend_cloud.flag): skip local Qwen; QWEN_RC=0 >> "%Q_LOG%"
:qwen_done

call "%Q_CODE%\qsleep\bin\start_bge_m3.bat" >> "%Q_LOG%" 2>&1
set "BGE_RC=%ERRORLEVEL%"
echo [%DATE% %TIME%] [Q:S] bge identity health exit=%BGE_RC% >> "%Q_LOG%"

REM Reranker (soft - fail-isolated; a dead reranker must NOT fail Q or BGE/API)
call "%Q_CODE%\qsleep\bin\start_bge_reranker.bat" >> "%Q_LOG%" 2>&1
set "RERANK_RC=%ERRORLEVEL%"
echo [%DATE% %TIME%] [Q:S] reranker identity health exit=%RERANK_RC% >> "%Q_LOG%"
REM Sparse (hard - CLM_SPARSE default ON; a dead sparse encoder fails composite RC.
REM Reranker stays soft/fail-isolated.)
call "%Q_CODE%\qsleep\bin\start_bge_m3_sparse.bat" >> "%Q_LOG%" 2>&1
set "SPARSE_RC=%ERRORLEVEL%"
echo [%DATE% %TIME%] [Q:S] bge-m3-sparse health exit=%SPARSE_RC% >> "%Q_LOG%"
REM Q Agent staging (soft — khong chan composite RC; loi chi ghi log)
call "%Q_CODE%\qsleep\bin\start_qagent.bat" >> "%Q_LOG%" 2>&1
set "QAGENT_RC=%ERRORLEVEL%"
echo [%DATE% %TIME%] [Q:S] q-agent health exit=%QAGENT_RC% >> "%Q_LOG%"

set "RC=0"
if not "%API_RC%"=="0" set "RC=1"
if not "%QWEN_RC%"=="0" set "RC=1"
if not "%BGE_RC%"=="0" set "RC=1"
if not "%SPARSE_RC%"=="0" set "RC=1"
echo [%DATE% %TIME%] [Q:S] composite api=%API_RC% qwen=%QWEN_RC% bge=%BGE_RC% sparse=%SPARSE_RC% qagent=%QAGENT_RC% exit=%RC% >> "%Q_LOG%"
if "%RC%"=="0" echo [Q:S][OK] API, Qwen, BGE and sparse are ready with expected identities.
if not "%RC%"=="0" echo [Q:S][ERROR] Composite readiness failed: API=%API_RC% Qwen=%QWEN_RC% BGE=%BGE_RC% SPARSE=%SPARSE_RC%
exit /b %RC%
