@echo off
chcp 65001 >nul 2>&1
title ToolQ - Start services (Q:S)
echo(
echo   ================================================
echo    ToolQ - starting all services via Q:S ...
echo   ================================================
echo(
call "%~dp0Q_S.bat"
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" goto :resident_done
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0qsleep\bin\QnightResidentRunner.ps1"
if errorlevel 1 set "RC=1"
:resident_done
echo(
echo   ================================================
if "%RC%"=="0" (
  echo    [OK] API :8082 + Gateway :8088/:8090 + BGE :8089 ready.
) else (
  echo    [WARN] Composite readiness RC=%RC%
  echo           check logs\q_s_restart.log for details.
)
echo    Reranker :8093 and QNight distill run in background.
echo   ================================================
echo(
echo    Note: after login these services also start automatically
echo          (task ToolQ-AutoStart). Use this file only to force a
echo          manual start / re-check.
echo(
echo   Press any key to close this window...
pause >nul
