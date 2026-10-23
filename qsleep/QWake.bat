@echo off
setlocal
rem ============================================================
rem QWake.bat ??? Anh chu dong TAT QSleep.
rem   Usage: QWake.bat                (kill llama-server + closeout lease)
rem          QWake.bat --keep-model   (giu server, chi rollback lease + shutdown state)
rem   Tac dung: kill model server (neu QSleep start), rollback lease dang do ve
rem   'pending', ghi qsleep_state.json status=shutdown, xoa qsleep.lock.
rem ============================================================
set "ROOT=%~dp0"
set "LEDGER=%ROOT%ledger"
rem 2026-07-11 fix: service PATH khong co python -> dung CLM_PY (API truyen vao)
set "PY=python"
if defined CLM_PY set "PY=%CLM_PY%"
echo [QWake] teardown QSleep (ledger=%LEDGER%)...
"%PY%" "%ROOT%controller\qwake.py" "%LEDGER%" %1
set "RC=%errorlevel%"
if not "%RC%"=="0" (
    echo [QWake] blocked ^(exit=%RC%^).
    endlocal & exit /b %RC%
)
echo [QWake] xong.
endlocal & exit /b 0
