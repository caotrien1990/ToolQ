@echo off
chcp 65001 >nul 2>&1
setlocal
rem ============================================================
rem QSleep.bat ??? Anh chu dong CHAY QSleep (xu ly 1 cum/lan).
rem   Usage: QSleep.bat ["query tuy chon"]
rem   - Tu start llama-server GPU neu chua chay.
rem   - Bypass idle-gate (manual run); van giu RAM/VRAM/model/lock gate.
rem   - Chay lai de xu ly cum tiep theo.
rem ============================================================
set "ROOT=%~dp0"
set "CTRL=%ROOT%controller"
set "SKILLS=%ROOT%skills"
set "QUEUE=%ROOT%queue"
set "QUERY=%~1"
if "%QUERY%"=="" set "QUERY=machine cluster report"

rem 1) Bao dam llama-server GPU dang chay
curl -s -o nul -w "%%{http_code}" http://127.0.0.1:8188/v1/models 2>nul | findstr "200" >nul
if errorlevel 1 (
    echo [QSleep] llama-server chua chay -^> start GPU server...
    call "%ROOT%bin\start_llama.bat"
) else (
    echo [QSleep] llama-server da online :8188
)

rem 2) Manual run: bypass idle-gate
set "QSLEEP_FORCE=1"

rem 2026-07-11 fix: service PATH khong co python -> dung CLM_PY (API truyen vao)
set "PY=python"
if defined CLM_PY set "PY=%CLM_PY%"
echo [QSleep] xu ly 1 cum, query="%QUERY%"
"%PY%" "%CTRL%\kick_qsleep.py" "%QUERY%" "%ROOT:~0,-1%" "%SKILLS%" "%QUEUE%"
echo.
echo [QSleep] xong 1 cum. Chay lai QSleep.bat de xu ly cum tiep theo.
endlocal
