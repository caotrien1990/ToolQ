@echo off
rem Windows entry point: delegates to the bash setup (Git for Windows ships
rem bash even when the caller shell is cmd exe). Kept in sync with .githooks setup
where bash >nul 2>nul
if errorlevel 1 (
  echo [githooks setup] FAIL: bash not on PATH install Git for Windows 1>&2
  exit /b 1
)
bash "%~dp0setup" %*
exit /b %errorlevel%
