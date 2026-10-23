@echo off
setlocal
rem Resolve bash beside Git, never a PATH bash that may be WSL.
set "_tq_bash="
for /f "delims=" %%G in ('where git.exe 2^>nul') do (
  if not defined _tq_bash if exist "%%~dpG..\bin\bash.exe" set "_tq_bash=%%~dpG..\bin\bash.exe"
  if not defined _tq_bash if exist "%%~dpGbash.exe" set "_tq_bash=%%~dpGbash.exe"
  if not defined _tq_bash if exist "%%~dpG..\..\bin\bash.exe" set "_tq_bash=%%~dpG..\..\bin\bash.exe"
)
if not defined _tq_bash (
  echo [githooks setup] FAIL: Git for Windows bash not found beside git.exe 1>&2
  exit /b 1
)
"%_tq_bash%" "%~dp0setup" %*
exit /b %errorlevel%
