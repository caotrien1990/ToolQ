@echo off
REM STT-2: prefer CLAUDE_MEM_HOME, else the D-root Q_S.bat next to this bin dir
REM (%~dp0..) via script location; never silently route to legacy C root.
if defined CLAUDE_MEM_HOME (
  call "%CLAUDE_MEM_HOME%\Q_S.bat"
) else (
  call "%~dp0..\Q_S.bat"
)
exit /b %ERRORLEVEL%
