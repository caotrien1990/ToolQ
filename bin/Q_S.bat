@echo off
REM STT-2 / room 1809 W5d: Q_S.bat is CODE, so it always comes from the install next to
REM this bin dir (%~dp0..); CLAUDE_MEM_HOME only picks the DATA root inside Q_S.bat.
call "%~dp0..\Q_S.bat"
exit /b %ERRORLEVEL%
