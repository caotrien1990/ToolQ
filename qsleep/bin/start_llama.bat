@echo off
setlocal EnableExtensions
REM Compatibility entrypoint. start_qwen.bat is the single Qwen lifecycle owner.
call "%~dp0start_qwen.bat" %*
set "_QWEN_RC=%ERRORLEVEL%"
exit /b %_QWEN_RC%
