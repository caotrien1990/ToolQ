@echo off
REM FixQ-2607: `pythonw` on PATH resolves to hermes-agent\venv\Scripts\pythonw.exe,
REM which is a byte-identical COPY of python.exe (PE subsystem 3 = console), so this
REM line used to pop a terminal on every launch. Delegate to the hidden launcher,
REM which targets the base interpreter directly.
powershell.exe -NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File "%~dp0QnightResidentRunner.ps1"
