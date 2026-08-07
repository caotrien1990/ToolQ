@echo off
chcp 65001 >nul 2>&1
REM BGE-M3 LEARNED-SPARSE encoder: serves POST /encode_sparse on :8094.
REM Used by the librarian to compute per-query lexical weights against the
REM sparse_index_v2.db side index (Phase B wiring is OFF - CLM_SPARSE default off).
REM Runs under .venv_bge_m3 (py3.12 + torch cu128 + FlagEmbedding).
setlocal enableextensions
if defined CLAUDE_MEM_HOME ( set "Q_HOME=%CLAUDE_MEM_HOME%" ) else ( set "Q_HOME=%~dp0..\.." )
set "SRV=%Q_HOME%\qsleep\bin\bge_m3_sparse_server.py"
set "PYEXE=%Q_HOME%\.venv_bge_m3\Scripts\python.exe"
set "PORT=8094"

REM Port already bound? Verify it is OUR server (model id BAAI/bge-m3), else fail loud.
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "try{$c=Get-NetTCPConnection -LocalPort %PORT% -State Listen -ErrorAction Stop; exit 0}catch{exit 1}" >nul 2>&1
if not errorlevel 1 (
  powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:%PORT%/v1/models' -TimeoutSec 2; if($r.data.id -eq 'BAAI/bge-m3'){exit 0}else{exit 2}}catch{exit 1}" >nul 2>&1
  if not errorlevel 1 (
    echo [bge-m3-sparse] already serving BAAI/bge-m3 on :%PORT%
    exit /b 0
  )
  echo [bge-m3-sparse][ERROR] Port %PORT% bound but not BGE-M3 ^(zombie?^). Refuse to start.
  exit /b 2
)

if not exist "%SRV%"  ( echo [bge-m3-sparse][ERROR] missing %SRV%  & exit /b 2 )
if not exist "%PYEXE%" ( echo [bge-m3-sparse][ERROR] missing venv interpreter %PYEXE% & exit /b 2 )

set "HF_HUB_DISABLE_SYMLINKS_WARNING=1"
start "" /b "%PYEXE%" -u "%SRV%" --port %PORT% > "%Q_HOME%\logs\bge_m3_sparse.log" 2>&1

REM Health gate: wait up to 60s for FlagEmbedding to load ~2.3GB BGE-M3 onto CUDA.
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$ok=$false; for($i=0;$i -lt 60;$i++){try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:%PORT%/v1/models' -TimeoutSec 2; if($r.data.id -eq 'BAAI/bge-m3'){$ok=$true;break}}catch{}; Start-Sleep 1}; if($ok){Write-Output '[bge-m3-sparse] ready'; exit 0}else{Write-Output '[bge-m3-sparse][ERROR] not ready in 60s'; exit 1}"
exit /b %ERRORLEVEL%
