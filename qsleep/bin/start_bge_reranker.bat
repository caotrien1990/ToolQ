@echo off
chcp 65001 >nul 2>&1
setlocal EnableExtensions EnableDelayedExpansion

if defined CLAUDE_MEM_HOME ( set "Q_HOME=%CLAUDE_MEM_HOME%" ) else ( set "Q_HOME=%~dp0..\.." )
set "Q_CODE=%~dp0..\.."
set "SRV=%Q_CODE%\qsleep\bin\bge_reranker_server.py"
set "PROBE=%Q_CODE%\qsleep\bin\probe_model_service.ps1"
set "PORT=8093"
set "MODEL=BAAI/bge-reranker-v2-m3"
set "FRAGMENT=bge_reranker_server.py"

if not exist "%PROBE%" ( echo [bge-reranker][ERROR] missing %PROBE% & exit /b 2 )
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%PROBE%" -Port %PORT% -ExpectedModel "%MODEL%" -ExpectedCommandFragment "%FRAGMENT%" >nul 2>&1
set "_PROBE_RC=!ERRORLEVEL!"
if "!_PROBE_RC!"=="0" (
  echo [bge-reranker] already ready on :%PORT%
  exit /b 0
)
if "!_PROBE_RC!"=="10" (
  echo [bge-reranker] model is loading on :%PORT%
  exit /b 0
)
if not "!_PROBE_RC!"=="1" (
  echo [bge-reranker][ERROR] Port %PORT% is foreign, unreadable, or unhealthy. Refuse to start.
  exit /b 2
)

if not exist "%SRV%" ( echo [bge-reranker][ERROR] missing %SRV% & exit /b 2 )

set "BGE_RERANK_QUANTIZE=1"
set "BGE_RERANK_MAXLEN=256"
set "HF_HUB_DISABLE_SYMLINKS_WARNING=1"
set "OMP_NUM_THREADS=4"
set "MKL_NUM_THREADS=4"
set "CLM_RERANK_THREADS=4"
set "CLM_RERANK_DEVICE=cpu"

start "" /b py -3.12 -u "%SRV%" --port %PORT% > "%Q_HOME%\logs\bge_reranker.log" 2>&1
set "_START_RC=!ERRORLEVEL!"
if not "!_START_RC!"=="0" (
  echo [bge-reranker][ERROR] launcher failed with exit !_START_RC!
  exit /b !_START_RC!
)

for /L %%I in (1,1,15) do (
  powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%PROBE%" -Port %PORT% -ExpectedModel "%MODEL%" -ExpectedCommandFragment "%FRAGMENT%" >nul 2>&1
  set "_PROBE_RC=!ERRORLEVEL!"
  if "!_PROBE_RC!"=="0" (
    echo [bge-reranker] ready on :%PORT%
    exit /b 0
  )
  if "!_PROBE_RC!"=="10" (
    echo [bge-reranker] model is loading on :%PORT%
    exit /b 0
  )
  if "!_PROBE_RC!"=="2" (
    echo [bge-reranker][ERROR] Port %PORT% became foreign, unreadable, or unhealthy.
    exit /b 2
  )
  >nul 2>&1 ping 127.0.0.1 -n 2
)

echo [bge-reranker][ERROR] service did not bind :%PORT% within 15s
exit /b 1
