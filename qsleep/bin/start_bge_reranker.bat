@echo off
chcp 65001 >nul 2>&1
REM Q reranker: local bge-reranker-v2-m3 cross-encoder on CPU (py3.12 + torch).
REM Replaces the Qwen3-Reranker-0.6B llama-server. Purely local -> no LTNAI cloud
REM dependency. Serves /v1/rerank on :8093 (clm_lib.rerank points here).
setlocal enableextensions
if defined CLAUDE_MEM_HOME ( set "Q_HOME=%CLAUDE_MEM_HOME%" ) else ( set "Q_HOME=%~dp0..\.." )
set "SRV=%Q_HOME%\qsleep\bin\bge_reranker_server.py"
set "PORT=8093"

REM already-listening? then healthy, exit 0 (idempotent like the other launchers)
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "try{$c=Get-NetTCPConnection -LocalPort %PORT% -State Listen -ErrorAction Stop; exit 0}catch{exit 1}" >nul 2>&1
if not errorlevel 1 (
  echo [bge-reranker] already listening on :%PORT%
  exit /b 0
)

if not exist "%SRV%" ( echo [bge-reranker][ERROR] missing %SRV% & exit /b 2 )

REM py3.12 has torch+transformers; py3.14 (the API) does not.
set "BGE_RERANK_QUANTIZE=1"
set "BGE_RERANK_MAXLEN=256"
set "HF_HUB_DISABLE_SYMLINKS_WARNING=1"
REM 2026-08-14: run on the .venv_bge_m3 GPU python (torch cu128, RTX 5070 Ti) so
REM bge_reranker_server auto-detects CUDA (_device='cuda', FP16 ~2GB VRAM). The
REM old `py -3.12` had CPU-only torch -> rerank was CPU-bound (~15s/query under
REM load) and starved by the low-mode Qwen. GPU rerank is ~0.1s and does NOT
REM compete with Qwen's CPU. Falls back to py -3.12 (CPU) if the GPU venv is gone.
set "GPU_PY=%Q_HOME%\.venv_bge_m3\Scripts\python.exe"
if exist "%GPU_PY%" (
  start "" /b "%GPU_PY%" -u "%SRV%" --port %PORT% > "%Q_HOME%\logs\bge_reranker.log" 2>&1
) else (
  start "" /b py -3.12 -u "%SRV%" --port %PORT% > "%Q_HOME%\logs\bge_reranker.log" 2>&1
)

REM health gate: wait up to 40s for the model to load + serve
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$ok=$false; for($i=0;$i -lt 40;$i++){try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:%PORT%/v1/models' -TimeoutSec 2; if($r.data.id -eq 'BAAI/bge-reranker-v2-m3'){$ok=$true;break}}catch{}; Start-Sleep 1}; if($ok){Write-Output '[bge-reranker] ready'; exit 0}else{Write-Output '[bge-reranker][ERROR] not ready in 40s'; exit 1}"
exit /b %ERRORLEVEL%
