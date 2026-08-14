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
REM 2026-08-14 (I1, Anh): reranker chạy CPU (py -3.12) CÓ CHỦ Ý — GIỮ VRAM dedicated
REM cho Adobe/media trong ngân sách ToolQ 2-4GB (embed :8089 + sparse :8094 đã chiếm
REM GPU). Không đẩy reranker lên GPU vì sẽ vượt 4GB. Tốc độ được bảo đảm bằng PHÂN
REM LUỒNG: interactive_gate pause distill khi có /query|/ask -> Qwen MoE nhả CPU ->
REM rerank CPU nhanh (~113ms đo được lúc CPU rảnh). Bỏ phương án share GPU RAM.
start "" /b py -3.12 -u "%SRV%" --port %PORT% > "%Q_HOME%\logs\bge_reranker.log" 2>&1

REM health gate: wait up to 40s for the model to load + serve
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$ok=$false; for($i=0;$i -lt 40;$i++){try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:%PORT%/v1/models' -TimeoutSec 2; if($r.data.id -eq 'BAAI/bge-reranker-v2-m3'){$ok=$true;break}}catch{}; Start-Sleep 1}; if($ok){Write-Output '[bge-reranker] ready'; exit 0}else{Write-Output '[bge-reranker][ERROR] not ready in 40s'; exit 1}"
exit /b %ERRORLEVEL%
