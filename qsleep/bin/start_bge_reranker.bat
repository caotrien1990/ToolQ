@echo off
chcp 65001 >nul 2>&1
REM Q reranker: local bge-reranker-v2-m3 cross-encoder on CPU (py3.12 + torch).
REM Replaces the Qwen3-Reranker-0.6B llama-server. Purely local -> no LTNAI cloud
REM dependency. Serves /v1/rerank on :8093 (clm_lib.rerank points here).
setlocal enableextensions
if defined CLAUDE_MEM_HOME ( set "Q_HOME=%CLAUDE_MEM_HOME%" ) else ( set "Q_HOME=%~dp0..\.." )
set "SRV=%Q_HOME%\qsleep\bin\bge_reranker_server.py"
set "PORT=8093"

REM Fix-ZQ 2026-08-22: gate cu CHI kiem "co ai dang nghe :%PORT%" roi exit 0, nen
REM mot zombie bat cong (hoac dich vu khac chiem port) se duoc coi la "healthy" va
REM launcher im lang khong lam gi - dung loai loi lam supervisor bao OK mai mai.
REM start_bge_m3_sparse.bat da kiem DANH TINH tu truoc; day la ap cung chuan do.
REM /v1/models tra {"data":[{"id":"BAAI/bge-reranker-v2-m3"}]} (do luong live).
REM   exit 0 = dung dich vu ta       -> idempotent, khong khoi dong lai
REM   exit 2 = co nguoi nghe nhung KHONG phai ta -> tu choi, bao loi ro rang
REM   exit 1 = chua ai nghe          -> khoi dong binh thuong
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "try{$c=Get-NetTCPConnection -LocalPort %PORT% -State Listen -ErrorAction Stop; exit 0}catch{exit 1}" >nul 2>&1
if not errorlevel 1 (
  powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:%PORT%/v1/models' -TimeoutSec 3; if($r.data.id -eq 'BAAI/bge-reranker-v2-m3'){exit 0}else{exit 2}}catch{exit 1}" >nul 2>&1
  if not errorlevel 1 (
    echo [bge-reranker] already serving BAAI/bge-reranker-v2-m3 on :%PORT%
    exit /b 0
  )
  echo [bge-reranker][ERROR] Port %PORT% bound but not BGE-reranker ^(zombie?^). Refuse to start.
  exit /b 2
)

if not exist "%SRV%" ( echo [bge-reranker][ERROR] missing %SRV% & exit /b 2 )

REM py3.12 has torch+transformers; py3.14 (the API) does not.
set "BGE_RERANK_QUANTIZE=1"
set "BGE_RERANK_MAXLEN=256"
set "HF_HUB_DISABLE_SYMLINKS_WARNING=1"
REM Fix-ZM 2026-08-22 (tran CPU <=20% cua Anh): OMP_NUM_THREADS phai dat O DAY,
REM TRUOC khi python import torch. Ly do da do truc tiep: torch.set_num_threads(4)
REM trong bge_reranker_server.py chi gioi han so luong dung MOI OP, no KHONG thu nho
REM pool ma libiomp da cap luc load. Do duoc: khong env -> used=20 os_threads=51;
REM OMP_NUM_THREADS=4 -> used=4 os_threads=15. Va process :8093 dang chay sau khi da
REM co Fix-ZM van hien dung 28 thread "wait:Unknown" = pool OpenMP nguyen kich thuoc.
REM Nen can CA HAI: env nay chan pool, set_num_threads chan so op song song.
set "OMP_NUM_THREADS=4"
set "MKL_NUM_THREADS=4"
set "CLM_RERANK_THREADS=4"
set "CLM_RERANK_DEVICE=cpu"
REM 2026-08-14 (I1, Anh): reranker chạy CPU (py -3.12) CÓ CHỦ Ý — GIỮ VRAM dedicated
REM cho Adobe/media trong ngân sách ToolQ 2-4GB (embed :8089 + sparse :8094 đã chiếm
REM GPU). Không đẩy reranker lên GPU vì sẽ vượt 4GB. Tốc độ được bảo đảm bằng PHÂN
REM LUỒNG: interactive_gate pause distill khi có /query|/ask -> Qwen MoE nhả CPU ->
REM rerank CPU nhanh (~113ms đo được lúc CPU rảnh). Bỏ phương án share GPU RAM.
start "" /b py -3.12 -u "%SRV%" --port %PORT% > "%Q_HOME%\logs\bge_reranker.log" 2>&1

REM health gate: wait up to 40s for the model to load + serve
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$ok=$false; for($i=0;$i -lt 40;$i++){try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:%PORT%/v1/models' -TimeoutSec 2; if($r.data.id -eq 'BAAI/bge-reranker-v2-m3'){$ok=$true;break}}catch{}; Start-Sleep 1}; if($ok){Write-Output '[bge-reranker] ready'; exit 0}else{Write-Output '[bge-reranker][ERROR] not ready in 40s'; exit 1}"
exit /b %ERRORLEVEL%
