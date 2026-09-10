@echo off
setlocal enabledelayedexpansion
REM BGE-M3 launcher. Readiness means /v1/models returns the expected model id,
REM not merely that an arbitrary process owns TCP 8089.
set "BGE_MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\bge-m3-Q8_0.gguf"
set "BGE_EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"
set "BGE_EXPECTED=bge-m3-Q8_0.gguf"

call :probe_model
if not errorlevel 1 (
    REM Fix-ZH 2026-08-21 (Anh: CPU <=20%%, VRAM 2-4GB): probe_model chi kiem tra
    REM DANH TINH model (/v1/models tra dung id), KHONG he kiem tra TRAN. Nen mot
    REM llama-server :8089 phong TRUC TIEP (khong qua start_llama_hidden.ps1) voi
    REM dung model nhung n_threads = 28 va --parallel 4 se doc la "already healthy"
    REM mai mai, va tran Fix-T/Fix-V khong bao gio duoc ap. Su co that: scheduled
    REM task \ToolQ-BGE-M3-Embedding goi llama-server.exe THANG voi -ngl 99, khong
    REM co --threads/--parallel, chay moi lan boot.
    REM check_llama_capped.ps1 so pid dang nghe :8089 voi pid trong launch stamp:
    REM   exit 0 = CAPPED (dung launcher co tran)  -> skip that
    REM   exit 1 = UNCAPPED (ke khac phong)        -> phong lai qua launcher
    REM   exit 2 = DOWN, exit 3 = BUSY (dang co client, KHONG duoc restart giua run),
    REM   exit 4 = FOREIGN (khong phai llama-server.exe, tu choi cham vao)
    REM -Enforce chi giet khi cong RANH va image dung la llama-server.exe.
    call :probe_capped
    REM Fix-ZH2 2026-08-21 (BUG THAT trong Fix-ZH, do test hanh vi bat duoc):
    REM `exit /b N` nam trong mot `if` LONG ben trong block ngoac ( ... ) BI MAT ma
    REM tra ve cho OS khi con bat ky lenh nao dung sau `if` long do trong cung block.
    REM Do duoc: cmd /c thay rc=0 trong khi ERRORLEVEL noi bo dung la 2. Nhanh
    REM FOREIGN vi the bao "tu choi cham vao" nhung tra ve 0 = OK, nen caller
    REM (clm_service_supervisor / scheduled task) doc thanh "launcher chay tot".
    REM Cach chac chan: chi SET bien trong block, con `exit /b` dat NGOAI block,
    REM nhay ra bang goto. Da kiem chung: goto-ra-ngoai giu dung rc=2.
    set "_CAP=!ERRORLEVEL!"
    if "!_CAP!"=="0" goto :zh_capped
    if "!_CAP!"=="3" goto :zh_busy
    if "!_CAP!"=="4" goto :zh_foreign
    set "_ZH_UNCAPPED=1"
    echo [bge-m3] :8089 healthy nhung KHONG co tran - phong lai qua launcher co tran
)
goto :zh_launch

:zh_capped
echo [bge-m3] Expected model is already healthy AND capped on :8089
exit /b 0

:zh_busy
echo [bge-m3] :8089 KHONG co tran nhung dang BUSY - de yen, se xu ly lan sau
exit /b 0

:zh_foreign
echo [bge-m3] :8089 do tien trinh LA giu - tu choi cham vao
exit /b 2

:zh_launch

if not exist "%BGE_MODEL%" (
    echo [bge-m3] ERROR: Model not found: %BGE_MODEL%
    exit /b 1
)
if not exist "%BGE_EXE%" (
    echo [bge-m3] ERROR: Server executable not found: %BGE_EXE%
    exit /b 1
)

netstat -ano | findstr ":8089 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    REM Fix-ZH 2026-08-21: den day nghia la con ai do giu cong. Hai truong hop khac
    REM han: (a) identity sai tu dau - thong bao cu; (b) identity DUNG nhung khong co
    REM tran, va -Enforce da thu giet ma cong van khong giai phong. Truong hop (b)
    REM truoc day bi bao oan la "identity unavailable", day nguoi doc di kiem tra
    REM model trong khi loi that la khong giet duoc tien trinh uncapped.
    if defined _ZH_UNCAPPED (
        echo [bge-m3] ERROR: :8089 co dung model nhung KHONG co tran, va khong giai phong duoc cong - kiem tra quyen giet pid
    ) else (
        echo [bge-m3] ERROR: Port 8089 is occupied but expected model identity is unavailable
    )
    goto :zh_occupied
)

echo [bge-m3] Starting expected model hidden via PowerShell...
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%BGE_EXE%" -ModelPath "%BGE_MODEL%" -Port 8089 -ExtraArgs "--embedding"
if errorlevel 1 (
    echo [bge-m3] ERROR: Launcher returned exit=%ERRORLEVEL%
    exit /b 1
)

echo [bge-m3] Launch command sent; waiting for identity readiness...
set "_UP="
for /L %%i in (1,1,12) do (
    if not defined _UP (
        ping -n 6 127.0.0.1 >nul
        call :probe_model
        if !ERRORLEVEL! EQU 0 set "_UP=1"
    )
)
if not defined _UP (
    echo [bge-m3] ERROR: Expected model did not become ready on :8089 within 60s
    exit /b 1
)

REM Fix-ZH2 2026-08-21: nhan cua goto tu block ngoac o dau file. `exit /b` PHAI nam
REM ngoai moi block ngoac, neu khong cmd.exe lam mat ma tra ve cho OS.
goto :zh_ok

:zh_occupied
exit /b 2

:zh_ok

echo [bge-m3] Expected model healthy on :8089
exit /b 0

:probe_model
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop';try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:8089/v1/models' -TimeoutSec 5;$match=$false;foreach($m in @($r.data)){if(([string]$m.id) -eq '%BGE_EXPECTED%'){$match=$true}};if($match){exit 0};exit 2}catch{exit 1}" >nul 2>&1
exit /b %ERRORLEVEL%

REM Fix-ZH 2026-08-21: tra loi cau hoi "cai dang nghe :8089 co bi ap tran hay khong",
REM cau hoi ma probe_model KHONG the tra loi. PHAI co -Enforce: khong co no thi
REM check_llama_capped.ps1 tra ve 1 ngay khi thay khong khop stamp va KHONG bao gio
REM tra 3 (BUSY) hay 4 (FOREIGN) - hai nhanh ma khoi goi o tren dang doi. Te hon,
REM cong van bi ke uncapped giu, nen khoi launch o duoi dam vao netstat check dong 49
REM va chet voi "Port 8089 is occupied" thay vi phong lai. -Enforce moi la duong giai
REM phong cong, va no van an toan: chi giet khi image DUNG la llama-server.exe (khac
REM -> 4 FOREIGN) va khi KHONG con client ESTABLISHED (con -> 3 BUSY, de yen).
REM Ma tra ve: 0=CAPPED 1=UNCAPPED(da giai phong cong hoac chua the) 2=DOWN
REM 3=BUSY 4=FOREIGN.
:probe_capped
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0check_llama_capped.ps1" -Port 8089 -Enforce >nul 2>&1
exit /b %ERRORLEVEL%
