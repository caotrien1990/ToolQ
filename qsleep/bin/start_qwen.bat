@echo off
setlocal enabledelayedexpansion
REM Cloud-mode guard (2026-07-17): khi Q Agent gateway so huu :8088 (marker
REM qbackend_mode.json mode=cloud) thi KHONG khoi dong Qwen local — moi caller
REM van goi :8088 nhu cu, prompt duoc Q dieu phoi len cloud.
if exist "%~dp0..\ledger\qbackend_mode.json" (
    findstr /C:"\"mode\": \"cloud\"" "%~dp0..\ledger\qbackend_mode.json" >nul 2>&1
    if not errorlevel 1 (
        echo [Qwen] Cloud mode active - Q Agent gateway owns :8088, skip local Qwen
        exit /b 0
    )
)
REM Qwen launcher. Readiness means /v1/models returns the expected model id,
REM not merely that an arbitrary process owns TCP 8088.
set "QWEN_MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
set "QWEN_MMPROJ=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\mmproj-F16.gguf"
set "QWEN_EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"
set "QWEN_EXPECTED=Qwen3.6-35B-A3B-MXFP4_MOE.gguf"

call :probe_model
if not errorlevel 1 (
    REM Fix-ZI 2026-08-21 (Anh: CPU <=20%%, VRAM 2-4GB): truoc day chi can /v1/models
    REM tra dung id la "already healthy" roi exit 0 - nghia la mot Qwen phong TRUC TIEP
    REM (khong qua start_llama_hidden.ps1) doc la khoe manh MAI MAI, va tran Fix-T
    REM (--threads 4) / Fix-V (--parallel 1) / Fix-ZG (--no-mmproj-offload) khong bao
    REM gio duoc ap. So sanh pid dang nghe voi pid trong launch stamp moi tra loi duoc.
    REM   0 = CAPPED -> skip that;   1 = UNCAPPED -> phong lai qua launcher co tran
    REM   3 = BUSY (dang co client) -> DE YEN, tuyet doi khong reload giua run
    REM   4 = FOREIGN (khong phai llama-server.exe) -> tu choi cham vao
    REM `exit /b` dat NGOAI block ngoac (goto): trong block long cmd.exe lam mat ma
    REM tra ve cho OS - da do duoc rc=0 trong khi ERRORLEVEL noi bo la 2 (Fix-ZH2).
    call :probe_capped
    set "_CAP=!ERRORLEVEL!"
    if "!_CAP!"=="0" goto :zi_capped
    if "!_CAP!"=="3" goto :zi_busy
    if "!_CAP!"=="4" goto :zi_foreign
    echo [Qwen] :8088 healthy nhung KHONG co tran - phong lai qua launcher co tran
)
goto :zi_launch

:zi_capped
echo [Qwen] Expected model is already healthy AND capped on :8088
exit /b 0

:zi_busy
echo [Qwen] :8088 KHONG co tran nhung dang BUSY - de yen, se ap tran lan sau
exit /b 0

:zi_foreign
echo [Qwen] :8088 do tien trinh LA giu - tu choi cham vao
exit /b 2

:zi_launch

if not exist "%QWEN_MODEL%" (
    echo [Qwen] ERROR: Model not found: %QWEN_MODEL%
    exit /b 1
)
if not exist "%QWEN_EXE%" (
    echo [Qwen] ERROR: Server executable not found: %QWEN_EXE%
    exit /b 1
)

REM Port 8088: LISTENING alone is NOT proof of a healthy Qwen. probe_model above
REM already confirmed the expected model is NOT healthy, so anything holding :8088
REM now is foreign (e.g. a stray CEP debug server) or a wedged zombie llama —
REM reclaim it instead of giving up. Adobe's CEP debug port was moved to 9088
REM (extensions/MCPBridgeCEP/.debug) so it should no longer land here, but this
REM keeps the launcher self-healing for any future squatter. Previously only
REM start_llama.bat killed foreign holders, but the supervisor/Q_S run THIS
REM script, so that guard never executed and the conflict kept recurring.
netstat -ano | findstr ":8088 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
    REM Fix-F 2026-08-20: KHONG kill neu chu so huu :8088 la llama-server dang NAP.
    REM :probe_model that bai la binh thuong khi model chua nap xong (/v1/models tra
    REM 503) - truoc day khoi nay coi do la 'foreign/zombie holder' va taskkill /F
    REM chinh con llama cua minh, moi 15 phut mot lan, nen model 21.7 GB khong bao
    REM gio nap xong. Chi reclaim khi that su la squatter la hoac zombie da chet han.
    call :holder_is_loading_llama
    if not errorlevel 1 (
        echo [Qwen] :8088 dang co llama-server NAP MODEL - KHONG kill, thoat de no nap xong
        exit /b 0
    )
    echo [Qwen] :8088 occupied but NOT a healthy Qwen endpoint - reclaiming foreign/zombie holder
    for /f "tokens=5" %%p in ('netstat -ano ^| findstr ":8088 " ^| findstr "LISTENING"') do taskkill /F /PID %%p >nul 2>&1
    ping -n 3 127.0.0.1 >nul
)

echo [Qwen] Starting expected model hidden via PowerShell...
REM Fix 2026-08-13 (Anh): default to LOW VRAM at logon. This logon Qwen launcher
REM (Q_S.bat -> start_qwen.bat) hardcoded -Ngl 40 = partial GPU offload ~15.94GB VRAM
REM spike at every logon. ToolQ is locked to low (mode_manager MODE_LOCKED_LOW_ONLY),
REM so force CPU_MOE=1 -> start_llama_hidden.ps1 emits -ngl 0 --cpu-moe (experts on CPU).
set "CPU_MOE=1"
REM Vision (2026-08-18 Anh): load Qwen-VL projector so :8088 accepts images.
REM --mmproj-offload puts the ~0.88GB CLIP tower on GPU while --cpu-moe keeps the
REM MoE experts on CPU (low-mode -ngl 0 unchanged). Only if the mmproj file exists.
if exist "%QWEN_MMPROJ%" (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8088 -Ngl 0 -MmprojPath "%QWEN_MMPROJ%" -ExtraArgs "--jinja --temp 0.5"
) else (
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%QWEN_EXE%" -ModelPath "%QWEN_MODEL%" -Port 8088 -Ngl 0 -ExtraArgs "--jinja --temp 0.5"
)
if errorlevel 1 (
    echo [Qwen] ERROR: Launcher returned exit=%ERRORLEVEL%
    exit /b 1
)

echo [Qwen] Launch command sent; waiting for identity readiness...
set "_UP="
REM Fix-F 2026-08-20: 24 x 6s = 120s la QUA NGAN cho model MXFP4 21.7 GB nap bang
REM --cpu-moe (do thuc te 2026-08-20: WorkingSet moi 0.21 GB sau 120s). Het 120s
REM script tra exit 1, supervisor ghi FAILED, sweep 15 phut sau lai dispatch ->
REM :probe_model that bai -> taskkill /F con dang nap -> relaunch -> lap vo tan.
REM Nay: cho toi 36 x 10s = 360s; va neu no VAN dang nap thi coi la THANH CONG
REM (exit 0) - viec cua launcher la khoi dong, khong phai doi nap xong.
for /L %%i in (1,1,36) do (
    if not defined _UP (
        ping -n 11 127.0.0.1 >nul
        call :probe_model
        if !ERRORLEVEL! EQU 0 set "_UP=1"
    )
)
if not defined _UP (
    call :holder_is_loading_llama
    if not errorlevel 1 (
        echo [Qwen] Model VAN dang nap sau 360s - de yen, KHONG bao loi
        exit /b 0
    )
    echo [Qwen] ERROR: Expected model did not become ready on :8088 within 360s
    exit /b 1
)

echo [Qwen] Expected model healthy on :8088
exit /b 0

:probe_model
powershell.exe -NoProfile -Command "$ErrorActionPreference='Stop';try{$r=Invoke-RestMethod -Uri 'http://127.0.0.1:8088/v1/models' -TimeoutSec 5;$match=$false;foreach($m in @($r.data)){if(([string]$m.id) -eq '%QWEN_EXPECTED%'){$match=$true}};if($match){exit 0};exit 2}catch{exit 1}" >nul 2>&1
exit /b %ERRORLEVEL%

REM Fix-F 2026-08-20: phan biet 'squatter la' voi 'llama CUA MINH dang nap'.
REM exit 0 = chu so huu :8088 la llama-server VA /health tra 503 (dang nap model).
REM exit 2 = khong phai, hoac khong xac dinh duoc -> caller duoc phep reclaim port.
:holder_is_loading_llama
powershell.exe -NoProfile -Command "$ErrorActionPreference='SilentlyContinue';$c=@(Get-NetTCPConnection -LocalPort 8088 -State Listen -EA SilentlyContinue)[0];if(-not $c){exit 2};$p=Get-Process -Id $c.OwningProcess -EA SilentlyContinue;if(-not $p){exit 2};if($p.ProcessName -notlike '*llama*'){exit 2};try{$r=Invoke-WebRequest -Uri 'http://127.0.0.1:8088/health' -TimeoutSec 4 -UseBasicParsing;exit 2}catch{$resp=$_.Exception.Response;if($null -ne $resp){$code=0;try{$code=[int]$resp.StatusCode}catch{};if($code -eq 503){exit 0}};exit 2}" >nul 2>&1
exit /b %ERRORLEVEL%

REM Fix-ZI 2026-08-21: cau hoi ma :probe_model KHONG tra loi duoc - "cai dang nghe
REM :8088 co bi ap tran CPU/VRAM hay khong". Voi Qwen dieu nay dat hon bge nhieu:
REM mot :8088 uncapped chay 28 thread va co --mmproj-offload la vua pha tran CPU 20%%
REM VUA an ~1.13 GB VRAM cua tran 4 GB. -Enforce an toan: chi giet khi image DUNG la
REM llama-server.exe (khac -> 4 FOREIGN) va KHONG con client ESTABLISHED (con -> 3
REM BUSY, de yen). Nhanh 3 rat quan trong o day: reload Qwen MXFP4 21.7 GB mat ~13.5
REM phut, khong bao gio duoc lam giua luc folder_watcher dang goi vision.
:probe_capped
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0check_llama_capped.ps1" -Port 8088 -Enforce >nul 2>&1
exit /b %ERRORLEVEL%
