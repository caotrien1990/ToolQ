@echo off
REM A1 guard: this build runs generation on the LTNAI cloud gateway, so a local Qwen is
REM pure VRAM cost - a Q3_K_M 35B leaves nothing for BGE-M3 on :8089 that retrieval needs.
REM Q_S.bat already skips start_qwen.bat on this marker; this is the last choke point for
REM every OTHER caller (QSleep.bat, measure_vram.py, manual runs).
REM Delete qsleep\ledger\qbackend_cloud.flag to run a genuine local build.
if exist "%~dp0..\ledger\qbackend_cloud.flag" (
    echo [Qwen] SKIP: cloud-only build; VRAM reserved for BGE-M3 :8089
    exit /b 0
)
REM === Qwen Generative Server Launcher (HIDDEN WINDOW) ===
set "MODEL=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\Qwen3.6-35B-A3B-MXFP4_MOE.gguf"
set "EXE=C:\Users\ADMIN\llama.cpp\bin\llama-server.exe"

if not exist "%MODEL%" (
    echo [Qwen] ERROR: Model not found: %MODEL%
    exit /b 1
)

REM Port 8088: LISTENING alone is NOT enough (root-cause #2, Anh 13-07).
REM A hung/zombie llama-server keeps the port LISTENING but never serves, and
REM the old "skip on LISTENING" meant QWake could never restart it. Probe the
REM health endpoint; only skip when it is a real OpenAI /v1/models response.
REM Foreign holders (Premiere CEPHtmlEngine) answer HTTP 200 with an empty body,
REM so verify the JSON actually contains "models", else kill + restart.
REM T14 fix (2026-08-13): probe with curl only - every step is bounded by --max-time.
REM The old `netstat | findstr` gate could wedge the whole launcher when netstat stalls
REM on a huge connection table; curl fails fast on a closed port and times out otherwise.
REM === Fix-ZY 2026-08-22 (ClauLTN) ===
REM ROOT CAUSE thu hai cua cung su co 21:45:02: gate duoi day chi biet HAI trang thai
REM ("/v1/models co chu models" = healthy, con lai = zombie -> taskkill). Nhung Qwen
REM MXFP4 21.7GB can ~13.5 phut de load, va trong suot 13.5 phut do llama-server tra
REM 503 {"error":{... "Loading model"}} tren MOI endpoint - khong co chu "models".
REM Gate cu doc do la zombie, taskkill mat con dang load roi launch lai tu dau. Bat ky
REM ai goi start_llama.bat trong cua so 13.5 phut deu gay ra dieu nay; 21:37 toi restart
REM :8088, 21:45:02 qnight goi /ops_set_mode -> start_llama.bat -> giet dung con dang load.
REM Khuon dung da co san trong clm_assist_rerank.py:86 _model_ready() va clm_qtask_metadata.py
REM Fix-D: 503/"Loading model" = CHO, khong phai loi, khong phai zombie.
REM Ba trang thai tu day: healthy -> skip; loading -> skip (de yen cho no load xong);
REM chi khi KHONG phai ca hai moi la zombie/foreign va duoc kill.
set "PROBE_RC=0"
curl -s --max-time 8 "http://127.0.0.1:8088/v1/models" > "%TEMP%\qwen_probe_8088.json" 2>nul
set "PROBE_RC=%ERRORLEVEL%"
if "%PROBE_RC%"=="7" goto :launch
if "%PROBE_RC%"=="0" (
    findstr /C:"models" "%TEMP%\qwen_probe_8088.json" >nul 2>&1
    if not errorlevel 1 (
        echo [Qwen] Healthy on :8088 - skip
        del "%TEMP%\qwen_probe_8088.json" >nul 2>&1
        exit /b 0
    )
)
REM Fix-ZY: truoc khi ket luan zombie, hoi /health xem co phai dang load khong.
REM llama-server tra 503 + "loading"/"Loading model" khi model chua vao xong RAM.
curl -s --max-time 8 "http://127.0.0.1:8088/health" > "%TEMP%\qwen_health_8088.json" 2>nul
findstr /I /C:"loading" "%TEMP%\qwen_health_8088.json" >nul 2>&1
if not errorlevel 1 (
    echo [Qwen] :8088 dang LOADING model - DE YEN, khong kill, khong relaunch
    del "%TEMP%\qwen_probe_8088.json" >nul 2>&1
    del "%TEMP%\qwen_health_8088.json" >nul 2>&1
    exit /b 0
)
del "%TEMP%\qwen_health_8088.json" >nul 2>&1
echo [Qwen] :8088 occupied but NOT a healthy Qwen endpoint - killing zombie/foreign then restart
for /f "tokens=5" %%p in ('netstat -ano ^| findstr ":8088 " ^| findstr "LISTENING"') do taskkill /F /PID %%p >nul 2>&1
ping -n 3 127.0.0.1 >nul
:launch
del "%TEMP%\qwen_probe_8088.json" >nul 2>&1

REM Dùng PowerShell script ẩn hoàn toàn window (doc: start_llama_hidden.ps1).
REM -Ngl 40 = partial GPU offload (Qwen3.6-35B 15.94GB fits 16GB GPU via partial).
REM CPU_MOE/N_CPU_MOE env (set by mode_manager) is read inside the .ps1 -> --cpu-moe/--n-cpu-moe.
REM When CPU_MOE=1, pass -Ngl 0 so the .ps1 override fires (prevents -ngl 40 + --cpu-moe hybrid).
REM === Fix-ZX 2026-08-22 (ClauLTN) ===
REM ROOT CAUSE: cac dong nay goi start_llama_hidden.ps1 ma KHONG truyen -MmprojPath,
REM nen moi lan mode_manager.start_llama_mode() chay (qnight -> /ops_set_mode ->
REM subprocess.Popen(cmd /c start_llama.bat)) thi :8088 bi thay bang mot llama-server
REM KHONG multimodal. Bang chung: qsleep\ledger\llama_launch_8088.json luc
REM 2026-08-22T21:45:02 (pid 43848) khong co --mmproj, khong co --no-mmproj-offload,
REM khong co --jinja --temp 0.5 - trong khi lan launch 21:28:50 (qua start_qwen.bat)
REM co du ca ba. VRAM tut xuong ~1291 MiB nhin nhu thang loi nhung that ra la mat
REM nang luc vision, khong phai tiet kiem.
REM start_qwen.bat:99 lam dung: -MmprojPath "%QWEN_MMPROJ%" -ExtraArgs "--jinja --temp 0.5".
REM Sua tai day chu khong doi mode_manager.START_BAT, vi QSleep.bat / measure_vram.py /
REM manual run deu di qua file nay - va chi 1 cho sua thi khong the lech nhau lan nua.
REM --no-mmproj-offload tu bat ben trong .ps1 khi co -MmprojPath (tru khi MMPROJ_OFFLOAD=1),
REM nen CLIP tower nam tren CPU: multimodal song lai ma VRAM khong tang.
set "MMPROJ=D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\DATA\.MODELS\mmproj-F16.gguf"
set "MMARG="
if exist "%MMPROJ%" set "MMARG=-MmprojPath "%MMPROJ%""
if not exist "%MMPROJ%" echo [Qwen] WARN: mmproj not found - :8088 se KHONG co vision: %MMPROJ%

if "%CPU_MOE%"=="1" (
    powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%EXE%" -ModelPath "%MODEL%" -Port 8088 -Ngl 0 %MMARG% -ExtraArgs "--jinja --temp 0.5"
) else (
    if defined N_CPU_MOE (
        powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%EXE%" -ModelPath "%MODEL%" -Port 8088 -Ngl 40 %MMARG% -ExtraArgs "--jinja --temp 0.5"
    ) else (
        REM Fix 2026-08-13 (Anh): default LOW to protect VRAM. mode_manager is locked to
        REM low (MODE_LOCKED_LOW_ONLY); an unset CPU_MOE used to fall through to -Ngl 40
        REM = ~15.94GB VRAM. Only an explicit N_CPU_MOE override still selects -Ngl 40.
        set "CPU_MOE=1"
        powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_llama_hidden.ps1" -ExePath "%EXE%" -ModelPath "%MODEL%" -Port 8088 -Ngl 0 %MMARG% -ExtraArgs "--jinja --temp 0.5"
    )
)

echo [Qwen] Started hidden on :8088 (waiting for model load)
REM 2026-07-11 fix: timeout /nobreak needs console stdin; ping does not.
REM Retry up to 120s (35B partial offload loads slowly).
set "_UP="
for /L %%i in (1,1,24) do (
    if not defined _UP (
        ping -n 6 127.0.0.1 >nul
        curl -s --max-time 5 "http://127.0.0.1:8088/v1/models" > "%TEMP%\qwen_probe_8088.json" 2>nul
        findstr /C:"models" "%TEMP%\qwen_probe_8088.json" >nul 2>&1
        if not errorlevel 1 set "_UP=1"
    )
)
del "%TEMP%\qwen_probe_8088.json" >nul 2>&1
if not defined _UP (
    echo [Qwen] WARNING: Port 8088 not listening after 120s
    exit /b 1
) else (
    echo [Qwen] OK: Port 8088 is listening (hidden)
    exit /b 0
)