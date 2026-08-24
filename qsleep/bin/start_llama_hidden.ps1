param(
    [string]$ExePath,
    [string]$ModelPath,
    [int]$Port,
    [int]$Ngl = 40,
    [string]$ExtraArgs = "",
    [int]$Ctx = 32768,
    [string]$FitTarget = "",
    [string]$MmprojPath = ""
)

# R (2026-08-12): PowerShell 5.1 `Start-Process -ArgumentList <array>` mangles array
# elements that carry embedded quotes around a space-bearing path (the model lives under
# "D:\0. TRIEN\..."). llama-server then saw the path split into broken argv and exited
# immediately with `error: invalid argument: TRIEN\1.` - a SILENT failure because the old
# launcher never captured the server's stderr. Two fixes:
#   1. Build ONE argument STRING with the model path double-quoted inline, so the
#      space-path survives as a single token (verified working against llama-server 9726).
#   2. Redirect stdout/stderr to a per-port log so a failed load is diagnosable, not silent.

$argString = "-m `"$ModelPath`" --host 127.0.0.1 --port $Port -c $Ctx -ngl $Ngl --cache-ram 0"

# Mode env vars from mode_manager (low/mid/full):
#   CPU_MOE=1    -> --cpu-moe   (all MoE experts on CPU, minimal VRAM; needed because the
#                                21.7GB model does not fit the 16GB GPU)
#   N_CPU_MOE=N  -> --n-cpu-moe N (N expert layers on CPU, the rest on GPU)
if ($env:CPU_MOE -eq "1") {
    # CPU_MOE means ALL MoE experts on CPU — no GPU layers needed.
    # Override -ngl Ngl to 0 so we don't double-book VRAM (hybrid + cpu-moe).
    $argString = $argString -replace '-ngl \d+', '-ngl 0'
    $argString += " --cpu-moe"
    # (Fix-T 2026-08-21: the --threads cap moved OUT of this branch to the bottom of
    # the file so :8089 / :8091 get capped too. See the Fix-T block below.)
} elseif ($env:N_CPU_MOE) {
    $argString += " --n-cpu-moe $env:N_CPU_MOE"
}

if ($ExtraArgs) { $argString += " $ExtraArgs" }
# Vision (2026-08-18): quote the mmproj path inline exactly like -m ModelPath so
# the space-bearing ".MODELS" path survives as one argv token.
#
# Fix-ZG 2026-08-21 (Anh: VRAM 2-4GB la TRAN): --mmproj-offload dat CLIP tower F16
# len GPU. Do THAT: llama-server bao "[mtmd] estimated worst-case memory usage of
# mmproj is 1130.63 MiB", va perf counter GPU Process Memory cho pid :8088 = 2321.7 MB
# du da -ngl 0 --cpu-moe (experts nam CPU het). Tong ToolQ = 2321.7 + 1371.5 (sparse
# :8094) + 543.6 (embed :8089) = 4236.8 MB = 4.14 GB -> VUOT tran 4 GB 141 MB.
# Vision KHONG bi tat: 575 dong mtmd trong llama_server_8088.err.log chung minh no
# duoc dung that, va CLM_VISION_INGEST mac dinh "1". Chi doi CHO DAT tower: CPU thay
# vi GPU. Danh doi = encode anh cham hon, nhung dung ngan sach; sparse :8094 va embed
# :8089 la duong retrieval nong, khong the nhuong.
# Dat lai bang MMPROJ_OFFLOAD=1 khi can toc do vision va con du VRAM.
if ($MmprojPath) {
    $argString += " --mmproj `"$MmprojPath`""
    if ($env:MMPROJ_OFFLOAD -eq "1") {
        $argString += " --mmproj-offload"
    } else {
        $argString += " --no-mmproj-offload"
    }
}
if ($FitTarget) { $argString += " --fit-target $FitTarget" }

# Fix-T 2026-08-21 (Anh: ToolQ CPU <=20%): the CPU-thread cap used to live INSIDE the
# CPU_MOE branch above, so it only ever applied to Qwen :8088. But start_bge_m3.bat
# (:8089) and start_reranker.bat (:8091) launch through THIS SAME script WITHOUT
# CPU_MOE, so they fell through with no --threads at all and llama-server grabbed every
# physical core. Measured 2026-08-21: n_threads = 20 on :8089, n_threads = 10 on :8088.
# The cap now applies to EVERY port. 20% of 20 physical cores = 4 threads; this
# SUPERSEDES the 2026-08-14 "<=50% -> 10" note. Placed after ExtraArgs/mmproj/fit-target
# so the guard sees the FULL argString: an explicit --threads in ExtraArgs still wins.
# Override per-launch with QWEN_CPU_THREADS (name kept for backward compatibility).
$_qthr = if ($env:QWEN_CPU_THREADS) { $env:QWEN_CPU_THREADS } else { "4" }
if ($argString -notmatch '--threads') {
    $argString += " --threads $_qthr --threads-batch $_qthr"
}

# Fix-V 2026-08-21 (Anh: "khong duoc chay song song nhieu step. chi duoc chay tuan
# tu tung step 1 luc"): llama-server dat n_parallel = auto -> 4, nen :8088 mo 4 slot
# va phuc vu 4 request CUNG LUC. Do la dung cai song song Anh cam: 4 slot x 32768 ctx
# KV cache tren VRAM, va 4 lan decode tranh nhau dung --threads pool -> CPU vot qua
# tran 20% du moi slot chi xin 4 thread. Ep --parallel 1: mot request mot luc, xep
# hang phan con lai. KV cache tu 4x xuong 1x. Guard giong Fix-T: --parallel trong
# ExtraArgs van thang.
if ($argString -notmatch '--parallel') {
    $argString += " --parallel 1"
}

# Post-mortem logs: one file per port, overwritten each launch (no spam accumulation).
$logDir = Join-Path $PSScriptRoot "..\ledger"
$errLog = Join-Path $logDir ("llama_server_{0}.err.log" -f $Port)
$outLog = Join-Path $logDir ("llama_server_{0}.out.log" -f $Port)

# Fix-ZU 2026-08-22 (root cause: HAI llama-server cung bind :8088): file nay phong
# Start-Process VO DIEU KIEN. start_llama.bat va start_qwen.bat deu co port-gate ky
# truoc khi goi, nhung KHONG phai moi caller deu di qua chung -- va tren Windows hai
# socket CO THE cung LISTENING mot cong: ke den sau len LISTENING nhung khong bao gio
# nhan duoc accept() nao (ke dau tien giu queue), nen no treo cung sau khi bind.
# Su co that 2026-08-22 20:53:22: pid 11544 phong qua file nay, bind :8088 canh pid
# 38384 (dang chay tu 08-21 14:54). Do luong: page fault DONG BANG (1409443 -> 1409443
# / 8s), cpu dung 8.91s, WS teo 55->30->16->3.9 MB, 36/36 thread o Wait, 0 I/O; ca 5
# request /health deu do 38384 tra loi (cpu delta 11544 = 0s). No khong phuc vu gi,
# chi giu 549.6 MiB VRAM vinh vien -> tong ToolQ 3415.2 MiB, sat tran 4096.
# Ke ca /v1/models cung KHONG phat hien duoc: probe di tra loi cua ke dau tien nen
# doc la "healthy", dung cai bay Fix-ZQ vua vach ra o start_bge_reranker.bat.
# Vi vay gate phai o DAY, ngay tren Start-Process, dua tren SO HUU SOCKET (pid nao
# dang Listen cong nay) chu khong dua tren HTTP.
$_holder = $null
try {
    $_holder = @(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction Stop | Select-Object -First 1 -ExpandProperty OwningProcess)[0]
} catch { $_holder = $null }
if ($_holder) {
    $_hp = Get-Process -Id $_holder -ErrorAction SilentlyContinue
    $_hn = if ($_hp) { $_hp.ProcessName } else { "unknown" }
    Write-Host "REFUSE: port $Port already LISTENING by pid $_holder ($_hn). Killing it first would risk a live server; caller must reclaim explicitly."
    exit 2
}

try {
    $proc = Start-Process -FilePath $ExePath -ArgumentList $argString `
        -RedirectStandardError $errLog -RedirectStandardOutput $outLog `
        -WindowStyle Hidden -PassThru -ErrorAction Stop
    # Fix-ZD 2026-08-21 (Anh: CPU <=20%, VRAM 2-4GB): ghi DAU VAN TAY cua lan phong
    # NAY. Ly do: mot llama-server phong TRUC TIEP (khong qua file nay) bo het tran
    # Fix-T -- n_threads = 28 thay vi 4, va --parallel 4 thay vi 1 -- va tu ben ngoai
    # KHONG the phat hien: Win32_Process.CommandLine cua no rong (integrity cao hon
    # session nguoi dung), /props khong phoi threads, con log nay thi launcher truc
    # tiep khong he ghi. Su co that: task \ToolQ-BGE-M3-Embedding (boot trigger) goi
    # llama-server.exe THANG voi -ngl 99 va khong co --threads/--parallel.
    #
    # Stamp bien "co tran hay khong" thanh cau hoi TRA LOI DUOC: pid dang nghe cong X
    # co trung pid trong stamp cua cong X khong. Khong trung = do ke khac phong, phai
    # coi la KHONG CO TRAN. Ghi SAU khi Start-Process thanh cong nen pid luon that.
    $stamp = Join-Path $logDir ("llama_launch_{0}.json" -f $Port)
    try {
        $stampObj = @{
            port     = $Port
            pid      = $proc.Id
            started  = (Get-Date).ToString("o")
            exe      = $ExePath
            args     = $argString
            capped   = [bool](($argString -match '--threads') -and ($argString -match '--parallel'))
            launcher = "start_llama_hidden.ps1"
        }
        # Fix-ZF 2026-08-21: PHAI la UTF8 KHONG BOM. Set-Content -Encoding UTF8 tren
        # PowerShell 5.1 ghi BOM (EF BB BF), va json.loads() cua Python tu choi thang:
        # "Unexpected UTF-8 BOM (decode using utf-8-sig)". Stamp nay sinh ra de MAY DOC,
        # nen stamp khong parse duoc = coi nhu khong co stamp = bao UNCAPPED OAN, dung
        # cai ma Fix-ZD/ZE muon tranh. Da gap that khi doc llama_launch_8398.json.
        # WriteAllText + UTF8Encoding($false) khong ghi BOM tren ca 5.1 va 7.
        $json = ($stampObj | ConvertTo-Json -Compress)
        [System.IO.File]::WriteAllText($stamp, $json, (New-Object System.Text.UTF8Encoding($false)))
    } catch {
        Write-Host "WARN: stamp failed: $($_.Exception.Message)"
    }
    Write-Host "Started hidden on port $Port"
    Write-Host "args: $argString"
    exit 0
} catch {
    Write-Host "ERROR: $($_.Exception.Message)"
    exit 1
}
