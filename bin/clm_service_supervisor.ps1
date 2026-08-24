# clm_service_supervisor.ps1 - keep the core ToolQ services alive 24/7.
#
# Piggybacks the 15-minute ToolQ_QnightResident task (see QnightResidentRunner.ps1),
# which already revives the q_agent gateway via QAgentWatchdog.ps1. This adds the four
# services that previously had NO supervisor and stayed down after any mid-session
# crash until the next logon:
#     :8082 librarian API      :8089 BGE-M3 embed      :8093 BGE reranker
#     :8094 BGE-M3 sparse encoder - DANG CHAY THAT tren duong retrieval production.
#           (Sua 2026-08-21: comment cu ghi "CLM_SPARSE still default OFF, no
#           production retrieval wiring yet" - sai ca hai nua. routes_read.py:356 va
#           :510 deu la os.environ.get("CLM_SPARSE", "1") == "1" nen mac dinh BAT; va
#           mot /query that tra retrieval_trace.channels["raw.sparse"] = 200 candidate
#           trong 183.4 ms. Comment cu tung dan den ket luan "co the ha :8094 de lay
#           lai 1371.5 MB VRAM" - dieu do se cat mat mot kenh retrieval dang phuc vu.)
#
# Design: probe each; relaunch a DOWN service through its own idempotent launcher.
# These services are meant to run continuously - qpause / qsleep only pause the distill
# LOOP, never the service processes - so there is nothing to gate here. When everything
# is healthy this no-ops in well under a second (three fast /health probes).
#
# :8082 is restarted through the sanctioned HighIL kill+relaunch task. That task also
# cycles the gateway ports (8088/8090/8092); the gateway is brought back by the
# QAgentWatchdog.ps1 step that QnightResidentRunner.ps1 runs right after this script.
#
# 2026-08-08 (health-fix): the supervisor now parses the q_agent gateway /health
# payload (not just 2xx). An upstream_LTNAI outage flips the gateway to
# degraded=true while the LOCAL process stays alive - we must NOT restart the
# local process for that; restart is reserved for local-down. Upstream-down is
# logged as a DEGRADED warning so soak audits can count it.
$ErrorActionPreference = "Continue"
$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$LogDir  = Join-Path $MemHome "logs"
$Log     = Join-Path $LogDir "service_supervisor.log"
New-Item -ItemType Directory -Force $LogDir | Out-Null

function Write-Sup([string]$m) {
  try { Add-Content -LiteralPath $Log -Value ("[{0}] {1}" -f (Get-Date -Format "s"), $m) -Encoding utf8 } catch { }
}

# PID currently listening on a port, or "none". Used to prove a restart really
# replaced the process instead of reporting success on the same dead PID.
function Get-PortOwnerPid([int]$Port) {
  try {
    $c = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue |
         Select-Object -First 1
    if ($c) { return [string]$c.OwningProcess }
  } catch { }
  return "none"
}

# LOCAL liveness only: process serves HTTP 2xx. Returned as bool for restart gates.
function Test-Up([int]$Port) {
  try {
    $r = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/health" -f $Port) -TimeoutSec 4 -UseBasicParsing
    return ($r.StatusCode -ge 200 -and $r.StatusCode -lt 300)
  } catch { return $false }
}

# FULL q_agent gateway payload parse: returns a structured object so callers can
# distinguish LOCAL down (restart) from UPSTREAM down (log a warning, no restart).
function Get-GwHealth([int]$Port) {
  $result = [ordered]@{
    local_up              = $false
    loading               = $false  # Fix-F 2026-08-20: 503 'Loading model'
    upstream_ok           = $null   # $true / $false / $null(unknown-at-startup)
    upstream_stale        = $false
    upstream_error_class  = $null
    degraded              = $false
    error                 = $null
  }
  try {
    $r = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/health" -f $Port) -TimeoutSec 4 -UseBasicParsing
    if ($r.StatusCode -ge 200 -and $r.StatusCode -lt 300) {
      $result.local_up = $true
      try {
        $body = $r.Content | ConvertFrom-Json
        if ($body.PSObject.Properties.Name -contains 'upstream_ok') {
          if ($null -ne $body.upstream_ok) { $result.upstream_ok = [bool]$body.upstream_ok }
        }
        $result.upstream_stale = [bool]$body.upstream_stale
        $result.degraded       = [bool]$body.degraded
        if ($body.upstream_error_class) { $result.upstream_error_class = "$($body.upstream_error_class)" }
        if ($body.upstream_last_error) {
          $e = "$($body.upstream_last_error)"
          $result.error = $e.Substring(0, [Math]::Min(120, $e.Length))
        }
      } catch { $result.error = "payload_parse_failed" }
    }
  } catch {
    $result.error = "$($_.Exception.GetType().Name)"
    # Fix-F 2026-08-20: phan biet DANG NAP voi CHET. llama-server tra HTTP 503
    # body {"error":{"message":"Loading model",...}} trong toan bo qua trinh nap.
    # Coi do la DOWN chinh la nguyen nhan vong lap kill-restart :8088.
    try {
      $resp = $_.Exception.Response
      if ($null -ne $resp) {
        $code = 0
        try { $code = [int]$resp.StatusCode } catch { }
        $raw = ""
        try {
          $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
          $raw = $sr.ReadToEnd()
          $sr.Close()
        } catch { }
        if ($code -eq 503) {
          # 503 tu llama-server/q_agent chi xay ra khi chua san sang phuc vu.
          # Doc duoc body thi khang dinh bang 'Loading model'; doc khong duoc
          # (stream da bi tieu thu) thi van coi la loading - da co LoadingGraceSec
          # chan nen khong the vien co 'dang nap' mai mai.
          $result.loading = $true
          if ($raw -match 'Loading model') { $result.error = "loading_model_503" }
          else { $result.error = "http_503_not_ready" }
        }
      }
    } catch { }
  }
  return $result
}

if (-not (Test-Up 8082)) {
  Write-Sup "DOWN :8082 librarian-api -> schtasks /run ClaudeMemLibrarianApiHighIL"
  try { schtasks /run /tn "ClaudeMemLibrarianApiHighIL" | Out-Null }
  catch { Write-Sup "restart 8082 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8089)) {
  Write-Sup "DOWN :8089 bge-m3-embed -> start_bge_m3.bat"
  try { & (Join-Path $MemHome "qsleep\bin\start_bge_m3.bat") | Out-Null }
  catch { Write-Sup "restart 8089 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8093)) {
  Write-Sup "DOWN :8093 bge-reranker -> start_bge_reranker.bat"
  try { & (Join-Path $MemHome "qsleep\bin\start_bge_reranker.bat") | Out-Null }
  catch { Write-Sup "restart 8093 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8094)) {
  Write-Sup "DOWN :8094 bge-m3-sparse -> start_bge_m3_sparse.bat"
  try { & (Join-Path $MemHome "qsleep/bin/start_bge_m3_sparse.bat") | Out-Null }
  catch { Write-Sup "restart 8094 FAILED: $($_.Exception.Message)" }
}

# q_agent gateways (8088 cloud drop-in, 8090 generation): 3-state check.
# - local_up = $false           -> DOWN, restart per the port-owner map below
# - local_up + upstream_ok=$false -> DEGRADED, do NOT restart; log so soak can count it
# - local_up + upstream_ok=$true  -> healthy
#
# FixQ-2615 (ISSUE-04): this block used to delegate BOTH ports to
# QAgentWatchdog.ps1, but that watchdog only ever probes and restarts :8090
# (QAgentWatchdog.ps1 L13/L35/L44/L57). :8088 therefore had no actual owner and
# stayed down until someone ran a launcher by hand. Ownership is now explicit:
# this supervisor owns :8088 via start_qwen.bat, the watchdog keeps :8090.
$PortOwners = @{
  8088 = @{ owner = 'supervisor';      launcher = 'qsleep\bin\start_qwen.bat' }
  8090 = @{ owner = 'QAgentWatchdog';  launcher = $null }
}
# Restart-storm guard: at most one restart attempt per port per window. A model
# that is legitimately loading must not be killed by a second attempt.
$RestartStateDir = Join-Path $MemHome "logs"
# Fix-F 2026-08-20: 300s la VO NGHIA vi sweep chay moi 900s (ToolQ_QnightResident
# rep=PT15M) -> stamp luon qua han, backoff chua bao gio can. Nay 2400s > 2 sweep.
$RestartBackoffSec = 2400
# Thoi gian toi da chap nhan mot model o trang thai 'Loading model' truoc khi coi
# la treo. 21.7 GB MXFP4 tren --cpu-moe nap ~10-25 phut; 3600s la tran an toan.
$LoadingGraceSec = 3600

function Test-RestartAllowed([int]$Port) {
  $stamp = Join-Path $RestartStateDir ("supervisor_restart_{0}.stamp" -f $Port)
  try {
    if (Test-Path -LiteralPath $stamp) {
      $age = (Get-Date) - (Get-Item -LiteralPath $stamp).LastWriteTime
      if ($age.TotalSeconds -lt $RestartBackoffSec) { return $false }
    }
  } catch { }
  try {
    New-Item -ItemType Directory -Force $RestartStateDir | Out-Null
    Set-Content -LiteralPath $stamp -Value (Get-Date -Format "s") -Encoding utf8
  } catch { }
  return $true
}

# Fix-ZK2 2026-08-22: khoi nay TUNG dat o dong 141 - TRUOC `function
# Test-RestartAllowed` (dong 213). PowerShell phan giai lenh luc CHAY theo thu tu
# tren-xuong cua script, nen loi goi Test-RestartAllowed nem
# CommandNotFoundException. Hau qua KHONG phai la crash, va do moi la cho nguy
# hiem: da do bang order4.ps1 voi ErrorActionPreference='Continue' (dung nhu dong
# 30) thi loi trong DIEU KIEN cua `if` lam CA CAU LENH `if` bi bo - khong nhanh
# nao chay - roi script CHAY TIEP lenh ke sau. Tuc la cong backoff bien mat lang
# le va launcher duoc phong MOI VONG SWEEP. Do chinh la vet trong
# logs/service_supervisor.log: 08:14:45 va 08:29:45 deu 'ap tran lai' ma khong he
# co dong 'con trong backoff' nao o giua, va supervisor_restart_8089.stamp mai
# 08:29 moi xuat hien. Tu 08:44 tro di log moi bat dau xen ke
# 'con trong backoff' - dau hieu backoff that su hoat dong.
# Phai nam SAU ca Test-Up (52), Write-Sup (36) va Test-RestartAllowed.
# Fix-ZK 2026-08-21 (Anh: CPU <=20%, VRAM 2-4GB la TRAN).
# Cac khoi tren chi phan ung khi cong DOWN. Mot service UP nhung KHONG CO TRAN thi
# khong ai cham vao - va do chinh la trang thai that cua :8089: scheduled task
# \ToolQ-BGE-M3-Embedding goi llama-server.exe THANG (-ngl 99, khong --threads,
# khong --parallel) moi lan boot, nen tran Fix-T/Fix-V khong bao gio duoc ap.
# Doi action cua task do can quyen elevated (Set-ScheduledTask tra "Access is
# denied" tu session thuong), nen sweep 15 phut nay la duong dong lo HIEN CO.
#
# An toan: check_llama_capped.ps1 -Enforce chi giet khi image DUNG la
# llama-server.exe (khac -> 4 FOREIGN, khong cham) VA khong con client ESTABLISHED
# (con -> 3 BUSY, de yen). Cong RANH moi restart, nen khong cat ngang mot run.
# Backoff dung chung Test-RestartAllowed (2400s) de khong lap vo tan neu launcher
# that bai. 8088 KHONG nam trong danh sach: Qwen MXFP4 21.7 GB nap ~13.5 phut, va
# khoi gateway 3-trang-thai o duoi da so huu quyet dinh restart cua no roi.
# CHI 8089. Da thu 8094 va BO: check_llama_capped.ps1 doi chieu pid dang nghe voi
# llama_launch_<port>.json - stamp ma CHI start_llama_hidden.ps1 ghi. :8094 la
# bge_m3_sparse_server.py chay duoi python3.12.exe (do luong live: pid 20044,
# image python3.12.exe) nen KHONG BAO GIO co stamp -> vinh vien rc=1 UNCAPPED, va
# start_bge_m3_sparse.bat khi duoc goi chi tra "already serving ... exit 0". Ket qua
# la mot vong vo ich moi 40 phut, ghi log "ap tran lai" trong khi khong he ap duoc
# gi - dung loai log doi lua nguoi doc. :8093 (bge reranker torch, CPU-only co y)
# cung cung ly do. Muon ap tran cho hai cong python thi phai la co che khac
# (affinity / torch thread env), khong phai launch stamp cua llama.
#
# Fix-ZM/ZN 2026-08-22: "co che khac" do GIO DA CO, va no nam o LUC KHOI DONG chu
# khong phai o sweep, nen $CapPorts van dung la chi 8089:
#   :8093 bge_reranker_server.py  -> CLM_RERANK_DEVICE=cpu + CLM_RERANK_THREADS=4
#                                    (torch.set_num_threads) trong start_bge_reranker.bat
#   :8094 bge_m3_sparse_server.py -> CLM_SPARSE_DEVICE=cpu (BGEM3FlagModel devices=)
#                                    + OMP/MKL_NUM_THREADS=4 trong start_bge_m3_sparse.bat
# Do luong sau khi ap: :8093 14.3% CPU, :8094 13.8% CPU (3.9/28 core) duoi tai
# sparse that, va VRAM ToolQ 4256.8 -> 2865.3 MiB (rieng :8094 1391.5 -> 0) theo
# perf counter "GPU Process Memory(pid_*)\Dedicated Usage", vi nvidia-smi tra
# [N/A] cho used_memory tren Windows WDDM. Env cap chi an khi tien trinh duoc
# khoi dong LAI qua .bat - sweep khong the ap nong vao mot pid dang chay.
#
# Luu y ve :8088 (do 2026-08-22): pid do boot-task khoi dong nen KHONG co stamp,
# va check_llama_capped.ps1 8088 bao "UNCAPPED (stamp pid=0)" - day la BAO DONG
# GIA: log cua chinh llama cho pid do ghi "n_threads = 4 (n_threads_batch = 4) / 28"
# va "n_slots = 1", tuc tran CPU DANG duoc ap that. Thieu stamp la khoang trong
# BAO CAO, khong phai vi pham tran - va cung la ly do nua de khong dua 8088 vao
# $CapPorts: enforce se giet mot tien trinh dang dung tran de nap lai 13.5 phut.
$CapPorts = @{ 8089 = "qsleep/bin/start_bge_m3.bat" }
$CapChecker = Join-Path $MemHome "qsleep/bin/check_llama_capped.ps1"
if (Test-Path -LiteralPath $CapChecker) {
  foreach ($capPort in $CapPorts.Keys) {
    if (-not (Test-Up $capPort)) { continue }
    $rc = 99
    try {
      & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $CapChecker -Port $capPort *> $null
      $rc = $LASTEXITCODE
    } catch { Write-Sup "cap-check $capPort FAILED: $($_.Exception.Message)"; continue }
    if ($rc -eq 0) { continue }
    if ($rc -ne 1) {
      Write-Sup "UNCAPPED :$capPort nhung chua the xu ly (check rc=${rc}: 2=DOWN 3=BUSY 4=FOREIGN)"
      continue
    }
    if (-not (Test-RestartAllowed $capPort)) {
      Write-Sup "UNCAPPED :$capPort - con trong backoff, bo qua vong nay"
      continue
    }
    Write-Sup "UNCAPPED :$capPort -> ap tran lai qua $($CapPorts[$capPort])"
    try { & (Join-Path $MemHome $CapPorts[$capPort]) | Out-Null }
    catch { Write-Sup "recap $capPort FAILED: $($_.Exception.Message)" }
  }
}

foreach ($gwPort in 8088, 8090) {
  $gw = Get-GwHealth $gwPort
  $spec = $PortOwners[$gwPort]
  # Fix-F 2026-08-20: DANG NAP != DOWN. llama-server :8088 tra 503
  # {"message":"Loading model"} trong suot luc nap. Truoc day Get-GwHealth coi
  # moi non-2xx la local_up=$false -> sweep 15 phut nay dispatch start_qwen.bat ->
  # start_qwen probe_model that bai (con dang nap) -> taskkill /F cai PID dang nap
  # -> relaunch -> lap vo tan. Do dem 2026-08-20: PID 209800(10:29) -> 117708(10:44)
  # -> 270640(10:59), WorkingSet chi 0.21 GB, khong bao gio nap xong. Model MXFP4
  # 21.7 GB tren --cpu-moe can nhieu hon 900s. Nay: dang nap thi CHI log va di.
  if ($gw.loading) {
    $lstamp = Join-Path $RestartStateDir ("supervisor_loading_{0}.stamp" -f $gwPort)
    $lage = -1
    try {
      if (Test-Path -LiteralPath $lstamp) {
        $lage = [int]((Get-Date) - (Get-Item -LiteralPath $lstamp).LastWriteTime).TotalSeconds
      } else {
        New-Item -ItemType Directory -Force $RestartStateDir | Out-Null
        Set-Content -LiteralPath $lstamp -Value (Get-Date -Format "s") -Encoding utf8
        $lage = 0
      }
    } catch { }
    if ($lage -ge 0 -and $lage -lt $LoadingGraceSec) {
      Write-Sup ("LOADING :{0} model dang nap {1}s (grace {2}s) -> KHONG restart" -f $gwPort, $lage, $LoadingGraceSec)
      continue
    }
    Write-Sup ("LOADING :{0} qua grace {1}s -> coi nhu treo, cho phep restart" -f $gwPort, $LoadingGraceSec)
    try { Remove-Item -LiteralPath $lstamp -Force -ErrorAction SilentlyContinue } catch { }
  } elseif ($gw.local_up) {
    # Nap xong -> xoa dau moc de lan nap sau lai co grace day du.
    try {
      $lstamp = Join-Path $RestartStateDir ("supervisor_loading_{0}.stamp" -f $gwPort)
      if (Test-Path -LiteralPath $lstamp) { Remove-Item -LiteralPath $lstamp -Force -ErrorAction SilentlyContinue }
    } catch { }
  }
  if (-not $gw.local_up) {
    if ($spec.owner -ne 'supervisor') {
      Write-Sup ("DOWN :{0} q_agent gateway local ({1} owns restart)" -f $gwPort, $spec.owner)
      continue
    }
    $pidBefore = Get-PortOwnerPid $gwPort
    if (-not (Test-RestartAllowed $gwPort)) {
      Write-Sup ("DOWN :{0} restart SUPPRESSED by {1}s backoff pid_before={2}" -f $gwPort, $RestartBackoffSec, $pidBefore)
      continue
    }
    $launcher = Join-Path $MemHome $spec.launcher
    Write-Sup ("DOWN :{0} q_agent gateway local -> {1} (supervisor owns restart) pid_before={2}" -f $gwPort, $spec.launcher, $pidBefore)
    if (-not (Test-Path -LiteralPath $launcher)) {
      Write-Sup ("restart {0} FAILED: launcher missing {1}" -f $gwPort, $launcher)
      continue
    }
    # start_qwen.bat already waits up to 120 s for identity readiness. Calling it
    # inline would block this supervisor for minutes on every sweep (it is run on
    # a schedule), so dispatch it detached and record the launch; the NEXT sweep
    # observes the outcome and the backoff stamp prevents a restart storm.
    try {
      $spawn = Start-Process -FilePath "cmd.exe" `
                             -ArgumentList @("/c", "`"$launcher`"") `
                             -WindowStyle Hidden -PassThru
      Write-Sup ("restart {0} dispatched launcher_pid={1} pid_before={2} (readiness verified next sweep)" -f `
                 $gwPort, $spawn.Id, $pidBefore)
      Set-Content -LiteralPath (Join-Path $RestartStateDir ("supervisor_restart_{0}.pending" -f $gwPort)) `
                  -Value $pidBefore -Encoding utf8
    } catch {
      Write-Sup ("restart {0} FAILED: {1}" -f $gwPort, $_.Exception.Message)
    }
  } elseif ($gw.upstream_ok -eq $false) {
    $errSnippet = if ($gw.error) { $gw.error } else { '?' }
    $errClass   = if ($gw.upstream_error_class) { $gw.upstream_error_class } else { 'unknown' }
    Write-Sup ("DEGRADED :{0} upstream=LTNAI_DOWN class={1} err={2} (no restart - local process alive)" -f $gwPort, $errClass, $errSnippet)
  } else {
    # Close the loop on a restart this supervisor dispatched earlier: without
    # this the log would only ever show the attempt, never the recovery.
    $pending = Join-Path $RestartStateDir ("supervisor_restart_{0}.pending" -f $gwPort)
    if (Test-Path -LiteralPath $pending) {
      Write-Sup ("restart {0} result success=true pid_after={1} (recovery confirmed)" -f `
                 $gwPort, (Get-PortOwnerPid $gwPort))
      Remove-Item -LiteralPath $pending -Force -ErrorAction SilentlyContinue
    }
  }
}

# Bounded log: never let this audit file grow without limit.
try {
  $lines = @(Get-Content -LiteralPath $Log -ErrorAction SilentlyContinue)
  if ($lines.Count -gt 1200) { $lines[($lines.Count - 800)..($lines.Count - 1)] | Set-Content -LiteralPath $Log -Encoding utf8 }
} catch { }
