# clm_service_supervisor.ps1 - keep the core ToolQ services alive 24/7.
#
# Piggybacks the 15-minute ToolQ_QnightResident task (see QnightResidentRunner.ps1).
# Phase -1.1 (2026-08-27): this script is the ONLY health SOT. QAgentWatchdog.ps1
# is no longer invoked by the runner. Do not add a second restarter.
# Services that previously had NO supervisor and stayed down after any mid-session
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
# :8082 is recovered through its isolated API runner; :8088 uses start_qwen.bat.
# :8090 is observed (pid/model/generation/last_success_ts) but NOT auto-restarted:
# upstream LTNAI degrade must not recycle the local gateway process.
#
# 2026-08-08 (health-fix): the supervisor now parses the q_agent gateway /health
# payload (not just 2xx). An upstream_LTNAI outage flips the gateway to
# degraded=true while the LOCAL process stays alive - we must NOT restart the
# local process for that; restart is reserved for local-down. Upstream-down is
# logged as a DEGRADED warning so soak audits can count it.
$ErrorActionPreference = "Continue"
$MemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$LogDir  = Join-Path $MemHome "logs"
$Log     = Join-Path $LogDir "service_supervisor.log"
New-Item -ItemType Directory -Force $LogDir | Out-Null

function Write-Sup([string]$m) {
  try { Add-Content -LiteralPath $Log -Value ("[{0}] {1}" -f (Get-Date -Format "s"), $m) -Encoding utf8 } catch { }
}

# Singleton guard (fix 2026-10-09): only one supervisor instance at a time.
# Prevents pile-up when a hung instance never exits and the 15-min task fires again.
$Script:SupervisorMutex = New-Object System.Threading.Mutex($false, "Global\ClmServiceSupervisor")
$acquired = $false
try { $acquired = $Script:SupervisorMutex.WaitOne(0) } catch [System.Threading.AbandonedMutexException] { $acquired = $true }
if (-not $acquired) {
  Write-Sup "Another supervisor instance is already running. Exiting."
  exit 0
}

$ExpectedQwenModel = "Qwen3.6-35B-A3B-MXFP4_MOE.gguf"

. (Join-Path $PSScriptRoot "clm_port_identity.ps1")

# Capture is shared; the expected Qwen model is supervisor policy.
function Get-PortOwnerIdentity([int]$Port) {
  $result = Get-PortOwnerProcessIdentity $Port
  if ($result.known -and $result.command_line -and $result.command_line.IndexOf($ExpectedQwenModel, [System.StringComparison]::OrdinalIgnoreCase) -ge 0) {
    $result.model = $ExpectedQwenModel
  }
  return $result
}

function Test-QwenOwnerCompatible($Identity) {
  if ($null -eq $Identity -or -not $Identity.known) { return $false }
  if ([string]$Identity.process_name -ine "llama-server.exe") { return $false }
  return ([string]$Identity.model -ieq $ExpectedQwenModel)
}

# LOCAL liveness: HTTP 2xx OR 503 "Loading model". Loading is not DOWN; do not
# restack the launcher. Returned as bool for the restart gates below.
function Test-Up([int]$Port) {
  $h = Get-GwHealth $Port
  return ($h.local_up -or $h.loading)
}

# Capture HTTP status and a bounded body even for non-2xx responses.
function Invoke-SupervisorHttp([int]$Port, [string]$Path = "/health") {
  $result = [ordered]@{ status = $null; content = ""; error = $null }
  try {
    $r = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}{1}" -f $Port, $Path) -TimeoutSec 4 -UseBasicParsing
    $result.status = [int]$r.StatusCode
    $result.content = [string]$r.Content
  } catch {
    $result.error = "$($_.Exception.GetType().Name)"
    $resp = $_.Exception.Response
    if ($null -ne $resp) {
      try { $result.status = [int]$resp.StatusCode } catch { }
      try {
        if ($_.ErrorDetails -and $_.ErrorDetails.Message) {
          $result.content = [string]$_.ErrorDetails.Message
        }
      } catch { }
      if (-not $result.content) {
        try {
          $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
          $result.content = $sr.ReadToEnd()
          $sr.Close()
        } catch { }
      }
    }
  }
  if ($result.content.Length -gt 4096) { $result.content = $result.content.Substring(0, 4096) }
  return [pscustomobject]$result
}

# Structured gateway state. A 503 is Loading only when its body proves it.
function Get-GwHealth([int]$Port) {
  $result = [ordered]@{
    local_up = $false; loading = $false; state = "down"; status = $null
    body_preview = ""; upstream_ok = $null; upstream_stale = $false
    upstream_error_class = $null; degraded = $false; error = $null
    reason = "CONNECTION_ERROR"; model = ""
  }
  $probe = Invoke-SupervisorHttp $Port "/health"
  $result.status = $probe.status
  $raw = [string]$probe.content
  $preview = (($raw -replace '\s+', ' ').Trim())
  if ($preview.Length -gt 240) { $preview = $preview.Substring(0, 240) }
  $result.body_preview = $preview
  if ($null -eq $probe.status) {
    $result.error = $probe.error
    return [pscustomobject]$result
  }
  if ($probe.status -ge 200 -and $probe.status -lt 300) {
    $result.local_up = $true; $result.state = "ready"; $result.reason = "READY"
    try {
      $body = $raw | ConvertFrom-Json
      $validPayload = ($null -ne $body -and $body -is [pscustomobject])
      foreach ($field in 'upstream_ok','upstream_stale','degraded') {
        if ($null -ne $body.$field -and $body.$field -isnot [bool]) { $validPayload = $false }
      }
      if (-not $validPayload) {
        $result.error = "payload_schema_invalid"
        return [pscustomobject]$result
      }
      $result.upstream_ok = $body.upstream_ok
      $result.upstream_stale = ($body.upstream_stale -eq $true)
      $result.degraded = ($body.degraded -eq $true)
      if ($body.upstream_error_class) { $result.upstream_error_class = "$($body.upstream_error_class)" }
      if ($body.model) { $result.model = [string]$body.model }
      if ($body.upstream_last_error) {
        $e = "$($body.upstream_last_error)"
        $result.error = $e.Substring(0, [Math]::Min(120, $e.Length))
      }
    } catch { $result.error = "payload_parse_failed" }
    return [pscustomobject]$result
  }
  if ($probe.status -eq 503 -and $raw -match '(?i)Loading model') {
    $result.loading = $true; $result.state = "loading"
    $result.reason = "LOADING_MODEL"; $result.error = "loading_model_503"
  } else {
    $result.state = "down"; $result.reason = ("HTTP_{0}" -f $probe.status)
    $result.error = if ($preview) { $preview } else { $result.reason }
  }
  return [pscustomobject]$result
}

# Liveness alone cannot detect an encoder stuck behind its model lock.
# Probe one short input once per supervisor tick; failures are observable, not
# permission to stack another GPU process on an already-live port.
function Get-SparseHealth {
  $h = Get-GwHealth 8094
  $h | Add-Member -NotePropertyName encode_ok -NotePropertyValue $null
  if (-not $h.local_up -or $h.loading) { return $h }
  try {
    $r = Invoke-WebRequest -Uri "http://127.0.0.1:8094/encode_sparse" -Method Post -Body '{"texts":["ToolQ sparse health probe"]}' -ContentType "application/json; charset=utf-8" -TimeoutSec 4 -UseBasicParsing
    if ([int]$r.StatusCode -ne 200) { throw "encode HTTP status" }
    $body = [string]$r.Content | ConvertFrom-Json
    if ($body.sparse -isnot [array] -or $body.sparse.Count -ne 1 -or
        $body.sparse[0] -isnot [pscustomobject]) { throw "encode payload shape" }
    $weights = @($body.sparse[0].PSObject.Properties)
    if ($weights.Count -eq 0) { throw "empty sparse probe" }
    foreach ($entry in $weights) {
      if ($entry.Name -notmatch '^\d+$' -or $entry.Value -isnot [ValueType] -or
          $entry.Value -is [bool]) { throw "encode weight type" }
      $weight = [double]$entry.Value
      if ([double]::IsNaN($weight) -or [double]::IsInfinity($weight) -or $weight -le 0) {
        throw "encode weight value"
      }
    }
    $h.encode_ok = $true
  } catch {
    $h.encode_ok = $false; $h.degraded = $true; $h.state = "degraded"
    $h.reason = "SPARSE_ENCODE_FAILED"; $h.error = $_.Exception.GetType().Name
  }
  return $h
}

function Ensure-SparseService {
  $h = Get-SparseHealth
  if (-not ($h.local_up -or $h.loading)) {
    Write-Sup "DOWN :8094 bge-m3-sparse -> start_bge_m3_sparse.bat"
    try { Start-Process -FilePath (Join-Path $InstallRoot "qsleep/bin/start_bge_m3_sparse.bat") -WindowStyle Hidden | Out-Null }
    catch { Write-Sup "restart 8094 FAILED: $($_.Exception.Message)" }
  } elseif ($h.encode_ok -eq $false) {
    Write-Sup "DEGRADED :8094 encode_sparse reason=$($h.reason) error=$($h.error)"
  }
  return $h
}

# Isolated recovery: quote -File because MemHome has spaces. This script is a
# 15-minute one-shot (ToolQ_QnightResident piggyback), NOT a resident loop.
# Between ticks a killed :8082 stays down. An isolated runner start is visible
# to Test-Up on the next tick (true -> no-op); supervisor does not reparent it.
if (-not (Test-Up 8082)) {
  $apiRunner = Join-Path $InstallRoot "bin\clm_librarian_api_runner.ps1"
  Write-Sup "DOWN :8082 librarian-api -> clm_librarian_api_runner.ps1"
  try {
    if (-not (Test-Path -LiteralPath $apiRunner)) { throw "missing launcher: $apiRunner" }
    $apiArgs = @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ('"{0}"' -f $apiRunner))
    Start-Process -FilePath "powershell.exe" -ArgumentList $apiArgs -WindowStyle Hidden | Out-Null
  }
  catch { Write-Sup "restart 8082 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8089)) {
  Write-Sup "DOWN :8089 bge-m3-embed -> start_bge_m3.bat"
  # Fix 2026-10-09: fire-and-forget (was blocking & call that hung supervisor)
  try { Start-Process -FilePath (Join-Path $InstallRoot "qsleep\bin\start_bge_m3.bat") -WindowStyle Hidden | Out-Null }
  catch { Write-Sup "restart 8089 FAILED: $($_.Exception.Message)" }
}
if (-not (Test-Up 8093)) {
  Write-Sup "DOWN :8093 bge-reranker -> start_bge_reranker.bat"
  # Fix 2026-10-09: fire-and-forget (was blocking & call that hung supervisor)
  try { Start-Process -FilePath (Join-Path $InstallRoot "qsleep\bin\start_bge_reranker.bat") -WindowStyle Hidden | Out-Null }
  catch { Write-Sup "restart 8093 FAILED: $($_.Exception.Message)" }
}
Ensure-SparseService | Out-Null

# q_agent gateways (8088 cloud drop-in, 8090 generation): 3-state check.
# - local_up = $false           -> DOWN, restart per the port-owner map below
# - local_up + upstream_ok=$false -> DEGRADED, do NOT restart; log so soak can count it
# - local_up + upstream_ok=$true  -> healthy
# FixQ-2615 (ISSUE-04): this block used to delegate BOTH ports to
# QAgentWatchdog.ps1, but that watchdog only ever probes and restarts :8090.
# :8088 therefore had no actual owner and stayed down until a manual launch.
# Phase -1.1 (2026-08-27): supervisor is the only SOT. It owns :8088 via
# start_qwen.bat and, since this change, :8090 via qsleep\bin\QAgentRecovery.ps1:
# the competing QAgentWatchdog.ps1 is retired, so a local-down :8090 is RESTARTED
# here, not merely observed as before. QAgentRecovery.ps1 is a script, not an exe,
# so :8090 dispatches through powershell.exe -File -Recover (see the launch branch
# below); a bare `cmd /c "<path>.ps1"` would not run it.
$PortOwners = @{
  8088 = @{ owner = 'supervisor'; launcher = 'qsleep\bin\start_qwen.bat' }
  8090 = @{ owner = 'supervisor'; launcher = 'qsleep\bin\QAgentRecovery.ps1' }
}
# q_agent recovery is health-based and owns the coupled :8092/:8090 process.
# Persistent state is keyed by port but records PID/start/model generation.
$RestartStateDir = Join-Path $MemHome "logs"
$RestartBackoffSec = 2400
$LoadingGraceSec = 3600

function Get-SupervisorStatePath([int]$Port) {
  return (Join-Path $RestartStateDir ("supervisor_state_{0}.json" -f $Port))
}

function New-SupervisorState([int]$Port) {
  return [pscustomobject][ordered]@{
    schema = 1; port = $Port; state = "unknown"; generation = ""; pid = $null
    process_start_utc = ""; model = ""; first_seen_utc = ""; last_seen_utc = ""
    recovery_attempted = $false; recovery_attempted_utc = ""; cooldown_until_utc = ""
    pending = $false; pid_before = $null; generation_before = ""
    last_logged_key = ""; updated_utc = ""; last_success_ts = ""; recovery_blocked = $false
  }
}

function Get-SupervisorState([int]$Port) {
  $path = Get-SupervisorStatePath $Port
  if (-not (Test-Path -LiteralPath $path)) { return (New-SupervisorState $Port) }
  try {
    $state = Get-Content -LiteralPath $path -Raw -Encoding utf8 | ConvertFrom-Json
    if ($null -eq $state -or [int]$state.schema -ne 1 -or [int]$state.port -ne $Port) {
      throw "invalid supervisor state schema"
    }
    # Older state files receive every new field before any branch mutates them.
    $defaults = New-SupervisorState $Port
    foreach ($property in $defaults.PSObject.Properties) {
      if ($state.PSObject.Properties.Name -notcontains $property.Name) {
        $state | Add-Member -NotePropertyName $property.Name -NotePropertyValue $property.Value
      }
    }
    foreach ($field in 'pending','recovery_attempted','recovery_blocked') {
      if ($state.$field -isnot [bool]) { throw "invalid state boolean: $field" }
    }
    return $state
  } catch {
    $state = New-SupervisorState $Port
    $state.state = "unknown"
    $state.last_logged_key = "state_corrupt"
    $state.recovery_blocked = $true
    Write-Sup ("STATE :{0} unreadable -> fail closed ({1})" -f $Port, $_.Exception.Message)
    return $state
  }
}

function Save-SupervisorState([int]$Port, $State) {
  $tempPath = $null
  try {
    New-Item -ItemType Directory -Force $RestartStateDir -ErrorAction Stop | Out-Null
    $State.updated_utc = (Get-Date).ToUniversalTime().ToString("o")
    $path = Get-SupervisorStatePath $Port
    $tempPath = $path + "." + [guid]::NewGuid().ToString("N") + ".tmp"
    $json = $State | ConvertTo-Json -Depth 4 -ErrorAction Stop
    [IO.File]::WriteAllText($tempPath, $json, [Text.UTF8Encoding]::new($false))
    if ([IO.File]::Exists($path)) { [IO.File]::Replace($tempPath, $path, [System.Management.Automation.Language.NullString]::Value) }
    else { [IO.File]::Move($tempPath, $path) }
    return $true
  } catch {
    Write-Sup ("STATE :{0} write FAILED: {1}" -f $Port, $_.Exception.Message)
    return $false
  } finally {
    if ($tempPath -and [IO.File]::Exists($tempPath)) {
      try { [IO.File]::Delete($tempPath) } catch { Write-Sup "STATE temporary cleanup failed: $tempPath" }
    }
  }
}

function Write-TransitionOnly([int]$Port, $State, [string]$Key, [string]$Message) {
  if ([string]$State.last_logged_key -ne $Key) {
    Write-Sup $Message
    $State.last_logged_key = $Key
  }
}

function Reset-LoadingGeneration([int]$Port, $Identity, [datetime]$NowUtc, $PreviousState = $null) {
  $state = New-SupervisorState $Port
  if ($PreviousState) {
    # Cooldown belongs to the port; a new process does not reset the restart rate.
    $state.cooldown_until_utc = $PreviousState.cooldown_until_utc
    $state.last_success_ts = $PreviousState.last_success_ts
    $state.recovery_blocked = $PreviousState.recovery_blocked
  }
  $state.state = "loading"
  $state.generation = [string]$Identity.generation
  $state.pid = $Identity.pid
  $state.process_start_utc = [string]$Identity.process_start_utc
  $state.model = [string]$Identity.model
  $state.first_seen_utc = $NowUtc.ToString("o")
  $state.last_seen_utc = $NowUtc.ToString("o")
  return $state
}

function Get-LoadingRecoveryDecision($State, $Identity, [datetime]$NowUtc) {
  if ($State.recovery_blocked) { return "state_invalid" }
  if (-not (Test-QwenOwnerCompatible $Identity)) { return "owner_refused" }
  if ([string]$State.generation -ne [string]$Identity.generation) { return "new_generation" }
  if ([bool]$State.recovery_attempted) { return "exhausted" }
  if ($State.cooldown_until_utc) {
    try { if ($NowUtc -lt [datetime]::Parse([string]$State.cooldown_until_utc).ToUniversalTime()) { return "cooldown" } } catch { return "state_invalid" }
  }
  try { $age = ($NowUtc - [datetime]::Parse([string]$State.first_seen_utc).ToUniversalTime()).TotalSeconds }
  catch { return "state_invalid" }
  if ($age -lt $LoadingGraceSec) { return "wait" }
  return "recover"
}

function Test-SameGeneration($Expected, $Current) {
  if ($null -eq $Expected -or $null -eq $Current) { return $false }
  if (-not (Test-QwenOwnerCompatible $Current)) { return $false }
  return ([int]$Expected.pid -eq [int]$Current.pid -and [string]$Expected.generation -ceq [string]$Current.generation)
}

function Test-RestartAllowed([int]$Port) {
  $stamp = Join-Path $RestartStateDir ("supervisor_restart_{0}.stamp" -f $Port)
  try {
    if (Test-Path -LiteralPath $stamp) {
      $age = (Get-Date) - (Get-Item -LiteralPath $stamp).LastWriteTime
      if ($age.TotalSeconds -lt $RestartBackoffSec) { return $false }
    }
  } catch { return $false }
  # Read-only compatibility gate. Durable JSON cooldown is reserved before dispatch.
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
$CapChecker = Join-Path $InstallRoot "qsleep/bin/check_llama_capped.ps1"
if (Test-Path -LiteralPath $CapChecker) {
  foreach ($capPort in $CapPorts.Keys) {
    if (-not (Test-Up $capPort)) { continue }
    $rc = 99
    $rc = 99
    try {
      # Fix 2026-10-09: timeout guard (was blocking & call that could hang supervisor)
      $job = Start-Job -ScriptBlock { param($c, $p) & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $c -Port $p *> $null; $LASTEXITCODE } -ArgumentList $CapChecker, $capPort
      if (Wait-Job $job -Timeout 30) { $rc = Receive-Job $job } else { Write-Sup "cap-check $capPort TIMEOUT after 30s"; Stop-Job $job }
      Remove-Job $job -Force
    } catch { Write-Sup "cap-check $capPort FAILED: $($_.Exception.Message)"; continue }
    if ($rc -eq 0) { continue }
    if ($rc -ne 1) {
      Write-Sup "UNCAPPED :$capPort nhung chua the xu ly (check rc=${rc}: 2=DOWN 3=BUSY 4=FOREIGN)"
      continue
    }
    # A check-only result cannot prove a live process was recapped. The idempotent
    # launcher would leave that process unchanged. Report the actionable condition.
    Write-Sup "UNCAPPED :$capPort detected; current process unchanged (explicit capped recovery required)"
  }
}

foreach ($gwPort in 8088, 8090) {
  $nowUtc = (Get-Date).ToUniversalTime()
  $gw = Get-GwHealth $gwPort
  $spec = $PortOwners[$gwPort]
  $state = Get-SupervisorState $gwPort
  if ($state.recovery_blocked) {
    Write-Sup ("STATE :{0} recovery blocked; repair unreadable state before retry" -f $gwPort)
    continue
  }
  $loadingRecovery = $false
  $expectedIdentity = $null

  if ($gw.loading) {
    if ($gwPort -ne 8088) {
      $state.state = "unknown"
      Write-TransitionOnly $gwPort $state ("loading_unowned|{0}" -f $gwPort) ("LOADING :{0} body confirmed but no identity policy -> fail closed" -f $gwPort)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    $identity = Get-PortOwnerIdentity $gwPort
    if (-not (Test-QwenOwnerCompatible $identity)) {
      $state.state = "unknown"
      Write-TransitionOnly $gwPort $state ("loading_owner_refused|{0}|{1}" -f $identity.pid, $identity.reason) ("LOADING :{0} owner REFUSED pid={1} name={2} reason={3}" -f $gwPort, $identity.pid, $identity.process_name, $identity.reason)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    if ([string]$state.generation -ne [string]$identity.generation) {
      $state = Reset-LoadingGeneration $gwPort $identity $nowUtc $state
    } else {
      $state.state = "loading"; $state.last_seen_utc = $nowUtc.ToString("o")
      $state.pid = $identity.pid; $state.process_start_utc = $identity.process_start_utc
      $state.model = $identity.model
    }
    $decision = Get-LoadingRecoveryDecision $state $identity $nowUtc
    $ageSec = 0
    try { $ageSec = [int](($nowUtc - [datetime]::Parse([string]$state.first_seen_utc).ToUniversalTime()).TotalSeconds) } catch { }
    if ($decision -eq "wait") {
      Write-TransitionOnly $gwPort $state ("loading|{0}" -f $state.generation) ("LOADING :{0} pid={1} generation={2} age={3}s grace={4}s -> no restart" -f $gwPort, $identity.pid, $identity.generation, $ageSec, $LoadingGraceSec)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    if ($decision -eq "exhausted") {
      Write-TransitionOnly $gwPort $state ("loading_exhausted|{0}" -f $state.generation) ("LOADING :{0} recovery already attempted for generation={1} -> no loop" -f $gwPort, $state.generation)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    if ($decision -eq "cooldown") {
      Write-TransitionOnly $gwPort $state ("loading_cooldown|{0}" -f $state.generation) ("LOADING :{0} generation={1} recovery cooldown until {2}" -f $gwPort, $state.generation, $state.cooldown_until_utc)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    if ($decision -ne "recover") {
      Write-TransitionOnly $gwPort $state ("loading_refused|{0}|{1}" -f $state.generation, $decision) ("LOADING :{0} recovery REFUSED decision={1} generation={2}" -f $gwPort, $decision, $state.generation)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    $revalidated = Get-PortOwnerIdentity $gwPort
    if (-not (Test-SameGeneration $identity $revalidated)) {
      Write-TransitionOnly $gwPort $state ("loading_generation_changed|{0}|{1}" -f $identity.generation, $revalidated.generation) ("LOADING :{0} PID/generation changed before recovery -> refused" -f $gwPort)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    $state.recovery_attempted = $true
    $state.recovery_attempted_utc = $nowUtc.ToString("o")
    $state.cooldown_until_utc = $nowUtc.AddSeconds($RestartBackoffSec).ToString("o")
    $state.pending = $true
    $state.pid_before = $revalidated.pid
    $state.generation_before = $revalidated.generation
    $state.state = "recovering"
    Write-TransitionOnly $gwPort $state ("loading_recover|{0}" -f $state.generation) ("LOADING :{0} grace expired -> one recovery for pid={1} generation={2}" -f $gwPort, $revalidated.pid, $revalidated.generation)
    if (-not (Save-SupervisorState $gwPort $state)) { continue }
    $loadingRecovery = $true
    $expectedIdentity = $revalidated
  } elseif ($gw.local_up) {
    # Observe-only identity for every gateway port. Previously skipped for
    # :8090, which left supervisor_state_8090.json with pid:null / generation:"".
    $readyIdentity = Get-PortOwnerIdentity $gwPort
    $readyGeneration = if ($readyIdentity -and $readyIdentity.known) { [string]$readyIdentity.generation } else { "http-ready" }
    $wasPending = [bool]$state.pending
    if ($readyIdentity -and $readyIdentity.known -and [string]$state.generation -cne $readyGeneration) {
      $state = Reset-LoadingGeneration $gwPort $readyIdentity $nowUtc $state
    }
    $isDegraded = ($gw.upstream_ok -eq $false -or $gw.degraded -eq $true -or $gw.upstream_stale -eq $true)
    $state.state = if ($isDegraded) { "degraded" } else { "ready" }
    $state.last_seen_utc = $nowUtc.ToString("o")
    if ($readyIdentity -and $readyIdentity.known) {
      $state.generation = $readyIdentity.generation; $state.pid = $readyIdentity.pid
      $state.process_start_utc = $readyIdentity.process_start_utc
      if ($readyIdentity.model) { $state.model = $readyIdentity.model }
    }
    if (-not [string]$state.model -and $gw.model) { $state.model = [string]$gw.model }
    if ($state.state -eq "ready") { $state.last_success_ts = $nowUtc.ToString("o") }
    $state.pending = $false
    if ($isDegraded) {
      $errSnippet = if ($gw.error) { $gw.error } else { '?' }
      $errClass = if ($gw.upstream_error_class) { $gw.upstream_error_class } else { 'unknown' }
      Write-TransitionOnly $gwPort $state ("degraded|{0}|{1}" -f $readyGeneration, $errClass) ("DEGRADED :{0} upstream=LTNAI_DOWN class={1} err={2} (local alive)" -f $gwPort, $errClass, $errSnippet)
    } elseif ($wasPending) {
      Write-TransitionOnly $gwPort $state ("recovered|{0}" -f $readyGeneration) ("RECOVERED :{0} pid_after={1} generation={2}" -f $gwPort, (Get-PortOwnerPid $gwPort), $readyGeneration)
    } else {
      Write-TransitionOnly $gwPort $state ("ready|{0}" -f $readyGeneration) ("READY :{0} generation={1}" -f $gwPort, $readyGeneration)
    }
    [void](Save-SupervisorState $gwPort $state)
    continue
  }

  if (-not $gw.local_up) {
    if ($spec.owner -ne 'supervisor') {
      $state.state = "down"
      Write-TransitionOnly $gwPort $state ("down_unowned|{0}" -f $gw.reason) ("DOWN :{0} local reason={1}; {2} owns recovery" -f $gwPort, $gw.reason, $spec.owner)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }

    $ownerBefore = Get-PortOwnerIdentity $gwPort
    $pidBefore = if ($ownerBefore.reason -eq "NO_LISTENER") { "none" } elseif ($null -ne $ownerBefore.pid) { [string]$ownerBefore.pid } else { [string]$ownerBefore.reason }
    if (-not $loadingRecovery) {
      if ($state.cooldown_until_utc) {
        try {
          if ($nowUtc -lt [datetime]::Parse([string]$state.cooldown_until_utc).ToUniversalTime()) {
            Write-Sup ("DOWN :{0} restart suppressed by port cooldown until {1}" -f $gwPort, $state.cooldown_until_utc)
            continue
          }
        } catch { Write-Sup ("STATE :{0} invalid cooldown -> fail closed" -f $gwPort); continue }
      }
      if (-not (Test-RestartAllowed $gwPort)) {
        Write-Sup ("DOWN :{0} legacy restart backoff active" -f $gwPort)
        continue
      }
      if ($ownerBefore.reason -ne "NO_LISTENER" -and -not (Test-QwenOwnerCompatible $ownerBefore)) {
        $state.state = if ($ownerBefore.known) { "foreign" } else { "unknown" }
        Write-TransitionOnly $gwPort $state ("owner_refused|{0}|{1}" -f $ownerBefore.pid, $ownerBefore.reason) ("DOWN :{0} owner REFUSED pid={1} name={2} reason={3}" -f $gwPort, $ownerBefore.pid, $ownerBefore.process_name, $ownerBefore.reason)
        [void](Save-SupervisorState $gwPort $state)
        continue
      }
      if ($ownerBefore.reason -ne "NO_LISTENER") {
        if ([string]$state.generation -ne [string]$ownerBefore.generation) {
          $state = Reset-LoadingGeneration $gwPort $ownerBefore $nowUtc $state
        } elseif ([bool]$state.recovery_attempted) {
          Write-TransitionOnly $gwPort $state ("down_exhausted|{0}" -f $state.generation) ("DOWN :{0} recovery already attempted for generation={1} -> no loop" -f $gwPort, $state.generation)
          [void](Save-SupervisorState $gwPort $state)
          continue
        }
        $expectedIdentity = $ownerBefore
        $state.recovery_attempted = $true
        $state.recovery_attempted_utc = $nowUtc.ToString("o")
        $state.cooldown_until_utc = $nowUtc.AddSeconds($RestartBackoffSec).ToString("o")
      }
      $state.cooldown_until_utc = $nowUtc.AddSeconds($RestartBackoffSec).ToString("o")
      $state.state = "recovering"; $state.pending = $true
      $state.pid_before = $ownerBefore.pid
      $state.generation_before = if ($expectedIdentity) { $expectedIdentity.generation } else { "" }
      Write-TransitionOnly $gwPort $state ("down_recover|{0}" -f $state.generation_before) ("DOWN :{0} -> recovery pid_before={1} generation={2}" -f $gwPort, $pidBefore, $state.generation_before)
      if (-not (Save-SupervisorState $gwPort $state)) { continue }
    }

    $launcher = Join-Path $InstallRoot $spec.launcher
    if (-not (Test-Path -LiteralPath $launcher)) {
      $state.pending = $false; $state.recovery_attempted = $false
      $state.state = "dispatch_failed"; $state.cooldown_until_utc = $nowUtc.AddSeconds(60).ToString("o")
      Write-TransitionOnly $gwPort $state ("launcher_missing|{0}" -f $spec.launcher) ("restart {0} FAILED: launcher missing {1}" -f $gwPort, $launcher)
      [void](Save-SupervisorState $gwPort $state)
      continue
    }
    if ($expectedIdentity) {
      $immediate = Get-PortOwnerIdentity $gwPort
      if (-not (Test-SameGeneration $expectedIdentity $immediate)) {
        Write-TransitionOnly $gwPort $state ("generation_changed_before_dispatch|{0}|{1}" -f $expectedIdentity.generation, $immediate.generation) ("restart {0} REFUSED: PID/generation changed before dispatch" -f $gwPort)
        $state.pending = $false; $state.recovery_attempted = $false
        [void](Save-SupervisorState $gwPort $state)
        continue
      }
    }
    try {
      $quote = [char]34
      if ($gwPort -eq 8090) {
        $launchCommand = 'powershell.exe -NoProfile -ExecutionPolicy Bypass -File ' + $quote + $launcher + $quote + ' -Recover'
      } elseif ($expectedIdentity) {
        $launchCommand = $quote + $launcher + $quote + " --recover-pid " + $expectedIdentity.pid + " --recover-generation " + $quote + $expectedIdentity.generation + $quote + " --expected-model " + $quote + $ExpectedQwenModel + $quote
      } else {
        $launchCommand = $quote + $launcher + $quote
      }
      $spawn = Start-Process -FilePath "cmd.exe" -ArgumentList @("/d", "/s", "/c", ($quote + $launchCommand + $quote)) -WindowStyle Hidden -PassThru -ErrorAction Stop
      Write-TransitionOnly $gwPort $state ("dispatched|{0}" -f $state.generation_before) ("restart {0} dispatched launcher_pid={1} pid_before={2} generation={3}" -f $gwPort, $spawn.Id, $pidBefore, $state.generation_before)
      [void](Save-SupervisorState $gwPort $state)
    } catch {
      $state.pending = $false; $state.recovery_attempted = $false
      $state.state = "dispatch_failed"; $state.cooldown_until_utc = $nowUtc.AddSeconds(60).ToString("o")
      Write-TransitionOnly $gwPort $state ("dispatch_failed|{0}" -f $state.generation_before)
      [void](Save-SupervisorState $gwPort $state)
    }
  }
}

# Bounded log: never let this audit file grow without limit.
try {
  $lines = @(Get-Content -LiteralPath $Log -Tail 1201 -Encoding utf8 -ErrorAction SilentlyContinue)
  if ($lines.Count -gt 1200) { $lines[($lines.Count - 800)..($lines.Count - 1)] | Set-Content -LiteralPath $Log -Encoding utf8 }
} catch { }
