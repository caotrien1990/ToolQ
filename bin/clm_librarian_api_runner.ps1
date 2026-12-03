$ErrorActionPreference = "Stop"
# ANN remains OFF pending a separately approved canary. Task Scheduler may
# retain Machine=1, so absence of an assignment is not a reliable rollback.
$env:CLM_ANN_ENABLED = "0"

$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$ScriptPath = Join-Path $InstallRoot "bin\clm_librarian_api.py"
$LogDir = Join-Path $ClaudeMemHome "logs"
$LogPath = Join-Path $LogDir "librarian-api-service.log"
$CrashPath = Join-Path $LogDir "librarian-api-crash.log"

. (Join-Path $PSScriptRoot "clm_port_identity.ps1")

function Test-ApiOwnerCompatible($Identity) {
  if ($null -eq $Identity -or -not $Identity.known -or [string]::IsNullOrWhiteSpace($Identity.command_line)) { return $false }
  if ([string]$Identity.process_name -notlike "python*.exe") { return $false }
  # Match a whole command-line argument, not a prefix such as api.py.bak.
  foreach ($argument in [regex]::Matches([string]$Identity.command_line, '"([^"]*)"|(\S+)')) {
    $value = if ($argument.Groups[1].Success) { $argument.Groups[1].Value } else { $argument.Groups[2].Value }
    if ([string]::Equals($value, $ScriptPath, [StringComparison]::OrdinalIgnoreCase)) { return $true }
  }
  return $false
}

function Test-ApiHealthy([int]$ExpectedPid = 0, [int]$TimeoutSec = 2) {
  $script:LastApiHealthError = ""
  try {
    $health = Invoke-RestMethod -Uri "http://127.0.0.1:8082/health" -TimeoutSec $TimeoutSec -ErrorAction Stop
    if ($health.ok -isnot [bool] -or -not $health.ok -or $health.service -cne "clm-librarian-api") {
      $script:LastApiHealthError = "HEALTH_IDENTITY_MISMATCH"; return $false
    }
    $sourceRoot = [IO.Path]::GetFullPath($InstallRoot).TrimEnd('\') + '\'
    if (-not ([string]$health.source_path).StartsWith($sourceRoot, [StringComparison]::OrdinalIgnoreCase)) {
      $script:LastApiHealthError = "HEALTH_SOURCE_MISMATCH"; return $false
    }
    if ($ExpectedPid -gt 0 -and [string]$health.generation -cne [string]$ExpectedPid) {
      $script:LastApiHealthError = "HEALTH_GENERATION_MISMATCH expected=$ExpectedPid actual=$($health.generation)"; return $false
    }
    return $true
  } catch {
    $script:LastApiHealthError = $_.Exception.Message
    return $false
  }
}

$launchLock = $null

function Write-Log {
  param([string]$Message)
  $stamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
  try {
    [System.IO.File]::AppendAllText($LogPath, "[$stamp] $Message`r`n", [System.Text.UTF8Encoding]::new($false))
  } catch {}
}

function Write-Crash {
  param([string]$Message)
  $stamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
  try {
    [System.IO.File]::AppendAllText($CrashPath, "[$stamp] $Message`r`n", [System.Text.UTF8Encoding]::new($false))
  } catch {}
}

try {
  New-Item -ItemType Directory -Force -Path $LogDir -ErrorAction Stop | Out-Null
  # Kernel-owned file handle serializes starts and is released even after a crash.
  try {
    $launchLock = [IO.File]::Open((Join-Path $LogDir "librarian-api-launch.lock"), [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
  } catch {
    Write-Crash "api launch already in progress or lock unavailable: $($_.Exception.Message)"
    exit 4
  }
  if (Test-ApiHealthy) {
    Write-Log "api already healthy; no new process"
    exit 0
  }
  $owner = Get-PortOwnerProcessIdentity 8082
  if ($owner.reason -eq "PORT_QUERY_FAILED") {
    Write-Crash "port 8082 query failed; no kill, no spawn"
    exit 4
  }
  if ($owner.reason -ne "NO_LISTENER") {
    if (-not (Test-ApiOwnerCompatible $owner)) {
      Write-Crash "port 8082 owner refused pid=$($owner.pid) name=$($owner.process_name) start_utc=$($owner.process_start_utc) command_line=$($owner.command_line) reason=$($owner.reason); not matching ToolQ API"
      exit 4
    }
    # A single slow HDD/DB health read is not evidence that the API is hung.
    $RecoveryTimeoutSeconds = 90
    $RecoveryProbeTimeoutSeconds = 10
    $recoveryClock = [Diagnostics.Stopwatch]::StartNew()
    $recoveryProbes = 0
    do {
      $recoveryProbes++
      if (Test-ApiHealthy -ExpectedPid $owner.pid -TimeoutSec $RecoveryProbeTimeoutSeconds) {
        Write-Log "api pid=$($owner.pid) healthy after $recoveryProbes probes; no new process"
        exit 0
      }
      Start-Sleep -Milliseconds 500
    } while ($recoveryClock.Elapsed.TotalSeconds -lt $RecoveryTimeoutSeconds)

    $currentOwner = Get-PortOwnerProcessIdentity 8082
    if ($currentOwner.reason -eq "PORT_QUERY_FAILED") {
      Write-Crash "port 8082 query failed; no kill, no spawn"
      exit 4
    }
    if ($currentOwner.reason -eq "NO_LISTENER") {
      Write-Log "api pid=$($owner.pid) left port 8082 during recovery window; spawning"
    } else {
      if (-not (Test-ApiOwnerCompatible $currentOwner) -or $currentOwner.generation -cne $owner.generation) {
        Write-Crash "port 8082 owner changed; no kill pid=$($owner.pid) generation_before=$($owner.generation) generation_after=$($currentOwner.generation) reason=$($currentOwner.reason)"
        exit 4
      }
      Write-Crash "api persistent health failure pid=$($owner.pid) name=$($owner.process_name) start_utc=$($owner.process_start_utc) command_line=$($owner.command_line) probes=$recoveryProbes last_error=$script:LastApiHealthError; killing verified owner"
      $killError = ""
      # Sprint 4 (2026-10-09): 2-phase stop - try graceful shutdown first,
      # only use -Force if the process is still alive after 10s.
      try {
        Invoke-RestMethod -Uri "http://127.0.0.1:8082/shutdown" -Method Post -TimeoutSec 5 -ErrorAction SilentlyContinue | Out-Null
        $gracefulClock = [Diagnostics.Stopwatch]::StartNew()
        while ($gracefulClock.Elapsed.TotalSeconds -lt 10) {
          if (-not (Get-Process -Id $owner.pid -ErrorAction SilentlyContinue)) { break }
          Start-Sleep -Milliseconds 500
        }
      } catch { }
      try {
        if (Get-Process -Id $owner.pid -ErrorAction SilentlyContinue) {
          Stop-Process -Id $owner.pid -Force -ErrorAction Stop
        }
      } catch {
        $killError = $_.Exception.Message
      }
      $KillReleaseTimeoutSeconds = 60
      $releaseClock = [Diagnostics.Stopwatch]::StartNew()
      $releasePolls = 0
      do {
        $releaseOwner = Get-PortOwnerProcessIdentity 8082
        $releasePolls++
        $releaseElapsedSeconds = [int][math]::Floor($releaseClock.Elapsed.TotalSeconds)
        if ($releaseOwner.reason -eq "NO_LISTENER") {
          Write-Log "port 8082 released after ${releaseElapsedSeconds}s polls=$releasePolls"
          break
        }
        if ($releaseOwner.reason -ne "PORT_QUERY_FAILED" -and
            ($releaseOwner.reason -eq "PID_INVALID" -or $releaseOwner.pid -ne $owner.pid -or
             ($releaseOwner.generation -cne $owner.generation -and $releaseOwner.reason -ne "OWNER_UNREADABLE"))) {
          Write-Crash "port 8082 owner changed after kill pid=$($releaseOwner.pid) name=$($releaseOwner.process_name) start_utc=$($releaseOwner.process_start_utc) command_line=$($releaseOwner.command_line) generation_before=$($owner.generation) generation_after=$($releaseOwner.generation) reason=$($releaseOwner.reason) kill_error=$killError; no spawn"
          exit 4
        }
        if ($releaseElapsedSeconds -ge $KillReleaseTimeoutSeconds) {
          Write-Crash "port 8082 release timeout pid=$($owner.pid) reason=$($releaseOwner.reason) elapsed=${releaseElapsedSeconds}s polls=$releasePolls kill_error=$killError; no spawn"
          exit 4
        }
        Start-Sleep -Seconds 1
      } while ($true)
    }
  }
  if (-not (Test-Path -LiteralPath $ScriptPath)) {
    Write-Crash "FATAL missing script: $ScriptPath"
    exit 2
  }

  # 2026-08-14 (regression sau khi XÓA hermes): `python` trên PATH của task giờ trỏ
  # Python310 HỎNG (`ModuleNotFoundError: No module named 'encodings'`) — trước đây
  # bị hermes/uv shadow. API cũ sống nhờ process cpython-3.11 cũ; mọi restart chọn
  # Python310 -> API chết. Fix: dùng base cpython-3.11 uv TRỰC TIẾP (interpreter mà
  # clm_lib + deps của API được cài) như QnightResidentRunner/IdleWatcherRunner. Chỉ
  # fallback PATH khi uv vắng.
  $Python = Join-Path $env:APPDATA "uv\python\cpython-3.11-windows-x86_64-none\python.exe"
  if (-not (Test-Path -LiteralPath $Python)) {
    $pyCmd = Get-Command python -ErrorAction SilentlyContinue
    if (-not $pyCmd) { $pyCmd = Get-Command py -ErrorAction SilentlyContinue }
    if (-not $pyCmd) {
      Write-Crash "FATAL python interpreter not found on PATH"
      exit 3
    }
    $Python = $pyCmd.Source
  }

  $env:PYTHONIOENCODING = "utf-8"
  $env:PYTHONUTF8 = "1"
  $env:PYTHONUNBUFFERED = "1"
  $env:CLM_LIBRARIAN_API_PORT = "8082"
  $env:CLAUDE_MEM_HOME = $ClaudeMemHome
  # --- CD (code-distill) activation 2026-08-13 (Anh): anchor_symbol + retrieval_class
  # are backfilled in librarian.db; GRAPH_SUPPLY lets /query use them (anchored-code
  # RRF +0.05 boost) and TAXONOMY_ENABLED lets distill populate retrieval_class for
  # new points. Fail-open + legacy-compat. FILTER_ENABLED=1 turns on the CD-P0-A
  # retrieval-class gate (intent-scoped: drops only on a detected specific intent;
  # NL/mixed queries are unchanged) AND unlocks the nested CD-P3 anchored-code RRF
  # +0.05 boost. GRAPH_ANCHOR (JIT anchoring of new points, needs runtime DTO) = follow-up.
  $env:CODE_MEMORY_GRAPH_SUPPLY = "1"
  $env:CODE_MEMORY_TAXONOMY_ENABLED = "1"
  $env:CODE_MEMORY_LEGACY_COMPAT = "1"
  $env:CODE_MEMORY_FILTER_ENABLED = "0"  # QUERY_FIX_20261107 Buoc 0 (2026-11-07): tam tat cap loc+boost ve mac dinh code (filter_enabled default OFF; boost graph-supply AND-gate theo co nay nen tat cung). validated 2026-08-14: recall@10 0.35->0.425 on code-intent A/B
  # Retrieval quality (2026-08-14, Anh): widen candidate pool + clean results.
  # CANDIDATE_K 50->200: the semantic channel was hard-cut at 50, so a gold chunk
  # ranked 51-200 in the ~16K-vector space never entered RRF fusion (measured
  # misses at rank 51/132/161). POOL_SIZE 30->50: widen the rerank pool so a gold
  # at fused rank 31-50 gets reranked. RESULT_DEDUP=1: collapse near-duplicate /
  # same-point / meaningless hits so the returned top_k is clean.
  # POOL_SIZE dialed back 50->30 (2026-08-14): pool=50 pushed online_rerank to
  # ~15s/query (bge-reranker is CPU-bound); under a burst of queries this
  # backlogged and made /query appear to hang. 30 keeps rerank ~9s. candidate_k
  # stays 200 (wider fusion is cheap; the reranker pool is the latency driver).
  $env:CLM_QUERY_CANDIDATE_K = "200"
  $env:CLM_POOL_SIZE = "30"
  $env:CLM_SEM_SNAPSHOT_LOAD_SEC = "1200"  # QUERY_FIX_20261107 (2026-11-07): nang tran nap snapshot semantic 600 -> 1200s (user duyet 16:57; dai thiet ke trong code 1-1800)
  $env:CLM_RESULT_DEDUP = "1"
  # FixQ-2630 (ISSUE-10): the online cross-encoder reranker on :8093 is the sole
  # cause of the query-latency finding. Measured on the fixed n=115 benchmark:
  #   reranker ON : recall 0.7565 / MRR 0.5625, but api_errors 3-30, ok=false,
  #                 p95 11-15s (it is CPU-bound and serialises under a lock;
  #                 under load it also leaked threads and wedged :8093).
  #   reranker OFF: recall 0.7565 / MRR 0.5577, api_errors 0, ok=true, p95 4.8s.
  # RRF fusion already delivers essentially the same ranking here (MRR delta
  # 0.005), so the reranker's latency/instability is not worth its marginal
  # quality. Default OFF; set CLM_RERANK_DISABLED=0 to re-enable once :8093 is
  # given a non-serial / GPU backend. The kill-switch also lets ops shed the
  # reranker instantly if it wedges again, without a code change.
  if (-not $env:CLM_RERANK_DISABLED) { $env:CLM_RERANK_DISABLED = "0" }
  $env:CLM_STAGE_BUDGET = "1"
  # CP-1009-027 named-auth: BACKGROUND+ADAPTIVE on THIS API process only.
  # Do not set CLM_P3_DISTILL / CLM_P3_DELTA here — those would hit live P5/qnight.
  $env:CLM_P3_BACKGROUND = "1"
  $env:CLM_P3_ADAPTIVE = "1"
  # 2026-12-01: Anh approved option (a) - enable the owned P3 seam
  # (CLM_ASK_P3_CONTRACT) on THIS API process to measure the host
  # cancellation gate (4 cases) on the seam before Phase 0. Code default
  # is OFF (_env_flag("CLM_ASK_P3_CONTRACT", False)); process env is fixed
  # at launch, so this runner is the only correct setter.
  # Unconditional set, same as CLM_P3_BACKGROUND / CLM_P3_ADAPTIVE above;
  # scope is THIS API process only. To disable: remove the line below
  # and restart the API.
  $env:CLM_ASK_P3_CONTRACT = "1"
  # 2026-12-01: Anh approved P1 (01/12) - cap generation tokens so the happy
  # path completes inside the llm stage cap of 15s (S0; stage_budget.py S0
  # llm_s=15.0). This lets the host cancellation gate measure case (i) happy
  # path + worker-level receipts (transport_closed / thread_stopped /
  # release_at), which are unreachable with the default max_tokens 2048 at
  # the measured ~10.8 tok/s thinking speed on CPU-only.
  # Unconditional set, scope THIS API process only (same block as
  # CLM_P3_BACKGROUND / CLM_P3_ADAPTIVE / CLM_ASK_P3_CONTRACT above).
  # Impact: /ask JSON uses min(8192, max(128, env)) -> 128
  # (routes_read.py clamp_int); SSE from_ask=True also 128
  # (clm_librarian_api.py:3704). Legacy /ask_stream (from_ask=False) reads
  # CLM_ASK_LOCAL_MAX_TOKENS first (clm_librarian_api.py:3709), so it is
  # unchanged while that var is set (still 3072); if unset it falls through
  # to CLM_ASK_MAX_TOKENS and would also become 128.
  # To disable: remove the line below and restart the API. Changing this
  # flag resets the soak per V2 section 6 if a soak is running.
  $env:CLM_ASK_MAX_TOKENS = "128"
  # 2026-12-01: Anh approved P1c - allow thinking OFF on THIS measurement API
  # process only. Measured on the live host (P1, max_tokens=128 above):
  # enable_thinking=True spends the whole 128-token budget on reasoning
  # (finish_reason=length, message.content EMPTY, reasoning 438 chars), so
  # /ask degrades to reasoning_fallback uncited -> ASK_CITATION_INVALID and
  # the answer-level happy path of the host cancellation gate is unreachable.
  # Code default stays True (ask_generation._env_flag default-True, same
  # semantics as routes_read._env_flag); ONLY this API process turns it off.
  # Scope: the owned seam payload builder build_local_payload
  # (bin/clm_lib/ask_generation.py) is the ONLY reader of this flag. Legacy
  # /ask_stream SSE (clm_librarian_api.py:3739) and the legacy P3 adapter leg
  # (p3_ask_adapter.py:313) hardcode enable_thinking=True and do NOT read it.
  # Unconditional set, scope THIS API process only (same block as
  # CLM_ASK_P3_CONTRACT / CLM_ASK_MAX_TOKENS above).
  # To disable: remove the line below and restart the API. Changing this
  # flag resets the soak per V2 section 6 if a soak is running.
  $env:CLM_ASK_ENABLE_THINKING = "0"
  $env:CLM_ASKFIX_S07 = "1"
  $env:CLM_ASKFIX_S06 = "1"
  # Cleanup orphan GUID logs (fix 2026-10-09): delete logs older than 7 days.
  # Skip files with mtime < 1 hour (may be in use by a running process).
  try {
    $cutoff = (Get-Date).AddDays(-7)
    $recent = (Get-Date).AddHours(-1)
    Get-ChildItem -LiteralPath $LogDir -Filter "librarian-api-service.*.stdout.log" -ErrorAction SilentlyContinue |
      Where-Object { $_.LastWriteTime -lt $cutoff -and $_.LastWriteTime -lt $recent } |
      ForEach-Object { try { Remove-Item -LiteralPath $_.FullName -Force -ErrorAction Stop } catch { } }
    Get-ChildItem -LiteralPath $LogDir -Filter "librarian-api-service.*.stderr.log" -ErrorAction SilentlyContinue |
      Where-Object { $_.LastWriteTime -lt $cutoff -and $_.LastWriteTime -lt $recent } |
      ForEach-Object { try { Remove-Item -LiteralPath $_.FullName -Force -ErrorAction Stop } catch { } }
  } catch { }
  $launchId = [guid]::NewGuid().ToString("N")
  $StdOut = Join-Path $LogDir ("librarian-api-service." + $launchId + ".stdout.log")
  $StdErr = Join-Path $LogDir ("librarian-api-service." + $launchId + ".stderr.log")

  $quotedScript = '"' + ($ScriptPath -replace '"','\"') + '"'
  $proc = Start-Process -FilePath $Python `
    -ArgumentList $quotedScript `
    -WorkingDirectory (Join-Path $InstallRoot "bin") `
    -WindowStyle Hidden `
    -RedirectStandardOutput $StdOut `
    -RedirectStandardError $StdErr `
    -PassThru

  Write-Log "api process launched pid=$($proc.Id) home=$ClaudeMemHome script=$ScriptPath"

  # HDD contention can delay imports and the first read-only DB probe well past
  # the historical 25s fence. Match the independently verified Q_S health gate.
  $StartupTimeoutSeconds = 90
  $startupClock = [Diagnostics.Stopwatch]::StartNew()
  do {
    if ($proc.HasExited) {
      $childCode = [int]$proc.ExitCode
      $errTail = ""
      try {
        if (Test-Path -LiteralPath $StdErr) {
          $errTail = (Get-Content -LiteralPath $StdErr -Tail 20 -Encoding utf8 -ErrorAction Stop) -join " | "
        }
      } catch {}
      Write-Crash "api process exited pid=$($proc.Id) exitcode=$childCode stderr_tail=$errTail"
      if ($childCode -ne 0) { exit $childCode } else { exit 1 }
    }
    if (Test-ApiHealthy $proc.Id) {
      Write-Log "api process health-verified pid=$($proc.Id)"
      exit 0
    }
    Start-Sleep -Milliseconds 500
  } while ($startupClock.Elapsed.TotalSeconds -lt $StartupTimeoutSeconds)
  Write-Crash "api startup readiness timeout=${StartupTimeoutSeconds}s pid=$($proc.Id); killing unready child"
  try { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue } catch {}
  exit 5
}
catch {
  Write-Crash ("FATAL launcher exception: " + $_.Exception.Message)
  exit 1
}
finally {
  if ($launchLock) { $launchLock.Dispose() }
}
