$ErrorActionPreference = "Stop"

$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$ScriptPath = Join-Path $ClaudeMemHome "bin\clm_librarian_api.py"
$LogDir = Join-Path $ClaudeMemHome "logs"
$LogPath = Join-Path $LogDir "librarian-api-service.log"
$CrashPath = Join-Path $LogDir "librarian-api-crash.log"

function Test-ApiHealthy([int]$ExpectedPid = 0) {
  try {
    $health = Invoke-RestMethod -Uri "http://127.0.0.1:8082/health" -TimeoutSec 2 -ErrorAction Stop
    if ($health.ok -isnot [bool] -or -not $health.ok -or $health.service -cne "clm-librarian-api") { return $false }
    $sourceRoot = [IO.Path]::GetFullPath($ClaudeMemHome).TrimEnd('\') + '\'
    if (-not ([string]$health.source_path).StartsWith($sourceRoot, [StringComparison]::OrdinalIgnoreCase)) { return $false }
    if ($ExpectedPid -gt 0 -and [string]$health.generation -cne [string]$ExpectedPid) { return $false }
    return $true
  } catch { return $false }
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
  $listener = @($null)
  try { $listener = @(Get-NetTCPConnection -LocalPort 8082 -State Listen -ErrorAction SilentlyContinue) } catch {}
  if ($listener.Count -gt 0) {
    # Port occupied but health check above already failed → zombie holding port.
    # Kill the occupying process so we can start a fresh server.
    $zombiePid = $listener[0].OwningProcess
    Write-Crash "port 8082 occupied by PID $zombiePid (health failed); killing zombie"
    try {
      Stop-Process -Id $zombiePid -Force -ErrorAction SilentlyContinue
      Start-Sleep -Seconds 2
    } catch {}
    # Verify port freed
    $recheck = @($null)
    try { $recheck = @(Get-NetTCPConnection -LocalPort 8082 -State Listen -ErrorAction SilentlyContinue) } catch {}
    if ($recheck.Count -gt 0) {
      Write-Crash "port 8082 still occupied after killing PID $zombiePid; exit"
      exit 4
    }
    Write-Log "zombie PID $zombiePid killed; port 8082 freed"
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
  $env:CODE_MEMORY_FILTER_ENABLED = "1"  # validated 2026-08-14: recall@10 0.35->0.425 on code-intent A/B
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
  $launchId = [guid]::NewGuid().ToString("N")
  $StdOut = Join-Path $LogDir ("librarian-api-service." + $launchId + ".stdout.log")
  $StdErr = Join-Path $LogDir ("librarian-api-service." + $launchId + ".stderr.log")

  $quotedScript = '"' + ($ScriptPath -replace '"','\"') + '"'
  $proc = Start-Process -FilePath $Python `
    -ArgumentList $quotedScript `
    -WorkingDirectory (Join-Path $ClaudeMemHome "bin") `
    -WindowStyle Hidden `
    -RedirectStandardOutput $StdOut `
    -RedirectStandardError $StdErr `
    -PassThru

  Write-Log "api process launched pid=$($proc.Id) home=$ClaudeMemHome script=$ScriptPath"

  # Confirm the child's health identity; being alive is not readiness.
  $deadline = (Get-Date).ToUniversalTime().AddSeconds(25)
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
  } while ((Get-Date).ToUniversalTime() -lt $deadline)
  Write-Crash "api startup health timeout pid=$($proc.Id); killing zombie process"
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
