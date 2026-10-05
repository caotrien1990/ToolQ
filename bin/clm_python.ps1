$ErrorActionPreference = "Stop"

# Single source of truth for the interpreter ToolQ writers run on.
#
# ROOT CAUSE this file closes: clm_librarian_capture_runner.ps1,
# clm_librarian_distill_runner.ps1 (capture + distill + vector) and
# clm_model_sync_watchdog_runner.ps1 each resolved their own interpreter with
# `(Get-Command python -ErrorAction Stop).Source`, i.e. from PATH. PATH resolves
# to a pythoncore-3.14 shim that has no psutil, while the pinned uv 3.11 had
# psutil 7.2.2 all along. Consequence measured 2026-09-23: bin/clm_lib/
# disk_pressure.py could not sample the disk, its fail-closed branch forced
# pressure=True, and every writer deferred for 7.008 days -- 3992 of 4015 rows
# in qsleep/ledger/disk_pressure_deferred.jsonl -- while every process still
# printed ok:true. Nothing was broken except WHICH python ran, which is why
# reinstalling psutil into the pinned 3.11 would have changed nothing.
#
# Two rules here, both deliberate:
#   1) NO silent fallback to PATH python. The fallback IS the drift: it turns a
#      wrong environment into a successful-looking run. QnightResidentRunner.ps1
#      and IdleWatcherRunner.ps1 still carry `if (-not (Test-Path $Py)) { $Py =
#      (Get-Command python).Source }`, and copying that shape is what re-arms
#      this bug -- so do not copy it, dot-source this file instead.
#   2) The interpreter must prove it can import what the writers need. A
#      wrong-but-existing python must fail LOUD at launch instead of degrading
#      into a permanent defer that reports success.
#
# Override with $env:CLM_PYTHON when a different interpreter is intended. That
# is an explicit, auditable choice; PATH drift is not.

function Resolve-ClmPython {
  param([string[]]$RequireModules = @("psutil"))

  $pinned = Join-Path $env:APPDATA "uv\python\cpython-3.11-windows-x86_64-none\python.exe"
  $candidates = @()
  if ($env:CLM_PYTHON) { $candidates += $env:CLM_PYTHON }
  $candidates += $pinned

  $tried = @()
  foreach ($candidate in $candidates) {
    if (-not $candidate) { continue }
    if (-not (Test-Path -LiteralPath $candidate)) {
      $tried += "$candidate (absent)"
      continue
    }
    if ($RequireModules.Count -gt 0) {
      $probe = ($RequireModules | ForEach-Object { "import $_" }) -join "; "
      # try/catch + $LASTEXITCODE: redirecting a native exe's stderr in
      # PowerShell 5.1 raises NativeCommandError even on exit 0, so the exit
      # code is the only trustworthy signal here.
      try { & $candidate -c $probe 2>$null | Out-Null } catch { }
      if ($LASTEXITCODE -ne 0) {
        $tried += "$candidate (cannot import: $($RequireModules -join ', '))"
        continue
      }
    }
    return $candidate
  }

  throw ("CLM_PYTHON_UNRESOLVED: no interpreter satisfies modules [" +
         ($RequireModules -join ", ") + "]. Tried: " + ($tried -join " | ") +
         ". Set `$env:CLM_PYTHON to an explicit interpreter -- this runner " +
         "deliberately refuses to fall back to PATH python, because PATH drift " +
         "is what deferred every writer for 7 days under ok:true.")
}
