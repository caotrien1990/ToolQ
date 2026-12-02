$ErrorActionPreference = "Stop"

$ClaudeMemHome = if ($env:CLAUDE_MEM_HOME) { $env:CLAUDE_MEM_HOME } else { Split-Path -Parent $PSScriptRoot }
$InstallRoot = Split-Path -Parent $PSScriptRoot
$env:CLAUDE_MEM_HOME = $ClaudeMemHome
$ScriptPath = Join-Path $InstallRoot "bin\clm_librarian_distill.py"
$VectorPath = Join-Path $InstallRoot "bin\clm_librarian_vector.py"
$LogDir = Join-Path $ClaudeMemHome "logs"
$LogPath = Join-Path $LogDir "librarian-distill.log"

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

function Invoke-HiddenProcess {
  # Runner invariant: this function never returns while a descendant of
  # the child it spawned is still alive, and the pipeline never starts the
  # next stage (vector) while the previous stage (distill) outcome is
  # UNKNOWN (76 child-timeout, 77 drain-timeout on either normal-exit
  # branch). A KNOWN nonzero distill code still runs vector: that behavior
  # is pinned by test_distill_schedule_runs_metrics_even_when_distill_fails
  # (metrics first, three calls, exit code propagated).
  #
  # Descendant containment uses a Windows Job Object with
  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: the child is assigned to the job
  # right after Start, every process it spawns inherits job membership,
  # and closing the job handle in finally makes the kernel stop the whole
  # tree at once. This does not depend on WMI ParentProcessId linkage
  # (which breaks when a launcher shim exits before its real interpreter
  # child) and needs no background capture thread. The host is Windows
  # PowerShell 5.1 (measured 5.1.26100.9818 on .NET Framework
  # 4.0.30319.42000), where Process.Kill(entireProcessTree) does not exist.
  # taskkill /T /F plus a Win32_Process breadth-first walk remain as a
  # backstop for any process spawned in the instant before job assignment.
  param(
    [Parameter(Mandatory=$true)][string]$FilePath,
    [Parameter(Mandatory=$true)][string[]]$Arguments,
    [Parameter(Mandatory=$true)][string]$StdOutPath,
    [Parameter(Mandatory=$true)][string]$StdErrPath,
    [int]$TimeoutMs = 1800000
  )
  if (-not ('ClmKillOnCloseJob' -as [type])) {
    Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public class ClmKillOnCloseJob {
  [DllImport("kernel32.dll", CharSet=CharSet.Unicode)]
  public static extern IntPtr CreateJobObject(IntPtr a, string name);
  [DllImport("kernel32.dll")]
  public static extern bool SetInformationJobObject(IntPtr h, int infoType, IntPtr info, uint len);
  [DllImport("kernel32.dll")]
  public static extern bool AssignProcessToJobObject(IntPtr job, IntPtr proc);
  [DllImport("kernel32.dll")]
  public static extern bool CloseHandle(IntPtr h);
  [StructLayout(LayoutKind.Sequential)]
  public struct JOBOBJECT_BASIC_LIMIT_INFORMATION {
    public long PerProcessUserTimeLimit; public long PerJobUserTimeLimit;
    public uint LimitFlags; public UIntPtr MinimumWorkingSetSize; public UIntPtr MaximumWorkingSetSize;
    public uint ActiveProcessLimit; public UIntPtr Affinity; public uint PriorityClass; public uint SchedulingClass;
  }
  [StructLayout(LayoutKind.Sequential)]
  public struct IO_COUNTERS {
    public ulong ReadOperationCount, WriteOperationCount, OtherOperationCount, ReadTransferCount, WriteTransferCount, OtherTransferCount;
  }
  [StructLayout(LayoutKind.Sequential)]
  public struct JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
    public JOBOBJECT_BASIC_LIMIT_INFORMATION BasicLimitInformation; public IO_COUNTERS IoInfo;
    public UIntPtr ProcessMemoryLimit, JobMemoryLimit, PeakProcessMemoryUsed, PeakJobMemoryUsed;
  }
  public static IntPtr CreateKillOnCloseJob() {
    IntPtr h = CreateJobObject(IntPtr.Zero, null);
    var info = new JOBOBJECT_EXTENDED_LIMIT_INFORMATION();
    info.BasicLimitInformation.LimitFlags = 0x2000;
    int len = Marshal.SizeOf(typeof(JOBOBJECT_EXTENDED_LIMIT_INFORMATION));
    IntPtr ptr = Marshal.AllocHGlobal(len);
    Marshal.StructureToPtr(info, ptr, false);
    SetInformationJobObject(h, 9, ptr, (uint)len);
    Marshal.FreeHGlobal(ptr);
    return h;
  }
}
'@
  }
  function Stop-ChildProcessTree {
    param([Parameter(Mandatory=$true)][int]$ChildPid)
    # Backstop for processes spawned before job assignment: taskkill /T
    # walks the tree while the root PID is alive; after the child exits,
    # walk the Win32_Process ParentProcessId linkage breadth-first and stop
    # each PID. The job close in finally is the primary guarantee.
    try {
      & taskkill.exe /T /F /PID $ChildPid 2>&1 | Out-Null
    } catch { }
    try {
      $pending = [System.Collections.Generic.Queue[int]]::new()
      $pending.Enqueue($ChildPid)
      $seen = @{}
      while ($pending.Count -gt 0) {
        $cur = $pending.Dequeue()
        if ($seen.ContainsKey($cur)) { continue }
        $seen[$cur] = $true
        $kids = @(Get-CimInstance Win32_Process -Filter "ParentProcessId=$cur" -ErrorAction SilentlyContinue)
        foreach ($k in $kids) {
          $kpid = [int]$k.ProcessId
          $pending.Enqueue($kpid)
          try { & taskkill.exe /F /PID $kpid 2>&1 | Out-Null } catch { }
        }
      }
    } catch { }
  }
  $job = [ClmKillOnCloseJob]::CreateKillOnCloseJob()
  $psi = [System.Diagnostics.ProcessStartInfo]::new()
  $psi.FileName = $FilePath
  $psi.Arguments = (($Arguments | ForEach-Object {
    if ($_ -match '[\s"]') { '"' + ($_ -replace '"', '\"') + '"' } else { $_ }
  }) -join ' ')
  $psi.UseShellExecute = $false
  $psi.CreateNoWindow = $true
  $psi.RedirectStandardOutput = $true
  $psi.RedirectStandardError = $true
  $proc = [System.Diagnostics.Process]::new()
  $proc.StartInfo = $psi
  [void]$proc.Start()
  $childPid = $proc.Id
  # Assign immediately so every process the child spawns inherits
  # the job. Documented residual: the child starts running at Start
  # (create-suspended is not exposed by ProcessStartInfo on .NET
  # Framework), so a descendant spawned in the instant between Start
  # and assignment completing is outside the job. The taskkill /T /F
  # backstop on the timeout/drain-timeout paths and in finally walks
  # the live tree and covers that window while the root PID is alive;
  # a descendant spawned in the window whose intermediate parent then
  # exits before the walk is the same residual as the shim-linkage case
  # and is outside the job guarantee.
  try { [void][ClmKillOnCloseJob]::AssignProcessToJobObject($job, $proc.Handle) } catch { }
  try {
    $stdoutTask = $proc.StandardOutput.ReadToEndAsync()
    $stderrTask = $proc.StandardError.ReadToEndAsync()
    if (-not $proc.WaitForExit($TimeoutMs)) {
      # A hung child must not black out the runner up to the 72h task limit.
      # Stop the WHOLE process tree of this child: a grandchild that survives
      # keeps the redirected pipe open, keeps its side effects running, and
      # overlaps the next stage. Then drain stdout/stderr with a BOUNDED
      # wait: an unbounded GetResult() would hang forever if any pipe handle
      # stayed open. If the drain times out, skip it, log the timeout, and
      # return 76 (distinct from 75 = admission-deferred).
      Stop-ChildProcessTree -ChildPid $childPid
      try { if (-not $proc.HasExited) { $proc.Kill() } } catch { }
      try { [void]$proc.WaitForExit(5000) } catch { }
      $drained = $false
      try { $drained = [System.Threading.Tasks.Task]::WaitAll(@($stdoutTask, $stderrTask), 5000) } catch { }
      if ($drained) {
        $stdout = $stdoutTask.GetAwaiter().GetResult()
        $stderr = $stderrTask.GetAwaiter().GetResult()
        [System.IO.File]::WriteAllText($StdOutPath, $stdout, [System.Text.UTF8Encoding]::new($false))
        [System.IO.File]::WriteAllText($StdErrPath, $stderr, [System.Text.UTF8Encoding]::new($false))
      } else {
        foreach ($p in @($StdOutPath, $StdErrPath)) {
          if (Test-Path -LiteralPath $p) { Clear-Content -LiteralPath $p -ErrorAction SilentlyContinue }
        }
      }
      "[$(Get-Date -Format "yyyy-MM-ddTHH:mm:ssK")] child timeout after $($TimeoutMs/1000)s: $FilePath" | Out-File -FilePath $LogPath -Append -Encoding utf8
      return 76
    }
    # The child exited, but a descendant may still hold the redirected pipe
    # open. Drain with a BOUNDED wait here too; on drain timeout stop the
    # whole process tree of this child, invalidate the capture, log an alarm,
    # and return 77 (result unknown, fail-stop).
    $drained = $false
    try { $drained = [System.Threading.Tasks.Task]::WaitAll(@($stdoutTask, $stderrTask), 5000) } catch { }
    if ($drained) {
      $stdout = $stdoutTask.GetAwaiter().GetResult()
      $stderr = $stderrTask.GetAwaiter().GetResult()
      [System.IO.File]::WriteAllText($StdOutPath, $stdout, [System.Text.UTF8Encoding]::new($false))
      [System.IO.File]::WriteAllText($StdErrPath, $stderr, [System.Text.UTF8Encoding]::new($false))
    } else {
      # The attempt's output could not be captured. A descendant still holds
      # the pipe: stop this child's whole process tree so the descendant
      # cannot keep running past the task or overlap the next stage.
      Stop-ChildProcessTree -ChildPid $childPid
      # Invalidate any stale capture so it can never be read as this
      # attempt's result, and fail stop with a distinct alarm code (77):
      # losing a slot with an alarm beats silently replaying work whose
      # outcome is unknown.
      foreach ($p in @($StdOutPath, $StdErrPath)) {
        if (Test-Path -LiteralPath $p) { Clear-Content -LiteralPath $p -ErrorAction SilentlyContinue }
      }
      "[$(Get-Date -Format "yyyy-MM-ddTHH:mm:ssK")] child exited but stdout/stderr drain timed out (pipe held by descendant); result unknown, fail-stop: $FilePath" | Out-File -FilePath $LogPath -Append -Encoding utf8
      return 77
    }
    # The child exited successfully, but a descendant may still hold the
    # redirected pipe open through inherited handles. Bound the drain here
    # too: on drain timeout the attempt outcome is unknown, so stop this
    # child's whole process tree and fail-stop with 77 instead of returning
    # success while a descendant keeps running.
    $drained = $false
    try { $drained = [System.Threading.Tasks.Task]::WaitAll(@($stdoutTask, $stderrTask), 5000) } catch { }
    if (-not $drained) {
      Stop-ChildProcessTree -ChildPid $childPid
      foreach ($p in @($StdOutPath, $StdErrPath)) {
        if (Test-Path -LiteralPath $p) { Clear-Content -LiteralPath $p -ErrorAction SilentlyContinue }
      }
      "[$(Get-Date -Format "yyyy-MM-ddTHH:mm:ssK")] child exited 0 but stdout/stderr drain timed out (pipe held by descendant); result unknown, fail-stop: $FilePath" | Out-File -FilePath $LogPath -Append -Encoding utf8
      return 77
    }
    return $proc.ExitCode
  } finally {
    # An exception anywhere after Start leaves this function without a
    # stage result. Closing the job handle makes the kernel stop every
    # process still in the job (the child's whole descendant tree) on EVERY
    # exit path, including an exception after Start. The backstop walk
    # covers any process spawned before assignment. On the normal success
    # path the child already exited and drained, so this leaves no orphan.
    Stop-ChildProcessTree -ChildPid $childPid
    try { [void][ClmKillOnCloseJob]::CloseHandle($job) } catch { }
  }
}

function Invoke-WriterProcess {
  param(
    [string]$FilePath, [string[]]$Arguments,
    [string]$StdOutPath, [string]$StdErrPath,
    [ValidateRange(0,360)][int]$WaitBudgetSec = 360
  )
  # A rejected child has exited and released its singleton before we wait.
  # Retry admission only; never replay actual work or a failed mutation.
  $clock = [Diagnostics.Stopwatch]::StartNew()
  while ($true) {
    # Each attempt starts with a clean capture so a previous attempt's output
    # can never drive this attempt's admission decision.
    foreach ($p in @($StdOutPath, $StdErrPath)) {
      if (Test-Path -LiteralPath $p) { Clear-Content -LiteralPath $p -ErrorAction SilentlyContinue }
    }
    $code = Invoke-HiddenProcess -FilePath $FilePath -Arguments $Arguments -StdOutPath $StdOutPath -StdErrPath $StdErrPath
    if ($code -ne 0) { return $code }
    try { $result = Get-Content -LiteralPath $StdOutPath -Raw | ConvertFrom-Json -ErrorAction Stop }
    catch { return $code }
    if ($result.skipped_overlap -ne $true) { return $code }
    $left = $WaitBudgetSec - $clock.Elapsed.TotalSeconds
    if ($left -le 0) {
      "writer admission deferred after $WaitBudgetSec seconds" | Out-File -FilePath $LogPath -Append -Encoding utf8
      return 75
    }
    Start-Sleep -Seconds ([Math]::Min(15, [Math]::Ceiling($left)))
  }
}
# PATH python is NOT the contract: it drifted to a 3.14 shim without psutil and
# deferred distill AND vector for 7 days under ok:true. See bin\clm_python.ps1.
. (Join-Path $PSScriptRoot "clm_python.ps1")
$Python = Resolve-ClmPython
# Each log line stamps its own fresh Get-Date at write time; a single captured
# timestamp would freeze every line to the runner start instant.
$env:PYTHONIOENCODING = "utf-8"
# CD-P2 per-fragment anchor fix (2026-11-19, ANCHOR_CLAIM_OPE verified):
# enable JIT symbol anchoring at distill-insert time. Rollback = set the
# two flags back to "0" (flags-off path is a byte-identical no-op). The
# DTO is kept fresh by clm_cd_maintenance; the D2 live-file cross-check
# guards revision drift before any stamp.
$env:CODE_MEMORY_GRAPH_ANCHOR = "1"
$env:CODE_MEMORY_GRAPH_ENABLED = "1"
$env:CODE_MEMORY_GRAPH_DTO_PATH = Join-Path $InstallRoot "dto\toola_orchestrator_cbm_graph_current.json"
$DistillOut = Join-Path $LogDir "librarian-distill.stdout.tmp"
$DistillErr = Join-Path $LogDir "librarian-distill.stderr.tmp"
$VectorOut = Join-Path $LogDir "librarian-vector.stdout.tmp"
$VectorErr = Join-Path $LogDir "librarian-vector.stderr.tmp"
Remove-Item -LiteralPath $DistillOut,$DistillErr,$VectorOut,$VectorErr -Force -ErrorAction SilentlyContinue

# Metrics has its own bounded read transaction. Run it before the write pipeline:
# overlap/failed distill or a long vector pass must not suppress fresh telemetry.
$MetricsOut = Join-Path $LogDir "librarian-metrics.stdout.tmp"
$MetricsErr = Join-Path $LogDir "librarian-metrics.stderr.tmp"
$MetricsPath = Join-Path $InstallRoot "scripts\metrics_snapshot.py"
$MetricsExitCode = Invoke-HiddenProcess -FilePath $Python -Arguments @($MetricsPath, "--scheduled-readonly") -StdOutPath $MetricsOut -StdErrPath $MetricsErr
"[$(Get-Date -Format "yyyy-MM-ddTHH:mm:ssK")] metrics exit=$MetricsExitCode" | Out-File -FilePath $LogPath -Append -Encoding utf8
Get-Content -LiteralPath $MetricsOut,$MetricsErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8

"[$(Get-Date -Format "yyyy-MM-ddTHH:mm:ssK")] librarian distill start" | Out-File -FilePath $LogPath -Append -Encoding utf8
$DistillExitCode = Invoke-WriterProcess -FilePath $Python -Arguments @($ScriptPath, "--limit", "500", "--max-points-per-turn", "3") -StdOutPath $DistillOut -StdErrPath $DistillErr
if (Test-Path -LiteralPath $DistillOut) { Get-Content -LiteralPath $DistillOut -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
if (Test-Path -LiteralPath $DistillErr) { Get-Content -LiteralPath $DistillErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
# Fail-stop the pipeline BEFORE the vector stage starts when the distill
# outcome is UNKNOWN (76 child-timeout, 77 drain-timeout): work whose
# result is unknown must not overlap the next stage. A KNOWN nonzero
# distill code still runs vector (pinned schedule behavior); the admission
# loop only defers one call, this check stops the whole run.
if ($DistillExitCode -eq 76 -or $DistillExitCode -eq 77) {
  Remove-Item -LiteralPath $DistillOut,$DistillErr,$VectorOut,$VectorErr -Force -ErrorAction SilentlyContinue
  "[$(Get-Date -Format "yyyy-MM-ddTHH:mm:ssK")] librarian distill end" | Out-File -FilePath $LogPath -Append -Encoding utf8
  exit $DistillExitCode
}
$VectorExitCode = Invoke-WriterProcess -FilePath $Python -Arguments @($VectorPath, "--limit", "2000") -StdOutPath $VectorOut -StdErrPath $VectorErr
if (Test-Path -LiteralPath $VectorOut) { Get-Content -LiteralPath $VectorOut -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
if (Test-Path -LiteralPath $VectorErr) { Get-Content -LiteralPath $VectorErr -ErrorAction SilentlyContinue | Out-File -FilePath $LogPath -Append -Encoding utf8 }
Remove-Item -LiteralPath $DistillOut,$DistillErr,$VectorOut,$VectorErr -Force -ErrorAction SilentlyContinue
"[$(Get-Date -Format "yyyy-MM-ddTHH:mm:ssK")] librarian distill end" | Out-File -FilePath $LogPath -Append -Encoding utf8
# A KNOWN nonzero distill code propagates after the vector stage (pinned
# schedule behavior); an UNKNOWN code already stopped the run above.
if ($DistillExitCode -ne 0) { exit $DistillExitCode }
exit $VectorExitCode
