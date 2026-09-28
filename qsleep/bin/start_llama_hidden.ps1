param(
    [string]$ExePath,
    [string]$ModelPath,
    [int]$Port,
    [int]$Ngl = 40,
    [string]$ExtraArgs = "",
    [int]$Ctx = 32768,
    [string]$FitTarget = "",
    [string]$MmprojPath = "",
    [int]$RecoverPid = 0,
    [string]$RecoverGeneration = "",
    [string]$ExpectedModel = "",
    [switch]$ProbeOnly
)

$ErrorActionPreference = "Stop"
$modelLeaf = [System.IO.Path]::GetFileName($ModelPath)
$recoveryRequested = ($RecoverPid -gt 0 -or -not [string]::IsNullOrWhiteSpace($RecoverGeneration))
$recoveryComplete = ($RecoverPid -gt 0 -and
    -not [string]::IsNullOrWhiteSpace($RecoverGeneration) -and
    -not [string]::IsNullOrWhiteSpace($ExpectedModel))
if ($recoveryRequested -and -not $recoveryComplete) {
    Write-Host "REFUSE: recovery requires PID, generation, and expected model."
    exit 64
}
if (-not $ExpectedModel) { $ExpectedModel = $modelLeaf }
if ($ExpectedModel -ine $modelLeaf) {
    Write-Host "REFUSE: expected model does not match ModelPath."
    exit 65
}

# Serialize every per-port inspect/recover/start decision across concurrent wrappers.
$mutexName = ("Local\ToolQ_Llama_Launch_{0}" -f $Port)
$launchMutex = New-Object System.Threading.Mutex($false, $mutexName)
$mutexHeld = $false
try {
    $mutexHeld = $launchMutex.WaitOne([TimeSpan]::FromSeconds(15))
} catch [System.Threading.AbandonedMutexException] {
    $mutexHeld = $true
}
if (-not $mutexHeld) {
    Write-Host ("REFUSE: launcher mutex timeout for port {0}." -f $Port)
    exit 6
}

function Get-ListenerIdentity([int]$ListenPort, [string]$ExpectedModelId) {
    $result = [ordered]@{
        known = $false
        pid = $null
        process_name = ""
        process_start_utc = ""
        command_line = ""
        model = ""
        generation = ""
        reason = "NO_LISTENER"
    }
    try {
        $row = Get-NetTCPConnection -LocalPort $ListenPort -State Listen -ErrorAction Stop |
            Select-Object -First 1
        if (-not $row) { return [pscustomobject]$result }
        $ownerPid = [int]$row.OwningProcess
        $result.pid = $ownerPid
        $proc = Get-CimInstance Win32_Process -Filter ("ProcessId = {0}" -f $ownerPid) -ErrorAction Stop
        if (-not $proc) { $result.reason = "OWNER_UNREADABLE"; return [pscustomobject]$result }
        $started = $proc.CreationDate
        if ($started -isnot [datetime]) {
            $started = [System.Management.ManagementDateTimeConverter]::ToDateTime([string]$started)
        }
        $startedUtc = ([datetime]$started).ToUniversalTime().ToString("o")
        $result.known = $true
        $result.process_name = [string]$proc.Name
        $result.process_start_utc = $startedUtc
        $result.command_line = [string]$proc.CommandLine
        $result.generation = ("{0}:{1}" -f $ownerPid, $startedUtc)
        $result.reason = "OWNER_IDENTIFIED"
        if ($result.command_line -and
            $result.command_line.IndexOf($ExpectedModelId, [System.StringComparison]::OrdinalIgnoreCase) -ge 0) {
            $result.model = $ExpectedModelId
        }
    } catch {
        if ($null -ne $result.pid) { $result.reason = "OWNER_UNREADABLE" }
    }
    return [pscustomobject]$result
}

function Test-CompatibleQwenOwner($Identity, [string]$ExpectedModelId) {
    if ($null -eq $Identity -or -not $Identity.known) { return $false }
    if ([string]$Identity.process_name -ine "llama-server.exe") { return $false }
    return ([string]$Identity.model -ieq $ExpectedModelId)
}

function Invoke-LocalHttp([int]$ListenPort, [string]$Path) {
    $result = [ordered]@{ status = $null; content = ""; error = "" }
    try {
        $response = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}{1}" -f $ListenPort, $Path) -TimeoutSec 4 -UseBasicParsing
        $result.status = [int]$response.StatusCode
        $result.content = [string]$response.Content
    } catch {
        $result.error = $_.Exception.GetType().Name
        $response = $_.Exception.Response
        if ($null -ne $response) {
            try { $result.status = [int]$response.StatusCode } catch { }
            try {
                if ($_.ErrorDetails -and $_.ErrorDetails.Message) {
                    $result.content = [string]$_.ErrorDetails.Message
                }
            } catch { }
            if (-not $result.content) {
                try {
                    $reader = New-Object System.IO.StreamReader($response.GetResponseStream())
                    $result.content = $reader.ReadToEnd()
                    $reader.Close()
                } catch { }
            }
        }
    }
    if ($result.content.Length -gt 4096) { $result.content = $result.content.Substring(0, 4096) }
    return [pscustomobject]$result
}

function Test-ConfirmedLoading([int]$ListenPort) {
    $probe = Invoke-LocalHttp $ListenPort "/health"
    return ($probe.status -eq 503 -and [string]$probe.content -match "(?i)Loading model")
}

function Test-SameGeneration($Identity, [int]$ExpectedPid, [string]$ExpectedGeneration, [string]$ExpectedModelId) {
    return ((Test-CompatibleQwenOwner $Identity $ExpectedModelId) -and
        [int]$Identity.pid -eq $ExpectedPid -and
        [string]$Identity.generation -ceq $ExpectedGeneration)
}

function Disable-StdHandleInheritance {
    # Start-Process with -Redirect* runs CreateProcess with bInheritHandles=TRUE, so the
    # server inherits this shell's stdout/stderr. Q_S.bat redirects them into its own
    # restart log, and llama-server then held that log for its whole life.
    # Measured (in-process handle probe, 2026-09-28): powershell.exe startup duplicates the
    # caller's redirected log handle into the STD_OUTPUT/STD_ERROR handles it publishes, but
    # ALSO keeps the original inherited handle open and inheritable, invisible to
    # GetStdHandle (3 inheritable disk handles to the log existed at harness start: the two
    # std handles 0x154/0x148 plus a third 0x770; clearing only STD_OUTPUT/STD_ERROR left
    # 0x770 inheritable, Start-Process passed it on, and the grandchild still locked the
    # file). So clear HANDLE_FLAG_INHERIT on EVERY inheritable disk-file handle of THIS
    # process whose file name matches the stdout/stderr target file, found by walking the
    # process handle table (GetHandleInformation validates each candidate before use, so the
    # scan never faults on a non-handle value).
    if (-not ('ToolQ.StdHandleInherit' -as [type])) {
        Add-Type -Namespace ToolQ -Name StdHandleInherit -MemberDefinition @'
[DllImport("kernel32.dll", SetLastError = true)] public static extern IntPtr GetStdHandle(int nStdHandle);
[DllImport("kernel32.dll", SetLastError = true)] public static extern bool SetHandleInformation(IntPtr hObject, uint dwMask, uint dwFlags);
[DllImport("kernel32.dll", SetLastError = true)] public static extern bool GetHandleInformation(IntPtr hObject, ref uint lpdwFlags);
[DllImport("kernel32.dll", SetLastError = true)] public static extern uint GetFileType(IntPtr hFile);
[DllImport("kernel32.dll", SetLastError = true)] public static extern bool GetFileInformationByHandleEx(IntPtr hFile, int infoClass, IntPtr buffer, uint bufferSize);

private static string FileNameOf(IntPtr h) {
    uint size = 4 + 4096;
    IntPtr buf = System.Runtime.InteropServices.Marshal.AllocHGlobal((int)size);
    try {
        if (!GetFileInformationByHandleEx(h, 2, buf, size)) { return null; }
        int bytes = System.Runtime.InteropServices.Marshal.ReadInt32(buf);
        if (bytes <= 0) { return null; }
        return System.Runtime.InteropServices.Marshal.PtrToStringUni(IntPtr.Add(buf, 4), bytes / 2);
    } finally {
        System.Runtime.InteropServices.Marshal.FreeHGlobal(buf);
    }
}

public static string[] ClearInheritance(int stdoutStd, int stderrStd, int scanMax) {
    System.Collections.Generic.List<string> failed = new System.Collections.Generic.List<string>();
    System.Collections.Generic.List<string> targets = new System.Collections.Generic.List<string>();
    int[] stds = new int[] { stdoutStd, stderrStd };
    foreach (int std in stds) {
        IntPtr h = GetStdHandle(std);
        if (h == IntPtr.Zero || h == new IntPtr(-1)) { continue; }
        if (GetFileType(h) != 1) { continue; }
        string name = FileNameOf(h);
        if (name == null) { failed.Add(std.ToString() + ":name"); continue; }
        if (!targets.Contains(name)) { targets.Add(name); }
    }
    if (targets.Count == 0) { return failed.ToArray(); }
    // Walk this process's handle table; clear HANDLE_FLAG_INHERIT on every inheritable
    // disk-file handle whose final name is one of the std target files. This catches the
    // std handles AND the extra inherited duplicate GetStdHandle does not expose.
    for (long v = 4; v <= scanMax; v += 4) {
        IntPtr h = new IntPtr(v);
        uint flags = 0;
        if (!GetHandleInformation(h, ref flags)) { continue; }
        if ((flags & 1u) == 0) { continue; }
        if (GetFileType(h) != 1) { continue; }
        string name = FileNameOf(h);
        if (name == null || !targets.Contains(name)) { continue; }
        if (!SetHandleInformation(h, 1u, 0u)) {
            failed.Add("0x" + v.ToString("X") + ":" + System.Runtime.InteropServices.Marshal.GetLastWin32Error().ToString());
        }
    }
    return failed.ToArray();
}
'@
    }
    return [ToolQ.StdHandleInherit]::ClearInheritance(-11, -12, 0x10000)
}

$identity = Get-ListenerIdentity $Port $ExpectedModel
if ($null -ne $identity.pid) {
    $compatible = Test-CompatibleQwenOwner $identity $ExpectedModel
    $loading = $false
    if ($compatible) { $loading = Test-ConfirmedLoading $Port }

    if ($ProbeOnly) {
        if ($compatible -and $loading) { exit 10 }
        exit 2
    }
    if (-not $recoveryRequested) {
        if ($compatible -and $loading) {
            Write-Host ("LOADING: exact owner pid {0}, generation {1}; leaving it untouched." -f
                $identity.pid, $identity.generation)
            exit 10
        }
        Write-Host ("REFUSE: port {0} owner is not a confirmed Loading Qwen." -f $Port)
        exit 2
    }
    if (-not (Test-SameGeneration $identity $RecoverPid $RecoverGeneration $ExpectedModel) -or -not $loading) {
        Write-Host "REFUSE: recovery identity/loading proof does not match."
        exit 3
    }

    # Confirm Loading first, then make the PID/start/model generation read adjacent to recovery.
    $stillLoading = Test-ConfirmedLoading $Port
    $again = Get-ListenerIdentity $Port $ExpectedModel
    if (-not $stillLoading -or
        -not (Test-SameGeneration $again $RecoverPid $RecoverGeneration $ExpectedModel)) {
        Write-Host "REFUSE: recovery generation changed during revalidation."
        exit 3
    }
    try {
        Stop-Process -Id $RecoverPid -Force -ErrorAction Stop
    } catch {
        Write-Host ("ERROR: recovery could not stop verified pid {0}: {1}" -f $RecoverPid, $_.Exception.Message)
        exit 4
    }
    for ($i = 0; $i -lt 40; $i++) {
        Start-Sleep -Milliseconds 250
        $targetAlive = Get-Process -Id $RecoverPid -ErrorAction SilentlyContinue
        $remaining = Get-ListenerIdentity $Port $ExpectedModel
        if ($null -eq $targetAlive -and $null -eq $remaining.pid) { break }
    }
    $targetAlive = Get-Process -Id $RecoverPid -ErrorAction SilentlyContinue
    $remaining = Get-ListenerIdentity $Port $ExpectedModel
    if ($null -ne $targetAlive -or $null -ne $remaining.pid) {
        Write-Host ("ERROR: verified process or port owner remains after bounded recovery on {0}." -f $Port)
        exit 4
    }
} elseif ($ProbeOnly) {
    exit 20
} elseif ($recoveryRequested) {
    Write-Host "REFUSE: recovery generation disappeared; a fresh normal launch decision is required."
    exit 3
}

if (-not (Test-Path -LiteralPath $ExePath -PathType Leaf)) {
    Write-Host ("ERROR: executable not found: {0}" -f $ExePath)
    exit 1
}
if (-not (Test-Path -LiteralPath $ModelPath -PathType Leaf)) {
    Write-Host ("ERROR: model not found: {0}" -f $ModelPath)
    exit 1
}

$argString = '-m "{0}" --host 127.0.0.1 --port {1} -c {2} -ngl {3} --cache-ram 0' -f
    $ModelPath, $Port, $Ctx, $Ngl
if ($env:CPU_MOE -eq "1") {
    $argString = $argString -replace '-ngl \d+', '-ngl 0'
    $argString += " --cpu-moe"
} elseif ($env:N_CPU_MOE) {
    $argString += " --n-cpu-moe $env:N_CPU_MOE"
}
if ($ExtraArgs) { $argString += " $ExtraArgs" }
if ($MmprojPath) {
    $argString += (' --mmproj "{0}"' -f $MmprojPath)
    if ($env:MMPROJ_OFFLOAD -eq "1") { $argString += " --mmproj-offload" }
    else { $argString += " --no-mmproj-offload" }
}
if ($FitTarget) { $argString += " --fit-target $FitTarget" }

$threadCount = if ($env:QWEN_CPU_THREADS) { $env:QWEN_CPU_THREADS } else { "4" }
if ($argString -notmatch '--threads') {
    $argString += " --threads $threadCount --threads-batch $threadCount"
}
if ($argString -notmatch '--parallel') { $argString += " --parallel 1" }
$inheritFailures = @(Disable-StdHandleInheritance)
if ($inheritFailures.Count -gt 0) { Write-Host ("WARN: std handle inheritance not cleared: {0}" -f ($inheritFailures -join ", ")) }

# Final no-listener gate is adjacent to Start-Process.
$finalOwner = Get-ListenerIdentity $Port $ExpectedModel
if ($null -ne $finalOwner.pid) {
    Write-Host ("REFUSE: port {0} became owned by pid {1}; no launch attempted." -f $Port, $finalOwner.pid)
    exit 2
}

$logDir = Join-Path $PSScriptRoot "..\ledger"
[void][System.IO.Directory]::CreateDirectory($logDir)
$errLog = Join-Path $logDir ("llama_server_{0}.err.log" -f $Port)
$outLog = Join-Path $logDir ("llama_server_{0}.out.log" -f $Port)
try {
    $proc = Start-Process -FilePath $ExePath -ArgumentList $argString -RedirectStandardError $errLog -RedirectStandardOutput $outLog -WindowStyle Hidden -PassThru -ErrorAction Stop
    $startedUtc = $proc.StartTime.ToUniversalTime().ToString("o")
    $stamp = Join-Path $logDir ("llama_launch_{0}.json" -f $Port)
    $stampObj = [ordered]@{
        schema = 2
        port = $Port
        pid = $proc.Id
        process_start_utc = $startedUtc
        generation = ("{0}:{1}" -f $proc.Id, $startedUtc)
        model = $modelLeaf
        exe = $ExePath
        args = $argString
        capped = [bool](($argString -match '--threads') -and ($argString -match '--parallel'))
        launcher = "start_llama_hidden.ps1"
    }
    try {
        $json = $stampObj | ConvertTo-Json -Compress
        [System.IO.File]::WriteAllText($stamp, $json, (New-Object System.Text.UTF8Encoding($false)))
    } catch {
        Write-Host ("WARN: launch stamp failed: {0}" -f $_.Exception.Message)
    }
    Write-Host ("Started hidden on port {0}, pid {1}, generation {2}" -f $Port, $proc.Id, $stampObj.generation)
    exit 0
} catch {
    Write-Host ("ERROR: {0}" -f $_.Exception.Message)
    exit 1
}
