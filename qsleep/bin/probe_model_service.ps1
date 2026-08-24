param(
    [Parameter(Mandatory = $true)][int]$Port,
    [Parameter(Mandatory = $true)][string]$ExpectedModel,
    [Parameter(Mandatory = $true)][string]$ExpectedCommandFragment
)

$ErrorActionPreference = "Stop"

try {
    $listeners = @(
        Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction Stop |
            Select-Object -ExpandProperty OwningProcess -Unique
    )
} catch {
    exit 1
}

if ($listeners.Count -eq 0) {
    exit 1
}
if ($listeners.Count -ne 1) {
    Write-Error "Port $Port has multiple listener owners."
    exit 2
}

$ownerPid = [int]$listeners[0]
try {
    $process = Get-CimInstance Win32_Process -Filter "ProcessId=$ownerPid" -ErrorAction Stop
} catch {
    Write-Error "Cannot inspect owner PID $ownerPid for port $Port."
    exit 2
}
if ($null -eq $process) {
    Write-Error "Owner PID $ownerPid disappeared while probing port $Port."
    exit 2
}

$imageName = [string]$process.Name
$commandLine = [string]$process.CommandLine
if ($imageName -notmatch '(?i)^python(?:w|[0-9.]+)?[.]exe$') {
    Write-Error "Port $Port is owned by unexpected image $imageName (PID $ownerPid)."
    exit 2
}
if ([string]::IsNullOrWhiteSpace($commandLine) -or
    $commandLine.IndexOf($ExpectedCommandFragment, [StringComparison]::OrdinalIgnoreCase) -lt 0) {
    Write-Error "Port $Port owner PID $ownerPid does not match $ExpectedCommandFragment."
    exit 2
}

$statusCode = 0
$body = ""
try {
    $response = Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:$Port/v1/models" -TimeoutSec 3
    $statusCode = [int]$response.StatusCode
    $body = [string]$response.Content
} catch {
    $webResponse = $_.Exception.Response
    if ($null -eq $webResponse) {
        Write-Error "Port $Port owner PID $ownerPid did not return HTTP."
        exit 2
    }
    $statusCode = [int]$webResponse.StatusCode
    try {
        $reader = New-Object System.IO.StreamReader($webResponse.GetResponseStream())
        $body = $reader.ReadToEnd()
        $reader.Dispose()
    } catch {
        Write-Error "Cannot read HTTP $statusCode body from port $Port."
        exit 2
    }
}

if ($statusCode -eq 503 -and $body -match 'Loading model') {
    Write-Output "loading pid=$ownerPid model=$ExpectedModel"
    exit 10
}
if ($statusCode -ne 200) {
    Write-Error "Unexpected HTTP $statusCode from port $Port owner PID $ownerPid."
    exit 2
}

try {
    $payload = $body | ConvertFrom-Json
    $modelIds = @($payload.data | ForEach-Object { [string]$_.id })
} catch {
    Write-Error "Invalid model response from port $Port owner PID $ownerPid."
    exit 2
}
if ($modelIds -notcontains $ExpectedModel) {
    Write-Error "Wrong model on port $Port owner PID $ownerPid."
    exit 2
}

Write-Output "ready pid=$ownerPid model=$ExpectedModel"
exit 0
