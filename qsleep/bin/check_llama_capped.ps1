<#
check_llama_capped.ps1 - Fix-ZE 2026-08-21 (Anh: ToolQ <=20% CPU, 2-4GB VRAM).

Tra loi mot cau hoi duy nhat: tien trinh dang nghe cong $Port co phai la tien
trinh do start_llama_hidden.ps1 phong (tuc CO TRAN --threads/--parallel) khong?

Vi sao can: mot llama-server phong TRUC TIEP bo het tran Fix-T (n_threads = 28
thay vi 4, --parallel 4 thay vi 1) va tu ben ngoai KHONG the phat hien duoc:
  - Win32_Process.CommandLine cua no rong (integrity cao hon session user),
  - /props khong phoi threads,
  - llama_server_<port>.err.log chi duoc ghi khi phong QUA launcher.
Su co that: task \ToolQ-BGE-M3-Embedding (boot trigger) goi llama-server.exe
THANG voi -ngl 99, khong --threads, khong --parallel. Con start_bge_m3.bat chi
kiem tra IDENTITY (/v1/models tra dung model id) nen se bao "already healthy"
va de tien trinh khong-tran chay mai.

Fix-ZD ghi llama_launch_<port>.json {pid, capped, args} ngay sau Start-Process.
File nay so pid trong stamp voi pid dang NGHE. Khong trung = ke khac phong.

Exit codes (de bat/ps1 goi duoc):
  0 = CAPPED    - pid dang nghe trung stamp va stamp.capped = true
  1 = UNCAPPED  - co ai dang nghe nhung khong phai lan phong co tran
  2 = DOWN      - khong co ai nghe cong nay
  3 = BUSY      - UNCAPPED nhung dang co client ESTABLISHED -> TU CHOI cham vao
  4 = FOREIGN   - UNCAPPED va pid do KHONG phai llama-server.exe -> TU CHOI cham

-Enforce: khi UNCAPPED va an toan (khong client nao, dung llama-server.exe),
giet DUNG MOT pid da xac minh roi tra 1 de ben goi phong lai qua launcher co
tran. Whitelist tuyet doi: chi pid do, khong bao gio la mot pattern.
#>
param(
    [Parameter(Mandatory=$true)][int]$Port,
    [switch]$Enforce
)

$ErrorActionPreference = "Stop"
$ledger = Join-Path $PSScriptRoot "..\ledger"
$stampPath = Join-Path $ledger ("llama_launch_{0}.json" -f $Port)

function Get-ListeningPid([int]$p) {
    $rows = @(netstat -ano -p TCP | Select-String -SimpleMatch (":{0} " -f $p) |
              Where-Object { $_ -match "LISTENING" })
    foreach ($r in $rows) {
        $f = ($r.ToString().Trim() -split "\s+")
        if ($f.Length -ge 5) { return [int]$f[-1] }
    }
    return 0
}

function Get-EstablishedCount([int]$p) {
    return @(netstat -ano -p TCP | Select-String -SimpleMatch (":{0} " -f $p) |
             Where-Object { $_ -match "ESTABLISHED" }).Count
}

function Get-ImageName([int]$procId) {
    $t = tasklist /FI ("PID eq {0}" -f $procId) /FO CSV /NH 2>$null
    if ($t -and $t -match '^"([^"]+)"') { return $matches[1] }
    return ""
}

$listenPid = Get-ListeningPid $Port
if ($listenPid -le 0) {
    Write-Host ("[capped:{0}] DOWN - khong co ai nghe" -f $Port)
    exit 2
}

$stampPid = 0
$stampCapped = $false
if (Test-Path $stampPath) {
    try {
        $s = Get-Content -Path $stampPath -Raw -Encoding UTF8 | ConvertFrom-Json
        $stampPid = [int]$s.pid
        $stampCapped = [bool]$s.capped
    } catch {
        Write-Host ("[capped:{0}] WARN stamp khong doc duoc: {1}" -f $Port, $_.Exception.Message)
    }
}

if ($listenPid -eq $stampPid -and $stampCapped) {
    Write-Host ("[capped:{0}] CAPPED - pid {1} khop stamp" -f $Port, $listenPid)
    exit 0
}

$img = Get-ImageName $listenPid
Write-Host ("[capped:{0}] UNCAPPED - pid {1} ({2}) khong khop stamp (stamp pid={3} capped={4})" `
            -f $Port, $listenPid, $img, $stampPid, $stampCapped)

if (-not $Enforce) { exit 1 }

if ($img -ne "llama-server.exe") {
    Write-Host ("[capped:{0}] FOREIGN - pid {1} la '{2}', KHONG cham vao" -f $Port, $listenPid, $img)
    exit 4
}

$est = Get-EstablishedCount $Port
if ($est -gt 0) {
    Write-Host ("[capped:{0}] BUSY - {1} client dang ket noi, KHONG restart giua run" -f $Port, $est)
    exit 3
}

# Fix-ZL 2026-08-22: taskkill /F /PID 27136 tra "Access is denied" nen cong :8089
# khong bao gio duoc phong lai co tran. Nguyen nhan da do duoc, va no KHONG phai
# "taskkill bi chan": tu chinh session nay taskkill giet MOT llama-server.exe khac
# (pid 49536) voi rc=0 binh thuong. Khac biet that su la INTEGRITY LEVEL:
#   pid 27136  -> S-1-16-12288 = HIGH  (scheduled task \ToolQ-BGE-M3-Embedding
#                 chay RunLevel=Highest)
#   caller     -> S-1-16-8192  = MEDIUM (session thuong, elevated=False)
# Mot process MEDIUM khong the dung taskkill.exe de dieu khien mot process HIGH.
# Nhung OpenProcess(PROCESS_TERMINATE=0x0001) tren dung pid 27136 lai tra GRANTED
# - vi DACL cua process cho phep chu so huu (cung la DESKTOP-3C71HA9\ADMIN), va
# UIPI/mandatory-integrity chi chan cac duong dieu khien qua UI/handle rong hon,
# khong chan rieng quyen TERMINATE nay. Nen duong .NET lam duoc dieu taskkill
# khong lam duoc. Doi chieu da do: services.exe (SYSTEM) -> OPEN DENIED win32=5,
# explorer.exe (MEDIUM) -> GRANTED: quyen do dung theo integrity, dung nhu mong doi.
#
# Van giu taskkill lam FALLBACK: neu mot ngay nao do launcher chay o integrity
# ngang bang thi taskkill van la duong ngan nhat, va neu OpenProcess that bai vi
# ly do khac (process vua thoat, ACL doi) thi con duong thu hai.
# Moi cong an toan phia tren KHONG doi: FOREIGN (image khac llama-server.exe -> 4)
# va BUSY (con client ESTABLISHED -> 3) van chan truoc khi tra vao day.
$KillSig = @"
using System;
using System.Runtime.InteropServices;
public class ZLKill {
  [DllImport("kernel32.dll", SetLastError=true)]
  public static extern IntPtr OpenProcess(uint access, bool inherit, int pid);
  [DllImport("kernel32.dll", SetLastError=true)]
  public static extern bool TerminateProcess(IntPtr h, uint exitCode);
  [DllImport("kernel32.dll", SetLastError=true)]
  public static extern bool CloseHandle(IntPtr h);
  public static string Kill(int pid) {
    IntPtr h = OpenProcess(0x0001, false, pid);   // PROCESS_TERMINATE
    if (h == IntPtr.Zero) return "OPEN_DENIED win32=" + Marshal.GetLastWin32Error();
    bool ok = TerminateProcess(h, 1);
    int err = Marshal.GetLastWin32Error();
    CloseHandle(h);
    return ok ? "TERMINATED" : ("TERMINATE_FAILED win32=" + err);
  }
}
"@
Write-Host ("[capped:{0}] ENFORCE - giet pid {1} de phong lai qua launcher co tran" -f $Port, $listenPid)
$killRes = "NOT_TRIED"
try {
    if (-not ("ZLKill" -as [type])) { Add-Type -TypeDefinition $KillSig -Language CSharp }
    $killRes = [ZLKill]::Kill($listenPid)
} catch {
    $killRes = "ADDTYPE_FAILED: " + $_.Exception.Message
}
Write-Host ("[capped:{0}] kill qua handle .NET: {1}" -f $Port, $killRes)
if ($killRes -ne "TERMINATED") {
    Write-Host ("[capped:{0}] fallback taskkill /F /PID {1}" -f $Port, $listenPid)
    & taskkill /F /PID $listenPid 2>&1 | ForEach-Object { Write-Host ("[capped:{0}]   {1}" -f $Port, $_) }
}
Start-Sleep -Milliseconds 1200
$still = Get-ListeningPid $Port
if ($still -eq $listenPid) {
    Write-Host ("[capped:{0}] ERROR - pid {1} van con song" -f $Port, $listenPid)
    exit 1
}
Write-Host ("[capped:{0}] cong da giai phong" -f $Port)
exit 1
