# proof.ps1 - open a visible PowerShell window that runs a command, wait for it
# to finish, then screenshot that window into screenshots\<Name>.png
#
#   .\tools\proof.ps1 -Name part2_run -Command ".\run_part.ps1 2"
#   .\tools\proof.ps1 -Name shot_only -Command "..." -NoWait   (just open it)
#   .\tools\proof.ps1 -Name part2_run -CaptureOnly            (re-capture an open window)
param(
    [Parameter(Mandatory = $true)][string]$Name,
    [string]$Command = "",
    [int]$TimeoutMin = 60,
    [switch]$CaptureOnly,
    [switch]$Close
)
$project = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$shots = Join-Path $project "screenshots"
New-Item -ItemType Directory -Force $shots | Out-Null

Add-Type -AssemblyName System.Drawing
Add-Type @"
using System; using System.Runtime.InteropServices;
public class W32 {
  [DllImport("user32.dll")] public static extern bool SetProcessDPIAware();
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
  [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr h, int c);
  [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out RECT r);
  [DllImport("user32.dll")] public static extern void keybd_event(byte k, byte s, int f, int e);
  [DllImport("user32.dll")] public static extern bool SetWindowPos(IntPtr h, IntPtr a, int x, int y, int cx, int cy, uint f);
  public struct RECT { public int Left, Top, Right, Bottom; }
}
"@
[W32]::SetProcessDPIAware() | Out-Null

$proc = $null
if (-not $CaptureOnly) {
    # close older proof windows with the same name so the right one is captured
    Get-Process powershell -ErrorAction SilentlyContinue |
        Where-Object { $_.MainWindowTitle -like "*PROOF - $Name" } | Stop-Process -Force
    $inner = Join-Path $project "tools\proof_window.ps1"
    $done = Join-Path $project "logs\transcripts\$Name.done"
    Remove-Item $done -ErrorAction SilentlyContinue
    $proc = Start-Process powershell.exe -PassThru -ArgumentList @(
        "-NoExit", "-ExecutionPolicy", "Bypass", "-File", "`"$inner`"",
        "-Name", $Name, "-Command", "`"$Command`"")
    $deadline = (Get-Date).AddMinutes($TimeoutMin)
    while (-not (Test-Path $done) -and (Get-Date) -lt $deadline -and -not $proc.HasExited) {
        Start-Sleep -Seconds 3
    }
    Start-Sleep -Seconds 2
}

if ($proc) { $p = Get-Process -Id $proc.Id -ErrorAction SilentlyContinue }
else {
    $p = Get-Process powershell -ErrorAction SilentlyContinue |
         Where-Object { $_.MainWindowTitle -like "*PROOF - $Name" } | Select-Object -First 1
}
if (-not $p) { throw "window 'PROOF - $Name' not found" }
$h = $p.MainWindowHandle
[W32]::ShowWindow($h, 9) | Out-Null                      # restore
[W32]::SetWindowPos($h, [IntPtr]::Zero, 0, 0, 0, 0, 0x0001) | Out-Null   # move to top-left, keep size
[W32]::keybd_event(0x12, 0, 0, 0); [W32]::keybd_event(0x12, 0, 2, 0)    # ALT tap so focus is allowed
[W32]::SetForegroundWindow($h) | Out-Null
Start-Sleep -Milliseconds 700
$r = New-Object W32+RECT
[W32]::GetWindowRect($h, [ref]$r) | Out-Null
$wid = $r.Right - $r.Left; $hei = $r.Bottom - $r.Top
$bmp = New-Object System.Drawing.Bitmap $wid, $hei
$g = [System.Drawing.Graphics]::FromImage($bmp)
$g.CopyFromScreen($r.Left, $r.Top, 0, 0, $bmp.Size)
$out = Join-Path $shots "$Name.png"
$bmp.Save($out, [System.Drawing.Imaging.ImageFormat]::Png)
$g.Dispose(); $bmp.Dispose()
"screenshot: $out ($wid x $hei)"
if ($Close) { Stop-Process -Id $p.Id }
