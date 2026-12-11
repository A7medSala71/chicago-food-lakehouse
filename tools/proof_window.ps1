# proof_window.ps1 - runs inside a visible PowerShell window on the PC.
# Prints a header (PC, user, time, command), runs the command, keeps a transcript
# in logs\transcripts\<Name>.txt and writes <Name>.done when finished.
param(
    [Parameter(Mandatory = $true)][string]$Name,
    [Parameter(Mandatory = $true)][string]$Command,
    [int]$Cols = 150,
    [int]$Rows = 44
)
$project = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
Set-Location $project
$Host.UI.RawUI.WindowTitle = "PROOF - $Name"
try {
    $raw = $Host.UI.RawUI
    $b = $raw.BufferSize; $b.Width = $Cols; $b.Height = 9999; $raw.BufferSize = $b
    $w = $raw.WindowSize; $w.Width = $Cols; $w.Height = $Rows; $raw.WindowSize = $w
    $raw.BackgroundColor = "Black"; $raw.ForegroundColor = "Gray"; Clear-Host
} catch {}

$tdir = Join-Path $project "logs\transcripts"
New-Item -ItemType Directory -Force $tdir | Out-Null
Remove-Item "$tdir\$Name.done" -ErrorAction SilentlyContinue
Start-Transcript -Path "$tdir\$Name.txt" -Force | Out-Null

Write-Host ("=" * ($Cols - 2)) -ForegroundColor Cyan
Write-Host (" {0}   |   PC: {1}   User: {2}   {3}" -f $Name, $env:COMPUTERNAME, $env:USERNAME,
            (Get-Date -Format "yyyy-MM-dd HH:mm:ss")) -ForegroundColor Cyan
Write-Host (" PS {0}> {1}" -f (Get-Location), $Command) -ForegroundColor Yellow
Write-Host ("=" * ($Cols - 2)) -ForegroundColor Cyan

Invoke-Expression $Command

Write-Host ("-" * ($Cols - 2)) -ForegroundColor Cyan
Write-Host (" finished {0}" -f (Get-Date -Format "yyyy-MM-dd HH:mm:ss")) -ForegroundColor Cyan
Stop-Transcript | Out-Null
"done" | Set-Content "$tdir\$Name.done"
