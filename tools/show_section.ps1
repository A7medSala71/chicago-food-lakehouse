# show_section.ps1 - print part of a run log, starting at the first line that
# matches -From, for -Lines lines (used to screenshot each sub-task).
#   .\tools\show_section.ps1 -Log logs\part2.log -From "PART 2.2" -Lines 38
param(
    [Parameter(Mandatory = $true)][string]$Log,
    [Parameter(Mandatory = $true)][string]$From,
    [int]$Lines = 38,
    [int]$Skip = 0
)
$all = Get-Content $Log
$start = 0
for ($i = 0; $i -lt $all.Count; $i++) { if ($all[$i].Contains($From)) { $start = $i; break } }
$item = Get-Item $Log
Write-Host ("log: {0}  ({1:N0} bytes, written {2})" -f $item.FullName, $item.Length, $item.LastWriteTime) -ForegroundColor DarkGray
$all | Select-Object -Skip ($start + $Skip) -First $Lines
