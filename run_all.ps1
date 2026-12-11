# run_all.ps1 - copy the dataset into the container and run parts 2 -> 5 in order
$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
& "$here\run_part.ps1" setup
foreach ($p in 2, 3, 4, 5) {
    & "$here\run_part.ps1" $p
    if ($LASTEXITCODE -ne 0) { throw "part $p failed - see logs\part$p.log" }
}
"all parts finished - logs in $here\logs, metrics and charts in $here\results"
