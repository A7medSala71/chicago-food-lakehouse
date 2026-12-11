# build_report.ps1 - REPORT.md -> REPORT.html -> REPORT.pdf (Edge headless print)
$project = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
python "$project\tools\build_report.py"
$edge = "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
$html = "file:///" + ("$project\REPORT.html" -replace '\\', '/' -replace ' ', '%20')
$pdf = "$project\REPORT.pdf"
$profileDir = Join-Path $env:TEMP "report-edge-profile"
Start-Process -FilePath $edge -Wait -WindowStyle Hidden -ArgumentList @(
    "--headless=new", "--disable-gpu", "--no-first-run", "--no-pdf-header-footer",
    "--user-data-dir=`"$profileDir`"", "--print-to-pdf=`"$pdf`"", $html)
Get-Item $pdf | Format-Table Name, Length, LastWriteTime
