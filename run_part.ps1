# run_part.ps1 - run one part of the Chicago Food Inspections lakehouse on the
# spark-master container and save its output to .\logs\partN.log
#
# Usage:   .\run_part.ps1 2        (parts: 2, 3, 4, 5)
#          .\run_part.ps1 setup    (copy the CSV from data\raw into the container)
param([Parameter(Mandatory = $true)][string]$Part)

$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$container = "spark-master"
$base = "/opt/lakehouse"
New-Item -ItemType Directory -Force "$here\logs", "$here\results" | Out-Null

$scripts = @{
    "2" = "part2_csv_parquet.py"
    "3" = "part3_lakehouse.py"
    "4" = "part4_analysis.py"
    "5" = "part5_incremental_optimize.py"
}

if ($Part -eq "setup") {
    docker exec $container mkdir -p "$base/data/raw" "$base/src" "$base/out"
    docker cp "$here\data\raw\Food_Inspections.csv" "${container}:$base/data/raw/Food_Inspections.csv"
    docker exec $container bash -c "pip3 install -q matplotlib pandas 2>/dev/null; ls -la $base/data/raw"
    return
}
if (-not $scripts.ContainsKey($Part)) { throw "Unknown part '$Part' (use 2, 3, 4, 5 or setup)" }

# ship the code
docker exec $container mkdir -p "$base/src" "$base/out"
docker cp "$here\src\." "${container}:$base/src/"

$log = "$here\logs\part$Part.log"
$started = Get-Date
"### Part $Part  |  host=$env:COMPUTERNAME  user=$env:USERNAME  started=$($started.ToString('yyyy-MM-dd HH:mm:ss'))" |
    Tee-Object -FilePath $log

$submit = "cd $base/src && PYTHONUNBUFFERED=1 spark-submit " +
          "--master local[4] --driver-memory 2g " +
          "--packages io.delta:delta-spark_2.12:3.2.1 " +
          "--conf spark.ui.showConsoleProgress=false " +
          "--py-files $base/src/common.py " +
          "$base/src/$($scripts[$Part]) 2> /tmp/part$Part.stderr"
docker exec $container bash -c $submit | Tee-Object -FilePath $log -Append
$code = $LASTEXITCODE

if ($code -ne 0) {
    "### spark-submit FAILED (exit $code) - last stderr lines:" | Tee-Object -FilePath $log -Append
    docker exec $container bash -c "grep -vE ' (INFO|WARN) ' /tmp/part$Part.stderr | tail -40" |
        Tee-Object -FilePath $log -Append
}

# bring metrics / charts back to the PC
docker cp "${container}:$base/out/." "$here\results" | Out-Null
$secs = [int]((Get-Date) - $started).TotalSeconds
"### Part $Part finished in ${secs}s (exit $code). Log: $log" | Tee-Object -FilePath $log -Append
exit $code
