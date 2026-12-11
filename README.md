# Chicago Food Inspections – Spark Lakehouse Pipeline

CSV (raw) → Parquet → Bronze Delta → Silver Delta → Gold Delta, plus KPI analysis,
incremental processing and Spark optimizations. The full report with evidence is in
[REPORT.md](REPORT.md), with a printable copy in [REPORT.pdf](REPORT.pdf). Rebuild the
PDF with `.\tools\build_report.ps1`, which needs `pip install markdown` and Microsoft Edge.

## Dataset

| item | value |
|---|---|
| source | City of Chicago – Food Inspections (`4ijn-s7e5`) |
| file used | `https://data.cityofchicago.org/api/views/4ijn-s7e5/rows.csv?accessType=DOWNLOAD` |
| download date | **2026-12-12** (portal last modified 2026-12-11) |
| size / rows | 350,418,525 bytes (334.19 MB), **319,710 rows** |
| data range used | **full dataset: 2010-01-04 → 2026-12-09** |

The `api/v3/.../export.csv` link from the handout was tried first. It aborted with a
server "Internal error" after 154,101 rows (it only reached Feb 2018), so the classic
export link above was used instead. It returned the complete file.

## Environment

* Windows 10 PC, Docker Desktop, container `spark-master` from
  `C:\Users\pc\hadoop-lab\docker-hadoop` (image `course-spark:3.5.7-hadoop3.2.1`)
* Spark **3.5.7** (Scala 2.12, Python 3.10), Delta Lake **3.2.1** (`io.delta:delta-spark_2.12:3.2.1`)
* matplotlib 3.10 / pandas for the charts (installed in the container by `run_part.ps1 setup`)
* Spark runs in **local[4]** mode inside `spark-master` with `--driver-memory 2g`.
  The cluster's HDFS namenode could not start (corrupted fsimage), and the standalone
  worker cannot see files on the master's local disk. So data lives on the container's
  local filesystem (`/opt/lakehouse/data`) and `fs.defaultFS` is forced to `file:///`.

## Layout

```
run_part.ps1                 run one part in the container, log -> logs\partN.log
run_all.ps1                  setup + parts 2..5
src\common.py                Spark/Delta session, explicit schema, cleaning + DQ rules, helpers
src\part2_csv_parquet.py     CSV->Parquet, codecs, CSV vs Parquet queries, plans
src\part3_lakehouse.py       Bronze/Silver/Gold, DQ + quarantine, APPEND/MERGE/time travel/schema evolution/constraints
src\part4_analysis.py        KPIs, outcome analysis, violations, findings, charts
src\part5_incremental_optimize.py  date batches, idempotent rerun, 4 optimizations + explain("formatted")
tools\proof.ps1              opens a visible PowerShell window, runs a command, screenshots it
tools\show_section.ps1       prints one section of a run log (for per-task screenshots)
logs\                        full output of every part (+ PowerShell transcripts)
results\                     partN_metrics.json + charts\*.png
screenshots\                 PowerShell screenshots for every part / sub-task
```

## How to run

1. Start Docker Desktop and the Spark containers (`docker compose -f docker-compose.spark.yml up -d`
   in `C:\Users\pc\hadoop-lab\docker-hadoop`).
2. Download the CSV to `data\raw\Food_Inspections.csv` (not committed):

```powershell
curl.exe -L -o data\raw\Food_Inspections.csv "https://data.cityofchicago.org/api/views/4ijn-s7e5/rows.csv?accessType=DOWNLOAD"
```

3. Run everything (about 10 minutes):

```powershell
.\run_all.ps1
```

or one part at a time: `.\run_part.ps1 setup`, then `.\run_part.ps1 2` … `.\run_part.ps1 5`.
To reproduce a screenshot: `.\tools\proof.ps1 -Name part2_run -Command ".\run_part.ps1 2"`.

The PC needs a few GB of free RAM: when Windows ran out of commit memory, the Docker
VM crashed mid-job (see REPORT.md, "Problems met").
