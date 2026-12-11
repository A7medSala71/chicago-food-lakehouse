# Chicago Food Inspections: Spark Lakehouse Pipeline — Report

**Course:** Big Data Engineering with Apache Spark  **Run date:** 2026-12-12  **Machine:** `DESKTOP-7M98NIJ` (Windows 10, Docker Desktop)

Every result in this report comes from the runs logged in `logs\part2.log` … `logs\part5.log`
(metrics in `results\part*_metrics.json`). Every screenshot was taken from a PowerShell window
on this PC. Its cyan header shows the PC name, the user, the time and the exact command that was run.

---

## 0. Environment and method

| item | value |
|---|---|
| Spark | 3.5.7 (Scala 2.12, PySpark, Python 3.10) in Docker container `spark-master` (image `course-spark:3.5.7-hadoop3.2.1`) |
| Delta Lake | 3.2.1 (`--packages io.delta:delta-spark_2.12:3.2.1`) |
| Execution | `spark-submit --master local[4] --driver-memory 2g`, `spark.sql.shuffle.partitions=16`, AQE on (default) |
| Storage | container filesystem `/opt/lakehouse/data` (`fs.defaultFS=file:///`) |
| Runner | `run_part.ps1 N` copies `src\` into the container, runs the part, writes `logs\partN.log` and copies metrics and charts to `results\` |
| Timing | every query runs 3 times; the **best** time is reported (`timed()` in `common.py`); all runs are printed in the logs |

Spark ran in local mode inside the cluster container rather than on the standalone
worker, because the HDFS namenode of the course cluster could not start (corrupted
fsimage). Without a shared filesystem, the worker cannot see files written on the
master. The session setup shared by all parts:

```python
# src/common.py
def get_spark(app_name):
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.hadoop.fs.defaultFS", "file:///")
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
```

Run commands (from the project folder, PowerShell):

```powershell
.\run_part.ps1 setup      # copy the CSV into the container, install matplotlib
.\run_part.ps1 2          # ... 3, 4, 5   (or .\run_all.ps1)
```

---

## 1. Dataset

| item | value |
|---|---|
| Dataset | City of Chicago — Food Inspections (`4ijn-s7e5`) |
| Download date | **2026-12-12** (portal "last modified" 2026-12-11 10:10 GMT) |
| URL used | `https://data.cityofchicago.org/api/views/4ijn-s7e5/rows.csv?accessType=DOWNLOAD` |
| File | `Food_Inspections.csv`, 350,418,525 bytes (334.19 MB), 17 columns |
| Selected range | **full dataset — 319,710 inspections, 2010-01-04 → 2026-12-09** |

The handout's `api/v3/views/4ijn-s7e5/export.csv` link was tried first. The server
stopped after 154,101 rows and appended `{"error": true, "message": "Internal error"}`
to the file, so that file only reached back to February 2018. The classic export link
above returned the complete file, and it is the one used in every part.

Rows per year, from the run (`logs\part2.log`):

```
2010 18068 | 2011 18747 | 2012 18866 | 2013 20947 | 2014 21540 | 2015 20911
2016 22818 | 2017 21587 | 2018 17191 | 2019 19052 | 2020 15123 | 2021 15868
2022 16936 | 2023 18261 | 2024 19228 | 2025 19205 | 2026 15362 (to 9 Dec)
```

---

## 2. CSV to Parquet and query comparison (`src\part2_csv_parquet.py`)

### 2.1 Loading the CSV with an explicit schema

The schema is declared up front, so Spark doesn't need an extra `inferSchema` pass
over 334 MB. Dates are parsed while reading (`MM/dd/yyyy`), and IDs and coordinates
get numeric types:

```python
RAW_SCHEMA = StructType([
    StructField("inspection_id", IntegerType()),   StructField("dba_name", StringType()),
    StructField("aka_name", StringType()),          StructField("license_no", StringType()),
    StructField("facility_type", StringType()),     StructField("risk", StringType()),
    StructField("address", StringType()),           StructField("city", StringType()),
    StructField("state", StringType()),             StructField("zip", StringType()),
    StructField("inspection_date", DateType()),     StructField("inspection_type", StringType()),
    StructField("results", StringType()),           StructField("violations", StringType()),
    StructField("latitude", DoubleType()),          StructField("longitude", DoubleType()),
    StructField("location", StringType())])

csv_df = (spark.read.option("header", True).option("dateFormat", "MM/dd/yyyy")
          .option("mode", "PERMISSIVE").schema(RAW_SCHEMA).csv(RAW_CSV))
```

Output (`printSchema()` and checks):

```
root
 |-- inspection_id: integer (nullable = true)
 |-- dba_name: string (nullable = true)
 ...
 |-- inspection_date: date (nullable = true)
 |-- latitude: double (nullable = true)
 |-- longitude: double (nullable = true)
 |-- location: string (nullable = true)

rows read from CSV : 319,710
inspection_date    : 2010-01-04 -> 2026-12-09
CSV file size      : 334.19 MB
rows with NULL inspection_id (malformed lines in the export): 0
```

All 319,710 rows parsed with typed columns, and 0 rows failed to parse an ID (in
`PERMISSIVE` mode a malformed line would show up as NULLs).

![Part 2.1 schema and load](screenshots/part2_1_schema_load.png)

### 2.2 Conversion to Parquet with year partitioning

```python
to_write = (csv_df.filter(F.col("inspection_id").isNotNull())
            .withColumn("inspection_year", F.year("inspection_date")))
(to_write.repartition("inspection_year")          # one file per year directory
 .write.mode("overwrite").option("compression", codec)
 .partitionBy("inspection_year").parquet(f"{PARQUET}/{codec}"))
```

**Why `inspection_year`:**
* It's the filter used in almost every analytical question (trends, yearly KPIs, incremental batches).
* It has low cardinality (17 values), so there's no "small files" problem.
* Partitions are evenly sized, 4.7–8.0 MB each.

`repartition("inspection_year")` before writing gives exactly one file per partition (17 files).

```
--- Partition directories (snappy copy) ---
  inspection_year=2010  6.27 MB    inspection_year=2016  7.31 MB    inspection_year=2022  5.26 MB
  inspection_year=2011  6.89 MB    inspection_year=2017  6.78 MB    inspection_year=2023  6.15 MB
  inspection_year=2012  5.93 MB    inspection_year=2018  6.52 MB    inspection_year=2024  6.28 MB
  inspection_year=2013  5.79 MB    inspection_year=2019  7.95 MB    inspection_year=2025  5.95 MB
  inspection_year=2014  6.63 MB    inspection_year=2020  5.04 MB    inspection_year=2026  4.68 MB
  inspection_year=2015  6.51 MB    inspection_year=2021  5.02 MB
```

### 2.5 Parquet compression options

The same DataFrame was written with four codecs. Each copy was then read with the same
aggregation (`groupBy("results").agg(count, avg(length(violations)))`, best of 3):

```
snappy        size=   104.95 MB  files= 17  write=  7.51s  scan-query= 0.896s  CSV/Parquet= 3.18x
gzip          size=    61.47 MB  files= 17  write=  8.97s  scan-query= 0.941s  CSV/Parquet= 5.44x
zstd          size=    56.92 MB  files= 17  write=  4.41s  scan-query= 0.762s  CSV/Parquet= 5.87x
uncompressed  size=   280.88 MB  files= 17  write=  4.21s  scan-query= 0.748s  CSV/Parquet= 1.19x
```

| codec | size (MB) | % of CSV | write (s) | scan query (s) |
|---|---|---|---|---|
| snappy (Spark default) | 104.95 | 31.4 % | 7.51 | 0.896 |
| gzip | 61.47 | 18.4 % | 8.97 | 0.941 |
| **zstd** | **56.92** | **17.0 %** | 4.41 | 0.762 |
| uncompressed | 280.88 | 84.0 % | 4.21 | 0.748 |

**Interpretation:**
* **Columnar layout alone saves space.** Even *uncompressed* Parquet is 16% smaller
  than the CSV: values are stored in binary and there are no quotes or delimiters.
* **Compression matters most for the text.** The data is dominated by the long
  `violations` text column. That is why gzip and zstd, which are dictionary/entropy
  coders, shrink it to about 1/6 of the CSV, while snappy, which is tuned for speed,
  only reaches about 1/3.
* **zstd is the best trade-off here.** It produced the smallest files and still wrote
  and read faster than snappy and gzip.
* **gzip pays for its ratio with the slowest write.**
* **Read times are close for all codecs.** The files are small and stay in the OS page
  cache, so decompression cost barely shows. On larger data and slower disks, the
  smaller files would win on I/O.

![Part 2.2 Parquet and codecs](screenshots/part2_2_parquet_codecs.png)

### 2.3 Three equivalent queries on CSV and Parquet

The CSV is registered as `insp_csv` and the snappy Parquet as `insp_parquet`. Each
query has a CSV and a Parquet version that are logically identical. The only
difference is that the Parquet version filters on the partition column
`inspection_year` instead of `year(inspection_date)`:

```sql
-- Q1 results distribution (full scan, one column)
SELECT results, COUNT(*) AS n FROM insp_parquet GROUP BY results ORDER BY n DESC

-- Q2 fail rate by facility type in 2023        (CSV: WHERE year(inspection_date) = 2023)
SELECT facility_type, COUNT(*) AS inspections,
       ROUND(AVG(CASE WHEN results='Fail' THEN 1 ELSE 0 END)*100,2) AS fail_pct
FROM insp_parquet WHERE inspection_year = 2023
GROUP BY facility_type HAVING COUNT(*) >= 50 ORDER BY fail_pct DESC, facility_type LIMIT 10

-- Q3 monthly high-risk failures 2024-2025 by ZIP   (CSV: WHERE year(inspection_date) IN (2024,2025))
SELECT date_format(inspection_date,'yyyy-MM') AS ym, zip, COUNT(*) AS fails
FROM insp_parquet WHERE inspection_year IN (2024, 2025)
  AND risk = 'Risk 1 (High)' AND results = 'Fail'
GROUP BY ym, zip ORDER BY fails DESC, ym, zip LIMIT 10
```

Query outputs (identical for CSV and Parquet; the script compares the collected rows):

```
Q1                                   Q2 (2023, >= 50 inspections)                  Q3
+--------------------+------+        +-------------------------------+----+-----+   +-------+-----+-----+
|results             |n     |        |facility_type                  |insp|fail%|   |ym     |zip  |fails|
+--------------------+------+        +-------------------------------+----+-----+   +-------+-----+-----+
|Pass                |165539|        |Liquor                         |  58|36.21|   |2024-05|60616|29   |
|Fail                |61540 |        |Daycare (2 - 6 Years)          | 149|29.53|   |2024-03|60617|24   |
|Pass w/ Conditions  |47287 |        |School                         |1209|27.63|   |2025-10|60622|24   |
|Out of Business     |26109 |        |Long Term Care                 | 186|26.88|   |2024-01|60617|23   |
|No Entry            |14456 |        |Daycare Above and Under 2 Years| 313|24.28|   |2024-03|60616|22   |
|Not Ready           |4683  |        |Grocery Store                  |1771|23.09|   |2024-10|60654|21   |
|Business Not Located|96    |        |Bakery                         | 239|23.01|   |2025-05|60634|21   |
+--------------------+------+        |Hospital                       |  82|21.95|   |2024-04|60616|20   |
                                     |Restaurant                     |12668|20.2|   |2024-04|60617|20   |
                                     |Golden Diner                   |  61|18.03|   |2025-07|60622|20   |
```

![Part 2.3 queries](screenshots/part2_3_queries.png)

### 2.4 Storage and execution-time comparison

| query | CSV (s) | Parquet (s) | speed-up | identical result |
|---|---|---|---|---|
| Q1 results distribution | 0.933 (runs 1.458 / 0.984 / 0.933) | 0.232 (0.351 / 0.268 / 0.232) | **4.0x** | yes |
| Q2 fail rate by facility 2023 | 1.040 (1.557 / 1.041 / 1.040) | 0.175 (0.299 / 0.192 / 0.175) | **5.9x** | yes |
| Q3 high-risk fails by month/ZIP | 1.065 (1.458 / 1.065 / 1.108) | 0.193 (0.357 / 0.199 / 0.193) | **5.5x** | yes |

| storage | size |
|---|---|
| CSV | 334.19 MB |
| Parquet (snappy, partitioned) | 104.95 MB — **31.4 % of the CSV (3.18x smaller)** |

**Query plans for Q2** (`explain("formatted")`, full text in `logs\part2.log`):

```
(1) Scan csv                                                     (1) Scan parquet
Batched: false                                                   Batched: true
Location: InMemoryFileIndex [.../raw/Food_Inspections.csv]       Location: InMemoryFileIndex [.../parquet/snappy]
PushedFilters: [IsNotNull(inspection_date)]                      PartitionFilters: [isnotnull(inspection_year#934),
ReadSchema: struct<facility_type:string,                                            (inspection_year#934 = 2023)]
                   inspection_date:date,results:string>          ReadSchema: struct<facility_type:string,results:string>
(2) Filter                                                       (2) Project
Condition : (isnotnull(inspection_date#10) AND                   ...
             (year(inspection_date#10) = 2023))
```

**Why Parquet is 4–6x faster:**
1. **Partition pruning.** `PartitionFilters: inspection_year = 2023` means Spark only
   lists and opens the `inspection_year=2023` directory: 1 of 17 files, about 6 MB
   instead of 334 MB. The CSV plan has no partition filter. Only `IsNotNull` can be
   pushed down, and `year(...) = 2023` is evaluated *after* every line has been parsed
   (Filter node 2).
2. **Column pruning.** Parquet's `ReadSchema` contains only the 2 columns the query
   needs. The CSV reader still has to tokenise every field of every line, including
   the long `violations` text.
3. **Vectorised reading.** `Batched: true` means Parquet is decoded in columnar batches;
   the CSV is parsed row by row (`Batched: false`).

Even Q1, which has no filter and scans every year, is 4x faster: column pruning and
binary decoding alone account for that.

![Part 2.4 plans](screenshots/part2_4_plans.png)
![Part 2 summary — live run](screenshots/part2_run.png)

---

## 3. Lakehouse pipeline and Delta Lake (`src\part3_lakehouse.py`)

```
CSV (raw, 334 MB) ─► Parquet (105 MB, by year) ─► Bronze Delta (105 MB) ─► Silver Delta (125 MB)
                                                                     │            ├─► silver_violations (1 row / violation)
                                                                     │            ├─► quarantine_inspections + dq_results
                                                                     └────────────┴─► 6 Gold Delta tables
```

### 3.1 Bronze Delta table

Bronze is a raw copy of the Parquet data plus ingestion metadata, partitioned by year.
To be able to show APPEND later, the initial load contains only inspections before
2026-11-01:

```python
def to_bronze(df, batch):
    return (df.withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit(batch))
              .withColumn("_source_file", F.lit("Food_Inspections.csv")))

to_bronze(parquet.filter(F.col("inspection_date") < "2026-11-01"), "initial") \
    .write.format("delta").partitionBy("inspection_year").save(BRONZE)                   # v0
to_bronze(parquet.filter(F.col("inspection_date") >= "2026-11-01"), "late_2026_11_12") \
    .write.format("delta").mode("append").save(BRONZE)                                    # v1  APPEND
```

```
Bronze v0 (initial load, inspection_date < 2026-11-01): 318,493 rows
Bronze v1 after APPEND: 319,710 rows (+1,217)
```

**Schema evolution.** The source sends 5 corrected inspections with a new column,
`correction_reason`. Appending without `mergeSchema` is rejected; with it, the column
is added to the table:

```python
corrections = (to_bronze(fails_2025_first5, "corrections")
               .withColumn("results", F.lit("Pass w/ Conditions"))
               .withColumn("correction_reason", F.lit("re-inspection report attached late")))
try:
    corrections.write.format("delta").mode("append").save(BRONZE)                 # rejected
except Exception as e: print("append WITHOUT mergeSchema rejected ->", ...)
corrections.write.format("delta").mode("append").option("mergeSchema", "true").save(BRONZE)   # v2
```

```
append WITHOUT mergeSchema rejected -> AnalysisException [_LEGACY_ERROR_TEMP_DELTA_0007]
    A schema mismatch detected when writing to the Delta table (Table ID: 0cfdf7b6-...).
append WITH mergeSchema=true accepted; Bronze columns now end with:
    ['_ingest_ts', '_batch_id', '_source_file', 'correction_reason']
Bronze v2 rows: 319,715
Bronze v3 rows: 319,718        <- 3 labelled DQ test records, see 3.4
+----------------+------+
|       _batch_id| count|
+----------------+------+
|     corrections|     5|
|dq_test_injected|     3|
|         initial|318493|
| late_2026_11_12|  1217|
+----------------+------+
```

![Part 3.1 Bronze, APPEND, schema evolution](screenshots/part3_1_bronze_append_schema_evolution.png)

### 3.2 Silver: cleaning and transformation

Silver is built from **Bronze `versionAsOf 0`**, which is itself a time-travel read.
The cleaning logic lives in `clean_inspections()` in `src\common.py`, so the
incremental pipeline in Part 5 reuses exactly the same rules:

```python
def _clean_str(c):                       # trim, collapse whitespace, '' -> NULL
    s = F.regexp_replace(F.trim(F.col(c)), r"\s+", " ")
    return F.when(s == "", None).otherwise(s)

out = (out
  .withColumn("license_no", F.col("license_no").cast("double").cast("long"))
  .withColumn("license_no", F.when(F.col("license_no") > 0, F.col("license_no")))          # 0 -> NULL
  .withColumn("facility_type", F.coalesce(F.initcap(F.lower("facility_type")), F.lit("Unknown")))
  .withColumn("risk_level", F.regexp_extract("risk", r"Risk (\d)", 1).cast("int"))
  .withColumn("risk", F.when(F.col("risk").isNull(), "Unknown") ...)                        # NULL -> Unknown
  .withColumn("city", F.when((F.levenshtein(city_u, F.lit("CHICAGO")) <= 2) |
                             (city_u == "CHICAGOCHICAGO"), "CHICAGO").otherwise(city_u))     # typos
  .withColumn("zip", F.regexp_extract("zip", r"^(\d{5})", 1))
  .withColumn("violation_count", F.when(F.col("violations").isNull(), 0)
                                  .otherwise(F.size(F.split("violations", r" \| "))))
  .withColumn("outcome_group", F.when(F.col("results") == "Fail", "Fail")
                                .when(F.col("results").isin("Pass", "Pass w/ Conditions"), "Pass")
                                .otherwise("Other")))
row_hash = F.sha2(F.concat_ws("||", *business_columns), 256)   # change detection for MERGE

def dedupe_latest(df):                   # one row per inspection_id, latest ingest wins
    w = Window.partitionBy("inspection_id").orderBy(F.col("_ingest_ts").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
```

| problem | handling | evidence |
|---|---|---|
| missing values | empty strings become NULL; NULL facility type/risk become `Unknown`; licence `0` becomes NULL; missing coordinates/ZIP/licence are flagged in `dq_flags` | risk table below; DQ table in 3.4 |
| duplicates | exact duplicates and duplicate `inspection_id`s counted; dedupe keeps the latest `_ingest_ts` | `exact duplicates: 0`, `duplicate ids: 0` |
| data types | `license_no` string → long, `risk` → `risk_level` int + label, derived `inspection_year/month` | Silver schema |
| inconsistent records | case-normalised facility types (**529 → 474** distinct); city typos fixed (**92 → 84**); ZIP cut to 5 digits; names upper-cased | output below |
| violations text | parsed into `silver_violations` (number, description, comment) | sample below |

```
Silver is built from Bronze versionAsOf=0 -> 318,493 rows
rows in            : 318,493
exact duplicates   : 0
duplicate ids      : 0  (kept the latest ingested row)
valid -> silver    : 318,493
invalid -> quarantine: 0

--- Silver schema ---
root
 |-- inspection_id: integer        |-- inspection_date: date
 |-- dba_name: string              |-- inspection_year: integer
 |-- aka_name: string              |-- inspection_month: integer
 |-- license_no: long              |-- inspection_type: string
 |-- facility_type: string         |-- results: string
 |-- risk: string                  |-- outcome_group: string
 |-- risk_level: integer           |-- violations: string
 |-- address: string               |-- violation_count: integer
 |-- city: string                  |-- latitude: double
 |-- state: string                 |-- longitude: double
 |-- zip: string                   |-- dq_flags: array<string>
                                   |-- row_hash: string

risk values:                                results values:
+---------------+----------+------+        +--------------------+-------------+------+
|           risk|risk_level| count|        |             results|outcome_group| count|
+---------------+----------+------+        +--------------------+-------------+------+
|            All|      NULL|    85|        |                Pass|         Pass|164890|
|  Risk 1 (High)|         1|237271|        |                Fail|         Fail| 61315|
|Risk 2 (Medium)|         2| 56417|        |  Pass w/ Conditions|         Pass| 47175|
|   Risk 3 (Low)|         3| 24633|        |     Out of Business|        Other| 26030|
|        Unknown|      NULL|    87|        |            No Entry|        Other| 14332|
+---------------+----------+------+        |           Not Ready|        Other|  4655|
                                           |Business Not Located|        Other|    96|
city: raw distinct vs silver distinct = 92 -> 84
facility_type: raw distinct vs silver distinct = 529 -> 474
```

**Violations parsing.** The `violations` field holds several violations separated by
`" | "`, each in the form `"<n>. <DESCRIPTION> - Comments: <text>"`. It is exploded
into one row per violation:

```python
v = silver.select("inspection_id", ..., F.posexplode(F.split("violations", r" \| "))
                  .alias("violation_pos", "violation_raw"))
v = (v.withColumn("violation_no", F.regexp_extract("violation_raw", r"^\s*(\d+)\.", 1).cast("int"))
      .withColumn("violation_desc", F.trim(F.regexp_extract("violation_raw",
                                  r"^\s*\d+\.\s*(.*?)(?:\s+-\s+Comments:|$)", 1)))
      .withColumn("violation_comment", F.trim(F.regexp_extract("violation_raw", r"Comments:\s*(.*)$", 1))))
```

```
+-------------+------------+-------------------------------------------------------+---------------------------------------------+
|inspection_id|violation_no|violation_desc                                         |comment                                      |
+-------------+------------+-------------------------------------------------------+---------------------------------------------+
|1956094      |31          |CLEAN MULTI-USE UTENSILS AND SINGLE SERVICE ARTICLES PR|OBSERVED SHEET PAN NOT INVERTED FOR STORAGE.I|
|1956094      |34          |FLOORS: CONSTRUCTED PER CODE, CLEANED, GOOD REPAIR, COV|OBSERVED FLOORS WITH PAPER AND REFUSE ON FLOO|
|1956108      |29          |PREVIOUS MINOR VIOLATION(S) CORRECTED 7-42-090         |PREVIOUS MINOR VIOLATION NOT CORRECTED VIOLAT|
```

After the MERGE in 3.5, `silver_violations` was rebuilt from the final Silver table:
**985,593 violation rows**.

![Part 3.2 Silver](screenshots/part3_2_silver_cleaning.png)
![Part 3.2 standardisation and violations](screenshots/part3_2b_silver_standardisation_violations.png)

### 3.3 Gold tables

Six Gold Delta tables are computed from the final Silver table with Spark SQL. Example:

```sql
-- gold/monthly_kpis
SELECT inspection_year, inspection_month, COUNT(*) AS inspections,
       SUM(CASE WHEN results='Pass' THEN 1 ELSE 0 END) AS pass,
       SUM(CASE WHEN results='Pass w/ Conditions' THEN 1 ELSE 0 END) AS pass_w_conditions,
       SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS fail,
       ROUND(SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) * 100.0 /
             NULLIF(SUM(CASE WHEN outcome_group IN ('Pass','Fail') THEN 1 ELSE 0 END),0), 2) AS fail_rate_pct,
       ROUND(AVG(violation_count), 2) AS avg_violations
FROM silver GROUP BY inspection_year, inspection_month
```

```
gold/monthly_kpis             rows=    204      gold/outcomes_by_zip          rows=    141
gold/outcomes_by_risk         rows=     33      gold/violation_frequency      rows=    110  (split by code era)
gold/outcomes_by_facility     rows=    474      gold/establishment_scorecard  rows= 49,468  (per licence)

--- gold/monthly_kpis (latest months) ---
|inspection_year|inspection_month|inspections|pass|pass_w_conditions|fail|fail_rate_pct|avg_violations|
|           2026|              12|        268| 112|               30|  60|        29.70|          2.49|
|           2026|              11|        949| 537|               82| 165|        21.05|          2.36|
|           2026|              10|       1127| 627|              110| 234|        24.10|          2.56|
|           2026|               9|       1329| 727|              155| 274|        23.70|          2.56|
```

![Part 3.3 Gold](screenshots/part3_3_gold.png)

### 3.4 Data quality checks, invalid records kept for review

Every row gets two arrays of failed rules:

```python
# hard rules -> row goes to quarantine_inspections
F.array_compact(F.array(
    F.when(F.col("inspection_id").isNull(),               F.lit("inspection_id_null")),
    F.when(F.col("inspection_date").isNull(),             F.lit("inspection_date_null")),
    F.when(F.col("inspection_date") < "2010-01-01",       F.lit("inspection_date_too_old")),
    F.when(F.col("inspection_date") > F.current_date(),   F.lit("inspection_date_in_future")),
    F.when(~F.col("results").isin(VALID_RESULTS),         F.lit("results_invalid")),
    F.when(F.col("dba_name").isNull(),                    F.lit("dba_name_null"))))      # -> dq_errors
# soft rules -> row stays in Silver, rule name kept in dq_flags
#   missing_geo, geo_out_of_bounds (outside 41.60-42.10 N / -87.95..-87.50 E), missing_zip,
#   missing_license, non_chicago_city, missing_risk                                           # -> dq_flags

valid   = deduped.filter(F.size("dq_errors") == 0)   # -> Silver
invalid = deduped.filter(F.size("dq_errors") > 0)    # -> quarantine_inspections (with dq_errors)
```

The rule counts of each run are stored in the Delta table `dq_results`
(scope, rule, severity, failed_rows, checked_rows, failed_pct, action, run_ts).

**Full load (Bronze v0, 318,493 rows):**

```
+-------------------------+--------+-----------+------------+----------+-------------------------+
|rule                     |severity|failed_rows|checked_rows|failed_pct|action                   |
+-------------------------+--------+-----------+------------+----------+-------------------------+
|inspection_date_in_future|error   |0          |318493      |0.0       |quarantined              |
|inspection_id_null       |error   |0          |318493      |0.0       |quarantined              |
|results_invalid          |error   |0          |318493      |0.0       |quarantined              |
|inspection_date_null     |error   |0          |318493      |0.0       |quarantined              |
|dba_name_null            |error   |0          |318493      |0.0       |quarantined              |
|inspection_date_too_old  |error   |0          |318493      |0.0       |quarantined              |
|missing_geo              |warning |13898      |318493      |4.364     |kept, flagged in dq_flags|
|missing_license          |warning |861        |318493      |0.27      |kept, flagged in dq_flags|
|non_chicago_city         |warning |290        |318493      |0.091     |kept, flagged in dq_flags|
|missing_risk             |warning |87         |318493      |0.027     |kept, flagged in dq_flags|
|missing_zip              |warning |42         |318493      |0.013     |kept, flagged in dq_flags|
|geo_out_of_bounds        |warning |24         |318493      |0.008     |kept, flagged in dq_flags|
+-------------------------+--------+-----------+------------+----------+-------------------------+
```

The real export breaks **no** hard rule. The quality issues it does have are missing
values: 4.4% of rows have no coordinates, and some have no licence or ZIP. These rows
are kept, because they're still valid inspections, and the flag lets analyses that
need geography exclude them.

Since the real data never reached the quarantine path, it was tested on purpose:
**3 deliberately broken test records**, clearly labelled `_batch_id = dq_test_injected`
and with IDs offset by +900,000,000, were appended to Bronze (v3). They went through
the same checks during the incremental load (3.5b):

```
--- DQ review: quarantine table (invalid rows kept for review) ---
+-------------+----------------+-----------------------+---------------+---------+--------------------------------+
|inspection_id|_batch_id       |dba_name               |inspection_date|results  |dq_errors                       |
+-------------+----------------+-----------------------+---------------+---------+--------------------------------+
|902629233    |dq_test_injected|THE L STATION          |NULL           |Pass     |[inspection_date_null]          |
|902629234    |dq_test_injected|THE L STATION CHOPHOUSE|2031-01-01     |Not Ready|[inspection_date_in_future]     |
|902629239    |dq_test_injected|NULL                   |2026-01-05     |PASSED???|[results_invalid, dba_name_null]|
+-------------+----------------+-----------------------+---------------+---------+--------------------------------+
--- DQ review: dq_results for the incremental batch (error rules) ---
|inspection_id_null       |0|1225|0.0  |quarantined|
|inspection_date_null     |1|1225|0.082|quarantined|
|inspection_date_too_old  |0|1225|0.0  |quarantined|
|inspection_date_in_future|1|1225|0.082|quarantined|
|results_invalid          |1|1225|0.082|quarantined|
|dba_name_null            |1|1225|0.082|quarantined|
test ids present in silver: 0
```

All 3 were caught, each with the exact rule it broke, and kept in the quarantine table
for review. None reached Silver.

![Part 3.4 data quality](screenshots/part3_4_data_quality.png)

### 3.5 Delta Lake operations

**Constraints / validation rules on Silver**

```python
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT inspection_id_not_null CHECK (inspection_id IS NOT NULL)")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT valid_inspection_date CHECK (inspection_date >= '2010-01-01')")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT valid_results CHECK (results IN ('Pass', ... ))")
bad_row = silver.limit(1).withColumn("inspection_id", F.lit(-1)) \
                         .withColumn("inspection_date", F.to_date(F.lit("1999-05-01")))
bad_row.write.format("delta").mode("append").save(SILVER)        # must fail
```

```
|delta.constraints.inspection_id_not_null|inspection_id IS NOT NULL      |
|delta.constraints.valid_inspection_date |inspection_date >= '2010-01-01'|
|delta.constraints.valid_results         |results IN ( 'Pass' , 'Pass w/ Conditions' , 'Fail' , ... )|

insert of inspection_date=1999-05-01 REJECTED by Delta ->
  org.apache.spark.sql.delta.schema.DeltaInvariantViolationException: [DELTA_VIOLATE_CONSTRAINT_WITH_VALUES]
  CHECK constraint valid_inspection_date (inspection_date >= '2010-01-01') violated by row with values: ...
```

The write is refused as a whole, so the table can't contain such a row. Delta OSS 3.2
doesn't support `ALTER COLUMN … SET NOT NULL` on an existing nullable column (it
raised `Cannot change nullable column to non-nullable`), so NOT NULL is enforced with
a CHECK constraint instead.

![Part 3.5a constraints](screenshots/part3_5a_constraints.png)

**MERGE (upsert) with schema evolution.** The new Bronze rows (late batch +
corrections + test rows) are cleaned and DQ-split. The valid rows are merged into
Silver on the business key. A matched row is rewritten only when its content hash
changed, so unchanged rows are skipped:

```python
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
(DeltaTable.forPath(spark, SILVER).alias("t")
 .merge(upd.alias("s"), "t.inspection_id = s.inspection_id")
 .whenMatchedUpdateAll(condition="t.row_hash <> s.row_hash")
 .whenNotMatchedInsertAll()
 .execute())
```

```
incoming rows: 1,225   valid -> MERGE: 1,222   invalid -> quarantine: 3
{'numSourceRows': '1222', 'numTargetRowsInserted': '1217', 'numTargetRowsUpdated': '5',
 'numTargetRowsMatchedUpdated': '5', 'numOutputRows': '8579'}
Silver columns now include correction_reason: True
```

The 1,217 late inspections were inserted and the 5 corrections updated their existing
rows. With `autoMerge`, Silver also gained the new `correction_reason` column, which
is schema evolution through MERGE.

![Part 3.5b MERGE and quarantine](screenshots/part3_5b_merge_quarantine.png)

**Time travel**

```python
v0 = spark.read.format("delta").option("versionAsOf", 0).load(SILVER)
spark.sql(f"SELECT COUNT(*) FROM delta.`{SILVER}` VERSION AS OF 0 WHERE inspection_date >= '2026-11-01'")
```

```
Silver versionAsOf 0 : 318,493 rows
Silver version 4    : 319,710 rows
inspection 2609906 at v0:   |2609906|ORIGINAL PANCAKE HOUSE|Fail              |
inspection 2609906 now:     |2609906|ORIGINAL PANCAKE HOUSE|Pass w/ Conditions|re-inspection report attached late|
rows_in_nov_dec_2026 (VERSION AS OF 0) = 0
```

![Part 3.5c time travel](screenshots/part3_5c_time_travel.png)

**Table history** (`DeltaTable.history()` = `DESCRIBE HISTORY`):

```
--- DESCRIBE HISTORY bronze_inspections ---
|version|timestamp              |operation|parameters                                         |metrics                                        |
|      3|2026-12-11 23:13:05.366|WRITE    |{"mode":"Append","partitionBy":"[]"}               |{"numFiles":"3","numOutputRows":"3",...}       |
|      2|2026-12-11 23:13:01.027|WRITE    |{"mode":"Append","partitionBy":"[]"}               |{"numFiles":"1","numOutputRows":"5",...}       |
|      1|2026-12-11 23:12:57.294|WRITE    |{"mode":"Append","partitionBy":"[]"}               |{"numFiles":"1","numOutputRows":"1217",...}    |
|      0|2026-12-11 23:12:49.613|WRITE    |{"mode":"ErrorIfExists","partitionBy":"[\"inspection_year\"]"}|{"numFiles":"17","numOutputRows":"318493",...}|

--- DESCRIBE HISTORY silver_inspections ---
|      4|2026-12-11 23:15:21.495|MERGE         |{"predicate":"[\"(inspection_id#20468 = inspection_id#17803)\"]",...|{"numTargetRowsCopied":"7357","numTargetRowsDeleted":"0",...|
|      3|2026-12-11 23:15:06.252|ADD CONSTRAINT|{"name":"valid_results","expr":"results IN ( 'Pass' , ...         |{}|
|      2|2026-12-11 23:15:04.011|ADD CONSTRAINT|{"name":"valid_inspection_date","expr":"inspection_date >= '2010-01...|{}|
|      1|2026-12-11 23:15:01.691|ADD CONSTRAINT|{"name":"inspection_id_not_null","expr":"inspection_id IS NOT NULL"}|{}|
|      0|2026-12-11 23:14:04.114|WRITE         |{"mode":"ErrorIfExists","partitionBy":"[\"inspection_year\"]"}      |{"numFiles":"85","numOutputRows":"318493",...}|
```

The history records every operation with its parameters and metrics: the three
appends of Bronze, the three constraints, and the MERGE. `numTargetRowsCopied = 7357`
shows that the MERGE rewrote only the files containing matched rows, not the whole table.

![Part 3.5d history](screenshots/part3_5d_history.png)

**Storage across the pipeline**

```
CSV 334.19 MB -> Parquet 104.95 MB -> Bronze 105.08 MB -> Silver 124.63 MB
  silver_violations 147.24 MB (two versions on disk: v0 and the rebuilt v1, kept for time travel)
  quarantine 0.02 MB, dq_results 0.03 MB, gold 1.15 MB in total
```

Bronze is about the size of the Parquet copy, since it is the same data plus 3 small
metadata columns. Silver is about 19% larger because it adds derived columns, the
64-character `row_hash` and the `dq_flags` array, and is written as 85 files
(partition × task). Delta keeps old data files until `VACUUM`, which is why
`silver_violations` shows the space of two versions.

![Part 3 summary — live run](screenshots/part3_run.png)

---

## 4. Analysis and KPIs (`src\part4_analysis.py`)

"Conclusive" inspections are those with result Pass, Pass w/ Conditions or Fail
(**274,366**). Out of Business, No Entry and Not Ready are excluded from the rates,
because no assessment was made.

### 4.1 KPIs

```python
k = conclusive.agg(F.count("*").alias("conclusive"),
                   F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fails"),
                   F.sum(F.when(F.col("results") == "Pass", 1).otherwise(0)).alias("clean_pass"),
                   F.avg("violation_count"), F.avg(F.when(F.col("results") == "Fail", F.col("violation_count"))))
# K6: next inspection of the same licence after a failure (window function)
w = Window.partitionBy("license_no").orderBy("inspection_date", "inspection_id")
nxt = (conclusive.withColumn("next_date", F.lead("inspection_date").over(w))
                 .withColumn("next_outcome", F.lead("outcome_group").over(w))
                 .filter((F.col("results") == "Fail") & F.col("next_date").isNotNull())
                 .withColumn("days_to_next", F.datediff("next_date", "inspection_date")))
```

| KPI | definition | value |
|---|---|---|
| K1 Fail rate | Fail / conclusive | **22.43 %** |
| K2 Clean pass rate | Pass (no conditions) / conclusive | **60.34 %** |
| K3 Violations per inspection | avg `violation_count`, conclusive / failed only | **3.57 / 5.74** |
| K4 Re-inspection pass rate | share of `*Re-inspection` types that pass | **90.23 %** |
| K5 Repeat-failure rate | licences with ≥ 2 fails / all licences | **26.74 %** |
| K6 Recovery after a failure | median days to the next inspection / share of those that pass | **7 days / 88.28 %** |

![Part 4.1 KPIs](screenshots/part4_1_kpis.png)

### 4.2 Inspection outcomes by time, risk, facility type and location

**By year**

```
|year| pass|pass_w_cond|fail|fail_rate_pct|cond_rate_pct|
|2010|11454|       1425|4503|        25.91|         8.20|
|2013|11964|       1755|3349|        19.62|        10.28|
|2017|12239|       2139|4121|        22.28|        11.56|
|2018| 6371|       5160|3318|        22.35|        34.75|
|2019| 4568|       7941|3612|        22.41|        49.26|
|2020| 5736|       3929|2935|        23.29|        31.18|
|2022| 8229|       2503|3554|        24.88|        17.52|
|2025|10388|       2286|3386|        21.08|        14.23|
|2026| 8333|       1861|2785|        21.46|        14.34|      (all 17 years in logs\part4.log)
```

![Outcomes by year](results/charts/01_outcomes_by_year.png)

**By risk category**

```
|risk           |inspections|pass_pct|cond_pct|fail_pct|avg_violations|
|Risk 1 (High)  |208754     |60.54   |17.62   |21.84   |3.73          |
|Risk 2 (Medium)|47781      |59.90   |17.59   |22.51   |3.31          |
|Risk 3 (Low)   |17789      |59.17   |11.80   |29.04   |2.5           |
```

![Outcomes by risk](results/charts/05_outcomes_by_risk.png)

![Part 4.2 by year and risk](screenshots/part4_2a_outcomes_by_year_risk.png)

**By facility type** (the 12 most inspected types)

```
|facility_type                  |inspections|fail_pct|avg_violations|
|Restaurant                     |186458     |21.70   |3.8           |
|Grocery Store                  |33024      |26.09   |3.76          |
|School                         |19348      |22.34   |2.7           |
|Children's Services Facility   |7405       |18.14   |2.28          |
|Bakery                         |3950       |24.61   |4.04          |
|Long Term Care                 |2318       |24.63   |3.69          |
|Mobile Food Preparer           |1199       |27.69   |2.1           |
|Liquor                         |1177       |36.79   |2.51          |
|Hospital                       |951        |16.40   |2.62          |
```

![Fail rate by facility](results/charts/02_fail_rate_by_facility.png)

**By location (ZIP, ≥ 1,000 inspections) and by inspection type**

```
highest fail rate            lowest fail rate                 |inspection_type         |inspections|fail_pct|
|60619| 5384|29.72|          |60666| 3884|12.49|              |Canvass                 |133398     |22.63   |
|60628| 4908|28.36|          |60606| 4288|14.18|              |License                 |37556      |33.89   |
|60620| 5218|28.25|          |60638| 3801|14.55|              |Canvass Re-inspection   |35156      |8.78    |
|60651| 3824|28.19|          |60601| 4647|15.09|              |Complaint               |28703      |35.23   |
|60636| 3115|27.87|          |60604| 1681|15.47|              |License Re-inspection   |12816      |10.80   |
                                                              |Complaint Re-inspection |12641      |11.53   |
```

![Part 4.2 by facility and ZIP](screenshots/part4_2b_outcomes_by_facility_zip.png)

### 4.3 Common violations and failure patterns

Chicago switched to a new violation numbering on **1 July 2018**, so a code number
means different things before and after that date. Violations are therefore analysed
on the current code set only (inspections from 2018-07-01). The *lift* compares how
often a violation appears in failed inspections versus passed ones:

```python
top = spark.sql(f"""
  SELECT violation_no, FIRST(violation_desc) AS description,
         COUNT(DISTINCT inspection_id) AS inspections_cited,
         ROUND(100.0*COUNT(DISTINCT CASE WHEN results='Fail'  THEN inspection_id END)/{n_fail},2) AS pct_of_fails,
         ROUND(100.0*COUNT(DISTINCT CASE WHEN results<>'Fail' THEN inspection_id END)/{n_pass},2) AS pct_of_passes
  FROM viol_new GROUP BY violation_no""").withColumn("fail_lift", F.col("pct_of_fails") / F.col("pct_of_passes"))
```

```
--- Top 10 most cited violations ---
|violation_no|description                                                 |inspections_cited|pct_of_fails|pct_of_passes|
|55          |PHYSICAL FACILITIES INSTALLED, MAINTAINED & CLEAN           |54093            |53.66       |41.06        |
|47          |FOOD & NON-FOOD CONTACT SURFACES CLEANABLE, PROPERLY DESIGNE|28901            |29.57       |21.67        |
|49          |NON-FOOD/FOOD CONTACT SURFACES CLEAN                        |27087            |30.61       |19.46        |
|51          |PLUMBING INSTALLED; PROPER BACKFLOW DEVICES                 |24772            |26.66       |18.19        |
|10          |ADEQUATE HANDWASHING SINKS PROPERLY SUPPLIED AND ACCESSIBLE |21967            |36.58       |12.32        |
|56          |ADEQUATE VENTILATION & LIGHTING; DESIGNATED AREAS USED      |19718            |21.10       |14.51        |
|38          |INSECTS, RODENTS, & ANIMALS NOT PRESENT                     |19378            |45.78       |6.89         |
|58          |ALLERGEN TRAINING AS REQUIRED                               |19000            |18.52       |14.52        |
|5           |PROCEDURES FOR RESPONDING TO VOMITING AND DIARRHEAL EVENTS  |18755            |22.75       |13.02        |
|3           |MANAGEMENT, FOOD EMPLOYEE AND CONDITIONAL EMPLOYEE; KNOWLEDG|16817            |20.60       |11.61        |

--- Violations most over-represented in FAILED inspections (lift, cited >= 500 times) ---
|59          |PREVIOUS PRIORITY FOUNDATION VIOLATION CORRECTED            |5.46        |0.19         |28.74    |
|50          |HOT & COLD WATER AVAILABLE; ADEQUATE PRESSURE               |3.99        |0.31         |12.87    |
|60          |PREVIOUS CORE VIOLATION CORRECTED                           |16.00       |1.56         |10.26    |
|48          |WAREWASHING FACILITIES: INSTALLED, MAINTAINED & USED; TEST S|18.50       |2.74         |6.75     |
|38          |INSECTS, RODENTS, & ANIMALS NOT PRESENT                     |45.78       |6.89         |6.64     |
|54          |GARBAGE & REFUSE PROPERLY DISPOSED; FACILITIES MAINTAINED   |12.10       |2.31         |5.24     |

--- Violations per inspection vs outcome (since Jul 2018) ---
|results           |inspections|avg_violations|median_violations|
|Fail              |28001      |6.67          |6                |
|Pass w/ Conditions|30775      |5.18          |5                |
|Pass              |64370      |2.09          |2                |

--- Fail rate by month of year (2010-2025) ---
month  1: 22.42  2: 22.58  3: 22.07  4: 22.44  5: 22.03  6: 22.77
month  7: 23.30  8: 24.09  9: 23.39 10: 22.78 11: 21.42 12: 19.90
```

![Top violations](results/charts/03_top_violations.png)
![Fail rate by month](results/charts/04_fail_rate_by_month.png)

![Part 4.3 top violations](screenshots/part4_3a_top_violations.png)
![Part 4.3 patterns](screenshots/part4_3b_violation_patterns.png)

### 4.4 Findings (each backed by the outputs above)

1. **The fail rate is stable, but "Pass w/ Conditions" surged with the July 2018 code change.**
   The fail rate averages 22.1% in 2010–2017 and 23.1% in 2019–2025. The share of
   *Pass w/ Conditions* rose from an average of 10.7% (2010–2017) to 34.8% in 2018 and
   **49.3% in 2019**, then fell back to 14.2% in 2025 (by-year table, chart 01). The
   new rules mainly moved inspections from *Pass* to *Pass w/ Conditions*: Pass fell
   from 12,239 (2017) to 4,568 (2019). They did not create more failures.
2. **Pests and uncorrected earlier violations separate fails from passes.** Violation
   #38 (insects, rodents, animals) appears in **45.8% of failed** but only 6.9% of
   passed inspections. #59/#60 ("previous violation corrected" cited because it was
   *not* corrected) are 10–29x over-represented in fails. The most common violation,
   #55 physical facilities, barely separates them (53.7% vs 41.1%). (Violation tables, chart 03.)
3. **Low-risk establishments fail more often.** Risk 3 (Low) has a 29.0% fail rate
   versus 21.8% for Risk 1 (High), even though high-risk places get more violations
   per visit (3.73 vs 2.50). (Risk table, chart 05.)
4. **Failures are fixed quickly.** The next inspection after a failure comes after a
   median of **7 days**, and 88.3% of those visits pass. Re-inspections overall pass
   90.2% of the time, and their fail rate (8.8–11.5%) is far below that of complaint
   (35.2%) and licence (33.9%) inspections. (KPIs K4, K6; inspection-type table.)
5. **Where and what matters.** Among ZIP codes with at least 1,000 inspections the fail
   rate ranges from 12.5% (60666, O'Hare airport) to 29.7% (60619). Liquor stores
   (36.8%) and grocery stores (26.1%) fail more than restaurants (21.7%). Failures are
   slightly more frequent in summer (August 24.1%) and least frequent in December
   (19.9%). (ZIP and facility tables, charts 02 and 04.)

![Part 4.4 findings](screenshots/part4_4_findings.png)

---

## 5. Incremental processing and optimization (`src\part5_incremental_optimize.py`)

### 5.1 Date-based batches: initial load, then incremental loads

| batch | date range |
|---|---|
| B1 (initial load) | 2010-01-01 → 2022-12-31 |
| B2 | 2023 |
| B3 | 2024 |
| B4 | 2025-01-01 → 2026-12-31 |

Each batch is processed with an **idempotent** pattern at both layers:

```python
def process_batch(batch_id, start, end, run_label):
    src = (source.filter(F.col("inspection_date").between(start, end))
           .withColumn("_batch_id", F.lit(batch_id)).withColumn("_ingest_ts", F.current_timestamp()))
    # bronze: replace exactly this batch -> a rerun overwrites instead of appending again
    if DeltaTable.isDeltaTable(spark, INC_BRONZE):
        src.write.format("delta").mode("overwrite") \
           .option("replaceWhere", f"_batch_id = '{batch_id}'").save(INC_BRONZE)
    else:
        src.write.format("delta").partitionBy("_batch_id").save(INC_BRONZE)
    # silver: MERGE on the business key, update only if the content changed
    clean = dedupe_latest(clean_inspections(src)).filter(F.size("dq_errors") == 0).select(*SILVER_COLUMNS)
    if not DeltaTable.isDeltaTable(spark, INC_SILVER):
        clean.write.format("delta").partitionBy("inspection_year").save(INC_SILVER)       # initial load
    else:
        (DeltaTable.forPath(spark, INC_SILVER).alias("t")
         .merge(clean.alias("s"), "t.inspection_id = s.inspection_id")
         .whenMatchedUpdateAll(condition="t.row_hash <> s.row_hash")
         .whenNotMatchedInsertAll().execute())
    # ... append one row to the inc_batch_log Delta table
```

### 5.2 Re-running a batch creates no duplicates

```
B1_2010_2022   run 1  source=247,654  initial load inserted=247,654 updated=0 bronze_total=247,654 silver_total=247,654 distinct_ids=247,654
B2_2023        run 1  source= 18,261  merge        inserted= 18,261 updated=0 bronze_total=265,915 silver_total=265,915 distinct_ids=265,915
B3_2024        run 1  source= 19,228  merge        inserted= 19,228 updated=0 bronze_total=285,143 silver_total=285,143 distinct_ids=285,143
B4_2025_2026   run 1  source= 34,567  merge        inserted= 34,567 updated=0 bronze_total=319,710 silver_total=319,710 distinct_ids=319,710
B3_2024        RERUN  source= 19,228  merge        inserted=      0 updated=0 bronze_total=319,710 silver_total=319,710 distinct_ids=319,710
silver rows before rerun=319,710  after rerun=319,710  duplicate inspection_ids=0  -> idempotent: True
check: incremental silver (319,710) vs full-load silver from part 3 (319,710)
```

Re-running B3 inserted **0** rows and updated **0**. Bronze stayed at 319,710
(`replaceWhere` replaced the batch instead of appending it again), and Silver has
**0 duplicate IDs**. The incremental result equals the full load from Part 3. Every
run, including the re-run, is logged in the `inc_batch_log` Delta table.

![Part 5.1/5.2 incremental and re-run](screenshots/part5_1_2_incremental_rerun.png)

### 5.3 Optimization techniques, before vs after

| technique | before (s) | after (s) | speed-up |
|---|---|---|---|
| O1 partition pruning | 0.176 | 0.144 | 1.2x |
| O2 caching (4-query session) | 2.508 | 0.526 | **4.8x** |
| O3 broadcast join | 1.032 | 0.786 | 1.3x |
| O4 Delta OPTIMIZE (file compaction) | 0.439 | 0.374 | 1.2x |

**O1 Partition pruning.** The same query (2025 inspections per facility type, filter
`inspection_year = 2025`) runs against an unpartitioned Parquet copy (4 files) and the
year-partitioned copy (17 files):

```
unpartitioned parquet (4 files)              best of 3: 0.176s
partitioned by year (1 of 17 files read)     best of 3: 0.144s   speed-up 1.2x
BEFORE: Location: InMemoryFileIndex [.../parquet/unpartitioned]
        PushedFilters: [IsNotNull(inspection_year), EqualTo(inspection_year,2025)]
        ReadSchema: struct<facility_type:string,results:string,inspection_year:int>
        (2) Filter  Condition : (isnotnull(inspection_year) AND (inspection_year = 2025))
AFTER:  Location: InMemoryFileIndex [.../parquet/snappy]
        PartitionFilters: [isnotnull(inspection_year#25779), (inspection_year#25779 = 2025)]
        ReadSchema: struct<facility_type:string,results:string>          (no Filter node)
```

Without partitions, the predicate can only be *pushed* into the Parquet reader. All
files are opened, row-group statistics skip some data, and a `Filter` node remains.
With partitions, the predicate becomes a `PartitionFilter` resolved from directory
names before any file is read: only 1 of 17 files is scanned and the `Filter` node
disappears. The gain is small here because each year is only about 6 MB, so file
opening dominates. It grows with the data volume.

![O1 partition pruning](screenshots/part5_3a_partition_pruning.png)

**O2 Caching.** A typical analysis session runs 4 aggregations (by year, risk,
facility type, ZIP) on the same filtered Silver DataFrame:

```python
_, t_nc, _ = timed(lambda: analysis_session(base))                 # reads Delta every time
cached = base.select("inspection_year", "results", "risk", "violation_count", "facility_type", "zip").cache()
cached.count()                                                     # materialise once
_, t_c, _ = timed(lambda: analysis_session(cached))
```

```
4-query session WITHOUT cache  best of 3: 2.508s
cache fill (one-off)                    : 0.931s
4-query session WITH cache     best of 3: 0.526s   speed-up 4.8x
BEFORE: Location: PreparedDeltaFileIndex [.../silver_inspections]  PushedFilters: [In(outcome_group, [Fail,Pass])]
AFTER:  +- InMemoryTableScan (1)
        +- InMemoryRelation (2)        <- the Delta scan now runs only once, when the cache is filled
```

The plan swaps the file scan for an `InMemoryTableScan` over the cached columns. Even
including the one-off fill cost (0.93 s), the session takes 1.46 s instead of 2.51 s,
and every further query benefits too. Caching pays off when a DataFrame is reused
several times and fits in memory.

![O2 caching](screenshots/part5_3b_caching.png)

**O3 Broadcast join.** The 968,398 violations (post-2018 codes) are joined with a
64-row dimension of violation codes, with code groups 01–14 / 15–29 / 30+:

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1"); spark.conf.set("spark.sql.adaptive.enabled", "false")
join_q = lambda d: viol.join(d, "violation_no").groupBy("category", "outcome_group").count()
timed(lambda: join_q(dim).collect())              # BEFORE: sort-merge join
timed(lambda: join_q(F.broadcast(dim)).collect()) # AFTER: broadcast hint
```

```
sort-merge join (broadcast disabled) best of 3: 1.032s
broadcast hash join (hint)           best of 3: 0.786s   speed-up 1.3x

BEFORE                                            AFTER
* SortMergeJoin Inner (12)                        * BroadcastHashJoin Inner BuildRight (9)
:- * Sort (6)                                     :- * Project (4)
:  +- Exchange (5) hashpartitioning(violation_no) :  +- * Filter (3) +- Scan parquet (1)   <- no shuffle, no sort
:     +- ... Scan parquet (1)                     +- BroadcastExchange (8)
+- * Sort (11)                                       +- ... Scan ExistingRDD (5)   (64 rows sent to every task)
   +- Exchange (10) hashpartitioning(violation_no)
      +- ... Scan ExistingRDD (7)
```

A sort-merge join must shuffle (`Exchange`) and sort **both** sides by `violation_no`,
which means moving and sorting about 1 million rows. With the broadcast hint, the
64-row table is sent once to every task (`BroadcastExchange`) and the large side is
joined in place: one shuffle and two sorts fewer. Normally Spark does this
automatically for tables under `autoBroadcastJoinThreshold` (10 MB), which is why the
baseline had to switch it off.

![O3 broadcast join](screenshots/part5_3c_broadcast_join.png)
![O3 SortMergeJoin plan](screenshots/part5_4_explain_O3_smj.png)
![O3 BroadcastHashJoin plan](screenshots/part5_4_explain_O3_bhj.png)

**O4 File compaction with Delta OPTIMIZE.** The incremental MERGEs left the
incremental Silver table with many small files:

```
files before OPTIMIZE: 70   removed=65 added=13   files after OPTIMIZE+VACUUM: 17
query on 2023+ before: 0.439s   after: 0.374s   speed-up 1.2x
```

`OPTIMIZE` removed 65 small files and wrote 13 compacted ones in their place.
`VACUUM RETAIN 0 HOURS`, run for the demo only, then deleted the replaced files from
disk, leaving 17 files (one per year partition). Queries now open fewer files and read
fewer footers.

![O4 OPTIMIZE](screenshots/part5_3d_optimize.png)

### 5.4 Why some speed-ups are small

The dataset is small for Spark: one year is about 6 MB, and the runs use local mode
with 4 cores on a warm OS cache. Partition pruning and compaction mostly save
file-open and metadata overhead, and the broadcast join saves one shuffle of about
1 M narrow rows. Their benefit scales with data size, because scanned bytes and
shuffle volume grow while the broadcast side stays small. Caching gave the largest
gain, because it removed repeated Delta scans and decoding work across 4 queries.

![Part 5 summary — live run](screenshots/part5_run.png)

---

## 6. Submission

* Repository content: `src\` (code), `run_part.ps1` / `run_all.ps1` (run scripts),
  `README.md` (run instructions), this report, `logs\` (complete outputs),
  `results\` (metrics JSON and charts), `screenshots\`.
* `.gitignore` excludes the downloaded dataset (`data/`, `*.csv`) and all generated
  Parquet/Delta data.

### Problems met and how they were handled

| problem | resolution |
|---|---|
| v3 export link aborted after 154,101 rows (server "Internal error") | used the classic export endpoint, which returned the complete 319,710 rows |
| HDFS namenode can't load its fsimage | Spark in local mode inside `spark-master` on the container filesystem; HDFS not modified |
| Docker VM rebooted during jobs (Windows at its commit limit, 26.0/26.7 GB) | stopped unrelated containers during the runs, freed RAM, driver memory 2 GB |
| Q3 first returned different rows on CSV and Parquet | tied counts under `LIMIT 10`; deterministic tie-breakers (`ORDER BY fails DESC, ym, zip`) fixed it |
| `SET NOT NULL` unsupported on an existing Delta column | NOT NULL enforced as a CHECK constraint |
| real data never breaks a hard DQ rule | 3 labelled test records injected to prove the quarantine path |

## Appendix — screenshot index

| part | screenshots (`screenshots\`) |
|---|---|
| setup | `00_free_memory`, `01_setup_copy_dataset`, `99_restart_containers` |
| 2 | `part2_run`, `part2_1_schema_load`, `part2_2_parquet_codecs`, `part2_3_queries`, `part2_4_plans` |
| 3 | `part3_run`, `part3_1_bronze_append_schema_evolution`, `part3_2_silver_cleaning`, `part3_2b_silver_standardisation_violations`, `part3_3_gold`, `part3_4_data_quality`, `part3_5a_constraints`, `part3_5b_merge_quarantine`, `part3_5c_time_travel`, `part3_5d_history` |
| 4 | `part4_run`, `part4_1_kpis`, `part4_2a_outcomes_by_year_risk`, `part4_2b_outcomes_by_facility_zip`, `part4_3a_top_violations`, `part4_3b_violation_patterns`, `part4_4_findings` |
| 5 | `part5_run`, `part5_1_2_incremental_rerun`, `part5_3a_partition_pruning`, `part5_3b_caching`, `part5_3c_broadcast_join`, `part5_3d_optimize`, `part5_4_explain_O3_smj`, `part5_4_explain_O3_bhj` |
