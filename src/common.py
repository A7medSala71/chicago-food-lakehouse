"""Shared helpers for the Chicago Food Inspections lakehouse pipeline.

Every part script imports this module: it builds the Spark session (with Delta
Lake), holds the explicit CSV schema, the data paths, the Silver cleaning logic
and small timing / sizing / printing helpers.
"""
import json
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, DateType)

# ----------------------------------------------------------------------------
# Paths (inside the spark-master container; see run_part.ps1)
# ----------------------------------------------------------------------------
BASE = os.environ.get("LAKEHOUSE_BASE", "/opt/lakehouse")
RAW_CSV = f"{BASE}/data/raw/Food_Inspections.csv"
PARQUET = f"{BASE}/data/parquet"            # parquet/<codec>/ ...
DELTA = f"{BASE}/data/delta"                # delta/<layer>_<name>
OUT = f"{BASE}/out"                         # metrics json + charts

BRONZE = f"{DELTA}/bronze_inspections"
SILVER = f"{DELTA}/silver_inspections"
SILVER_VIOL = f"{DELTA}/silver_violations"
QUARANTINE = f"{DELTA}/quarantine_inspections"
DQ_RESULTS = f"{DELTA}/dq_results"
GOLD = f"{DELTA}/gold"                      # gold/<table>

# ----------------------------------------------------------------------------
# Explicit schema for the raw CSV (column order = file header order)
# ----------------------------------------------------------------------------
RAW_SCHEMA = StructType([
    StructField("inspection_id", IntegerType(), True),
    StructField("dba_name", StringType(), True),
    StructField("aka_name", StringType(), True),
    StructField("license_no", StringType(), True),
    StructField("facility_type", StringType(), True),
    StructField("risk", StringType(), True),
    StructField("address", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip", StringType(), True),
    StructField("inspection_date", DateType(), True),   # MM/dd/yyyy in file
    StructField("inspection_type", StringType(), True),
    StructField("results", StringType(), True),
    StructField("violations", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("location", StringType(), True),
])

VALID_RESULTS = ["Pass", "Pass w/ Conditions", "Fail", "Out of Business",
                 "No Entry", "Not Ready", "Business Not Located"]


def get_spark(app_name: str) -> SparkSession:
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.hadoop.fs.defaultFS", "file:///")
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    # FATAL: hide executor stack traces of the *expected* failures we provoke
    # (constraint violations); real failures still raise in Python.
    spark.sparkContext.setLogLevel("FATAL")
    return spark


def read_raw_csv(spark: SparkSession, path: str = RAW_CSV) -> DataFrame:
    """Read the raw CSV with the explicit schema (no inferSchema pass)."""
    return (spark.read
            .option("header", True)
            .option("dateFormat", "MM/dd/yyyy")
            .option("mode", "PERMISSIVE")
            .schema(RAW_SCHEMA)
            .csv(path))


# ----------------------------------------------------------------------------
# Printing / measuring helpers
# ----------------------------------------------------------------------------
def banner(title: str) -> None:
    line = "=" * 78
    print(f"\n{line}\n== {title}\n{line}", flush=True)


def sub(title: str) -> None:
    print(f"\n--- {title} ---", flush=True)


def show(df: DataFrame, n: int = 20, truncate=True) -> None:
    df.show(n, truncate=truncate)


def timed(fn, repeat: int = 3):
    """Run fn() `repeat` times, return (result_of_last_run, best_seconds, all_runs)."""
    runs, result = [], None
    for _ in range(repeat):
        t0 = time.perf_counter()
        result = fn()
        runs.append(time.perf_counter() - t0)
    return result, min(runs), runs


def dir_size(path: str) -> int:
    """Bytes on disk of a file or directory tree (data files only, no .crc)."""
    if os.path.isfile(path):
        return os.path.getsize(path)
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            if f.endswith(".crc"):
                continue
            total += os.path.getsize(os.path.join(root, f))
    return total


def count_files(path: str, suffix: str = ".parquet") -> int:
    n = 0
    for _root, _dirs, files in os.walk(path):
        n += sum(1 for f in files if f.endswith(suffix))
    return n


def mb(nbytes: int) -> str:
    return f"{nbytes / 1024 / 1024:,.2f} MB"


def save_metrics(name: str, data: dict) -> None:
    os.makedirs(OUT, exist_ok=True)
    data = dict(data, generated_at=datetime.utcnow().isoformat() + "Z")
    with open(f"{OUT}/{name}.json", "w") as fh:
        json.dump(data, fh, indent=2, default=str)
    print(f"[metrics saved -> {OUT}/{name}.json]")


def explain_str(df: DataFrame, mode: str = "formatted") -> str:
    """Return the text of df.explain(mode) instead of only printing it."""
    jvm_plan = df._jdf.queryExecution()
    if mode == "formatted":
        return jvm_plan.explainString(
            df.sparkSession._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
    return jvm_plan.toString()


# ----------------------------------------------------------------------------
# Silver cleaning (shared by part 3 full load and part 5 incremental loads)
# ----------------------------------------------------------------------------
def _clean_str(c):
    """trim, collapse inner whitespace, empty -> null"""
    s = F.regexp_replace(F.trim(F.col(c)), r"\s+", " ")
    return F.when(s == "", None).otherwise(s)


def clean_inspections(df: DataFrame) -> DataFrame:
    """Bronze -> Silver standardisation. Returns one row per input row with
    typed/cleaned columns, parsed violation count, dq flags and a row hash."""
    out = df
    for c in ["dba_name", "aka_name", "facility_type", "risk", "address", "city",
              "state", "zip", "inspection_type", "results", "violations", "license_no"]:
        out = out.withColumn(c, _clean_str(c))

    city_u = F.upper(F.col("city"))
    out = (out
           .withColumn("dba_name", F.upper("dba_name"))
           .withColumn("aka_name", F.upper("aka_name"))
           .withColumn("address", F.upper("address"))
           # license: numeric id, "0" means unknown
           .withColumn("license_no", F.col("license_no").cast("double").cast("long"))
           .withColumn("license_no", F.when(F.col("license_no") > 0, F.col("license_no")))
           # facility type: lower-case key so "Restaurant"/"RESTAURANT" collapse
           .withColumn("facility_type",
                       F.coalesce(F.initcap(F.lower("facility_type")), F.lit("Unknown")))
           # risk: split "Risk 1 (High)" into level + label, keep "All", null -> Unknown
           .withColumn("risk_level", F.regexp_extract("risk", r"Risk (\d)", 1).cast("int"))
           .withColumn("risk",
                       F.when(F.col("risk").isNull(), "Unknown")
                        .when(F.col("risk_level").isNotNull(),
                              F.concat(F.lit("Risk "), F.col("risk_level"), F.lit(" ("),
                                       F.regexp_extract("risk", r"\((\w+)\)", 1), F.lit(")")))
                        .otherwise(F.initcap("risk")))
           # city: fix common misspellings of Chicago
           .withColumn("city",
                       F.when((F.levenshtein(city_u, F.lit("CHICAGO")) <= 2) |
                              (city_u == "CHICAGOCHICAGO"), "CHICAGO").otherwise(city_u))
           .withColumn("state", F.upper("state"))
           .withColumn("zip", F.regexp_extract("zip", r"^(\d{5})", 1))
           .withColumn("zip", F.when(F.col("zip") == "", None).otherwise(F.col("zip")))
           .withColumn("inspection_type", F.initcap(F.lower("inspection_type")))
           .withColumn("results", F.coalesce(F.col("results"), F.lit("Unknown")))
           .withColumn("inspection_year", F.year("inspection_date"))
           .withColumn("inspection_month", F.month("inspection_date"))
           # violations: " | " separated list, count them
           .withColumn("violation_count",
                       F.when(F.col("violations").isNull(), F.lit(0))
                        .otherwise(F.size(F.split("violations", r" \| "))))
           .withColumn("outcome_group",
                       F.when(F.col("results") == "Fail", "Fail")
                        .when(F.col("results").isin("Pass", "Pass w/ Conditions"), "Pass")
                        .otherwise("Other"))
           )

    # soft data-quality flags (row is kept in Silver but flagged)
    in_chicago = (F.col("latitude").between(41.60, 42.10) &
                  F.col("longitude").between(-87.95, -87.50))
    out = out.withColumn("dq_flags", F.array_compact(F.array(
        F.when(F.col("latitude").isNull() | F.col("longitude").isNull(), F.lit("missing_geo")),
        F.when(F.col("latitude").isNotNull() & ~in_chicago, F.lit("geo_out_of_bounds")),
        F.when(F.col("zip").isNull(), F.lit("missing_zip")),
        F.when(F.col("license_no").isNull(), F.lit("missing_license")),
        F.when(F.col("city") != "CHICAGO", F.lit("non_chicago_city")),
        F.when(F.col("risk") == "Unknown", F.lit("missing_risk")),
    )))

    # hard rules -> invalid rows go to quarantine
    out = out.withColumn("dq_errors", F.array_compact(F.array(
        F.when(F.col("inspection_id").isNull(), F.lit("inspection_id_null")),
        F.when(F.col("inspection_date").isNull(), F.lit("inspection_date_null")),
        F.when(F.col("inspection_date") < F.lit("2010-01-01"), F.lit("inspection_date_too_old")),
        F.when(F.col("inspection_date") > F.current_date(), F.lit("inspection_date_in_future")),
        F.when(~F.col("results").isin(VALID_RESULTS), F.lit("results_invalid")),
        F.when(F.col("dba_name").isNull(), F.lit("dba_name_null")),
    )))

    hash_cols = ["dba_name", "license_no", "facility_type", "risk", "address", "zip",
                 "inspection_date", "inspection_type", "results", "violations"]
    out = out.withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("~"))
                                                               for c in hash_cols]), 256))
    return out


SILVER_COLUMNS = ["inspection_id", "dba_name", "aka_name", "license_no", "facility_type",
                  "risk", "risk_level", "address", "city", "state", "zip",
                  "inspection_date", "inspection_year", "inspection_month",
                  "inspection_type", "results", "outcome_group", "violations",
                  "violation_count", "latitude", "longitude", "dq_flags", "row_hash"]


def dedupe_latest(df: DataFrame, order_col: str = "_ingest_ts") -> DataFrame:
    """Keep one row per inspection_id (the most recently ingested one)."""
    w = Window.partitionBy("inspection_id").orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def explode_violations(silver: DataFrame) -> DataFrame:
    """One row per violation: number, description, inspector comment."""
    v = (silver.filter(F.col("violations").isNotNull())
         .select("inspection_id", "inspection_date", "inspection_year", "results",
                 "outcome_group", "facility_type", "risk",
                 F.posexplode(F.split("violations", r" \| ")).alias("violation_pos", "violation_raw")))
    return (v
            .withColumn("violation_no", F.regexp_extract("violation_raw", r"^\s*(\d+)\.", 1).cast("int"))
            .withColumn("violation_desc",
                        F.trim(F.regexp_extract("violation_raw", r"^\s*\d+\.\s*(.*?)(?:\s+-\s+Comments:|$)", 1)))
            .withColumn("violation_comment",
                        F.trim(F.regexp_extract("violation_raw", r"Comments:\s*(.*)$", 1)))
            .drop("violation_raw"))
