"""Part 3 - Lakehouse pipeline with Delta Lake.

CSV (raw) -> Parquet -> Bronze Delta -> Silver Delta -> Gold Delta

Delta operations demonstrated on the way:
  * Bronze v0 = initial load (inspections before 2026-11-01)
  * Bronze v1 = APPEND of the late-arriving batch (Nov/Dec 2026)
  * Bronze v2 = APPEND of a corrections batch with a NEW column -> schema evolution
  * Silver v0 = built from Bronze *version 0* (time travel read)
  * Silver CHECK constraints + NOT NULL, a violating insert is rejected
  * Silver MERGE of Bronze v1+v2 (upsert, autoMerge schema evolution)
  * Time travel on Silver (versionAsOf) and DESCRIBE HISTORY of both tables
  * Quarantine table for invalid rows + dq_results table with rule counts
"""
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import (get_spark, banner, sub, mb, dir_size, save_metrics, clean_inspections,
                    dedupe_latest, explode_violations, SILVER_COLUMNS, PARQUET, DELTA, BRONZE,
                    SILVER, SILVER_VIOL, QUARANTINE, DQ_RESULTS, GOLD)

spark = get_spark("part3_lakehouse")
shutil.rmtree(DELTA, ignore_errors=True)
metrics = {}
CUTOFF = "2026-11-01"


def history(path, n=20):
    return (DeltaTable.forPath(spark, path).history(n)
            .select("version", "timestamp", "operation",
                    F.to_json("operationParameters").alias("parameters"),
                    F.to_json("operationMetrics").alias("metrics")))


# ----------------------------------------------------------------------------
banner("PART 3.1  BRONZE  (Parquet -> Delta, ingestion metadata)")
parquet = spark.read.parquet(f"{PARQUET}/snappy")


def to_bronze(df, batch):
    return (df.withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit(batch))
              .withColumn("_source_file", F.lit("Food_Inspections.csv")))


initial = to_bronze(parquet.filter(F.col("inspection_date") < CUTOFF), "initial")
initial.write.format("delta").partitionBy("inspection_year").save(BRONZE)
print(f"Bronze v0 (initial load, inspection_date < {CUTOFF}): "
      f"{spark.read.format('delta').load(BRONZE).count():,} rows")

sub("APPEND: late-arriving batch (inspection_date >= cutoff)")
late = to_bronze(parquet.filter(F.col("inspection_date") >= CUTOFF), "late_2026_11_12")
late.write.format("delta").mode("append").save(BRONZE)
print(f"Bronze v1 after APPEND: {spark.read.format('delta').load(BRONZE).count():,} rows "
      f"(+{late.count():,})")

sub("SCHEMA EVOLUTION: corrections batch with a new column 'correction_reason'")
# five real inspections re-sent by the source with a corrected result + reason
fails = (parquet.filter((F.col("results") == "Fail") & (F.col("inspection_year") == 2025))
         .orderBy("inspection_id").limit(5))
corrections = (to_bronze(fails, "corrections")
               .withColumn("results", F.lit("Pass w/ Conditions"))
               .withColumn("correction_reason", F.lit("re-inspection report attached late")))
correction_ids = [r.inspection_id for r in corrections.select("inspection_id").collect()]
try:
    corrections.write.format("delta").mode("append").save(BRONZE)
except Exception as e:  # expected: schema mismatch without mergeSchema
    print("append WITHOUT mergeSchema rejected ->", type(e).__name__, str(e).splitlines()[0][:150])
corrections.write.format("delta").mode("append").option("mergeSchema", "true").save(BRONZE)
bronze = spark.read.format("delta").load(BRONZE)
print("append WITH mergeSchema=true accepted; Bronze columns now end with:", bronze.columns[-4:])
print(f"Bronze v2 rows: {bronze.count():,}")

sub("APPEND: 3 deliberately broken TEST records (to exercise the quarantine path)")
# the real export has no rows that break the hard rules, so we inject 3 labelled test rows
import datetime as _dt
seed = [r.asDict() for r in parquet.filter(F.col("inspection_year") == 2026)
        .orderBy("inspection_id").limit(3).collect()]
for i, r in enumerate(seed):
    r["inspection_id"] += 900000000                     # test ids, easy to find
seed[0]["inspection_date"] = None                       # breaks inspection_date_null
seed[1]["inspection_date"] = _dt.date(2031, 1, 1)       # breaks inspection_date_in_future
seed[2]["results"] = "PASSED???"                        # breaks results_invalid
seed[2]["dba_name"] = None                              # breaks dba_name_null
tests = spark.createDataFrame(seed, parquet.schema)
to_bronze(tests, "dq_test_injected").write.format("delta").mode("append").save(BRONZE)
print(f"Bronze v3 rows: {spark.read.format('delta').load(BRONZE).count():,}")
bronze.groupBy("_batch_id").count().orderBy("_batch_id").show()

# ----------------------------------------------------------------------------
banner("PART 3.2  SILVER  (clean, type, dedupe, parse violations, DQ split)")
bronze_v0 = spark.read.format("delta").option("versionAsOf", 0).load(BRONZE)   # time travel read
print(f"Silver is built from Bronze versionAsOf=0 -> {bronze_v0.count():,} rows")

cleaned = clean_inspections(bronze_v0)
n_before = cleaned.count()
n_exact_dupes = n_before - cleaned.dropDuplicates([c for c in bronze_v0.columns
                                                   if not c.startswith("_")]).count()
n_id_dupes = n_before - cleaned.select("inspection_id").distinct().count()
deduped = dedupe_latest(cleaned)
valid = deduped.filter(F.size("dq_errors") == 0)
invalid = deduped.filter(F.size("dq_errors") > 0)

silver = valid.select(*SILVER_COLUMNS)
silver.write.format("delta").partitionBy("inspection_year").save(SILVER)
(invalid.withColumn("_quarantined_at", F.current_timestamp())
 .write.format("delta").save(QUARANTINE))
n_valid, n_invalid = silver.count(), invalid.count()
print(f"rows in            : {n_before:,}")
print(f"exact duplicates   : {n_exact_dupes:,}")
print(f"duplicate ids      : {n_id_dupes:,}  (kept the latest ingested row)")
print(f"valid -> silver    : {n_valid:,}")
print(f"invalid -> quarantine: {n_invalid:,}")

sub("Silver schema")
spark.read.format("delta").load(SILVER).printSchema()

sub("Standardisation examples (raw -> silver)")
print("risk values:"); silver.groupBy("risk", "risk_level").count().orderBy("risk").show()
print("results values:"); silver.groupBy("results", "outcome_group").count().orderBy(F.desc("count")).show()
print("city: raw distinct vs silver distinct =",
      bronze_v0.select(F.upper(F.trim("city"))).distinct().count(), "->",
      silver.select("city").distinct().count())
print("facility_type: raw distinct vs silver distinct =",
      bronze_v0.select("facility_type").distinct().count(), "->",
      silver.select("facility_type").distinct().count())

sub("Violations parsed into silver_violations (one row per violation)")
viol = explode_violations(spark.read.format("delta").load(SILVER))
viol.write.format("delta").partitionBy("inspection_year").save(SILVER_VIOL)
viol = spark.read.format("delta").load(SILVER_VIOL)
print(f"silver_violations rows: {viol.count():,}")
viol.select("inspection_id", "violation_no", F.substring("violation_desc", 1, 55).alias("violation_desc"),
            F.substring("violation_comment", 1, 45).alias("comment")).show(5, truncate=False)

# ----------------------------------------------------------------------------
banner("PART 3.4  DATA QUALITY  (rule results + quarantine)")
ALL_RULES = [("inspection_id_null", "error"), ("inspection_date_null", "error"),
             ("inspection_date_too_old", "error"), ("inspection_date_in_future", "error"),
             ("results_invalid", "error"), ("dba_name_null", "error"),
             ("missing_geo", "warning"), ("geo_out_of_bounds", "warning"), ("missing_zip", "warning"),
             ("missing_license", "warning"), ("non_chicago_city", "warning"), ("missing_risk", "warning")]


def dq_report(df, scope):
    """one row per rule (also rules with 0 failures) for the dq_results table"""
    counts = {}
    for col in ["dq_errors", "dq_flags"]:
        for r in df.select(F.explode(col).alias("rule")).groupBy("rule").count().collect():
            counts[r.rule] = r["count"]
    n = df.count()
    rows = [(scope, rule, sev, counts.get(rule, 0), n) for rule, sev in ALL_RULES]
    return (spark.createDataFrame(rows, "scope string, rule string, severity string, failed_rows long, checked_rows long")
            .withColumn("failed_pct", F.round(F.col("failed_rows") / F.col("checked_rows") * 100, 3))
            .withColumn("action", F.when(F.col("severity") == "error", "quarantined")
                        .otherwise("kept, flagged in dq_flags"))
            .withColumn("run_ts", F.current_timestamp()))


dq_report(deduped, "full load (bronze v0)").write.format("delta").mode("overwrite").save(DQ_RESULTS)
(spark.read.format("delta").load(DQ_RESULTS).drop("run_ts", "scope")
 .orderBy("severity", F.desc("failed_rows")).show(truncate=False))
print("-> the real data breaks no hard (error) rule; incremental batches are checked again in 3.5b")

# ----------------------------------------------------------------------------
banner("PART 3.5a  CONSTRAINTS on Silver")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT inspection_id_not_null "
          f"CHECK (inspection_id IS NOT NULL)")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT valid_inspection_date "
          f"CHECK (inspection_date >= '2010-01-01')")
spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT valid_results CHECK (results IN "
          f"('Pass','Pass w/ Conditions','Fail','Out of Business','No Entry','Not Ready','Business Not Located'))")
spark.sql(f"SHOW TBLPROPERTIES delta.`{SILVER}`").filter("key LIKE 'delta.constraints%'").show(truncate=False)
bad_row = (spark.read.format("delta").load(SILVER).limit(1)
           .withColumn("inspection_id", F.lit(-1))
           .withColumn("inspection_date", F.to_date(F.lit("1999-05-01"))))
try:
    bad_row.write.format("delta").mode("append").save(SILVER)
    print("!! invalid row was accepted (unexpected)")
except Exception as e:
    msg = [l.strip() for l in str(e).splitlines() if "CHECK constraint" in l or "VIOLATE" in l]
    print("insert of inspection_date=1999-05-01 REJECTED by Delta ->")
    print("   ", (msg[0] if msg else str(e).splitlines()[0])[:170])

# ----------------------------------------------------------------------------
banner("PART 3.5b  MERGE late + corrections batches into Silver (upsert)")
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
new_bronze = (spark.read.format("delta").load(BRONZE)
              .filter(F.col("_batch_id").isin("late_2026_11_12", "corrections", "dq_test_injected")))
upd_all = dedupe_latest(clean_inspections(new_bronze))
upd_bad = upd_all.filter(F.size("dq_errors") > 0)
(upd_bad.withColumn("_quarantined_at", F.current_timestamp())
 .write.format("delta").mode("append").option("mergeSchema", "true").save(QUARANTINE))
dq_report(upd_all, "incremental (bronze v1-v3)").write.format("delta").mode("append").save(DQ_RESULTS)
upd = upd_all.filter(F.size("dq_errors") == 0).select(*SILVER_COLUMNS, "correction_reason")
print(f"incoming rows: {upd_all.count():,}   valid -> MERGE: {upd.count():,}   "
      f"invalid -> quarantine: {upd_bad.count()}")

probe_id = correction_ids[0]
before = (spark.read.format("delta").load(SILVER).filter(F.col("inspection_id") == probe_id)
          .select("inspection_id", "dba_name", "results").first())
(DeltaTable.forPath(spark, SILVER).alias("t")
 .merge(upd.alias("s"), "t.inspection_id = s.inspection_id")
 .whenMatchedUpdateAll(condition="t.row_hash <> s.row_hash")
 .whenNotMatchedInsertAll()
 .execute())
m = DeltaTable.forPath(spark, SILVER).history(1).select("operationMetrics").first()[0]
print({k: m[k] for k in ["numSourceRows", "numTargetRowsInserted", "numTargetRowsUpdated",
                         "numTargetRowsMatchedUpdated", "numOutputRows"] if k in m})
print("Silver columns now include correction_reason:",
      "correction_reason" in spark.read.format("delta").load(SILVER).columns)

sub("DQ review: quarantine table (invalid rows kept for review)")
q = spark.read.format("delta").load(QUARANTINE)
q.select("inspection_id", "_batch_id", "dba_name", "inspection_date", "results", "dq_errors").show(truncate=False)
sub("DQ review: dq_results for the incremental batch (error rules)")
(spark.read.format("delta").load(DQ_RESULTS).filter("scope LIKE 'incremental%' AND severity = 'error'")
 .select("rule", "failed_rows", "checked_rows", "failed_pct", "action").show(truncate=False))
print("test ids present in silver:",
      spark.read.format("delta").load(SILVER).filter("inspection_id > 900000000").count())
metrics["dq"] = [r.asDict() for r in spark.read.format("delta").load(DQ_RESULTS).drop("run_ts").collect()]

# ----------------------------------------------------------------------------
banner("PART 3.5c  TIME TRAVEL on Silver")
latest_v = DeltaTable.forPath(spark, SILVER).history(1).first().version
v0 = spark.read.format("delta").option("versionAsOf", 0).load(SILVER)
vN = spark.read.format("delta").load(SILVER)
print(f"Silver versionAsOf 0 : {v0.count():,} rows")
print(f"Silver version {latest_v}    : {vN.count():,} rows")
print(f"inspection {probe_id} at v0:")
v0.filter(F.col("inspection_id") == probe_id).select("inspection_id", "dba_name", "results").show(truncate=False)
print(f"inspection {probe_id} now:")
vN.filter(F.col("inspection_id") == probe_id).select("inspection_id", "dba_name", "results",
                                                       "correction_reason").show(truncate=False)
spark.sql(f"SELECT COUNT(*) AS rows_in_nov_dec_2026 FROM delta.`{SILVER}` VERSION AS OF 0 "
          f"WHERE inspection_date >= '{CUTOFF}'").show()

sub("DESCRIBE HISTORY bronze_inspections")
history(BRONZE).show(truncate=70)
sub("DESCRIBE HISTORY silver_inspections")
history(SILVER).show(truncate=70)
metrics["bronze_history"] = [r.asDict() for r in history(BRONZE).collect()]
metrics["silver_history"] = [r.asDict() for r in history(SILVER).collect()]

# ----------------------------------------------------------------------------
banner("PART 3.3  GOLD tables (analytics-ready aggregates)")
s = spark.read.format("delta").load(SILVER)
s.createOrReplaceTempView("silver")
# refresh silver_violations so it also covers the rows merged in 3.5b
(explode_violations(s).write.format("delta").mode("overwrite")
 .partitionBy("inspection_year").save(SILVER_VIOL))
print(f"silver_violations refreshed from final Silver: "
      f"{spark.read.format('delta').load(SILVER_VIOL).count():,} rows")
spark.read.format("delta").load(SILVER_VIOL).createOrReplaceTempView("silver_violations")

gold_sql = {
    "monthly_kpis": """
        SELECT inspection_year, inspection_month,
               COUNT(*) AS inspections,
               SUM(CASE WHEN results='Pass' THEN 1 ELSE 0 END) AS pass,
               SUM(CASE WHEN results='Pass w/ Conditions' THEN 1 ELSE 0 END) AS pass_w_conditions,
               SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS fail,
               ROUND(SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) * 100.0 /
                     NULLIF(SUM(CASE WHEN outcome_group IN ('Pass','Fail') THEN 1 ELSE 0 END),0), 2) AS fail_rate_pct,
               ROUND(AVG(violation_count), 2) AS avg_violations
        FROM silver GROUP BY inspection_year, inspection_month""",
    "outcomes_by_risk": """
        SELECT risk, results, COUNT(*) AS inspections FROM silver GROUP BY risk, results""",
    "outcomes_by_facility": """
        SELECT facility_type, COUNT(*) AS inspections,
               SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS fails,
               ROUND(SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) * 100.0 /
                     NULLIF(SUM(CASE WHEN outcome_group IN ('Pass','Fail') THEN 1 ELSE 0 END),0), 2) AS fail_rate_pct,
               ROUND(AVG(violation_count), 2) AS avg_violations
        FROM silver GROUP BY facility_type""",
    "outcomes_by_zip": """
        SELECT zip, COUNT(*) AS inspections,
               SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS fails,
               ROUND(SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) * 100.0 /
                     NULLIF(SUM(CASE WHEN outcome_group IN ('Pass','Fail') THEN 1 ELSE 0 END),0), 2) AS fail_rate_pct
        FROM silver WHERE zip IS NOT NULL GROUP BY zip""",
    "violation_frequency": """
        SELECT violation_no, FIRST(violation_desc) AS violation_desc,
               CASE WHEN inspection_date >= '2018-07-01' THEN 'post_2018_07' ELSE 'pre_2018_07' END AS code_era,
               COUNT(*) AS occurrences,
               SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS in_failed_inspections,
               COUNT(DISTINCT inspection_id) AS inspections
        FROM silver_violations WHERE violation_no IS NOT NULL
        GROUP BY violation_no, code_era""",
    "establishment_scorecard": """
        SELECT license_no, FIRST(dba_name) AS dba_name, FIRST(facility_type) AS facility_type,
               COUNT(*) AS inspections,
               SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS fails,
               MAX(inspection_date) AS last_inspection
        FROM silver WHERE license_no IS NOT NULL GROUP BY license_no""",
}
for name, gq in gold_sql.items():
    path = f"{GOLD}/{name}"
    spark.sql(gq).write.format("delta").mode("overwrite").save(path)
    n = spark.read.format("delta").load(path).count()
    print(f"gold/{name:<24} rows={n:>7,}  size={mb(dir_size(path))}")

sub("gold/monthly_kpis (latest 12 months)")
(spark.read.format("delta").load(f"{GOLD}/monthly_kpis")
 .orderBy(F.desc("inspection_year"), F.desc("inspection_month")).show(12))

sub("Delta table sizes")
for p in [BRONZE, SILVER, SILVER_VIOL, QUARANTINE, DQ_RESULTS]:
    print(f"  {p.split('/')[-1]:<24} {mb(dir_size(p)):>12}")

banner("PART 3  SUMMARY")
for label, p in [("bronze_inspections", BRONZE), ("silver_inspections", SILVER),
                 ("silver_violations", SILVER_VIOL), ("quarantine_inspections", QUARANTINE),
                 ("dq_results", DQ_RESULTS)]:
    dt = DeltaTable.forPath(spark, p)
    ops = [r.operation for r in dt.history().orderBy("version").collect()]
    print(f"  {label:<24} rows={dt.toDF().count():>8,}  version={len(ops) - 1}  ops={ops}")
print(f"  gold tables: {sorted(gold_sql)}")
print(f"  pipeline: CSV {mb(dir_size(PARQUET.replace('parquet', 'raw')))} -> Parquet "
      f"{mb(dir_size(PARQUET + '/snappy'))} -> Bronze {mb(dir_size(BRONZE))} -> Silver {mb(dir_size(SILVER))}")

metrics.update(silver_rows=vN.count(), quarantine_rows=q.count(), exact_duplicates=n_exact_dupes,
               duplicate_ids=n_id_dupes, correction_ids=correction_ids)
save_metrics("part3_metrics", metrics)
spark.stop()
print("\nPART 3 DONE")
