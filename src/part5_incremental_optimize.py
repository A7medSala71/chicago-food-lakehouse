"""Part 5 - Incremental processing and optimization.

Incremental: the data is cut into 4 date-based batches. Batch 1 is the initial
load, batches 2-4 are processed incrementally with an idempotent pattern:
  * bronze : overwrite with replaceWhere "_batch_id = <id>" (re-running replaces, never duplicates)
  * silver : MERGE on inspection_id, update only when the row hash changed
  * a batch log Delta table records every run
Batch 3 is then re-run to prove no duplicates are created.

Optimization (before/after timing + explain("formatted")):
  O1 partition pruning   (partitioned vs unpartitioned Parquet)
  O2 caching             (repeated queries on a cached DataFrame)
  O3 broadcast join      (sort-merge join vs broadcast hash join)
  O4 file compaction     (Delta OPTIMIZE on the incrementally merged table)
"""
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import (get_spark, banner, sub, timed, count_files, dir_size, mb, save_metrics,
                    explain_str, clean_inspections, dedupe_latest, SILVER_COLUMNS, PARQUET,
                    DELTA, SILVER, SILVER_VIOL)

spark = get_spark("part5_incremental_optimize")
INC_BRONZE = f"{DELTA}/inc_bronze"
INC_SILVER = f"{DELTA}/inc_silver"
INC_LOG = f"{DELTA}/inc_batch_log"
for p in [INC_BRONZE, INC_SILVER, INC_LOG]:
    shutil.rmtree(p, ignore_errors=True)
metrics = {}
source = spark.read.parquet(f"{PARQUET}/snappy")

BATCHES = [
    ("B1_2010_2022", "2010-01-01", "2022-12-31"),
    ("B2_2023", "2023-01-01", "2023-12-31"),
    ("B3_2024", "2024-01-01", "2024-12-31"),
    ("B4_2025_2026", "2025-01-01", "2026-12-31"),
]


def process_batch(batch_id, start, end, run_label):
    src = (source.filter(F.col("inspection_date").between(start, end))
           .withColumn("_batch_id", F.lit(batch_id))
           .withColumn("_ingest_ts", F.current_timestamp()))
    n_src = src.count()

    # --- bronze: idempotent per batch -------------------------------------
    if DeltaTable.isDeltaTable(spark, INC_BRONZE):
        (src.write.format("delta").mode("overwrite")
         .option("replaceWhere", f"_batch_id = '{batch_id}'").save(INC_BRONZE))
    else:
        src.write.format("delta").partitionBy("_batch_id").save(INC_BRONZE)

    # --- silver: MERGE on business key ------------------------------------
    clean = dedupe_latest(clean_inspections(src)).filter(F.size("dq_errors") == 0).select(*SILVER_COLUMNS)
    if not DeltaTable.isDeltaTable(spark, INC_SILVER):
        clean.write.format("delta").partitionBy("inspection_year").save(INC_SILVER)
        op = dict(numTargetRowsInserted=clean.count(), numTargetRowsUpdated=0, mode="initial load")
    else:
        (DeltaTable.forPath(spark, INC_SILVER).alias("t")
         .merge(clean.alias("s"), "t.inspection_id = s.inspection_id")
         .whenMatchedUpdateAll(condition="t.row_hash <> s.row_hash")
         .whenNotMatchedInsertAll()
         .execute())
        m = DeltaTable.forPath(spark, INC_SILVER).history(1).first().operationMetrics
        op = dict(numTargetRowsInserted=int(m["numTargetRowsInserted"]),
                  numTargetRowsUpdated=int(m["numTargetRowsUpdated"]), mode="merge")

    silver = spark.read.format("delta").load(INC_SILVER)
    total, distinct_ids = silver.count(), silver.select("inspection_id").distinct().count()
    bronze_rows = spark.read.format("delta").load(INC_BRONZE).count()
    row = (batch_id, run_label, start, end, n_src, op["mode"], op["numTargetRowsInserted"],
           op["numTargetRowsUpdated"], bronze_rows, total, distinct_ids)
    (spark.createDataFrame([row], "batch_id string, run string, start_date string, end_date string, "
                                  "source_rows long, mode string, inserted long, updated long, "
                                  "bronze_total long, silver_total long, silver_distinct_ids long")
     .withColumn("processed_at", F.current_timestamp())
     .write.format("delta").mode("append").save(INC_LOG))
    print(f"{batch_id:<14} {run_label:<8} source={n_src:>7,}  {op['mode']:<12} "
          f"inserted={op['numTargetRowsInserted']:>7,}  updated={op['numTargetRowsUpdated']:>4}  "
          f"bronze_total={bronze_rows:>7,}  silver_total={total:>7,}  distinct_ids={distinct_ids:>7,}")
    return row


banner("PART 5.1  Initial load + incremental batches")
for b in BATCHES:
    process_batch(*b, run_label="run 1")

banner("PART 5.2  Re-run batch B3_2024 (must not create duplicates)")
before = spark.read.format("delta").load(INC_SILVER).count()
r = process_batch(*BATCHES[2], run_label="RERUN")
after = spark.read.format("delta").load(INC_SILVER).count()
dups = (spark.read.format("delta").load(INC_SILVER).groupBy("inspection_id").count()
        .filter("count > 1").count())
print(f"silver rows before rerun={before:,}  after rerun={after:,}  "
      f"duplicate inspection_ids={dups}  -> idempotent: {before == after and dups == 0}")
sub("Batch log (inc_batch_log Delta table)")
spark.read.format("delta").load(INC_LOG).drop("processed_at").orderBy("processed_at").show(truncate=False)
full = spark.read.format("delta").load(SILVER)
print(f"check: incremental silver ({after:,}) vs full-load silver from part 3 ({full.count():,})")
metrics["incremental"] = [x.asDict() for x in spark.read.format("delta").load(INC_LOG).collect()]
metrics["rerun_idempotent"] = before == after and dups == 0


def key_plan_lines(plan, keys=("PartitionFilters", "PushedFilters", "ReadSchema", "Location",
                               "Join type", "BroadcastHashJoin", "SortMergeJoin", "BroadcastExchange",
                               "InMemoryTableScan", "InMemoryRelation", "Exchange")):
    out = []
    for line in plan.splitlines():
        s = line.strip()
        if any(s.startswith(k) or f" {k} " in f" {s} " for k in keys) and len(out) < 12:
            out.append("    " + s[:150])
    return "\n".join(out)


opt = []
# ----------------------------------------------------------------------------
banner("PART 5.3a  O1 Partition pruning (inspection_year)")
unpart = f"{PARQUET}/unpartitioned"
shutil.rmtree(unpart, ignore_errors=True)
source.coalesce(8).write.parquet(unpart)
q = lambda df: (df.filter(F.col("inspection_year") == 2025).groupBy("facility_type")
                .agg(F.count("*").alias("n"), F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fails")))
df_un, df_pa = spark.read.parquet(unpart), spark.read.parquet(f"{PARQUET}/snappy")
_, t_un, _ = timed(lambda: q(df_un).collect())
_, t_pa, _ = timed(lambda: q(df_pa).collect())
print(f"unpartitioned parquet ({count_files(unpart)} files)          best of 3: {t_un:.3f}s")
print(f"partitioned by year   ({count_files(f'{PARQUET}/snappy/inspection_year=2025')} of "
      f"{count_files(f'{PARQUET}/snappy')} files read) best of 3: {t_pa:.3f}s   speed-up {t_un / t_pa:.1f}x")
p_un, p_pa = explain_str(q(df_un)), explain_str(q(df_pa))
print("plan BEFORE (unpartitioned) key lines:\n" + key_plan_lines(p_un))
print("plan AFTER  (partition pruning) key lines:\n" + key_plan_lines(p_pa))
opt.append(dict(technique="O1 partition pruning", before_s=round(t_un, 3), after_s=round(t_pa, 3)))
metrics["plan_O1_before"], metrics["plan_O1_after"] = p_un, p_pa

# ----------------------------------------------------------------------------
banner("PART 5.3b  O2 Caching a reused DataFrame")
base = spark.read.format("delta").load(SILVER).filter(F.col("outcome_group").isin("Pass", "Fail"))


def analysis_session(df):
    df.groupBy("inspection_year").agg(F.avg(F.when(F.col("results") == "Fail", 1).otherwise(0))).collect()
    df.groupBy("risk").agg(F.avg("violation_count")).collect()
    df.groupBy("facility_type").count().orderBy(F.desc("count")).limit(10).collect()
    df.groupBy("zip").agg(F.count("*")).collect()


_, t_nc, _ = timed(lambda: analysis_session(base))
cached = base.select("inspection_year", "results", "risk", "violation_count", "facility_type", "zip").cache()
t0 = __import__("time").perf_counter(); cached.count(); t_fill = __import__("time").perf_counter() - t0
_, t_c, _ = timed(lambda: analysis_session(cached))
print(f"4-query session WITHOUT cache  best of 3: {t_nc:.3f}s")
print(f"cache fill (one-off)                    : {t_fill:.3f}s")
print(f"4-query session WITH cache     best of 3: {t_c:.3f}s   speed-up {t_nc / t_c:.1f}x")
p_nc = explain_str(base.groupBy("risk").agg(F.avg("violation_count")))
p_c = explain_str(cached.groupBy("risk").agg(F.avg("violation_count")))
print("plan BEFORE (no cache) key lines:\n" + key_plan_lines(p_nc))
print("plan AFTER  (cached) key lines:\n" + key_plan_lines(p_c))
cached.unpersist()
opt.append(dict(technique="O2 caching (4-query session)", before_s=round(t_nc, 3), after_s=round(t_c, 3)))
metrics["plan_O2_before"], metrics["plan_O2_after"] = p_nc, p_c

# ----------------------------------------------------------------------------
banner("PART 5.3c  O3 Broadcast join (violations x small code dimension)")
viol = spark.read.format("delta").load(SILVER_VIOL).filter(F.col("violation_no").isNotNull())
dim = (viol.filter(F.col("inspection_date") >= "2018-07-01").groupBy("violation_no")
       .agg(F.first("violation_desc").alias("code_desc"))
       .withColumn("category", F.when(F.col("violation_no") <= 14, "codes 01-14")
                   .when(F.col("violation_no") <= 29, "codes 15-29")
                   .otherwise("codes 30+")))
dim = spark.createDataFrame(dim.collect(), dim.schema)       # small in-memory dimension
print(f"fact rows: {viol.count():,}   dimension rows: {dim.count()}")
join_q = lambda d: (viol.join(d, "violation_no").groupBy("category", "outcome_group").count())

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
_, t_smj, _ = timed(lambda: join_q(dim).collect())
p_smj = explain_str(join_q(dim))
_, t_bhj, _ = timed(lambda: join_q(F.broadcast(dim)).collect())
p_bhj = explain_str(join_q(F.broadcast(dim)))
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
print(f"sort-merge join (broadcast disabled) best of 3: {t_smj:.3f}s")
print(f"broadcast hash join (hint)          best of 3: {t_bhj:.3f}s   speed-up {t_smj / t_bhj:.1f}x")
print("plan BEFORE key lines:\n" + key_plan_lines(p_smj))
print("plan AFTER  key lines:\n" + key_plan_lines(p_bhj))
join_q(F.broadcast(dim)).orderBy("category", "outcome_group").show(truncate=False)
opt.append(dict(technique="O3 broadcast join", before_s=round(t_smj, 3), after_s=round(t_bhj, 3)))
metrics["plan_O3_before"], metrics["plan_O3_after"] = p_smj, p_bhj

# ----------------------------------------------------------------------------
banner("PART 5.3d  O4 File compaction with Delta OPTIMIZE (incremental table)")
q4 = lambda: (spark.read.format("delta").load(INC_SILVER).filter("inspection_year >= 2023")
              .groupBy("inspection_year", "results").count().collect())
files_before = count_files(INC_SILVER)
_, t_b, _ = timed(q4)
res = spark.sql(f"OPTIMIZE delta.`{INC_SILVER}`").select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.sql(f"VACUUM delta.`{INC_SILVER}` RETAIN 0 HOURS")
files_after = count_files(INC_SILVER)
_, t_a, _ = timed(q4)
print(f"files before OPTIMIZE: {files_before}   removed={res.numFilesRemoved} added={res.numFilesAdded}   "
      f"files after OPTIMIZE+VACUUM: {files_after}")
print(f"query on 2023+ before: {t_b:.3f}s   after: {t_a:.3f}s   speed-up {t_b / t_a:.1f}x")
opt.append(dict(technique="O4 OPTIMIZE compaction", before_s=round(t_b, 3), after_s=round(t_a, 3)))

# ----------------------------------------------------------------------------
banner("PART 5.4  Full explain('formatted') plans (O1 and O3)")
for title, plan in [("O1 BEFORE - unpartitioned scan", p_un), ("O1 AFTER - partition pruning", p_pa),
                    ("O3 BEFORE - SortMergeJoin", p_smj), ("O3 AFTER - BroadcastHashJoin", p_bhj)]:
    sub(title)
    print(plan)

banner("PART 5  SUMMARY")
summary = spark.createDataFrame(opt).withColumn("speedup_x", F.round(F.col("before_s") / F.col("after_s"), 1))
summary.select("technique", "before_s", "after_s", "speedup_x").show(truncate=False)
print(f"incremental rerun idempotent: {metrics['rerun_idempotent']}")
metrics["optimizations"] = opt
save_metrics("part5_metrics", metrics)
spark.stop()
print("\nPART 5 DONE")
