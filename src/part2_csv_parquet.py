"""Part 2 - CSV to Parquet and query comparison.

1. load CSV with an explicit schema
2. write Parquet partitioned by inspection_year
3. run 3 equivalent queries on CSV and Parquet
4. compare storage size and query time, show query plans
5. compare Parquet compression codecs (snappy, gzip, zstd, uncompressed)
"""
import shutil
import time

from pyspark.sql import functions as F

from common import (get_spark, read_raw_csv, banner, sub, timed, dir_size, count_files,
                    mb, save_metrics, explain_str, RAW_CSV, PARQUET)

spark = get_spark("part2_csv_parquet")
metrics = {}

# ----------------------------------------------------------------------------
banner("PART 2.1  Load CSV with an explicit schema")
csv_df = read_raw_csv(spark)
csv_df.printSchema()
n_csv = csv_df.count()
date_rng = csv_df.agg(F.min("inspection_date").alias("min_date"),
                      F.max("inspection_date").alias("max_date")).first()
print(f"rows read from CSV : {n_csv:,}")
print(f"inspection_date    : {date_rng.min_date} -> {date_rng.max_date}")
print(f"CSV file size      : {mb(dir_size(RAW_CSV))}")
bad = csv_df.filter(F.col("inspection_id").isNull()).count()
print(f"rows with NULL inspection_id (malformed lines in the export): {bad}")
csv_df.groupBy(F.year("inspection_date").alias("year")).count().orderBy("year").show(30)
metrics.update(csv_rows=n_csv, min_date=date_rng.min_date, max_date=date_rng.max_date,
               csv_bytes=dir_size(RAW_CSV), malformed_rows=bad)

# ----------------------------------------------------------------------------
banner("PART 2.2  Convert to Parquet partitioned by inspection_year (+ codec test)")
# keep only well-formed rows for the columnar copy; malformed rows stay in the raw CSV
to_write = (csv_df.filter(F.col("inspection_id").isNotNull())
            .withColumn("inspection_year", F.year("inspection_date")))

codec_results = []
for codec in ["snappy", "gzip", "zstd", "uncompressed"]:
    path = f"{PARQUET}/{codec}"
    shutil.rmtree(path, ignore_errors=True)
    t0 = time.perf_counter()
    (to_write.repartition("inspection_year")
     .write.mode("overwrite")
     .option("compression", codec)
     .partitionBy("inspection_year")
     .parquet(path))
    write_s = time.perf_counter() - t0
    size = dir_size(path)
    # same aggregation on each codec copy to see read cost
    pq = spark.read.parquet(path)
    _, read_s, _ = timed(lambda: pq.groupBy("results")
                         .agg(F.count("*"), F.avg(F.length("violations"))).collect())
    codec_results.append(dict(codec=codec, bytes=size, files=count_files(path),
                              write_s=round(write_s, 2), query_s=round(read_s, 3),
                              ratio_vs_csv=round(dir_size(RAW_CSV) / size, 2)))
    print(f"{codec:<13} size={mb(size):>12}  files={count_files(path):>3}  "
          f"write={write_s:6.2f}s  scan-query={read_s:6.3f}s  CSV/Parquet={dir_size(RAW_CSV) / size:5.2f}x")

spark.createDataFrame(codec_results).select("codec", "bytes", "files", "write_s", "query_s",
                                            "ratio_vs_csv").show()
metrics["codecs"] = codec_results

sub("Partition directories (snappy copy)")
import os
for d in sorted(os.listdir(f"{PARQUET}/snappy")):
    if d.startswith("inspection_year="):
        print(f"  {d:<22} {mb(dir_size(f'{PARQUET}/snappy/{d}')):>10}")

# ----------------------------------------------------------------------------
banner("PART 2.3/2.4  Three equivalent queries: CSV vs Parquet (snappy)")
pq_df = spark.read.parquet(f"{PARQUET}/snappy")
csv_df.createOrReplaceTempView("insp_csv")
pq_df.createOrReplaceTempView("insp_parquet")

queries = {
    "Q1 results distribution (full scan, 1 column)": (
        "SELECT results, COUNT(*) AS n FROM insp_csv GROUP BY results ORDER BY n DESC",
        "SELECT results, COUNT(*) AS n FROM insp_parquet GROUP BY results ORDER BY n DESC"),
    "Q2 fail rate by facility type in 2023 (filter on year)": (
        """SELECT facility_type, COUNT(*) AS inspections,
                  ROUND(AVG(CASE WHEN results='Fail' THEN 1 ELSE 0 END)*100,2) AS fail_pct
           FROM insp_csv WHERE year(inspection_date) = 2023
           GROUP BY facility_type HAVING COUNT(*) >= 50 ORDER BY fail_pct DESC, facility_type LIMIT 10""",
        """SELECT facility_type, COUNT(*) AS inspections,
                  ROUND(AVG(CASE WHEN results='Fail' THEN 1 ELSE 0 END)*100,2) AS fail_pct
           FROM insp_parquet WHERE inspection_year = 2023
           GROUP BY facility_type HAVING COUNT(*) >= 50 ORDER BY fail_pct DESC, facility_type LIMIT 10"""),
    "Q3 monthly high-risk failures 2024-2025 by zip (filter + 2-level group)": (
        """SELECT date_format(inspection_date,'yyyy-MM') AS ym, zip, COUNT(*) AS fails
           FROM insp_csv WHERE year(inspection_date) IN (2024, 2025)
             AND risk = 'Risk 1 (High)' AND results = 'Fail'
           GROUP BY ym, zip ORDER BY fails DESC, ym, zip LIMIT 10""",
        """SELECT date_format(inspection_date,'yyyy-MM') AS ym, zip, COUNT(*) AS fails
           FROM insp_parquet WHERE inspection_year IN (2024, 2025)
             AND risk = 'Risk 1 (High)' AND results = 'Fail'
           GROUP BY ym, zip ORDER BY fails DESC, ym, zip LIMIT 10"""),
}

query_results = []
for name, (q_csv, q_pq) in queries.items():
    sub(name)
    r_csv, t_csv, runs_csv = timed(lambda: spark.sql(q_csv).collect())
    r_pq, t_pq, runs_pq = timed(lambda: spark.sql(q_pq).collect())
    same = sorted(map(tuple, r_csv)) == sorted(map(tuple, r_pq))
    spark.sql(q_pq).show(10, truncate=False)
    print(f"CSV     best of 3: {t_csv:7.3f}s   runs={[round(x, 3) for x in runs_csv]}")
    print(f"Parquet best of 3: {t_pq:7.3f}s   runs={[round(x, 3) for x in runs_pq]}")
    print(f"speed-up: {t_csv / t_pq:5.1f}x    identical results: {same}")
    query_results.append(dict(query=name, csv_s=round(t_csv, 3), parquet_s=round(t_pq, 3),
                              speedup=round(t_csv / t_pq, 1), identical=same))
metrics["queries"] = query_results

# ----------------------------------------------------------------------------
banner("PART 2.4  Query plans for Q2 (explain formatted)")
sub("Q2 on CSV")
plan_csv = explain_str(spark.sql(queries[list(queries)[1]][0]))
print(plan_csv)
sub("Q2 on Parquet")
plan_pq = explain_str(spark.sql(queries[list(queries)[1]][1]))
print(plan_pq)
for label, plan in [("CSV", plan_csv), ("Parquet", plan_pq)]:
    lines = [l.strip() for l in plan.splitlines()
             if l.strip().startswith(("PartitionFilters", "PushedFilters", "ReadSchema", "Format"))]
    print(f"[{label} scan] " + " | ".join(lines))
metrics["plan_q2_csv"] = plan_csv
metrics["plan_q2_parquet"] = plan_pq

banner("PART 2  SUMMARY")
csv_b, pq_b = dir_size(RAW_CSV), dir_size(f"{PARQUET}/snappy")
print(f"rows: {n_csv:,}   dates: {date_rng.min_date} -> {date_rng.max_date}")
print(f"CSV            : {mb(csv_b)}")
print(f"Parquet/snappy : {mb(pq_b)}   ({100 * pq_b / csv_b:.1f}% of CSV, {csv_b / pq_b:.2f}x smaller)")
sub("Compression codecs (17 year partitions each)")
spark.createDataFrame(codec_results).select("codec", F.round(F.col("bytes") / 1048576, 2).alias("size_mb"),
                                            "write_s", "query_s", "ratio_vs_csv").show()
sub("Query time CSV vs Parquet (best of 3)")
spark.createDataFrame(query_results).select("query", "csv_s", "parquet_s", "speedup",
                                            "identical").show(truncate=False)

save_metrics("part2_metrics", metrics)
spark.stop()
print("\nPART 2 DONE")
