"""Part 4 - Analysis and KPIs on the Silver / Gold Delta tables.

KPIs
  K1 fail rate            = Fail / (Pass + Pass w/ Conditions + Fail)
  K2 clean pass rate      = Pass (no conditions) / conclusive inspections
  K3 avg violations per conclusive inspection (and per failed inspection)
  K4 re-inspection pass rate = share of re-inspections that pass
  K5 repeat-failure rate  = share of licensed establishments with >= 2 fails
  K6 days to re-inspection after a failure (median) + share passing next time
"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import get_spark, banner, sub, save_metrics, SILVER, SILVER_VIOL, GOLD, OUT

spark = get_spark("part4_analysis")
CHARTS = f"{OUT}/charts"
os.makedirs(CHARTS, exist_ok=True)

s = spark.read.format("delta").load(SILVER)
v = spark.read.format("delta").load(SILVER_VIOL)
s.createOrReplaceTempView("silver")
v.createOrReplaceTempView("silver_violations")
conclusive = s.filter(F.col("outcome_group").isin("Pass", "Fail"))
metrics = {}


def to_pd(sdf):
    """toPandas() with Spark decimals converted to float (matplotlib-friendly)"""
    from decimal import Decimal
    pdf = sdf.toPandas()
    for c in pdf.columns:
        if pdf[c].dtype == object and len(pdf) and isinstance(pdf[c].dropna().iloc[0], Decimal):
            pdf[c] = pdf[c].astype(float)
    return pdf


def chart_save(fig, name):
    path = f"{CHARTS}/{name}.png"
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    print(f"[chart saved -> {path}]")


# ----------------------------------------------------------------------------
banner("PART 4.1  KPIs")
k = conclusive.agg(
    F.count("*").alias("conclusive"),
    F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fails"),
    F.sum(F.when(F.col("results") == "Pass", 1).otherwise(0)).alias("clean_pass"),
    F.avg("violation_count").alias("avg_viol"),
    F.avg(F.when(F.col("results") == "Fail", F.col("violation_count"))).alias("avg_viol_fail"),
).first()
k1 = 100 * k.fails / k.conclusive
k2 = 100 * k.clean_pass / k.conclusive

re = conclusive.filter(F.lower("inspection_type").contains("re-inspection"))
k4 = re.agg(F.avg(F.when(F.col("outcome_group") == "Pass", 1).otherwise(0))).first()[0] * 100

per_lic = (s.filter(F.col("license_no").isNotNull()).groupBy("license_no")
           .agg(F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fails")))
k5 = per_lic.agg(F.avg(F.when(F.col("fails") >= 2, 1).otherwise(0))).first()[0] * 100

w = Window.partitionBy("license_no").orderBy("inspection_date", "inspection_id")
nxt = (conclusive.filter(F.col("license_no").isNotNull())
       .withColumn("next_date", F.lead("inspection_date").over(w))
       .withColumn("next_outcome", F.lead("outcome_group").over(w))
       .filter((F.col("results") == "Fail") & F.col("next_date").isNotNull())
       .withColumn("days_to_next", F.datediff("next_date", "inspection_date")))
k6 = nxt.agg(F.percentile_approx("days_to_next", 0.5).alias("median_days"),
             F.avg(F.when(F.col("next_outcome") == "Pass", 1).otherwise(0)).alias("next_pass")).first()

kpis = [
    ("K1 Fail rate (Fail / conclusive inspections)", f"{k1:.2f} %"),
    ("K2 Clean pass rate (Pass without conditions)", f"{k2:.2f} %"),
    ("K3 Avg violations per conclusive inspection", f"{k.avg_viol:.2f}"),
    ("K3b Avg violations per FAILED inspection", f"{k.avg_viol_fail:.2f}"),
    ("K4 Re-inspection pass rate", f"{k4:.2f} %"),
    ("K5 Establishments with >= 2 failures", f"{k5:.2f} %"),
    ("K6 Median days from a failure to next inspection", f"{k6.median_days} days"),
    ("K6b Next inspection after a failure is a pass", f"{100 * k6.next_pass:.2f} %"),
]
print(f"conclusive inspections analysed: {k.conclusive:,}\n")
for name, val in kpis:
    print(f"  {name:<52} {val:>12}")
metrics["kpis"] = dict(kpis)

# ----------------------------------------------------------------------------
banner("PART 4.2  Inspection outcomes by time, risk, facility type, location")
sub("By year (Pass / Pass w/ Conditions / Fail, fail rate)")
by_year = spark.sql("""
    SELECT inspection_year AS year,
           SUM(CASE WHEN results='Pass' THEN 1 ELSE 0 END) AS pass,
           SUM(CASE WHEN results='Pass w/ Conditions' THEN 1 ELSE 0 END) AS pass_w_cond,
           SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS fail,
           ROUND(100*AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0 END),2) AS fail_rate_pct,
           ROUND(100*AVG(CASE WHEN results='Pass w/ Conditions' THEN 1.0 ELSE 0 END),2) AS cond_rate_pct
    FROM silver WHERE outcome_group IN ('Pass','Fail')
    GROUP BY inspection_year ORDER BY year""")
by_year.show(30)
py = to_pd(by_year)
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.plot(py.year, py.fail_rate_pct, marker="o", label="Fail")
ax.plot(py.year, py.cond_rate_pct, marker="s", label="Pass w/ Conditions")
ax.axvline(2018.5, color="grey", ls="--", lw=1)
ax.text(2018.6, ax.get_ylim()[1] * 0.95, "new code\n(Jul 2018)", fontsize=8, va="top")
ax.set_title("Share of conclusive inspections by outcome, per year")
ax.set_ylabel("% of conclusive inspections"); ax.legend(); ax.grid(alpha=.3)
chart_save(fig, "01_outcomes_by_year")

sub("By risk level")
by_risk = spark.sql("""
    SELECT risk, COUNT(*) AS inspections,
           ROUND(100*AVG(CASE WHEN results='Pass' THEN 1.0 ELSE 0 END),2) AS pass_pct,
           ROUND(100*AVG(CASE WHEN results='Pass w/ Conditions' THEN 1.0 ELSE 0 END),2) AS cond_pct,
           ROUND(100*AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0 END),2) AS fail_pct,
           ROUND(AVG(violation_count),2) AS avg_violations
    FROM silver WHERE outcome_group IN ('Pass','Fail')
    GROUP BY risk ORDER BY risk""")
by_risk.show(truncate=False)

sub("By facility type (top 12 by volume)")
by_fac = spark.sql("""
    SELECT facility_type, COUNT(*) AS inspections,
           ROUND(100*AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0 END),2) AS fail_pct,
           ROUND(AVG(violation_count),2) AS avg_violations
    FROM silver WHERE outcome_group IN ('Pass','Fail')
    GROUP BY facility_type ORDER BY inspections DESC LIMIT 12""")
by_fac.show(truncate=False)
pf = to_pd(by_fac).sort_values("fail_pct")
fig, ax = plt.subplots(figsize=(9, 5))
ax.barh(pf.facility_type, pf.fail_pct, color="#c0504d")
for i, (val, n) in enumerate(zip(pf.fail_pct, pf.inspections)):
    ax.text(val + 0.3, i, f"{val:.1f}%  (n={n:,})", va="center", fontsize=8)
ax.set_xlabel("Fail rate, % of conclusive inspections")
ax.set_title("Fail rate by facility type (12 most inspected types)")
chart_save(fig, "02_fail_rate_by_facility")

sub("By location: ZIP codes with highest / lowest fail rate (>= 1,000 inspections)")
by_zip = spark.sql("""
    SELECT zip, COUNT(*) AS inspections,
           ROUND(100*AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0 END),2) AS fail_pct
    FROM silver WHERE outcome_group IN ('Pass','Fail') AND zip IS NOT NULL
    GROUP BY zip HAVING COUNT(*) >= 1000""")
print("highest:"); by_zip.orderBy(F.desc("fail_pct")).show(5)
print("lowest:");  by_zip.orderBy("fail_pct").show(5)
zr = by_zip.agg(F.min("fail_pct"), F.max("fail_pct")).first()

sub("By inspection type (top 8)")
spark.sql("""
    SELECT inspection_type, COUNT(*) AS inspections,
           ROUND(100*AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0 END),2) AS fail_pct
    FROM silver WHERE outcome_group IN ('Pass','Fail')
    GROUP BY inspection_type ORDER BY inspections DESC LIMIT 8""").show(truncate=False)

# ----------------------------------------------------------------------------
banner("PART 4.3  Common violations and failure patterns (codes since Jul 2018)")
# Chicago replaced its violation numbering on 2018-07-01, so codes are only
# comparable inside one era. We analyse the current code set.
vv = v.filter((F.col("inspection_date") >= "2018-07-01") & F.col("violation_no").isNotNull()
              & F.col("outcome_group").isin("Pass", "Fail"))
vv.createOrReplaceTempView("viol_new")
insp_new = conclusive.filter(F.col("inspection_date") >= "2018-07-01")
n_fail = insp_new.filter("results = 'Fail'").count()
n_pass = insp_new.filter("outcome_group = 'Pass' AND results <> 'Fail'").count()

top = spark.sql(f"""
    SELECT violation_no, FIRST(violation_desc) AS description,
           COUNT(DISTINCT inspection_id) AS inspections_cited,
           COUNT(DISTINCT CASE WHEN results='Fail' THEN inspection_id END) AS in_fails,
           ROUND(100.0*COUNT(DISTINCT CASE WHEN results='Fail' THEN inspection_id END)/{n_fail},2) AS pct_of_fails,
           ROUND(100.0*COUNT(DISTINCT CASE WHEN results<>'Fail' THEN inspection_id END)/{n_pass},2) AS pct_of_passes
    FROM viol_new GROUP BY violation_no""")
top = top.withColumn("fail_lift", F.round(F.col("pct_of_fails") / F.col("pct_of_passes"), 2))
sub("Top 10 most cited violations")
top.orderBy(F.desc("inspections_cited")).select(
    "violation_no", F.substring("description", 1, 60).alias("description"),
    "inspections_cited", "pct_of_fails", "pct_of_passes").show(10, truncate=False)
sub("Violations most over-represented in FAILED inspections (lift, cited >= 500 times)")
lift = (top.filter("inspections_cited >= 500").orderBy(F.desc("fail_lift"))
        .select("violation_no", F.substring("description", 1, 60).alias("description"),
                "pct_of_fails", "pct_of_passes", "fail_lift"))
lift.show(10, truncate=False)
pt = to_pd(top.orderBy(F.desc("inspections_cited")).limit(10)).iloc[::-1]
fig, ax = plt.subplots(figsize=(10, 5))
labels = [f"#{n} {d[:45]}" for n, d in zip(pt.violation_no, pt.description)]
y = range(len(pt))
ax.barh([i + 0.2 for i in y], pt.pct_of_fails, height=0.4, label="% of failed inspections", color="#c0504d")
ax.barh([i - 0.2 for i in y], pt.pct_of_passes, height=0.4, label="% of passed inspections", color="#4f81bd")
ax.set_yticks(list(y)); ax.set_yticklabels(labels, fontsize=8)
ax.set_xlabel("% of inspections citing the violation"); ax.legend()
ax.set_title("10 most cited violations (Jul 2018 - today): fails vs passes")
chart_save(fig, "03_top_violations")

sub("Violations per inspection vs outcome")
spark.sql("""SELECT results, COUNT(*) AS inspections, ROUND(AVG(violation_count),2) AS avg_violations,
                    percentile_approx(violation_count, 0.5) AS median_violations
             FROM silver WHERE outcome_group IN ('Pass','Fail') AND inspection_date >= '2018-07-01'
             GROUP BY results ORDER BY avg_violations DESC""").show()

sub("Fail rate by month of year (seasonality, 2010-2025 complete years)")
season = spark.sql("""
    SELECT inspection_month AS month, COUNT(*) AS inspections,
           ROUND(100*AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0 END),2) AS fail_pct
    FROM silver WHERE outcome_group IN ('Pass','Fail') AND inspection_year <= 2025
    GROUP BY inspection_month ORDER BY month""")
season.show(12)
ps = to_pd(season)
fig, ax = plt.subplots(figsize=(8, 4))
ax.bar(ps.month, ps.fail_pct, color="#9bbb59")
ax.set_xticks(range(1, 13)); ax.set_xlabel("month"); ax.set_ylabel("fail rate %")
ax.set_ylim(ps.fail_pct.min() - 2, ps.fail_pct.max() + 1)
ax.set_title("Fail rate by month of year (2010-2025)")
chart_save(fig, "04_fail_rate_by_month")

rk = to_pd(by_risk)
fig, ax = plt.subplots(figsize=(7, 4))
rk = rk[rk.risk.str.startswith("Risk")]
ax.bar(rk.risk, rk.pass_pct, label="Pass", color="#4f81bd")
ax.bar(rk.risk, rk.cond_pct, bottom=rk.pass_pct, label="Pass w/ Conditions", color="#f79646")
ax.bar(rk.risk, rk.fail_pct, bottom=rk.pass_pct + rk.cond_pct, label="Fail", color="#c0504d")
ax.set_ylabel("% of conclusive inspections"); ax.legend(loc="lower right")
ax.set_title("Outcome mix by risk category")
chart_save(fig, "05_outcomes_by_risk")

# ----------------------------------------------------------------------------
banner("PART 4.4  FINDINGS (numbers from the queries above)")
yr = py.set_index("year")
pre = py[(py.year >= 2010) & (py.year <= 2017)].fail_rate_pct.mean()
post = py[(py.year >= 2019) & (py.year <= 2025)].fail_rate_pct.mean()
toplift = lift.first()
top1 = top.orderBy(F.desc("inspections_cited")).first()
cond_pre = py[(py.year >= 2010) & (py.year <= 2017)].cond_rate_pct.mean()
peak = py.loc[py.cond_rate_pct.idxmax()]
rk_low = rk[rk.risk == "Risk 3 (Low)"].iloc[0]
rk_high = rk[rk.risk == "Risk 1 (High)"].iloc[0]
findings = [
    f"F1 The fail rate is stable (avg {pre:.1f}% in 2010-2017 vs {post:.1f}% in 2019-2025), but "
    f"'Pass w/ Conditions' jumped from avg {cond_pre:.1f}% (2010-2017) to a peak of "
    f"{peak.cond_rate_pct:.1f}% in {int(peak.year)} and fell back to {yr.loc[2025, 'cond_rate_pct']:.1f}% "
    f"in 2025; the jump coincides with the new violation code introduced in Jul 2018.",
    f"F5 Low-risk establishments fail MORE often: Risk 3 (Low) fail rate {rk_low.fail_pct:.1f}% vs "
    f"Risk 1 (High) {rk_high.fail_pct:.1f}%, although high-risk places get more violations per visit "
    f"({rk_high.avg_violations:.2f} vs {rk_low.avg_violations:.2f}).",
    f"F2 Most cited violation since Jul 2018 is #{top1.violation_no} ({top1.description[:50]}), "
    f"found in {top1.pct_of_fails:.1f}% of failed and {top1.pct_of_passes:.1f}% of passed inspections; "
    f"the strongest failure signal is #{toplift.violation_no} ({toplift.description[:45]}) "
    f"with lift {toplift.fail_lift}x.",
    f"F3 Failed inspections carry {k.avg_viol_fail:.2f} violations on average vs "
    f"{k.avg_viol:.2f} overall; after a failure the next visit comes after a median of "
    f"{k6.median_days} days and {100 * k6.next_pass:.1f}% of them pass.",
    f"F4 Location matters: among ZIPs with >= 1,000 inspections the fail rate ranges from "
    f"{zr[0]:.1f}% to {zr[1]:.1f}%.",
]
for f_ in findings:
    print(" *", f_)
metrics["findings"] = findings
metrics["by_year"] = py.to_dict(orient="records")
save_metrics("part4_metrics", metrics)
spark.stop()
print("\nPART 4 DONE")
