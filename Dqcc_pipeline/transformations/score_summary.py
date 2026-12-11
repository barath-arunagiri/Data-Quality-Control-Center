# DQCC — Scheduled Score Summary (Spark Declarative Pipeline)
#
# Weighted DQ score per scheduled run, per table and overall, using the catalogue
# formula (DQCC_03 section 6): pass = full weight, warning = half weight,
# fail = 0, execution_error excluded from numerator and denominator (D1/D3).

from pyspark import pipelines as dp
from pyspark.sql import functions as F

RESULTS = "dqcc.dqcc_results.scheduled_monitor_results"

SUMMARY_COLS = (
    "run_date", "run_id", "scope", "table_name", "checks_total", "checks_pass",
    "checks_warning", "checks_fail", "checks_error", "total_weight",
    "earned_weight", "score",
)


def _with_score(df):
    return df.withColumn(
        "score",
        F.when(F.col("total_weight") > 0,
               F.round(F.col("earned_weight") / F.col("total_weight") * 100, 1)),
    )


@dp.materialized_view(
    name="dqcc.dqcc_results.scheduled_score_summary",
    comment=(
        "Per-run weighted DQ scores for scheduled runs: one row per table per run "
        "(scope='table') plus one overall row (scope='overall'). Formula per "
        "DQCC_03 section 6; execution_error checks excluded from the denominator."
    ),
)
def scheduled_score_summary():
    r = spark.read.table(RESULTS)

    # DECIMAL, not DOUBLE: SUM over DOUBLE is non-deterministic, which blocks
    # incremental refresh and forces a full recompute of this view.
    credit = (
        F.when(F.col("status") == "pass", F.lit(1.0))
        .when(F.col("status") == "warning", F.lit(0.5))
        .when(F.col("status") == "fail", F.lit(0.0))
    ).cast("decimal(6,2)")
    scored = r.select(
        "run_date", "run_id", "table_name", "status", "weight",
        (credit * F.col("weight").cast("decimal(10,2)")).alias("earned"),
    )

    scorable = F.col("status") != "execution_error"
    per_table = scored.groupBy("run_date", "run_id", "table_name").agg(
        F.count(F.lit(1)).alias("checks_total"),
        F.sum(F.when(F.col("status") == "pass", 1).otherwise(0)).alias("checks_pass"),
        F.sum(F.when(F.col("status") == "warning", 1).otherwise(0)).alias("checks_warning"),
        F.sum(F.when(F.col("status") == "fail", 1).otherwise(0)).alias("checks_fail"),
        F.sum(F.when(~scorable, 1).otherwise(0)).alias("checks_error"),
        F.sum(F.when(scorable, F.col("weight")).otherwise(F.lit(0))).alias("total_weight"),
        F.coalesce(F.sum(F.col("earned")), F.lit(0.0)).alias("earned_weight"),
    )

    overall = per_table.groupBy("run_date", "run_id").agg(
        F.sum("checks_total").alias("checks_total"),
        F.sum("checks_pass").alias("checks_pass"),
        F.sum("checks_warning").alias("checks_warning"),
        F.sum("checks_fail").alias("checks_fail"),
        F.sum("checks_error").alias("checks_error"),
        F.sum("total_weight").alias("total_weight"),
        # cast before SUM so this aggregation is incrementalizable too
        F.round(F.sum(F.col("earned_weight").cast("decimal(20,4)")), 1)
        .cast("double")
        .alias("earned_weight"),
    ).withColumn("table_name", F.lit("(overall)"))

    tables = _with_score(per_table).withColumn("scope", F.lit("table"))
    totals = _with_score(overall).withColumn("scope", F.lit("overall"))

    return tables.select(*SUMMARY_COLS).unionByName(
        totals.select("run_date", "run_id", "scope", "table_name",
                      "checks_total", "checks_pass", "checks_warning", "checks_fail",
                      "checks_error", "total_weight", "earned_weight", "score")
    )
