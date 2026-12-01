"""E1: time pandas UDAFs against built-ins on one month of Gold and check the results match.

    Input : gold/station_hourly/year=Y/month=M
    Output: reports/<run>/comparison.json, reports/<run>/plans/<variant>.txt
    Run   : spark-submit --master local[4] --driver-memory 3g src/gold/compare_custom_aggregations.py \
                --run-id custom_aggregations_2026_10 --month 2026-10
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

from pyspark.sql import SparkSession, functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import LAKE
from src.gold import custom_aggregations as ca
from src.gold.silver_union import load_gold_rules, uri


def timed(df, repeat):
    best = None
    for _ in range(repeat):
        t0 = time.time()
        df.write.format("noop").mode("overwrite").save()
        best = min(best or 1e9, time.time() - t0)
    return round(best, 2)


def plan(df):
    return df._jdf.queryExecution().explainString(
        df.sparkSession._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True)
    p.add_argument("--month", required=True, help="YYYY-MM")
    p.add_argument("--parameters", nargs="+", default=["pm25", "pm10"])
    p.add_argument("--locations", type=int, help="only the first N locations (a quick trial)")
    p.add_argument("--repeat", type=int, default=2)
    p.add_argument("--k", type=float, default=5.0, help="outliers: robust standard deviations")
    args = p.parse_args()

    report = LAKE / "reports" / args.run_id
    (report / "plans").mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("custom-aggregations")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    rules = load_gold_rules()
    y, m = map(int, args.month.split("-"))
    hourly = (spark.read.parquet(uri(LAKE / "gold" / "station_hourly" / f"year={y}" / f"month={m}"))
              .filter(F.col("parameter").isin(*args.parameters))
              .select("location_id", "parameter", "hour_utc", "value_mean", "utc_offset_min"))
    if args.locations:
        keep = hourly.select("location_id").distinct().orderBy("location_id").limit(args.locations)
        hourly = hourly.join(F.broadcast(keep), "location_id")
    hourly = hourly.cache()
    rows = hourly.count()
    out = {"run_id": args.run_id, "month": args.month, "parameters": args.parameters, "rows": rows,
           "locations": args.locations, "repeat": args.repeat,
           "spark": {k: spark.conf.get(k, None) for k in ("spark.master", "spark.driver.memory",
                                                          "spark.sql.execution.arrow.maxRecordsPerBatch",
                                                          "spark.sql.shuffle.partitions")},
           "started_utc": datetime.now(timezone.utc).isoformat(), "seconds": {}, "checks": {}}

    variants = {
        "nowcast_builtin": ca.with_nowcast_builtin(hourly, rules),
        "nowcast_udaf": ca.with_nowcast_udaf(hourly, rules),
        "robust_builtin_exact": ca.robust_daily_builtin(hourly),
        "robust_udaf": ca.robust_daily_udaf(hourly),
        "robust_builtin_approx": ca.robust_daily_approx(hourly),
    }
    for name, df in variants.items():
        (report / "plans" / f"{name}.txt").write_text(plan(df), encoding="utf-8")
        out["seconds"][name] = timed(df, args.repeat)
        print(name, out["seconds"][name], flush=True)

    both = ca.with_nowcast_builtin(ca.with_nowcast_udaf(hourly, rules), rules)
    diff = F.abs(F.col("nowcast_udaf") - F.col("nowcast_builtin"))
    out["checks"]["nowcast"] = both.agg(
        F.count("*").alias("rows"), F.count("nowcast_builtin").alias("non_null"),
        F.sum((F.col("nowcast_udaf").isNull() != F.col("nowcast_builtin").isNull()).cast("int")).alias("null_mismatch"),
        F.max(diff).alias("max_abs_diff")).first().asDict()

    keys = ca.KEYS
    u = variants["robust_udaf"].alias("u")
    e = variants["robust_builtin_exact"].alias("e")
    a = variants["robust_builtin_approx"].alias("a")
    j = u.join(e, keys).join(a, keys)
    out["checks"]["robust"] = j.agg(
        F.count("*").alias("station_days"),
        F.max(F.abs(F.col("u.median") - F.col("e.median"))).alias("udaf_vs_exact_max_median_diff"),
        F.max(F.abs(F.col("u.mad") - F.col("e.mad"))).alias("udaf_vs_exact_max_mad_diff"),
        F.avg(F.abs(F.col("a.median") - F.col("e.median"))).alias("approx_mean_median_error"),
        F.max(F.abs(F.col("a.median") - F.col("e.median"))).alias("approx_max_median_error"),
        F.avg(F.abs(F.col("a.mad") - F.col("e.mad"))).alias("approx_mean_mad_error")).first().asDict()

    daily = variants["robust_udaf"]
    outl = ca.outlier_hours(hourly, daily, k=args.k)
    out["checks"]["outliers"] = {"k": args.k, "hours": outl.count(),
                                 "by_parameter": {r["parameter"]: r["count"] for r in
                                                  outl.groupBy("parameter").count().collect()}}
    out["finished_utc"] = datetime.now(timezone.utc).isoformat()
    (report / "comparison.json").write_text(json.dumps(out, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("rows", "seconds", "checks")}, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
