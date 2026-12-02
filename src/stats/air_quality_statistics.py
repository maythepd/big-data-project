"""PM2.5 statistics and time series on Gold daily tables, per country (Spark only).

Gold station_daily + station_daily_aqi + station countries -> LAKE/reports/<run-id>/
(stats.json, station_trends.parquet): Summarizer, Correlation, seasonal profile,
seasonal Kendall trend + Sen's slope, WHO / QCVN exceedance, autocorrelation.

    spark-submit --master local[2] --driver-memory 2g src/stats/air_quality_statistics.py
"""
import argparse
from datetime import date
import json
import math
from pathlib import Path
import sys
import time

from pyspark import StorageLevel
from pyspark.ml.functions import array_to_vector, vector_to_array
from pyspark.ml.stat import Correlation, Summarizer
from pyspark.sql import SparkSession, Window, functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import DIM_DIR, LAKE  # noqa: E402
from src.gold.sensor_quarantine import apply_quarantine, current_run, load_periods  # noqa: E402
from src.gold.silver_union import uri  # noqa: E402

# 24-hour and annual PM2.5 limits, µg/m³
LIMITS = {"who_24h": 15.0, "who_annual": 5.0, "qcvn_24h": 50.0, "qcvn_annual": 25.0}
POLLUTANTS = ["pm25", "pm10", "no2", "o3", "co"]
Z_95 = 1.959964


def with_region(df):
    """Country code, with Vietnam split at 16° N (north / south)."""
    return df.withColumn("region", F.when(F.col("country") != "VN", F.col("country"))
                         .when(F.col("lat") >= 16, "VN-North").otherwise("VN-South"))


def daily_pm25(spark, start, end, countries):
    """Valid local-day PM2.5 means of the stations that have a country."""
    d = (spark.read.parquet(uri(LAKE / "gold" / "station_daily"))
         .filter(F.col("year").between(start.year, end.year))
         .filter((F.col("parameter") == "pm25") & F.col("day_valid")
                 & (F.col("local_date") >= F.lit(start)) & (F.col("local_date") < F.lit(end)))
         .select("location_id", "local_date", F.col("value_mean").alias("pm25"), "lat"))
    return with_region(d.join(F.broadcast(countries), "location_id"))


def summarize(daily):
    """Summarizer metrics of daily PM2.5 per region and year."""
    s = Summarizer.metrics("count", "mean", "variance", "min", "max")
    v = daily.withColumn("x", array_to_vector(F.array("pm25"))).withColumn("year", F.year("local_date"))
    out = v.groupBy("region", "year").agg(s.summary(F.col("x")).alias("s"))
    return out.select("region", "year", F.col("s.count").alias("days"),
                      *[vector_to_array(F.col(f"s.{m}"))[0].alias(m) for m in ("mean", "variance", "min", "max")])


def pollutant_correlation(daily_aqi, method):
    """Correlation matrix of daily means on station-days where all POLLUTANTS are valid."""
    cols = [f"{p}_mean" for p in POLLUTANTS]
    ok = daily_aqi
    for p in POLLUTANTS:
        ok = ok.filter(F.col(f"{p}_valid") & F.col(f"{p}_mean").isNotNull())
    v = ok.select(array_to_vector(F.array(*cols)).alias("x"))
    n = v.count()
    if n < 2:
        return n, None
    return n, Correlation.corr(v, "x", method).head()[0].toArray().tolist()


def seasonal_profile(daily):
    """Mean PM2.5 per region and calendar month, over all years."""
    return (daily.groupBy("region", F.month("local_date").alias("month"))
            .agg(F.avg("pm25").alias("mean"), F.count("*").alias("days")))


def monthly_means(daily, min_days):
    return (daily.groupBy("location_id", "region", F.year("local_date").alias("year"),
                          F.month("local_date").alias("month"))
            .agg(F.avg("pm25").alias("x"), F.count("*").alias("days"))
            .filter(F.col("days") >= min_days))


def seasonal_kendall(monthly, min_years):
    """Seasonal Mann-Kendall S, variance, Z and Sen's slope per station (no tie correction)."""
    a, b = monthly.alias("a"), monthly.alias("b")
    pairs = (a.join(b, (F.col("a.location_id") == F.col("b.location_id"))
                    & (F.col("a.month") == F.col("b.month")) & (F.col("a.year") < F.col("b.year")))
             .select(F.col("a.location_id").alias("location_id"),
                     F.signum(F.col("b.x") - F.col("a.x")).alias("sgn"),
                     ((F.col("b.x") - F.col("a.x")) / (F.col("b.year") - F.col("a.year"))).alias("slope")))
    n = F.col("n").cast("double")
    var = (monthly.groupBy("location_id", "month").agg(F.count("*").alias("n"))
           .groupBy("location_id").agg(F.sum(n * (n - 1) * (2 * n + 5) / 18).alias("var_s")))
    years = (monthly.groupBy("location_id", "region")
             .agg(F.countDistinct("year").alias("years"), F.min("year").alias("first_year"),
                  F.max("year").alias("last_year"), F.median("x").alias("level")))
    s = pairs.groupBy("location_id").agg(F.sum("sgn").alias("s"), F.median("slope").alias("sen_slope"),
                                         F.count("*").alias("pairs"))
    z = (F.when(F.col("var_s") > 0, (F.col("s") - F.signum("s")) / F.sqrt("var_s")).otherwise(0.0))
    return (years.filter(F.col("years") >= min_years).join(s, "location_id").join(var, "location_id")
            .withColumn("z", z)
            .withColumn("trend", F.when(F.col("z") > Z_95, "up").when(F.col("z") < -Z_95, "down").otherwise("none"))
            .withColumn("slope_pct", 100 * F.col("sen_slope") / F.col("level")))


def exceedance(daily, min_days_year):
    """Share of station-days and station-years above the WHO and QCVN PM2.5 limits, per region and year."""
    d = daily.withColumn("year", F.year("local_date"))
    days = d.groupBy("region", "year").agg(
        F.count("*").alias("station_days"),
        F.avg((F.col("pm25") > LIMITS["who_24h"]).cast("int")).alias("days_over_who_24h"),
        F.avg((F.col("pm25") > LIMITS["qcvn_24h"]).cast("int")).alias("days_over_qcvn_24h"))
    annual = (d.groupBy("region", "year", "location_id").agg(F.avg("pm25").alias("m"), F.count("*").alias("n"))
              .filter(F.col("n") >= min_days_year)
              .groupBy("region", "year").agg(
                  F.count("*").alias("station_years"),
                  F.avg((F.col("m") > LIMITS["who_annual"]).cast("int")).alias("stations_over_who_annual"),
                  F.avg((F.col("m") > LIMITS["qcvn_annual"]).cast("int")).alias("stations_over_qcvn_annual")))
    return days.join(annual, ["region", "year"], "left")


def autocorrelation(daily, max_lag, min_pairs):
    """Per-station correlation of deseasonalised daily PM2.5 with itself k days later, k = 1..max_lag."""
    w = Window.partitionBy("location_id", F.month("local_date"))
    anom = (daily.withColumn("z", F.col("pm25") - F.avg("pm25").over(w))
            .select("location_id", "region", F.datediff("local_date", F.lit("1970-01-01")).alias("d"), "z"))
    lags = daily.sparkSession.range(1, max_lag + 1).select(F.col("id").cast("int").alias("k"))
    later = anom.select("location_id", F.col("d").alias("t"), F.col("z").alias("z2"))
    x = (anom.crossJoin(F.broadcast(lags)).withColumn("t", F.col("d") + F.col("k"))
         .join(later, ["location_id", "t"]))
    return (x.groupBy("location_id", "region", "k").agg(F.corr("z", "z2").alias("r"), F.count("*").alias("n"))
            .filter(F.col("n") >= min_pairs))


def p_value(z):
    return math.erfc(abs(z) / math.sqrt(2))


def rows(df):
    out = []
    for r in df.collect():
        out.append({k: (round(v, 4) if isinstance(v, float) else v) for k, v in r.asDict().items()})
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", default="air_quality_stats_world")
    p.add_argument("--start", default="2016-01-01")
    p.add_argument("--end", default="2026-12-01", help="exclusive")
    p.add_argument("--countries", default=str(DIM_DIR / "openaq_locations_world.parquet"),
                   help="location_id -> country_code (fetch_region_locations.py)")
    p.add_argument("--min-month-days", type=int, default=15, help="valid days for a monthly mean")
    p.add_argument("--min-years", type=int, default=5, help="years a station needs for a trend")
    p.add_argument("--min-year-days", type=int, default=183, help="valid days for an annual mean")
    p.add_argument("--max-lag", type=int, default=7)
    p.add_argument("--min-pairs", type=int, default=100)
    p.add_argument("--no-quarantine", action="store_true", help="keep the days sensor_quarantine.py marks")
    args = p.parse_args()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    report = LAKE / "reports" / args.run_id
    report.mkdir(parents=True, exist_ok=True)
    timings, t0 = {}, time.time()

    spark = (SparkSession.builder.appName("OpenAQ-AirQualityStats")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "32")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    def step(name, fn):
        t = time.time()
        out = fn()
        timings[name] = round(time.time() - t, 1)
        print(f"{name}: {timings[name]} s", flush=True)
        return out

    countries = (spark.read.parquet(uri(Path(args.countries)))
                 .select("location_id", F.col("country_code").alias("country")))
    daily = daily_pm25(spark, start, end, countries)
    periods = None if args.no_quarantine else load_periods(spark).filter(F.col("parameter") == "pm25")
    if periods is not None:
        daily = apply_quarantine(daily, periods)
    daily = daily.persist(StorageLevel.MEMORY_AND_DISK)
    result = {"run_id": args.run_id, "start": args.start, "end": args.end, "limits": LIMITS,
              "quarantine_run": None if args.no_quarantine else current_run()}
    result["input"] = step("input", lambda: {"station_days": daily.count(),
                                             "stations": daily.select("location_id").distinct().count()})

    result["summary"] = step("summarizer", lambda: rows(summarize(daily).orderBy("region", "year")))

    aqi = (spark.read.parquet(uri(LAKE / "gold" / "station_daily_aqi"))
           .filter(F.col("year").between(start.year, end.year))
           .filter((F.col("local_date") >= F.lit(start)) & (F.col("local_date") < F.lit(end)))
           .join(F.broadcast(countries), "location_id"))
    if periods is not None:
        aqi = apply_quarantine(aqi, periods)     # station_daily_aqi has no parameter column: whole day
    corr = {}
    for scope, df in (("vn", aqi.filter(F.col("country") == "VN")), ("world", aqi)):
        for method in ("pearson", "spearman"):
            n, m = step(f"correlation_{scope}_{method}", lambda: pollutant_correlation(df, method))
            corr[f"{scope}_{method}"] = {"station_days": n, "columns": POLLUTANTS,
                                         "matrix": m and [[round(v, 3) for v in r] for r in m]}
    result["correlation"] = corr

    result["seasonal_profile"] = step("seasonal_profile",
                                      lambda: rows(seasonal_profile(daily).orderBy("region", "month")))

    trends = step("seasonal_kendall", lambda: seasonal_kendall(
        monthly_means(daily, args.min_month_days), args.min_years).toPandas())
    trends["p_value"] = trends["z"].map(p_value)
    trends.to_parquet(report / "station_trends.parquet", index=False)
    by_region = (trends.groupby("region")
                 .agg(stations=("location_id", "size"), up=("trend", lambda t: int((t == "up").sum())),
                      down=("trend", lambda t: int((t == "down").sum())),
                      median_slope=("sen_slope", "median"), median_slope_pct=("slope_pct", "median"))
                 .round(3).reset_index())
    result["trend"] = by_region.to_dict("records")

    result["exceedance"] = step("exceedance", lambda: rows(
        exceedance(daily, args.min_year_days).orderBy("region", "year")))

    acf = autocorrelation(daily, args.max_lag, args.min_pairs)
    result["autocorrelation"] = step("autocorrelation", lambda: rows(
        acf.groupBy("region", "k").agg(F.count("*").alias("stations"), F.median("r").alias("median_r"))
        .orderBy("region", "k")))

    timings["total"] = round(time.time() - t0, 1)
    result["timings_s"] = timings
    (report / "stats.json").write_text(json.dumps(result, indent=1, default=str))
    print(f"wrote {report}/stats.json in {timings['total']} s", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
