"""Grouped-aggregate pandas UDFs (NowCast, median, MAD) and their built-in equivalents.

Compared for result and speed in compare_custom_aggregations.py; see
docs/spark-custom-aggregation-and-cbo.md.
"""
import numpy as np
import pandas as pd
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DoubleType, LongType

HOUR = 3600
MAD_SCALE = 1.4826          # MAD * 1.4826 estimates the standard deviation of normal data


def nowcast_udaf(hours=12, min_weight=0.5, recent_hours=3, recent_min=2):
    @F.pandas_udf(DoubleType())
    def nowcast(t: pd.Series, c: pd.Series) -> float:
        """One window frame: epoch seconds and hourly means of the last `hours` hours."""
        ok = c.notna()
        t, c = t[ok].to_numpy(), c[ok].to_numpy(dtype="float64")
        if len(c) == 0:
            return np.nan
        ago = (t.max() - t) // HOUR
        if np.count_nonzero(ago < recent_hours) < recent_min:
            return np.nan
        cmax = c.max()
        w = 1.0 if cmax <= 0 else max(c.min() / cmax, min_weight)
        weights = np.power(w, ago)
        return float((weights * c).sum() / weights.sum())
    return nowcast


def with_nowcast_udaf(hourly, rules, col="nowcast_udaf"):
    """hourly (location_id, parameter, hour_utc, value_mean) + NowCast from the UDAF."""
    nc = rules["nowcast"]
    w = (Window.partitionBy("location_id", "parameter").orderBy("t")
         .rangeBetween(-(nc["hours"] - 1) * HOUR, 0))
    udaf = nowcast_udaf(nc["hours"], nc["min_weight"], nc["recent_hours"], nc["recent_min"])
    out = hourly.withColumn("t", F.unix_timestamp("hour_utc"))
    out = out.withColumn(col, udaf("t", "value_mean").over(w))
    return out.withColumn(col, F.when(~F.isnan(col), F.col(col))).drop("t")      # NaN -> null


def with_nowcast_builtin(hourly, rules, col="nowcast_builtin"):
    """The production NowCast (collect_list over the window + aqi.nowcast), for comparison."""
    from src.gold import aqi
    nc = rules["nowcast"]
    w = (Window.partitionBy("location_id", "parameter").orderBy("t")
         .rangeBetween(-(nc["hours"] - 1) * HOUR, 0))
    out = hourly.withColumn("t", F.unix_timestamp("hour_utc"))
    recent = F.collect_list(F.struct("t", F.col("value_mean").alias("c"))).over(w)
    values = F.transform("_recent", lambda x: F.struct(((F.col("t") - x["t"]) / HOUR).cast("int").alias("ago"),
                                                        x["c"].alias("c")))
    return (out.withColumn("_recent", recent).withColumn("_values", values)
            .withColumn(col, aqi.nowcast(F.col("_values"), rules)).drop("_recent", "_values", "t"))


@F.pandas_udf(LongType())
def count_udaf(x: pd.Series) -> int:
    """count() as a pandas UDAF: Spark does not mix pandas UDAFs with built-in aggregates."""
    return int(x.notna().sum())


@F.pandas_udf(DoubleType())
def median_udaf(x: pd.Series) -> float:
    return float(x.median()) if x.notna().any() else np.nan


@F.pandas_udf(DoubleType())
def mad_udaf(x: pd.Series) -> float:
    """Median absolute deviation from the group's own median, in one pass over the group."""
    x = x.dropna().to_numpy(dtype="float64")
    if len(x) == 0:
        return np.nan
    return float(np.median(np.abs(x - np.median(x))))


def local_day(df):
    """Station-local calendar day from hour_utc and utc_offset_min (as the Gold daily tables)."""
    return df.withColumn("local_date", F.to_date(
        F.timestamp_seconds(F.unix_timestamp("hour_utc") + F.coalesce("utc_offset_min", F.lit(0)) * 60)))


KEYS = ["location_id", "parameter", "local_date"]


def robust_daily_udaf(hourly):
    """Per station, parameter and local day: hours, median and MAD from the two UDAFs."""
    return (local_day(hourly).groupBy(*KEYS)
            .agg(count_udaf("value_mean").alias("hours"), median_udaf("value_mean").alias("median"),
                 mad_udaf("value_mean").alias("mad")))


def robust_daily_builtin(hourly):
    """Same result with built-ins: exact median over a window, then the median of |x - median|."""
    d = local_day(hourly)
    d = d.withColumn("_med", F.median("value_mean").over(Window.partitionBy(*KEYS)))
    return (d.groupBy(*KEYS)
            .agg(F.count("value_mean").alias("hours"), F.first("_med").alias("median"),
                 F.median(F.abs(F.col("value_mean") - F.col("_med"))).alias("mad")))


def robust_daily_approx(hourly, accuracy=10000):
    """Cheaper approximation: percentile_approx for both passes (two aggregations and a join)."""
    d = local_day(hourly)
    med = d.groupBy(*KEYS).agg(F.count("value_mean").alias("hours"),
                               F.percentile_approx("value_mean", 0.5, accuracy).alias("median"))
    return (d.join(med, KEYS).groupBy(*KEYS, "hours", "median")
            .agg(F.percentile_approx(F.abs(F.col("value_mean") - F.col("median")), 0.5, accuracy).alias("mad")))


def outlier_hours(hourly, daily, k=5.0, min_hours=12):
    """Hours further than k robust standard deviations from their day's median."""
    d = local_day(hourly).join(daily.filter(F.col("hours") >= min_hours), KEYS)
    spread = F.col("mad") * MAD_SCALE
    return d.filter((spread > 0) & (F.abs(F.col("value_mean") - F.col("median")) > k * spread))
