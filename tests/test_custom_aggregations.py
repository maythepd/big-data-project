"""Custom aggregations (src/gold/custom_aggregations.py): the pandas UDAFs give the same numbers as
the built-in versions Gold uses, on hand-made hourly series."""

from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import functions as F

from src.gold import custom_aggregations as ca

T0 = datetime(2026, 10, 1, tzinfo=timezone.utc)   # aware: naive datetimes go through the machine's zone


def hour_index():
    return ((F.unix_timestamp("hour_utc") - int(T0.timestamp())) / 3600).cast("int")
SCHEMA = "location_id long, parameter string, hour_utc timestamp, value_mean double, utc_offset_min int"


def hourly(spark, series, location=1, parameter="pm25", offset=0):
    """series: {hour index: value}; missing hours are simply absent, as in Gold."""
    return spark.createDataFrame([(location, parameter, T0 + timedelta(hours=h), float(v), offset)
                                  for h, v in series.items()], SCHEMA)


def nowcasts(df, rules):
    both = ca.with_nowcast_builtin(ca.with_nowcast_udaf(df, rules), rules)
    return [(r["h"], r["nowcast_udaf"], r["nowcast_builtin"])
            for r in both.withColumn("h", hour_index()).orderBy("location_id", "h").collect()]


def test_nowcast_udaf_matches_the_builtin(spark, rules):
    # a rising series with a gap: hours 5 and 6 missing
    series = {h: 10 + 3 * h for h in range(20) if h not in (5, 6)}
    series.update({14: 80.0, 15: 120.0})
    df = hourly(spark, series).unionByName(hourly(spark, {h: 0.0 for h in range(4)}, location=2))
    for t, udaf, builtin in nowcasts(df, rules):
        assert (udaf is None) == (builtin is None), t
        if udaf is not None:
            assert udaf == pytest.approx(builtin, rel=1e-12), t


def test_nowcast_is_null_without_two_of_the_three_recent_hours(spark, rules):
    df = hourly(spark, {0: 20, 1: 22, 2: 24, 5: 30})          # at hour 5: only 1 of hours 3-5
    got = {r[0]: r[1] for r in nowcasts(df, rules)}
    assert got[5] is None
    assert got[2] is not None


def test_robust_daily_udaf_matches_exact_builtin(spark):
    day = {h: v for h, v in enumerate([12, 14, 13, 15, 400, 14, 13, 12, 16, 15, 14, 13])}   # one spike
    df = hourly(spark, day).unionByName(hourly(spark, {h: 5.0 + (h % 2) for h in range(24)}, location=2))
    udaf = {(r["location_id"], r["local_date"]): r for r in ca.robust_daily_udaf(df).collect()}
    built = {(r["location_id"], r["local_date"]): r for r in ca.robust_daily_builtin(df).collect()}
    assert udaf.keys() == built.keys()
    for k in udaf:
        assert udaf[k]["hours"] == built[k]["hours"]
        assert udaf[k]["median"] == pytest.approx(built[k]["median"])
        assert udaf[k]["mad"] == pytest.approx(built[k]["mad"])
    first = udaf[(1, T0.date())]
    assert (first["median"], first["mad"]) == (14.0, 1.0)                    # the 400 spike does not move them


def test_outlier_hours_finds_the_spike_only(spark):
    day = {h: 12.0 + (h % 3) for h in range(24)}
    day[7] = 400.0
    df = hourly(spark, day)
    assert [r["h"] for r in ca.outlier_hours(df, ca.robust_daily_udaf(df)).withColumn("h", hour_index()).collect()] == [7]


def test_local_day_uses_the_station_offset(spark):
    df = hourly(spark, {17: 10.0}, offset=7 * 60)                           # 17:00 UTC = 00:00 next day +07
    assert ca.local_day(df).first()["local_date"] == (T0 + timedelta(days=1)).date()
