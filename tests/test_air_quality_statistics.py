"""Air quality statistics (src/stats/air_quality_statistics.py) against plain Python on hand-made series."""

from datetime import date, timedelta
from itertools import combinations
import math
import statistics

import pytest
from pyspark.sql import functions as F

from src.stats import air_quality_statistics as st

SCHEMA = "location_id long, local_date date, pm25 double, lat double, country string"


def daily(spark, rows):
    return st.with_region(spark.createDataFrame(rows, SCHEMA))


def test_region_splits_vietnam_at_16_north(spark):
    df = daily(spark, [(1, date(2024, 1, 1), 1.0, 21.0, "VN"), (2, date(2024, 1, 1), 1.0, 10.8, "VN"),
                       (3, date(2024, 1, 1), 1.0, 13.7, "TH")])
    assert {r.location_id: r.region for r in df.collect()} == {1: "VN-North", 2: "VN-South", 3: "TH"}


def test_summarizer_matches_python(spark):
    vals = [12.0, 30.5, 8.25, 41.0, 19.0]
    df = daily(spark, [(1, date(2024, 1, i + 1), v, 10.0, "TH") for i, v in enumerate(vals)])
    r = st.summarize(df).first()
    assert (r.days, r["min"], r["max"]) == (5, 8.25, 41.0)
    assert r["mean"] == pytest.approx(statistics.mean(vals))
    assert r["variance"] == pytest.approx(statistics.variance(vals))


def brute_seasonal_kendall(series):
    """series: {(year, month): x} -> S, var, Sen's slope, computed directly."""
    s, var, slopes = 0, 0.0, []
    for m in {k[1] for k in series}:
        pts = sorted((y, x) for (y, mm), x in series.items() if mm == m)
        n = len(pts)
        var += n * (n - 1) * (2 * n + 5) / 18
        for (y1, x1), (y2, x2) in combinations(pts, 2):
            s += (x2 > x1) - (x2 < x1)
            slopes.append((x2 - x1) / (y2 - y1))
    return s, var, statistics.median(slopes)


def test_seasonal_kendall_matches_brute_force(spark):
    # 7 years, months 1 and 7; a gap in 2019 for month 7; noise so signs differ
    series = {(y, m): 20 + 1.5 * (y - 2016) + (6 if m == 1 else 0) + ((y * 7 + m) % 5 - 2) * 1.3
              for y in range(2016, 2023) for m in (1, 7) if not (y == 2019 and m == 7)}
    monthly = spark.createDataFrame([(1, "TH", y, m, x, 20) for (y, m), x in series.items()],
                                    "location_id long, region string, year int, month int, x double, days long")
    r = st.seasonal_kendall(monthly, min_years=5).first()
    s, var, slope = brute_seasonal_kendall(series)
    assert (r.s, r.years) == (s, 7)
    assert r.var_s == pytest.approx(var)
    assert r.sen_slope == pytest.approx(slope)
    assert r.z == pytest.approx((s - math.copysign(1, s)) / math.sqrt(var))
    assert r.trend == "up"


def test_seasonal_kendall_needs_min_years(spark):
    monthly = spark.createDataFrame([(1, "TH", y, 1, float(y), 20) for y in range(2020, 2024)],
                                    "location_id long, region string, year int, month int, x double, days long")
    assert st.seasonal_kendall(monthly, min_years=5).count() == 0


def test_exceedance_counts_days_and_annual_means(spark):
    d0 = date(2024, 1, 1)
    rows = [(1, d0 + timedelta(days=i), v, 10.0, "TH") for i, v in enumerate([10.0, 20.0, 60.0, 14.0])]
    rows += [(2, d0 + timedelta(days=i), 4.0, 10.0, "TH") for i in range(3)]       # 3 days: no annual mean
    r = st.exceedance(daily(spark, rows), min_days_year=4).first()
    assert r.station_days == 7
    assert r.days_over_who_24h == pytest.approx(2 / 7)
    assert r.days_over_qcvn_24h == pytest.approx(1 / 7)
    assert (r.station_years, r.stations_over_who_annual, r.stations_over_qcvn_annual) == (1, 1.0, 1.0)


def test_autocorrelation_of_an_alternating_series(spark):
    # month means removed first; alternating anomalies give r = -1 at lag 1 and +1 at lag 2
    d0 = date(2024, 3, 1)
    rows = [(1, d0 + timedelta(days=i), 30.0 + (5 if i % 2 else -5), 10.0, "TH") for i in range(30)]
    r = {x.k: x.r for x in st.autocorrelation(daily(spark, rows), max_lag=2, min_pairs=10).collect()}
    assert r[1] == pytest.approx(-1.0)
    assert r[2] == pytest.approx(1.0)


def test_pollutant_correlation_needs_every_pollutant_valid(spark):
    cols = [f"{p}_{s}" for p in st.POLLUTANTS for s in ("mean", "valid")]
    base = [1.0, 2.0, 3.0, 4.0]
    rows = [tuple(v for p in st.POLLUTANTS for v in ((x * (1 + st.POLLUTANTS.index(p))), True)) for x in base]
    rows.append(tuple(v for p in st.POLLUTANTS for v in (99.0, p != "o3")))      # o3 invalid: left out
    df = spark.createDataFrame(rows, ", ".join(f"{c} {'double' if c.endswith('mean') else 'boolean'}"
                                               for c in cols))
    n, m = st.pollutant_correlation(df, "pearson")
    assert n == 4
    assert all(v == pytest.approx(1.0) for row in m for v in row)
