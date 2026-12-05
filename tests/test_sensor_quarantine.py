"""Sensor quarantine (src/gold/sensor_quarantine.py) on hand-made stations and days."""

from datetime import date, datetime, timedelta, timezone

from pyspark.sql import functions as F

from src.gold import sensor_quarantine as sq

SCHEMA = "location_id long, parameter string, local_date date, value double, lat double, lon double"
D0 = date(2025, 1, 1)
CITY = [(2, 21.00, 105.80), (3, 21.05, 105.85), (4, 20.95, 105.75)]   # within ~10 km of station 1


def day(i):
    return D0 + timedelta(days=i)


def periods(spark, rows, **kw):
    rules = sq.RULES | {"min_overlap": 0} | kw     # hand-made series are shorter than the 30-day overlap
    daily = spark.createDataFrame(rows, SCHEMA)
    sig = sq.day_signals(sq.neighbour_context(daily, rules), rules)
    return [r.asDict() for r in sq.find_periods(sig, rules).orderBy("location_id", "start_date").collect()]


def city_days(n, value):
    """Neighbour days around value; real daily means never repeat exactly, so neither do these."""
    return [(i, "pm25", day(d), value + d + i / 10, la, lo) for d in range(n) for i, la, lo in CITY]


def test_stuck_period_includes_lower_days_and_ends_when_the_sensor_recovers(spark):
    # station 1: normal, then stuck high for days 3..9 (day 6 only 180, still 6x the city), then normal
    own = {0: 20, 1: 22, 2: 19, 3: 900, 4: 1100, 5: 950, 6: 180, 7: 1000, 8: 870, 9: 990, 10: 21, 11: 18}
    rows = [(1, "pm25", day(d), float(v), 21.02, 105.82) for d, v in own.items()] + city_days(12, 30.0)
    [p] = periods(spark, rows)
    assert (p["location_id"], p["start_date"], p["end_date"]) == (1, day(3), day(9))
    assert (p["bad_days"], p["period_days"], p["reason"]) == (6, 7, "neighbour")


def test_one_or_two_opening_days_are_not_extended(spark):
    # a hotspot: one day 6x the city, the days around it 2-3x: only that day goes
    own = {0: 20, 1: 150, 2: 160, 3: 400, 4: 140, 5: 21}
    rows = [(1, "pm25", day(d), float(v), 21.02, 105.82) for d, v in own.items()] + city_days(6, 50.0)
    assert [(p["start_date"], p["end_date"], p["period_days"]) for p in periods(spark, rows)] == [(day(3), day(3), 1)]


def test_holding_run_without_an_opening_day_is_kept(spark):
    # days 0-1 hold (3x the city) but never open; day 6 opens on its own
    own = {0: 150, 1: 160, 2: 20, 3: 21, 4: 19, 5: 22, 6: 900}
    rows = [(1, "pm25", day(d), float(v), 21.02, 105.82) for d, v in own.items()] + city_days(7, 50.0)
    assert [(p["start_date"], p["end_date"]) for p in periods(spark, rows)] == [(day(6), day(6))]


def test_city_wide_episode_is_not_quarantined(spark):
    rows = [(1, "pm25", day(d), 600.0 + 7 * d, 21.02, 105.82) for d in range(5)] + city_days(5, 450.0)
    assert periods(spark, rows) == []


def test_repeated_value_opens_a_period_without_neighbours(spark):
    # a lone station that jumps to the same error value
    vals = [12.0, 986.42, 986.42, 15.0, 986.42, 11.0]
    rows = [(5, "pm25", day(d), v, 19.4, -99.1) for d, v in enumerate(vals)]
    got = periods(spark, rows)
    assert [(p["start_date"], p["end_date"], p["reason"]) for p in got] == \
        [(day(1), day(2), "repeated_value"), (day(4), day(4), "repeated_value")]


def test_lone_high_days_without_repeats_stay(spark):
    rows = [(5, "pm25", day(d), v, 19.4, -99.1) for d, v in enumerate([300.0, 420.5, 310.2])]
    assert periods(spark, rows) == []


def test_gap_longer_than_max_gap_splits_periods(spark):
    own = {0: 900.0, 1: 950.0, 6: 920.0}                      # days 2..5 missing: gap of 5 days
    rows = [(1, "pm25", day(d), v, 21.02, 105.82) for d, v in own.items()] + city_days(7, 30.0)
    got = periods(spark, rows)
    assert [(p["start_date"], p["end_date"]) for p in got] == [(day(0), day(1)), (day(6), day(6))]


def test_neighbours_cross_grid_cells_keep_k_nearest_and_must_share_time(spark):
    on, off = (day(0), day(400)), (day(500), day(900))
    st = spark.createDataFrame([(1, 10.49, 106.49, *on), (2, 10.51, 106.51, *on), (3, 10.51, 106.48, *off),
                                (4, 10.52, 106.50, *on), (5, 10.60, 106.60, *on)],
                               "location_id long, lat double, lon double, first date, last date")
    one = spark.createDataFrame([(1,)], "location_id long")
    pairs = sq.nearest_neighbours(st, one, km=50, k=2, min_overlap=30).collect()
    assert sorted(r.nb_id for r in pairs) == [2, 4]          # 3 is nearest but never active at the same time


def test_apply_quarantine_on_daily_and_hourly(spark):
    per = spark.createDataFrame([(1, "pm25", day(3), day(5))],
                                "location_id long, parameter string, start_date date, end_date date")
    daily = spark.createDataFrame([(1, "pm25", day(d)) for d in range(8)] + [(1, "pm10", day(4)), (2, "pm25", day(4))],
                                  "location_id long, parameter string, local_date date")
    kept = {(r.location_id, r.parameter, r.local_date) for r in sq.apply_quarantine(daily, per).collect()}
    assert (1, "pm25", day(4)) not in kept and (1, "pm25", day(6)) in kept
    assert {(1, "pm10", day(4)), (2, "pm25", day(4))} <= kept and len(kept) == 7

    # hour 00:00 local belongs to the previous day; UTC+7
    t = lambda d, h: datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc)  # noqa: E731
    hourly = spark.createDataFrame([(1, "pm25", t(day(5), 17), 420), (1, "pm25", t(day(5), 18), 420)],
                                   "location_id long, parameter string, hour_utc timestamp, utc_offset_min int")
    h = hourly.withColumn("local_date", sq.hourly_local_date(1))
    left = [r.h for r in sq.apply_quarantine(h, per).select(F.hour("hour_utc").alias("h")).collect()]
    assert left == [18]                     # 01:00 local on day 7 (day 6 label shift) stays


def test_mongo_loader_drops_quarantined_hours_and_days(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from src.serving import load_mongo as lm

    root = tmp_path / "qc"
    (root / "run_id=t" / "periods").mkdir(parents=True)
    pq.write_table(pa.table({"location_id": [1], "parameter": ["pm25"], "start_date": [day(3)], "end_date": [day(5)]}),
                   root / "run_id=t" / "periods" / "p.parquet")
    monkeypatch.setattr(lm, "QC_ROOT", root)
    monkeypatch.setenv(lm.QC_ENV, "t")
    t = lambda d, h: datetime(d.year, d.month, d.day, h)  # noqa: E731
    hourly = pa.record_batch({"location_id": pa.array([1, 1, 2, 1], pa.int64()),
                              "parameter": ["pm25", "pm25", "pm25", "pm10"],
                              "hour_utc": [t(day(5), 17), t(day(5), 18), t(day(4), 0), t(day(4), 0)],
                              "utc_offset_min": [420, 420, 420, 420]})
    kept, n = lm.drop_quarantined(hourly, lm.SPECS["station_hourly_global"])
    assert n == 1 and kept.column("hour_utc").to_pylist()[0] == t(day(5), 18)
    daily = pa.record_batch({"location_id": pa.array([1, 1], pa.int64()), "parameter": ["pm25", "pm25"],
                             "local_date": [day(5), day(6)]})
    kept, n = lm.drop_quarantined(daily, lm.SPECS["station_daily"])
    assert n == 1 and kept.column("local_date").to_pylist() == [day(6)]
