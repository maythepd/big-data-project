"""Package C: hourly windows and the stream R14 state give the batch answers on small series."""
from datetime import datetime, timedelta, timezone

import pandas as pd
from pyspark.sql import functions as F

from src.silver import rules as batch_rules
from src.streaming.stateful_flags import SensorFlags, make_flagger
from src.streaming.stream_windows import hourly, station_totals, top_stations

T0 = datetime(2026, 10, 10, tzinfo=timezone.utc)
MS = lambda dt: int(dt.timestamp() * 1000)


class FakeState:
    def __init__(self, watermark=0):
        self.value, self.timed_out, self.timeout, self.wm = None, False, None, watermark

    exists = property(lambda self: self.value is not None)
    get = property(lambda self: self.value)
    hasTimedOut = property(lambda self: self.timed_out)

    def update(self, v):
        self.value = v

    def remove(self):
        self.value = None

    def setTimeoutTimestamp(self, ms):
        self.timeout = ms

    def getCurrentWatermarkMs(self):
        return self.wm


def batch(rows):
    return [pd.DataFrame(rows, columns=["sensors_id", "parameter", "station_id", "event_time", "value"])]


def run(flag, key, state, rows):
    return pd.concat(list(flag(key, batch(rows), state)) or [pd.DataFrame()], ignore_index=True)


def test_flatline_across_batches_matches_the_batch_rule(spark, silver_rules):
    # 30 hourly readings of one value, then a change; split over three micro-batches
    values = [12.0] * 30 + [13.0]
    rows = [(7, "pm25", "openaq-1", T0 + timedelta(hours=h), v) for h, v in enumerate(values)]
    flag, state = make_flagger(silver_rules), FakeState()
    out = pd.concat([run(flag, (7, "pm25"), state, rows[a:b]) for a, b in [(0, 10), (10, 26), (26, 31)]])
    closed = out[out.event == "close"].iloc[0]
    assert (closed.kind, closed.readings) == ("held", 30)
    assert closed.end - closed.start == pd.Timedelta(hours=29)
    assert set(out.event) == {"open", "close"}

    df = spark.createDataFrame([(7, "pm25", t, v) for _, _, _, t, v in rows],
                               "sensors_id long, parameter string, datetime_utc timestamp, value double")
    flagged = batch_rules.flatline_kind(df, silver_rules).where("flatline_kind IS NOT NULL").count()
    assert flagged == closed.readings


def test_microsecond_timestamps_as_spark_sends_them(silver_rules):
    rows = [(7, "pm25", "openaq-1", T0 + timedelta(hours=h), 4.0) for h in range(26)]
    frame = batch(rows)[0]
    frame["event_time"] = frame.event_time.dt.tz_localize(None).astype("datetime64[us]")
    out = pd.concat(list(make_flagger(silver_rules)((7, "pm25"), [frame], FakeState())))
    assert list(out.event) == ["open"] and out.readings.iloc[0] == 26


def test_short_run_is_not_flagged(silver_rules):
    rows = [(7, "pm25", "openaq-1", T0 + timedelta(hours=h), 5.0) for h in range(10)]
    out = run(make_flagger(silver_rules), (7, "pm25"), FakeState(), rows)
    assert out.empty


def test_spike_reading_and_out_of_order_rows(silver_rules):
    f = SensorFlags((7, "pm25"), None, silver_rules)
    for minute, v in [(0, 10.0), (15, 11.0), (30, 10.0), (45, 900.0)]:
        f.add(MS(T0 + timedelta(minutes=minute)), v, "openaq-1")
    f.add(MS(T0 + timedelta(minutes=20)), 10.0, "openaq-1")       # behind the sensor's last reading
    f.add(MS(T0 + timedelta(hours=1)), 10.0, "openaq-1")          # next hour closes the first
    spikes = [r for r in f.out if r["flag"] == "spike"]
    assert [(r["kind"], r["value"]) for r in spikes] == [("reading", 900.0)]
    assert f.s["skipped"] == 1


def test_timeout_closes_the_run_and_forgets_the_sensor(silver_rules):
    rows = [(7, "pm25", "openaq-1", T0 + timedelta(hours=h), 3.0) for h in range(26)]
    flag, state = make_flagger(silver_rules), FakeState()
    run(flag, (7, "pm25"), state, rows)
    assert state.timeout == MS(T0 + timedelta(hours=25 + 3))
    state.timed_out = True
    out = run(flag, (7, "pm25"), state, [])
    assert list(out.event) == ["close"] and state.value is None


def test_hourly_window_and_ranking(spark):
    df = spark.createDataFrame(
        [("a", "x", "pm25", T0 + timedelta(minutes=m), v) for m, v in [(0, 10.0), (30, 20.0), (70, 40.0)]]
        + [("b", "y", "pm25", T0, 5.0)],
        "station_id string, location_name string, parameter string, event_time timestamp, value double")
    # hour index from T0: collect() would turn the window start into machine-local time
    idx = ((F.unix_timestamp("hour") - int(T0.timestamp())) / 3600).cast("int").alias("h")
    h = {(r.station_id, r.h): (r.readings, r.mean)
         for r in hourly(df, "2 hours").select("station_id", idx, "readings", "mean").collect()}
    assert h == {("a", 0): (2, 15.0), ("a", 1): (1, 40.0), ("b", 0): (1, 5.0)}
    top = top_stations(station_totals(df)).orderBy("rank").collect()
    assert [(r.station_id, r["rank"]) for r in top] == [("a", 1), ("b", 2)]


def test_min_partitions_reaches_the_kafka_reader():
    from src.streaming import stream_windows as sw

    class Reader:
        def __init__(self):
            self.options = {}

        def format(self, _):
            return self

        def option(self, k, v):
            self.options[k] = v
            return self

        def load(self):
            raise StopIteration       # stop before parsing: only the options matter here

    for min_partitions, expected in [(None, None), (8, "8")]:
        r = Reader()
        spark = type("S", (), {"readStream": r})()
        try:
            sw.readings(spark, "t", 100, min_partitions)
        except StopIteration:
            pass
        assert r.options.get("minPartitions") == expected and r.options["maxOffsetsPerTrigger"] == 100
