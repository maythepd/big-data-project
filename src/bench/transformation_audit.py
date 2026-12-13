"""Replay selected Silver/Gold transformations. Run from repo root with python -m src.bench.transformation_audit."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from src.gold import aqi
from src.gold.build_aqi_daily import hourly_wide, with_rolling, local_date
from src.gold.build_gold import plan, sensor_hour, station_hourly
from src.gold.silver_union import load_gold_rules, use_reason
from src.silver.build_silver import silver_frame
from src.silver.rules import load_rules, flatline_kind, spike_kind, with_temporal_flags

T0 = datetime(2026, 10, 1, tzinfo=timezone.utc)
SCHEMA = ("location_id string, sensors_id string, location string, datetime string, parameter string, "
          "units string, value string, value_num double, lat_num double, lon_num double, "
          "datetime_ts timestamp, source_block string")


def fixtures():
    def row(sensor, val, minute=0, block="a", param="pm25", unit="µg/m³", site=1):
        t = T0 + timedelta(minutes=minute)
        return (str(site), str(sensor), "demo", t.isoformat(), param, unit, str(val),
                None if isinstance(val, str) else float(val), 21., 105., t, block)

    # Site 1: 12 vs 1 readings. Site 2: two equal sensor means and a third distinct mean.
    yield from (row(1, 20, 5*i) for i in range(12))
    yield row(2, 40)
    yield row(3, 10, site=2)
    yield row(4, 10, site=2)
    yield row(5, 40, site=2)
    yield row(6, 86, param="temperature", unit="c", site=3)
    yield row(7, "12,5", site=4)
    yield row(8, -999, site=5)
    yield row(8, 17, block="b", site=5)
    yield row(9, 41, block="same", site=6)
    yield row(9, 59, block="same", site=6)
    yield row("", 10)
    yield from (row(10, 32, 60*i, site=7) for i in range(25))


def conflict_case(lake, silver, collect):
    """Replay a historical tie in both input orders, without assuming that either value is correct."""
    import pyarrow.dataset as ds

    def read(folder, condition):
        source = ds.dataset(lake / folder / "year=2013/month=5", format="parquet")
        return source.to_table(filter=condition).to_pylist()

    raw = read("near_silver_compact", ds.field("sensors_id") == "391022")
    published = read("silver/measurements", ds.field("sensors_id") == 391022)
    gold = read("gold/station_hourly", (ds.field("location_id") == 61494) & (ds.field("parameter") == "ch4"))
    fields = [s.split()[0] for s in SCHEMA.split(",")]
    rows, groups = [], defaultdict(list)
    for r in raw:
        r["datetime_ts"] = datetime.fromisoformat(r["datetime_ts"].isoformat()).replace(tzinfo=timezone.utc)
        groups[r["datetime_ts"].date()].append(r)
        rows.append(tuple(r[k] for k in fields))
    assert len(groups) == len(published) == len(gold) == 20
    assert all(len({r["source_block"] for r in group}) == 1 and
               len({r["value_num"] for r in group}) > 1 for group in groups.values())
    expected = {r["datetime_utc"].date(): r["value"] for r in published}
    assert all(abs(expected[r["hour_utc"].date()] - r["value_mean"]) <= 5.01e-7 for r in gold)

    def replay(name, data):
        df = silver(data)[0].select(F.to_date("datetime_utc").alias("day"), "value", "dup_count", "dq_status", "dq_flags", "value_raw", "lat", "lon")
        result = collect(name, df)
        assert len(result) == len(groups) and all(r.dup_count == len(groups[r.day]) for r in result)
        assert all(r.value is None and r.dq_status == "invalid" and "duplicate_conflict" in r.dq_flags
                   for r in result)
        return {r.day: (r.value_raw, r.lat, r.lon) for r in result}

    first = replay("ch4_forward", rows)
    last = replay("ch4_reverse", rows[::-1])
    assert first == last
    day = min(groups)
    return dict(sensor=391022, input=len(raw), keys=len(groups),
                changed=sum(first[k] != last[k] for k in groups),
                excluded_keys=len(first),
                day=str(day), readings=len(groups[day]),
                positions=len({(r["lat_num"], r["lon_num"]) for r in groups[day]}),
                retained_value=None, old_published=expected[day])


def run(spark, out, lake):
    rules, gold = load_rules(), load_gold_rules()

    def collect(name, df):
        spark.sparkContext.setJobGroup(name, name)
        rows = df.collect()
        (out / (name + ".txt")).write_text(plan(df))
        return rows

    rows = list(fixtures())
    dim = spark.createDataFrame([("1", 21., 105., "fixed")],
                                "location_id string, lat_ref double, lon_ref double, location_kind string")
    units = spark.createDataFrame([("6", "temperature", "c", "relabel_f")],
                                  "sensors_id string, parameter string, units string, action string")

    def silver(data):
        return silver_frame(spark.createDataFrame(data, SCHEMA), rules, dim, "2026-11-01T00:00:00Z",
                            "audit", 2, 2, units)

    base, quarantine = silver(rows)
    base = base.cache()
    actual = collect("silver", base)
    rejected = collect("quarantine", quarantine.select("quarantine_reason"))
    assert len(rows) == len(actual) + len(rejected) + 2
    assert [r.quarantine_reason for r in rejected] == ["no_key"]
    index = {r.sensors_id: r for r in actual}
    assert index[8].value == 17 and index[8].dup_count == 2
    assert index[6].value == 30 and index[6].unit == "c" and "unit_relabeled" in index[6].dq_flags
    # A deterministic representative may carry raw evidence, never a usable value.
    pair = [r for r in rows if r[1] == "9"]
    other = collect("reversed", silver(pair[::-1])[0].select("value"))[0].value
    assert index[9].value is None and other is None and index[9].dup_count == 2
    assert "duplicate_conflict" in index[9].dq_flags
    assert index[7].value is None and "value_not_numeric" in index[7].dq_flags
    clean = base.filter("dq_status != 'invalid' AND value IS NOT NULL")
    flags = spike_kind(flatline_kind(clean, rules), rules).select(
        "sensors_id", "datetime_utc", F.col("flatline_kind").isNotNull().alias("flatline"),
        F.col("spike_kind").isNotNull().alias("spike"))
    tagged = with_temporal_flags(base.join(flags, ["sensors_id", "datetime_utc"], "left"))
    tagged = tagged.withColumn("use_reason", use_reason(gold)).withColumn("origin", F.lit("batch")).cache()
    detail = collect("temporal", tagged.select("sensors_id", "value_raw", "value", "unit", "dq_status",
                                               "dq_flags", "use_reason", "dup_count"))
    held = [r for r in detail if r.sensors_id == 10]
    assert len(held) == 25 and all("flatline" in r.dq_flags and r.use_reason == "suspect_excluded" for r in held)
    assert next(r for r in detail if r.sensors_id == 6).use_reason == "suspect_allowed"
    naive = collect("pooled", tagged.filter("location_id IN (1,2)").groupBy("location_id")
                    .agg(F.avg("value").alias("mean")))
    pooled = {r.location_id: r.mean for r in naive}
    assert abs(pooled[1] - 280/13) < 1e-9 and pooled[2] == 20
    dim_gold = spark.createDataFrame([(1, "demo", 21., 105.)],
                                     "location_id long, location_name string, lat double, lon double")
    vn = spark.createDataFrame([(1, True)], "location_id long, is_vn boolean")
    hours = station_hourly(sensor_hour(tagged), gold, dim_gold, vn, "audit")
    vals = {r.location_id: r for r in collect("station", hours)}
    assert (vals[1].n_readings, vals[1].sensor_count, vals[1].value_mean) == (13, 2, 30)
    assert (vals[2].sensor_count, vals[2].value_count, vals[2].value_mean) == (3, 2, 25)
    assert {4, 6, 7}.isdisjoint(vals)
    assert all(r.use_reason == "invalid" for r in detail if r.sensors_id in (7, 9))
    tagged.unpersist()
    base.unpersist()

    # 16:00 and 17:00 UTC are 23:00 and 00:00 in Hanoi. The next day starts at label 01:00.
    clock = spark.createDataFrame([(int(T0.timestamp()) + 3600*h, 420) for h in (16, 17, 18)],
                                  "t long, utc_offset_min int")
    dates = sorted((r.t, str(r.day)) for r in collect("boundary", clock.withColumn("day", local_date(gold))))
    assert [d for _, d in dates] == ["2026-10-01", "2026-10-01", "2026-10-02"]

    # Small deterministic station history with a missing hour. Test elapsed time, not row position.
    hours = spark.createDataFrame([(1, p, T0 + timedelta(hours=h), float(h+1))
                                   for p in ("pm25", "pm10") for h in range(24) if h != 10],
                                  "location_id long, parameter string, hour_utc timestamp, value_mean double")
    wide = hourly_wide(with_rolling(hours, gold), gold, T0, T0+timedelta(days=1))
    result = aqi.hourly_aqi(wide, gold, rules, "pandas").select(
        F.unix_timestamp("hour_utc").alias("sec"), "pm25_nowcast", "pm25_24h", "aqi_vn_pm25", "aqi_us_pm25")
    rec = {int((r.sec-T0.timestamp())/3600): r for r in collect("aqi", result)}
    assert len(rec) == 23 and rec[0].pm25_nowcast is None and rec[17].pm25_24h is None
    assert rec[18].pm25_24h is not None
    weights = [(h+1, .5**(11-h)) for h in range(12) if h != 10]
    expected = sum(x*w for x,w in weights) / sum(w for _,w in weights)
    assert abs(rec[11].pm25_nowcast - expected) < 1e-8
    assert rec[11].aqi_vn_pm25 == round(2*expected)
    bad = index[7]
    return dict(spark=spark.version, historical=conflict_case(lake, silver, collect) if lake else None,
                input=len(rows), retained=len(actual), quarantine=len(rejected), removed=2,
                unparseable=dict(raw=bad.value_raw, status=bad.dq_status, value=bad.value, reached_gold=4 in vals),
                conflict=[index[9].value, other], preferred=index[8].value, converted=index[6].value,
                held_excluded=len(held), pooled=pooled, station={i:vals[i].value_mean for i in (1,2)},
                local_dates=[d for _,d in dates], gap=rec[11].asDict())


def metrics(path):
    stages, totals = {}, defaultdict(Counter)
    for line in path.open():
        e = json.loads(line)
        if e["Event"] == "SparkListenerJobStart":
            for stage in e["Stage IDs"]:
                stages.setdefault(stage, (e.get("Properties") or {}).get("spark.jobGroup.id", "setup"))
        if e["Event"] == "SparkListenerTaskEnd":
            stage = e["Stage ID"]
            row = totals[stages[stage]]
            m = e["Task Metrics"]
            read = m["Shuffle Read Metrics"]
            row.update(tasks=1, read_bytes=read["Local Bytes Read"]+read["Remote Bytes Read"],
                       write_bytes=m["Shuffle Write Metrics"]["Shuffle Bytes Written"],
                       memory_spill=m["Memory Bytes Spilled"], disk_spill=m["Disk Bytes Spilled"],
                       failed=int(e["Task End Reason"]["Reason"] != "Success"))
        if e["Event"] == "SparkListenerStageCompleted":
            totals[stages[e["Stage Info"]["Stage ID"]]]["stages"] += 1
    return totals


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, help="also replay the May 2013 methane sensor")
    parser.add_argument("output", type=Path, help="new directory for event log, plans and JSON")
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True)
    events = out / "events"
    events.mkdir()
    spark = (SparkSession.builder.appName("transformation-audit").master("local[2]")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 2)
             .config("spark.ui.enabled", "false").config("spark.sql.adaptive.enabled", "false")
             .config("spark.eventLog.enabled", "true").config("spark.eventLog.compress", "false")
             .config("spark.eventLog.dir", events.as_uri()).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        report = run(spark, out, args.lake)
    finally:
        spark.stop()
    report["metrics"] = metrics(next(events.glob("local-*")))
    (out / "report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report))
