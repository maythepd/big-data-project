"""Replay possible R13 ties using production rules and check old Gold eligibility."""
import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq
import pyarrow.compute as pc
from pyspark.sql import SparkSession, functions as F

from src.gold.silver_union import load_gold_rules, use_reason
from src.silver.build_silver import silver_frame
from src.silver.rules import load_rules, repaired_datetime


def uri(path):
    return "file://" + str(path.resolve())


def published(lake, month, info):
    year, m = map(int, month.split("-"))
    folder = lake / "silver/measurements" / f"year={year}/month={m}"
    rows = repeated = repaired = repaired_repeats = repaired_inputs = 0
    for path in folder.glob("*.parquet"):
        with pq.ParquetFile(path) as pf:
            for b in pf.iter_batches(262144, columns=["dup_count"]):
                repeats = pc.sum(pc.greater(b.column(0), 1)).as_py()
                rows += len(b)
                repeated += repeats
                if path.name.startswith("nullts-"):
                    repaired_inputs += pc.sum(b.column(0)).as_py()
                    repaired += len(b)
                    repaired_repeats += repeats
    if rows - repaired != info["raw_keys"] or repeated - repaired_repeats != info["raw_repeated_keys"]:
        raise ValueError(f"{month}: old vs raw key mismatch {rows-repaired}, {repeated-repaired_repeats}, {info}")
    return dict(published_keys=rows, repeated_keys=repeated, repaired_keys=repaired, repaired_repeats=repaired_repeats,
                repaired_inputs=repaired_inputs)


def run(spark, lake, dest, months):
    info = {m: json.loads((dest / m / "screen.json").read_text()) for m in months}
    files = [uri(p) for m in months for p in (dest / m).glob("*.parquet")]
    # The production build processes repaired timestamps as a separate job.
    repaired = (spark.read.parquet(*[uri(p) for p in (lake / "near_silver_compact/_null_ts").glob("*.parquet")])
                .filter(F.date_format(repaired_datetime(), "yyyy-MM").isin(months)))
    df = repaired.withColumn("_job", F.lit("repair"))
    if files:
        df = df.unionByName(spark.read.parquet(*files).withColumn("_job", F.lit("regular")))
    # Check disjoint domains before combining the two build jobs.
    overlap = (df.select(F.col("sensors_id").cast("long").alias("sid"),
                         F.coalesce("datetime_ts", repaired_datetime()).alias("ts"), "_job")
               .groupBy("sid", "ts").agg(F.countDistinct("_job").alias("jobs")).filter("jobs > 1").take(1))
    if overlap:
        raise ValueError("Repair and regular jobs overlap")
    dim = spark.read.parquet(uri(lake / "silver/dim_location"))
    units = spark.read.parquet(uri(lake / "silver/dim_sensor_unit"))
    parts = 64 if len(months) > 24 else 12
    silver, _, _ = silver_frame(df, load_rules(), dim, "2026-12-13T00:00:00Z", "impact", parts, parts, units,
                                 evidence=True)
    output = dest / "replay"
    (silver.select("sensors_id", "datetime_utc", "dup_count", "value", "dq_status",
                   F.date_format("datetime_utc", "yyyy-MM").alias("month"),
                   F.array_contains("dq_flags", "duplicate_conflict").alias("conflict"))
           .write.parquet(uri(output)))
    compare(spark, lake, dest, info)


def compare(spark, lake, dest, info):
    replay = spark.read.parquet(uri(dest / "replay"))
    counts = {r.month: r.inputs for r in replay.groupBy("month").agg(F.sum("dup_count").alias("inputs")).collect()}
    conflict = replay.filter("conflict")
    if counts.keys() - info.keys():
        raise ValueError("Unexpected months in replay")
    if conflict.filter("value is not null or dq_status != 'invalid'").take(1):
        raise ValueError("Unexpected usable conflict")
    totals = {r.month: r for r in conflict.groupBy("month").agg(
        F.count("*").alias("keys"), F.sum("dup_count").alias("candidates")).collect()}
    print("Conflicts", totals, flush=True)
    for month, row in info.items():
        row.update(published(lake, month, row))
        if counts.get(month, 0) != row["screened_rows"] + row["repaired_inputs"]:
            raise ValueError(f"Missing candidates in {month}: {counts.get(month, 0)}, {row}")
        row.update(conflicts=0, candidates=0, gold_eligible=0, aqi_input_eligible=0, affected_hours=0, hours_without_readings=0, parameters={})
    if totals:
        paths = [uri(lake / "silver/measurements" / f"year={m[:4]}/month={int(m[5:])}") for m in totals]
        old = spark.read.parquet(*paths)
        sensors = conflict.select("sensors_id").distinct().take(1001)
        if len(sensors) <= 1000:
            old = old.filter(F.col("sensors_id").isin([r.sensors_id for r in sensors]))
        rules = load_gold_rules()
        joined = (old.join(F.broadcast(conflict.select("month", "sensors_id", "datetime_utc",
                    F.col("dup_count").alias("expected"))), ["sensors_id", "datetime_utc"])
                  .withColumn("eligible", use_reason(rules).isin("valid", "suspect_allowed"))
                  .select("month", "sensors_id", "datetime_utc", "location_id", "parameter",
                          "expected", "dup_count", "eligible").cache())
        joined.write.parquet(uri(dest / "matched_keys"))
        # Count actual station-hours and distinguish losing the last reading
        # from losing only one of several usable inputs.
        hourly = spark.read.parquet(*[uri(lake / "gold/station_hourly" /
            f"year={m[:4]}/month={int(m[5:])}") for m in totals])
        keys = ["location_id", "parameter", "hour_utc"]
        lost = (joined.filter("eligible").withColumn("hour_utc", F.date_trunc("hour", "datetime_utc"))
                .groupBy("month", *keys).agg(F.count("*").alias("lost")))
        locations = lost.select("location_id").distinct().take(1001)
        if len(locations) <= 1000:
            hourly = hourly.filter(F.col("location_id").isin([r.location_id for r in locations]))
        effects = (lost.join(hourly.hint("merge"), keys, "left")
                   .groupBy("month").agg(F.count("*").alias("affected"),
                       F.count(F.when(F.col("lost") == F.col("n_readings"), 1)).alias("empty"),
                       F.count(F.when(F.col("n_readings").isNull() | (F.col("lost") > F.col("n_readings"))
                                      | (F.col("origin") != "batch"), 1)).alias("bad")))
        for effect in effects.collect():
            assert not effect.bad
            info[effect.month].update(affected_hours=effect.affected, hours_without_readings=effect.empty)
        rows = joined.groupBy("month", "parameter", "eligible").agg(
            F.count("*").alias("n"), F.sum("dup_count").alias("candidates"),
            F.count(F.when(F.col("dup_count") != F.col("expected"), 1)).alias("mismatch")).collect()
        for r in rows:
            assert not r.mismatch
            row = info[r.month]
            row["conflicts"] += r.n
            row["candidates"] += r.candidates
            row["parameters"][r.parameter] = row["parameters"].get(r.parameter, 0) + r.n
            if r.eligible:
                row["gold_eligible"] += r.n
                if r.parameter in rules["aqi_parameters"]:
                    row["aqi_input_eligible"] += r.n
        joined.unpersist()
        for m, r in totals.items():
            assert info[m]["conflicts"] == r["keys"] and info[m]["candidates"] == r.candidates
    sums = {k: sum(row[k] for row in info.values()) for k in next(iter(info.values())) if k != "parameters"}
    result = dict(months=info, totals=sums)
    (dest / "impact.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(sums, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("months", nargs="+")
    args = parser.parse_args()
    if args.lake.resolve() in [args.dest.resolve(), *args.dest.resolve().parents]:
        raise ValueError("Use a separate destination")
    spark = (SparkSession.builder.appName("r13-impact").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.files.openCostInBytes", "262144").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.lake, args.dest, sorted(set(args.months)))
    finally:
        spark.stop()
