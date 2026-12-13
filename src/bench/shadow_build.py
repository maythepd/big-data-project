"""Build isolated RC2 partitions and reconcile affected measurements. Never publish this subset."""
import argparse
import csv
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from src.bench.shadow_inputs import month_shift
from src.gold.silver_union import load_gold_rules, use_reason
from src.silver.build_silver import silver_frame
from src.silver.rules import load_rules, flatline_kind, spike_kind, with_temporal_flags

LAKE = Path("../openaq_lake").resolve()
ROOT = Path(os.environ["LAKE_DIR"]).resolve()
DEST = ROOT / "scope"
RUN = "rc2_shadow"
RULES = load_rules()
KEY = ["sensors_id", "datetime_utc"]


def inputs():
    with open("docs/silver-history-months.csv") as f:
        stats = {r["month"]: r for r in csv.DictReader(f)}
    affected = {m for m, r in stats.items() if int(r["conflicts"])}
    months = {month_shift(m, n) for m in affected for n in range(-2, 3)} & stats.keys()
    if len(affected) != 57:
        raise ValueError("Wrong snapshot")
    counts = {m: json.loads((DEST/(m+".json")).read_text()) for m in sorted(months | {"repair"})}
    return stats, affected, counts


def read(spark, name):
    return spark.read.parquet(str(DEST/name))


def save(frame, name, by_month=False):
    path = DEST / name
    if (path / "_SUCCESS").exists():
        return
    writer = frame.write
    if by_month:
        writer = writer.partitionBy("year", "month")
    writer.parquet(str(path))


def build(spark):
    stats, affected, counts = inputs()
    paths = [str(DEST/"raw"/m) for m, c in counts.items() if c["kept"]]
    df = spark.read.parquet(*paths)
    dim = spark.read.parquet(str(ROOT/"silver/dim_location"))
    units = spark.read.parquet(str(ROOT/"silver/dim_sensor_unit"))
    out, q, evidence = silver_frame(df, RULES, dim, "2026-12-13T02:05:28Z", RUN, 8, 48, units, evidence=True)
    for name, frame in [("quarantine", q), ("before_r14", out), ("conflicts", evidence)]:
        print("writing", name, flush=True)
        save(frame, name)
    base = read(spark, "before_r14")
    total = base.agg(F.sum("dup_count"), F.count("*")).first()
    quarantine = read(spark, "quarantine").count()
    evidence = read(spark, "conflicts").count()
    retained = sum(c["kept"] for c in counts.values())
    if total[0] + quarantine != retained or evidence != sum(int(stats[m]["candidates"]) for m in affected):
        raise ValueError((total, quarantine, retained, evidence))
    counts_by_month = {f"{r.year:04d}-{r.month:02d}": r["count"] for r in base.groupBy("year", "month").count().collect()}
    for m in affected:
        if counts[m]["full"] and counts_by_month.get(m) != int(stats[m]["published_keys"]):
            raise ValueError(f"Monthly key count changed: {m}")
    return dict(inputs=retained, measurements=total[1], quarantine=quarantine, candidates=evidence,
                complete_months=sorted(m for m in affected if counts[m]["full"]),
                sensor_subset=sorted(m for m in affected if not counts[m]["full"]))


def temporal(spark):
    data = read(spark, "before_r14")
    fields = ["sensors_id", "datetime_utc", "parameter", "value"]
    valid = data.filter("dq_status != 'invalid' and value is not null").select(*fields)
    # The last complete partition (Feb 2016) also needs March readings for unaffected sensors.
    march = spark.read.parquet(str(LAKE/"silver/measurements/year=2016/month=3"))
    extra = march.filter("datetime_utc < timestamp '2016-03-08' AND dq_status != 'invalid' AND value is not null")
    valid = valid.unionByName(extra.select(*fields).join(valid.select("sensors_id").distinct(), "sensors_id")
                              .join(valid.select(*KEY), KEY, "left_anti"))
    # Replicate rows into neighbouring windows only inside the production context.
    t = F.col("datetime_utc")
    start = F.date_trunc("month", t)
    span = F.expr(f"INTERVAL {int(RULES['soft_outliers']['context_hours'])} HOURS")
    windows = F.array(start, F.when(t < start+span, F.add_months(start, -1).cast("timestamp")),
                      F.when(t >= F.add_months(start, 1).cast("timestamp")-span, F.add_months(start, 1).cast("timestamp")))
    expanded = (valid.withColumn("window", F.explode(windows)).filter("window is not null")
                .withColumn("sid", F.col("sensors_id"))
                .withColumn("sensors_id", F.struct("sid", "window")))
    scored = spike_kind(flatline_kind(expanded, RULES), RULES)
    flags = (scored.filter((F.col("window") == start) & (F.col("spike_kind").isNotNull() | F.col("flatline_kind").isNotNull()))
             .select(F.col("sid").alias("sensors_id"), "datetime_utc", F.col("spike_kind").isNotNull().alias("spike"),
                     F.col("flatline_kind").isNotNull().alias("flatline")))
    save(flags, "r14")
    after = with_temporal_flags(data.join(read(spark, "r14"), KEY, "left"))
    save(after.repartition(8, "year", "month"), "measurements", by_month=True)
    final = read(spark, "measurements")
    ambiguous = final.filter("array_contains(dq_flags,'duplicate_conflict')")
    old = spark.read.parquet(str(Path("../full-r13-r15/keys/matched_keys").resolve()))
    if (ambiguous.count() != 638 or old.join(ambiguous, KEY, "left_anti").take(1)
            or ambiguous.filter(use_reason(load_gold_rules()) != "invalid").take(1)):
        raise ValueError("Conflict keys or Gold status changed")
    if final.groupBy(*KEY).count().filter("count > 1").take(1):
        raise ValueError("Duplicate output")
    count = final.count()
    if count != data.count():
        raise ValueError("R14 changed row count")
    return dict(rows=count, flagged=read(spark, "r14").count(), blocked_keys=638)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["build", "temporal"])
    stage = parser.parse_args().stage
    if LAKE in [ROOT, *ROOT.parents] or ROOT.name != "silver-rc2-shadow":
        raise ValueError("Shadow directory required")
    spark = (SparkSession.builder.config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "36").config("spark.sql.adaptive.coalescePartitions.enabled", "false")
             .config("spark.hadoop.parquet.block.size", str(16 << 20)).getOrCreate())
    try:
        result = (build if stage == "build" else temporal)(spark)
        (DEST/(stage+"-result.json")).write_text(json.dumps(result, indent=2)+"\n")
        print(result)
    finally:
        spark.stop()
