"""Reconcile scoped RC2 against published Silver, then rebuild affected Gold station hours."""
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from src.bench.shadow_build import LAKE, DEST, ROOT, KEY, RUN, read, inputs, save
from src.gold.silver_union import load_gold_rules, use_reason
from src.gold.build_gold import sensor_hour, station_hourly


def months(spark, path, keys):
    files = [str(LAKE/path/f"year={m[:4]}/month={int(m[5:])}") for m in sorted(keys)]
    return spark.read.parquet(*files)


def compare(spark):
    rules = load_gold_rules()
    _, affected, counts = inputs()
    full = {m for m in affected if counts[m]["full"]}
    subset = affected-full
    if any(int(p.name[5:]) <= 2019 for p in (LAKE/"silver/sources").glob("year=*")):
        raise ValueError("Additional sources require reconciliation")
    matched = spark.read.parquet(str(Path("../full-r13-r15/keys/matched_keys").resolve()))
    ids = [r.sensors_id for r in matched.select("sensors_id").distinct().collect()]
    fresh = read(spark, "measurements").filter(F.date_format("datetime_utc", "yyyy-MM").isin(*affected))
    old = months(spark, "silver/measurements", full).unionByName(
        months(spark, "silver/measurements", subset).filter(F.col("sensors_id").isin(ids)))
    def baseline(df):
        return df.select(*KEY, "dup_count", "parameter", "location_id", "value",
                         use_reason(rules).isin("valid", "suspect_allowed").alias("usable"))
    prior, current = baseline(old).alias("a"), baseline(fresh).alias("b")
    delta = (prior.join(current, KEY, "full")
             .filter("a.dup_count is null or b.dup_count is null or a.dup_count != b.dup_count or "
                     "a.usable != b.usable or (a.usable and b.usable and (not(a.value <=> b.value) or "
                     "not(a.parameter <=> b.parameter) or not(a.location_id <=> b.location_id)))")
             .select(*KEY, "a.location_id", "a.parameter", F.col("a.usable").alias("was_usable"),
                     F.col("b.usable").alias("now_usable"), F.col("a.dup_count").alias("before_n"),
                     F.col("b.dup_count").alias("after_n")))
    save(delta, "silver_delta")
    diff = read(spark, "silver_delta")
    lost = matched.filter("eligible")
    if (diff.count() != 637 or lost.join(diff, KEY, "left_anti").take(1)
            or diff.filter("not was_usable or now_usable or before_n is null or after_n is null or before_n != after_n").take(1)):
        raise ValueError("Unexpected eligibility change. Inspect silver_delta before Gold")
    tagged = fresh.withColumn("origin", F.lit("batch")).withColumn("use_reason", use_reason(rules))
    dim = (spark.read.parquet(str(ROOT/"silver/dim_location"))
           .select(F.col("location_id_num").alias("location_id"), "location_name",
                   F.col("lat_ref").alias("lat"), F.col("lon_ref").alias("lon")))
    vn = (spark.read.parquet(rules["vn_locations"]).select(F.col("station_id").cast("long").alias("location_id"))
          .distinct().withColumn("is_vn", F.lit(True)))
    gold = station_hourly(sensor_hour(tagged), rules, dim, vn, RUN)
    save(gold, "station_hourly_scoped")
    keys = ["location_id", "parameter", "hour_utc"]
    removed = diff.withColumn("hour_utc", F.date_trunc("hour", "datetime_utc")).select(*keys).distinct()
    if read(spark, "station_hourly_scoped").join(removed, keys).take(1):
        raise ValueError("Affected hours still contain readings")
    published = months(spark, "gold/station_hourly", affected)
    missing = published.join(F.broadcast(removed), keys, "left_semi")
    save(missing, "station_hourly_removed")
    check = read(spark, "station_hourly_removed")
    if check.count() != 637 or check.filter("n_readings != 1 or is_vn").take(1):
        raise ValueError("Review additional channels or VN impact")
    summary = dict(lost_readings=637, lost_hours=637, vietnam=0,
                   stations=check.select("location_id").distinct().count(),
                   by_parameter={r.parameter: r["count"] for r in check.groupBy("parameter").count().collect()},
                   rebuilt_scope_hours=read(spark, "station_hourly_scoped").count())
    (DEST/"gold-result.json").write_text(json.dumps(summary, indent=2)+"\n")
    print(summary)


if __name__ == "__main__":
    if ROOT.name != "silver-rc2-shadow" or LAKE in [ROOT, *ROOT.parents]:
        raise ValueError("Shadow directory required")
    session = (SparkSession.builder.config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "24").config("spark.sql.files.maxPartitionBytes", 33554432)
               .config("spark.sql.adaptive.coalescePartitions.enabled", "false").getOrCreate())
    try:
        compare(session)
    finally:
        session.stop()
