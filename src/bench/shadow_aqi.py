"""Recompute the impacted stations with their other published channels retained."""
from datetime import datetime, timezone
import json
from pyspark.sql import SparkSession, functions as F

from src.bench.shadow_build import DEST, ROOT, LAKE, inputs, read, save, RULES
from src.bench.shadow_gold import months
from src.gold import aqi
from src.gold.silver_union import load_gold_rules
from src.gold.build_aqi_daily import HW_COLUMNS, with_rolling, local_date, station_daily, daily_wide, hourly_wide


def check(spark):
    rules = load_gold_rules()
    removed = read(spark, "station_hourly_removed")
    _, _, scope = inputs()
    dates = set(scope) - {"repair"}
    ids = [r.location_id for r in removed.select("location_id").distinct().collect()]
    before = months(spark, "gold/station_hourly", dates).filter(F.col("location_id").isin(ids))
    save(before, "station_history")
    before = read(spark, "station_history")
    key = ["location_id", "parameter", "hour_utc"]
    after = before.join(F.broadcast(removed.select(*key)), key, "left_anti")
    save(after, "station_hourly_revised")
    after = read(spark, "station_hourly_revised")
    if before.count()-after.count() != 637:
        raise ValueError("Station-hour deletion mismatch")
    start = datetime(2013, 1, 1, tzinfo=timezone.utc)
    end = datetime(2020, 1, 1, tzinfo=timezone.utc)
    detail = removed.withColumn("t", F.unix_timestamp("hour_utc")).withColumn("local_date", local_date(rules))
    day_keys = ["location_id", "local_date", "parameter"]
    days = detail.select(*day_keys).distinct()
    air = detail.filter(F.col("parameter").isin(*rules["aqi_parameters"]))
    aq_sites = [r.location_id for r in air.select("location_id").distinct().collect()]
    # Each AQI-affecting site must have no remaining pollutant in the affected window.
    air_hours = air.select("location_id", F.col("hour_utc").alias("lost_hour")).distinct()
    neighbours = (after.filter(F.col("parameter").isin(*rules["aqi_parameters"]))
                  .join(F.broadcast(air_hours), "location_id")
                  .filter(F.abs(F.unix_timestamp("hour_utc")-F.unix_timestamp("lost_hour")) <= 48*3600))
    if neighbours.take(1):
        raise ValueError("Non-isolated AQI event")
    result = {"locations": len(ids), "station_hours_removed": 637}
    for tag, h in [("prior", before), ("revised", after)]:
        save(with_rolling(h.select(*HW_COLUMNS), rules), "rolling_"+tag)
        hw = read(spark, "rolling_"+tag)
        daily = station_daily(hw, rules, start, end)
        save(daily.join(days, day_keys, "left_semi"), "affected_days_"+tag)
        result[tag+"_station_parameter_days"] = read(spark, "affected_days_"+tag).count()
        hourly = hourly_wide(hw.filter(F.col("location_id").isin(aq_sites)), rules, start, end)
        windows = hourly.join(air_hours.withColumnRenamed("lost_hour", "hour_utc"),
                              ["location_id", "hour_utc"], "left_semi")
        save(aqi.hourly_aqi(windows, rules, RULES, "builtin"), "hourly_aqi_"+tag)
        daily_air = daily.join(air.select("location_id", "local_date").distinct(),
                              ["location_id", "local_date"], "left_semi")
        save(aqi.daily_aqi(daily_wide(daily_air, rules), rules, RULES, "builtin"), "daily_aqi_"+tag)
        for grain in ("hourly", "daily"):
            table = read(spark, grain+"_aqi_"+tag)
            result[tag+"_"+grain] = table.count()
            for std in ("us", "vn"):
                result[tag+"_"+grain+"_"+std] = table.filter("aqi_"+std+" is not null").count()
        print(tag, result, flush=True)
    if (result["prior_hourly_us"] != 3 or result["prior_hourly_vn"] or result["revised_hourly"]
            or result["prior_daily_us"] or result["prior_daily_vn"] or result["revised_daily"]):
        raise ValueError("Review AQI delta")
    (DEST/"aqi-result.json").write_text(json.dumps(result, indent=2)+"\n")


if __name__ == "__main__":
    if ROOT.name != "silver-rc2-shadow" or LAKE in [ROOT, *ROOT.parents]:
        raise ValueError("Shadow directory required")
    session = (SparkSession.builder.config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4").config("spark.sql.files.maxPartitionBytes", 33554432)
               .getOrCreate())
    try:
        check(session)
    finally:
        session.stop()
