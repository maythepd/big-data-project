"""Compare legacy and strict ID handling on timestamp repair inputs."""
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from src.silver.rules import load_rules, prepare, quarantine_reason, valid_coordinate


def verify(spark, lake):
    data = spark.read.parquet(str(lake / "near_silver_compact/_null_ts"))
    checked = prepare(data, load_rules(), "2026-12-13T00:00:00Z")
    audit = checked.select(quarantine_reason(False).alias("legacy"), F.col("quarantine_reason").alias("strict"))
    groups = audit.groupBy("legacy", "strict").count().orderBy("legacy", "strict").collect()
    dim = spark.read.parquet(str(lake / "silver/dim_location"))
    bad = dim.filter((F.col("location_kind") == "fixed") & ~valid_coordinate("lat_ref", "lon_ref")).count()
    return {"timestamp_repair": [row.asDict() for row in groups], "invalid_fixed_references": bad}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("lake", type=Path)
    args = parser.parse_args()
    spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    try:
        print(json.dumps(verify(spark, args.lake), indent=2))
    finally:
        spark.stop()
