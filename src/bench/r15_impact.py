"""Verify all raw R15 exceptions with the actual Silver rules and prior quarantine."""
import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

from src.bench.r13_impact import uri
from src.silver.rules import apply_rules, load_rules, numeric_issue


def audit(spark, lake, dest):
    root = lake / "near_silver_compact"
    folders = {"_null_ts": root / "_null_ts"}
    for path in root.glob("year=*/month=*"):
        folders[f"{path.parent.name[5:]}-{int(path.name[6:]):02}"] = path
    total = reviewed = 0
    files = []
    for name, path in folders.items():
        meta = json.loads((dest / name / "counts.json").read_text())
        selected = list((dest / name).glob("*.parquet"))
        assert sum(pq.ParquetFile(p).metadata.num_rows for p in selected) == meta["review"], name
        assert sum(pq.ParquetFile(p).metadata.num_rows for p in path.glob("*.parquet")) == meta["rows"], name
        files.extend(map(uri, selected))
        total += meta["rows"]
        reviewed += meta["review"]
    result = dict(months=len(folders)-1, inputs=total, screened_safe=total-reviewed, reviewed=reviewed,
                  preexisting_quarantine={}, new_numeric_flags={}, other_reviewed=0)
    if files:
        rules = load_rules()
        # Every ordinary number passing the Parquet screen has |value| < 1e290.
        # Check the current conversion multipliers cannot overflow that bound.
        assert all(abs(float(rules["molar_volume_l"]) / (float(w) * 1000.0)) < 1e10
                   for w in rules["molecular_weight"].values())
        raw = spark.read.parquet(*files)
        dim = spark.read.parquet(uri(lake / "silver/dim_location"))
        units = spark.read.parquet(uri(lake / "silver/dim_sensor_unit"))
        valid_keys, quarantine = apply_rules(raw, rules, dim, "2026-12-13T00:00:00Z", units)
        profiles = valid_keys.groupBy(numeric_issue().alias("issue")).count().collect()
        for r in profiles:
            if r.issue:
                result["new_numeric_flags"][r.issue] = r["count"]
            else:
                result["other_reviewed"] = r["count"]
        columns = ["value_raw" if c == "value" else c for c in raw.columns] + ["quarantine_reason"]
        old = spark.read.parquet(uri(lake / "silver/quarantine")).select(*columns)
        quarantined = quarantine.select(*columns)
        if quarantined.exceptAll(old).take(1):
            raise ValueError("Selected quarantined rows do not match published quarantine")
        for r in quarantined.groupBy("quarantine_reason").count().collect():
            result["preexisting_quarantine"][r.quarantine_reason] = r["count"]
        result["all_published_quarantine"] = old.count()
        assert reviewed == sum(result["preexisting_quarantine"].values()) + sum(
            result["new_numeric_flags"].values()) + result["other_reviewed"]
    (dest / "impact.json").write_text(json.dumps(result, indent=2) + "\n")
    print(result, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    parser.add_argument("dest", type=Path)
    args = parser.parse_args()
    if args.lake.resolve() in [args.dest.resolve(), *args.dest.resolve().parents]:
        raise ValueError("Use a separate output directory")
    spark = (SparkSession.builder.appName("r15-impact")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        audit(spark, args.lake, args.dest)
    finally:
        spark.stop()
