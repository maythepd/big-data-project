"""Build Silver from near_silver_compact with src/silver/rules.py, one month per job.

R01-R12 and numeric checks R15, dedup R13, then silver/measurements/year=/month= and silver/quarantine/
(staging + move). R14 runs afterwards (flag_temporal_outliers.py).
Reconciliation: rows_in = silver + quarantine + dedup_removed. --dry-run writes nothing.
"""

import argparse
import hashlib
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import shutil
import sys

import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.eda.common import read_compact
from src.silver.rules import DEFAULT_RULES, apply_rules, conflict_evidence, dedup, finalize, load_rules
from src.common.config import LAKE
from src.common.failpoint import failpoint

MB = 1 << 20
TARGET_FILE = 128 * MB
# minimum tasks for dedup/rules; output is then reshuffled to ~128 MB files
MIN_COMPUTE_PARTITIONS = 40
# rows per task cap for very large months
MAX_ROWS_COMPUTE_TASK = 2_000_000
MAX_ROWS_OUTPUT_FILE = 10_000_000
COLUMNS = [
    "location_id", "sensors_id", "location_name", "datetime_utc", "datetime_local_raw",
    "utc_offset_min", "lat", "lon", "coord_source", "parameter", "unit", "value",
    "parameter_raw", "units_raw", "value_raw", "dq_flags", "dq_status", "dup_count",
    "source_block", "rules_version", "build_run_id",
]


def uri(path):
    return "file://" + str(path)


def offset_minutes():
    m = F.regexp_extract("datetime", r"([+-])(\d{2}):-?(\d{2})$", 0)
    sign = F.when(F.substring(m, 1, 1) == "-", -1).otherwise(1)
    hh = F.regexp_extract("datetime", r"([+-])(\d{2}):-?(\d{2})$", 2).cast("int")
    mm = F.regexp_extract("datetime", r"([+-])(\d{2}):-?(\d{2})$", 3).cast("int")
    zulu = F.col("datetime").endswith("Z")
    return F.when(zulu, 0).when(m != "", sign * (hh * 60 + mm))


def silver_frame(df, rules, dim, build_utc, run_id, parts, compute, sensor_units, *, evidence=False):
    measured, quarantine = apply_rules(df, rules, dim, build_utc, sensor_units)
    measured = measured.repartition(compute, "_sensor_key" if "_sensor_key" in measured.columns else "sensors_id")
    deduped, keep = dedup(measured, rules)
    out = finalize(deduped.filter(keep))
    if compute != parts:
        out = out.repartition(parts, "sensors_id")
    out = out.select(
        F.col("location_id").cast("long").alias("location_id"),
        F.col("sensors_id").cast("long").alias("sensors_id"),
        F.col("location").alias("location_name"), "datetime_utc",
        F.col("datetime").alias("datetime_local_raw"), offset_minutes().alias("utc_offset_min"),
        "lat", "lon", "coord_source",
        F.col("parameter_std").alias("parameter"), F.col("unit_std").alias("unit"), "value",
        F.col("parameter").alias("parameter_raw"), F.col("units").alias("units_raw"),
        "value_raw",
        "dq_flags", "dq_status", "dup_count", "source_block",
        F.lit(rules["version"]).alias("rules_version"), F.lit(run_id).alias("build_run_id"),
        F.year("datetime_utc").alias("year"), F.month("datetime_utc").alias("month"),
    ).sortWithinPartitions("sensors_id", "datetime_utc")
    if evidence:
        return out, quarantine, conflict_evidence(deduped)
    return out, quarantine


def rows_in_files(folder, prefix=None):
    files = [p for p in Path(folder).rglob("*.parquet") if prefix is None or p.name.startswith(prefix)]
    return sum(pq.ParquetFile(p).metadata.num_rows for p in files), len(files)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", default=str(LAKE / "near_silver_compact"))
    p.add_argument("--output", default=str(LAKE / "silver"))
    p.add_argument("--rules", default=str(DEFAULT_RULES))
    p.add_argument("--run-id", default="silver_v1_3_01")
    p.add_argument("--months", nargs="*", help="YYYY-MM and/or null_ts (pilot)")
    p.add_argument("--sensor-units", default=str(LAKE / "silver" / "dim_sensor_unit"),
                   help="R06b per-sensor unit decisions (build_sensor_units.py); 'none' to skip")
    p.add_argument("--dry-run", action="store_true", help="counts only (rule finalization impact)")
    args = p.parse_args()

    source = Path(args.input).expanduser().absolute()
    out_root = Path(args.output).expanduser().absolute()
    measurements, quarantine_root = out_root / "measurements", out_root / "quarantine"
    staging = LAKE / "_staging" / "silver" / args.run_id
    report = LAKE / "reports" / args.run_id
    for d in [report, staging]:
        d.mkdir(parents=True, exist_ok=True)
    rules = load_rules(args.rules)
    contract = {"version": rules["version"], "sha256": hashlib.sha256(Path(args.rules).read_bytes()).hexdigest()}
    marker = out_root / "_rules.json"
    if not args.dry_run:
        if marker.exists():
            if json.loads(marker.read_text()) != contract:
                raise ValueError("Silver rules changed. Use a separate lake and run ID.")
        elif measurements.exists() and rules["version"] != "v1.2":
            raise ValueError("Cannot mix an existing Silver lake with new rules. Set LAKE_DIR to a new lake.")
        else:
            out_root.mkdir(parents=True, exist_ok=True)
            marker.write_text(json.dumps(contract))
    if (report / "run.json").exists():
        old = json.loads((report / "run.json").read_text())
        if (old.get("rules_sha256") != contract["sha256"] or old["output"] != str(out_root)
                or old["input"] != str(source) or old["dry_run"] != args.dry_run):
            raise ValueError("Run ID already belongs to a different build")
    build_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    meta = {"status": "running", "rules_sha256": contract["sha256"], "run_id": args.run_id, "rules_version": rules["version"],
            "dry_run": args.dry_run, "sensor_units": args.sensor_units, "build_utc": build_utc,
            "input": str(source), "output": str(out_root), "months": args.months}
    (report / "run.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")

    months = sorted((int(y.name[5:]), int(m.name[6:])) for y in source.glob("year=*") for m in y.glob("month=*"))
    keys = [f"{y:04d}-{m:02d}" for y, m in months] + ["null_ts"]
    if args.months:
        keys = [k for k in keys if k in args.months]

    spark = (SparkSession.builder.appName("OpenAQ-Silver-Build")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.codegen.hugeMethodLimit", "8000")
             .config("spark.sql.files.maxPartitionBytes", str(128 * MB))
             .config("spark.sql.files.openCostInBytes", str(1 * MB))
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        dim = spark.read.parquet(uri(LAKE / "silver" / "dim_location"))
        sensor_units = None
        if args.sensor_units != "none":
            sensor_units = spark.read.parquet(uri(Path(args.sensor_units).expanduser().absolute()))
        compact = read_compact(spark, source)
        log = (report / "job_log.csv").open("a", encoding="utf-8")
        for key in keys:
            done = report / "done" / key
            if done.exists():
                continue
            if key == "null_ts":
                part, src_dir = compact.filter(F.col("year").isNull()), source / "_null_ts"
            else:
                y, m = int(key[:4]), int(key[5:])
                part = compact.filter((F.col("year") == y) & (F.col("month") == m))
                src_dir = source / f"year={y}" / f"month={m}"
            rows_in, _ = rows_in_files(src_dir)
            src_bytes = sum(f.stat().st_size for f in src_dir.glob("*.parquet"))
            parts = max(1, math.ceil(src_bytes * 1.3 / TARGET_FILE), math.ceil(rows_in / MAX_ROWS_OUTPUT_FILE))
            compute = max(parts, MIN_COMPUTE_PARTITIONS, math.ceil(rows_in / MAX_ROWS_COMPUTE_TASK))
            start = datetime.now(timezone.utc)
            out, quarantine, conflicts = silver_frame(part, rules, dim, build_utc, args.run_id, parts, compute,
                                           sensor_units, evidence=True)
            target = staging / key.replace("-", "_")
            if target.exists():
                shutil.rmtree(target)
            if args.dry_run:
                stats = out.groupBy("dq_status").count().collect()
                silver_rows = sum(r["count"] for r in stats)
                q_rows = quarantine.count()
                evidence_rows = conflicts.count()
                status = {r["dq_status"]: r["count"] for r in stats}
            else:
                out.write.partitionBy("year", "month").parquet(uri(target / "m"))
                quarantine.withColumn("job", F.lit(key)).write.parquet(uri(target / "q"))
                conflicts.coalesce(1).write.parquet(uri(target / "conflicts"))
                evidence_rows, _ = rows_in_files(target / "conflicts")
                silver_rows, _ = rows_in_files(target / "m")
                q_rows, _ = rows_in_files(target / "q")
                status = None
                failpoint("silver.after_stage")
                # Move into place.
                prefix = "nullts-" if key == "null_ts" else None
                for ydir in sorted((target / "m").glob("year=*")):
                    for mdir in sorted(ydir.glob("month=*")):
                        dst = measurements / ydir.name / mdir.name
                        dst.mkdir(parents=True, exist_ok=True)
                        if prefix:
                            for old in dst.glob(prefix + "*"):
                                old.unlink()
                        else:
                            for old in dst.glob("*.parquet"):
                                if not old.name.startswith("nullts-"):
                                    old.unlink()
                        failpoint("silver.after_delete")   # old files gone, none of the new moved in
                        for i, f in enumerate(sorted(mdir.glob("*.parquet"))):
                            f.rename(dst / ((prefix or "") + f.name))
                            if i == 0:
                                failpoint("silver.mid_move")   # old files gone, one new file in place
                qdst = quarantine_root / f"job={key}"
                if qdst.exists():
                    shutil.rmtree(qdst)
                qdst.parent.mkdir(parents=True, exist_ok=True)
                (target / "q").rename(qdst)
                cdst = out_root / "conflicts" / f"job={key}"
                cdst.parent.mkdir(parents=True, exist_ok=True)
                if cdst.exists():
                    shutil.rmtree(cdst)
                (target / "conflicts").rename(cdst)
                shutil.rmtree(target)
            removed = rows_in - silver_rows - q_rows
            seconds = (datetime.now(timezone.utc) - start).total_seconds()
            log.write(f"{key},{rows_in},{silver_rows},{q_rows},{removed},{seconds:.1f},{json.dumps(status) if status else ''}\n")
            log.flush()
            print(f"{key} in={rows_in} silver={silver_rows} quarantine={q_rows} dedup_removed={removed} {seconds:.0f}s", flush=True)
            if removed < 0:
                raise RuntimeError(f"{key}: more output rows than input rows")
            failpoint("silver.before_done")
            done.parent.mkdir(parents=True, exist_ok=True)
            done.write_text(json.dumps({"rows_in": rows_in, "silver": silver_rows, "quarantine": q_rows,
                                        "dedup_removed": removed, "conflict_candidates": evidence_rows, "status": status}), encoding="utf-8")
        log.close()
        meta.update(status="complete")
    except Exception as exc:
        meta.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        meta["finished_utc"] = datetime.now(timezone.utc).isoformat()
        (report / "run.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
        spark.stop()


if __name__ == "__main__":
    main()
