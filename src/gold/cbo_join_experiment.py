"""E2: does the cost-based optimizer reorder a badly written four-table join?

Variants: no_stats, table_stats, column_stats (CBO + joinReorder), hand_ordered.

    Input : gold/station_hourly + station_daily of one month, silver/dim_location,
            data/dim/openaq_locations.parquet
    Output: reports/<run>/cbo.json, reports/<run>/plans/<variant>.txt and <variant>_cost.txt
    Run   : spark-submit --master local[4] --driver-memory 3g src/gold/cbo_join_experiment.py \
                --run-id cbo_join_2026_10 --month 2026-10 [--aqe true|false]
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
import time

from pyspark.sql import SparkSession

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import DIM_DIR, LAKE
from src.gold.silver_union import uri

BAD_ORDER = """
SELECT l.location_name, h.parameter, count(*) AS hours, avg(h.value_mean) AS hourly_mean,
       avg(d.max_1h) AS daily_max_1h
FROM hourly h
JOIN daily d ON d.location_id = h.location_id AND d.parameter = h.parameter
            AND d.local_date = to_date(h.hour_utc)
JOIN loc l   ON l.location_id_num = h.location_id
JOIN vn v    ON v.station_id = h.location_id
GROUP BY l.location_name, h.parameter
"""
GOOD_ORDER = """
SELECT l.location_name, h.parameter, count(*) AS hours, avg(h.value_mean) AS hourly_mean,
       avg(d.max_1h) AS daily_max_1h
FROM vn v
JOIN hourly h ON h.location_id = v.station_id
JOIN loc l    ON l.location_id_num = h.location_id
JOIN daily d  ON d.location_id = h.location_id AND d.parameter = h.parameter
             AND d.local_date = to_date(h.hour_utc)
GROUP BY l.location_name, h.parameter
"""
JOIN_COLUMNS = {"hourly": ["location_id", "parameter", "hour_utc"],
                "daily": ["location_id", "parameter", "local_date"],
                "loc": ["location_id_num"], "vn": ["station_id"]}


def explain(df, mode):
    jvm = df.sparkSession._jvm
    return df._jdf.queryExecution().explainString(jvm.org.apache.spark.sql.execution.ExplainMode.fromString(mode))


def joins(plan_text):
    """Join operators of the final physical plan, in the order the formatted plan lists them."""
    head = plan_text.split("\n\n")[0]
    return re.findall(r"(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin)", head)


def register(spark, month):
    y, m = map(int, month.split("-"))
    paths = {"hourly": LAKE / "gold" / "station_hourly" / f"year={y}" / f"month={m}",
             "daily": LAKE / "gold" / "station_daily" / f"year={y}" / f"month={m}",
             "loc": LAKE / "silver" / "dim_location", "vn": DIM_DIR / "openaq_locations.parquet"}
    for name, path in paths.items():
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"CREATE TABLE {name} USING parquet LOCATION '{uri(path)}'")
    return {k: str(v) for k, v in paths.items()}


def run(spark, sql, repeat):
    best, rows = None, None
    for _ in range(repeat):
        t0 = time.time()
        rows = spark.sql(sql).collect()
        best = min(best or 1e9, time.time() - t0)
    return round(best, 2), len(rows)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True)
    p.add_argument("--month", required=True, help="YYYY-MM")
    p.add_argument("--repeat", type=int, default=2)
    p.add_argument("--aqe", choices=["true", "false"], default="true")
    args = p.parse_args()

    report = LAKE / "reports" / args.run_id
    (report / "plans").mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("cbo-join-experiment")
             .config("spark.sql.catalogImplementation", "in-memory")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", args.aqe)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    out = {"run_id": args.run_id, "month": args.month, "aqe": args.aqe, "tables": register(spark, args.month),
           "started_utc": datetime.now(timezone.utc).isoformat(), "variants": {}, "analyze_seconds": {}}

    def variant(name, sql, cbo):
        spark.conf.set("spark.sql.cbo.enabled", str(cbo).lower())
        spark.conf.set("spark.sql.cbo.joinReorder.enabled", str(cbo).lower())
        df = spark.sql(sql)
        formatted, cost = explain(df, "formatted"), explain(df, "cost")
        (report / "plans" / f"{name}.txt").write_text(formatted, encoding="utf-8")
        (report / "plans" / f"{name}_cost.txt").write_text(cost, encoding="utf-8")
        seconds, n = run(spark, sql, args.repeat)
        out["variants"][name] = {"cbo": cbo, "seconds": seconds, "result_rows": n, "joins": joins(formatted),
                                 "first_scan": re.findall(r"Scan parquet spark_catalog\.default\.(\w+)", formatted)[:1]}
        print(name, out["variants"][name], flush=True)

    variant("no_stats", BAD_ORDER, cbo=False)
    t0 = time.time()
    for t in JOIN_COLUMNS:
        spark.sql(f"ANALYZE TABLE {t} COMPUTE STATISTICS")
    out["analyze_seconds"]["table"] = round(time.time() - t0, 1)
    variant("table_stats", BAD_ORDER, cbo=True)
    t0 = time.time()
    for t, cols in JOIN_COLUMNS.items():
        spark.sql(f"ANALYZE TABLE {t} COMPUTE STATISTICS FOR COLUMNS {', '.join(cols)}")
    out["analyze_seconds"]["columns"] = round(time.time() - t0, 1)
    variant("column_stats", BAD_ORDER, cbo=True)
    variant("hand_ordered", GOOD_ORDER, cbo=False)
    out["table_stats"] = {t: spark.sql(f"DESCRIBE TABLE EXTENDED {t}").filter("col_name = 'Statistics'")
                          .collect()[0]["data_type"] for t in JOIN_COLUMNS}
    out["finished_utc"] = datetime.now(timezone.utc).isoformat()
    (report / "cbo.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("variants", "analyze_seconds", "table_stats")}, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
