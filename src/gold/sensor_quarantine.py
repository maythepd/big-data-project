"""Sensor quality control on Gold: quarantine periods of stuck or saturated PM2.5 sensors.

Gold station_daily -> LAKE/gold/quality/sensor_quarantine/run_id=<run>/ (periods + audit days),
CURRENT names the run in use. Consumers drop quarantined days with apply_quarantine().
Rules (qc_v1): docs/sensor-quality-control.md.

    spark-submit --master local[2] --driver-memory 2g src/gold/sensor_quarantine.py --run-id qc_v1_01
"""
import argparse
from datetime import date
import json
from pathlib import Path
import sys
import time

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import LAKE  # noqa: E402
from src.gold.silver_union import uri  # noqa: E402

QC_VERSION = "qc_v1"
QC_ROOT = LAKE / "gold" / "quality" / "sensor_quarantine"
CELL = 0.5                      # degrees; neighbour search looks at the 3 x 3 cells around a station
RULES = dict(min_value=250.0,   # µg/m³ a day needs to open a period (EPA "hazardous")
             km=50.0, k=10, min_neighbours=2,
             min_overlap=30,    # days a neighbour's active span must share with the station's
             ratio=3.0,         # value / neighbour median that opens a period
             repeat=3,          # the same value (to 0.01) this many days at a station opens one too
             hold_ratio=2.0, hold_min=100.0,   # a period goes on while the day stays this high
             max_gap=3,         # days without data a period may span
             min_opens=3)       # fewer opening days: only those days, the run is not extended

PERIOD_SCHEMA = ("location_id long, parameter string, start_date date, end_date date, bad_days int, "
                 "period_days int, max_value double, median_ratio double, reason string")


def haversine_km(lat1, lon1, lat2, lon2):
    r = 3.141592653589793 / 180
    a = (F.sin((lat2 - lat1) * r / 2) ** 2
         + F.cos(lat1 * r) * F.cos(lat2 * r) * F.sin((lon2 - lon1) * r / 2) ** 2)
    return 2 * 6371.0 * F.asin(F.sqrt(a))


def daily_values(spark, start, end, parameters):
    return (spark.read.parquet(uri(LAKE / "gold" / "station_daily"))
            .filter(F.col("year").between(start.year, end.year))
            .filter(F.col("parameter").isin(parameters) & F.col("day_valid")
                    & (F.col("local_date") >= F.lit(start)) & (F.col("local_date") < F.lit(end)))
            .select("location_id", "parameter", "local_date", F.col("value_mean").alias("value"), "lat", "lon"))


def nearest_neighbours(stations, candidates, km, k, min_overlap=0):
    """Stage 1a: up to k stations within km of each candidate, active during at least min_overlap of
    the same days (grid join, haversine, row_number). stations: location_id, lat, lon, first, last."""
    cell = lambda c: F.floor(F.col(c) / CELL).cast("int")  # noqa: E731
    s = stations.select("location_id", "lat", "lon", "first", "last",
                        cell("lat").alias("cy"), cell("lon").alias("cx"))
    around = F.array(*[F.struct(F.lit(dy).alias("dy"), F.lit(dx).alias("dx"))
                       for dy in (-1, 0, 1) for dx in (-1, 0, 1)])
    a = (s.join(F.broadcast(candidates), "location_id").withColumn("o", F.explode(around))
         .select("location_id", F.col("lat").alias("la"), F.col("lon").alias("lo"),
                 F.col("first").alias("f0"), F.col("last").alias("l0"),
                 (F.col("cy") + F.col("o.dy")).alias("cy"), (F.col("cx") + F.col("o.dx")).alias("cx")))
    b = s.select(F.col("location_id").alias("nb_id"), "lat", "lon", "first", "last", "cy", "cx")
    d = haversine_km(F.col("la"), F.col("lo"), F.col("lat"), F.col("lon"))
    overlap = F.datediff(F.least("l0", "last"), F.greatest("f0", "first"))
    w = Window.partitionBy("location_id").orderBy("dist_km", "nb_id")
    return (a.join(b, ["cy", "cx"]).filter(F.col("nb_id") != F.col("location_id"))
            .filter(overlap >= min_overlap)
            .withColumn("dist_km", d).filter(F.col("dist_km") <= km)
            .withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= k)
            .select("location_id", "nb_id", "dist_km"))


def neighbour_context(daily, rules):
    """Stage 1b: every day of the candidate stations with its neighbours' median that day."""
    cand = daily.filter(F.col("value") >= rules["min_value"]).select("location_id").distinct()
    stations = daily.groupBy("location_id").agg(F.first("lat").alias("lat"), F.first("lon").alias("lon"),
                                                F.min("local_date").alias("first"), F.max("local_date").alias("last"))
    pairs = nearest_neighbours(stations, cand, rules["km"], rules["k"], rules["min_overlap"])
    own = daily.join(F.broadcast(cand), "location_id")
    nb_vals = (daily.join(F.broadcast(pairs.select(F.col("nb_id").alias("location_id")).distinct()), "location_id")
               .select(F.col("location_id").alias("nb_id"), "parameter", "local_date", F.col("value").alias("nb")))
    nb = (own.select("location_id", "parameter", "local_date").join(F.broadcast(pairs), "location_id")
          .join(nb_vals, ["nb_id", "parameter", "local_date"])               # large: sort-merge join
          .groupBy("location_id", "parameter", "local_date")
          .agg(F.median("nb").alias("nb_median"), F.count("*").alias("n_neighbours")))
    return (own.join(nb, ["location_id", "parameter", "local_date"], "left")
            .fillna({"n_neighbours": 0}).drop("lat", "lon"))


def day_signals(ctx, rules):
    """Stage 2: ratio to the neighbours, repeated values, and whether a day opens or holds a period."""
    ok_nb = F.col("n_neighbours") >= rules["min_neighbours"]
    ratio = F.when(ok_nb & (F.col("nb_median") > 0), F.col("value") / F.col("nb_median"))
    rep = Window.partitionBy("location_id", "parameter", F.round("value", 2))
    high = F.col("value") >= rules["min_value"]
    by_nb = high & (F.col("ratio") >= rules["ratio"])
    by_rep = high & (F.col("repeat_n") >= rules["repeat"])
    return (ctx.withColumn("ratio", ratio)
            .withColumn("repeat_n", F.count("*").over(rep))
            .withColumn("reason", F.when(by_nb & by_rep, "neighbour+repeated_value")
                        .when(by_nb, "neighbour").when(by_rep, "repeated_value"))
            .withColumn("opens", F.col("reason").isNotNull())
            .withColumn("holds", F.col("opens")
                        | ((F.col("ratio") >= rules["hold_ratio"]) & (F.col("value") >= rules["hold_min"]))
                        | (F.col("ratio").isNull() & high)))


def periods_of(pdf, max_gap, min_opens):
    """Stage 3 (per station and parameter): runs of 'holds' days around 'opens' days, gaps <= max_gap.
    A run with fewer than min_opens opening days keeps only those days (a local hotspot, not a stuck sensor)."""
    pdf = pdf.sort_values("local_date").reset_index(drop=True)
    dates = pd.to_datetime(pdf["local_date"])
    holds, opens = pdf["holds"].to_numpy(), pdf["opens"].to_numpy()
    out, i, n = [], 0, len(pdf)
    while i < n:
        if not holds[i]:
            i += 1
            continue
        j = i                                   # extend the run of holding days
        while j + 1 < n and holds[j + 1] and (dates[j + 1] - dates[j]).days <= max_gap + 1:
            j += 1
        run = pdf.iloc[i:j + 1]
        n_open = int(opens[i:j + 1].sum())
        if n_open == 0:
            parts = []
        elif n_open >= min_opens:
            parts = [run]
        else:                                   # only the opening days, consecutive ones together
            idx = [k for k in range(len(run)) if opens[i + k]]
            groups = [[idx[0]]]
            for k in idx[1:]:
                (groups[-1].append(k) if k == groups[-1][-1] + 1 else groups.append([k]))
            parts = [run.iloc[g] for g in groups]
        for part in parts:
            out.append(dict(location_id=int(pdf["location_id"].iloc[0]), parameter=pdf["parameter"].iloc[0],
                            start_date=part["local_date"].iloc[0], end_date=part["local_date"].iloc[-1],
                            bad_days=int(part["opens"].sum()), period_days=len(part),
                            max_value=float(part["value"].max()), median_ratio=float(part["ratio"].median()),
                            reason=part["reason"].dropna().mode().iloc[0]))
        i = j + 1
    cols = [c.split()[0] for c in PERIOD_SCHEMA.split(", ")]
    return pd.DataFrame(out, columns=cols)


def find_periods(signals, rules):
    gap, min_opens = rules["max_gap"], rules["min_opens"]
    keep = Window.partitionBy("location_id", "parameter")
    return (signals.withColumn("any_open", F.max(F.col("opens").cast("int")).over(keep))
            .filter(F.col("any_open") == 1).drop("any_open")
            .groupBy("location_id", "parameter")
            .applyInPandas(lambda pdf: periods_of(pdf, gap, min_opens), PERIOD_SCHEMA))


def apply_quarantine(df, periods, date_col="local_date"):
    """Stage 5: drop the rows of df that fall in a quarantine period (broadcast range join)."""
    p = periods.select(F.col("location_id").alias("q_id"), F.col("parameter").alias("q_par"), "start_date", "end_date")
    cond = ((df["location_id"] == p["q_id"]) & (df[date_col] >= p["start_date"]) & (df[date_col] <= p["end_date"]))
    if "parameter" in df.columns:
        cond = cond & (df["parameter"] == p["q_par"])
    return df.join(F.broadcast(p), cond, "left_anti")


def hourly_local_date(shift_hours):
    """Gold's local day of an hour: hours are labelled 01..24, so 00:00 belongs to the day before."""
    return F.to_date(F.timestamp_seconds(F.unix_timestamp("hour_utc") + F.col("utc_offset_min") * 60
                                         - shift_hours * 3600))


def current_run(root=QC_ROOT):
    f = root / "CURRENT"
    return f.read_text().strip() if f.exists() else None


def load_periods(spark, root=QC_ROOT):
    run = current_run(root)
    if run is None:
        raise FileNotFoundError(f"no {root / 'CURRENT'}: run sensor_quarantine.py first")
    return spark.read.parquet(uri(root / f"run_id={run}" / "periods"))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", required=True)
    p.add_argument("--start", default="2016-01-01")
    p.add_argument("--end", default="2026-12-01", help="exclusive")
    p.add_argument("--parameters", default="pm25", help="the thresholds are for PM2.5 in µg/m³")
    p.add_argument("--no-current", action="store_true", help="write the run but leave CURRENT as it is")
    args = p.parse_args()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    out = QC_ROOT / f"run_id={args.run_id}"
    t0, timings = time.time(), {}

    spark = (SparkSession.builder.appName("OpenAQ-SensorQuarantine")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "32")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    def step(name, fn):
        t = time.time()
        r = fn()
        timings[name] = round(time.time() - t, 1)
        print(f"{name}: {timings[name]} s", flush=True)
        return r

    daily = daily_values(spark, start, end, args.parameters.split(",")).persist(StorageLevel.MEMORY_AND_DISK)
    signals = day_signals(neighbour_context(daily, RULES), RULES).persist(StorageLevel.MEMORY_AND_DISK)
    step("signals", signals.count)
    periods = find_periods(signals, RULES).withColumn("qc_version", F.lit(QC_VERSION)) \
        .withColumn("build_run_id", F.lit(args.run_id))
    step("periods", lambda: periods.coalesce(1).write.mode("overwrite").parquet(uri(out / "periods")))
    periods = spark.read.parquet(uri(out / "periods"))
    audit = signals.filter(F.col("opens") | (F.col("value") >= RULES["min_value"]))
    in_period = apply_quarantine(audit, periods)
    audit = (audit.join(in_period.select("location_id", "parameter", "local_date").withColumn("kept", F.lit(True)),
                        ["location_id", "parameter", "local_date"], "left")
             .withColumn("verdict", F.when(F.col("kept").isNull(), "quarantined")
                         .when(F.col("ratio").isNull(), "unverified").otherwise("confirmed")).drop("kept"))
    step("audit", lambda: audit.coalesce(1).write.mode("overwrite").parquet(uri(out / "days")))

    per = periods.toPandas()
    days = spark.read.parquet(uri(out / "days")).groupBy("verdict").count().toPandas()
    summary = {"run_id": args.run_id, "qc_version": QC_VERSION, "rules": RULES, "start": args.start,
               "end": args.end, "parameters": args.parameters,
               "periods": len(per), "stations": int(per["location_id"].nunique()),
               "quarantined_days": int(per["period_days"].sum()), "opening_days": int(per["bad_days"].sum()),
               "reasons": per["reason"].value_counts().to_dict(),
               "high_days_by_verdict": dict(zip(days["verdict"], days["count"].astype(int))),
               "timings_s": timings, "seconds": round(time.time() - t0, 1)}
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    if not args.no_current:
        (QC_ROOT / "CURRENT").write_text(args.run_id + "\n")
    print(json.dumps(summary, default=str), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
