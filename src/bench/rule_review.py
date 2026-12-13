"""Evaluate rule alternatives on bounded Silver samples and existing dimension evidence."""
import argparse
from collections import Counter
from itertools import groupby
import json
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

from src.silver.build_sensor_units import decide_channels
from src.gold.silver_union import load_gold_rules
from src.silver.rules import SOFT_FLAGS, flatline_kind, spike_kind, load_rules, valid_coordinate
from src.streaming.stateful_flags import SensorFlags, TIMEOUT_MS


def units(lake, rules):
    rl = rules["unit_relabel"]
    def read(name):
        with pq.ParquetFile(lake / "reports" / name, pre_buffer=False) as pf:
            return pf.read(use_threads=False).to_pandas()
    gas = read("gas_sensor_agreement_01/pair_ratios.parquet")
    twins = gas[gas.factor.isin(rl["gas_twin_factors"])]
    t = read("temperature_channels_02/channel_decisions.parquet")
    actions = decide_channels(t, rl)
    changes = actions[actions.action.str.startswith("relabel")]
    linked = changes.merge(t.assign(sensors_id=t.sensors_id.astype(str)), on=["sensors_id", "units_l"],
                           validate="one_to_one")
    weak = (linked.ref_hours < 24) | (linked.n_neighbours < 3)
    review = linked.loc[weak, ["sensors_id", "action", "n_neighbours", "ref_hours", "rows"]]
    return dict(review=review.sort_values("sensors_id").to_dict("records"), twin_pairs=len(twins), tied_rows=int((twins.hi_rows == twins.lo_rows).sum()),
                channels=len(t), actions=actions.action.value_counts().to_dict(),
                weak_relabels=int(weak.sum()), weak_rows=int(linked.loc[weak, "rows"].sum()),
                error_improved=int((linked.err_other < linked.err_declared).sum()),
                declared_median_error=float(linked.err_declared.median()),
                alternative_median_error=float(linked.err_other.median()))


def swap_candidate(a, b):
    """Advisory only. Check reversed coordinates against the dominant pair rounded to 5 decimals."""
    x, y = F.col("lat_ref"), F.col("lon_ref")
    strong = ((F.col("location_kind") == "fixed") & valid_coordinate("lat_ref", "lon_ref")
              & (F.abs(x-y) >= 1) & (F.col("ref_share") >= .95))
    return F.coalesce(strong & (F.abs(a-y) <= .0000051) & (F.abs(b-x) <= .0000051), F.lit(False))


def spatial(spark, data, lake):
    dim = spark.read.parquet(str(lake / "silver/dim_location")).filter("location_kind='fixed'")
    if dim.groupBy("location_id").count().filter("count > 1").take(1):
        raise ValueError("Nonunique fixed reference")
    joined = data.filter("coord_source='row'").join(F.broadcast(dim), "location_id", "left")
    a, b, x, y = map(F.col, ["lat", "lon", "lat_ref", "lon_ref"])
    strong = (F.abs(x-y) >= 1) & (F.col("ref_share") >= .95)
    matches = swap_candidate(b, a)
    swapped = swap_candidate(a, b)
    legal = F.abs(b) <= 90
    checks = dict(fixed=x.isNotNull(), eligible=strong, observed_swap=swapped,
                  range_detected=~legal, extra_detected=legal & matches, missed=legal & ~F.coalesce(matches, F.lit(False)))
    return joined.agg(F.count("*").alias("rows"), *[
        F.count(F.when(v, 1)).alias(k) for k, v in checks.items()]).first().asDict()


def replay(group, rules, timeout):
    live = SensorFlags(group[0][:2], None, rules)
    events = []
    for row in group:
        if timeout and live.s["last_time"] is not None and row.t-live.s["last_time"] > TIMEOUT_MS:
            live.finish()
            events.extend(live.out)
            live = SensorFlags(row[:2], None, rules)
        live.add(row.t, row.value, "sample")
    live.finish()
    flags = {"spike": set(), "flatline": set()}
    for event in events + live.out:
        start, end = (event[k].value // 1000000 for k in ("start", "end"))
        if event["flag"] == "spike":
            flags["spike"].add(start)
        else:
            flags["flatline"].update(r.t for r in group if start <= r.t <= end)
    return flags


def temporal(data, rules):
    allowed = set(load_gold_rules()["usable"]["allowed_suspect_flags"])
    blocked = sorted(set(SOFT_FLAGS) - {"flatline", "spike"} - allowed)
    df = data.filter("dq_status != 'invalid' and value is not null").select(
        "sensors_id", "parameter", "datetime_utc", "value",
        (~F.exists("dq_flags", lambda f: f.isin(*blocked))).alias("usable"))
    result = spike_kind(flatline_kind(df, rules), rules).select(
        "sensors_id", "parameter", F.unix_millis("datetime_utc").alias("t"), "value", "spike_kind", "flatline_kind", "usable")
    it = result.repartition(16, "sensors_id").sortWithinPartitions("sensors_id", "parameter", "t").toLocalIterator()
    totals = Counter()
    for _, records in groupby(it, key=lambda r: r[:2]):
        group = list(records)
        totals["rows"] += len(group)
        totals["ms_collisions"] += len(group)-len({r.t for r in group})
        for timeout in (False, True):
            flags = replay(group, rules, timeout)
            eligible = {r.t for r in group if r.usable}
            batch_block = {r.t for r in group if r.spike_kind or r.flatline_kind}
            live_block = flags["spike"] | flags["flatline"]
            prefix = "gap3h_" if timeout else "ordered_"
            totals[prefix+"batch_rejects_only"] += len(eligible & (batch_block-live_block))
            totals[prefix+"live_rejects_only"] += len(eligible & (live_block-batch_block))
            for kind, signal in flags.items():
                batch = {r.t for r in group if r[kind+"_kind"]}
                label = ("gap3h_" if timeout else "ordered_")+kind
                totals[label+"_both"] += len(batch & signal)
                totals[label+"_batch_only"] += len(batch - signal)
                totals[label+"_live_only"] += len(signal - batch)
    return totals


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("lake", type=Path)
    parser.add_argument("sample", type=Path)
    args = parser.parse_args()
    rules = load_rules()
    out = {"units": units(args.lake, rules)}
    spark = (SparkSession.builder.config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", "false").getOrCreate())
    try:
        for name in ("2025-01", "2026-10"):
            df = spark.read.parquet(str(args.sample / (name+".parquet")))
            out[name] = dict(spatial=spatial(spark, df, args.lake), temporal=temporal(df, rules))
    finally:
        spark.stop()
    print(json.dumps(out, indent=2, sort_keys=True, allow_nan=False))
