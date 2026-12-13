"""Paired fault injection on sampled PM2.5 observations. No writes to lake tables."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import SparkSession

from src.bench.transformation_audit import SCHEMA
from src.common.schema import make_openaq_message
from src.gold.silver_union import load_gold_rules, use_reason
from src.silver.build_silver import silver_frame
from src.silver.rules import DEFAULT_RULES, load_rules, flatline_kind, spike_kind
from src.streaming.silver_batch_writer import clean_batch
from src.streaming.stateful_flags import SensorFlags


def observe(path):
    series = defaultdict(dict)
    counts = Counter()
    columns = "sensors_id datetime_utc parameter_raw units_raw value_raw lat lon value dq_status dq_flags".split()
    with pq.ParquetFile(path, pre_buffer=False) as pf:
        for batch in pf.iter_batches(8192, columns=columns, use_threads=False):
            for r in batch.to_pylist():
                counts[r["dq_status"]] += 1
                counts.update(r["dq_flags"] or [])
                value = r["value"]
                counts["value_invariant_errors"] += ((r["dq_status"] == "invalid") != (value is None)
                                                      or (value is not None and not math.isfinite(value)))
                blocked = {"unit_suspect", "flatline", "spike", "unit_unconverted"}
                counts["blocked_marked_valid"] += bool(blocked.intersection(r["dq_flags"] or [])
                                                        and r["dq_status"] == "valid")
                if r["parameter_raw"] != "pm25" or r["units_raw"] != "µg/m³":
                    continue
                try:
                    v = float(r["value_raw"])
                except (TypeError, ValueError):
                    continue
                lat, lon = r["lat"], r["lon"]
                if not (1 <= v <= 70 and lat and lon and -90 <= lat <= 90 and -180 <= lon <= 180 and lat != lon):
                    continue
                t = datetime.fromtimestamp(r["datetime_utc"].replace(tzinfo=timezone.utc).timestamp(), timezone.utc)
                h = int(t.timestamp()) // 3600
                hourly = series[r["sensors_id"]]
                candidate = (t, v, lat, lon)
                hourly[h] = min(hourly.get(h, candidate), candidate)
    for sid, hourly in sorted(series.items()):
        for h in sorted(hourly):
            if all(i in hourly for i in range(h, h+25)):
                window = [hourly[i] for i in range(h, h+25)]
                if len({x[1] for x in window}) > 1:
                    yield sid, window, counts
                    break


def paired(spark, rules, windows):
    rows, messages, labels = [], [], {}
    build = "2026-12-01T00:00:00Z"
    unit = "µg/m³"
    for window in windows:
        t, v, lat, lon = window[0]
        stamp = t.isoformat()
        for label, values, x, y in [
            ("control", [v], lat, lon), ("missing", [None], lat, lon),
            ("text", ["3,14"], lat, lon), ("nonfinite", ["Infinity"], lat, lon),
            ("sentinel", [-999], lat, lon), ("range", [1501], lat, lon),
            ("bad_lat", [v], 91., lon), ("swap", [v], lon, lat),
            ("bias", [v*1.6], lat, lon), ("scale_down", [v/1000], lat, lon),
            ("conflict", [v, v+1], lat, lon), ("repeat", [v, v], lat, lon)
        ]:
            key = len(labels)+1
            labels[key] = label
            for value in values:
                raw = str(value) if value is not None else None
                num = None if raw in (None, "3,14") else float(raw)
                rows.append(("1", str(key), "test", stamp, "pm25", unit, raw, num, x, y, t, "a"))
                msg = make_openaq_message(1, key, x, y, "pm25", raw, unit, t, "test")
                msg["datetime_local_raw"] = stamp
                messages.append((json.dumps(msg).encode(), "test", 0, len(messages), t))
    dim = spark.createDataFrame([], "location_id string, lat_ref double, lon_ref double, location_kind string")
    batch, q = silver_frame(spark.createDataFrame(rows, SCHEMA), rules, dim, build, "audit", 1, 1, None)
    stream, sq = clean_batch(spark.createDataFrame(messages,
        "value binary, topic string, partition int, offset long, timestamp timestamp"), rules, dim, build, "audit")
    assert not q.take(1) and not sq.take(1)

    def collect(frame):
        data = frame.select("sensors_id", "datetime_utc", "dq_status", "dq_flags", "value", "lat", "lon",
                            "dup_count", use_reason(load_gold_rules()).alias("gold")).collect()
        assert len(data) == len(labels)
        return {r.sensors_id: r for r in data}

    a, b = collect(batch), collect(stream)
    assert a.keys() == b.keys() == labels.keys()
    results = defaultdict(Counter)
    for key, r in a.items():
        c = results[labels[key]]
        c["keys"] += 1
        c["flagged"] += bool(r.dq_flags)
        c["excluded"] += r.gold in ("invalid", "suspect_excluded")
        c["stream_diff"] += r != b[key]
    return results


def temporal(spark, rules, windows):
    rows, labels = [], {}
    out = defaultdict(Counter)
    for window in windows:
        for label in ("control", "held", "spike", "moderate"):
            key = len(labels)+1
            labels[key] = label
            state = SensorFlags((key, "pm25"), None, rules)
            for i, (t, v, _, _) in enumerate(window):
                t = t.replace(minute=0, second=0, microsecond=0)
                if label == "held":
                    v = 10.
                elif label != "control" and i == 12:
                    v = 900. if label == "spike" else 200.
                rows.append((key, "pm25", t, v))
                state.add(int(t.timestamp())*1000, v, "test")
            state.finish()
            out[label]["windows"] += 1
            out[label]["stream_flagged"] += bool(state.out)
    df = spark.createDataFrame(rows, "sensors_id long, parameter string, datetime_utc timestamp, value double")
    result = spike_kind(flatline_kind(df, rules), rules)
    detected = result.filter("spike_kind is not null or flatline_kind is not null").select("sensors_id").distinct()
    keys = {r.sensors_id for r in detected.collect()}
    for key, label in labels.items():
        out[label]["batch_flagged"] += key in keys
    return out


def main(root):
    rules = load_rules()
    results = {"config_sha256": hashlib.sha256(DEFAULT_RULES.read_bytes()).hexdigest(), "observed": {}}
    windows = []
    for name in ["2025-01", "2026-10"]:
        sample = list(observe(root / (name+".parquet")))
        assert sample, name
        results["observed"][name] = {"counts": sample[0][2], "windows": len(sample)}
        windows.extend(w for _, w, _ in sample)
    spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    try:
        results["paired"] = paired(spark, rules, windows)
        results["temporal"] = temporal(spark, rules, windows)
    finally:
        spark.stop()
    print(json.dumps(results, indent=2, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sample", type=Path)
    main(parser.parse_args().sample)
