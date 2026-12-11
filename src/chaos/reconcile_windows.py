"""Check a stream_windows run against what the replay sent and against batch R14.

    Input : LAKE/replay/<replay run>/ (manifest, replay.json), LAKE/stream_windows/<run>/,
            the same Silver slice (for values and the batch dq_flags)
    Output: LAKE/reports/<run>/windows.json
    Run   : python src/chaos/reconcile_windows.py --run-id c1_wm2h --replay-run c_replay
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

import pandas as pd

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.chaos import replay
from src.common.config import LAKE


def sent_readings(replay_dir):
    """Acknowledged messages with their value, lateness and the batch R14 flags of their Silver row."""
    a = json.loads((replay_dir / "replay.json").read_text())["args"]
    rows = replay.load(a["month"], datetime.fromisoformat(a["start"]).replace(tzinfo=timezone.utc), a["hours"],
                       a["limit"], a["parameters"].split(",") if a.get("parameters") else None,
                       a.get("location_share", 1.0), a["seed"], replay.COLUMNS + ["dq_flags"])
    m = pd.read_parquet(replay_dir / "manifest.parquet")
    m = m[m.acked & (m.variant == "v2")].copy()
    m["value"] = [float(rows[i]["value_raw"]) for i in m.row]
    flags = [rows[i]["dq_flags"] or [] for i in m.row]
    m["batch_flatline"] = ["flatline" in f for f in flags]
    m["batch_spike"] = ["spike" in f for f in flags]
    m["event_time"] = pd.to_datetime(m.event_time, utc=True)
    m["hour"] = m.event_time.dt.floor("h")
    return m, a


def check_hourly(m, out):
    exp = (m.groupby(["station_id", "parameter", "hour"])
           .agg(expected=("value", "size"), on_time=("late", lambda s: int((~s).sum())), exp_mean=("value", "mean"))
           .reset_index())
    upd = pd.read_parquet(out / "hourly_updates")
    upd["hour"] = pd.to_datetime(upd.hour, utc=True)
    upd["batch_id"] = upd.batch_id.astype(int)
    last = upd.sort_values("batch_id").groupby(["station_id", "parameter", "hour"]).tail(1)
    n_upd = upd.groupby(["station_id", "parameter", "hour"]).size().rename("updates").reset_index()
    j = exp.merge(last, on=["station_id", "parameter", "hour"], how="outer").merge(
        n_upd, on=["station_id", "parameter", "hour"], how="left")
    j["readings"] = j.readings.fillna(0).astype(int)
    same = j[j.readings == j.expected]
    return {
        "windows_expected": int(exp.shape[0]), "windows_in_stream": int(last.shape[0]),
        "windows_missing": int((j.readings == 0).sum()),
        "readings_expected": int(exp.expected.sum()), "readings_in_stream": int(j.readings.sum()),
        "readings_missing": int((j.expected.fillna(0) - j.readings).sum()),
        "late_messages": int(m.late.sum()),
        "windows_complete": int(same.shape[0]),
        "windows_short": int((j.readings < j.expected).sum()),
        "windows_short_of_on_time": int((j.readings < j.on_time).sum()),
        "windows_over": int((j.readings > j.expected.fillna(0)).sum()),
        "max_mean_diff_complete": float((same["mean"] - same.exp_mean).abs().max()) if len(same) else None,
        "windows_updated_more_than_once": int((j.updates.fillna(0) > 1).sum()),
        "update_batches": int(upd.batch_id.nunique()), "updated_rows_written": int(upd.shape[0]),
    }


def check_ranking(m, out):
    exp = m.groupby(["station_id", "parameter"]).agg(expected=("value", "size"), exp_mean=("value", "mean"))
    got = pd.read_parquet(out / "ranking_last").set_index(["station_id", "parameter"])
    j = exp.join(got, how="outer")
    emitted = [json.loads(x)["rows"] for x in (out / "ranking_batches.jsonl").read_text().splitlines()]
    return {"keys_expected": int(exp.shape[0]), "keys_in_stream": int(got.shape[0]),
            "complete_batches": len(emitted), "complete_rows_emitted": int(sum(emitted)),
            "count_mismatch": int((j.readings.fillna(-1) != j.expected.fillna(-1)).sum()),
            "max_mean_diff": float((j["mean"] - j.exp_mean).abs().max())}


def check_flags(m, out):
    f = pd.read_parquet(out / "flags")
    for c in ("start", "end"):
        f[c] = pd.to_datetime(f[c], utc=True)
    runs = (f[f.flag == "flatline"].groupby(["sensors_id", "parameter", "start"]).end.max().reset_index())
    m = m.copy()
    m["stream_flatline"] = False
    by_sensor = {k: g for k, g in m.groupby(["sensors_id", "parameter"])}
    for r in runs.itertuples():
        g = by_sensor.get((r.sensors_id, r.parameter))
        if g is not None:
            m.loc[g.index[(g.event_time >= r.start) & (g.event_time <= r.end)], "stream_flatline"] = True
    spikes = f[f.flag == "spike"][["sensors_id", "parameter", "start"]].drop_duplicates()
    spikes = spikes.rename(columns={"start": "event_time"}).assign(stream_spike=True)
    spikes["event_time"] = spikes.event_time.astype("datetime64[ns, UTC]")
    m["event_time"] = m.event_time.astype("datetime64[ns, UTC]")
    m = m.merge(spikes, on=["sensors_id", "parameter", "event_time"], how="left")
    m["stream_spike"] = m.stream_spike.eq(True)
    m = m.merge(same_input_flags(m), on=["sensors_id", "parameter", "event_time"], how="left")
    for k in ("flatline", "spike"):
        m[f"input_{k}"] = m[f"input_{k}"].eq(True)
    res = {"flag_rows": int(f.shape[0]), "flag_events": f.event.value_counts().to_dict(),
           "flatline_runs": int(runs.shape[0])}
    for k in ("flatline", "spike"):
        st = m[f"stream_{k}"]
        res[k] = {ref: {"both": int((st & b).sum()), "stream_only": int((st & ~b).sum()),
                        "batch_only": int((~st & b).sum())}
                  for ref, b in [("same_input", m[f"input_{k}"]), ("silver_full_context", m[f"batch_{k}"])]}
    return res


def same_input_flags(m):
    """Batch R14 (src/silver/rules.py) on exactly the replayed readings."""
    from pyspark.sql import SparkSession, functions as F
    from src.silver import rules as R
    spark = (SparkSession.builder.master("local[1]").appName("reconcile-windows")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    rules = R.load_rules()
    pdf = m[["sensors_id", "parameter", "event_time", "value"]].rename(columns={"event_time": "datetime_utc"})
    df = spark.createDataFrame(pdf)
    out = (R.spike_kind(R.flatline_kind(df, rules), rules)
           .where("flatline_kind IS NOT NULL OR spike_kind IS NOT NULL")
           .select("sensors_id", "parameter", F.unix_millis("datetime_utc").alias("ms"),
                   F.col("flatline_kind").isNotNull().alias("input_flatline"),
                   F.col("spike_kind").isNotNull().alias("input_spike"))
           .toPandas())
    spark.stop()
    out["event_time"] = pd.to_datetime(out.pop("ms"), unit="ms", utc=True).astype("datetime64[ns, UTC]")
    return out


def progress(out):
    """Per query: batches, time spent, largest state, and rows a complete-mode sink re-emits."""
    res = {}
    for line in (out / "progress.jsonl").read_text().splitlines():
        p = json.loads(line)
        if not p.get("query") or p.get("idle"):
            continue
        q = res.setdefault(p["query"], {"batches": 0, "seconds": 0.0, "max_state_rows": 0,
                                        "max_state_mb": 0.0, "state_rows_summed": 0})
        q["batches"] += 1
        q["seconds"] += (p.get("duration_ms") or {}).get("triggerExecution", 0) / 1000
        q["max_state_rows"] = max(q["max_state_rows"], p.get("state_rows") or 0)
        q["max_state_mb"] = max(q["max_state_mb"], round((p.get("state_memory_bytes") or 0) / 2**20, 1))
        q["state_rows_summed"] += p.get("state_rows") or 0
    for q in res.values():
        q["seconds"] = round(q["seconds"], 1)
    return res


def dropped(out):
    drops = {}
    for line in (out / "progress.jsonl").read_text().splitlines():
        p = json.loads(line)
        if p.get("query"):
            drops[p["query"]] = drops.get(p["query"], 0) + int(p.get("dropped_by_watermark") or 0)
    return drops


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True, help="stream_windows run")
    p.add_argument("--replay-run", required=True)
    args = p.parse_args()
    out = LAKE / "stream_windows" / args.run_id
    m, replay_args = sent_readings(LAKE / "replay" / args.replay_run)
    res = {"run_id": args.run_id, "replay_run": args.replay_run, "replay_args": replay_args,
           "stream_args": json.loads((out / "run.json").read_text()) if (out / "run.json").exists() else None,
           "messages": int(m.shape[0]), "dropped_by_watermark": dropped(out), "progress": progress(out)}
    if (out / "hourly_updates").exists():
        res["hourly"] = check_hourly(m, out)
    if (out / "ranking_last").exists():
        res["ranking"] = check_ranking(m, out)
    if (out / "flags").exists():
        res["flags"] = check_flags(m, out)
    report = LAKE / "reports" / args.run_id
    report.mkdir(parents=True, exist_ok=True)
    (report / "windows.json").write_text(json.dumps(res, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: v for k, v in res.items() if k != "replay_args"}, indent=2, default=str))


if __name__ == "__main__":
    main()
