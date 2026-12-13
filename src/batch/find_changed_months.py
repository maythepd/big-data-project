"""Which layer-months must be rebuilt after late-arriving data, and why.

Changes are tracked as time intervals, not whole months, and widened by what each job reads
around a month, so a late file at the end of September does not drag August along:

  archive file of day D   rows of [D - 1 day, D + 2 days)   (a local-date file holds UTC rows
                                                            of the days around it)
  Silver build            months overlapping the change      (rows land in their own month)
  R14 temporal flags      +- context_hours (168 h)           (flatline/spike look across months)
  Gold station_hourly     +- openweather_max_gap_hours (6 h) (gap fill looks at neighbour Gold)
  AQI and daily tables    month M reads Gold [M - 2 days, end of M + 1 day)
  MongoDB                 every Gold or AQI month rebuilt

Only months that exist in the input layer are planned. The stream does not feed Gold yet
(gói D runs Gold with --stream none), so stream rows that arrived after a month's Gold was
built are reported, not planned.

    Input : reports/<archive run>/changes.csv (list_archive_changes.py), stream_copy/,
            config/silver_rules_v1_3.yaml + gold_rules_v1.yaml (context windows),
            _versions/*.jsonl and reports/*/done/ (current versions, build times)
    Output: reports/<run>/plan.json, reports/<run>/stream_lateness.json

    python src/batch/find_changed_months.py --run-id late_data_2026_11_30 \
        --archive-changes reports/archive_changes_2026_11_30/changes.csv
"""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys

import pandas as pd
import pyarrow.dataset as ds
import yaml

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.batch.lake_versions import Versions
from src.common.config import LAKE

ROOT = Path(__file__).resolve().parents[2]
DAY = timedelta(days=1)


def month_start(key):
    y, m = map(int, key.split("-"))
    return datetime(y, m, 1, tzinfo=timezone.utc)


def month_end(key):
    s = month_start(key)
    return datetime(s.year + (s.month == 12), s.month % 12 + 1, 1, tzinfo=timezone.utc)


def merge(intervals):
    out = []
    for s, e in sorted(intervals):
        if out and s <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], e))
        else:
            out.append((s, e))
    return out


def widen(intervals, before, after=None):
    after = before if after is None else after
    return merge([(s - before, e + after) for s, e in intervals])


def months_overlapping(intervals, existing):
    return sorted(k for k in existing if any(s < month_end(k) and e > month_start(k) for s, e in intervals))


def existing_months(root):
    return {f"{int(y.name[5:]):04d}-{int(m.name[6:]):02d}"
            for y in root.glob("year=*") for m in y.glob("month=*") if any(m.glob("*.parquet"))}


def file_rows_interval(key):
    """[first, last + 1 h) of the UTC times in one Bronze archive file, None if unreadable."""
    from src.batch.fetch_recent_archive import bronze_path, read_one
    try:
        t = pd.to_datetime(read_one(bronze_path(key)).column("datetime").to_pandas(), utc=True, errors="coerce")
    except (OSError, ValueError):
        return None
    t = t.dropna()
    return (t.min().to_pydatetime(), t.max().to_pydatetime() + timedelta(hours=1)) if len(t) else None


def archive_intervals(changes_csv, exact=("late_new", "changed")):
    """Changed time intervals, merged; and file counts per status and month.
    Files of the statuses in `exact` give the UTC span of their own rows (read from Bronze);
    the others (new days) the file day widened by -1/+2 days."""
    df = pd.read_csv(changes_csv, parse_dates=["file_date"])
    df = df[df["status"] != "unchanged"]
    intervals, unread = [], 0
    for key in df.loc[df["status"].isin(exact), "key"]:
        span = file_rows_interval(key)
        if span:
            intervals.append(span)
        else:
            unread += 1
    rest = df if unread else df[~df["status"].isin(exact)]     # a missing Bronze file: file days for all
    days = [datetime(d.year, d.month, d.day, tzinfo=timezone.utc) for d in sorted(set(rest["file_date"].dt.date))]
    intervals = merge(intervals + [(d - DAY, d + 2 * DAY) for d in days])
    counts = (df.assign(month=df["file_date"].dt.strftime("%Y-%m")).groupby(["month", "status"]).size()
              .unstack(fill_value=0))
    return intervals, {m: {k: int(v) for k, v in r.items()} for m, r in counts.iterrows()}


def plan_layers(intervals, lake, silver_rules, gold_rules):
    r14_hours = timedelta(hours=int(silver_rules["soft_outliers"]["context_hours"]))
    gap = timedelta(hours=int(gold_rules["sources"].get("openweather_max_gap_hours") or 0))
    have = {"near_silver": existing_months(lake / "near_silver_compact"),
            "silver": existing_months(lake / "silver" / "measurements"),
            "gold": existing_months(lake / "gold" / "station_hourly")}
    silver_months = months_overlapping(intervals, have["near_silver"])
    after_silver = set(have["silver"]) | set(silver_months)
    r14 = widen(intervals, r14_hours)
    r14_months = months_overlapping(r14, after_silver)
    gold = widen(r14, gap)
    gold_months = months_overlapping(gold, after_silver)
    aqi = widen(gold, DAY, 2 * DAY)          # Gold changed at t affects AQI months reading t
    aqi_months = months_overlapping(aqi, set(have["gold"]) | set(gold_months))
    return {"silver_build": silver_months, "r14": r14_months, "gold_hourly": gold_months,
            "aqi_daily": aqi_months, "mongo": sorted(set(gold_months) | set(aqi_months))}, \
        {"near_silver": intervals, "r14": r14, "gold": gold, "aqi": aqi}


def gold_built_utc(lake, month, versions):
    """When the month's current Gold was built: its version entry, else the newest done marker."""
    cur = versions.current("gold_hourly", month)
    if cur and cur["action"] == "build":
        return pd.Timestamp(cur["created_utc"])
    marks = [d / month for d in (lake / "reports").glob("*/done")
             if (d / month).exists() and "gold_version" in (d.parent / "run.json").read_text(encoding="utf-8")
             and "aqi" not in d.parent.name]
    if not marks:
        return None
    return pd.Timestamp(max(f.stat().st_mtime for f in marks), unit="s", tz="UTC")


def stream_report(stream_root, lake, versions):
    readings = stream_root / "readings"
    if not readings.is_dir():
        return {"rows": 0}
    t = ds.dataset(readings, format="parquet", partitioning="hive",
                   exclude_invalid_files=True).to_table(columns=["source", "event_time", "ingested_at"])
    df = t.to_pandas()
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    df["ingested_at"] = pd.to_datetime(df["ingested_at"], utc=True)
    df["lag_h"] = (df["ingested_at"] - df["event_time"]).dt.total_seconds() / 3600
    out = {"rows": int(len(df)), "first_event_utc": str(df["event_time"].min()),
           "last_event_utc": str(df["event_time"].max()), "by_source": {}, "after_gold_build": {}}
    for src, g in df.groupby("source"):
        q = g["lag_h"].quantile([0.5, 0.95, 0.99, 1.0]).round(2)
        out["by_source"][src] = {"rows": int(len(g)), "lag_hours": {"p50": q[0.5], "p95": q[0.95],
                                                                    "p99": q[0.99], "max": q[1.0]}}
    openaq = df[df["source"] == "openaq"].assign(month=lambda d: d["event_time"].dt.strftime("%Y-%m"))
    for month, g in openaq.groupby("month"):
        built = gold_built_utc(lake, month, versions)
        out["after_gold_build"][month] = {"openaq_rows": int(len(g)), "gold_built_utc": str(built),
                                          "arrived_after": int((g["ingested_at"] > built).sum()) if built else None}
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True)
    p.add_argument("--archive-changes", required=True, help="changes.csv of a list_archive_changes run")
    p.add_argument("--stream", default=str(LAKE / "stream_copy"))
    p.add_argument("--silver-rules", default=str(ROOT / "config" / "silver_rules_v1_3.yaml"))
    p.add_argument("--gold-rules", default=str(ROOT / "config" / "gold_rules_v1.yaml"))
    args = p.parse_args()

    report = LAKE / "reports" / args.run_id
    report.mkdir(parents=True, exist_ok=True)
    silver_rules = yaml.safe_load(Path(args.silver_rules).read_text(encoding="utf-8"))
    gold_rules = yaml.safe_load(Path(args.gold_rules).read_text(encoding="utf-8"))
    versions = Versions(LAKE)
    intervals, archive_counts = archive_intervals(LAKE / args.archive_changes
                                                  if not Path(args.archive_changes).is_absolute()
                                                  else args.archive_changes)
    layers, widened = plan_layers(intervals, LAKE, silver_rules, gold_rules)
    current = {layer: {m: (versions.current(layer, m) or {}).get("version")
                       for m in layers["silver_build"] + layers["gold_hourly"]}
               for layer in ("near_silver", "silver", "gold_hourly")}
    plan = {"run_id": args.run_id, "created_utc": datetime.now(timezone.utc).isoformat(),
            "archive_changes": str(args.archive_changes), "layers": layers,
            "changed_intervals": {k: [[s.isoformat(), e.isoformat()] for s, e in v] for k, v in widened.items()},
            "archive_files_by_month": archive_counts, "current_versions": current}
    (report / "plan.json").write_text(json.dumps(plan, indent=2), encoding="utf-8")
    stream = stream_report(Path(args.stream), LAKE, versions)
    (report / "stream_lateness.json").write_text(json.dumps(stream, indent=2, default=str), encoding="utf-8")
    print(json.dumps(layers, indent=2))


if __name__ == "__main__":
    main()
