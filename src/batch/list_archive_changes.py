"""Late-arriving data in the OpenAQ S3 archive: list it again and compare with an earlier listing.

OpenAQ writes one file per location and day (location-<id>-<yyyymmdd>.csv.gz). A file can appear
days after its date, or be rewritten later with more rows. The earlier listing
(reports/archive_recent_01/manifest.csv) kept only key and size, so this listing also records
ETag and LastModified: LastModified is when the file's current version was written, which gives
how late each day's data is final.

Each file of --start..--end gets one status against --previous:
  unchanged   same size as before
  changed     size differs: rewritten after the previous listing (late rows or corrections)
  late_new    file date inside the previous range, but the file was not there before
  new_day     file date after the previous range (new data, not late)
  gone        listed before, missing now (only within the previous range)

    Input : S3 openaq-data-archive (public, unsigned), --previous manifest(s)
    Output: reports/<run>/manifest.csv   key, size, etag, last_modified, location_id, file_date
            reports/<run>/changes.csv    every file that is not unchanged, with old and new size
            reports/<run>/lateness.json  lateness = LastModified - end of the file's UTC day:
                                         percentiles, share final after 1/3/7/30 days, per month
            reports/<run>/run.json

    .venv/bin/python src/batch/list_archive_changes.py --run-id archive_changes_2026_11_30 \
        --start 2026-09-29 --previous reports/archive_recent_01/manifest.csv
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import time

import pandas as pd

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.batch.fetch_recent_archive import FILE_DATE, LAKE, months
from src.batch.utils import BUCKET, PREFIX, s3_client

STATUSES = ["unchanged", "changed", "late_new", "new_day", "gone"]
FINAL_AFTER_DAYS = [1, 3, 7, 30]


def location_prefixes(client, location_ids=None):
    if location_ids:
        return [f"{PREFIX}locationid={i}/" for i in location_ids]
    return [p["Prefix"] for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=PREFIX, Delimiter="/") for p in page.get("CommonPrefixes", [])
        if p["Prefix"].startswith(PREFIX + "locationid=")]


def list_location(client, prefix, start, end):
    """(key, size, etag, last_modified) of the location's files dated start..end."""
    out = []
    for y, m in months(start, end):
        token = None
        while True:
            req = {"Bucket": BUCKET, "Prefix": f"{prefix}year={y}/month={m:02d}/"}
            if token:
                req["ContinuationToken"] = token
            page = client.list_objects_v2(**req)
            for o in page.get("Contents", []):
                d = FILE_DATE.search(o["Key"])
                if d and o["Size"] > 0 and start <= datetime.strptime(d.group(1), "%Y%m%d").date() <= end:
                    out.append((o["Key"], o["Size"], o["ETag"].strip('"'), o["LastModified"].isoformat()))
            if not page.get("IsTruncated"):
                break
            token = page["NextContinuationToken"]
    return out


def list_archive(start, end, workers, location_ids=None):
    client = s3_client()
    prefixes = location_prefixes(client, location_ids)
    rows, failed, t0 = [], [], time.time()
    with ThreadPoolExecutor(workers) as pool:
        futures = {pool.submit(list_location, client, p, start, end): p for p in prefixes}
        for i, f in enumerate(as_completed(futures), 1):
            try:
                rows += f.result()
            except Exception as exc:                   # one location must not lose the whole listing
                failed.append((futures[f], f"{type(exc).__name__}: {exc}"))
            if i % 5000 == 0:
                print(f"listed {i}/{len(prefixes)} locations, {len(rows)} files, {time.time() - t0:.0f} s", flush=True)
    df = pd.DataFrame(rows, columns=["key", "size", "etag", "last_modified"])
    df["last_modified"] = pd.to_datetime(df["last_modified"], utc=True)
    return with_key_parts(df), len(prefixes), failed, round(time.time() - t0, 1)


def with_key_parts(df):
    df["location_id"] = df["key"].str.extract(r"locationid=(\d+)/", expand=False).astype("int64")
    df["file_date"] = pd.to_datetime(df["key"].str.extract(r"-(\d{8})\.csv\.gz$", expand=False), format="%Y%m%d")
    return df


def read_previous(paths):
    """Earlier listings, later files win per key. Returns (frame, listed_utc of the newest one)."""
    frames, listed = [], None
    for p in paths:
        prev = pd.read_csv(p, usecols=["key", "size"])
        frames.append(prev)
        mtime = datetime.fromtimestamp(Path(p).stat().st_mtime, timezone.utc)
        listed = mtime if listed is None else max(listed, mtime)
    prev = pd.concat(frames).drop_duplicates("key", keep="last")
    return with_key_parts(prev), listed


def compare(now, prev, prev_end):
    m = now.merge(prev[["key", "size"]].rename(columns={"size": "old_size"}), on="key", how="outer",
                  indicator=True)
    m = with_key_parts(m.drop(columns=["location_id", "file_date"], errors="ignore"))
    after = m["file_date"].dt.date > prev_end
    m["status"] = "unchanged"
    m.loc[(m["_merge"] == "both") & (m["size"] != m["old_size"]), "status"] = "changed"
    m.loc[(m["_merge"] == "left_only") & ~after, "status"] = "late_new"
    m.loc[(m["_merge"] == "left_only") & after, "status"] = "new_day"
    m.loc[m["_merge"] == "right_only", "status"] = "gone"
    return m.drop(columns="_merge")


def lateness(df):
    """Hours from the end of the file's UTC day to its LastModified."""
    day_end = df["file_date"].dt.tz_localize("UTC") + timedelta(days=1)
    return (df["last_modified"] - day_end).dt.total_seconds() / 3600


def lateness_summary(m, prev_listed):
    present = m[m["status"] != "gone"].copy()
    present["lateness_h"] = lateness(present)
    q = present["lateness_h"].quantile([0.5, 0.9, 0.95, 0.99, 1.0]).round(1)
    out = {
        "files": int(len(present)),
        "lateness_hours": {"p50": q[0.5], "p90": q[0.9], "p95": q[0.95], "p99": q[0.99], "max": q[1.0]},
        "written_before_day_end": int((present["lateness_h"] < 0).sum()),
        "share_final_after_days": {str(d): round(float((present["lateness_h"] > 24 * d).mean()), 5)
                                   for d in FINAL_AFTER_DAYS},
        "status_counts": {s: int((m["status"] == s).sum()) for s in STATUSES},
    }
    if prev_listed is not None:
        prev_listed = pd.Timestamp(prev_listed)
        changed = present[present["status"] == "changed"]
        out["previous_listed_utc"] = prev_listed.isoformat()
        # a changed file whose LastModified is older than the previous listing was misread before
        out["changed_written_before_previous_listing"] = int((changed["last_modified"] < prev_listed).sum())
        out["rewritten_after_previous_listing"] = int((present["last_modified"] >= prev_listed).sum())
    present["month"] = present["file_date"].dt.strftime("%Y-%m")
    m["month"] = m["file_date"].dt.strftime("%Y-%m")
    by_month = {}
    for month, g in m.groupby("month"):
        p = present[present["month"] == month]
        by_month[month] = {
            **{s: int((g["status"] == s).sum()) for s in STATUSES},
            "bytes_now": int(p["size"].sum()),
            "bytes_added": int((g["size"].fillna(0) - g["old_size"].fillna(0)).sum()),
            "lateness_p95_hours": round(float(p["lateness_h"].quantile(0.95)), 1) if len(p) else None,
        }
    out["by_month"] = by_month
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True)
    p.add_argument("--start", default="2026-09-29", help="first file date (YYYY-MM-DD)")
    p.add_argument("--end", help="last file date (default: yesterday, UTC)")
    p.add_argument("--previous", nargs="*", default=[str(LAKE / "reports" / "archive_recent_01" / "manifest.csv")],
                   help="earlier manifest.csv files (key,size); later ones win per key")
    p.add_argument("--previous-end", help="last file date the previous listing covered (default: its newest file)")
    p.add_argument("--location-ids", nargs="*", type=int, help="only these locations (trial run)")
    p.add_argument("--workers", type=int, default=32, help="threads for S3")
    args = p.parse_args()

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end) if args.end else datetime.now(timezone.utc).date() - timedelta(days=1)
    report = LAKE / "reports" / args.run_id
    report.mkdir(parents=True, exist_ok=True)
    meta = {"run_id": args.run_id, "status": "running", "start": str(start), "end": str(end),
            "previous": args.previous, "location_ids": args.location_ids,
            "started_utc": datetime.now(timezone.utc).isoformat()}
    (report / "run.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    try:
        now, n_locations, failed, seconds = list_archive(start, end, args.workers, args.location_ids)
        now.sort_values("key").to_csv(report / "manifest.csv", index=False)
        print(f"listed {len(now)} files from {n_locations} locations in {seconds} s, {len(failed)} failed", flush=True)

        prev, prev_listed = read_previous(args.previous) if args.previous else (now.iloc[0:0], None)
        prev = prev[(prev["file_date"].dt.date >= start) & (prev["file_date"].dt.date <= end)]
        if args.location_ids:
            prev = prev[prev["location_id"].isin(args.location_ids)]
        prev_end = (date.fromisoformat(args.previous_end) if args.previous_end
                    else prev["file_date"].max().date() if len(prev) else start - timedelta(days=1))
        m = compare(now, prev, prev_end)
        m["lateness_h"] = lateness(m).round(2)
        (m[m["status"] != "unchanged"].sort_values(["status", "key"])
         [["key", "status", "location_id", "file_date", "old_size", "size", "etag", "last_modified", "lateness_h"]]
         .to_csv(report / "changes.csv", index=False))
        summary = lateness_summary(m, prev_listed)
        summary["previous_end"] = str(prev_end)
        (report / "lateness.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        if failed:
            pd.DataFrame(failed, columns=["prefix", "error"]).to_csv(report / "list_failed.csv", index=False)
        meta.update(status="complete", locations=n_locations, files=int(len(now)), list_seconds=seconds,
                    failed_locations=len(failed), status_counts=summary["status_counts"])
        print(json.dumps({k: summary[k] for k in ["status_counts", "lateness_hours", "share_final_after_days"]}),
              flush=True)
    except Exception as exc:
        meta.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        meta["finished_utc"] = datetime.now(timezone.utc).isoformat()
        (report / "run.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
