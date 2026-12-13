"""Small summary collections for the dashboard, so pages never scan the large ones.

locations, pm25_monthly, pipeline_monthly, parameter_status, pipeline_runs, dashboard_meta,
late_data, data_versions, mongo_backups;
each replaced as a whole. Run after a Gold or MongoDB load.
"""

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from pymongo import GEOSPHERE, MongoClient

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import DIM_DIR, LAKE, MONGO_DB, mongo_uri

REPORTS = LAKE / "reports"
# runs per step, oldest first: for the same month a later run wins
# (gold_*_v1_1_02 rebuilt 2020-11..2026-11 with the WAQI / OpenWeather sources)
RUNS = {"silver_validation": "silver_v1_2_02_validation",
        "gold_hourly": ["gold_v1_01", "gold_v1_1_02"],
        "gold_aqi_daily": ["gold_aqi_daily_v1_01", "gold_aqi_daily_v1_1_02"],
        "gold_validation": ["gold_v1_01_validation", "gold_v1_1_02_validation"],
        "mongo_load": ["mongo_load_v1_01", "mongo_reload_gold_with_sources_01"]}


def rebuild_runs(layer):
    """Run ids that rebuilt months of a layer (src/batch/lake_versions.py log), oldest first."""
    path = LAKE / "_versions" / f"{layer}.jsonl"
    if not path.exists():
        return []
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return list(dict.fromkeys(r["run_id"] for r in sorted(rows, key=lambda r: r["created_utc"])
                              if r["action"] == "build"))


def add_rebuilds(runs):
    """Late-data rebuilds (src/batch/rebuild_late_months.py) win over the runs above for their months."""
    gold, aqi = rebuild_runs("gold_hourly"), rebuild_runs("daily_aqi")
    runs["gold_hourly"] += [r for r in gold if (REPORTS / r / "done").is_dir()]
    runs["gold_aqi_daily"] += [r for r in aqi if (REPORTS / r / "done").is_dir()]
    runs["gold_validation"] += [f"{r}_validation" for r in gold if (REPORTS / f"{r}_validation" / "checks.json").exists()]
    silver = [f"{r}_validation" for r in rebuild_runs("silver") if (REPORTS / f"{r}_validation" / "validation.json").exists()]
    if (REPORTS / "silver_v1_3_01_validation" / "validation.json").exists():
        runs["silver_validation"] = "silver_v1_3_01_validation"
    if silver:
        runs["silver_validation"] = silver[-1]
    runs["mongo_load"] += [m for r in gold for m in (r.removesuffix("_gold") + "_mongo", r.removesuffix("_gold") + "_mongo_global")
                           if (REPORTS / m / "run.json").exists()]
    return runs


RUNS = add_rebuilds(RUNS)


def done_markers(key):
    """{month: done marker} over the runs of a step, a later run replacing an earlier one."""
    out = {}
    for run in RUNS[key]:
        for f in sorted((REPORTS / run / "done").glob("*")):
            out[f.name] = read_json(f)
    return out


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def replace(db, name, docs, indexes=()):
    db.drop_collection(name)
    if docs:
        db[name].insert_many(docs, ordered=False)
    for keys in indexes:
        db[name].create_index(keys)
    return len(docs)


def locations():
    vn = set(pq.read_table(DIM_DIR / "openaq_locations.parquet", columns=["station_id"])
             .column("station_id").to_pylist())
    t = ds.dataset(str(LAKE / "silver" / "dim_location"), format="parquet").to_table(
        columns=["location_id_num", "location_name", "lat_ref", "lon_ref", "location_kind",
                 "first_utc", "last_utc", "rows_total"])
    docs = []
    for r in t.to_pylist():
        lat, lon = r["lat_ref"], r["lon_ref"]
        if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
            continue
        docs.append({"_id": int(r["location_id_num"]), "name": r["location_name"],
                     "kind": r["location_kind"], "first_utc": r["first_utc"], "last_utc": r["last_utc"],
                     "rows": r["rows_total"], "is_vn": int(r["location_id_num"]) in vn,
                     "location": {"type": "Point", "coordinates": [lon, lat]}})
    return docs


def quarantined_pm25_days(root=LAKE / "gold" / "quality" / "sensor_quarantine"):
    """{(location_id, day ordinal)} of the current PM2.5 quarantine (src/gold/sensor_quarantine.py), or empty."""
    current = root / "CURRENT"
    if not current.exists():
        return set()
    rows = pq.read_table(root / f"run_id={current.read_text().strip()}" / "periods",
                         columns=["location_id", "parameter", "start_date", "end_date"]).to_pylist()
    return {(r["location_id"], d) for r in rows if r["parameter"] == "pm25"
            for d in range(r["start_date"].toordinal(), r["end_date"].toordinal() + 1)}


def drop_days(t, days):
    """Rows of t (location_id, local_date) whose station-day is not in days."""
    if not days or t.num_rows == 0:                  # is_in on an empty chunk crashes pyarrow 25.0.1
        return t
    hit = pc.is_in(t.column("location_id"), value_set=pa.array(sorted({k[0] for k in days}), pa.int64()))
    idx = pc.indices_nonzero(hit).to_pylist()           # only rows of quarantined stations are checked
    if not idx:
        return t
    sub = t.take(idx)
    drop = {i for i, loc, d in zip(idx, sub.column("location_id").to_pylist(), sub.column("local_date").to_pylist())
            if (loc, d.toordinal()) in days}
    return t.filter(pa.array([i not in drop for i in range(t.num_rows)])) if drop else t


def pm25_monthly(quarantine=None):
    """Valid PM2.5 station-days per local month (Gold partition = local month), VN vs rest,
    without the quarantined station-days."""
    root = LAKE / "gold" / "station_daily"
    days = quarantined_pm25_days() if quarantine is None else quarantine
    docs = []
    for y in sorted(root.glob("year=*"), key=lambda p: int(p.name[5:])):
        for m in sorted(y.glob("month=*"), key=lambda p: int(p.name[6:])):
            t = ds.dataset(str(m), format="parquet").to_table(
                columns=["location_id", "local_date", "value_mean", "is_vn"],
                filter=(ds.field("parameter") == "pm25") & (ds.field("day_valid") == True))  # noqa: E712
            t = drop_days(t, days)
            if t.num_rows == 0:
                continue
            month = datetime(int(y.name[5:]), int(m.name[6:]), 1)
            for is_vn in (True, False):
                part = t.filter(pc.equal(t.column("is_vn"), is_vn))
                if part.num_rows == 0:
                    continue
                v = part.column("value_mean").to_numpy()
                v = v[np.isfinite(v)]
                docs.append({"month": month, "is_vn": is_vn, "station_days": int(len(v)),
                             "stations": len(pc.unique(part.column("location_id"))),
                             "mean": float(v.mean()), "median": float(np.median(v)),
                             "p90": float(np.percentile(v, 90))})
    return docs


def pipeline_monthly():
    docs = {}
    for name, d in done_markers("gold_hourly").items():
        docs[name] = {"month": datetime(int(name[:4]), int(name[5:]), 1), "silver_rows": d["rows"],
                        **{k: d[k] for k in ("valid", "suspect_allowed", "suspect_excluded", "invalid",
                                             "station_hours", "vn_station_hours")},
                        # Vietnam hours filled by WAQI / OpenWeather (runs with the sources only)
                        **{k: d.get(k, 0) for k in ("source_station_hours", "openweather_station_hours")},
                        "seconds_gold_hourly": d.get("seconds")}
    for name, d in done_markers("gold_aqi_daily").items():
        docs.setdefault(name, {"month": datetime(int(name[:4]), int(name[5:]), 1)}).update(
            {k: d.get(k) for k in ("station_hourly_aqi", "station_daily", "station_daily_valid",
                                   "station_daily_aqi")}, seconds_gold_aqi_daily=d.get("seconds"))
    return sorted(docs.values(), key=lambda d: d["month"])


def parameter_status():
    path = REPORTS / RUNS["silver_validation"] / "status_by_parameter.csv"
    with path.open(encoding="utf-8") as f:
        return [{"parameter": r["parameter"], "unit": r["unit"], "dq_status": r["dq_status"],
                 "rows": int(r["rows"])} for r in csv.DictReader(f)]


def pipeline_runs(db):
    out = []
    sv = read_json(REPORTS / RUNS["silver_validation"] / "validation.json")
    if sv:
        rec = sv["checks"]["reconciliation"]
        out.append({"stage": "Silver " + sv.get("rules_version", "v1.2"), "run_id": sv["run_id"], "ok": sv["ok"],
                    "finished_utc": sv.get("finished_utc"),
                    "numbers": {"compact_rows": rec["compact_rows"], "silver_rows": rec["silver"],
                                "dedup_removed": rec["dedup_removed"], "quarantine": rec["quarantine"],
                                **sv.get("quality_counts", {}),
                                **{f"status_{k}": v for k, v in sv["status_totals"].items()}}})
    for stage, key, run_id in [(s, k, r) for s, k in [("Gold lượt 1 (station_hourly)", "gold_hourly"),
                                                      ("Gold lượt 2 (AQI, bảng ngày)", "gold_aqi_daily")]
                               for r in RUNS[k]]:
        run = read_json(REPORTS / run_id / "run.json") or {}
        if not run:
            continue
        done = [read_json(f) for f in (REPORTS / run_id / "done").glob("*")]
        sums = {}
        for d in done:
            for k, v in d.items():
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    sums[k] = sums.get(k, 0) + v
        out.append({"stage": stage, "run_id": run_id, "ok": run.get("status") == "complete",
                    "finished_utc": run.get("finished_utc"), "months": len(done),
                    "numbers": {k: (round(v / 3600, 2) if k.startswith("seconds") else int(v))
                                for k, v in sums.items()}})
    for run_id in RUNS["gold_validation"]:
        gv = read_json(REPORTS / run_id / "checks.json")
        if not gv:
            continue
        months = list(gv["months"].values()) if isinstance(gv["months"], dict) else gv["months"]
        out.append({"stage": "Kiểm định Gold", "run_id": run_id, "ok": gv["ok"],
                    "finished_utc": gv.get("checked_utc"), "months": len(months),
                    "numbers": {k: sum(m[k] for m in months)
                                for k in ("rows", "n_readings", "silver_usable_rows", "outside_month",
                                          "mean_outside_min_max", "null_mean")}})
    for run_id in RUNS["mongo_load"]:
        mr = read_json(REPORTS / run_id / "run.json")
        if not mr:
            continue
        out.append({"stage": "Nạp MongoDB", "run_id": mr["run_id"], "ok": mr.get("ok"),
                    "finished_utc": mr.get("finished_utc"),
                    "numbers": {"seconds_load": mr.get("seconds_load"),
                                **{f"docs_{n}": c.get("documents") for n, c in mr.get("collections", {}).items()},
                                **{f"disk_bytes_{n}": c["stats"].get("storageSize")
                                   for n, c in mr.get("collections", {}).items()}}})
    bench = read_json(REPORTS / RUNS["mongo_load"][0] / "bench.json")
    if bench:
        g = bench["global_month_timeseries"]
        out.append({"stage": "Đo nạp 1 tháng toàn cầu theo giờ", "run_id": RUNS["mongo_load"][0], "ok": True,
                    "numbers": {"rows": g["rows"], "seconds": g["seconds"], "docs_per_second": g["docs_per_second"],
                                "parquet_bytes": g["parquet_bytes"], "mongo_disk_bytes": g["stats"]["storageSize"],
                                "regular_vn_disk_index_bytes": bench["vn_regular"]["stats"]["storageSize"]
                                + bench["vn_regular"]["stats"]["totalIndexSize"],
                                "timeseries_vn_disk_index_bytes": bench["vn_timeseries"]["stats"]["storageSize"]
                                + bench["vn_timeseries"]["stats"]["totalIndexSize"]}})
    for i, d in enumerate(out):
        d["order"] = i
    return out


def collection_stats(db):
    """Size and document count per collection, computed once here."""
    out = []
    for name in ["station_daily", "station_hourly", "station_aqi_hourly", "station_daily_aqi",
                 "stations", "locations", "latest_readings"]:
        if name not in db.list_collection_names():
            continue
        s = next(db[name].aggregate([{"$collStats": {"storageStats": {}}}]))["storageStats"]
        out.append({"collection": name, "documents": db[name].estimated_document_count(),   # exact here, ~45 s
                    "bson_mb": (s.get("size") or 0) / 1e6, "disk_mb": (s.get("storageSize") or 0) / 1e6,
                    "index_mb": (s.get("totalIndexSize") or 0) / 1e6, "time_series": "timeseries" in s})
    return out


def time_range():
    """First and last day of the Gold daily tables (partition months)."""
    months = sorted(m for m in done_markers("gold_aqi_daily") if m[:4].isdigit())
    y, m = int(months[-1][:4]), int(months[-1][5:])
    last = datetime(y + (m == 12), m % 12 + 1, 1)
    return datetime(int(months[0][:4]), int(months[0][5:]), 1), last


def newest(pattern, exclude="trial"):
    files = [f for f in REPORTS.glob(pattern) if exclude not in str(f)]
    return max(files, key=lambda f: f.stat().st_mtime) if files else None


def late_data():
    """Late-arriving data: archive lateness per month, stream lag per source, the rebuild plan."""
    docs = []
    lat = newest("archive_changes_*/lateness.json")
    if lat:
        d = read_json(lat)
        run = lat.parent.name
        docs.append({"kind": "archive_summary", "run_id": run, "files": d["files"],
                     "lateness_hours": d["lateness_hours"], "share_final_after_days": d["share_final_after_days"],
                     "status_counts": d["status_counts"], "previous_listed_utc": d.get("previous_listed_utc"),
                     "previous_end": d.get("previous_end")})
        docs += [{"kind": "archive_month", "run_id": run, "month": datetime(int(m[:4]), int(m[5:]), 1), **v}
                 for m, v in d["by_month"].items()]
    stream = newest("late_data_*/stream_lateness.json")
    if stream:
        d = read_json(stream)
        docs += [{"kind": "stream_source", "source": k, **v} for k, v in d.get("by_source", {}).items()]
    plan = newest("late_data_*/plan.json")
    if plan:
        d = read_json(plan)
        steps = sorted((plan.parent / "steps").glob("*.json")) if (plan.parent / "steps").is_dir() else []
        docs.append({"kind": "plan", "run_id": d["run_id"], "layers": d["layers"],
                     "steps": {f.stem: read_json(f).get("seconds") for f in steps}})
    return docs


def data_versions():
    """Every version of every layer-month (src/batch/lake_versions.py)."""
    docs = []
    for log in sorted((LAKE / "_versions").glob("*.jsonl")):
        for line in log.read_text(encoding="utf-8").splitlines():
            if line.strip():
                r = json.loads(line)
                docs.append({k: r.get(k) for k in ("layer", "month", "version", "action", "run_id", "created_utc",
                                                   "rows", "files", "bytes", "parent", "upstream", "snapshot")})
    return docs


def mongo_backups():
    """MongoDB backups and their restore drills (src/serving/mongo_backup.py)."""
    docs = []
    for m in sorted((LAKE / "backups" / "mongo").glob("*/manifest.json")):
        d, drill = read_json(m), read_json(m.parent / "drill.json")
        docs.append({"backup": m.parent.name, "archive_bytes": d["archive_bytes"], "dump_seconds": d["dump_seconds"],
                     "collections": len(d["collections"]), "changed_during_dump": d["changed_during_dump"],
                     "drill_ok": drill.get("ok") if drill else None,
                     "restore_seconds": drill.get("seconds_restore") if drill else None,
                     "rto_seconds": drill.get("rto_seconds") if drill else None})
    return docs


def main():
    db = MongoClient(mongo_uri())[MONGO_DB]
    t0 = time.time()
    counts = {
        "locations": replace(db, "locations", locations(), [[("location", GEOSPHERE)]]),
        "pm25_monthly": replace(db, "pm25_monthly", pm25_monthly()),
        "pipeline_monthly": replace(db, "pipeline_monthly", pipeline_monthly()),
        "parameter_status": replace(db, "parameter_status", parameter_status()),
        "pipeline_runs": replace(db, "pipeline_runs", pipeline_runs(db)),
        "late_data": replace(db, "late_data", late_data()),
        "data_versions": replace(db, "data_versions", data_versions()),
        "mongo_backups": replace(db, "mongo_backups", mongo_backups()),
    }
    first, end = time_range()
    db.dashboard_meta.replace_one({"_id": "summaries"}, {
        "_id": "summaries", "built_utc": datetime.now(timezone.utc), "counts": counts,
        "first_month": first, "end_exclusive": end, "collections": collection_stats(db)}, upsert=True)
    print(json.dumps({"seconds": round(time.time() - t0, 1), **counts}))


if __name__ == "__main__":
    main()
