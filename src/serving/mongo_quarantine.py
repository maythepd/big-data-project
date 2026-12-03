"""Remove the quarantined station-days (src/gold/sensor_quarantine.py) from MongoDB without a reload.

Same days as `load_mongo.py --quarantine` leaves out: collections with a parameter in their meta,
hours grouped by local day as Gold labels them. Deleted documents are saved first, so `restore`
puts them back.

    python src/serving/mongo_quarantine.py plan                 # counts only
    python src/serving/mongo_quarantine.py remove [--qc-run qc_v1_03]
    python src/serving/mongo_quarantine.py restore <folder>
    -> LAKE/reports/mongo_quarantine/<qc-run>/<utc>/{summary.json, <collection>.jsonl}
"""
import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import time

import pyarrow.parquet as pq

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import LAKE, MONGO_DB  # noqa: E402
from src.serving.load_mongo import DAY_SHIFT, QC_ROOT, connect  # noqa: E402

COLLECTIONS = {"station_hourly": "hour_utc", "station_hourly_global": "hour_utc", "station_daily": "date"}
MAX_OFFSET = timedelta(hours=14)              # widest UTC offset; the hour filter keeps the exact local day
OUT = LAKE / "reports" / "mongo_quarantine"


def periods(qc_run):
    rows = pq.read_table(QC_ROOT / f"run_id={qc_run}" / "periods",
                         columns=["location_id", "parameter", "start_date", "end_date"]).to_pylist()
    return [{**r, "start_date": _day(r["start_date"]), "end_date": _day(r["end_date"])} for r in rows]


def _day(d):
    return d if type(d) is date else d.date()


def local_day(hour_utc, offset_min):
    """Gold's local day of an hour (local hours are labelled 01..24)."""
    return (hour_utc + timedelta(minutes=offset_min) - DAY_SHIFT).date()


def query(time_field, p):
    """Index-friendly filter for one period; hourly windows are widened by the largest UTC offset."""
    start = datetime.combine(p["start_date"], datetime.min.time())
    end = datetime.combine(p["end_date"], datetime.min.time()) + timedelta(days=1)
    if time_field == "hour_utc":
        start, end = start - MAX_OFFSET, end + MAX_OFFSET + DAY_SHIFT
    return {"meta.location_id": p["location_id"], "meta.parameter": p["parameter"],
            time_field: {"$gte": start, "$lt": end}}


def in_period(doc, time_field, p):
    if time_field == "date":
        return True
    return p["start_date"] <= local_day(doc["hour_utc"], doc.get("utc_offset_min") or 0) <= p["end_date"]


def matches(db, name, ps):
    """[(period, its documents)] of the quarantined days in one collection."""
    field = COLLECTIONS[name]
    out = []
    for p in ps:
        docs = [d for d in db[name].find(query(field, p)) if in_period(d, field, p)]
        if docs:
            out.append((p, docs))
    return out


def delete_filter(field, p, docs):
    """Exact delete through the (location, parameter, time) index; _id has no index in a time series."""
    return {"meta.location_id": p["location_id"], "meta.parameter": p["parameter"],
            field: {"$in": sorted({d[field] for d in docs})}}


def main():
    from bson import json_util
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("action", choices=["plan", "remove", "restore"])
    ap.add_argument("folder", nargs="?", help="restore: a folder written by remove")
    ap.add_argument("--qc-run", help="default: the CURRENT quarantine run")
    args = ap.parse_args()
    db = connect()[MONGO_DB]

    if args.action == "restore":
        folder = Path(args.folder)
        for f in sorted(folder.glob("*.jsonl")):
            docs = [json_util.loads(ln) for ln in f.read_text(encoding="utf-8").splitlines() if ln]
            # a time series does not enforce unique _id: skip documents still there (indexed lookup)
            field = COLLECTIONS[f.stem]
            new = [d for d in docs if db[f.stem].find_one(
                {"meta.location_id": d["meta"]["location_id"], "meta.parameter": d["meta"]["parameter"],
                 field: d[field], "_id": d["_id"]}, {"_id": 1}) is None]
            if new:
                db[f.stem].insert_many(new, ordered=False)
            print(json.dumps({"collection": f.stem, "in_file": len(docs), "restored": len(new)}), flush=True)
        return

    qc_run = args.qc_run or (QC_ROOT / "CURRENT").read_text().strip()
    ps = periods(qc_run)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
    folder = OUT / qc_run / stamp
    summary = {"qc_run": qc_run, "action": args.action, "periods": len(ps), "utc": stamp, "collections": {}}
    for name in COLLECTIONS:
        t0 = time.time()
        found = matches(db, name, ps)
        docs = [d for _, group in found for d in group]
        entry = {"documents": len(docs), "stations": len({d["meta"]["location_id"] for d in docs})}
        if args.action == "remove" and docs:
            folder.mkdir(parents=True, exist_ok=True)
            with (folder / f"{name}.jsonl").open("w", encoding="utf-8") as fh:
                for d in docs:
                    fh.write(json_util.dumps(d) + "\n")
            field = COLLECTIONS[name]
            entry["deleted"] = sum(db[name].delete_many(delete_filter(field, p, group)).deleted_count
                                   for p, group in found)
        entry["seconds"] = round(time.time() - t0, 1)
        summary["collections"][name] = entry
        print(json.dumps({"collection": name, **entry}), flush=True)
    if args.action == "remove":
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"saved to {folder}", flush=True)


if __name__ == "__main__":
    main()
