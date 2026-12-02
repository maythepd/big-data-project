"""Hot/cold tiers of the global hourly collection: MongoDB keeps the last N Gold months, Gold Parquet
keeps everything. The cutoff follows the data (latest Gold month), not the clock as a TTL would.

    python src/serving/mongo_tiers.py status
    python src/serving/mongo_tiers.py prune --hot-months 12 [--dry-run] [--max-months 1]
    python src/serving/mongo_tiers.py compact
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import LAKE, MONGO_DB  # noqa: E402

COLLECTION = "station_hourly_global"
TABLE = LAKE / "gold" / "station_hourly"
HOT_MONTHS = 12
LOG = LAKE / "reports" / "mongo_tiers" / "log.jsonl"


def gold_months(table=TABLE):
    """'YYYY-MM' of every month folder of a Gold table."""
    return sorted(f"{int(y.name[5:]):04d}-{int(m.name[6:]):02d}"
                  for y in table.glob("year=*") for m in y.glob("month=*") if any(m.glob("*.parquet")))


def add_months(month, n):
    y, m = map(int, month.split("-"))
    k = y * 12 + (m - 1) + n
    return f"{k // 12:04d}-{k % 12 + 1:02d}"


def hot_from(latest, hot_months=HOT_MONTHS):
    """First month of the hot tier: the hot_months months ending with latest."""
    return add_months(latest, -(hot_months - 1))


def month_start(month):
    y, m = map(int, month.split("-"))
    return datetime(y, m, 1)


def split_range(start, end, hot_start):
    """[start, end) -> (cold part or None, hot part or None) around hot_start (datetimes)."""
    cold = (start, min(end, hot_start)) if start < hot_start else None
    hot = (max(start, hot_start), end) if end > hot_start else None
    return cold, hot


def months_before(months, first_hot):
    return [m for m in months if m < first_hot]


def db():
    from src.serving.load_mongo import connect
    return connect()[MONGO_DB]


def log(entry):
    LOG.parent.mkdir(parents=True, exist_ok=True)
    entry = {"utc": datetime.now(timezone.utc).isoformat(), **entry}
    with LOG.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, default=str) + "\n")
    print(json.dumps(entry, default=str), flush=True)


def storage(d):
    s = d.command("collStats", COLLECTION)
    return {"storage_gib": round(s.get("storageSize", 0) / 2**30, 3),
            "index_gib": round(s.get("totalIndexSize", 0) / 2**30, 3),
            "free_gib": round(s.get("freeStorageSize", 0) / 2**30, 3)}


def first_month(d):
    doc = d[COLLECTION].find({}, {"hour_utc": 1}).sort("hour_utc", 1).limit(1)
    t = next(iter(doc), {}).get("hour_utc")
    return t.strftime("%Y-%m") if t else None


def cmd_status(args):
    d = db()
    latest = gold_months()[-1]
    log({"action": "status", "gold_latest": latest, "hot_from": hot_from(latest, args.hot_months),
         "mongo_first_month": first_month(d), **storage(d)})


def cmd_prune(args):
    d = db()
    first_hot = hot_from(gold_months()[-1], args.hot_months)
    todo = months_before(gold_months(), first_hot)[: args.max_months]
    log({"action": "prune_plan", "hot_from": first_hot, "months": len(todo), "dry_run": args.dry_run, **storage(d)})
    if args.dry_run:
        return
    for month in todo:
        t0 = time.time()
        r = d[COLLECTION].delete_many({"hour_utc": {"$gte": month_start(month),
                                                    "$lt": month_start(add_months(month, 1))}})
        log({"action": "prune", "month": month, "deleted": r.deleted_count, "seconds": round(time.time() - t0, 1)})
    log({"action": "prune_done", "hot_from": first_hot, **storage(d)})


def cmd_compact(args):
    d = db()
    before, t0 = storage(d), time.time()
    d.command({"compact": COLLECTION})
    log({"action": "compact", "seconds": round(time.time() - t0, 1), "before": before, "after": storage(d)})


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("status", "prune", "compact"):
        s = sub.add_parser(name)
        s.add_argument("--hot-months", type=int, default=HOT_MONTHS)
        if name == "prune":
            s.add_argument("--dry-run", action="store_true")
            s.add_argument("--max-months", type=int, help="prune at most this many (oldest first)")
    args = p.parse_args()
    {"status": cmd_status, "prune": cmd_prune, "compact": cmd_compact}[args.cmd](args)


if __name__ == "__main__":
    main()
