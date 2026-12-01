"""MongoDB backup and a measured restore drill (RTO / RPO).

MongoDB here is one node with no replica set, so a disk or volume loss loses the serving layer.
The Gold collections can be reloaded from the lake (load_mongo.py), but latest_readings (stream)
and the dashboard summaries cannot, and a reload takes hours. This keeps logical backups:

  dump    mongodump --archive --gzip of the database, streamed out of the container to
          <lake>/backups/mongo/<UTC time>/airquality.archive.gz, with manifest.json: every
          collection's document count (time series: bucket count, which mongodump copies as is),
          storage size, dump seconds and archive size
  drill   restores the newest (or --backup) archive into a throwaway container on 127.0.0.1:27018
          with its own volume, compares every count with the manifest, runs one query on both,
          and writes drill.json (restore seconds = RTO of the data). The drill container and its
          volume are removed afterwards unless --keep-container
  prune   backups beyond the newest --keep (dry run unless --apply)

RPO = time between two dumps: a single node has no oplog to replay to a point in time.

    python src/serving/mongo_backup.py dump
    python src/serving/mongo_backup.py drill
    python src/serving/mongo_backup.py prune --keep 7
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

from pymongo import MongoClient

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import LAKE, MONGO_DB, mongo_uri

BACKUPS = LAKE / "backups" / "mongo"
CONTAINER = "mongo"
DRILL = "mongo-restore-drill"
DRILL_PORT = 27018
IMAGE = "mongo:8.0.4"
AUTH = 'mongodump -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin'
# one query to compare on both sides: one Vietnam station's hourly PM2.5 in one month
PROBE = ("station_hourly", {"meta.parameter": "pm25",
                            "hour_utc": {"$gte": datetime(2026, 10, 1), "$lt": datetime(2026, 11, 1)}})


def inventory(db):
    """{collection: {type, count, storage_bytes}}; time series counted by their buckets."""
    out = {}
    for info in db.list_collections():
        name, kind = info["name"], info.get("type", "collection")
        if name.startswith("system.") or kind == "view":
            continue
        counted = f"system.buckets.{name}" if kind == "timeseries" else name
        stats = db.command("collStats", counted)
        out[name] = {"type": kind, "count": db[counted].estimated_document_count() if kind == "timeseries"
                     else db[name].count_documents({}),
                     "counted": "buckets" if kind == "timeseries" else "documents",
                     "storage_bytes": int(stats.get("storageSize", 0)),
                     "indexes": len(db[name].index_information())}
    return out


def probe(db):
    name, query = PROBE
    first = db[name].find_one(query, {"meta.location_id": 1})
    if first is None:
        return None
    q = dict(query, **{"meta.location_id": first["meta"]["location_id"]})
    return {"location_id": first["meta"]["location_id"], "documents": db[name].count_documents(q)}


def dump(args):
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
    folder = BACKUPS / stamp
    folder.mkdir(parents=True)
    db = MongoClient(mongo_uri())[MONGO_DB]
    before = inventory(db)
    archive = folder / f"{MONGO_DB}.archive.gz"
    part = archive.with_name(archive.name + ".part")
    t0 = time.time()
    with part.open("wb") as fh:
        p = subprocess.run(["docker", "exec", CONTAINER, "sh", "-c", f"{AUTH} --db {MONGO_DB} --archive --gzip"],
                           stdout=fh, stderr=subprocess.PIPE)
    seconds = round(time.time() - t0, 1)
    if p.returncode != 0:
        raise RuntimeError(p.stderr.decode()[-2000:])
    part.rename(archive)
    after = inventory(db)
    changed = sorted(k for k in before if before[k]["count"] != after.get(k, {}).get("count"))
    manifest = {"created_utc": stamp, "database": MONGO_DB, "archive": archive.name,
                "archive_bytes": archive.stat().st_size, "dump_seconds": seconds,
                "collections": before, "changed_during_dump": changed, "probe": probe(db),
                "tool": subprocess.run(["docker", "exec", CONTAINER, "mongodump", "--version"],
                                       capture_output=True, text=True).stdout.splitlines()[0]}
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    (folder / "dump.log").write_bytes(p.stderr)
    print(json.dumps({k: manifest[k] for k in ("created_utc", "archive_bytes", "dump_seconds", "changed_during_dump")}))


def docker(*a, check=True):
    return subprocess.run(["docker", *a], capture_output=True, text=True, check=check)


def drill(args):
    folder = BACKUPS / args.backup if args.backup else max(p for p in BACKUPS.iterdir() if (p / "manifest.json").exists())
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    if docker("ps", "-a", "-q", "-f", f"name=^{DRILL}$").stdout.strip():
        raise SystemExit(f"container {DRILL} already exists: remove it or run with another name")
    report = {"backup": folder.name, "started_utc": datetime.now(timezone.utc).isoformat()}
    t_all = time.time()
    docker("run", "-d", "--name", DRILL, "-p", f"127.0.0.1:{DRILL_PORT}:27017", "-m", args.drill_mem,
           "-v", f"{DRILL}-data:/data/db", IMAGE, "--wiredTigerCacheSizeGB", args.drill_cache_gb)
    try:
        client = MongoClient(f"mongodb://127.0.0.1:{DRILL_PORT}", serverSelectionTimeoutMS=60000)
        client.admin.command("ping")
        report["seconds_start"] = round(time.time() - t_all, 1)
        t0 = time.time()
        with (folder / manifest["archive"]).open("rb") as fh:
            p = subprocess.run(["docker", "exec", "-i", DRILL, "mongorestore", "--archive", "--gzip",
                                "--numInsertionWorkersPerCollection", "2"], stdin=fh, capture_output=True)
        report["seconds_restore"] = round(time.time() - t0, 1)
        (folder / "drill_restore.log").write_bytes(p.stderr)
        if p.returncode != 0:
            raise RuntimeError(p.stderr.decode()[-2000:])
        db = client[manifest["database"]]
        got = inventory(db)
        report["collections"] = {
            k: {"expected": v["count"], "restored": got.get(k, {}).get("count"), "counted": v["counted"],
                "indexes_expected": v["indexes"], "indexes_restored": got.get(k, {}).get("indexes"),
                "ok": got.get(k, {}).get("count") == v["count"] and got.get(k, {}).get("indexes") == v["indexes"]}
            for k, v in manifest["collections"].items()}
        report["probe"] = {"backup": manifest.get("probe"), "restored": probe(db)}
        report["ok"] = all(c["ok"] for c in report["collections"].values()) and \
            report["probe"]["backup"] == report["probe"]["restored"]
        report["rto_seconds"] = round(time.time() - t_all, 1)
        backup_time = datetime.strptime(manifest["created_utc"], "%Y-%m-%dT%H%M%SZ").replace(tzinfo=timezone.utc)
        report["data_age_at_restore_hours"] = round((datetime.now(timezone.utc) - backup_time).total_seconds() / 3600, 2)
    finally:
        if not args.keep_container:
            docker("rm", "-f", DRILL, check=False)
            docker("volume", "rm", f"{DRILL}-data", check=False)
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        (folder / "drill.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(json.dumps({k: report.get(k) for k in ("backup", "ok", "seconds_restore", "rto_seconds")}))


def prune(args):
    backups = sorted(p for p in BACKUPS.iterdir() if (p / "manifest.json").exists()) if BACKUPS.exists() else []
    for p in backups[:-args.keep] if args.keep else backups:
        print(("removed " if args.apply else "would remove ") + str(p))
        if args.apply:
            shutil.rmtree(p)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=["dump", "drill", "prune"])
    p.add_argument("--backup", help="drill: folder name under backups/mongo (default: newest)")
    p.add_argument("--keep", type=int, default=7, help="prune: backups kept")
    p.add_argument("--apply", action="store_true", help="prune: delete (default: list)")
    p.add_argument("--keep-container", action="store_true", help="drill: leave the drill container running")
    p.add_argument("--drill-mem", default="1500m")
    p.add_argument("--drill-cache-gb", default="0.5")
    a = p.parse_args()
    {"dump": dump, "drill": drill, "prune": prune}[a.action](a)


if __name__ == "__main__":
    main()
