"""Watch latest heartbeats or run an isolated outage drill on the k3d demo."""
import argparse
from datetime import datetime, timezone
import json
import os
import subprocess
import sys
import time
from uuid import uuid4

from pymongo import MongoClient

from smoke import demo_connection, kube, make_message


def now():
    return datetime.now(timezone.utc)


def k(*args, data=None):
    return subprocess.check_output([kube, *args], text=True, input=data, timeout=45).strip()


def health():
    pods = json.loads(k("get", "pods", "-l", "app=consumer", "-o", "json"))["items"]
    ready = [p for p in pods if not p["metadata"].get("deletionTimestamp") and
             any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"]["conditions"])]
    if not ready:
        return "no_ready_consumer", {}
    pod = ready[0]["metadata"]["name"]
    tail = k("exec", pod, "--", "tail", "-8", "/state/progress.jsonl")
    rows = [json.loads(s) for s in tail.splitlines() if s]
    events = [r for r in rows if r.get("query") == "latest"]
    if not events:
        return "no_heartbeat", {"pod": pod}
    beat = datetime.fromisoformat(events[-1]["timestamp"].replace("Z", "+00:00"))
    age = (now() - beat).total_seconds()
    state = dict(pod=pod, heartbeat_age_s=round(age, 3), progress=events[-1])
    return ("stale_heartbeat" if age > 125 else "healthy"), state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--drill", action="store_true", help="temporarily scale the demo consumer to zero")
    args = parser.parse_args()
    run = "outage-" + uuid4().hex[:8]

    def emit(event, **fields):
        item = dict(utc=now().isoformat(), run=run, query="latest", event=event, **fields)
        print(json.dumps(item), flush=True)
        if event == "ALERT":
            print(f"ALERT {run} latest {fields['reason']}", file=sys.stderr, flush=True)

    def observe():
        try:
            status, state = health()
        except (subprocess.SubprocessError, ValueError) as exc:
            status, state = "probe_failed", {"error": type(exc).__name__}
        emit("probe", status=status, **state)
        if status != "healthy":
            emit("ALERT", reason=status)
        return status, state

    if not args.drill:
        while True:
            observe()
            time.sleep(10)

    status, before = observe()
    if status != "healthy" or k("get", "deploy/consumer", "-o", "jsonpath={.spec.replicas}") != "1":
        raise RuntimeError("Expected one healthy demo consumer")
    with demo_connection(), MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=5000) as db:
        coll = db.airquality.latest_readings
        db.admin.command("ping")
        emit("scale_down_requested", pod=before["pod"])
        try:
            k("scale", "deploy/consumer", "--current-replicas=1", "--replicas=0")
            k("wait", "--for=delete", "pod/" + before["pod"], "--timeout=40s")
            emit("pod_gone", pod=before["pod"])
            time.sleep(2)
            if observe()[0] != "no_ready_consumer":
                raise RuntimeError("Expected missing consumer alert")
            row = make_message("openaq", run, 21, 105.8, "pm25", 32.6, "µg/m³", now())
            key = dict(station_id=row["station_id"], parameter="pm25")
            k("exec", "-i", "deploy/kafka", "--", "/opt/kafka/bin/kafka-console-producer.sh",
              "--bootstrap-server", "kafka:9092", "--topic", "air-quality-demo", data=json.dumps(row) + "\n")
            if coll.find_one(key):
                raise RuntimeError("Unexpected write during outage")
            emit("producer", input=row, present_in_mongo=False)
        finally:
            k("scale", "deploy/consumer", "--replicas=1")
            emit("scale_up_requested")
        deadline = time.monotonic() + 155
        while time.monotonic() < deadline:
            doc = coll.find_one(key)
            if doc and doc["value"] == row["value"]:
                status, after = health()
                p = after.get("progress", {})
                if status == "healthy" and p.get("rows") == 1 and p["timestamp"] >= row["ingested_at"]:
                    line = f"latest_readings: batch {p['batch']} sent 1 station/parameter rows"
                    logs = k("logs", after["pod"], "--tail=80")
                    if line in logs and coll.count_documents(key) == 1:
                        emit("recovered", **after, consumer_log=line, **key,
                             value=doc["value"], written_utc=doc["updated_at"].isoformat() + "Z")
                        return
            time.sleep(1)
        raise TimeoutError("Missing committed batch or reading after recovery")


if __name__ == "__main__":
    main()
