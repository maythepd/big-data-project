"""Send bounded, synthetic PM2.5 events to the three-node k3d Live pipeline."""
from datetime import datetime, time, timedelta
import json
from pathlib import Path
import subprocess
import sys
import time as clock
from uuid import uuid4
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1]))
from src.common.schema import make_message

VN = ZoneInfo("Asia/Ho_Chi_Minh")
TOPIC = "live-valid"
CHECKPOINT = """
import json
from pathlib import Path
root = Path('/state/openaq/checkpoints/latest_readings')
batch = max(int(p.name) for p in (root/'commits').iterdir() if p.name.isdigit())
offsets = json.loads((root/'offsets'/str(batch)).read_text().splitlines()[-1])
print(json.dumps(dict(query=json.loads((root/'metadata').read_text())['id'],
                      batch=batch, offsets=offsets[__TOPIC__])))
""".replace("__TOPIC__", repr(TOPIC))


def readings(day, hour, value, full_day=False, faults=False):
    if day is None and full_day:
        raise ValueError("Choose a completed day for a 24-hour replay.")
    if day is not None and day >= datetime.now(VN).date():
        raise ValueError("Choose a completed day in Vietnam time.")
    station = "demo-" + uuid4().hex[:10]
    start = datetime.now(VN) if day is None else datetime.combine(day, time(), tzinfo=VN)
    if day is None:
        hour = 0
    rows = [make_message("openaq", station, 21.03, 105.85, "pm25",
                         value + h if full_day else value, "µg/m³", start + timedelta(hours=h))
            for h in (range(24) if full_day else [hour])]
    expected = rows[-1]
    if faults:
        at = datetime.fromisoformat(expected["datetime"].replace("Z", "+00:00"))
        rows += [expected.copy(),
                 dict(expected, datetime=(at - timedelta(minutes=1)).isoformat(), value=999.0),
                 dict(expected, datetime=(at + timedelta(minutes=1)).isoformat(), value=None),
                 dict(expected, datetime="bad-date", value=888.0)]
    for row in rows:
        row.update(schema_version=2, location_id=int(station[-7:], 16),
                   sensors_id=int(station[-7:], 16),
                   value_raw=None if row["value"] is None else str(row["value"]))
    return rows, expected


def kube(*args, data=None, timeout=50):
    return subprocess.run([str(HERE / "kube.sh"), *args], input=data, text=True,
                          stdout=subprocess.PIPE, check=True, timeout=timeout).stdout.strip()


def snapshot():
    return json.loads(kube("exec", "deploy/consumer", "--", "python3", "-c", CHECKPOINT))


CLIENT = """
import json, os, sys
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
servers = os.environ['KAFKA_BOOTSTRAP_SERVERS']
if sys.argv[1] == 'send':
    producer = KafkaProducer(bootstrap_servers=servers, acks='all')
    for line in sys.stdin.buffer:
        producer.send('live-in', line.strip()).get(timeout=20)
    producer.close()
else:
    consumer = KafkaConsumer(bootstrap_servers=servers, group_id=None, enable_auto_commit=False)
    parts = [TopicPartition('live-valid', i) for i in range(3)]
    print(json.dumps({p.partition: n for p,n in consumer.end_offsets(parts).items()}))
    consumer.close()
"""


def kafka_offsets():
    return json.loads(kube("exec", "deploy/live-validator", "--", "python", "-c", CLIENT, "offsets"))


def send(rows):
    return kube("exec", "-i", "deploy/live-validator", "--", "python", "-c", CLIENT, "send",
                data="".join(json.dumps(row, allow_nan=False) + "\n" for row in rows))


def resume():
    kube("scale", "deployment/consumer", "--replicas=1")
    kube("rollout", "status", "deployment/consumer", "--timeout=180s", timeout=195)


def write_timing(sent, written):
    result = {"send_started": sent.isoformat(timespec="milliseconds")}
    if written is not None:
        result["written_at"] = written.astimezone(VN).isoformat(timespec="milliseconds")
        elapsed = round((written - sent).total_seconds() * 1000)
        if elapsed >= 0:
            result["send_to_write_ms"] = elapsed
    return result


def offset_gap(end, committed):
    if not end or set(end) != set(committed) or any(end[k] < v for k, v in committed.items()):
        return None
    return sum(end.values()) - sum(committed.values())


def send_series(rows, expected, count, interval, log):
    """Send bounded readings for one station. Use actual send times, not future timestamps."""
    if not 3 <= count <= 12 or interval not in (3, 5, 10):
        raise ValueError("Unsupported stream size or cadence.")
    base = expected["value"]
    changes = [0, 2, 5, 3, 8, 4, 6, 10, 7, 5, 9, 12]
    rows.clear()
    for index in range(count):
        if index:
            clock.sleep(max(0, due - clock.monotonic()))
        due = clock.monotonic() + interval
        sent = datetime.now(VN)
        stamp = sent.astimezone(ZoneInfo("UTC")).strftime("%Y-%m-%dT%H:%M:%SZ")
        value = round(base + changes[index], 3)
        expected.update(datetime=stamp, ingested_at=stamp, value=value)
        expected["value_raw"] = str(value)
        row = expected.copy()
        send([row])
        rows.append(row)
        log("Producer acknowledged", {"count": len(rows), "reading": row})
    return sent


def exercise(coll, rows, expected, restart, log, series=None):
    key = {"station_id": expected["station_id"], "parameter": "pm25"}
    if coll.count_documents(key):
        raise RuntimeError("Station already exists. Start another trial.")
    before = snapshot()
    log("Initial checkpoint", before)
    if kafka_offsets() != before["offsets"]:
        raise RuntimeError("Kafka backlog detected. Wait for Spark to commit.")
    if restart and kube("get", "deploy/consumer", "-o", "jsonpath={.spec.replicas}") != "1":
        raise RuntimeError("Expected one consumer replica.")
    try:
        if restart:
            kube("scale", "deployment/consumer", "--current-replicas=1", "--replicas=0")
            deadline = clock.monotonic() + 120
            while kube("get", "pods", "-l", "app=consumer", "-o", "name"):
                if clock.monotonic() >= deadline:
                    raise TimeoutError("Spark did not stop.")
                clock.sleep(2)
            log("Spark stopped", {"replicas": 0})
        if series:
            sent = send_series(rows, expected, *series, log)
        else:
            sent = datetime.now(VN)
            send(rows)
            log("Producer acknowledged", {"count": len(rows)})
        end = kafka_offsets()
        deadline = clock.monotonic() + 60
        target = sum(before["offsets"].values()) + len(rows)
        while sum(end.values()) < target and clock.monotonic() < deadline:
            clock.sleep(2)
            end = kafka_offsets()
        log("Kafka offsets after validation", end)
        if (set(end) != set(before["offsets"]) or
                any(end[p] < n for p, n in before["offsets"].items()) or
                sum(end.values()) - sum(before["offsets"].values()) != len(rows)):
            raise RuntimeError("Unexpected offset change. Check for another producer.")
        if restart:
            count = coll.count_documents(key)
            log("MongoDB while Spark is stopped", {"documents": count})
            if count:
                raise RuntimeError("Unexpected MongoDB write while Spark was stopped.")
    finally:
        if restart:
            try:
                log("Spark recovering", {})
            finally:
                resume()
    deadline = clock.monotonic() + 165
    while clock.monotonic() < deadline:
        after = snapshot()
        if after["query"] != before["query"]:
            raise RuntimeError("Query ID changed. Check the checkpoint volume.")
        if after["offsets"] != end:
            log("Waiting for Spark", after)
        if after["batch"] > before["batch"] and after["offsets"] == end:
            log("Committed checkpoint", after)
            break
        clock.sleep(4)
    else:
        raise TimeoutError("Commit unconfirmed after 165 seconds.")
    doc = coll.find_one(key, {"_id": 0})
    at = datetime.fromisoformat(expected["datetime"].replace("Z", "+00:00"))
    if (not doc or coll.count_documents(key) != 1 or doc["value"] != expected["value"]
            or doc["event_time"] != at):
        raise RuntimeError("Unexpected latest reading in MongoDB.")
    log("MongoDB write verified", {**key, "value": doc["value"],
                                   "event_time": at.astimezone(VN).isoformat(),
                                   **write_timing(sent, doc.get("updated_at"))})
    return doc


if __name__ == "__main__":
    from access import demo_connection
    with demo_connection():
        subprocess.run([sys.executable, "-m", "streamlit", "run", str(HERE / "event_app.py"),
                        "--server.address=127.0.0.1", "--server.port=18502",
                        "--server.headless=true", "--browser.gatherUsageStats=false"], check=True)
