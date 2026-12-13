"""Exercise latest with a real browser on the isolated, quiet k3d demo."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from uuid import uuid4

from playwright.sync_api import sync_playwright
from pymongo import MongoClient

from smoke import demo_connection, here, kube, make_message

# Streamlit's grid draws cells on a canvas. Observe paints without forcing reruns.
OBSERVER = """
window.paints = [];
const draw = CanvasRenderingContext2D.prototype.fillText;
CanvasRenderingContext2D.prototype.fillText = function(text, x, y, ...rest) {
    const result = draw.call(this, text, x, y, ...rest);
    if (this.canvas.closest('[data-testid="stDataFrame"]')) {
        window.paints.push([String(text), y, Date.now()]);
    }
    return result;
};
"""


@contextmanager
def live_page():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = subprocess.Popen([sys.executable, "-m", "streamlit", "run", str(here / "live.py"),
                               "--server.address=127.0.0.1", f"--server.port={port}",
                               "--server.headless=true", "--browser.gatherUsageStats=false"],
                              stdout=subprocess.DEVNULL)
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True, chromium_sandbox=True)
            page = browser.new_page(viewport={"width": 1640, "height": 1500})
            page.add_init_script(OBSERVER)
            for _ in range(40):
                with socket.socket() as sock:
                    if sock.connect_ex(("127.0.0.1", port)) == 0:
                        break
                time.sleep(.25)
            page.goto(f"http://127.0.0.1:{port}/")
            page.get_by_text("Trạm × chất", exact=True).wait_for()
            yield page
            browser.close()
    finally:
        server.terminate()
        server.wait(timeout=15)


def kubectl(*args, data=None, timeout=45):
    return subprocess.check_output([kube, *args], input=data, text=True, timeout=timeout).strip()


def checkpoint():
    code = """
from pathlib import Path
import json
root = Path('/state/openaq/checkpoints/latest_readings')
batch = max(int(f.name) for f in (root/'commits').iterdir() if f.name.isdigit())
offsets = json.loads((root/'offsets'/str(batch)).read_text().splitlines()[-1])
progress = [json.loads(line) for line in Path('/state/progress.jsonl').read_text().splitlines()]
print(json.dumps(dict(query=json.loads((root/'metadata').read_text())['id'], batch=batch,
                      offsets=offsets['air-quality-demo'], progress=[p for p in progress
                      if p.get('batch') == batch])))
"""
    return json.loads(kubectl("exec", "deploy/consumer", "--", "python3", "-c", code))


def committed(previous, count):
    for _ in range(75):
        current = checkpoint()
        if current["batch"] > previous["batch"] and current["progress"]:
            assert current["query"] == previous["query"]
            delta = [v - previous["offsets"][k] for k, v in current["offsets"].items()]
            assert min(delta) >= 0 and sum(delta) == count, (previous, current)
            assert current["progress"][-1]["rows"] == count, current
            return current
        time.sleep(2)
    raise TimeoutError("No committed batch with matching progress")


def parse(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def elapsed(start, end):
    return round((end - start).total_seconds(), 3)


def verify_mongo(coll, expected, previous):
    docs = list(coll.find({"station_id": {"$in": list(expected)}}, {"_id": 0}))
    assert len(docs) == len(expected)
    actual = {doc["station_id"]: doc for doc in docs}
    assert actual.keys() == expected.keys()
    for key, row in expected.items():
        doc = actual[key]
        for field in ("source", "lat", "lon", "parameter", "unit", "value"):
            assert doc[field] == row[field], (field, doc, row)
        assert doc["event_time"] == parse(row["datetime"]), (doc, row)
        assert doc["ingested_at"] == parse(row["ingested_at"])
        if key in previous and previous[key]["event_time"] == doc["event_time"]:
            assert previous[key] == doc, (previous[key], doc)
    return actual


def grid_times(page, rows):
    # Correlate the new station, numeric value and event time on one canvas row.
    deadline = time.monotonic() + 145
    found = {}
    while time.monotonic() < deadline:
        paints = page.evaluate("window.paints")
        for row in rows:
            key = row["station_id"]
            if key in found:
                continue
            local = parse(row["datetime"]).astimezone(timezone(timedelta(hours=7)))
            required = {key, str(row["value"]), str(local)}
            for text, y, stamp in paints:
                if text != key:
                    continue
                cells = {v: ts for v, pos, ts in paints if pos == y and abs(ts - stamp) < 500}
                if required <= cells.keys():
                    found[key] = datetime.fromtimestamp(max(cells[v] for v in required) / 1000, timezone.utc)
                    break
        if len(found) == len(rows):
            return found
        page.wait_for_timeout(400)
    raise TimeoutError((found, paints[-50:]))


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1]


def send(inputs):
    kubectl("exec", "-i", "deploy/kafka", "--", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092", "--topic", "air-quality-demo",
            data="".join(json.dumps(row) + "\n" for row in inputs))


def late_only(out, coll):
    """Force a stale event to reach Mongo without a newer row in the same batch."""
    path = out / "run.json"
    result = json.loads(path.read_text())
    assert len(result["waves"]) == 4 and "late_only" not in result
    expected = {}
    for wave in result["waves"]:
        for row in wave["inputs"]:
            key = row["station_id"]
            if key not in expected or row["datetime"] > expected[key]["datetime"]:
                expected[key] = row
    before = verify_mongo(coll, expected, {})
    row = make_message("openaq", result["run"] + "-A", 21, 105.8, "pm25", 66.5, "µg/m³",
                       datetime.now(timezone.utc) - timedelta(hours=4))
    key = row["station_id"]
    assert parse(row["datetime"]) < before[key]["event_time"]
    print("Sending isolated late reading", key, flush=True)
    send([row])
    last = committed(result["waves"][-1]["checkpoint"], 1)
    after = verify_mongo(coll, expected, before)
    result["late_only"] = dict(input=row, checkpoint=last, anchor=after[key], keys=len(after))
    path.write_text(json.dumps(result, indent=2, default=str) + "\n")
    print("Unchanged after late input", after[key], flush=True)


def run(out, page, coll):
    run_id = "live-" + uuid4().hex[:5]
    result = {"run": run_id, "before": checkpoint(), "waves": []}
    last = result["before"]
    expected, previous, samples = {}, {}, []
    for wave in range(4):
        if wave == 2:
            kubectl("rollout", "restart", "deployment/consumer")
            kubectl("rollout", "status", "deployment/consumer", "--timeout=180s", timeout=190)
            verify_mongo(coll, expected, previous)
        pod = kubectl("get", "pod", "-l", "app=consumer", "-o", "jsonpath={.items[0].metadata.name}")
        page.evaluate("window.paints = []")
        now = datetime.now(timezone.utc)

        def reading(suffix, value, age):
            return make_message("openaq", run_id + suffix, 21 - age / 100, 105.8 + wave / 5,
                                "pm25", value, "µg/m³", now - timedelta(seconds=age))

        fresh = [reading(f"-{wave}{i}", 30.1 + 5 * wave + i, i) for i in range(5)]
        if wave == 0:
            anchor = reading("-A", 17.5, 10)
            extra = [anchor, anchor, reading("-A", 99.5, 3600)]
        elif wave == 1:
            extra = [anchor, reading("-A", 88.5, 7200)]
        elif wave == 2:
            extra = [reading("-A", 77.5, 10800), anchor]
        else:
            extra = [reading("-A", 27.5, 10), anchor]
        inputs = fresh + extra
        for row in inputs:
            key = row["station_id"]
            if key not in expected or parse(row["datetime"]) > parse(expected[key]["datetime"]):
                expected[key] = row
        print("Sending", wave, now, pod, flush=True)
        send(inputs)
        last = committed(last, len(inputs))
        previous = verify_mongo(coll, expected, previous)
        print("Committed", last["batch"], last["offsets"], flush=True)
        painted = grid_times(page, fresh)
        for row in fresh:
            key = row["station_id"]
            ingest = parse(row["ingested_at"])
            write = previous[key]["updated_at"]
            paint = painted[key]
            assert ingest <= write <= paint
            samples.append(dict(wave=wave, station=key, value=row["value"], event=row["datetime"],
                                ingested=row["ingested_at"], mongo=write.isoformat(), live=paint.isoformat(),
                                source_s=elapsed(parse(row["datetime"]), ingest),
                                mongo_s=elapsed(ingest, write), live_s=elapsed(ingest, paint),
                                refresh_s=elapsed(write, paint)))
        result["waves"].append(dict(pod=pod, inputs=inputs, checkpoint=last, keys=len(previous),
                                    anchor=previous[anchor["station_id"]]))
        result["samples"] = samples
        print("Live", wave, samples[-1], flush=True)
        (out / "run.json").write_text(json.dumps(result, indent=2, default=str) + "\n")
    assert result["waves"][1]["pod"] != result["waves"][2]["pod"]
    result["summary"] = {field: {f"p{p}": percentile([r[field] for r in samples], p / 100)
                                  for p in (50, 95)}
                         for field in ("source_s", "mongo_s", "refresh_s", "live_s")}
    print(result["summary"])
    page.screenshot(path=str(out / "live.png"))
    (out / "run.json").write_text(json.dumps(result, indent=2, default=str) + "\n")


if __name__ == "__main__":
    if len(sys.argv) != 2 or not __debug__:
        raise SystemExit("Usage: python3 live_latency.py NEW_OUTPUT_DIRECTORY (assertions required)")
    output = Path(sys.argv[1])
    output.mkdir(parents=True)
    with demo_connection(), MongoClient(os.environ["MONGODB_URI"], tz_aware=True) as client, live_page() as page:
        run(output, page, client.airquality.latest_readings)
        late_only(output, client.airquality.latest_readings)
