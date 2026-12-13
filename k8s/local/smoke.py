"""Verify a synthetic reading, or open Live on the isolated Mongo instance."""
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

from pymongo import MongoClient
from streamlit.testing.v1 import AppTest

here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parents[1]))
from src.common.schema import make_message

kube = str(here / "kube.sh")


def demo_uri(port, account):
    password = base64.b64decode(subprocess.check_output(
        [kube, "get", "secret", account, "-o", "jsonpath={.data.password}"]
    )).decode()
    user, auth = ("airquality", "admin") if account == "demo-mongo" else (account, "airquality")
    return f"mongodb://{user}:{password}@127.0.0.1:{port}/?authSource={auth}"


def check_live(row):
    key = {field: row[field] for field in ("station_id", "parameter")}
    with MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=8000, tz_aware=True) as client:
        coll = client.airquality.latest_readings
        client.admin.command("ping")
        print("Kafka input", json.dumps(row, ensure_ascii=False), flush=True)
        subprocess.run([kube, "exec", "-i", "deploy/kafka", "--",
                        "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
                        "kafka:9092", "--topic", "air-quality-demo"],
                       input=json.dumps(row) + "\n", text=True, check=True, timeout=45)
        deadline = time.monotonic() + 135
        while not (doc := coll.find_one(key)):
            if time.monotonic() > deadline:
                raise TimeoutError(key)
            time.sleep(2)
        assert doc["value"] == row["value"] and coll.count_documents(key) == 1
        assert doc["event_time"] == datetime.fromisoformat(row["datetime"].replace("Z", "+00:00"))
        print("Mongo", key, doc["event_time"], doc["value"])
    app = AppTest.from_string("from src.dashboard.views.live import render\nrender()").run(timeout=30)
    assert not app.exception and app.dataframe
    table = app.dataframe[0].value
    match = table[(table.station_id == row["station_id"]) & (table.parameter == row["parameter"])]
    assert len(match) == 1 and match.iloc[0].value == row["value"]
    assert match.iloc[0].event_time == doc["event_time"]
    print("Live AppTest", match.to_string(index=False), sep="\n")


@contextmanager
def demo_connection(account="live-reader"):
    with subprocess.Popen([kube, "port-forward", "--address", "127.0.0.1", "svc/mongo", ":27017"],
                          stdout=subprocess.PIPE, text=True) as tunnel:
        try:
            line = tunnel.stdout.readline()
            if not line.startswith("Forwarding from 127.0.0.1:"):
                raise RuntimeError("Mongo port-forward failed")
            port = int(line.split()[2].split(":")[1])
            os.environ["MONGODB_URI"] = demo_uri(port, account)
            yield port
        finally:
            tunnel.terminate()


if __name__ == "__main__":
    try:
        with demo_connection():
            if sys.argv[1:] == ["--live"]:
                print("http://127.0.0.1:18501/", flush=True)
                subprocess.run([sys.executable, "-m", "streamlit", "run",
                                str(here / "live.py"),
                                "--server.address=127.0.0.1", "--server.port=18501",
                                "--server.headless=true", "--browser.gatherUsageStats=false"], check=True)
            elif sys.argv[1:]:
                raise SystemExit("usage: smoke.py [--live]")
            else:
                check_live(make_message("openaq", "demo-" + uuid4().hex[:8], 21, 105.8, "pm25",
                                        23.4, "µg/m³", datetime.now(timezone.utc)))
    except KeyboardInterrupt:
        raise SystemExit(130)
