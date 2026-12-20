"""Provision demo accounts, open a Mongo tunnel or audit the dashboard's effective access."""
import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import secrets
import subprocess

from pymongo import MongoClient
from pymongo.errors import OperationFailure

kube = str(Path(__file__).resolve().with_name("kube.sh"))


def demo_uri(port, account):
    password = base64.b64decode(subprocess.check_output(
        [kube, "get", "secret", account, "-o", "jsonpath={.data.password}"]
    )).decode()
    user, auth = ("airquality", "admin") if account == "demo-mongo" else (account, "airquality")
    return f"mongodb://{user}:{password}@127.0.0.1:{port}/?authSource={auth}"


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


def bootstrap(port):
    with MongoClient(demo_uri(port, "demo-mongo"), serverSelectionTimeoutMS=15000) as admin:
        db = admin.airquality
        for name, role in (("stream-writer", "readWrite"), ("live-reader", "read")):
            existing = subprocess.check_output([kube, "get", "secret", name, "--ignore-not-found",
                                                "-o", "name"], text=True).strip()
            if not existing:
                password = secrets.token_hex(24)
                uri = f"mongodb://{name}:{password}@mongo:27017/?authSource=airquality"
                subprocess.run([kube, "create", "secret", "generic", name, "--from-env-file=/dev/stdin"],
                               input=f"password={password}\nuri={uri}\n", text=True, check=True)
            uri = demo_uri(port, name)
            with MongoClient(uri, connect=False) as client:
                users = db.command("usersInfo", name)["users"]
                if not users:
                    from urllib.parse import urlsplit
                    db.command("createUser", name, pwd=urlsplit(uri).password,
                               roles=[{"role": role, "db": db.name}])
                info = client.admin.command("connectionStatus")["authInfo"]
                if info["authenticatedUserRoles"] != [{"role": role, "db": db.name}]:
                    raise RuntimeError(f"Unexpected role for {name}")
                print(f"Verified {name} {role}")


def audit(port):
    with MongoClient(demo_uri(port, "live-reader")) as reader:
        identity = reader.admin.command("connectionStatus")["authInfo"]
        coll = reader.airquality.latest_readings
        row = coll.find_one({}, {"station_id": 1, "_id": 0})
        if not row:
            raise RuntimeError("Send a Live reading before the audit")
        # Impossible predicate, no upsert, even if the account was misconfigured.
        try:
            coll.update_one({"_id": {"$exists": False}}, {"$set": {"probe": True}})
        except OperationFailure as exc:
            if exc.code != 13:
                raise
            print(json.dumps(dict(utc=datetime.now(timezone.utc).isoformat(), identity=identity,
                                  collection=coll.full_name, read=row, update_denied=exc.code)))
        else:
            raise RuntimeError("Reader unexpectedly allowed to update")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", action="store_true")
    args = parser.parse_args()
    with demo_connection("demo-mongo" if args.bootstrap else "live-reader") as port:
        if args.bootstrap:
            bootstrap(port)
        else:
            audit(port)
