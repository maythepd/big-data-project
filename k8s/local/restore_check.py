"""Bounded BSON restore drill for latest_readings in a new rehearsal namespace."""
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import sys
import time
from uuid import uuid4

from bson import BSON, decode_all
from cryptography.exceptions import InvalidTag
from pymongo import MongoClient

from protected import seal, unseal
from smoke import demo_connection


def dump(coll):
    return b"".join(BSON.encode(doc) for doc in coll.find().sort("_id"))


def drill(path):
    if not re.fullmatch("openaq-check-[0-9a-f]{8}", os.getenv("OPENAQ_NAMESPACE", "")):
        raise RuntimeError("Use a fresh rehearsal namespace")
    with demo_connection("stream-writer"), MongoClient(os.environ["MONGODB_URI"]) as client:
        source = client.airquality.latest_readings
        if not 0 < source.count_documents({}) <= 500:
            raise RuntimeError("Expected a small populated demo collection")
        raw = dump(source)
        indexes = [dict(keys=index["key"], unique=index.get("unique", False))
                   for name, index in source.index_information().items() if name != "_id_"]
        # Single-run drill. An actual retained backup needs external key custody.
        key = secrets.token_bytes(32)
        payload = gzip.compress(BSON.encode({"documents": raw, "indexes": indexes}))
        with path.open("xb") as output:
            output.write(seal(payload, key))
        blob = path.read_bytes()
        tampered = blob[:-1] + bytes([blob[-1] ^ 1])
        for candidate, trial_key in ((tampered, key), (blob, secrets.token_bytes(32))):
            try:
                unseal(candidate, trial_key)
            except InvalidTag:
                continue
            raise RuntimeError("Backup authentication failed to reject invalid input")
        start = time.monotonic()
        target = client.airquality.create_collection("restore_" + uuid4().hex[:10])
        saved = BSON(gzip.decompress(unseal(path.read_bytes(), key))).decode()
        target.insert_many(decode_all(saved["documents"]))
        for idx in saved["indexes"]:
            target.create_index([tuple(key) for key in idx["keys"]], unique=idx["unique"])
        if dump(target) != raw or target.index_information() != source.index_information():
            raise RuntimeError("Restore mismatch")
        print(json.dumps(dict(protection="AES-256-GCM", collection=target.name, documents=target.count_documents({}),
                              wrong_key_rejected=True, tampering_rejected=True,
                              indexes=list(target.index_information()), bytes=path.stat().st_size,
                              data_sha256=sha256(raw).hexdigest(),
                              restore_and_verify_s=round(time.monotonic() - start, 4))))


if __name__ == "__main__":
    drill(Path(sys.argv[1]))
