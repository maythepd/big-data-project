"""Small authenticated backups and signed audit receipts for the local exercises."""
from datetime import datetime, timezone
import hashlib
import hmac
import json
import secrets

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

HEADER = b"OpenAQ-backup-v2"
# Preserve the authenticated file signature used by the original backup drill.
LEGACY_HEADER = bytes.fromhex("4f70656e41512d4b372d7631")


def seal(payload, key):
    if len(key) != 32:
        raise ValueError("Expected a 256-bit backup key")
    nonce = secrets.token_bytes(12)
    return HEADER + nonce + AESGCM(key).encrypt(nonce, payload, HEADER)


def unseal(blob, key):
    header = LEGACY_HEADER if blob.startswith(LEGACY_HEADER) else HEADER
    if not blob.startswith(header) or len(blob) < len(header)+28 or len(key) != 32:
        raise ValueError("Invalid backup envelope")
    n = len(header)
    return AESGCM(key).decrypt(blob[n:n+12], blob[n+12:], header)


def encoded(row):
    return json.dumps(row, sort_keys=True, separators=(",", ":")).encode()


def event(chain, run, actor, operation, result, resource):
    row = dict(run=run, seq=len(chain)+1, utc=datetime.now(timezone.utc).isoformat(),
               actor=actor, operation=operation, result=result, resource=resource,
               prior=chain[-1]["digest"] if chain else "0"*64)
    chain.append(dict(row, digest=hashlib.sha256(encoded(row)).hexdigest()))


def verify(chain, run, signature, public):
    if not chain:
        raise ValueError("Empty audit")
    prior = "0"*64
    for seq, row in enumerate(chain, 1):
        body = {k: v for k, v in row.items() if k != "digest"}
        digest = hashlib.sha256(encoded(body)).hexdigest()
        if (row["seq"] != seq or row["run"] != run or row["prior"] != prior
                or not hmac.compare_digest(row["digest"], digest)):
            raise ValueError("Audit chain mismatch")
        prior = digest
    public.verify(signature, encoded(dict(run=run, events=len(chain), head=prior)))


def verify_file(path):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    report = json.loads(path.read_text())
    public = Ed25519PublicKey.from_public_bytes(bytes.fromhex(report["public"]))
    verify(report["events"], report["run"], bytes.fromhex(report["signature"]), public)
    return len(report["events"])


if __name__ == "__main__":
    from pathlib import Path
    import sys
    print("Verified signed events", verify_file(Path(sys.argv[1])))
