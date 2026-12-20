"""Offline regression tests for local security drills."""
from copy import deepcopy
import gzip
import json
from pathlib import Path
import secrets
import sys

from cryptography.exceptions import InvalidSignature, InvalidTag
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts/security"))
from protected import seal, unseal, verify, verify_file  # noqa: E402


def test_backup_roundtrip_and_failure_modes():
    raw = b"dummy payload with a test index"
    key = secrets.token_bytes(32)
    blob = seal(gzip.compress(raw), key)
    assert raw not in blob
    assert gzip.decompress(unseal(blob, key)) == raw
    assert seal(gzip.compress(raw), key) != blob
    with pytest.raises(InvalidTag):
        unseal(blob, secrets.token_bytes(32))
    with pytest.raises(InvalidTag):
        unseal(blob[:-1] + bytes([blob[-1] ^ 1]), key)
    with pytest.raises(ValueError):
        unseal(blob[:10], key)
    with pytest.raises(ValueError):
        seal(raw, key[:16])


def test_audit_integrity_and_results():
    path = ROOT / "docs/evidence/kubernetes-single-node/signed-security-audit.json"
    assert verify_file(path) == 15
    receipt = json.loads(path.read_text())
    rows = receipt["events"]
    observed = {(e["actor"], e["operation"], e["result"]) for e in rows}
    assert {("analytics", "produce", "denied:29"), ("reader", "update", "denied:13"),
            ("writer", "restore", "verified"), ("anonymous", "TLS-no-client-cert", "rejected"),
            ("anonymous", "find", "denied:13"), ("analytics", "consume", "verified")} <= observed
    changed = deepcopy(rows)
    changed[1]["result"] = "ok"
    public = Ed25519PublicKey.from_public_bytes(bytes.fromhex(receipt["public"]))
    for modified in (changed, rows[::-1], rows[1:], rows[:-1], []):
        with pytest.raises((InvalidSignature, ValueError)):
            verify(modified, receipt["run"], bytes.fromhex(receipt["signature"]), public)


def test_original_backup_format_can_still_be_read():
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    prefix = bytes.fromhex('4f70656e41512d4b372d7631')
    key, nonce = secrets.token_bytes(32), secrets.token_bytes(12)
    ciphertext = AESGCM(key).encrypt(nonce, b'original fixture', prefix)
    assert unseal(prefix + nonce + ciphertext, key) == b'original fixture'
