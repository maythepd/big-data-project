"""Exercise TLS, Kafka topic ACLs, Mongo roles and encrypted recovery on disposable k3d pods."""
import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
import re
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import tempfile
import time

from bson import BSON
from cryptography import x509
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes, serialization as ser
from cryptography.hazmat.primitives.asymmetric import ed25519, rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID
from ipaddress import ip_address
from kafka import KafkaProducer, KafkaConsumer, TopicPartition
from kafka.admin import (KafkaAdminClient, NewTopic, ACL, ResourcePattern, ResourceType,
                         ACLOperation, ACLPermissionType)
from kafka.errors import TopicAuthorizationFailedError
from pymongo import MongoClient
from pymongo.errors import OperationFailure

from protected import encoded, event, verify, seal, unseal

HERE = Path(__file__).resolve().parent
TOPIC = "air-quality-security-test"


def kube(*args, payload=None, timeout=80):
    return subprocess.run([str(HERE/"kube.sh"), *args], input=payload, stdout=subprocess.PIPE,
                          text=True, check=True, timeout=timeout).stdout


def certificate(name, issuer=None):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.now(timezone.utc)
    builder = (x509.CertificateBuilder().subject_name(subject)
               .issuer_name(issuer[1].subject if issuer else subject)
               .public_key(key.public_key()).serial_number(x509.random_serial_number())
               .not_valid_before(now-timedelta(minutes=2)).not_valid_after(now+timedelta(hours=2))
               .add_extension(x509.BasicConstraints(ca=issuer is None, path_length=None), critical=True))
    builder = (builder.add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), False)
               .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(
                   (issuer[0] if issuer else key).public_key()), False)
               .add_extension(x509.KeyUsage(True, False, bool(issuer), False, False,
                                            issuer is None, issuer is None, False, False), True))
    if name in ("mongo", "broker"):
        builder = builder.add_extension(x509.SubjectAlternativeName([
            x509.DNSName(name), x509.DNSName("localhost"), x509.IPAddress(ip_address("127.0.0.1"))]), False)
    return key, builder.sign(issuer[0] if issuer else key, hashes.SHA256())


def pem(pair):
    return (pair[0].private_bytes(ser.Encoding.PEM, ser.PrivateFormat.PKCS8, ser.NoEncryption())
            + pair[1].public_bytes(ser.Encoding.PEM))


def launch(name, image, command, files, port, limit):
    secret = dict(apiVersion="v1", kind="Secret", metadata=dict(name=name), immutable=True,
                  data={k: base64.b64encode(v).decode() for k, v in files.items()})
    kube("create", "-f", "-", payload=json.dumps(secret))
    container = dict(name=name, image=image, imagePullPolicy="Never", command=command,
                     readinessProbe=dict(tcpSocket=dict(port=port),periodSeconds=2,timeoutSeconds=1),
                     resources=dict(requests=dict(cpu="100m", memory="192Mi"),
                                    limits=dict(cpu="1", memory=limit)),
                     securityContext=dict(allowPrivilegeEscalation=False, capabilities=dict(drop=["ALL"])),
                     volumeMounts=[dict(name="keys", mountPath="/keys", readOnly=True),
                                   dict(name="state", mountPath="/state")])
    uid = 999 if name == "mongo" else 1000
    pod = dict(apiVersion="v1", kind="Pod", metadata=dict(name=name),
               spec=dict(restartPolicy="Never", activeDeadlineSeconds=480, terminationGracePeriodSeconds=5,
                         automountServiceAccountToken=False, enableServiceLinks=False,
                         securityContext=dict(runAsNonRoot=True, runAsUser=uid, runAsGroup=uid, fsGroup=uid,
                                              seccompProfile=dict(type="RuntimeDefault")),
                         containers=[container], volumes=[
                             dict(name="keys", secret=dict(secretName=name, defaultMode=0o440)),
                             dict(name="state", emptyDir=dict(medium="Memory", sizeLimit="450Mi" if name == "mongo" else "200Mi"))]))
    kube("create", "-f", "-", payload=json.dumps(pod))
    kube("wait", "--for=condition=Ready", "pod/"+name, "--timeout=60s")
    print("Started", name, port, flush=True)


@contextmanager
def forward(name, port, server, context):
    with subprocess.Popen([str(HERE/"kube.sh"), "port-forward", "pod/"+name, "--address=127.0.0.1",
                           f"{port}:{server}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
        try:
            for _ in range(80):
                if proc.poll() is not None:
                    raise RuntimeError("Port forwarding stopped")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=2) as raw:
                        with context.wrap_socket(raw, server_hostname="127.0.0.1") as conn:
                            protocol = conn.version()
                            break
                except ssl.SSLCertVerificationError:
                    raise
                except OSError:
                    time.sleep(.5)
            else:
                raise RuntimeError("TLS readiness timeout")
            yield protocol
        finally:
            proc.terminate()


def local_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def mongo_test(ca, path, log):
    port = local_port()
    launch("mongo", "mongo:8.0.4", ["mongod", "--dbpath", "/state", "--bind_ip_all", "--auth",
           "--wiredTigerCacheSizeGB", "0.25", "--tlsMode", "requireTLS", "--tlsCertificateKeyFile",
           "/keys/server.pem", "--tlsCAFile", "/keys/ca.pem", "--tlsAllowConnectionsWithoutCertificates"],
           {"server.pem": pem(certificate("mongo", ca)), "ca.pem": path.read_bytes()}, 27017, "900Mi")
    args = dict(host="127.0.0.1", port=port, tls=True, tlsCAFile=str(path), directConnection=True,
                serverSelectionTimeoutMS=12000, connectTimeoutMS=4000, appname="security-test")
    with forward("mongo", port, 27017, ssl.create_default_context(cafile=str(path))) as protocol:
        log("mongo", "handshake", protocol, "mongo")
        options = dict(args, serverSelectionTimeoutMS=3000)
        with MongoClient(**options) as anonymous:
            try:
                anonymous.airquality.latest.find_one({})
            except OperationFailure as exc:
                if exc.code != 13:
                    raise
                log("anonymous", "find", "denied:13", "airquality.latest")
            else:
                raise RuntimeError("Anonymous database read allowed")
        root = secrets.token_hex(32)
        with MongoClient(**args) as c:
            c.admin.command("createUser", "bootstrap", pwd=root, roles=["userAdminAnyDatabase"])
        accounts = {}
        with MongoClient(**args, username="bootstrap", password=root, authSource="admin") as admin:
            for actor, role in (("reader", "read"), ("writer", "readWrite")):
                accounts[actor] = secrets.token_hex(32)
                admin.airquality.command("createUser", actor, pwd=accounts[actor], roles=[role])
        def client(actor):
            return MongoClient(**args, username=actor, password=accounts[actor], authSource="airquality")
        with client("writer") as w, client("reader") as r:
            row = {"_id": "synthetic-security", "pm25": 23.5}
            field_key = secrets.token_bytes(32)
            w.airquality.latest.insert_one({"_id": row["_id"], "ciphertext": seal(BSON.encode(row), field_key)})
            log("writer", "insert", "ok", "airquality.latest")
            doc = r.airquality.latest.find_one({"_id": row["_id"]})
            if set(doc) != {"_id", "ciphertext"} or BSON(unseal(doc["ciphertext"], field_key)).decode() != row:
                raise RuntimeError("Read mismatch")
            log("reader", "find", "ok", "airquality.latest")
            try:
                r.airquality.latest.update_one({"_id": {"$exists": False}}, {"$set": {"probe": 1}})
            except OperationFailure as e:
                if e.code != 13:
                    raise
                log("reader", "update", "denied:13", "airquality.latest")
            else:
                raise RuntimeError("Reader could update")
            log("reader", "decrypt-payload", "verified:AES-256-GCM", "airquality.latest")
            raw = BSON.encode(doc)
            key = secrets.token_bytes(32)
            backup = path.parent/"backup.aes"
            backup.write_bytes(seal(raw, key))
            saved = backup.read_bytes()
            if row["_id"].encode() in saved:
                raise RuntimeError("Unexpected cleartext")
            for name, blob, secret in [("tampered", saved[:-1]+bytes([saved[-1]^1]), key),
                                       ("wrong-key", saved, secrets.token_bytes(32))]:
                try:
                    unseal(blob, secret)
                except InvalidTag:
                    log("restore", name, "rejected", "backup")
                else:
                    raise RuntimeError("Unauthenticated recovery")
            decoded = BSON(unseal(saved, key)).decode()
            w.airquality.recovered.insert_one(decoded)
            restored = r.airquality.recovered.find_one()
            if restored != doc or BSON(unseal(restored["ciphertext"], field_key)).decode() != row:
                raise RuntimeError("Restore mismatch")
            log("writer", "restore", "verified", "airquality.recovered")
        records = [json.loads(x) for x in kube("logs", "mongo").splitlines() if x.startswith("{")]
        successes = [x for x in records if x.get("c") == "ACCESS" and "successfully authenticated" in x.get("msg","").lower()]
        if not successes:
            raise RuntimeError("No server authentication evidence")
        log("mongo", "ACCESS", str(len(successes)), "successful authentications")


def kafka_test(ca, path, log):
    port = local_port()
    broker = certificate("broker", ca)
    password = secrets.token_hex(24)
    store = pkcs12.serialize_key_and_certificates(b"broker", broker[0], broker[1], [ca[1]],
                                                 ser.BestAvailableEncryption(password.encode()))
    config = f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=CLIENT://:9092,CONTROLLER://:9093,INTERNAL://:9094
advertised.listeners=CLIENT://127.0.0.1:{port},INTERNAL://localhost:9094
listener.security.protocol.map=CLIENT:SSL,CONTROLLER:SSL,INTERNAL:SSL
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
ssl.client.auth=required
ssl.keystore.type=PKCS12
ssl.keystore.location=/keys/broker.p12
ssl.keystore.password={password}
ssl.key.password={password}
ssl.truststore.type=PEM
ssl.truststore.location=/keys/ca.pem
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:CN=broker;User:CN=provisioner
allow.everyone.if.no.acl.found=false
log.dirs=/state/data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
"""
    start = """set -eu
export KAFKA_HEAP_OPTS="-Xms128m -Xmx320m"
cd /opt/kafka
bin/kafka-storage.sh format -t 4L6g3nShT-eMCtK--X86sw -c /keys/broker.properties
exec bin/kafka-server-start.sh /keys/broker.properties"""
    launch("broker", "apache/kafka:3.9.0", ["bash","-c",start],
           {"ca.pem":path.read_bytes(),"broker.properties":config.encode(),"broker.p12":store}, 9092, "900Mi")
    def client(actor):
        keyfile = path.parent/(actor+".pem")
        keyfile.write_bytes(pem(certificate(actor, ca)))
        ctx = ssl.create_default_context(cafile=str(path))
        ctx.load_cert_chain(keyfile)
        return dict(bootstrap_servers=f"127.0.0.1:{port}", security_protocol="SSL",
                    ssl_context=ctx, client_id=actor, request_timeout_ms=12000)
    control = client("provisioner")
    with forward("broker",port,9092,control["ssl_context"]) as protocol:
        log("broker", "mTLS", protocol, TOPIC)
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                ctx = ssl.create_default_context(cafile=str(path))
                ctx.maximum_version = ssl.TLSVersion.TLSv1_2
                with ctx.wrap_socket(sock, server_hostname="127.0.0.1"):
                    raise RuntimeError("Anonymous TLS handshake accepted")
        except ssl.SSLCertVerificationError:
            raise
        except ssl.SSLError as exc:
            if "ALERT" not in str(exc):
                raise
            log("anonymous", "TLS-no-client-cert", "rejected", TOPIC)
        admin = KafkaAdminClient(**control)
        try:
            admin.create_topics([NewTopic(TOPIC,num_partitions=1,replication_factor=1)])
            acl = [ACL("User:CN="+actor, "*", op, ACLPermissionType.ALLOW, ResourcePattern(ResourceType.TOPIC, TOPIC))
                   for actor, op in (("ingest",ACLOperation.WRITE),("analytics",ACLOperation.READ))]
            if admin.create_acls(acl).get("failed"):
                raise RuntimeError("Topic ACL provisioning failed")
        finally:
            admin.close()
        time.sleep(1)
        record = b'{"station":"synthetic-security","pm25":23.5}'
        def publish(actor):
            producer = KafkaProducer(**client(actor),enable_idempotence=False, max_block_ms=12000)
            try:
                return producer.send(TOPIC,record).get(timeout=15)
            finally:
                producer.close(timeout=3)
        msg = publish("ingest")
        log("ingest", "produce", "ok", TOPIC)
        consumer = KafkaConsumer(**client("analytics"), group_id=None, enable_auto_commit=False,
                                 auto_offset_reset="earliest", session_timeout_ms=6000)
        try:
            partition = TopicPartition(TOPIC,0)
            consumer.assign([partition])
            consumer.seek(partition, msg.offset)
            got = consumer.poll(timeout_ms=12000, max_records=1)
            if not got or got[partition][0].value != record:
                raise RuntimeError("Kafka delivery mismatch")
            log("analytics", "consume", "verified", TOPIC)
        finally:
            consumer.close()
        try:
            publish("analytics")
        except TopicAuthorizationFailedError:
            log("analytics", "produce", "denied:29", TOPIC)
        else:
            raise RuntimeError("Analytics principal should not publish")


def cleanup_namespace(run, uid, owner):
    """Delete only this drill's namespace. Enforce UID on the API server as well."""
    if not re.fullmatch(r"openaq-check-[a-f0-9]{8}", run) or not uid or not owner:
        raise ValueError("Invalid rehearsal namespace")
    meta = json.loads(kube("get", "namespace", run, "-o", "json"))["metadata"]
    if meta["uid"] != uid or meta["labels"].get("openaq-security-owner") != owner:
        raise RuntimeError("Namespace changed, refusing cleanup")
    options = dict(apiVersion="v1", kind="DeleteOptions", preconditions=dict(uid=uid))
    config = Path(os.getenv("XDG_DATA_HOME", Path.home()/".local/share"))/"openaq-k3d/kubeconfig"
    subprocess.run(["kubectl", "--kubeconfig", str(config), "--context=k3d-openaq", "delete",
                    "--raw", "/api/v1/namespaces/"+run, "-f", "-"],
                   input=json.dumps(options), text=True, check=True, stdout=subprocess.DEVNULL)


def exercise(only, destination):
    run = "openaq-check-"+secrets.token_hex(4)
    os.environ["OPENAQ_NAMESPACE"] = run
    nodes = json.loads(kube("get","nodes","-o","json"))["items"]
    if len(nodes) != 1:
        raise RuntimeError("Expected a local single-node rehearsal")
    healthy = {c["type"]: c["status"] for c in nodes[0]["status"]["conditions"]}
    if healthy.get("Ready") != "True" or any(healthy.get(k) != "False" for k in ("DiskPressure","MemoryPressure","PIDPressure")):
        raise RuntimeError("Node not ready or under pressure")
    if any(n["metadata"]["name"].startswith("openaq-check-") for n in json.loads(
            kube("get","namespaces","-o","json"))["items"]):
        raise RuntimeError("Another rehearsal namespace exists")
    available = next(int(l.split()[1]) for l in Path("/proc/meminfo").read_text().splitlines() if l.startswith("MemAvailable:"))
    if available < 3*1024*1024:
        raise RuntimeError("Less than 3 GiB available")
    chain = []
    def log(actor, operation, result, resource):
        event(chain, run, actor, operation, result, resource)
        print(actor, operation, result, flush=True)
    print("Namespace", run, flush=True)
    owner = secrets.token_hex(16)
    ns = dict(apiVersion="v1", kind="Namespace", metadata=dict(name=run, labels={"openaq-security-owner":owner}))
    created = json.loads(kube("create", "-f", "-", "-o", "json", payload=json.dumps(ns)))
    uid = created["metadata"]["uid"]
    try:
        with tempfile.TemporaryDirectory() as directory:
            ca = certificate("OpenAQ Security Test")
            path = Path(directory)/"ca.pem"
            path.write_bytes(ca[1].public_bytes(ser.Encoding.PEM))
            for name in only:
                if name == "mongo":
                    mongo_test(ca, path, log)
                else:
                    try:
                        kafka_test(ca, path, log)
                    except Exception:
                        for line in kube("logs", "broker", "--tail=60").splitlines():
                            if re.search("ERROR|Exception|Caused by|Permission denied", line) and not re.search("password|key.password", line, re.I):
                                print(line[:200], flush=True)
                        raise
                kube("delete", "pod", "broker" if name=="kafka" else name, "--timeout=45s")
    finally:
        cleanup_namespace(run, uid, owner)
    key = ed25519.Ed25519PrivateKey.generate()
    signature = key.sign(encoded(dict(run=run, events=len(chain), head=chain[-1]["digest"])))
    verify(chain, run, signature, key.public_key())
    public = key.public_key().public_bytes(ser.Encoding.Raw, ser.PublicFormat.Raw)
    destination.write_text(json.dumps(dict(run=run, events=chain, public=public.hex(),
                                           signature=signature.hex()), indent=2)+"\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("--only", nargs="+", choices=["mongo","kafka"], default=["mongo","kafka"])
    args = parser.parse_args()
    exercise(args.only, args.output)
