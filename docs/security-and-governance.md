# Security and governance evidence · 13 December 2026

**Scope.** The normal k3d demo keeps the Mongo writer and dashboard reader separate. Its [live access check](evidence/kubernetes-single-node/mongodb-access.json) records a successful read and MongoDB error 13 on update. The [secure exercise](https://github.com/maythepd/big-data-project/blob/13f3e4f2ba346d9b4a4ed68f92b3ee1271575eb9/k8s/local/secure_drill.py) starts disposable pods in a separate rehearsal namespace, one at a time. It uses synthetic data and the same Kafka 3.9.0 and MongoDB 8.0.4 images. The clients connect from WSL through loopback port forwarding. This does not exercise the long-running Spark connector, Compose or the default plaintext listeners.

## Verified controls

| Guideline topic | Test and result | Boundary |
|---|---|---|
| Access control | A provisioner grants topic WRITE to ingest and READ to analytics. Ingest produced one message. Analytics read the exact bytes and publishing returned Kafka error 29. Mongo blocked anonymous reads and reader updates with code 13. Writer inserted and restored a record. | Literal topic ACLs and direct partition assignment. The test does not cover a consumer group or ACL rotation. |
| Transport encryption | Both clients verified the ephemeral CA and server IP. MongoDB required TLS. Kafka required a client certificate on the client, controller and inter-broker listeners. Both authenticated client handshakes negotiated TLS 1.3. The Kafka no-certificate TLS 1.2 attempt failed. | Loopback forwarded endpoints in a single-node test. The observed handshakes are for clients. There was no cross-node traffic. |
| Stored data | The client encrypted a BSON payload using AES-256-GCM before insertion. Only an identifier and ciphertext were stored. A separate key encrypted a disk backup. A changed byte and a wrong key both failed authentication. The restored document matched the original. | Application payload and exercise backup only. The identifier, indices, PVC, historical Parquet, HDFS, Mongo volume and primary backup sets have no new encryption guarantee. |
| Audit logging | [Signed receipt](evidence/kubernetes-single-node/signed-security-audit.json) contains 15 UTC events with run, sequence, actor, action, resource, result, prior hash and digest. A signed final count and digest protect the sequence. Mongo server ACCESS logs supplied three successful authentications. | Client-side selected actions plus a server-log count. No database-wide audit claim. The receipt contains no password, connection string, raw payload, private key or certificate. |
| Compliance | Keep demo records synthetic. The packaging policy below limits data and separates private experiments from public distribution. | This is a documented control and review process. A public-release licence decision remains open. |

The short-lived certificate authority and private signing key are created per run. Kubernetes Secrets are mounted read-only per server. The service account token is not mounted. Each pod runs non-root with all Linux capabilities dropped. A 900 MiB pod limit includes its memory-backed data directory. Credentials, data and keys are disposable. The old 200 MiB Mongo data directory filled during a rehearsal. The new 450 MiB bound allowed the journal and the test to finish. The runner checks node pressure and available memory first. Cleanup checks the namespace name, random owner label and API UID precondition. No other namespace is selected.

## Verification and reproduction

From the repository root, use an environment with requirements.txt. Both commands read the recorded receipt only and need no cluster.

```bash
python3 scripts/security/protected.py docs/evidence/kubernetes-single-node/signed-security-audit.json
python3 -m pytest -q tests/test_backup_and_audit.py
```

The drill ran on the earlier single-node k3d cluster. To repeat it, check out that [drill script](https://github.com/maythepd/big-data-project/blob/13f3e4f2ba346d9b4a4ed68f92b3ee1271575eb9/k8s/local/secure_drill.py) from the repository history and run it against a one-node cluster.

The reference verification key is `c02114ea616693fd0323710800963cbfe80081dedb3dfb106e72e60eaeaf0467`. Compare it against a trusted copy for this specific run. A key shipped with an event log cannot establish independent identity if an attacker replaces both. For retained production records, pin the public key externally, restrict the signer, export logs to a separate append-only destination and define retention and reviewer responsibilities. The [MongoDB audit documentation](https://www.mongodb.com/docs/manual/core/auditing/) distinguishes Enterprise auditing from normal server logging.

The MongoDB restore script now encrypts its compressed BSON fixture before writing it. The drill destroys its key at exit, so this file is unsuitable as a long-term recovery copy. The [encrypted restore log](evidence/kubernetes-single-node/encrypted-restore.txt) records the successful restore and both negative tests. Long-lived backups need separate key custody, rotation, restore tests with the retained keys and a retention policy.

## Release checklist and decision

| Data | Before external distribution | Current disposition |
|---|---|---|
| OpenAQ | Record each upstream provider, licence, required attribution, date range and allowed redistribution. Refer to [OpenAQ terms](https://docs.openaq.org/about/terms). | The Kaggle package uses a private experiment, OpenAQ-derived observations and a minimal column list. Keep it private. Check upstream conditions before sharing, including third-party hosting. |
| WAQI | Follow [WAQI terms](https://aqicn.org/api/tos/). Preserve WAQI and originating agency attribution. | Keep archived WAQI observations out of shared datasets. Recompute VN AQI from batch OpenAQ rather than copying blended VN results. |
| OpenWeather | Verify the actual plan, attribution and redistribution conditions using [the plan terms](https://openweathermap.org/full-price). | Exclude gap-fill observations from the VN training extract. |
| Logs, models and screenshots | Check for tokens, private URLs, personal identifiers and unnecessary payloads. Preserve run ID, rule hashes, source, date range and intended audience. | No automatic publication. Review model outputs separately before sharing. |

Before production, also configure trusted services and certificates for Spark, Kafka, Mongo, HDFS and web endpoints, rotate long-lived credentials, protect cluster Secrets at rest, and test a recovery from an encrypted persistent volume. This drill is evidence for Lesson 10 only within its defined scope.

Implementation references include [Kafka ACLs](https://kafka.apache.org/39/security/authorization-and-acls/), [MongoDB TLS](https://www.mongodb.com/docs/manual/tutorial/configure-ssl/) and [authenticated encryption](https://cryptography.io/en/latest/hazmat/primitives/aead/).
