"""Executed in the validator scaling probe pod, with the forecast branch's original Kafka client."""
import hashlib
import json
import sys
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

from src.streaming.autoscaler import Lag, desired_replicas
from src.common.config import KAFKA_BOOTSTRAP_SERVERS as broker


def message(i):
    return json.dumps({"schema_version": 99 if i % 20 == 0 else 2, "source": "openaq",
                       "station_id": f"openaq-{i}", "location_id": i, "sensors_id": i,
                       "parameter": "pm25", "value_raw": "23.4", "unit": "µg/m³",
                       "datetime": "2026-12-01T12:00:00Z"}).encode()


def wait_members(admin, group, count):
    for _ in range(160):
        info = admin.describe_groups([group])[group]
        members = info["members"]
        if len(members) == count and all(m["member_assignment"] for m in members):
            result = {}
            for member in members:
                assigned = member["member_assignment"]["assigned_partitions"]
                result[member["client_host"]] = [n for part in assigned for n in part["partitions"]]
            if sorted(n for parts in result.values() for n in parts) == list(range(6)):
                return result
        time.sleep(.5)
    raise TimeoutError(str(info)[:1000])


def verify(topic, wanted):
    reader = KafkaConsumer(bootstrap_servers=broker, enable_auto_commit=False, group_id=None)
    parts = [TopicPartition(topic, i) for i in range(6)]
    reader.assign(parts)
    reader.seek_to_beginning(*parts)
    size = sum(reader.end_offsets(parts).values())
    ids = set()
    seen = 0
    deadline = time.monotonic() + 90
    while seen < size and time.monotonic() < deadline:
        for batch in reader.poll(timeout_ms=500).values():
            for row in batch:
                i = int(row.key)
                assert row.value == message(i)
                if topic.endswith("-dlq"):
                    assert dict(row.headers)["reason"] == b"unknown_schema_version:99"
                ids.add(i)
                seen += 1
    reader.close()
    assert ids == wanted and seen == size, (topic, seen, len(ids), len(wanted))
    return dict(count=seen, unique=len(ids), duplicates=seen - len(ids))


def trial(prefix, replicas, n):
    source, good, bad = [prefix + suffix for suffix in ("-in", "-out", "-dlq")]
    meter = Lag(source, prefix)
    assignment = wait_members(meter.admin, prefix, replicas)
    print(json.dumps(dict(assignment=assignment)), flush=True)
    producer = KafkaProducer(bootstrap_servers=broker, acks="all", linger_ms=10, batch_size=131072)
    producer.partitions_for(source)
    checksum = hashlib.sha256()
    times = []
    start = time.monotonic()
    tick = start
    last_total = 0

    def sample():
        nonlocal last_total, tick
        lag, end, done = meter.read()
        instant = time.monotonic()
        rate = (end - last_total) / (instant - tick)
        tick, last_total = instant, end
        times.append(dict(s=round(instant-start, 3), produced=end, committed=done, lag=lag,
                          rate_in=round(rate, 1), lag_only=desired_replicas(lag, 5000, 1, 2, 6),
                          lag_rate=desired_replicas(lag, 5000, 1, 2, 6, rate, 3000)))
        return done

    for i in range(n):
        payload = message(i)
        checksum.update(payload)
        producer.send(source, key=str(i).encode(), value=payload, partition=i % 6)
        if i % 200 == 0 and time.monotonic() - tick > .5:
            sample()
    producer.flush()
    produced_s = time.monotonic() - start
    while sample() < n:
        if time.monotonic() - start > 180:
            raise TimeoutError(times[-1])
        time.sleep(.25)
    elapsed = tick - start
    print(json.dumps(dict(assignment=assignment, sha256=checksum.hexdigest(), n=n, samples=times,
                          send_s=round(produced_s, 3), elapsed_s=round(elapsed, 3),
                          msg_s=round(n / elapsed, 1), max_lag=max(t["lag"] for t in times))), flush=True)
    producer.close()


if __name__ == "__main__":
    mode, prefix, replicas, n = sys.argv[1:]
    replicas, n = int(replicas), int(n)
    if mode == "prepare":
        admin = KafkaAdminClient(bootstrap_servers=broker)
        admin.create_topics([NewTopic(prefix + s, 6, 1, topic_configs={"retention.ms": "86400000"})
                             for s in ("-in", "-out", "-dlq")])
        admin.close()
    elif mode == "trial":
        trial(prefix, replicas, n)
    elif mode == "members":
        print(json.dumps(wait_members(KafkaAdminClient(bootstrap_servers=broker), prefix, replicas)))
    elif mode == "verify":
        invalid = set(range(0, n, 20))
        print(json.dumps(dict(valid=verify(prefix + "-out", set(range(n)) - invalid),
                              dlq=verify(prefix + "-dlq", invalid))))
