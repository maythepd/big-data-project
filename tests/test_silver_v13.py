"""Silver v1.3 regression cases for historical and committed Kafka measurements."""
from datetime import datetime, timedelta, timezone
import json

import pytest
from pyspark.sql import functions as F

from src.bench.transformation_audit import SCHEMA, fixtures
from src.common.schema import make_openaq_message
from src.gold.silver_union import read_stream, use_reason
from src.silver.build_silver import silver_frame
from src.silver.rules import with_temporal_flags
from src.streaming.silver_batch_writer import SilverStreamWriter
from src.streaming.validate_stream_batches import validate

T = datetime(2025, 1, 1, tzinfo=timezone.utc)


def test_stream_conflicts_retries_and_contract(spark, tmp_path, rules):
    spark.conf.set("spark.sql.shuffle.partitions", 2)
    root = tmp_path / "stream"
    writer = SilverStreamWriter(spark, root.as_uri())

    def batch(items, offset):
        records = []
        for i, (sensor, val) in enumerate(items):
            data = make_openaq_message(1, sensor, 21., 105., "pm25", val, "µg/m³", T)
            records.append((json.dumps(data).encode(), "test", 0, offset+i, T))
        return spark.createDataFrame(records, "value binary, topic string, partition int, offset long, timestamp timestamp")

    first = batch([(1, 1), (1, 2), (2, 3), (2, 3), (3, 4), (4, "12,5"), (5, "nan")], 0)
    a = writer.write_batch(first, 0)
    assert a["conflict_candidates"] == 2 and a["blocked_keys"] == 1
    assert a["flags"]["value_not_numeric"] == a["flags"]["value_nonfinite"] == 1
    assert a["silver"] == 5 and a["dedup_removed"] == 2
    assert writer.write_batch(first, 0) == a
    with pytest.raises(RuntimeError, match="Committed batch differs"):
        writer.write_batch(batch([(1, 999)], 0), 0)

    b = writer.write_batch(batch([(2, 3), (3, 99), (6, "bad"), (6, 10)], 7), 1)
    assert b["cross_batch_duplicates"] == 2 and b["conflicts"] == b["quarantine"] == 1
    assert b["blocked_keys"] == 1 and b["silver"] == 1 and b["dedup_removed"] == 2
    report = validate(writer)
    assert report["ok"], report
    frame = read_stream(spark, root, T, T+timedelta(days=1))
    rows = {r.sensors_id: r for r in frame.withColumn("reason", use_reason(rules)).collect()}
    assert len(rows) == 6
    assert {i for i, r in rows.items() if r.reason != "invalid"} == {2, 6}
    assert rows[2].value == 3 and rows[6].value == 10
    for i in (1, 3):
        assert "dup_resolved" not in rows[i].dq_flags
        assert "duplicate_conflict" in rows[i].dq_flags and rows[i].value is None
    with pytest.raises(ValueError, match="contract changed"):
        SilverStreamWriter(spark, root.as_uri(), dim_path="different")
    blocked = next(root.glob("batches/batch=*/blocked_keys"))
    blocked.rename(blocked.with_name("missing"))
    with pytest.raises(ValueError, match="Missing blocked_keys"):
        read_stream(spark, root, T, T+timedelta(days=1))


def test_batch_quality_order_and_r14(spark, silver_rules):
    base = next(fixtures())

    def row(sensor, raw, number, block="a", lat=21.):
        return (base[0], str(sensor), *base[2:6], raw, number, lat, *base[9:11], block)

    inputs = [row(1, None, None), row(2, "  ", None), row(3, "12,5", None),
              row(4, "NaN", float("nan")), row(5, "-Infinity", float("-inf")),
              row(6, "1e999", float("inf")), row(7, "1.2e1", 12.),
              row(8, "10", 10.), row("008", "10.0", 10.),
              row(9, "12", 12.), row(9, "12", 12., lat=22.),
              row(10, "bad", None), row(10, "19", 19., "b"),
              row(11, "18", 18., "b"), row(11, "17", 17., "a"),
              row(12, "bad", None), row(12, "18", 18.), row(12, "21", 21.)]
    dim = spark.createDataFrame([], "location_id string, lat_ref double, lon_ref double, location_kind string")

    def build(data, parts):
        frame = spark.createDataFrame(data, SCHEMA)
        return silver_frame(frame, silver_rules, dim, "2026-12-01T00:00:00Z", "trial", 1, parts, None,
                            evidence=True)

    a, _, evidence = build(inputs, 1)
    b, _, _ = build(inputs[::-1], 3)
    original = a.collect()
    assert original == b.collect()
    assert evidence.count() == 5
    tagged = with_temporal_flags(a.withColumn("flatline", F.lit(True)).withColumn("spike", F.lit(False)))
    rows = {r.sensors_id: r for r in tagged.collect()}
    assert len(rows) == 12
    for sensor, flag in enumerate(["value_missing", "value_missing", "value_not_numeric",
                                   "value_nonfinite", "value_nonfinite", "value_nonfinite"], 1):
        assert flag in rows[sensor].dq_flags and rows[sensor].dq_status == "invalid"
        assert rows[sensor].value is None
    assert rows[3].value_raw == "12,5" and rows[7].value == 12
    assert rows[8].value == 10 and rows[8].dup_count == 2
    assert rows[10].value == 19 and rows[11].value == 17
    for i in (9, 12):
        assert "dup_resolved" not in rows[i].dq_flags
        assert "duplicate_conflict" in rows[i].dq_flags
        assert rows[i].dq_status == "invalid" and rows[i].value is None
