"""Frozen expectations for v1.3. Expected flags are independent of the implementation."""
from datetime import datetime, timedelta, timezone
import json

import pytest
from pyspark.sql import functions as F

from src.bench.transformation_audit import SCHEMA
from src.common.schema import make_openaq_message
from src.gold.silver_union import use_reason
from src.silver.build_silver import silver_frame
from src.silver.rules import flatline_kind, spike_kind, with_temporal_flags
from src.streaming.silver_batch_writer import clean_batch
from src.streaming.stateful_flags import SensorFlags

T = datetime(2025, 1, 1, tzinfo=timezone.utc)
BUILD = "2025-02-01T00:00:00Z"
PM = "µg/m³"


def test_r01_to_r15_batch_stream_and_gold(spark, silver_rules, rules):
    rows, messages, expected = [], [], {}
    def case(i, raw="10", param="pm25", unit=PM, stamp="2025-01-01T00:00:00Z",
             lat=21., lon=105., site="1", status="valid", flags=(), value=10.,
             reason="valid", quarantine=None, sensor=None):
        sid = str(i) if sensor is None else sensor
        try:
            num = float(raw)
        except (ValueError, TypeError):
            num = None
        try:
            parsed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        except ValueError:
            parsed = None
        rows.append((site, sid, "test", stamp, param, unit, raw, num, lat, lon, parsed, "a"))
        data = make_openaq_message(1, i, lat, lon, param, raw, unit, T, "test")
        data.update(location_id=site, sensors_id=sid, datetime_local_raw=stamp)
        messages.append((json.dumps(data).encode(), "test", 0, i, T))
        if not quarantine:
            expected[i] = status, set(flags), value, reason

    case(1, param="10", quarantine="multiline_split_record")
    case(2, stamp="2025-01-01T00:00:00-03:-30", flags=["datetime_offset_repaired"])
    case(3, stamp="broken", quarantine="no_key")
    case(4, stamp="2000-01-01T00:00:00Z")
    case(5, stamp=BUILD)
    case(6, stamp="1999-12-31T23:59:59Z", status="invalid", flags=["ts_out_of_range"], value=None, reason="invalid")
    case(7, stamp="2025-02-01T00:00:01Z", status="invalid", flags=["ts_out_of_range"], value=None, reason="invalid")
    case(8, param=" PM25-OLD ", unit=" μg/m³ ")
    case(9, "100", "ozone", "ppb", value=.1)
    case(10, "46.01", "no2", PM, value=.02445)
    case(11, "86", "temperature", "f", value=30.)
    for i, raw, param, unit, value in [(12, "86", "temperature", "c", 30.),
                                       (13, "20", "temperature", "f", 20.),
                                       (14, "0.3", "co", "ppb", .3)]:
        case(i, raw, param, unit, value=value, flags=["unit_relabeled"], status="suspect",
             reason="suspect_allowed")
    case(15, unit="ppm", flags=["invalid_pair"], status="invalid", value=None, reason="invalid")
    case(16, "-999", "temperature", "f", flags=["sentinel"], status="invalid", value=None, reason="invalid")
    case(17, "1e9", flags=["extreme"], status="invalid", value=None, reason="invalid")
    case(18, "1500", value=1500.)
    case(19, "1500.01", flags=["above_max"], status="invalid", value=None, reason="invalid")
    case(20, "-10", value=-10., flags=["negative_small"], status="suspect", reason="suspect_allowed")
    case(21, "-10.01", flags=["below_min"], status="invalid", value=None, reason="invalid")
    case(22, "0", value=0.)
    case(23, lat=0., lon=0., flags=["coord_invalid", "coord_filled"])
    case(24, lat=91., site="2", flags=["coord_invalid"])
    case(25, lat=90., lon=-180.)
    case(26, flags=["unit_suspect"], status="suspect", reason="suspect_excluded")
    case(27, "-999", flags=["unit_suspect", "sentinel"], status="invalid", value=None, reason="invalid")
    case(28, param="nox", flags=["unit_unconverted"], status="suspect", reason="suspect_excluded")
    case(29, "1,2", flags=["value_not_numeric"], status="invalid", value=None, reason="invalid")
    case(30, None, flags=["value_missing"], status="invalid", value=None, reason="invalid")
    case(31, sensor="31.8", quarantine="no_key")
    case(32, site="1.8", quarantine="no_key")
    case(33, sensor="0033", flags=["unit_suspect"], status="suspect", reason="suspect_excluded")
    case(34, lat=None, lon=None, site="3", flags=["coord_invalid"])
    case(35, "12", flags=["duplicate_conflict"], status="invalid", value=None, reason="invalid")
    case(35, "13", flags=["duplicate_conflict"], status="invalid", value=None, reason="invalid")
    # Kafka copies need unique offsets, even when they share the measurement key.
    messages[-1] = (*messages[-1][:3], 36, T)
    dim = spark.createDataFrame([("1", 20., 106., "fixed"), ("2", 21., 105., "mobile"),
                                 ("3", 20., None, "fixed")],
                                "location_id string, lat_ref double, lon_ref double, location_kind string")
    units = spark.createDataFrame([("12", "temperature", "c", "relabel_f"),
                                   ("13", "temperature", "f", "relabel_c"),
                                   ("14", "co", "ppb", "relabel_ppm"),
                                   *[(str(i), "pm25", PM, "suspect") for i in (26, 27, 33)]],
                                  "sensors_id string, parameter string, units string, action string")
    batch, q = silver_frame(spark.createDataFrame(rows, SCHEMA), silver_rules, dim, BUILD, "test", 1, 1, units)
    stream, sq = clean_batch(spark.createDataFrame(messages,
        "value binary, topic string, partition int, offset long, timestamp timestamp"), silver_rules, dim, BUILD, "test", units)
    assert sorted(r.quarantine_reason for r in q.collect()) == ["multiline_split_record"] + ["no_key"]*3
    assert sorted(r.quarantine_reason for r in sq.collect()) == ["multiline_split_record", "no_key", "no_key", "no_sensor_id"]
    def results(frame):
        out = frame.select("sensors_id", "dq_status", "dq_flags", "value", use_reason(rules).alias("reason"),
                           "parameter", "unit", "lat", "lon", "utc_offset_min", "dup_count",
                           F.unix_seconds("datetime_utc").alias("epoch")).collect()
        assert len(out) == len(expected)
        return {r.sensors_id: r for r in out}
    a, b = results(batch), results(stream)
    assert a == b
    for i, (status, flags, value, reason) in expected.items():
        row = a[i]
        assert (row.dq_status, set(row.dq_flags), row.reason) == (status, flags, reason), i
        assert row.value == (pytest.approx(value) if value is not None else None), i
    assert (a[2].epoch, a[2].utc_offset_min) == (int(T.timestamp())+12600, -210)
    assert (a[8].parameter, a[8].unit) == ("pm25", PM)
    assert (a[23].lat, a[23].lon) == (20., 106.)
    assert all(a[i].lat is None and a[i].lon is None for i in [24, 34])
    assert a[35].dup_count == 2


def test_r14_boundaries_and_causal_window(spark, silver_rules):
    rows, live = [], set()

    def series(i, param, values, seconds, delay=0):
        state = SensorFlags((i, param), None, silver_rules)
        for j, v in enumerate(values):
            t = T + timedelta(seconds=seconds*j + (delay if j == 0 else 0))
            rows.append((i, param, t, float(v)))
            state.add(round(t.timestamp()*1000), float(v), "s")
        state.finish()
        live.update((i, param, item["kind"]) for item in state.out)

    series(1, "pm25", [10]*7, 14400)
    series(1, "temperature", [-5]*7, 14400)
    series(2, "pm25", [10]*7, 14400, .5)
    series(3, "pm25", [10]*5, 21600)
    series(4, "pm25", [-1]*7, 3600)
    series(5, "o3", [.002]*8, 86400)
    series(6, "o3", [.002]*7, 86400)
    series(7, "pm25", [10, 10, 510], 60)
    series(8, "pm25", [10, 10, 509.99], 60)
    series(9, "temperature", [20, 20, 5], 60)
    series(10, "pm25", [10, 10, 10, 510], 3600)
    series(11, "pm25", [510, 10, 10, 10], 3600)
    df = spark.createDataFrame(rows, "sensors_id int, parameter string, datetime_utc timestamp, value double")
    batch = {(r.sensors_id, r.parameter, k) for r in spike_kind(flatline_kind(df, silver_rules), silver_rules).collect()
             for k in (r.spike_kind, r.flatline_kind) if k}
    expected = {(1, "pm25", "held"), (1, "temperature", "held"), (4, "pm25", "negative"),
                (5, "o3", "at_floor"), (7, "pm25", "reading"), (9, "temperature", "reading"),
                (10, "pm25", "hour")}
    assert batch == expected | {(11, "pm25", "hour")}
    assert live == expected


def test_channel_evidence_thresholds(silver_rules):
    import pandas as pd
    from src.silver.build_sensor_units import decide_channels
    data = pd.DataFrame([
        (1, "c", "other_unit", 20, 5, 24, 3),
        (2, "f", "other_unit", 20, 5.01, 24, 3),
        (3, "c", "as_declared", 10, 20, 24, 3),
        (4, "c", "as_declared", 11, 20, 23, 3),
        (5, "c", "as_declared", 11, 20, 24, 2),
        (6, "c", "as_declared", 11, 20, 24, 3),
    ], columns="sensors_id units_l verdict err_declared err_other ref_hours n_neighbours".split())
    actions = decide_channels(data, silver_rules["unit_relabel"])
    assert dict(zip(actions.sensors_id, actions.action)) == {"1": "relabel_f", "2": "suspect", "6": "suspect"}
