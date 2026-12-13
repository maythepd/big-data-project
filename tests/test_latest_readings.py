"""Small offline regression for the same speed-layer query exercised by the browser latency test."""
import json

from pyspark.sql import functions as F

from src.streaming.consumer import latest, parse


def test_latest_uses_event_time_per_station_and_parameter(spark):
    def message(station, parameter, hour, value, arrived):
        return json.dumps(dict(source="openaq", station_id=station, parameter=parameter,
                               value=value, unit="µg/m³", lat=21.0, lon=105.8,
                               datetime=f"2025-01-01T{hour}:00:00Z",
                               ingested_at=f"2025-01-01T{arrived}:00:00Z"))

    current = message("A", "pm25", "11", 17.5, "12")
    rows = [current, current, message("A", "pm25", "12", float("nan"), "13"),
            message("C", "pm10", "11", float("inf"), "12"), message("A", "pm25", "09", 99.5, "13"),
            message("A", "pm10", "10", 27.5, "12"),
            message("B", "pm25", "08", 9.5, "12")]
    messages = spark.range(len(rows)).select(
        F.element_at(F.array(*map(F.lit, rows)), (F.col("id") + 1).cast("int")).alias("value"),
        F.lit(0).alias("partition"), F.col("id").alias("offset"),
        F.current_timestamp().alias("timestamp"))
    result = latest(parse(messages)).select(
        "station_id", "parameter", "value", F.hour("event_time"), F.hour("ingested_at"))
    assert sorted(map(tuple, result.collect())) == [
        ("A", "pm10", 27.5, 10, 12),
        ("A", "pm25", 17.5, 11, 12),
        ("B", "pm25", 9.5, 8, 12),
    ]
