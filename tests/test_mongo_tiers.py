"""Hot/cold tiers (src/serving/mongo_tiers.py, tiered_read.py): window, range split, routing."""

from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.serving import mongo_tiers as mt
from src.serving import tiered_read as tr


def test_hot_window_follows_the_latest_gold_month():
    assert mt.hot_from("2026-11", 12) == "2025-12"
    assert mt.hot_from("2026-01", 1) == "2026-01"
    assert mt.add_months("2025-12", 1) == "2026-01"
    assert mt.months_before(["2025-10", "2025-11", "2025-12", "2026-11"], "2025-12") == ["2025-10", "2025-11"]


def test_split_range_at_the_first_hot_month():
    h = datetime(2025, 12, 1)
    a, b, c = datetime(2025, 11, 28), datetime(2025, 12, 1), datetime(2025, 12, 4)
    assert mt.split_range(a, c, h) == ((a, h), (h, c))
    assert mt.split_range(a, b, h) == ((a, b), None)
    assert mt.split_range(b, c, h) == (None, (b, c))


def test_months_between_end_is_exclusive():
    assert tr.months_between(datetime(2025, 11, 28), datetime(2025, 12, 1)) == [(2025, 11)]
    assert tr.months_between(datetime(2025, 11, 28), datetime(2025, 12, 1, 1)) == [(2025, 11), (2025, 12)]


def test_series_across_the_cutoff_reads_both_tiers():
    calls = []

    def reader(tier):
        def read(loc, par, s, e):
            calls.append((tier, s, e))
            return pd.DataFrame({"hour_utc": [s], "value_mean": [1.0], "origin": ["openaq"]})
        return read

    df, info = tr.hourly_series(7, "pm25", datetime(2025, 11, 28), datetime(2025, 12, 4),
                                hot_start=datetime(2025, 12, 1), cold=reader("cold"), hot=reader("hot"))
    assert [c[0] for c in calls] == ["cold", "hot"]
    assert calls[0][2] == calls[1][1] == datetime(2025, 12, 1)
    assert list(df["tier"]) == ["cold", "hot"] and [i["tier"] for i in info] == ["cold", "hot"]


def test_cold_read_prunes_months_and_filters_rows(tmp_path):
    for (y, m), hours in {(2024, 1): [datetime(2024, 1, 31, 22), datetime(2024, 1, 31, 23)],
                          (2024, 2): [datetime(2024, 2, 1, 0)], (2024, 3): [datetime(2024, 3, 1)]}.items():
        d = tmp_path / f"year={y}" / f"month={m}"
        d.mkdir(parents=True)
        n = len(hours)
        pq.write_table(pa.table({"location_id": pa.array([7] * n, pa.int64()), "parameter": ["pm25"] * n,
                                 "hour_utc": pa.array(hours, pa.timestamp("us")), "value_mean": [5.0] * n,
                                 "origin": ["openaq"] * n}), d / "p.parquet")
    df = tr.read_cold(7, "pm25", datetime(2024, 1, 31, 23), datetime(2024, 2, 2), table=tmp_path)
    assert [t.to_pydatetime() for t in df["hour_utc"]] == [datetime(2024, 1, 31, 23), datetime(2024, 2, 1, 0)]
    assert tr.read_cold(8, "pm25", datetime(2024, 1, 1), datetime(2024, 2, 1), table=tmp_path).empty


def test_loader_keeps_only_hot_months_of_the_tiered_collection(tmp_path, monkeypatch):
    from src.serving import load_mongo as lm
    for y, m in [(2024, 11), (2025, 1), (2025, 11), (2025, 12)]:
        d = tmp_path / "station_hourly" / f"year={y}" / f"month={m}"
        d.mkdir(parents=True)
        pq.write_table(pa.table({"is_vn": [True, False]}), d / "p.parquet")
    monkeypatch.setattr(lm, "GOLD", tmp_path)
    monkeypatch.setattr(lm, "HOT_MONTHS", 12)
    keys = lambda name, cold: [k for k, _ in lm.loaded_months(name, cold)]  # noqa: E731
    assert keys("station_hourly_global", False) == ["2025-01", "2025-11", "2025-12"]
    assert keys("station_hourly_global", True) == ["2024-11", "2025-01", "2025-11", "2025-12"]
    assert keys("station_hourly", False) == ["2024-11", "2025-01", "2025-11", "2025-12"]
    assert lm.expected_rows("station_hourly_global") == 6
    assert lm.expected_rows("station_hourly_global", include_cold=True) == 8
