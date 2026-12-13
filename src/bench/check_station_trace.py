"""Independent PM2.5 check for station 4946812, October 2026. No Spark or database required."""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq


def station(lake, table, time, fields, wide=False):
    chunks = []
    columns = ["location_id", time] + fields.split()
    if not wide:
        columns.append("parameter")
    for path in sorted((lake / table / "year=2026/month=10").glob("*.parquet")):
        target = "4946812" if table == "near_silver_compact" else 4946812
        for b in pq.ParquetFile(path).iter_batches(200000, columns=columns):
            b = b.filter(pc.equal(b.column("location_id"), target))
            if len(b) and not wide:
                b = b.filter(pc.equal(b.column("parameter"), "pm25"))
            if len(b):
                chunks.append(b.to_pandas())
    if not chunks:
        raise ValueError(f"No matching station in {table}")
    df = pd.concat(chunks).set_index(time).sort_index()
    df.index = pd.to_datetime(df.index)
    assert df.index.is_unique, table
    return df


def nowcast(x):
    # x is oldest first and includes a slot for every elapsed hour.
    v = x[::-1]
    if np.isfinite(v[:3]).sum() < 2:
        return np.nan
    weight = max(np.nanmin(v)/np.nanmax(v), .5) if np.nanmax(v) > 0 else 1.
    ok = np.isfinite(v)
    return np.average(v[ok], weights=(weight**np.arange(len(v)))[ok])


def check(lake):
    near = station(lake, "near_silver_compact", "datetime_ts", "sensors_id value_num units")
    s = station(lake, "silver/measurements", "datetime_utc", "sensors_id value unit dq_status utc_offset_min")
    h = station(lake, "gold/station_hourly", "hour_utc", "value_mean n_readings origin")
    a = station(lake, "gold/station_hourly_aqi", "hour_utc",
                "pm25_1h pm25_nowcast aqi_vn_pm25 aqi_us_pm25 aqi_vn aqi_us aqi_vn_main aqi_us_main", True)
    d = station(lake, "gold/station_daily", "local_date", "hours value_mean day_valid")
    assert near.index.equals(s.index) and near.value_num.eq(s.value).all()
    assert near.units.eq(s.unit).all() and near.sensors_id.astype(int).eq(s.sensors_id).all()
    assert s.sensors_id.nunique() == 1 and s.dq_status.eq("valid").all() and s.utc_offset_min.eq(420).all()
    assert h.origin.eq("batch").all()
    grouped = s.value.resample("h").agg(["count", "mean"]).dropna()
    assert grouped.index.equals(h.index) and grouped["count"].eq(h.n_readings).all()
    diff = float((grouped["mean"] - h.value_mean).abs().max())
    assert diff <= 5.00001e-7
    assert h.index.equals(a.pm25_1h.dropna().index) and h.value_mean.eq(a.loc[h.index, "pm25_1h"]).all()

    # Only check complete context within the October UTC partition.
    grid = h.value_mean.reindex(pd.date_range("2026-10-01", periods=744, freq="h"))
    expected = grid.rolling(12, min_periods=1).apply(nowcast, raw=True)
    idx = h.index[h.index >= grid.index[11]]
    test = expected.loc[idx]
    actual = a.loc[idx, "pm25_nowcast"]
    np.testing.assert_allclose(test, actual, rtol=0, atol=1e-10, equal_nan=True)
    # Label 00:00 local belongs to the previous day. Skip Oct 1, which needs Sep data.
    days = h.value_mean.groupby((h.index + pd.Timedelta(hours=6)).normalize()).agg(["count", "mean"])
    days = days.loc["2026-10-02":"2026-10-31"]
    stored = d.loc["2026-10-02":"2026-10-31"]
    assert days.index.equals(stored.index) and days["count"].eq(stored.hours).all()
    assert stored.day_valid.eq(days["count"] >= 18).all()
    np.testing.assert_allclose(days["mean"], stored.value_mean, rtol=0, atol=1e-10)

    sample = a.loc["2026-10-01 11:00:00"]
    concentration = expected.loc["2026-10-01 11:00:00"]
    assert 9.1 <= concentration <= 25
    vn = round(2*concentration)
    us = round(51 + (np.floor(10*concentration)/10 - 9.1)*49/(35.4-9.1))
    assert (vn, us) == (sample.aqi_vn_pm25, sample.aqi_us_pm25)
    assert (sample.aqi_vn, sample.aqi_vn_main, sample.aqi_us, sample.aqi_us_main) == (39, "pm10", 69, "pm25")
    return dict(station=4946812, month="2026-10", observations=len(s), hours=len(h),
                max_hourly_error=diff, checked_nowcast_slots=len(idx), nowcasts=int(actual.count()),
                max_nowcast_error=float((test-actual).abs().max()), checked_days=len(days),
                valid_days=int(stored.day_valid.sum()), sample_utc="2026-10-01T11:00:00Z",
                sample=sample.to_dict())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    print(json.dumps(check(parser.parse_args().lake), indent=2))
