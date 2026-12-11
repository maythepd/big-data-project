"""Hourly series of one station from the hot tier (MongoDB) or the cold tier (Gold Parquet).

hourly_series(location_id, parameter, start, end) splits [start, end) at the first hot month and
reads each part where it lives; the result says which tier served it and how long it took.
"""
from datetime import datetime, timedelta
from pathlib import Path
import sys
import time

import pandas as pd
import pyarrow.dataset as ds

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.serving.mongo_tiers import COLLECTION, HOT_MONTHS, TABLE, gold_months, hot_from, month_start, split_range  # noqa: E402

COLUMNS = ["hour_utc", "value_mean", "origin"]


def months_between(start, end):
    """(year, month) of every month that [start, end) touches."""
    out, y, m = [], start.year, start.month
    while datetime(y, m, 1) < end:
        out.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def read_cold(location_id, parameter, start, end, table=TABLE):
    """Gold Parquet: only the month folders in range (partition pruning), then a row filter."""
    files = [str(f) for y, m in months_between(start, end)
             for f in sorted((table / f"year={y}" / f"month={m}").glob("*.parquet"))]
    if not files:
        return pd.DataFrame(columns=COLUMNS)
    f = ((ds.field("location_id") == location_id) & (ds.field("parameter") == parameter)
         & (ds.field("hour_utc") >= pd.Timestamp(start)) & (ds.field("hour_utc") < pd.Timestamp(end)))
    t = ds.dataset(files, format="parquet").to_table(columns=COLUMNS, filter=f)
    return t.to_pandas()


def read_hot(location_id, parameter, start, end, db=None):
    if db is None:
        from src.serving.mongo_tiers import db as connect
        db = connect()
    rows = db[COLLECTION].find({"meta.location_id": location_id, "meta.parameter": parameter,
                                "hour_utc": {"$gte": start, "$lt": end}},
                               {"_id": 0, "hour_utc": 1, "value_mean": 1, "origin": 1})
    return pd.DataFrame(list(rows), columns=COLUMNS)


def hourly_series(location_id, parameter, start, end, hot_start=None, cold=read_cold, hot=read_hot):
    """-> (DataFrame hour_utc, value_mean, origin, tier; [{tier, rows, ms}])."""
    if hot_start is None:
        hot_start = month_start(hot_from(gold_months()[-1], HOT_MONTHS))
    parts, info = [], []
    for tier, rng, reader in zip(("cold", "hot"), split_range(start, end, hot_start), (cold, hot)):
        if rng is None:
            continue
        t0 = time.time()
        df = reader(location_id, parameter, *rng).assign(tier=tier)
        info.append({"tier": tier, "rows": len(df), "ms": round((time.time() - t0) * 1000)})
        parts.append(df)
    out = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=COLUMNS + ["tier"])
    return out.sort_values("hour_utc").reset_index(drop=True), info


def around(day, days=3):
    """[day - days, day + days + 1) as naive UTC datetimes."""
    d0 = pd.Timestamp(day).to_pydatetime().replace(hour=0, minute=0)
    return d0 - timedelta(days=days), d0 + timedelta(days=days + 1)
