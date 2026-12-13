"""Check direct AQI removals for the November 2026 snapshot, including neighboring windows."""
import argparse
import json
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
import yaml


def read(lake, table, site, months, columns):
    frames = []
    for month in months:
        folder = lake / "gold" / table / f"year={month.year}/month={month.month}"
        data = ds.dataset(folder, format="parquet")
        frames.append(data.scanner(columns=columns, filter=ds.field("location_id") == site,
                                   use_threads=False, fragment_readahead=1, batch_readahead=1)
                      .to_table().to_pandas())
    return pd.concat(frames, ignore_index=True)


def trace(lake, root):
    rules = yaml.safe_load((Path(__file__).resolve().parents[2] / "config/gold_rules_v1.yaml").read_text())
    matched = ds.dataset(root / "keys/matched_keys", format="parquet").to_table().to_pandas()
    matched = matched[matched.eligible].copy()
    matched["hour"] = matched.datetime_utc.dt.floor("h")
    targeted = matched[matched.parameter.isin(rules["aqi_parameters"])]
    events = []
    for (site, hour), group in targeted.groupby(["location_id", "hour"]):
        # Include context for 24-hour averages and local reporting days.
        months = pd.period_range((hour - pd.Timedelta(days=2)).to_period("M"),
                                 (hour + pd.Timedelta(days=2)).to_period("M"), freq="M")
        hours = read(lake, "station_hourly", site, months,
                     ["hour_utc", "parameter", "n_readings", "location_name", "is_vn"])
        inputs = hours[hours.parameter.isin(rules["aqi_parameters"])]
        # This direct-removal inference is only valid for isolated hours.
        # Stop if any remaining input might change a rolling index.
        if not inputs.hour_utc.eq(hour).all() or not inputs.n_readings.eq(1).all() or (
                sorted(inputs.parameter) != sorted(group.parameter)):
            raise ValueError(f"Recompute non-isolated AQI windows for {site} {hour}")
        hourly = read(lake, "station_hourly_aqi", site, months,
                      ["hour_utc", "aqi_us", "aqi_vn", "aqi_us_main"])
        daily = read(lake, "station_daily_aqi", site, months, ["local_date", "aqi_us", "aqi_vn"])
        days = read(lake, "station_daily", site, months, ["local_date", "parameter", "hours", "day_valid"])
        days = days[days.parameter.isin(rules["aqi_parameters"])]
        assert len(hourly) == len(daily) == 1 and hourly.hour_utc.iloc[0] == hour
        assert days.hours.eq(1).all() and not days.day_valid.any()
        assert sorted(days.parameter) == sorted(group.parameter)
        assert daily[["aqi_us", "aqi_vn"]].isna().all().all() and hourly.aqi_vn.isna().all()
        events.append(dict(site=int(site), name=hours.location_name.iloc[0], is_vn=bool(hours.is_vn.any()),
                           utc=hour.isoformat()+"Z", inputs=sorted(group.parameter),
                           previous_us=int(hourly.aqi_us.iloc[0]), main=hourly.aqi_us_main.iloc[0],
                           previous_vn=None, local_date=str(daily.local_date.iloc[0]),
                           previous_daily_us=None, previous_daily_vn=None))
    assert sum(len(e["inputs"]) for e in events) == len(targeted)
    return events


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    parser.add_argument("audit_root", type=Path)
    args = parser.parse_args()
    if args.lake.resolve() in [args.audit_root.resolve(), *args.audit_root.resolve().parents]:
        raise ValueError("Separate destination required")
    events = trace(args.lake, args.audit_root)
    (args.audit_root / "aqi.json").write_text(json.dumps(events, indent=2) + "\n")
    print(events)
