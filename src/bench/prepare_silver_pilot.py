"""Prepare an isolated, small replay. Never write to the source lake."""
import argparse
from pathlib import Path
import shutil

import pyarrow.dataset as ds
import pyarrow.compute as pc
import pyarrow.parquet as pq


def select_rows(path, condition):
    data = ds.dataset(path, format="parquet")
    return data.scanner(filter=condition, batch_size=65536, batch_readahead=1,
                        fragment_readahead=1, use_threads=False).to_table()


def prepare(source, pilot):
    source, pilot = source.resolve(), pilot.resolve()
    if source == pilot or source in pilot.parents:
        raise ValueError("Use a separate pilot lake")
    pilot.mkdir(parents=True, exist_ok=False)
    for dim in ("dim_location", "dim_sensor_unit"):
        shutil.copytree(source / "silver" / dim, pilot / "silver" / dim)
    # Keep the source priority and rolling windows identical to the published station.
    xref = Path("gold/dim_station_xref.parquet")
    (pilot / "gold").mkdir()
    sites = pq.read_table(source / xref, filters=[("location_id", "=", 4946812)])
    pq.write_table(sites, pilot / xref)
    sources = Path("silver/sources/year=2026/month=10")
    (pilot / sources).mkdir(parents=True)
    extra = select_rows(source / sources, ds.field("source_station_id").isin(sites["source_station_id"].to_pylist()))
    pq.write_table(extra, pilot / sources / "pilot.parquet", use_deprecated_int96_timestamps=True)
    for m in (9, 11):
        folder = Path(f"gold/station_hourly/year=2026/month={m}")
        (pilot / folder).mkdir(parents=True)
        hours = select_rows(source / folder, ds.field("location_id") == 4946812)
        days = pc.day(hours["hour_utc"])
        hours = hours.filter(pc.greater_equal(days, 29) if m == 9 else pc.equal(days, 1))
        pq.write_table(hours, pilot / folder / "context.parquet", use_deprecated_int96_timestamps=True)
    for month, site in [("year=2013/month=5", "61494"), ("year=2026/month=10", "4946812")]:
        folder = Path("near_silver_compact") / month
        target = pilot / folder
        target.mkdir(parents=True)
        table = select_rows(source / folder, ds.field("location_id") == site)
        if not len(table):
            raise ValueError(f"No data for {site}")
        pq.write_table(table, target / "pilot.parquet", compression="zstd", use_deprecated_int96_timestamps=True)
        print(month, site, len(table), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("pilot", type=Path)
    args = parser.parse_args()
    prepare(args.source, args.pilot)
