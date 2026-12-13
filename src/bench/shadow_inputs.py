"""Extract the full early partitions and complete impacted sensor histories for the RC2 shadow."""
import csv
import json
from pathlib import Path
import os
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def month_shift(key, shift):
    y, m = map(int, key.split("-"))
    year, i = divmod(y*12+m-1+shift, 12)
    return f"{year:04d}-{i+1:02d}"


def extract(source, dest, ids, full):
    count = total = 0
    with pq.ParquetFile(source, pre_buffer=False) as pf:
        writer = None
        try:
            for batch in pf.iter_batches(32768, use_threads=False):
                total += len(batch)
                chunk = batch if full else batch.filter(pc.is_in(batch.column("sensors_id"), value_set=ids))
                if not len(chunk):
                    continue
                if writer is None:
                    writer = pq.ParquetWriter(dest, chunk.schema, compression="zstd", use_deprecated_int96_timestamps=True)
                writer.write_batch(chunk)
                count += len(chunk)
        finally:
            if writer is not None:
                writer.close()
    return total, count


def prepare(lake, root, history):
    if lake.resolve() in [root.resolve(), *root.resolve().parents]:
        raise ValueError("Need separate output")
    with open("docs/silver-history-months.csv") as f:
        records = {r["month"]: r for r in csv.DictReader(f)}
    affected = {k for k, v in records.items() if int(v["conflicts"])}
    # R14 outputs may change on either side. Read a second neighbour as context.
    months = {month_shift(k, n) for k in affected for n in range(-2, 3)} & records.keys()
    sensors = set()
    for file in (history/"keys/matched_keys").rglob("*.parquet"):
        with pq.ParquetFile(file) as pf:
            sensors.update(pf.read(columns=["sensors_id"]).column(0).to_pylist())
    if len(sensors) != 29 or len(affected) != 57:
        raise ValueError("Historical snapshot changed")
    ids = pa.array(sorted(map(str, sensors)))
    raw = root/"raw"
    raw.mkdir(parents=True, exist_ok=True)
    for month in sorted(months) + ["repair"]:
        if month == "repair":
            folder = "_null_ts"
        else:
            y, m = map(int, month.split("-"))
            folder = f"year={y}/month={m}"
        target = raw/month
        mark = root/(month+".json")
        if mark.exists():
            continue
        target.mkdir(exist_ok=True)
        full = month < "2016-03"
        rows = kept = 0
        for i, path in enumerate(sorted((lake/"near_silver_compact"/folder).glob("*.parquet"))):
            a, b = extract(path, target/f"part-{i}.parquet", ids, full)
            rows += a
            kept += b
        if rows != (1091225 if month == "repair" else int(records[month]["raw"])):
            raise ValueError(month)
        mark.write_text(json.dumps(dict(rows=rows, kept=kept, full=full, affected=month in affected)))
        print(month, rows, kept, flush=True)


if __name__ == "__main__":
    prepare(Path("../openaq_lake"), Path(os.environ["LAKE_DIR"])/"scope", Path("../full-r13-r15"))
