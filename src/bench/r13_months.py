"""Screen entire UTC partitions for possible equal-priority R13 conflicts."""
import argparse
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def screen(lake, dest, month, expected_keys=None):
    year, m = map(int, month.split("-"))
    folder = f"year={year}/month={m}"
    files = sorted((lake / "near_silver_compact" / folder).glob("*.parquet"))
    n = sum(pq.ParquetFile(p).metadata.num_rows for p in files)
    if not n:
        raise ValueError(month)
    if expected_keys == n:
        out = dest / month
        out.mkdir()
        info = dict(raw=n, raw_keys=n, raw_repeated_keys=0, screened_rows=0)
        (out / "screen.json").write_text(json.dumps(info))
        return
    keys = np.empty(n, dtype=np.int64)
    blocks = np.empty(n, dtype=np.int32)
    start = np.datetime64(month, "s").astype(np.int64)
    seen = {}
    pos = 0
    for path in files:
        with pq.ParquetFile(path, read_dictionary=["sensors_id", "source_block"]) as pf:
            for b in pf.iter_batches(262144, columns=["sensors_id", "datetime_ts", "source_block"]):
                sensor = b.column("sensors_id")
                sid = pc.take(pc.cast(sensor.dictionary, pa.int64()), sensor.indices)
                ts = b.column("datetime_ts")
                if sid.null_count or ts.null_count or pc.min(sid).as_py() < 0 or pc.max(sid).as_py() >= 2**41:
                    raise ValueError("Invalid key")
                sec = pc.cast(ts, pa.timestamp("s")).cast(pa.int64()).to_numpy() - start
                if sec.min() < 0 or sec.max() >= 2**22:
                    raise ValueError("Timestamp outside packing range")
                section = slice(pos, pos + len(b))
                keys[section] = (sid.to_numpy() << 22) | sec
                codes = b.column("source_block")
                ids = np.array([seen.setdefault(s, len(seen)) for s in codes.dictionary.to_pylist()], dtype=np.int32)
                blocks[section] = ids[codes.indices.fill_null(0).to_numpy()] if len(ids) else -1
                if codes.null_count:
                    blocks[section][codes.is_null().to_numpy(zero_copy_only=False)] = -1
                pos += len(b)
    assert pos == n
    # Adjacent runs suffice if their count matches the published distinct-key
    # count. Otherwise sort the entire month across files before comparing pairs.
    same = keys[1:] == keys[:-1]
    order = None
    if expected_keys is None or n - int(same.sum()) != expected_keys:
        order = keys.argsort(kind="stable")
        ordered = keys[order]
        same = ordered[1:] == ordered[:-1]
        del ordered
    del keys
    extra = int(same.sum())
    groups = extra - int((same[:-1] & same[1:]).sum())
    # Pairs from different blocks cannot tie. Retain entire larger groups
    # even if their same-block observations are non-adjacent in file order.
    labels = blocks if order is None else blocks[order]
    pairs = same & (labels[1:] == labels[:-1])
    pairs[1:] |= same[1:] & same[:-1]
    pairs[:-1] |= same[1:] & same[:-1]
    matched = np.zeros(n, dtype=bool)
    if order is None:
        matched[:-1] |= pairs
        matched[1:] |= pairs
    else:
        matched[order[:-1][pairs]] = True
        matched[order[1:][pairs]] = True
    retained = int(matched.sum())
    del order, same, labels, blocks, pairs
    out = dest / month
    out.mkdir()
    info = dict(raw=n, raw_keys=n-extra, raw_repeated_keys=groups, screened_rows=retained)
    print(month, info, flush=True)
    pos = 0
    if retained:
        for i, path in enumerate(files):
            with pq.ParquetFile(path) as pf:
                for j in range(pf.num_row_groups):
                    count = pf.metadata.row_group(j).num_rows
                    limit = pos + count
                    if matched[pos:limit].any():
                        for k, b in enumerate(pf.iter_batches(131072, row_groups=[j])):
                            mask = matched[pos:pos+len(b)]
                            if mask.any():
                                pq.write_table(pa.Table.from_batches([b.filter(pa.array(mask))]),
                                               out / f"{i}-{j}-{k}.parquet", use_deprecated_int96_timestamps=True)
                            pos += len(b)
                        assert pos == limit
                    pos = limit
        assert sum(pq.ParquetFile(p).metadata.num_rows for p in out.glob("*.parquet")) == retained
    (out / "screen.json").write_text(json.dumps(info))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("months", nargs="+")
    args = parser.parse_args()
    if args.lake.resolve() in [args.dest.resolve(), *args.dest.resolve().parents]:
        raise ValueError("Separate destination required")
    args.dest.mkdir(parents=True, exist_ok=True)
    for key in args.months:
        screen(args.lake, args.dest, key)
