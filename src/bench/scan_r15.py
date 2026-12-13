"""Stream raw text and numeric columns. Replay suspicious rows with Spark separately."""
from concurrent.futures import ProcessPoolExecutor
import argparse
import json
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# A conservative subset of the Spark grammar. Replay anything else, including
# whitespace and extreme magnitudes that might overflow during conversion.
SIMPLE = r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$"


def scan(item):
    folder, out = item
    name = "_null_ts" if folder.name == "_null_ts" else f"{folder.parent.name[5:]}-{int(folder.name[6:]):02}"
    dest = out / name
    if (dest / "counts.json").exists():
        return
    dest.mkdir()
    rows = flagged = 0
    for i, path in enumerate(sorted(folder.glob("*.parquet"))):
        with pq.ParquetFile(path) as pf:
            offset = 0
            for j in range(pf.num_row_groups):
                masks = []
                for b in pf.iter_batches(131072, row_groups=[j], columns=["value", "value_num"], use_threads=False):
                    raw, val = b.column("value"), b.column("value_num")
                    ok = pc.and_(pc.match_substring_regex(raw, SIMPLE), pc.less(pc.abs(val), 1e290))
                    masks.append(pc.invert(pc.fill_null(ok, False)))
                    rows += len(b)
                if any(pc.any(m).as_py() for m in masks):
                    for k, b in enumerate(pf.iter_batches(131072, row_groups=[j], use_threads=False)):
                        assert len(b) == len(masks[k])
                        bad = b.filter(masks[k])
                        if len(bad):
                            flagged += len(bad)
                            pq.write_table(pa.Table.from_batches([bad]), dest / f"{i}-{j}-{k}.parquet",
                                           use_deprecated_int96_timestamps=True)
                offset += sum(map(len, masks))
            assert offset == pf.metadata.num_rows
    info = dict(rows=rows, review=flagged)
    (dest / "counts.json").write_text(json.dumps(info))
    print(name, info, flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("lake", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--workers", type=int, default=2)
    args = p.parse_args()
    if args.lake.resolve() in [args.out.resolve(), *args.out.resolve().parents]:
        raise ValueError("Use a new directory outside the lake")
    args.out.mkdir(parents=True, exist_ok=True)
    src = args.lake / "near_silver_compact"
    folders = [src / "_null_ts", *sorted(src.glob("year=*/month=*"), reverse=True)]
    with ProcessPoolExecutor(args.workers) as pool:
        list(pool.map(scan, [(folder, args.out) for folder in folders]))
