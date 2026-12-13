"""Validate assumptions of the historical shortcut before interpreting any R13 results."""
import argparse
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def check(lake):
    root = lake / "near_silver_compact"
    results = {}
    for folder in sorted(root.glob("year=*/month=*")):
        month = f"{folder.parent.name[5:]}-{int(folder.name[6:]):02}"
        raw = represented = 0
        for file in folder.glob("*.parquet"):
            with pq.ParquetFile(file, read_dictionary=["sensors_id"]) as pf:
                last = None
                for batch in pf.iter_batches(524288, columns=["sensors_id"], use_threads=False):
                    col = batch.column(0)
                    if col.null_count:
                        raise ValueError(f"Missing sensor IDs in {month}")
                    # Some files use different dictionaries per row group.
                    dictionary = col.dictionary
                    if last is None or not last.equals(dictionary):
                        if not pc.cast(pc.cast(dictionary, pa.int64()), pa.string()).equals(dictionary):
                            raise ValueError(f"Noncanonical sensor IDs in {month}")
                        last = dictionary
                    raw += len(batch)
        silver = lake / "silver/measurements" / folder.relative_to(root)
        for file in silver.glob("part*.parquet"):
            with pq.ParquetFile(file) as pf:
                for b in pf.iter_batches(524288, columns=["dup_count"], use_threads=False):
                    counts = b.column(0)
                    if counts.null_count or pc.min(counts).as_py() < 1:
                        raise ValueError(f"Invalid multiplicity in {file}")
                    represented += pc.sum(counts).as_py()
        if raw != represented:
            raise ValueError(f"Monthly reconciliation failed for {month}: {raw} vs {represented}")
        results[month] = raw
        print(month, raw, flush=True)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    if args.lake.resolve() in args.report.resolve().parents:
        raise ValueError("Separate output required")
    report = check(args.lake)
    args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
