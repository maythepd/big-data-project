"""Stream published Silver in bounded record batches, never prefetch a whole partition."""
import argparse
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def sample(lake, output):
    if lake.resolve() in [output.resolve(), *output.resolve().parents]:
        raise ValueError("Separate output required")
    output.mkdir(exist_ok=True, parents=True)
    for year, month in [(2025, 1), (2026, 10)]:
        dest = output / f"{year}-{month:02}.parquet"
        directory = lake / "silver/measurements" / f"year={year}/month={month}"
        paths = sorted(directory.glob("*.parquet"))
        rows = kept = 0
        with pq.ParquetFile(paths[0]) as first:
            schema = first.schema_arrow
        with pq.ParquetWriter(dest, schema, compression="zstd", use_deprecated_int96_timestamps=True) as writer:
            for path in paths:
                with pq.ParquetFile(path, pre_buffer=False) as pf:
                    for b in pf.iter_batches(32768, use_threads=False):
                        rows += len(b)
                        ids = b.column("sensors_id").to_numpy().astype(np.uint64)
                        mask = (ids * np.uint64(11400714819323198485) % 257) == 42
                        if mask.any():
                            selected = b.filter(pa.array(mask))
                            writer.write_batch(selected)
                            kept += len(selected)
        assert kept and pq.ParquetFile(dest).metadata.num_rows == kept
        print(dest.name, rows, kept, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    sample(args.lake, args.output)
