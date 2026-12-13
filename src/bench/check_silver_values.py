"""Check published Silver without loading it into Spark or changing any partitions."""
import argparse
import json
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq


def audit(root):
    files = sorted(root.glob("year=*/month=*/*.parquet"))
    if not files:
        raise FileNotFoundError(f"No monthly Parquet under {root}")
    result = dict(files=len(files), rows=0, nulls=0, nonfinite=0,
                  valid_missing_or_nonfinite=0, examples=[])
    for path in files:
        for batch in pq.ParquetFile(path).iter_batches(262144, columns=["value", "dq_status"]):
            v, status = batch.columns
            bad = pc.invert(pc.fill_null(pc.is_finite(v), False))
            count = pc.sum(bad).as_py() or 0
            result["rows"] += len(v)
            result["nulls"] += v.null_count
            result["nonfinite"] += count - v.null_count
            if count:
                valid_bad = pc.sum(pc.equal(pc.filter(status, bad), "valid")).as_py() or 0
                result["valid_missing_or_nonfinite"] += valid_bad
                if valid_bad and len(result["examples"]) < 5:
                    result["examples"].append(str(path.relative_to(root)))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("measurements", type=Path)
    stats = audit(parser.parse_args().measurements)
    print(json.dumps(stats, indent=2))
    if stats["valid_missing_or_nonfinite"]:
        raise SystemExit(1)
