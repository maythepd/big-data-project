"""Upper bound for R13 review on published Silver. Does not classify ties."""
import argparse
from collections import Counter
import json
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq


def scan(lake):
    months = Counter()
    rows = candidates = files = 0
    for path in sorted((lake / "silver/measurements").glob("year=*/month=*/*.parquet")):
        with pq.ParquetFile(path) as file:
            files += 1
            rows += file.metadata.num_rows
            idx = file.schema.names.index("dup_count")
            for index in range(file.num_row_groups):
                stats = file.metadata.row_group(index).column(idx).statistics
                if stats and stats.has_min_max and stats.max <= 1:
                    continue
                counts = file.read_row_group(index, columns=["dup_count"]).column(0)
                repeats = pc.filter(counts, pc.greater(counts, 1))
                if len(repeats):
                    months[str(path.parent.relative_to(lake / "silver/measurements"))] += len(repeats)
                    candidates += pc.sum(repeats).as_py()
    if not files:
        raise ValueError("Missing Silver")
    return dict(files=files, rows=rows, duplicate_keys=sum(months.values()), candidates=candidates,
                affected_months=len(months), largest_months=months.most_common(5))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    print(json.dumps(scan(parser.parse_args().lake), indent=2))
