"""Run R13 screening against an already reconciled v1.2 snapshot."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
import pyarrow.parquet as pq
from src.bench.r13_months import screen


def run(lake, dest, years=None, reverse=False):
    if lake.resolve() in [dest.resolve(), *dest.resolve().parents]:
        raise ValueError("Separate destination required")
    dest.mkdir(parents=True, exist_ok=True)
    source = lake / "near_silver_compact"
    for folder in sorted(source.glob("year=*/month=*"), reverse=reverse):
        if years and int(folder.parent.name[5:]) not in years:
            continue
        month = f"{folder.parent.name[5:]}-{int(folder.name[6:]):02}"
        if (dest / month / "screen.json").exists():
            continue
        published = lake / "silver/measurements" / folder.relative_to(source)
        rows = sum(pq.ParquetFile(p).metadata.num_rows for p in published.glob("part*.parquet"))
        if not rows:
            raise ValueError(f"No baseline for {month}")
        # Publish a complete month atomically even if forward and reverse
        # workers reach the same month at once.
        with TemporaryDirectory(dir=dest, prefix=".stage-") as tmp:
            staging = Path(tmp)
            screen(lake, staging, month, expected_keys=rows)
            try:
                (staging / month).rename(dest / month)
            except OSError:
                existing = dest / month / "screen.json"
                if not existing.is_file() or existing.read_bytes() != (staging / month / "screen.json").read_bytes():
                    raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lake", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("--years", nargs="+", type=int)
    parser.add_argument("--reverse", action="store_true")
    args = parser.parse_args()
    run(args.lake, args.dest, args.years, args.reverse)
