"""Sensitivity of a historical-median diagnostic on paired PM2.5 windows."""
import argparse
from collections import Counter
import json
from pathlib import Path
from statistics import median

from src.bench.stability_audit import observe


def fold_change(values, multiplier):
    """Hold out the most recent six hours. Alter only that segment."""
    if len(values) != 25 or min(values) <= 0 or multiplier <= 0:
        raise ValueError("Need 25 positive readings and a positive multiplier")
    prior = median(values[:-6])
    recent = median(values[-6:]) * multiplier
    return max(recent / prior, prior / recent)


def measure(windows):
    result = Counter()
    for values in windows:
        result["windows"] += 1
        for name, scale in [("control", 1), ("bias", 1.6), ("scale_down", .001)]:
            factor = fold_change(values, scale)
            for threshold in (1.5, 2, 10, 100):
                result[f"{name}_ge_{threshold}"] += factor >= threshold
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("sample", type=Path)
    args = parser.parse_args()
    results = {name: measure([r[1] for r in window] for _, window, _ in observe(args.sample / (name+".parquet")))
               for name in ("2025-01", "2026-10")}
    print(json.dumps(results, indent=2, sort_keys=True))
