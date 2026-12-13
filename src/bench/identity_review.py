"""Read only dictionary-encoded key columns of the historical Near-Silver snapshot."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re

import pyarrow.compute as pc
import pyarrow.parquet as pq


def classify(raw):
    text = raw.strip(" ")
    if not re.fullmatch(r"[+-]?[0-9]+", text):
        return "fractional" if re.fullmatch(r"[+-]?[0-9]+[.][0-9]*", text) else "malformed"
    if len(text.lstrip("+-0")) > 19:
        return "overflow"
    value = int(text.lstrip("+-0") or "0") * (-1 if text.startswith("-") else 1)
    if not -(2**63) <= value < 2**63:
        return "overflow"
    return "canonical" if raw == str(value) else "normalized"


def scan(folder):
    total = Counter()
    keys = ["sensors_id", "location_id"]
    files = sorted(folder.glob("*.parquet"))
    if not files:
        raise ValueError(f"Missing input in {folder}")
    for path in files:
        previous = {}
        with pq.ParquetFile(path, read_dictionary=keys, pre_buffer=False) as pf:
            for batch in pf.iter_batches(131072, columns=keys, use_threads=False):
                total["rows"] += len(batch)
                for key in keys:
                    col = batch.column(key)
                    total[key+"_null"] += col.null_count
                    dictionary = col.dictionary
                    if key not in previous or not dictionary.equals(previous[key][0]):
                        errors = {idx: status for idx, raw in enumerate(dictionary.to_pylist())
                                  if (status := classify(raw)) != "canonical"}
                        previous[key] = (dictionary, errors)
                    errors = previous[key][1]
                    if errors:
                        for item in pc.value_counts(col.indices).to_pylist():
                            status = errors.get(item["values"])
                            if status:
                                total[key+"_"+status] += item["counts"]
    return total


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("lake", type=Path)
    root = parser.parse_args().lake / "near_silver_compact"
    output = {}
    for directory in [root / "_null_ts", *sorted(root.glob("year=*/month=*"))]:
        output[str(directory.relative_to(root))] = scan(directory)
    print(json.dumps(output, indent=2, sort_keys=True))
