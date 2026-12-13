"""Cross-check and export aggregate counts, without copying row-level data."""
import argparse
import csv
from collections import Counter
import json
from pathlib import Path

import pyarrow.dataset as ds


def read(path):
    return json.loads(path.read_text())


def summarize(root):
    baseline = read(root / "baseline.json")
    r15 = read(root / "numeric/impact.json")
    r13 = read(root / "keys/impact.json")
    totals = r13["totals"]
    assert baseline.keys() == r13["months"].keys() and len(baseline) == r15["months"]
    assert sum(baseline.values()) == totals["raw"]
    assert sum(baseline.values()) + totals["repaired_inputs"] + r15["all_published_quarantine"] == r15["inputs"]
    assert totals["raw_keys"] + totals["repaired_keys"] == totals["published_keys"]
    assert totals["raw_repeated_keys"] + totals["repaired_repeats"] == totals["repeated_keys"]
    by_parameter = Counter()
    affected = []
    for month, row in r13["months"].items():
        assert baseline[month] == row["raw"] == read(root / "numeric" / month / "counts.json")["rows"]
        assert sum(row["parameters"].values()) == row["conflicts"]
        if row["conflicts"]:
            affected.append(month)
            by_parameter.update(row["parameters"])
    if affected:
        keys = ds.dataset(root / "keys/matched_keys", format="parquet").to_table().to_pandas()
        assert not keys.duplicated(["sensors_id", "datetime_utc"]).any()
        assert len(keys) == totals["conflicts"]
        assert keys.eligible.sum() == totals["gold_eligible"]
        assert keys.dup_count.sum() == totals["candidates"]
        assert Counter(keys.parameter) == by_parameter
        sites, sensors = int(keys.location_id.nunique()), int(keys.sensors_id.nunique())
    else:
        sites = sensors = 0
    result = dict(months=len(baseline), first=min(baseline), last=max(baseline), r15=r15,
                  r13=dict(**totals, affected_months=affected, locations=sites, sensors=sensors,
                           by_parameter=by_parameter))
    (root / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    with (root / "months.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=["month", *totals, "parameters"], lineterminator="\n")
        writer.writeheader()
        for month, row in sorted(r13["months"].items()):
            writer.writerow(dict(row, month=month, parameters=json.dumps(row["parameters"], sort_keys=True)))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit_root", type=Path)
    print(json.dumps(summarize(parser.parse_args().audit_root), indent=2))
