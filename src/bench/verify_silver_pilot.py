"""Compare isolated v1.3 outputs with published Parquet, without writing either lake."""
import argparse
from collections import Counter
import json
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pyarrow.dataset as ds
import pyarrow.compute as pc
import pyarrow.parquet as pq
from bson import BSON
from src.serving.load_mongo import SPECS, to_documents
from src.serving import load_dashboard_summaries as summaries


def read(root, layer, site, columns=None):
    month = "year=2013/month=5" if site == 61494 else "year=2026/month=10"
    pieces = []
    for path in sorted((root / layer / month).glob("*.parquet")):
        with pq.ParquetFile(path) as file:
            for batch in file.iter_batches(65536, columns=columns, use_threads=False):
                subset = batch.filter(pc.equal(batch.column("location_id"), site))
                if len(subset):
                    pieces.append(subset.to_pandas())
    if not pieces:
        if not list((root / layer / month).glob("*.parquet")):
            raise ValueError(f"Missing {layer} for {month}")
        return pd.DataFrame()
    return pd.concat(pieces, ignore_index=True)


def serving(pilot):
    counts = {}
    for name, spec in SPECS.items():
        if name == "station_hourly_global":
            continue
        dataset = ds.dataset(pilot / "gold" / spec["table"] / "year=2026/month=10", format="parquet")
        count = 0
        for batch in dataset.to_batches(filter=spec["where"]()):
            for doc in to_documents(batch, spec):
                assert BSON(BSON.encode(doc)).decode() == doc and doc["meta"]["location_id"] == 4946812
                count += 1
        assert count == dataset.count_rows() > 0
        counts[name] = count
    return counts


def dashboard(pilot):
    """Build dashboard documents in memory with the isolated run IDs."""
    runs = dict(silver_validation="silver_v1_3_01_validation", gold_hourly=["hourly13"],
                gold_aqi_daily=["aqi13"], gold_validation=["verify13"], mongo_load=["unused"])
    with patch.object(summaries, "REPORTS", pilot / "reports"), patch.object(summaries, "RUNS", runs):
        stages = summaries.pipeline_runs(None)
        monthly = summaries.pipeline_monthly()
        status = summaries.parameter_status()
    assert len(stages) == 4 and all(stage["ok"] for stage in stages)
    assert stages[0]["stage"] == "Silver v1.3" and stages[0]["numbers"]["duplicate_conflict"] == 20
    assert sum(row["rows"] for row in status) == 41220
    assert monthly[0]["invalid"] == 20 and monthly[0]["station_hours"] == 0
    assert monthly[1]["station_hours"] == 3490 and monthly[1]["station_daily_aqi"] == 31
    for document in stages + monthly + status:
        BSON.encode(document)
    return {"stages": len(stages), "months": len(monthly), "status_groups": len(status)}


def verify(source, pilot):
    raw = ds.dataset(pilot / "near_silver_compact/year=2013/month=5", format="parquet")
    evidence = ds.dataset(pilot / "silver/conflicts/job=2013-05", format="parquet")
    fields = ["location_id", "sensors_id", "datetime", "parameter", "units",
              "lat_num", "lon_num", "source_block"]
    def counts(dataset, value):
        return Counter(tuple(row.values()) for row in dataset.to_table(columns=fields+[value]).to_pylist())
    assert counts(raw, "value") == counts(evidence, "value_raw")
    boston = read(pilot, "silver/measurements", 61494)
    assert len(boston) == 20 and (boston.dq_status == "invalid").all() and boston.value.isna().all()
    assert all("duplicate_conflict" in flags for flags in boston.dq_flags)
    assert boston.dup_count.sum() == evidence.count_rows() == 971
    before, after = [len(read(root, "gold/station_hourly", 61494)) for root in (source, pilot)]
    assert before == 20 and after == 0
    result = {"boston": {"raw_candidates_matched": evidence.count_rows(), "invalid_keys": len(boston),
                         "hourly_before": before, "hourly_after": after}, "hanoi": {}}
    for layer, keys in [
        ("silver/measurements", ["datetime_utc", "sensors_id"]),
        ("gold/station_hourly", ["hour_utc", "parameter"]),
        ("gold/station_hourly_aqi", ["hour_utc"]),
        ("gold/station_daily", ["local_date", "parameter"]),
        ("gold/station_daily_aqi", ["local_date"]),
    ]:
        new = read(pilot, layer, 4946812)
        columns = sorted(set(new) - {"rules_version", "build_run_id", "gold_version"})
        old = read(source, layer, 4946812, columns)
        def ordered(frame):
            data = frame[columns].copy()
            if "dq_flags" in data:
                data["dq_flags"] = data.dq_flags.map(tuple)
            return data.set_index(keys, verify_integrity=True).sort_index()
        left, right = map(ordered, (old, new))
        assert len(right) > 0
        pd.testing.assert_index_equal(left.index, right.index)
        pd.testing.assert_frame_equal(left, right, rtol=1e-12, atol=1e-12)
        result["hanoi"][layer] = {"matched": len(right)}
        if "origin" in new:
            result["hanoi"][layer]["origins"] = new.origin.value_counts().to_dict()
    result["bson_roundtrip"] = serving(pilot)
    result["dashboard"] = dashboard(pilot)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("pilot", type=Path)
    args = parser.parse_args()
    print(json.dumps(verify(args.source, args.pilot), indent=2))
