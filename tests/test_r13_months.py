from datetime import datetime
import json

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from src.bench.r13_months import screen


def test_keep_only_possible_ties_across_files_and_row_groups(tmp_path):
    lake = tmp_path / "lake"
    folder = lake / "near_silver_compact/year=2022/month=12"
    folder.mkdir(parents=True)
    dest = tmp_path / "audit"
    dest.mkdir()
    for file, pairs in enumerate([
        [("1", "a"), ("2", "a"), ("3", "b"), ("4", "c"), ("5", None), ("6", "z")],
        [("2", "b"), ("003", "b"), ("4", "a"), ("4", "c"), ("5", None), ("6", "a"), ("6", "b")],
    ]):
        pq.write_table(pa.table({"sensors_id": [s for s, _ in pairs],
                                 "datetime_ts": [datetime(2022, 12, 1)] * len(pairs),
                                 "source_block": [b for _, b in pairs]}),
                       folder / f"{file}.parquet", row_group_size=2)
    screen(lake, dest, "2022-12")
    out = dest / "2022-12"
    assert json.loads((out / "screen.json").read_text()) == {
        "raw": 13, "raw_keys": 6, "raw_repeated_keys": 5, "screened_rows": 10}
    data = ds.dataset([str(p) for p in out.glob("*.parquet")], format="parquet").to_table()
    assert sorted(map(int, data["sensors_id"].to_pylist())) == [3, 3, 4, 4, 4, 5, 5, 6, 6, 6]


def test_adjacent_screen_matches_full_sort(tmp_path):
    lake = tmp_path / "lake"
    folder = lake / "near_silver_compact/year=2022/month=12"
    folder.mkdir(parents=True)
    for i, sensors in enumerate([["1", "1", "2", "3"], ["3", "3", "4", "4"]]):
        pq.write_table(pa.table({"sensors_id": sensors,
                                 "datetime_ts": [datetime(2022, 12, 1)] * len(sensors),
                                 "source_block": ["a", "b", "a", "a"]}), folder / f"{i}.parquet")
    for name, count in (("sorted", None), ("fast", 4)):
        dest = tmp_path / name
        dest.mkdir()
        screen(lake, dest, "2022-12", expected_keys=count)
    assert (tmp_path / "sorted/2022-12/screen.json").read_text() == (
        tmp_path / "fast/2022-12/screen.json").read_text()


def test_r15_prefilter(tmp_path):
    from src.bench.scan_r15 import scan
    folder = tmp_path / "year=2023/month=10"
    folder.mkdir(parents=True)
    raw = [None, "", "  ", "NaN", "Infinity", "1e300", "12,5", "0", "-1.2e-4", "+.5", "23."]
    val = [None, None, None, float("nan"), float("inf"), 1e300, None, 0., -.00012, .5, 23.]
    pq.write_table(pa.table({"value": raw, "value_num": val}), folder / "in.parquet", row_group_size=3)
    scan((folder, tmp_path))
    dest = tmp_path / "2023-10"
    assert json.loads((dest / "counts.json").read_text()) == {"rows": 11, "review": 7}
    assert ds.dataset([str(p) for p in sorted(dest.glob("*.parquet"))],
                      format="parquet").to_table()["value"].to_pylist() == raw[:7]


def test_two_workers_can_finish_same_month(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from src.bench.screen_history import run
    lake, dest = tmp_path / "lake", tmp_path / "out"
    for layer, n in (("near_silver_compact", 2), ("silver/measurements", 1)):
        folder = lake / layer / "year=2021/month=3"
        folder.mkdir(parents=True)
        pq.write_table(pa.table({"sensors_id": ["1"] * n, "source_block": ["a"] * n,
                                 "datetime_ts": [datetime(2021, 3, 1)] * n}), folder / "part-0.parquet")
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda reverse: run(lake, dest, reverse=reverse), [False, True]))
    assert json.loads((dest / "2021-03/screen.json").read_text())["screened_rows"] == 2
    assert len(list((dest / "2021-03").glob("*.parquet"))) == 1
