"""Late-arriving data (gói D): S3 archive listing compared with an earlier one, Bronze versions kept
on re-download, and the S3 part of Near-Silver rebuilt without touching the block files.
No Spark and no network: S3 is a stub, the lake is tmp_path."""

from concurrent.futures import ThreadPoolExecutor
import gzip
import threading

import pandas as pd
import pyarrow.parquet as pq
import pytest

from src.batch import fetch_recent_archive as fra
from src.batch import list_archive_changes as lac

KEY = "records/csv.gz/locationid={loc}/year=2026/month={m:02d}/location-{loc}-2026{m:02d}{d:02d}.csv.gz"
HEADER = "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"


def key(loc, m, d):
    return KEY.format(loc=loc, m=m, d=d)


def frame(rows, with_meta=True):
    df = pd.DataFrame(rows, columns=["key", "size", "last_modified"] if with_meta else ["key", "size"])
    if with_meta:
        df["etag"] = "x"
        df["last_modified"] = pd.to_datetime(df["last_modified"], utc=True)
    return lac.with_key_parts(df)


def test_statuses_against_previous_listing():
    prev = frame([(key(1, 10, 1), 100), (key(1, 10, 2), 100), (key(2, 10, 2), 50)], with_meta=False)
    now = frame([(key(1, 10, 1), 100, "2026-10-05T05:00:00Z"),      # unchanged
                 (key(1, 10, 2), 180, "2026-11-20T05:00:00Z"),      # rewritten with more rows
                 (key(3, 10, 1), 70, "2026-11-20T05:00:00Z"),       # appeared after the listing
                 (key(1, 10, 9), 90, "2026-10-13T05:00:00Z")])      # after the previous range
    m = lac.compare(now, prev, prev_end=pd.Timestamp("2026-10-02").date()).set_index("key")
    assert m.loc[key(1, 10, 1), "status"] == "unchanged"
    assert m.loc[key(1, 10, 2), "status"] == "changed"
    assert m.loc[key(3, 10, 1), "status"] == "late_new"
    assert m.loc[key(1, 10, 9), "status"] == "new_day"
    assert m.loc[key(2, 10, 2), "status"] == "gone"


def test_lateness_is_hours_after_the_end_of_the_utc_day():
    now = frame([(key(1, 10, 1), 1, "2026-10-05T05:00:00Z")])
    assert lac.lateness(now).iloc[0] == pytest.approx(3 * 24 + 5)


def test_summary_counts_and_months():
    prev = frame([(key(1, 10, 31), 100)], with_meta=False)
    now = frame([(key(1, 10, 31), 150, "2026-11-10T05:00:00Z"), (key(1, 11, 1), 80, "2026-11-04T05:00:00Z")])
    m = lac.compare(now, prev, prev_end=pd.Timestamp("2026-10-31").date())
    s = lac.lateness_summary(m, pd.Timestamp("2026-11-05T00:00:00Z"))
    assert s["status_counts"]["changed"] == 1 and s["status_counts"]["new_day"] == 1
    assert s["by_month"]["2026-10"]["bytes_added"] == 50
    assert s["changed_written_before_previous_listing"] == 0
    assert s["share_final_after_days"]["7"] == 0.5


class StubS3:
    def __init__(self, files):
        self.files = files

    def download_file(self, bucket, k, dest):
        with open(dest, "wb") as fh:
            fh.write(self.files[k])


def csv_gz(rows):
    return gzip.compress((HEADER + "".join(rows)).encode())


def reading(sensor, ts, value):
    return f"7,{sensor},Hanoi,{ts},21.0,105.8,pm25,µg/m³,{value}\n"


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setattr(fra, "LAKE", tmp_path)
    monkeypatch.setattr(fra, "BRONZE", tmp_path / "bronze" / "openaq_archive")
    monkeypatch.setattr(fra, "BRONZE_VERSIONS", tmp_path / "bronze" / "openaq_archive_versions")
    monkeypatch.setattr(fra, "COMPACT", tmp_path / "near_silver_compact")
    monkeypatch.setattr(fra, "ProcessPoolExecutor", ThreadPoolExecutor)   # patched globals stay visible
    return tmp_path


def test_redownload_keeps_the_replaced_bronze_version(lake):
    k = key(7, 10, 31)
    old, new = csv_gz([reading(1, "2026-10-31T10:00:00+07:00", 20)]), \
        csv_gz([reading(1, "2026-10-31T10:00:00+07:00", 25), reading(1, "2026-10-31T11:00:00+07:00", 30)])
    assert fra.download_one(StubS3({k: old}), k, len(old), "run_a") == "downloaded"
    assert fra.download_one(StubS3({k: old}), k, len(old), "run_b") == "skipped"
    assert fra.download_one(StubS3({k: new}), k, len(new), "run_b") == "replaced"
    assert fra.bronze_path(k).read_bytes() == new
    kept = fra.BRONZE_VERSIONS / "run_b" / fra.bronze_path(k).relative_to(fra.BRONZE)
    assert kept.read_bytes() == old



def test_download_step_keeps_a_bounded_number_of_files_in_flight(tmp_path, monkeypatch):
    rows = [(key(loc, 11, 1), 10) for loc in range(1000)]
    (tmp_path / "manifest.csv").write_text("key,size\n" + "".join(f"{k},{s}\n" for k, s in rows))
    pending, peak, lock = [0], [0], threading.Lock()

    def fake_download(client, k, size, run_id):
        with lock:
            pending[0] -= 1
        return "failed" if k.endswith("location-13-20261101.csv.gz") else "downloaded"

    real_submit = ThreadPoolExecutor.submit

    def counting_submit(self, fn, *a):
        with lock:
            pending[0] += 1
            peak[0] = max(peak[0], pending[0])
        return real_submit(self, fn, *a)

    monkeypatch.setattr(fra, "s3_client", lambda: None)
    monkeypatch.setattr(fra, "download_one", fake_download)
    monkeypatch.setattr(ThreadPoolExecutor, "submit", counting_submit)
    out = fra.step_download(tmp_path, "run_a", workers=2)
    assert (out["downloaded"], out["failed"]) == (999, 1)
    assert (tmp_path / "download_failed.txt").read_text() == key(13, 11, 1)
    assert peak[0] <= 2 * 64                                      # never the whole manifest at once


def test_convert_replaces_old_s3_files_and_keeps_block_files(lake):
    k = key(7, 11, 1)
    data = csv_gz([reading(1, "2026-11-01T06:00:00+07:00", 20),      # 2026-10-31 23:00 UTC
                   reading(1, "2026-11-01T08:00:00+07:00", 22)])     # 2026-11-01 01:00 UTC
    fra.bronze_path(k).parent.mkdir(parents=True)
    fra.bronze_path(k).write_bytes(data)
    oct_dir, nov_dir = fra.COMPACT / "year=2026" / "month=10", fra.COMPACT / "year=2026" / "month=11"
    for d in (oct_dir, nov_dir):
        d.mkdir(parents=True)
        (d / "s3recent-run_a-00000.parquet").write_bytes(b"old")
    (oct_dir / "part-00000-block.parquet").write_bytes(b"block")
    manifest = lake / "manifest.csv"
    manifest.write_text(f"key,size\n{k},{len(data)}\n")
    report = lake / "reports" / "run_b"
    report.mkdir(parents=True)

    out = fra.step_convert(report, "run_b", 1, manifest, ["run_a"])

    assert out["rows_by_partition"] == {"year=2026/month=10": 1, "year=2026/month=11": 1}
    assert out["replaced_files_by_partition"] == {"year=2026/month=10": 1, "year=2026/month=11": 1}
    assert not list(fra.COMPACT.rglob("s3recent-run_a-*"))
    assert (oct_dir / "part-00000-block.parquet").read_bytes() == b"block"
    assert pq.read_table(nov_dir / "s3recent-run_b-00000.parquet")["value_num"].to_pylist() == [22.0]


# -- lake_versions -------------------------------------------------------------------------------
import pyarrow as pa  # noqa: E402

from src.batch.lake_versions import Versions  # noqa: E402


def write_month(folder, values, name):
    """A builder's publish: old files deleted, new ones renamed in (never rewritten in place)."""
    folder.mkdir(parents=True, exist_ok=True)
    for f in folder.glob("*.parquet"):
        f.unlink()
    pq.write_table(pa.table({"value": values, "dq_status": ["valid"] * len(values)}), folder / name)


def test_snapshot_build_restore(tmp_path):
    v = Versions(tmp_path)
    folder = v.month_dir("gold_hourly", "2026-10")
    write_month(folder, [1.0, 2.0], "part-a.parquet")
    base = v.snapshot("gold_hourly", "2026-10", run_id="gold_v1_1_02")
    assert (base["version"], base["action"], base["rows"]) == (1, "baseline", 2)
    kept = tmp_path / "_versions" / base["snapshot"] / "part-a.parquet"
    assert kept.stat().st_ino == (folder / "part-a.parquet").stat().st_ino       # hardlink, no copy

    write_month(folder, [1.0, 2.0, 3.0], "part-b.parquet")
    new = v.record("gold_hourly", "2026-10", "late_run", upstream={"silver": 2})
    assert (new["version"], new["parent"], new["rows"], new["upstream"]) == (2, 1, 3, {"silver": 2})
    assert kept.exists()                                                        # old version survived
    assert v.record("gold_hourly", "2026-10", "late_run")["version"] == 2       # nothing changed

    back = v.restore("gold_hourly", "2026-10", 1)
    assert (back["version"], back["action"], back["rows"]) == (3, "restore", 2)
    assert sorted(f.name for f in folder.iterdir()) == ["part-a.parquet"]
    assert v.history("gold_hourly", "2026-10")[1]["snapshot"] is not None       # v2 kept before restore
    assert v.diff("gold_hourly", "2026-10", 1, 2, by="dq_status")["rows_change"] == 1


def test_untracked_change_becomes_a_version(tmp_path):
    v = Versions(tmp_path)
    folder = v.month_dir("silver", "2026-10")
    write_month(folder, [1.0], "a.parquet")
    v.snapshot("silver", "2026-10")
    write_month(folder, [5.0], "b.parquet")                                     # changed outside the log
    assert v.snapshot("silver", "2026-10")["action"] == "untracked"


def test_rollback_run_and_prune(tmp_path):
    v = Versions(tmp_path)
    for layer in ("silver", "gold_hourly"):
        folder = v.month_dir(layer, "2026-10")
        for i in range(4):
            v.snapshot(layer, "2026-10")
            write_month(folder, [float(i)] * (i + 1), f"p{i}.parquet")
            v.record(layer, "2026-10", f"run_{i}")
    plan = v.rollback_run("run_3")
    assert plan == [("silver", "2026-10", 4), ("gold_hourly", "2026-10", 4)]
    v.rollback_run("run_3", apply=True)
    assert v.current("silver", "2026-10")["rows"] == 3
    drop = v.prune(keep=2)
    assert drop and all((tmp_path / "_versions" / rel).exists() for _, _, rel in drop)   # dry run
    v.prune(keep=2, apply=True)
    assert not any((tmp_path / "_versions" / rel).exists() for _, _, rel in drop)


def test_rollback_of_a_month_that_did_not_exist(tmp_path):
    v = Versions(tmp_path)
    v.snapshot("gold_hourly", "2026-12")                                        # nothing there yet
    write_month(v.month_dir("gold_hourly", "2026-12"), [1.0], "a.parquet")
    v.record("gold_hourly", "2026-12", "late_run")
    v.rollback_run("late_run", apply=True)
    assert v.current("gold_hourly", "2026-12")["rows"] == 0
    assert not list(v.month_dir("gold_hourly", "2026-12").iterdir())


# -- find_changed_months -------------------------------------------------------------------------
from datetime import datetime, timezone  # noqa: E402

from src.batch import find_changed_months as fcm  # noqa: E402

SILVER_RULES = {"soft_outliers": {"context_hours": 168}}
GOLD_RULES = {"sources": {"openweather_max_gap_hours": 6}}


def lake_months(tmp_path, layer_dir, months):
    for k in months:
        y, m = k.split("-")
        d = tmp_path / layer_dir / f"year={y}" / f"month={int(m)}"
        d.mkdir(parents=True)
        (d / "x.parquet").write_bytes(b"")


def utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


def test_a_late_file_mid_month_touches_only_its_month(tmp_path):
    for layer in ("near_silver_compact", "silver/measurements", "gold/station_hourly"):
        lake_months(tmp_path, layer, ["2026-08", "2026-09", "2026-10"])
    layers, _ = fcm.plan_layers([(utc(2026, 9, 14), utc(2026, 9, 17))], tmp_path, SILVER_RULES, GOLD_RULES)
    assert layers["silver_build"] == layers["r14"] == layers["gold_hourly"] == ["2026-09"]
    assert layers["aqi_daily"] == layers["mongo"] == ["2026-09"]


def test_a_late_file_at_month_end_reaches_the_next_month_through_r14(tmp_path):
    for layer in ("near_silver_compact", "silver/measurements", "gold/station_hourly"):
        lake_months(tmp_path, layer, ["2026-08", "2026-09", "2026-10"])
    layers, _ = fcm.plan_layers([(utc(2026, 9, 28), utc(2026, 10, 1))], tmp_path, SILVER_RULES, GOLD_RULES)
    assert layers["silver_build"] == ["2026-09"]
    assert layers["r14"] == layers["gold_hourly"] == ["2026-09", "2026-10"]       # 168 h into October
    assert "2026-08" not in layers["mongo"]


def test_archive_intervals_from_changes(tmp_path):
    p = tmp_path / "changes.csv"
    p.write_text("key,status,file_date\na,late_new,2026-11-03\nb,changed,2026-11-04\nc,new_day,2026-11-20\n")
    intervals, counts = fcm.archive_intervals(p)          # no Bronze files: every file widened by its day
    assert intervals == [(utc(2026, 11, 2), utc(2026, 11, 6)), (utc(2026, 11, 19), utc(2026, 11, 22))]
    assert counts["2026-11"] == {"changed": 1, "late_new": 1, "new_day": 1}


# -- rebuild_late_months -------------------------------------------------------------------------
import argparse  # noqa: E402
import json  # noqa: E402

from src.batch import rebuild_late_months as rlm  # noqa: E402


def test_trial_rebuild_seeds_only_months_outside_the_plan(tmp_path, monkeypatch):
    monkeypatch.setattr(rlm, "LAKE", tmp_path)
    plan = {"layers": {"silver_build": ["2026-09", "2026-10", "2026-11"], "r14": [], "gold_hourly": [],
                       "aqi_daily": [], "mongo": []}}
    (tmp_path / "reports" / "late").mkdir(parents=True)
    (tmp_path / "reports" / "late" / "plan.json").write_text(json.dumps(plan))
    base = tmp_path / "reports" / rlm.BASE_SILVER_RUN / "done"
    base.mkdir(parents=True)
    for k in ["2026-08", "2026-09", "2026-10", "2026-11", "null_ts"]:
        (base / k).write_text("{}")
    calls = []

    def fake_call(self, step, cmd):
        calls.append(cmd)
        run = cmd[cmd.index("--run-id") + 1]
        (tmp_path / "reports" / run / "run.json").write_text(json.dumps({"status": "complete"}))
    monkeypatch.setattr(rlm.Rebuild, "call", fake_call)
    args = argparse.Namespace(run_id="late", archive_manifest="m.csv", replace_runs=[], only=["silver", "mongo"],
                              months=["2026-10"], with_null_ts=False)
    with pytest.raises(ValueError, match="v1.3 baseline"):
        rlm.Rebuild(args).go()
    (tmp_path / "silver").mkdir()
    (tmp_path / "silver" / "_rules.json").write_text(json.dumps({"version": "v1.3"}))
    with pytest.raises(ValueError, match="v1.3 baseline"):
        rlm.Rebuild(args).go()
    import hashlib
    (tmp_path / "silver" / "_rules.json").write_text(json.dumps(
        {"version": "v1.3", "sha256": hashlib.sha256(rlm.DEFAULT_RULES.read_bytes()).hexdigest()}))
    rlm.Rebuild(args).go()

    seeded = sorted(f.name for f in (tmp_path / "reports" / "late_silver" / "done").iterdir())
    assert seeded == ["2026-08", "null_ts"]                 # planned months are never marked done
    assert calls[0][calls[0].index("--months") + 1:] == ["2026-10"]
    assert len(calls) == 1                                  # mongo is skipped in a trial
    assert (tmp_path / "reports" / "late" / "steps_trial" / "silver.json").exists()
    assert not (tmp_path / "reports" / "late" / "steps" / "silver.json").exists()


def test_late_files_give_the_span_of_their_own_rows(lake, tmp_path):
    k = key(9, 10, 1)
    data = csv_gz([reading(1, "2026-10-01T08:00:00+07:00", 20), reading(1, "2026-10-01T20:00:00+07:00", 21)])
    fra.bronze_path(k).parent.mkdir(parents=True)
    fra.bronze_path(k).write_bytes(data)
    p = tmp_path / "changes.csv"
    p.write_text(f"key,status,file_date\n{k},late_new,2026-10-01\n")
    intervals, _ = fcm.archive_intervals(p)
    assert intervals == [(utc(2026, 10, 1, 1), utc(2026, 10, 1, 14))]    # not 30/09: September stays out


def test_near_silver_step_versions_every_month_the_convert_rewrites(tmp_path, monkeypatch):
    # the plan rebuilds October only, but the convert rewrites the S3 files of every month
    monkeypatch.setattr(rlm, "LAKE", tmp_path)
    plan = {"layers": {"silver_build": ["2026-10"], "r14": [], "gold_hourly": [], "aqi_daily": [], "mongo": []}}
    (tmp_path / "reports" / "late").mkdir(parents=True)
    (tmp_path / "reports" / "late" / "plan.json").write_text(json.dumps(plan))
    import pyarrow as pa

    def put(path, x):
        pq.write_table(pa.table({"x": [x]}), path)
    ns = tmp_path / "near_silver_compact" / "year=2026"
    for m in (8, 9, 10):
        (ns / f"month={m}").mkdir(parents=True)
        put(ns / f"month={m}" / "part-00000-block.parquet", 0)
    for m in (9, 10):
        put(ns / f"month={m}" / f"s3recent-{rlm.BASE_ARCHIVE_RUN}-00000.parquet", 1)

    def fake_convert(self, step, cmd):
        run = cmd[cmd.index("--run-id") + 1]
        for m in (9, 10, 11):
            d = ns / f"month={m}"
            d.mkdir(exist_ok=True)
            for f in d.glob("s3recent-*"):
                f.unlink()
            put(d / f"s3recent-{run}-00000.parquet", 2)
        (tmp_path / "reports" / run).mkdir(parents=True)
        (tmp_path / "reports" / run / "run.json").write_text(json.dumps({"status": "complete"}))
    monkeypatch.setattr(rlm.Rebuild, "call", fake_convert)
    args = argparse.Namespace(run_id="late", archive_manifest="m.csv", replace_runs=[], only=["near_silver"],
                              months=None, with_null_ts=False)
    rlm.Rebuild(args).go()
    v = rlm.Versions(tmp_path)
    assert {r["month"] for r in v.history("near_silver")} == {"2026-09", "2026-10", "2026-11"}   # not August
    assert sorted((m, p) for _, m, p in v.rollback_run("late_archive")) == [("2026-09", 1), ("2026-10", 1)]
    v.rollback_run("late_archive", apply=True)
    assert [f.name for f in sorted((ns / "month=9").iterdir())] == \
        ["part-00000-block.parquet", f"s3recent-{rlm.BASE_ARCHIVE_RUN}-00000.parquet"]


def test_keep_built_months_skips_only_the_month_local_silver_step(tmp_path, monkeypatch):
    import pyarrow as pa
    monkeypatch.setattr(rlm, "LAKE", tmp_path)
    plan = {"layers": {"silver_build": ["2026-10", "2026-11"], "r14": ["2026-09", "2026-10", "2026-11"],
                       "gold_hourly": ["2026-10"], "aqi_daily": ["2026-10"], "mongo": ["2026-10"]}}
    (tmp_path / "reports" / "late").mkdir(parents=True)
    (tmp_path / "reports" / "late" / "plan.json").write_text(json.dumps(plan))
    v = rlm.Versions(tmp_path)

    def build(layer, x, run):
        d = v.month_dir(layer, "2026-10")
        d.mkdir(parents=True, exist_ok=True)
        for f in d.glob("*.parquet"):
            f.unlink()
        pq.write_table(pa.table({"x": [x]}), d / f"part-{x}.parquet")
        return v.record(layer, "2026-10", run)
    for layer in ("silver", "silver_quarantine", "silver_conflicts"):
        build(layer, 0, "baseline")
        build(layer, 1, "late_silver")
    build("silver", 2, "late_r14")                                   # the trial's R14 on top

    def rebuild(keep):
        return rlm.Rebuild(argparse.Namespace(run_id="late", archive_manifest="m.csv", replace_runs=[], only=None,
                                              months=None, with_null_ts=False, keep_built_months=keep))
    r = rebuild(["2026-10"])
    assert r.layers["silver_build"] == ["2026-11"]
    assert r.layers["r14"] == ["2026-09", "2026-10", "2026-11"]     # R14/Gold/AQI read the neighbours: rebuilt
    assert r.layers["gold_hourly"] == r.layers["aqi_daily"] == ["2026-10"]
    build("silver", 3, "someone_else")                              # Silver changed after the trial
    with pytest.raises(SystemExit):
        rebuild(["2026-10"])


def test_trial_and_full_runs_never_share_the_cross_month_job_ids(tmp_path, monkeypatch):
    # the jobs resume from per-month done markers: a shared id made the full run skip the trial's month
    monkeypatch.setattr(rlm, "LAKE", tmp_path)
    (tmp_path / "reports" / "late").mkdir(parents=True)
    (tmp_path / "reports" / "late" / "plan.json").write_text(json.dumps(
        {"layers": {k: ["2026-10"] for k in ("silver_build", "r14", "gold_hourly", "aqi_daily", "mongo")}}))

    def rebuild(months):
        return rlm.Rebuild(argparse.Namespace(run_id="late", archive_manifest="m.csv", replace_runs=[], only=None,
                                              months=months, with_null_ts=False, keep_built_months=[]))
    trial, full = rebuild(["2026-10"]), rebuild(None)
    for step in ("r14", "gold", "aqi"):
        assert trial.sub(step) != full.sub(step)
    for step in ("near_silver", "silver"):                         # month-local: shared on purpose
        assert trial.sub(step) == full.sub(step)


def test_silver_check_runs_through_spark_submit(tmp_path, monkeypatch):
    # validate_silver imports pyspark; the conda python has none, so the full run stopped here (30/11)
    monkeypatch.setattr(rlm, "LAKE", tmp_path)
    (tmp_path / "reports" / "late").mkdir(parents=True)
    (tmp_path / "reports" / "late" / "plan.json").write_text(json.dumps(
        {"layers": {k: ["2026-10"] for k in ("silver_build", "r14", "gold_hourly", "aqi_daily", "mongo")}}))
    (tmp_path / "reports" / "late_silver_validation").mkdir(parents=True)
    (tmp_path / "reports" / "late_silver_validation" / "validation.json").write_text(
        json.dumps({"checks": {"key_unique": {"ok": True}}}))
    r = rlm.Rebuild(argparse.Namespace(run_id="late", archive_manifest="m.csv", replace_runs=[], only=None,
                                       months=None, with_null_ts=False, keep_built_months=[]))
    calls = []
    monkeypatch.setattr(r, "call", lambda step, cmd: calls.append(cmd))
    r.silver_check()
    assert calls[0][0].endswith("spark-submit") and calls[0][-3].endswith("validate_silver.py")
