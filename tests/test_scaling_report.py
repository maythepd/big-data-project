"""#12 benchmark summary (src/bench/scaling_report.py): event logs, perf-test output, fits."""

import json

from src.bench import scaling_report as sr


def test_busy_cores_from_task_time_over_wall_time(tmp_path):
    events = [{"Event": "SparkListenerApplicationStart", "Timestamp": 0},
              {"Event": "SparkListenerTaskEnd", "Task Metrics": {
                  "Executor Run Time": 30_000, "Executor CPU Time": 15 * 10**9,
                  "Shuffle Write Metrics": {"Shuffle Bytes Written": 2**20},
                  "Shuffle Read Metrics": {"Remote Bytes Read": 0, "Local Bytes Read": 2**20}}},
              {"Event": "SparkListenerTaskEnd", "Task Metrics": {"Executor Run Time": 10_000, "Executor CPU Time": 5 * 10**9}},
              {"Event": "SparkListenerApplicationEnd", "Timestamp": 20_000}]
    f = tmp_path / "app-1"
    f.write_text("\n".join(json.dumps(e) for e in events))
    t = sr.task_totals(f)
    assert t["wall_seconds"] == 20 and t["task_seconds"] == 40 and t["busy_cores"] == 2.0
    assert t["cpu_cores"] == 1.0 and t["cpu_share_of_task_time"] == 0.5
    assert t["shuffle_write_mb"] == 1 and t["shuffle_read_mb"] == 1


def test_run_config_from_the_run_id():
    assert sr.run_config("gold_scaling_2026_10_c6_3g_repeat") == (6, "3g", True)
    assert sr.run_config("gold_scaling_2026_10_c2_3g") == (2, "3g", False)
    assert sr.run_config("other") == (None, None, False)


def test_linear_fit_and_slow_months(tmp_path):
    log = tmp_path / "job_log.csv"
    rows = {"2025-01": (10_000_000, 60), "2025-02": (20_000_000, 110), "2025-03": (30_000_000, 160),
            "2025-04": (20_000_000, 900)}      # a month slowed by a laptop sleep
    log.write_text("\n".join(f'{m},{{"rows": {r}, "seconds": {s}}}' for m, (r, s) in rows.items()))
    s = sr.size_scaling(log)
    assert s["slow_months"] == ["2025-04"] and s["kept"] == 3
    assert s["seconds_fixed"] == 10.0 and s["seconds_per_million_rows"] == 5.0 and s["r2"] == 1.0


def test_parse_kafka_perf_test_output():
    producer = ("500000 records sent, 99000.1 records/sec (28.32 MB/sec), 350.2 ms avg latency, 900.0 ms max latency.\n"
                "2000000 records sent, 120481.9 records/sec (34.47 MB/sec), 410.55 ms avg latency, 1201.00 ms max "
                "latency, 380 ms 50th, 800 ms 95th, 1000 ms 99th, 1150 ms 99.9th.\n")
    p = sr.parse_producer_perf(producer)
    assert p["records"] == 2_000_000 and p["records_per_second"] == 120481.9 and p["latency_p99_ms"] == 1000
    consumer = ("start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, "
                "rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec\n"
                "2026-12-02 10:00:00:000, 2026-12-02 10:00:05:000, 572.2, 114.4, 2000000, 400000.0, 300, 4700, 121.7, 425531.9\n")
    c = sr.parse_consumer_perf(consumer)
    assert c == {"mb": 572.2, "mb_per_second": 114.4, "records": 2_000_000, "records_per_second": 400000.0}
    assert sr.parse_producer_perf("nothing") is None and sr.parse_consumer_perf("") is None
