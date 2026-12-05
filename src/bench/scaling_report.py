"""One summary of the #12 benchmarks: Gold by cores and memory, Gold time by month size, Kafka partitions.

    python src/bench/scaling_report.py   -> LAKE/reports/scaling_bench/summary.json

Inputs (all under LAKE): reports/gold_scaling_*/job_log.csv with event logs in
_bench/spark-events/<run>/; reports/gold_v1_1_02/job_log.csv (every month at 6 cores);
reports/kafka_perf/*.txt (kafka-producer/consumer-perf-test output); reports/kafka_read_*/kafka_read.json.
"""
import json
from pathlib import Path
import re
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.chaos.spark_events import summarize  # noqa: E402
from src.common.config import LAKE  # noqa: E402

REPORTS = LAKE / "reports"
EVENTS = LAKE / "_bench" / "spark-events"
GOLD_MONTH = "2026-10"


def task_totals(path):
    """Wall time and summed task time of one event log -> how many cores were busy on average."""
    start = end = None
    run_ms = cpu_ns = shuffle_write = shuffle_read = 0
    with Path(path).open(encoding="utf-8") as fh:
        for line in fh:
            e = json.loads(line)
            kind = e.get("Event")
            if kind == "SparkListenerApplicationStart":
                start = e["Timestamp"]
            elif kind == "SparkListenerApplicationEnd":
                end = e["Timestamp"]
            elif kind == "SparkListenerTaskEnd":
                m = e.get("Task Metrics") or {}
                run_ms += m.get("Executor Run Time", 0)
                cpu_ns += m.get("Executor CPU Time", 0)
                shuffle_write += (m.get("Shuffle Write Metrics") or {}).get("Shuffle Bytes Written", 0)
                r = m.get("Shuffle Read Metrics") or {}
                shuffle_read += r.get("Remote Bytes Read", 0) + r.get("Local Bytes Read", 0)
    wall = (end - start) / 1000 if start is not None and end is not None else None
    return {"wall_seconds": wall, "task_seconds": round(run_ms / 1000, 1), "cpu_seconds": round(cpu_ns / 1e9, 1),
            "busy_cores": round(run_ms / 1000 / wall, 2) if wall else None,
            "cpu_cores": round(cpu_ns / 1e9 / wall, 2) if wall else None,
            "cpu_share_of_task_time": round(cpu_ns / 1e6 / run_ms, 3) if run_ms else None,
            "shuffle_write_mb": round(shuffle_write / 2**20), "shuffle_read_mb": round(shuffle_read / 2**20)}


def run_config(run_id):
    """gold_scaling_2026_10_c6_3g_repeat -> (6, '3g', True)."""
    m = re.search(r"_c(\d+)_(\d+g)(_repeat)?$", run_id)
    return (int(m.group(1)), m.group(2), bool(m.group(3))) if m else (None, None, False)


def month_line(job_log, month):
    lines = [ln for ln in Path(job_log).read_text(encoding="utf-8").splitlines() if ln.startswith(month + ",")]
    return json.loads(lines[-1].split(",", 1)[1]) if lines else None


def gold_runs(reports=REPORTS, events=EVENTS):
    rows = []
    for d in sorted(reports.glob("gold_scaling_*")):
        stats = month_line(d / "job_log.csv", GOLD_MONTH) if (d / "job_log.csv").exists() else None
        cores, mem, repeat = run_config(d.name)
        row = {"run": d.name, "cores": cores, "driver_memory": mem, "repeat": repeat,
               "finished": stats is not None,
               "seconds": stats and stats["seconds"], "seconds_sensor_hour": stats and stats["seconds_sensor_hour"],
               "station_hours": stats and stats["station_hours"]}
        logs = [f for f in sorted((events / d.name).glob("*")) if f.is_file()] if (events / d.name).exists() else []
        if logs:
            s = summarize(logs[-1])
            row.update({k: s[k] for k in ("status", "failed_tasks", "failure_reasons", "spill_memory_mb",
                                          "spill_disk_mb", "gc_share", "peak_exec_mem_mb_max")})
            row.update(task_totals(logs[-1]))
        rows.append(row)
    base = next((r["seconds"] for r in rows if r["cores"] == 2 and r["driver_memory"] == "3g" and r["finished"]), None)
    for r in rows:
        if base and r["finished"]:
            r["speedup_vs_2_cores"] = round(base / r["seconds"], 2)
            r["efficiency"] = round(base / r["seconds"] / (r["cores"] / 2), 2)
    return rows


def linear_fit(xs, ys):
    """Least squares y = a + b x, with R²."""
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
    a = my - b * mx
    ss_res = sum((y - a - b * x) ** 2 for x, y in zip(xs, ys))
    ss_tot = sum((y - my) ** 2 for y in ys)
    return {"intercept": a, "slope": b, "r2": 1 - ss_res / ss_tot if ss_tot else 1.0}


def size_scaling(job_log=REPORTS / "gold_v1_1_02" / "job_log.csv", outlier_factor=2.0):
    """Gold seconds against Silver rows per month. Months far above the fit (sleep, swap) are listed apart."""
    pts = []
    for ln in Path(job_log).read_text(encoding="utf-8").splitlines():
        month, js = ln.split(",", 1)
        s = json.loads(js)
        pts.append((month, s["rows"], s["seconds"]))
    fit = linear_fit([p[1] for p in pts], [p[2] for p in pts])
    slow = [p for p in pts if p[2] > outlier_factor * (fit["intercept"] + fit["slope"] * p[1])]
    kept = [p for p in pts if p not in slow]
    fit = linear_fit([p[1] for p in kept], [p[2] for p in kept])
    return {"months": len(pts), "kept": len(kept), "slow_months": [p[0] for p in slow],
            "seconds_fixed": round(fit["intercept"], 1), "seconds_per_million_rows": round(fit["slope"] * 1e6, 2),
            "r2": round(fit["r2"], 3), "rows_min": min(p[1] for p in kept), "rows_max": max(p[1] for p in kept)}


PRODUCER = re.compile(r"(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, "
                      r"([\d.]+) ms max latency, (\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th")


def parse_producer_perf(text):
    """Last summary line of kafka-producer-perf-test."""
    m = PRODUCER.findall(text)
    if not m:
        return None
    n, rate, mb, avg, mx, p50, p95, p99 = m[-1]
    return {"records": int(n), "records_per_second": float(rate), "mb_per_second": float(mb),
            "latency_avg_ms": float(avg), "latency_max_ms": float(mx),
            "latency_p50_ms": int(p50), "latency_p95_ms": int(p95), "latency_p99_ms": int(p99)}


def parse_consumer_perf(text):
    """The data line of kafka-consumer-perf-test (header start.time, end.time, ...)."""
    lines = [ln for ln in text.splitlines() if ln.strip()]
    head = next((i for i, ln in enumerate(lines) if ln.startswith("start.time")), None)
    if head is None or head + 1 >= len(lines):
        return None
    keys = [k.strip() for k in lines[head].split(",")]
    vals = [v.strip() for v in lines[head + 1].split(",")]
    row = dict(zip(keys, vals))
    return {"mb": float(row["data.consumed.in.MB"]), "mb_per_second": float(row["MB.sec"]),
            "records": int(row["data.consumed.in.nMsg"]), "records_per_second": float(row["nMsg.sec"])}


def kafka_perf(folder=REPORTS / "kafka_perf"):
    """{name: parsed} for producer_p<N>.txt and consumer_p<N>.txt."""
    out = {}
    for f in sorted(Path(folder).glob("*.txt")) if Path(folder).exists() else []:
        text = f.read_text(encoding="utf-8", errors="replace")
        out[f.stem] = parse_producer_perf(text) if f.stem.startswith("producer") else parse_consumer_perf(text)
    return out


def kafka_reads(reports=REPORTS):
    rows = []
    for f in sorted(reports.glob("kafka_read_*/kafka_read.json")):
        r = json.loads(f.read_text(encoding="utf-8"))
        rows.append({k: r[k] for k in ("run_id", "topic", "cores", "min_partitions", "read_tasks", "readings",
                                       "station_hours", "seconds_median_warm", "readings_per_second")})
    return rows


def main():
    summary = {"gold_by_cores_and_memory": gold_runs(), "gold_by_month_size": size_scaling(),
               "kafka_perf_test": kafka_perf(), "spark_kafka_read": kafka_reads()}
    out = REPORTS / "scaling_bench"
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
