"""Time Spark reading a whole Kafka topic: parse the OpenAQ messages and average them per hour.

Same parsing and hourly aggregation as the stream job (stream_windows.py), read as one batch so
every configuration processes the same records. Spark makes one read task per Kafka partition
unless --min-partitions splits them.

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \\
        src/bench/kafka_read_bench.py --run-id kafka_read_p3_c8 --topic replay-bench-p3 [--min-partitions 12]
    -> LAKE/reports/<run-id>/kafka_read.json
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics
import sys
import time

from pyspark.sql import SparkSession, functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import KAFKA_BOOTSTRAP_SERVERS, LAKE  # noqa: E402
from src.streaming.stream_windows import MESSAGE, hourly  # noqa: E402


def read_topic(spark, topic, min_partitions=None):
    reader = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
              .option("subscribe", topic).option("startingOffsets", "earliest").option("endingOffsets", "latest"))
    if min_partitions:
        reader = reader.option("minPartitions", str(min_partitions))
    return reader.load()


def parse(raw):
    m = F.from_json(F.col("value").cast("string"), MESSAGE)
    return (raw.select(m.alias("m")).select("m.*")
            .withColumn("event_time", F.try_to_timestamp("datetime")).drop("datetime")
            .where(F.col("value").isNotNull() & F.col("event_time").isNotNull()
                   & F.col("station_id").isNotNull() & F.col("parameter").isNotNull()))


def one_pass(spark, topic, min_partitions):
    t0 = time.time()
    raw = read_topic(spark, topic, min_partitions)
    out = hourly(parse(raw), "2 hours").agg(F.count("*").alias("hours"),
                                            F.sum("readings").alias("readings")).first()
    return {"seconds": round(time.time() - t0, 2), "read_tasks": raw.rdd.getNumPartitions(),
            "station_hours": out["hours"], "readings": out["readings"]}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True)
    p.add_argument("--topic", required=True)
    p.add_argument("--min-partitions", type=int)
    p.add_argument("--repeats", type=int, default=3, help="passes in one session; the first warms up the JVM")
    args = p.parse_args()

    spark = SparkSession.builder.appName(f"kafka-read-{args.run_id}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    cores = spark.sparkContext.defaultParallelism
    spark.conf.set("spark.sql.shuffle.partitions", str(cores))
    passes = [one_pass(spark, args.topic, args.min_partitions) for _ in range(args.repeats)]
    warm = [x["seconds"] for x in passes[1:]] or [passes[0]["seconds"]]
    result = {"run_id": args.run_id, "topic": args.topic, "cores": cores, "min_partitions": args.min_partitions,
              "read_tasks": passes[0]["read_tasks"], "readings": passes[0]["readings"],
              "station_hours": passes[0]["station_hours"], "passes": passes,
              "seconds_median_warm": statistics.median(warm),
              "readings_per_second": round(passes[0]["readings"] / statistics.median(warm)),
              "finished_utc": datetime.now(timezone.utc).isoformat()}
    out = LAKE / "reports" / args.run_id
    out.mkdir(parents=True, exist_ok=True)
    (out / "kafka_read.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
