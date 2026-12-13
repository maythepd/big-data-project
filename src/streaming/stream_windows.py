"""Package C stream job: hourly windows (update), a station ranking (complete), R14 with state.

    Input : Kafka topic written by src/chaos/replay.py (OpenAQ v2 messages)
    Output: MongoDB stream_hourly, stream_ranking; LAKE/stream_windows/<run>/ (hourly_updates/,
            flags/, checkpoints/, progress.jsonl)
    Run   : spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \\
                src/streaming/stream_windows.py --run-id c1 --topic replay-c1 --watermark "2 hours"
"""
import argparse
from datetime import datetime, timezone
import json
import time

from pymongo import ASCENDING, MongoClient, ReplaceOne, UpdateOne
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from src.common.config import KAFKA_BOOTSTRAP_SERVERS, LAKE, MONGO_DB, mongo_uri
from src.silver.rules import load_rules
from src.streaming.consumer import ProgressLog
from src.streaming.stateful_flags import OUTPUT_SCHEMA, STATE_SCHEMA, make_flagger

MESSAGE = StructType([StructField(n, t) for n, t in [
    ("station_id", StringType()), ("location_id", LongType()), ("sensors_id", LongType()),
    ("location_name", StringType()), ("parameter", StringType()), ("value", DoubleType()),
    ("unit", StringType()), ("datetime", StringType())]])
TOP = 10


def readings(spark, topic, max_offsets, min_partitions=None):
    """Kafka records -> typed readings; unparsable ones are left out (the consumer keeps those).
    min_partitions splits the Kafka partitions into more read tasks (docs/spark-and-kafka-scaling.md)."""
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
              .option("subscribe", topic).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", max_offsets))
    if min_partitions:
        reader = reader.option("minPartitions", str(min_partitions))
    raw = reader.load()
    m = F.from_json(F.col("value").cast("string"), MESSAGE)
    return (raw.select(m.alias("m")).select("m.*")
            .withColumn("event_time", F.try_to_timestamp("datetime")).drop("datetime")
            .where(F.col("value").isNotNull() & ~F.isnan("value") & (F.abs("value") != float("inf"))
                   & F.col("event_time").isNotNull()
                   & F.col("station_id").isNotNull() & F.col("parameter").isNotNull()))


def hourly(df, watermark):
    """Mean per station, parameter and event-time hour; late rows past the watermark are dropped."""
    return (df.withWatermark("event_time", watermark)
            .groupBy(F.window("event_time", "1 hour"), "station_id", "parameter")
            .agg(F.count("value").alias("readings"), F.avg("value").alias("mean"),
                 F.min("value").alias("min"), F.max("value").alias("max"))
            .select(F.col("window.start").alias("hour"), "station_id", "parameter", "readings", "mean",
                    "min", "max"))


def station_totals(df):
    """Running count and mean per station and parameter over the whole stream (no watermark)."""
    return (df.groupBy("station_id", "parameter")
            .agg(F.count("value").alias("readings"), F.avg("value").alias("mean"),
                 F.max("location_name").alias("location_name")))


def top_stations(totals, n=TOP):
    w = Window.partitionBy("parameter").orderBy(F.desc("mean"), "station_id")
    return totals.withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= n)


class Sinks:
    def __init__(self, run_id, out):
        self.run_id, self.out = run_id, out
        self._db = None

    def db(self):
        if self._db is None:
            self._db = MongoClient(mongo_uri(), tz_aware=True)[MONGO_DB]
            self._db.stream_hourly.create_index([("run_id", ASCENDING), ("station_id", ASCENDING),
                                                 ("parameter", ASCENDING), ("hour", ASCENDING)], unique=True)
            self._db.stream_ranking.create_index([("run_id", ASCENDING), ("parameter", ASCENDING),
                                                  ("rank", ASCENDING)], unique=True)
        return self._db

    def hourly_batch(self, batch, batch_id):
        """Update mode: only windows changed in this batch. Kept per batch (overwrite = idempotent)."""
        batch = batch.cache()    # batch_id is the partition folder, not a column
        batch.write.mode("overwrite").parquet(f"{self.out.as_uri()}/hourly_updates/batch_id={batch_id}")
        rows = batch.withColumn("hour", F.unix_millis("hour")).collect()
        batch.unpersist()
        ops = [UpdateOne({"run_id": self.run_id, "station_id": r.station_id, "parameter": r.parameter,
                          "hour": datetime.fromtimestamp(r.hour / 1000, tz=timezone.utc)},
                         {"$set": {"readings": r.readings, "mean": r.mean, "min": r.min, "max": r.max},
                          "$addToSet": {"batches": batch_id}}, upsert=True) for r in rows]
        if ops:
            self.db().stream_hourly.bulk_write(ops, ordered=False)

    def ranking_batch(self, batch, batch_id):
        """Complete mode: the whole totals table every batch; the top stations replace the old ones."""
        batch = batch.cache()
        rows = top_stations(batch).collect()
        with open(self.out / "ranking_batches.jsonl", "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"batch_id": batch_id, "rows": batch.count()}) + "\n")
        ops = [ReplaceOne({"run_id": self.run_id, "parameter": r.parameter, "rank": r["rank"]},
                          {"run_id": self.run_id, "parameter": r.parameter, "rank": r["rank"],
                           "station_id": r.station_id, "location_name": r.location_name,
                           "readings": r.readings, "mean": r.mean, "batch_id": batch_id}, upsert=True)
               for r in rows]
        if ops:
            self.db().stream_ranking.bulk_write(ops, ordered=False)
        batch.write.mode("overwrite").parquet(f"{self.out.as_uri()}/ranking_last")
        batch.unpersist()


def behind(q):
    """True while the query has Kafka offsets left (idle triggers do not update lastProgress)."""
    lp = q.lastProgress
    if not lp:
        return True
    return q.status.get("isDataAvailable") or any(
        float((s.get("metrics") or {}).get("maxOffsetsBehindLatest") or 0) > 0 for s in lp["sources"])


def wait_until_drained(spark, idle_s, log):
    """Stop when no query has had Kafka offsets left for idle_s seconds."""
    last_input = time.time()
    while True:
        time.sleep(10)
        qs = spark.streams.active
        for q in qs:
            if q.exception():
                raise q.exception()
        busy = any(behind(q) for q in qs)
        if busy:
            last_input = time.time()
        elif time.time() - last_input >= idle_s:
            log(f"no input for {idle_s} s, stopping")
            for q in qs:
                q.stop()
            return


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True)
    p.add_argument("--topic", required=True)
    p.add_argument("--queries", default="hourly,ranking,flags")
    p.add_argument("--watermark", default="2 hours")
    p.add_argument("--max-offsets", type=int, default=20000, help="Kafka records per micro-batch")
    p.add_argument("--idle-stop", type=int, default=60, help="stop after this many idle seconds (0 = never)")
    p.add_argument("--min-partitions", type=int,
                   help="read tasks per micro-batch; set to the core count to catch up a backlog")
    args = p.parse_args()

    out = LAKE / "stream_windows" / args.run_id
    out.mkdir(parents=True, exist_ok=True)
    log = lambda m: print(f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ} [stream_windows] {m}", flush=True)
    spark = (SparkSession.builder.appName("stream-windows")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLog(str(out / "progress.jsonl")))
    sinks = Sinks(args.run_id, out)
    ck = lambda name: (out / "checkpoints" / name).as_uri()   # file://: the default FS is the cluster
    queries = [q.strip() for q in args.queries.split(",")]

    if "hourly" in queries:
        (hourly(readings(spark, args.topic, args.max_offsets, args.min_partitions), args.watermark)
         .writeStream.queryName("hourly").outputMode("update")
         .foreachBatch(sinks.hourly_batch).option("checkpointLocation", ck("hourly")).start())
    if "ranking" in queries:
        (station_totals(readings(spark, args.topic, args.max_offsets, args.min_partitions))
         .writeStream.queryName("ranking").outputMode("complete")
         .foreachBatch(sinks.ranking_batch).option("checkpointLocation", ck("ranking")).start())
    if "flags" in queries:
        flagger = make_flagger(load_rules())
        (readings(spark, args.topic, args.max_offsets, args.min_partitions)
         .select("sensors_id", "parameter", "station_id", "event_time", "value")
         .withWatermark("event_time", args.watermark)
         .groupBy("sensors_id", "parameter")
         .applyInPandasWithState(flagger, OUTPUT_SCHEMA, STATE_SCHEMA, "append",
                                 GroupStateTimeout.EventTimeTimeout)
         .writeStream.queryName("flags").outputMode("append").format("parquet")
         .option("path", (out / "flags").as_uri()).option("checkpointLocation", ck("flags")).start())

    log(f"run {args.run_id}: topic {args.topic}, queries {queries}, watermark {args.watermark}, "
        f"{args.max_offsets} records per batch, min partitions {args.min_partitions}")
    started = time.time()
    if args.idle_stop:
        wait_until_drained(spark, args.idle_stop, log)
    else:
        spark.streams.awaitAnyTermination()
    (out / "run.json").write_text(json.dumps({**vars(args), "seconds": round(time.time() - started, 1),
                                              "finished_utc": datetime.now(timezone.utc).isoformat()},
                                             indent=2), encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main()
