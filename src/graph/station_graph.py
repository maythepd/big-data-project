"""Southeast Asia station graph from Gold PM2.5 (GraphFrames): shared airsheds, lead-lag links,
cross-border propagation paths and multi-day pollution episodes.

    spark-submit --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 \\
        --repositories https://repos.spark-packages.org src/graph/station_graph.py [--start 2025-01-01]
"""
import argparse
from datetime import date, datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sys
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import DIM_DIR, LAKE  # noqa: E402
from src.gold.silver_union import load_gold_rules, uri  # noqa: E402

SOURCE_ORIGINS = ["waqi", "openweather"]     # model / secondary hours stay out: measured OpenAQ only
DAY_ID = 100_000                              # episode vertex id = location_id * DAY_ID + epoch day


def haversine_km(lat1, lon1, lat2, lon2):
    r = math.pi / 180
    a = (F.sin((lat2 - lat1) * r / 2) ** 2
         + F.cos(lat1 * r) * F.cos(lat2 * r) * F.sin((lon2 - lon1) * r / 2) ** 2)
    return 2 * 6371.0 * F.asin(F.sqrt(a))


def daily_pm25(spark, rules, start, end, bbox):
    """Local-day PM2.5 means per location (Gold day rules: >= min_hours hours, hours labelled 01..00)."""
    shift = rules["day_label_shift_hours"] * 3600
    h = (spark.read.parquet(uri(LAKE / "gold" / "station_hourly"))
         .filter(F.col("year").between(start.year, (end - timedelta(days=1)).year))      # partition pruning
         .filter((F.col("parameter") == "pm25") & ~F.col("origin").isin(SOURCE_ORIGINS)
                 & F.col("lon").between(bbox[0], bbox[2]) & F.col("lat").between(bbox[1], bbox[3])))
    local = F.timestamp_seconds(F.unix_timestamp("hour_utc") + F.col("utc_offset_min") * 60 - shift)
    return (h.withColumn("day", F.to_date(local))
            .filter((F.col("day") >= F.lit(start)) & (F.col("day") < F.lit(end)))
            .groupBy(F.col("location_id").alias("id"), "day")
            .agg(F.avg("value_mean").alias("v"), F.count("*").alias("hours"),
                 F.first("lat").alias("lat"), F.first("lon").alias("lon"), F.first("location_name").alias("name"))
            .filter(F.col("hours") >= rules["day"]["min_hours"])
            .withColumn("d", F.datediff("day", F.lit("1970-01-01"))))


def lagged_correlations(series, pairs, max_lag):
    """corr(z_src(t), z_dst(t + k)) for k = 0..max_lag over the days both stations have."""
    lags = series.sparkSession.range(0, max_lag + 1).select(F.col("id").cast("int").alias("k"))
    a = series.select(F.col("id").alias("src"), "d", F.col("z").alias("za"))
    b = series.select(F.col("id").alias("dst"), F.col("d").alias("t"), F.col("z").alias("zb"))
    x = (pairs.select("src", "dst").join(a, "src").crossJoin(F.broadcast(lags))
         .withColumn("t", F.col("d") + F.col("k"))
         .join(b, ["dst", "t"]))                                                    # large: sort-merge join
    cor = x.groupBy("src", "dst", "k").agg(F.corr("za", "zb").alias("r"), F.count("*").alias("n"))
    wide = (cor.groupBy("src", "dst").pivot("k", list(range(max_lag + 1)))
            .agg(F.first("r").alias("r"), F.first("n").alias("n")))
    return x, wide


def episodes(spark, series, pairs, countries, threshold, near_km, cc_algorithm, out_root, counts):
    """Days above the threshold linked across nearby stations (same day) and consecutive days (same station)."""
    from graphframes import GraphFrame
    ex = series.filter(F.col("v") > threshold).select("id", "d", "v").persist(StorageLevel.MEMORY_AND_DISK)
    vid = lambda c, d: F.col(c) * DAY_ID + F.col(d)                                          # noqa: E731
    near = pairs.filter((F.col("dist_km") <= near_km) & (F.col("src") < F.col("dst"))).select("src", "dst")
    a, b = ex.alias("a"), ex.alias("b")
    spatial = (a.join(near, F.col("a.id") == F.col("src"))
               .join(b, (F.col("b.id") == F.col("dst")) & (F.col("b.d") == F.col("a.d")))
               .select(vid("a.id", "a.d").alias("src"), vid("b.id", "b.d").alias("dst")))
    temporal = (a.join(b, (F.col("b.id") == F.col("a.id")) & (F.col("b.d") == F.col("a.d") + 1))
                .select(vid("a.id", "a.d").alias("src"), vid("b.id", "b.d").alias("dst")))
    # materialized, as for the station graph: connected components iterate over them
    ex.select(vid("id", "d").alias("id"), F.col("id").alias("loc"), "d", "v").write.mode("overwrite") \
        .parquet(uri(out_root / "_episode_vertices"))
    spatial.unionByName(temporal).write.mode("overwrite").parquet(uri(out_root / "_episode_edges"))
    ev = spark.read.parquet(uri(out_root / "_episode_vertices"))
    ee = spark.read.parquet(uri(out_root / "_episode_edges"))
    counts.update(episode_vertices=ev.count(), episode_edges=ee.count())
    print("progress", json.dumps(counts), flush=True)
    comp = GraphFrame(ev, ee).connectedComponents(algorithm=cc_algorithm)
    out = (comp.join(F.broadcast(countries.withColumnRenamed("id", "loc")), "loc")
           .groupBy("component")
           .agg(F.date_add(F.lit("1970-01-01"), F.min("d")).alias("start"),
                F.date_add(F.lit("1970-01-01"), F.max("d")).alias("end"),
                F.countDistinct("d").alias("days"), F.countDistinct("loc").alias("stations"),
                F.count("*").alias("station_days"), F.array_sort(F.collect_set("country")).alias("countries"),
                F.max("v").alias("peak_pm25"), F.avg("v").alias("mean_pm25"))
           .orderBy(F.desc("station_days")))
    return ex, out


def rows(df, n=None):
    def plain(v):
        if isinstance(v, (date, datetime)):
            return v.isoformat()
        if isinstance(v, float):
            return round(v, 4)
        if isinstance(v, (list, tuple)):
            return [plain(x) for x in v]
        return v
    return [{k: plain(v) for k, v in r.asDict(recursive=True).items()} for r in (df.limit(n) if n else df).collect()]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", default="station_graph_sea_2025")
    p.add_argument("--start", default="2025-01-01")
    p.add_argument("--end", default="2026-01-01", help="exclusive")
    p.add_argument("--bbox", default="92,-11,141,29", help="min_lon,min_lat,max_lon,max_lat")
    p.add_argument("--countries", default=str(DIM_DIR / "openaq_locations_sea.parquet"))
    p.add_argument("--min-days", type=int, default=120, help="valid days a station needs to be a vertex")
    p.add_argument("--max-km", type=float, default=400, help="pairs farther apart get no edge")
    p.add_argument("--anomaly-days", type=int, default=15, help="half-width of the rolling baseline")
    p.add_argument("--max-lag", type=int, default=2, help="days")
    p.add_argument("--min-overlap", type=int, default=60, help="common days for a correlation")
    p.add_argument("--link-r", type=float, default=0.6, help="same-day anomaly correlation for an airshed edge")
    p.add_argument("--lead-r", type=float, default=0.4, help="next-day correlation for a lead edge")
    p.add_argument("--lead-gap", type=float, default=0.1, help="it must beat the reverse direction by this")
    p.add_argument("--shift-gap", type=float, default=0.2,
                   help="a station that 'leads' its neighbours by this median margin is flagged as time-shifted")
    p.add_argument("--episode-pm25", type=float, default=50.0, help="µg/m³, QCVN 05:2023 24-hour limit")
    p.add_argument("--episode-km", type=float, default=200)
    p.add_argument("--cc-algorithm", default="graphframes", choices=["graphframes", "graphx"])
    args = p.parse_args()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    bbox = [float(x) for x in args.bbox.split(",")]
    rules = load_gold_rules()
    out_root, report = LAKE / "gold" / "graph" / args.run_id, LAKE / "reports" / args.run_id
    report.mkdir(parents=True, exist_ok=True)
    t0, timings = time.time(), {}

    spark = (SparkSession.builder.appName("OpenAQ-StationGraph")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "64")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(uri(LAKE / "_staging" / "graph_checkpoints" / args.run_id))
    from graphframes import GraphFrame

    # ---- vertices: stations with enough valid days, with their country
    daily = daily_pm25(spark, rules, start, end, bbox).persist(StorageLevel.MEMORY_AND_DISK)
    countries = spark.read.parquet(uri(Path(args.countries))).select(
        F.col("location_id").alias("id"), "country_code")
    vertices = (daily.groupBy("id").agg(F.count("*").alias("days"), F.avg("v").alias("pm25_mean"),
                                         F.first("name").alias("name"), F.first("lat").alias("lat"),
                                         F.first("lon").alias("lon"))
                .filter(F.col("days") >= args.min_days)
                .join(F.broadcast(countries), "id", "left")
                .withColumn("country", F.coalesce("country_code", F.lit("??"))).drop("country_code")
                .persist(StorageLevel.MEMORY_AND_DISK))
    # daily anomaly: log PM2.5 minus its centred rolling mean, so the dry-season rise every station shares
    # does not count as a link; only the day-to-day swings do
    w = Window.partitionBy("id").orderBy("d").rangeBetween(-args.anomaly_days, args.anomaly_days)
    series = (daily.join(vertices.select("id"), "id", "left_semi")
              .withColumn("lv", F.log1p("v")).withColumn("z", F.col("lv") - F.avg("lv").over(w))
              .select("id", "d", "v", "z").persist(StorageLevel.MEMORY_AND_DISK))
    vs = vertices.select("id", "lat", "lon")
    pairs = (vs.alias("a").crossJoin(F.broadcast(vs.alias("b")))
             .filter(F.col("a.id") != F.col("b.id"))
             .select(F.col("a.id").alias("src"), F.col("b.id").alias("dst"),
                     haversine_km(F.col("a.lat"), F.col("a.lon"), F.col("b.lat"), F.col("b.lon")).alias("dist_km"))
             .filter(F.col("dist_km") <= args.max_km).persist(StorageLevel.MEMORY_AND_DISK))
    counts = {"vertices": vertices.count(), "station_days": series.count(), "pairs_directed": pairs.count()}
    timings["vertices_series_pairs"] = round(time.time() - t0, 1)
    print("progress", json.dumps(counts), flush=True)

    # ---- lagged correlations -> edges
    t = time.time()
    joined, cor = lagged_correlations(series, pairs, args.max_lag)
    (report / "lagged_join_plan.txt").write_text(
        spark._jvm.PythonSQLUtils.explainString(joined._jdf.queryExecution(), "formatted"))
    cor = cor.filter(F.col("0_n") >= args.min_overlap).persist(StorageLevel.MEMORY_AND_DISK)
    rev = cor.select(F.col("src").alias("dst"), F.col("dst").alias("src"), F.col("1_r").alias("rev_r1"))
    edges = (cor.join(rev, ["src", "dst"], "left").join(pairs, ["src", "dst"])
             .select("src", "dst", "dist_km", F.col("0_r").alias("r0"), F.col("1_r").alias("r1"),
                     F.col("2_r").alias("r2"), "rev_r1", F.col("0_n").alias("days"))
             .persist(StorageLevel.MEMORY_AND_DISK))
    # write and read back: the graph algorithms iterate over these, and must not carry the lagged-join lineage
    edges.write.mode("overwrite").parquet(uri(out_root / "pair_edges"))
    vertices.write.mode("overwrite").parquet(uri(out_root / "_vertices_base"))
    for df in (cor, edges, vertices, daily):
        df.unpersist()
    edges = spark.read.parquet(uri(out_root / "pair_edges")).persist(StorageLevel.MEMORY_AND_DISK)
    vertices = spark.read.parquet(uri(out_root / "_vertices_base")).persist(StorageLevel.MEMORY_AND_DISK)
    links = edges.filter((F.col("src") < F.col("dst")) & (F.col("r0") >= args.link_r)).select("src", "dst", "r0", "dist_km")
    # a station that leads almost every neighbour by a day is not upwind of all of them: its clock is off
    # (local time labelled as UTC, a fault Silver does not catch); flag it and keep it out of the lead graph
    shifted = (edges.groupBy(F.col("src").alias("id"))
               .agg(F.percentile_approx(F.col("r1") - F.col("rev_r1"), 0.5).alias("median_lead_gap"),
                    F.count("*").alias("neighbours"))
               .withColumn("suspected_time_shift", F.col("median_lead_gap") >= args.shift_gap))
    vertices = vertices.join(shifted, "id", "left").fillna(False, ["suspected_time_shift"]) \
        .persist(StorageLevel.MEMORY_AND_DISK)
    bad = vertices.filter("suspected_time_shift").select("id")
    leads = (edges.filter((F.col("r1") >= args.lead_r) & (F.col("r1") - F.col("rev_r1") >= args.lead_gap))
             .join(bad.withColumnRenamed("id", "src"), "src", "left_anti")
             .join(bad.withColumnRenamed("id", "dst"), "dst", "left_anti")
             .select("src", "dst", "r1", "rev_r1", "dist_km"))
    counts["suspected_time_shift"] = vertices.filter("suspected_time_shift").count()
    counts.update(pair_correlations=edges.count(), link_edges=links.count(), lead_edges=leads.count())
    timings["lagged_correlations"] = round(time.time() - t, 1)
    print("progress", json.dumps(counts), flush=True)

    # ---- airsheds: connected components + label propagation on the same-day links
    t = time.time()
    gl = GraphFrame(vertices, links)
    cc = gl.connectedComponents(algorithm=args.cc_algorithm).select("id", "component")
    lpa = gl.labelPropagation(maxIter=5).select("id", F.col("label").alias("community"))
    deg = gl.degrees.withColumnRenamed("degree", "link_degree")

    # ---- lead graph: upstream ranking (PageRank on the reversed edges), motifs, BFS
    gd = GraphFrame(vertices, leads)
    reversed_g = GraphFrame(vertices, leads.select(F.col("dst").alias("src"), F.col("src").alias("dst")))
    pr = reversed_g.pageRank(resetProbability=0.15, maxIter=20).vertices.select(
        "id", F.col("pagerank").alias("upstream_rank"))
    v_out = (vertices.join(cc, "id", "left").join(lpa, "id", "left").join(deg, "id", "left")
             .join(pr, "id", "left").join(gd.outDegrees, "id", "left").join(gd.inDegrees, "id", "left")
             .fillna(0, ["link_degree", "outDegree", "inDegree"]).persist(StorageLevel.MEMORY_AND_DISK))
    timings["components_pagerank"] = round(time.time() - t, 1)
    print("progress components/pagerank done", flush=True)

    t = time.time()
    ctry = v_out.select("id", "country")
    flows = (leads.join(ctry.withColumnRenamed("id", "src").withColumnRenamed("country", "from"), "src")
             .join(ctry.withColumnRenamed("id", "dst").withColumnRenamed("country", "to"), "dst")
             .filter(F.col("from") != F.col("to")))
    flow_matrix = flows.groupBy("from").pivot("to").count().na.fill(0).orderBy("from")
    chains = (gd.find("(a)-[e1]->(b); (b)-[e2]->(c)")
              .filter("a.id != c.id AND a.country != c.country")
              .select(F.col("a.country").alias("a"), F.col("b.country").alias("b"), F.col("c.country").alias("c"),
                      F.col("a.name").alias("a_name"), F.col("b.name").alias("b_name"), F.col("c.name").alias("c_name"),
                      (F.col("e1.r1") + F.col("e2.r1")).alias("strength"))
              .persist(StorageLevel.MEMORY_AND_DISK))
    chain_types = chains.groupBy("a", "b", "c").agg(F.count("*").alias("chains")).orderBy(F.desc("chains"))
    top_up = [r["id"] for r in v_out.filter(F.col("country") != "VN")
              .orderBy(F.desc("upstream_rank")).limit(10).collect()]
    paths = None
    if top_up:
        paths = gd.bfs(fromExpr=f"id IN ({','.join(map(str, top_up))})",
                       toExpr="country = 'VN' AND lat > 20", maxPathLength=4)

    # ---- station graph outputs first, then free memory for the episode graph
    for name, df in [("vertices", v_out), ("link_edges", links), ("lead_edges", leads),
                     ("country_flows", flow_matrix), ("chains", chains)]:
        df.write.mode("overwrite").parquet(uri(out_root / name))
    comp_sizes = (v_out.groupBy("component").agg(F.count("*").alias("stations"),
                                                 F.array_sort(F.collect_set("country")).alias("countries"))
                  .orderBy(F.desc("stations")))
    summary = {
        "run_id": args.run_id, "args": vars(args),
        "suspected_time_shift": rows(v_out.filter("suspected_time_shift").orderBy(F.desc("median_lead_gap"))
                                     .select("id", "name", "country", "median_lead_gap", "neighbours")),
        "vertices_by_country": {r["country"]: r["count"] for r in v_out.groupBy("country").count().collect()},
        "largest_components": rows(comp_sizes, 8),
        "top_upstream": rows(v_out.orderBy(F.desc("upstream_rank"))
                             .select("id", "name", "country", "upstream_rank", "outDegree", "inDegree"), 15),
        "country_flows": rows(flow_matrix),
        "chain_types": rows(chain_types, 15),
        "strongest_chains": rows(chains.orderBy(F.desc("strength")), 10),
        "paths_to_north_vietnam": rows(paths, 10) if paths is not None else [],
    }
    counts.update(components=comp_sizes.count(), communities=v_out.select("community").distinct().count(),
                  chains=chains.count())
    timings["motifs_bfs"] = round(time.time() - t, 1)
    print("progress", json.dumps(counts), flush=True)
    countries_v = v_out.select("id", "country").toPandas()
    for df in (chains, v_out, edges):
        df.unpersist()

    # ---- multi-day episodes (time-expanded graph)
    t = time.time()
    ex, eps = episodes(spark, series, pairs, spark.createDataFrame(countries_v), args.episode_pm25,
                       args.episode_km, args.cc_algorithm, out_root, counts)
    eps = eps.persist(StorageLevel.MEMORY_AND_DISK)
    eps.write.mode("overwrite").parquet(uri(out_root / "episodes"))
    counts.update(station_days_above=ex.count(), episodes=eps.count())
    timings["episodes"] = round(time.time() - t, 1)
    summary["top_episodes"] = rows(eps.drop("component"), 15)

    summary.update(finished_utc=datetime.now(timezone.utc).isoformat(), counts=counts,
                   timings_s={**timings, "total": round(time.time() - t0, 1)})
    (report / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    print(json.dumps({"counts": summary["counts"], "timings_s": summary["timings_s"]}))
    spark.stop()


if __name__ == "__main__":
    main()
