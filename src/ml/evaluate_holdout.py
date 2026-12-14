"""Load the four saved Spark models and evaluate later Vietnam origins without refitting.

Usage: LAKE_DIR=<lake> spark-submit src/ml/evaluate_holdout.py <run_id>
Reads gold/ml/<run>/metrics.json, models/<run>/, gold/station_hourly_aqi and holdout/;
writes gold/ml/<run>/evaluation_2026.json. See docs/forecasting.md.
"""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from pyspark.ml.regression import GBTRegressionModel
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from src.ml.aqi_forecast import with_features, horizon_rows, every_horizon, HOUR, MIN_LABEL_HOURS, rule_counts
from src.ml.scoring import feature_cols, scores, warn_band, N_BANDS
from src.common.config import LAKE

def main():
    run = sys.argv[1]
    out = LAKE/"gold/ml"/run
    m = json.loads((out/"metrics.json").read_text())
    expected = dict(train_until="2025-11-26T00:00Z",val_start="2025-11-27T00:00Z",
                    test_start="2025-12-04T00:00Z",test_end="2025-12-31T23:00Z")
    if m["split"] != expected:
        raise ValueError(m["split"])
    start = int(datetime(2026,1,1,tzinfo=timezone.utc).timestamp())
    session = SparkSession.builder.config("spark.sql.session.timeZone","UTC").getOrCreate()
    try:
        earlier=session.read.parquet(str(LAKE/"gold/station_hourly_aqi")).filter(
            "is_vn AND hour_utc >= timestamp '2025-12-31' AND hour_utc < timestamp '2026-01-01'")
        future=session.read.parquet(str(LAKE/"holdout")).filter("is_vn")
        first,last,n=future.agg(F.min("hour_utc").cast("long"),F.max("hour_utc").cast("long"),F.count("*")).first()
        if not (start<=first<=last<start+365*24*HOUR):
            raise ValueError("Invalid holdout dates")
        iso=lambda t: datetime.fromtimestamp(t,timezone.utc).isoformat()
        report={"run_id":run,"population":"Vietnam, rolling forecast origins", "rows":n,
                "first":iso(first),"last":iso(last),"standards":{}}
        history=earlier.unionByName(future)
        if history.groupBy("location_id","hour_utc").count().filter("count>1").take(1):
            raise ValueError("Duplicate test station hour")
        feats=with_features(history).filter(F.col("ts")>=start).cache()
        for s in ("vn","us"):
            gbt=GBTRegressionModel.load(str(LAKE/"models"/run/(s+"_forecast")))
            forest=RandomForestClassificationModel.load(str(LAKE/"models"/run/(s+"_risk")))
            col=F.col("aqi_"+s)
            origins=feats.filter(col.isNotNull())
            joined=horizon_rows(origins,feats,s,every_horizon([1,6,24]))
            pred=gbt.transform(VectorAssembler(inputCols=feature_cols(s,True),outputCol="features",
                                handleInvalid="skip").transform(joined))
            error=F.greatest(F.lit(0.),col+F.col("prediction"))-F.col("y_aqi")
            summary=pred.groupBy("h").agg(F.count("*").alias("n"),F.avg(F.abs(error)).alias("mae"),
                    F.sqrt(F.avg(error*error)).alias("rmse"),F.avg(F.abs(col-F.col("y_aqi"))).alias("mae_persistence"),
                    F.avg(F.abs(F.col(s+"_mean24")-F.col("y_aqi"))).alias("mae_mean24"))
            risk=m["std"][s]["risk"]
            labelled=origins.filter((F.col(s+"_next24_n")>=MIN_LABEL_HOURS) & (F.col("ts")+24*HOUR<=last))
            prob=vector_to_array("probability")
            p=F.aggregate(F.slice(prob,warn_band(risk["warn_above"])+1,N_BANDS),F.lit(0.),lambda a,b:a+b)
            warning=forest.transform(VectorAssembler(inputCols=feature_cols(s,False),outputCol="features",
                         handleInvalid="skip").transform(labelled)).withColumn("p",p).cache()
            truth=F.col(s+"_next24_max")>risk["warn_above"]
            count=warning.count()
            rows=[r.asDict() for r in summary.orderBy("h").collect()]
            assert len(rows)==3 and count>0
            result=dict(by_h=rows,warning_rows=count,threshold=risk["threshold"],
                     warning=scores(*rule_counts(warning,F.col("p")>=risk["threshold"],truth)["vn"]),
                     baseline=scores(*rule_counts(warning,F.col(s+"_max24")>risk["warn_above"],truth)["vn"]))
            report["standards"][s]=result
            print(s,result,flush=True)
            warning.unpersist()
        (out/"evaluation_2026.json").write_text(json.dumps(report,indent=2,allow_nan=False))
    finally:
        session.stop()

if __name__=="__main__":
    main()
