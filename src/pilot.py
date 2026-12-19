import csv
import json
import sys
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession, Window, functions as F

OUT = Path("artifacts/pilot")
RAW = "data/bronze/yellow_tripdata_2024-01.parquet"
SILVER = "data/silver/pilot"
GOLD = "data/gold/pilot"
CUT = "2024-01-25 00:00:00"


def session():
    events = OUT / "events"
    events.mkdir(exist_ok=True, parents=True)
    spark = (SparkSession.builder.master("local[4]").appName("NYC Taxi January")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.enabled", "false")
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.dir", events.resolve().as_uri())
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def smoke(s):
    df = s.range(12).groupBy((F.col("id") % 3).alias("key")).count()
    df.write.mode("overwrite").parquet("data/smoke")
    result = sorted(tuple(r) for r in s.read.parquet("data/smoke").collect())
    assert result == [(0, 4), (1, 4), (2, 4)]
    print(s.version, s.sparkContext.master, result)


def save(name, obj):
    (OUT / name).write_text(json.dumps(obj, indent=2, ensure_ascii=False))


def export(df, name):
    if "hour" in df.columns:
        df = df.withColumn("hour", F.col("hour").cast("string"))
    with (OUT / name).open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(df.columns)
        writer.writerows(df.collect())


def etl(s, stats):
    raw = s.read.parquet(RAW)
    save("schema.json", raw.schema.jsonValue())
    zones = (s.read.option("header", True).option("mode", "FAILFAST")
             .schema("zone int, borough string, name string, service string")
             .csv("data/bronze/taxi_zone_lookup.csv"))
    assert zones.count() == zones.select("zone").distinct().count() == 265
    # Store local wall-clock labels without applying a UTC offset.
    df = (raw.selectExpr("cast(PULocationID as int) zone",
                         "cast(tpep_pickup_datetime as timestamp) ts")
          .join(F.broadcast(zones), "zone", "left"))
    ts, zone = F.col("ts"), F.col("zone")
    status = (F.when(ts.isNull(), "null_time")
              .when((ts < "2024-01-01") | (ts >= "2024-02-01"), "outside_month")
              .when(zone.isNull(), "null_zone")
              .when(F.col("name").isNull(), "unmapped")
              .when(zone == 264, "unknown")
              .when(zone.isin(1, 265), "outside_city").otherwise("accepted"))
    marked = df.select("ts", "zone", status.alias("status")).cache()
    stats.update(marked.selectExpr("count(*) raw_rows", "string(min(ts)) first_time",
                                    "string(max(ts)) last_time", "count_if(ts is null) null_ts",
                                    "count_if(zone is null) null_id").first().asDict())
    stats["quality"] = {r.status: r.n for r in marked.groupBy("status").agg(F.count("*").alias("n")).collect()}
    clean = marked.filter("status='accepted'").select("ts", "zone")
    stats["extra_same_zone_second"] = clean.count() - clean.distinct().count()
    (clean.withColumn("year", F.year(ts)).withColumn("month", F.month(ts))
     .repartition(4).write.mode("overwrite").partitionBy("year", "month")
     .option("compression", "zstd").orc(SILVER))
    marked.unpersist()
    counts = (s.read.orc(SILVER).groupBy("zone", F.date_trunc("hour", ts).alias("hour"))
              .agg(F.count("*").alias("y")).cache())
    assert counts.select("hour").distinct().count() == 744
    assert counts.agg(F.sum("y")).first()[0] == stats["quality"]["accepted"]
    train = counts.filter(F.col("hour") < CUT)
    top = (train.groupBy("zone").agg(F.sum("y").alias("rides"))
           .orderBy(F.desc("rides"), "zone").limit(30).cache())
    stats["train_share"] = top.agg(F.sum("rides")).first()[0] / train.agg(F.sum("y")).first()[0]
    export(top.join(zones, "zone").orderBy(F.desc("rides"), "zone"), "zones.csv")
    hours = s.sql("""select explode(sequence(timestamp'2024-01-01 00:00:00',
                  timestamp'2024-01-31 23:00:00', interval 1 hour)) hour""")
    ids = top.select("zone")
    grid = ids.crossJoin(hours).join(counts, ["zone", "hour"], "left").fillna({"y": 0})
    w = Window.partitionBy("zone").orderBy("hour")
    features = grid.select("*", F.hour("hour").alias("hod"), F.dayofweek("hour").alias("dow"),
                           *[F.lag("y", k).over(w).alias(f"lag{k}") for k in (1, 3, 24, 168)],
                           *[F.avg("y").over(w.rowsBetween(-k, -1)).alias(f"avg{k}") for k in (3, 24, 168)])
    (OUT / "plan.txt").write_text(features._jdf.queryExecution().executedPlan().toString().replace(str(Path.cwd()), "."))
    features.write.mode("overwrite").parquet(GOLD)
    gold = s.read.parquet(GOLD).cache()
    stats.update(gold.selectExpr("count(*) pairs", "sum(y) rides", "count_if(y=0) zeros").first().asDict())
    assert stats["pairs"] == 22320
    assert stats["rides"] == counts.join(ids, "zone").agg(F.sum("y")).first()[0]
    export(gold.orderBy("zone", "hour"), "features.csv")
    s.catalog.clearCache()
    save("quality.json", stats)
    print(stats, flush=True)
    return gold.filter("lag168 is not null").cache()


def train_model(gold):
    from pyspark.ml import Pipeline, PipelineModel
    from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
    from pyspark.ml.regression import LinearRegression

    train, test = gold.filter(F.col("hour") < CUT), gold.filter(F.col("hour") >= CUT)
    assert train.count() == 12240 and test.count() == 5040
    cols = ["zone", "hod", "dow"]
    idx, vec = [c + "_id" for c in cols], [c + "_vec" for c in cols]
    history = ["lag1", "lag3", "lag24", "lag168", "avg3", "avg24", "avg168"]
    pipeline = Pipeline(stages=[
        StringIndexer(inputCols=cols, outputCols=idx),
        OneHotEncoder(inputCols=idx, outputCols=vec),
        VectorAssembler(inputCols=vec + history, outputCol="features"),
        LinearRegression(labelCol="y", regParam=0.1, maxIter=50, solver="normal")
    ])
    start = perf_counter()
    model = pipeline.fit(train)
    stats = {"fit_seconds": perf_counter() - start}

    def predict(m):
        return m.transform(test).select("zone", "hour", "y", "lag168",
                                        F.greatest("prediction", F.lit(0.)).alias("lr"))

    start = perf_counter()
    pred = predict(model).cache()
    assert pred.count() == 5040
    stats["predict_seconds"] = perf_counter() - start
    path = str(OUT / "model")
    model.write().overwrite().save(path)
    restored = predict(PipelineModel.load(path)).withColumnRenamed("lr", "restored")
    diff = pred.join(restored, ["zone", "hour"])
    assert diff.count() == 5040 and diff.filter("abs(lr-restored)>1e-8").count() == 0
    export(pred.orderBy("zone", "hour"), "predictions.csv")
    for key in ["lag168", "lr"]:
        error = F.col(key) - F.col("y")
        stats[key] = pred.agg(F.avg(F.abs(error)).alias("mae"),
                              F.sqrt(F.avg(error * error)).alias("rmse"),
                              (100 * F.sum(F.abs(error)) / F.sum("y")).alias("wape_pct")).first().asDict()
    stats["gain_pct"] = 100 * (1 - stats["lr"]["mae"] / stats["lag168"]["mae"])
    save("metrics.json", stats)
    print(stats, flush=True)


if __name__ == "__main__":
    spark = session()
    try:
        if "--smoke" in sys.argv:
            smoke(spark)
        else:
            train_model(etl(spark, {"spark": spark.version, "master": spark.sparkContext.master, "java": spark._jvm.java.lang.System.getProperty("java.version"), "python": sys.version.split()[0]}))
    finally:
        spark.stop()
