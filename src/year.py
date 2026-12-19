import csv
import json
from time import perf_counter

from pyspark.sql import Window, functions as F
from storage import ROOT, OUT, BUCKET, session, client

SILVER = ROOT + "/silver/trips2024"
GOLD = ROOT + "/gold/hourly2024"
DST = ["2024-03-10 02:00:00", "2024-11-03 01:00:00"]


def export(name, df):
    with (OUT / name).open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(df.columns)
        writer.writerows(df.collect())


def clean(s, zones, stats):
    manifest = json.loads((OUT / "sources.json").read_text())
    inputs = [k for k in manifest if k.endswith(".parquet")]
    assert len(inputs) == 12
    raw = s.read.parquet(*[ROOT + "/bronze/" + k.split("/")[-1] for k in inputs])
    ts, zone = F.col("ts"), F.col("zone")
    status = (F.when(ts.isNull(), "null_time")
              .when((ts < "2024-01-01") | (ts >= "2025-01-01"), "outside_year")
              .when(zone.isNull(), "null_zone")
              .when(F.col("name").isNull(), "unmapped")
              .when(zone == 264, "unknown")
              .when(zone.isin(1, 265), "outside_city").otherwise("accepted"))
    marked = (raw.selectExpr("cast(PULocationID as int) zone",
                             "cast(tpep_pickup_datetime as timestamp) ts",
                             "int(regexp_extract(input_file_name(), '2024-([0-9]+)', 1)) file_month")
              .join(F.broadcast(zones), "zone", "left")
              .select("zone", "ts", "file_month", status.alias("status")).cache())
    detail = (marked.groupBy("file_month", "status")
              .agg(F.count("*").alias("n"), F.min("ts").cast("string").alias("first_ts"),
                   F.max("ts").cast("string").alias("last_ts"),
                   F.count_if(F.month(ts) != F.col("file_month")).alias("other_month"))
              .orderBy("file_month", "status"))
    detail = detail.cache()
    export("quality_by_file.csv", detail)
    checks = detail.collect()
    for i, key in enumerate(sorted(inputs), 1):
        assert sum(r.n for r in checks if r.file_month == i) == manifest[key]["rows"]
    stats["quality"] = {r.status: r.n for r in detail.groupBy("status").agg(F.sum("n").alias("n")).collect()}
    stats["raw_rows"] = sum(stats["quality"].values())
    stats["parquet_bytes"] = sum(manifest[k]["bytes"] for k in inputs)
    print(stats, flush=True)
    (marked.filter("status='accepted'").select("zone", "ts", F.year(ts).alias("year"),
                                               F.month(ts).alias("month"))
     .repartition(24, "month").write.mode("overwrite").partitionBy("year", "month")
     .option("compression", "zstd").orc(SILVER))
    marked.unpersist()
    silver = s.read.orc(SILVER)
    counts = (silver.groupBy("zone", F.date_trunc("hour", ts).alias("hour"))
              .agg(F.count("*").alias("y")).cache())
    assert counts.agg(F.sum("y")).first()[0] == stats["quality"]["accepted"]
    return counts


def features(s, zones, counts, stats):
    train = counts.filter("hour < '2024-11-01'")
    top = (train.groupBy("zone").agg(F.sum("y").alias("rides"))
           .orderBy(F.desc("rides"), "zone").limit(30).cache())
    stats["train_share"] = top.agg(F.sum("rides")).first()[0] / train.agg(F.sum("y")).first()[0]
    export("zones.csv", top.join(zones, "zone").orderBy(F.desc("rides"), "zone"))
    hours = s.sql("""select explode(sequence(timestamp'2024-01-01 00:00:00',
                  timestamp'2024-12-31 23:00:00', interval 1 hour)) hour""")
    city = hours.join(counts.groupBy("hour").agg(F.sum("y").alias("total")), "hour", "left")
    anomaly = F.col("hour").cast("string").isin(DST)
    assert city.filter(~anomaly & F.col("total").isNull()).count() == 0
    stats["dst_city"] = dict(city.filter(anomaly).selectExpr("string(hour)", "total").collect())
    ids = top.select("zone")
    grid = (ids.crossJoin(hours).join(counts, ["zone", "hour"], "left")
            .withColumn("dst", anomaly)
            .withColumn("y", F.when(~anomaly, F.coalesce("y", F.lit(0))).otherwise(F.col("y"))))
    w = Window.partitionBy("zone").orderBy("hour")
    result = grid.select(
        "*", F.hour("hour").alias("hod"), F.dayofweek("hour").alias("dow"),
        F.month("hour").alias("month"), F.dayofweek("hour").isin(1, 7).alias("weekend"),
        *[F.lag("y", k).over(w).alias(f"lag{k}") for k in (1, 3, 24, 168)],
        *[F.avg("y").over(w.rowsBetween(-k, -1)).alias(f"avg{k}") for k in (3, 24, 168)],
        (F.count("*").over(w.rowsBetween(-168, -1)) == 168).alias("full_history"),
        (F.max(F.col("dst").cast("int")).over(w.rowsBetween(-168, 0)) == 1).alias("dst_window"))
    result = (result.withColumn("eligible", F.expr("full_history AND NOT dst_window"))
              .withColumn("split", F.expr("CASE WHEN month <= 10 THEN 'train' WHEN month=11 THEN 'validation' ELSE 'test' END")))
    (OUT / "plan.txt").write_text(result._jdf.queryExecution().executedPlan().toString())
    result.repartition(12, "month").write.mode("overwrite").partitionBy("month").parquet(GOLD)
    gold = s.read.parquet(GOLD).cache()
    stats.update(gold.selectExpr("count(*) pairs", "sum(y) rides", "count_if(y=0 and not dst) zeros",
                                 "count_if(eligible) usable").first().asDict())
    assert stats["pairs"] == 8784 * 30 and stats["usable"] == (8784 - 168 - 338) * 30
    assert stats["rides"] == counts.join(ids, "zone").agg(F.sum("y")).first()[0]
    stats["split"] = dict(gold.filter("eligible").groupBy("split").count().collect())
    export("coverage.csv", gold.groupBy("month").agg(F.count("*").alias("pairs"),
           F.sum("y").alias("rides"), F.count_if("eligible").alias("usable")).orderBy("month"))


if __name__ == "__main__":
    start = perf_counter()
    fs = client()
    spark = session()
    try:
        stats = {"spark": spark.version, "master": spark.sparkContext.master}
        zones = (spark.read.option("header", True).option("mode", "FAILFAST")
                 .schema("zone int, borough string, name string, service string")
                 .csv(ROOT + "/bronze/taxi_zone_lookup.csv"))
        assert zones.count() == zones.select("zone").distinct().count() == 265
        counts = clean(spark, zones, stats)
        features(spark, zones, counts, stats)
        stats["etl_seconds"] = perf_counter() - start
        (OUT / "quality.json").write_text(json.dumps(stats, indent=2))
        for name in ("sources.json", "smoke.json", "quality_by_file.csv", "quality.json",
                     "coverage.csv", "zones.csv", "plan.txt"):
            file = OUT / name
            if file.exists():
                with fs.open_output_stream(f"{BUCKET}/metrics/etl2024/{file.name}") as stream:
                    stream.write(file.read_bytes())
        print(stats)
    finally:
        spark.stop()
