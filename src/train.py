"""Обучает модели по очереди в Spark ML. Выбор модели и итоговую проверку запускают отдельно."""
import json
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from time import perf_counter

import numpy as np
from pyarrow import parquet
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor, GBTRegressor
from pyspark.sql import functions as F

from storage import ROOT, OUT, BUCKET, client, session

DIR = OUT / "ml"
DIR.mkdir(exist_ok=True)
MODELS = DIR / "models"
GOLD = ROOT + "/gold/hourly2024"
PARAMS = {
    "linear": dict(regParam=0.1, elasticNetParam=0., solver="normal"),
    "forest": dict(numTrees=40, maxDepth=9, minInstancesPerNode=10, seed=42, maxBins=64),
    "gbt": dict(maxIter=40, maxDepth=6, minInstancesPerNode=10, stepSize=0.1,
                seed=42, maxBins=64)
}
HISTORY = ["lag1", "lag3", "lag24", "lag168", "avg3", "avg24", "avg168"]


def publish(path, prefix="metrics"):
    with fs.open_output_stream(f"{BUCKET}/{prefix}/2024/{path.name}") as stream:
        stream.write(path.read_bytes())


def save(name, value):
    path = DIR / (name + ".json")
    path.write_text(json.dumps(value, indent=2, allow_nan=False))
    publish(path)


def disk(stage):
    output = subprocess.check_output([
        "docker", "run", "--rm", "--pull=never", "--network", "none", "--read-only",
        "-v", "nyc-taxi-2024_objects:/data:ro", "postgres:17-alpine", "df", "-k", "/data"
    ], text=True)
    free = int(output.splitlines()[-1].split()[3]) / 2**20
    host = shutil.disk_usage(".").free / 2**30
    row = dict(stage=stage, utc=datetime.now(timezone.utc).isoformat(),
               mac_gib=round(host, 3), docker_gib=round(free, 3))
    print(row)
    checks.append(row)
    save("test_disk" if testing else "train_disk", checks)
    if min(host, free) < 2:
        raise RuntimeError("Менее 2 ГиБ свободного места")


def pipeline(name):
    classes = dict(linear=LinearRegression, forest=RandomForestRegressor, gbt=GBTRegressor)
    cats = ["zone", "hod", "dow"] if name == "linear" else ["zone"]
    idx = [c + "_id" for c in cats]
    stages = [StringIndexer(inputCols=cats, outputCols=idx, stringOrderType="alphabetAsc")]
    if name == "linear":
        encoded = [c + "_encoded" for c in cats]
        stages.append(OneHotEncoder(inputCols=idx, outputCols=encoded))
    else:
        encoded = idx + ["hod", "dow", "weekend"]
    stages += [VectorAssembler(inputCols=encoded + ["month"] + HISTORY, outputCol="features"),
               classes[name](labelCol="y", **PARAMS[name])]
    return Pipeline(stages=stages)


def data(split, count):
    condition = dict(train="month <= 10", validation="month = 11", test="month = 12")[split]
    df = (spark.read.parquet(GOLD).filter(condition).filter("eligible")
          .filter(F.col("split") == split).repartition(8, "zone", "hour")
          .sortWithinPartitions("zone", "hour").cache())
    assert df.count() == count
    return df


def predict(model, frame):
    start = perf_counter()
    rows = (model.transform(frame).selectExpr("zone", "string(hour) hour", "y", "lag168", "prediction")
            .orderBy("zone", "hour").collect())
    seconds = perf_counter() - start
    values = np.maximum(0., np.array([r.prediction for r in rows]))
    assert np.isfinite(values).all()
    return rows, values, seconds


def score(y, values):
    err = np.abs(y - values)
    return dict(mae=float(err.mean()), rmse=float(np.sqrt((err**2).mean())),
                wape_pct=float(100 * err.sum() / y.sum()))


def compare(rows, values, name, split):
    y = np.array([r.y for r in rows])
    week = np.array([r.lag168 for r in rows])
    keys = [(r.zone, r.hour) for r in rows]
    assert len(set(keys)) == len(rows)
    import pyarrow as pa
    path = DIR / (split + "_" + name + ".parquet")
    parquet.write_table(pa.table(dict(zone=[r.zone for r in rows], hour=[r.hour for r in rows],
                                      y=y, weekly=week, prediction=values)), path)
    publish(path, "predictions")
    baseline, metrics = score(y, week), score(y, values)
    return dict(rows=len(rows), model=name, weekly=baseline, scores=metrics,
                gain_pct=100 * (1 - metrics["mae"] / baseline["mae"]))


def train():
    training = data("train", 209490)
    validation = data("validation", 16530)
    results = {}
    reference = None
    for name in PARAMS:
        print("Обучение модели:", name)
        estimator = pipeline(name)
        start = perf_counter()
        model = estimator.fit(training)
        fit = perf_counter() - start
        rows, values, elapsed = predict(model, validation)
        keys = [tuple(r[:4]) for r in rows]
        if reference is None:
            reference = keys
        assert keys == reference
        path = MODELS / name
        model.write().overwrite().save(str(path))
        restored = PipelineModel.load(str(path))
        other, again, _ = predict(restored, validation)
        assert [tuple(r[:4]) for r in other] == keys
        np.testing.assert_allclose(again, values, rtol=0, atol=1e-8)
        shutil.make_archive(str(path), "zip", str(MODELS), name)
        publish(path.with_suffix(".zip"), "models")
        report = compare(rows, values, name, "validation")
        report.update(fit_seconds=fit, predict_seconds=elapsed, params=PARAMS[name], reload_match=True)
        results[name] = report
        print(report)
        save("validation_" + name, report)
        del model, restored
        disk("after_" + name)
    winner = min(results, key=lambda n: results[n]["scores"]["mae"])
    save("selection", dict(winner=winner, criterion="November MAE", results=results,
                           selected_utc=datetime.now(timezone.utc).isoformat()))
    print("Выбрана модель:", winner)


def evaluate():
    winner = json.loads((DIR / "selection.json").read_text())["winner"]
    model = PipelineModel.load(str(MODELS / winner))
    rows, values, seconds = predict(model, data("test", 22320))
    report = compare(rows, values, winner, "test")
    report.update(predict_seconds=seconds)
    save("test", report)
    print(report)
    disk("after_test")


if __name__ == "__main__":
    testing = sys.argv[1:] == ["--test"]
    checks = []
    fs = client()
    disk("before_test" if testing else "before_linear")
    spark = session()
    try:
        evaluate() if testing else train()
    finally:
        spark.stop()
