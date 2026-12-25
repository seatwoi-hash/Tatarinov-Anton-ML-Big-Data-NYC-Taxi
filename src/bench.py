"""Измеряет время работы Spark на одних и тех же данных за 2024 год из MinIO."""
import csv
import hashlib
import json
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyarrow.fs import FileSelector
from pyspark.sql import functions as F
from storage import session, client, ROOT, BUCKET

OUT = Path("artifacts/benchmark")
OUT.mkdir(parents=True, exist_ok=True)
BASE = ROOT + "/benchmark/2024/"
SILVER = ROOT + "/silver/trips2024"
VARIANTS = {"orc_zstd": ("orc", "zstd"), "parquet_zstd": ("parquet", "zstd"),
            "orc_none": ("orc", "none")}


def log(file, record):
    path = OUT / file
    with path.open("a", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=record)
        if stream.tell() == 0:
            writer.writeheader()
        writer.writerow(record)
    print(record, flush=True)


def disk(stage):
    df = subprocess.check_output([
        "docker", "run", "--rm", "--pull=never", "--network", "none", "--read-only",
        "-v", "nyc-taxi-2024_objects:/data:ro", "postgres:17-alpine", "df", "-k", "/data"
    ], text=True)
    docker = int(df.splitlines()[-1].split()[3]) / 2**20
    mac = shutil.disk_usage(".").free / 2**30
    log("space.csv", dict(utc=datetime.now(timezone.utc).isoformat(), stage=stage,
                          mac_gib=round(mac, 3), docker_gib=round(docker, 3)))
    if min(mac, docker) < 2:
        raise RuntimeError("На диске осталось меньше 2 ГиБ.")


def prepare(s):
    fs = client()
    df = s.read.orc(SILVER).select("zone", "ts", "month")
    for name, (fmt, codec) in VARIANTS.items():
        disk("write_" + name)
        start = time.perf_counter()
        (df.write.mode("overwrite").format(fmt).partitionBy("month")
         .option("compression", codec).save(BASE + name))
        elapsed = time.perf_counter() - start
        files = [o for o in fs.get_file_info(FileSelector(f"{BUCKET}/benchmark/2024/{name}", recursive=True))
                 if o.path.endswith("." + fmt)]
        assert len({o.path.split("month=")[1].split("/")[0] for o in files}) == 12
        log("sizes.csv", dict(variant=name, files=len(files), bytes=sum(o.size for o in files),
                              write_seconds=round(elapsed, 4)))
    disk("ready")


def source(s, name):
    fmt = VARIANTS.get(name, ("orc",))[0]
    variant = name if name in VARIANTS else "orc_zstd"
    df = s.read.format(fmt).load(BASE + variant)
    if name in ("scan_dec", "prune_dec"):
        if name == "prune_dec":
            df = df.filter("month = 12")
        df = df.filter("month(ts) = 12")
    return df.select("zone", "ts")


def query(df):
    return df.groupBy("zone", F.hour("ts").alias("hod")).agg(F.count("*").alias("rides"))


def timed(s, frame, name, rep, threads):
    label = f"{name}_{threads}_{rep}"
    disk(label)
    s.sparkContext.setJobGroup(label, label)
    begin = time.perf_counter()
    rows = query(frame).collect()
    seconds = time.perf_counter() - begin
    totals = sorted(tuple(r) for r in rows)
    n = sum(r[2] for r in totals)
    if not name.endswith("_dec"):
        assert n == 41017523
    digest = hashlib.sha256(json.dumps(totals).encode()).hexdigest()
    log("runs.csv", dict(variant=name, threads=threads, rep=rep, seconds=round(seconds, 6),
                         trips=n, groups=len(rows), sha256=digest))


def run(s, threads):
    s.conf.set("spark.sql.files.minPartitionNum", 4)
    s.conf.set("spark.sql.files.maxPartitionBytes", 32 * 1024**2)
    names = list(VARIANTS) + ["scan_dec", "prune_dec"] if threads == 4 else ["orc_zstd"]
    frames = {name: source(s, name) for name in names}
    for rep in range(4):
        order = names[rep:] + names[:rep]
        for name in order:
            timed(s, frames[name], name, rep, threads)
    if threads == 4:
        disk("cache_fill")
        s.sparkContext.setJobGroup("fill_cache", "Заполнение кеша")
        start = time.perf_counter()
        cached = frames["orc_zstd"].cache()
        assert cached.count() == 41017523
        fill = time.perf_counter() - start
        (OUT / "cache.json").write_text(json.dumps(dict(fill_seconds=fill, level=str(cached.storageLevel))))
        try:
            for rep in range(4):
                timed(s, cached, "cached", rep, threads)
        finally:
            cached.unpersist(blocking=True)
    disk(f"done_{threads}")


def summary():
    with (OUT / "runs.csv").open() as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 32
    for december in (True, False):
        assert len({r["sha256"] for r in rows if r["variant"].endswith("_dec") == december}) == 1
    (OUT / "summary.csv").write_text("")
    for name, threads in sorted({(r["variant"], r["threads"]) for r in rows}):
        group = [r for r in rows if (r["variant"], r["threads"]) == (name, threads)]
        assert sorted(r["rep"] for r in group) == ["0", "1", "2", "3"]
        times = [float(r["seconds"]) for r in group if r["rep"] != "0"]
        log("summary.csv", dict(variant=name, threads=threads, median_s=statistics.median(times),
                                min_s=min(times), max_s=max(times), trips=group[0]["trips"]))


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "summary":
        summary()
    else:
        if mode == "prepare":
            for file in ("space.csv", "sizes.csv"):
                (OUT / file).write_text("")
        if mode == "4":
            (OUT / "runs.csv").write_text("")
        threads = 4 if mode == "prepare" else int(mode)
        spark = session(threads, app=f"Taxi benchmark {mode}")
        try:
            prepare(spark) if mode == "prepare" else run(spark, threads)
        finally:
            spark.stop()
