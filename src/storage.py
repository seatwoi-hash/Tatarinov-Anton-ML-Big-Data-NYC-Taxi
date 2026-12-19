import json
import time
from pathlib import Path
from urllib.request import urlopen

from pyarrow.fs import S3FileSystem, FileType
from pyspark.sql import SparkSession

OUT = Path("artifacts/year")
BUCKET = "nyc-taxi"
ROOT = "s3a://" + BUCKET
HOST = "127.0.0.1:19000"
URL = "http://" + HOST


def credentials():
    env = dict(line.split("=", 1) for line in Path(".env.minio").read_text().splitlines())
    return env["MINIO_ROOT_USER"], env["MINIO_ROOT_PASSWORD"]


def client():
    for retry in range(40):
        try:
            with urlopen(URL + "/minio/health/ready", timeout=2) as r:
                if r.status == 200:
                    break
        except OSError:
            if retry == 39:
                raise
            time.sleep(1)
    user, password = credentials()
    fs = S3FileSystem(access_key=user, secret_key=password, region="us-east-1",
                      scheme="http", endpoint_override=HOST, allow_bucket_creation=True)
    if fs.get_file_info(BUCKET).type == FileType.NotFound:
        fs.create_dir(BUCKET)
    return fs


def session(threads=4, ui=False, app="NYC Taxi 2024"):
    events = OUT / "events"
    events.mkdir(exist_ok=True, parents=True)
    jars = ",".join(p.resolve().as_uri() for p in Path(".cache/jars").glob("*.jar"))
    s = (SparkSession.builder.master(f"local[{threads}]").appName(app)
         .config("spark.jars", jars)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "16")
         .config("spark.driver.memory", "3g")
         .config("spark.ui.enabled", str(ui).lower())
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.eventLog.enabled", "true")
         .config("spark.eventLog.dir", events.resolve().as_uri())
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.hadoop.fs.s3a.endpoint", URL)
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                 "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    conf = s.sparkContext._jsc.hadoopConfiguration()
    user, password = credentials()
    conf.set("fs.s3a.access.key", user)
    conf.set("fs.s3a.secret.key", password)
    return s


if __name__ == "__main__":
    client()
    spark = session()
    try:
        path = ROOT + "/checks/roundtrip"
        source = spark.range(1000).selectExpr("id", "id * id as square")
        source.write.mode("overwrite").parquet(path)
        got = spark.read.parquet(path)
        assert sorted(got.collect()) == source.collect()
        result = dict(path=path, spark=spark.version, rows=got.count(), match=True)
        (OUT / "smoke.json").write_text(json.dumps(result, indent=2))
        print(result)
    finally:
        spark.stop()
