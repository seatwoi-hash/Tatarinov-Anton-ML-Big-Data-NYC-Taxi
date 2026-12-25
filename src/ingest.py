import hashlib
import json
import shutil
import subprocess
from pathlib import Path

import pyarrow.parquet as pq

from download import BASE, FILES
from storage import BUCKET, OUT, client


def digest(stream):
    h = hashlib.sha256()
    while block := stream.read(1024 * 1024):
        h.update(block)
    return h.hexdigest()


def ingest(fs, key, expected):
    name = Path(key).name
    path = Path("data/bronze") / name
    path.parent.mkdir(parents=True, exist_ok=True)
    file = path if path.exists() else path.with_suffix(".part")
    if file != path:
        subprocess.run(["curl", "--fail", "--silent", "--show-error", "--retry", "4",
                        "-o", str(file), BASE + key], check=True)
    with file.open("rb") as stream:
        checksum = digest(stream)
    if expected and checksum != expected:
        raise ValueError(f"Не совпала контрольная сумма SHA-256 файла {file}.")
    info = dict(url=BASE + key, bytes=file.stat().st_size, sha256=checksum)
    if name.endswith(".parquet"):
        source = pq.ParquetFile(file)
        info.update(rows=source.metadata.num_rows, schema=str(source.schema_arrow))
        assert {"PULocationID", "tpep_pickup_datetime"} <= set(source.schema_arrow.names)
        source.close()
    if file != path:
        file.replace(path)
    dest = f"{BUCKET}/bronze/{name}"
    if fs.get_file_info(dest).size != info["bytes"]:
        with path.open("rb") as src, fs.open_output_stream(dest) as target:
            shutil.copyfileobj(src, target, 1024 * 1024)
    with fs.open_input_stream(dest) as stream:
        assert digest(stream) == checksum, name
    print(name, info.get("rows"), flush=True)
    return info


if __name__ == "__main__":
    fs = client()
    manifest = OUT / "sources.json"
    previous = json.loads(manifest.read_text()) if manifest.exists() else {}
    keys = list(FILES) + [f"trip-data/yellow_tripdata_2024-{i:02}.parquet" for i in range(2, 13)]
    result = {key: ingest(fs, key, FILES.get(key) or previous.get(key, {}).get("sha256"))
              for key in keys}
    manifest.write_text(json.dumps(result, indent=2))
