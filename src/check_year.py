"""Заново считает показатели за каждый месяц в NumPy и сверяет их с результатами Spark."""
import csv
import json
from pathlib import Path

import numpy as np
from pyarrow import parquet, orc
from pyarrow.fs import FileSelector
from storage import OUT, BUCKET, client


def verify():
    fs = client()
    stats = json.loads((OUT / "quality.json").read_text())
    counts = np.zeros((266, 8784), dtype=np.int64)
    files = sorted(Path("data/bronze").glob("yellow_tripdata_2024-??.parquet"))
    assert len(files) == 12
    start = np.datetime64("2024-01-01T00")
    collisions = 0
    for path in files:
        raw = parquet.read_table(path, columns=["PULocationID", "tpep_pickup_datetime"])
        hour = (raw[1].to_numpy().astype("datetime64[h]") - start).astype(int)
        zone = raw[0].to_numpy()
        valid = (hour >= 0) & (hour < 8784) & (zone >= 2) & (zone <= 263)
        sec = raw[1].to_numpy().astype("datetime64[s]").astype(np.int64)
        collisions += int(valid.sum() - len(np.unique(sec[valid] * 1000 + zone[valid])))
        np.add.at(counts, (zone[valid].astype(int), hour[valid]), 1)
    assert counts.sum() == stats["quality"]["accepted"]
    top = np.argsort(-counts[:, :305*24].sum(axis=1), kind="stable")[:30]
    with (OUT / "zones.csv").open() as stream:
        assert list(top) == [int(row["zone"]) for row in csv.DictReader(stream)]
    sizes = {}
    for folder, ext in [("silver/trips2024", ".orc"), ("gold/hourly2024", ".parquet")]:
        objects = fs.get_file_info(FileSelector(f"{BUCKET}/{folder}", recursive=True))
        parts = [o for o in objects if o.path.endswith(ext)]
        sizes[folder] = sum(o.size for o in parts)
        assert len({o.path.split("month=")[1].split("/")[0] for o in parts}) == 12
        if ext == ".orc":
            rows = 0
            for obj in parts:
                with fs.open_input_file(obj.path) as stream:
                    table = orc.ORCFile(stream)
                    assert table.compression == "ZSTD"
                    rows += table.nrows
            assert rows == counts.sum()
    gold = parquet.read_table(f"{BUCKET}/gold/hourly2024", filesystem=fs)
    assert gold.num_rows == 30 * 8784
    z = gold["zone"].to_numpy()
    h = (gold["hour"].to_numpy().astype("datetime64[h]") - start).astype(int)
    assert set(z) == set(top) and len(np.unique(z * 8784 + h)) == gold.num_rows
    np.testing.assert_array_equal(np.nan_to_num(gold["y"].to_numpy()), counts[z, h])
    ok = h >= 168
    for dt in ["2024-03-10T02", "2024-11-03T01"]:
        offset = (np.datetime64(dt) - start).astype(int)
        ok &= (h < offset) | (h > offset + 168)
    np.testing.assert_array_equal(ok, gold["eligible"].to_numpy())
    z, h = z[ok], h[ok]
    cumulative = np.pad(counts.cumsum(axis=1), ((0, 0), (1, 0)))
    for k in (1, 3, 24, 168):
        np.testing.assert_array_equal(gold[f"lag{k}"].to_numpy()[ok], counts[z, h-k])
        if k != 1:
            avg = (cumulative[z, h] - cumulative[z, h-k]) / k
            np.testing.assert_allclose(gold[f"avg{k}"].to_numpy()[ok], avg)
    result = dict(bytes=sizes, within_file_extra_zone_second=collisions, pairs_checked=gold.num_rows, histories_checked=len(z), match=True)
    (OUT / "verification.json").write_text(json.dumps(result, indent=2))
    with fs.open_output_stream(f"{BUCKET}/metrics/etl2024/verification.json") as stream:
        stream.write((OUT / "verification.json").read_bytes())
    print(result)


if __name__ == "__main__":
    verify()
