"""Сравнивает файлы с копиями в MinIO и проверяет данные для прогноза по таблице Gold."""
from pathlib import Path
import pyarrow.parquet as pq
from storage import client, BUCKET

fs = client()
base = Path("artifacts/year/ml")
for pattern, prefix in [("models/*.zip", "models"), ("*.json", "metrics"), ("*.parquet", "predictions")]:
    for path in base.glob(pattern):
        with fs.open_input_stream(f"{BUCKET}/{prefix}/2024/{path.name}") as stream:
            assert stream.read() == path.read_bytes(), path

gold = pq.read_table(f"{BUCKET}/gold/hourly2024", filesystem=fs,
                     columns=["zone", "hour", "y", "lag168", "eligible", "split"],
                     filters=[("month", ">=", 11), ("eligible", "=", True)])
expected = {(r["zone"], str(r["hour"])): (r["y"], r["lag168"], r["split"]) for r in gold.to_pylist()}
for path in base.glob("*.parquet"):
    rows = pq.read_table(path).to_pylist()
    split = path.name.split("_")[0]
    assert len(rows) == sum(v[2] == split for v in expected.values())
    for r in rows:
        assert expected[r["zone"], r["hour"]] == (r["y"], r["weekly"], split)
    print(path.name, len(rows), "Проверка пройдена")
