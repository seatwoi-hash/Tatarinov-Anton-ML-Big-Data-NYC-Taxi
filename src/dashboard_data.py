"""Сохраняет только нужные дашборду столбцы. Ключи доступа к S3 в файл не попадают."""
from pathlib import Path
import pyarrow.parquet as pq
import pyarrow.compute as pc
from storage import client, BUCKET

path = Path("dashboard/assets/hourly.parquet")
data = pq.read_table(f"{BUCKET}/gold/hourly2024", filesystem=client(),
                     columns=["zone", "hour", "y", "dst"])
assert len(data) == 263520 and pc.sum(data["y"]).as_py() == 32579867
assert pc.sum(data["dst"]).as_py() == 60
data = data.sort_by([("zone", "ascending"), ("hour", "ascending")])
pq.write_table(data, path, compression="zstd")
print(data.schema, path.stat().st_size)
