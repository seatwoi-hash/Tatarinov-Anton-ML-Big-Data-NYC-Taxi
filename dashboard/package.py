"""Bundle just the files needed to run offline after installing dependencies."""
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

root = Path(__file__).resolve().parents[1]
files = [
    ".streamlit/config.toml", "requirements-dashboard.txt",
    "dashboard/app.py", "dashboard/check.py", "dashboard/README.md",
    "dashboard/assets/hourly.parquet", "dashboard/assets/zones.json",
    "artifacts/year/zones.csv", "artifacts/year/ml/test_gbt.parquet", "artifacts/year/ml/test.json",
    *[f"artifacts/benchmark/{name}" for name in ("summary.csv", "sizes.csv", "cache.json",
        "runs.csv", "orc_zstd_dag.png", "prune_dec_dag.png")],
    *[f"artifacts/dashboard/{name}.png" for name in ("map","profile","errors","spark")]
]
out = root / "artifacts/NYC-Taxi-dashboard.zip"
with ZipFile(out,"w",compression=ZIP_DEFLATED) as z:
    for name in files:
        z.write(root/name, "NYC-Taxi/"+name)
    z.writestr("NYC-Taxi/README.md", (root/"dashboard/README.md").read_text().replace("../artifacts/", "artifacts/"))
with ZipFile(out) as z:
    assert z.testzip() is None
print(out, out.stat().st_size)
