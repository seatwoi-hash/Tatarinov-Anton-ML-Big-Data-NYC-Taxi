import hashlib
import json
from pathlib import Path
import subprocess

BASE = "https://d37ci6vzurychx.cloudfront.net/"
FILES = {
    "trip-data/yellow_tripdata_2024-01.parquet": "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510",
    "misc/taxi_zone_lookup.csv": "1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed",
}


def fetch(key, checksum):
    path = Path("data/bronze") / Path(key).name
    path.parent.mkdir(parents=True, exist_ok=True)
    file = path if path.exists() else path.with_suffix(".part")
    if file != path:
        subprocess.run(["curl", "--fail", "--silent", "--show-error", "--retry", "3",
                        "-o", str(file), BASE + key], check=True)
    with file.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != checksum:
            raise ValueError(f"Контрольная сумма изменилась: {file}. Проверьте версию TLC.")
    if file != path:
        file.replace(path)
    return dict(url=BASE + key, bytes=path.stat().st_size, sha256=checksum)


if __name__ == "__main__":
    out = Path("artifacts/pilot")
    out.mkdir(parents=True, exist_ok=True)
    (out / "sources.json").write_text(json.dumps([fetch(*x) for x in FILES.items()], indent=2))
