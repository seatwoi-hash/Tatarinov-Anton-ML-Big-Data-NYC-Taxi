"""Verify object metadata and cross-check annual and December benchmark results."""
import csv
import json
from pyarrow import orc, parquet
from pyarrow.fs import FileSelector
from bench import OUT, VARIANTS, disk
from storage import client, BUCKET


def inspect_files(fs):
    rows = []
    for variant, (fmt, codec) in VARIANTS.items():
        objects = fs.get_file_info(FileSelector(f"{BUCKET}/benchmark/2024/{variant}", recursive=True))
        for obj in objects:
            if not obj.path.endswith("." + fmt):
                continue
            month = int(obj.path.split("month=")[1].split("/")[0])
            with fs.open_input_file(obj.path) as f:
                if fmt == "orc":
                    table = orc.ORCFile(f)
                    compressions = {table.compression.lower()}
                    n, names = table.nrows, table.schema.names
                else:
                    table = parquet.ParquetFile(f)
                    m = table.metadata
                    compressions = {m.row_group(i).column(j).compression.lower()
                                    for i in range(m.num_row_groups) for j in range(m.num_columns)}
                    n, names = m.num_rows, table.schema_arrow.names
                assert compressions == {"uncompressed" if codec == "none" else codec} and names == ["zone", "ts"], (compressions, names)
                rows.append(dict(variant=variant, month=month, codec=codec, rows=n, bytes=obj.size))
    with (OUT / "sizes.csv").open() as f:
        for report in csv.DictReader(f):
            subset = [r for r in rows if r["variant"] == report["variant"]]
            assert len(subset) == int(report["files"]) == 12
            assert sum(r["bytes"] for r in subset) == int(report["bytes"])
            assert sum(r["rows"] for r in subset) == 41017523
    for month in range(1, 13):
        assert len({r["rows"] for r in rows if r["month"] == month}) == 1
    with (OUT / "runs.csv").open() as f:
        dec = next(r["rows"] for r in rows if r["month"] == 12)
        for run in csv.DictReader(f):
            assert int(run["trips"]) == (dec if run["variant"].endswith("_dec") else 41017523)
    with (OUT / "objects.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda r: (r["variant"], r["month"])))
    print("Validated", len(rows), "objects")


if __name__ == "__main__":
    disk("metadata")
    inspect_files(client())
