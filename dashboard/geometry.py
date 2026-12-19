"""Simplify NYC TLC boundaries in their original NY State Plane projection (US feet)."""
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import shapefile
from shapely.geometry import shape, box
from shapely import get_parts

url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"
archive = Path("data/bronze/taxi_zones.zip")
archive.parent.mkdir(exist_ok=True, parents=True)
if not archive.exists():
    subprocess.run(["curl", "--fail", "--silent", "--show-error", "-o", str(archive), url], check=True)
assert hashlib.sha256(archive.read_bytes()).hexdigest() == "f6d711917bb4340f8f644d5366c51665489eb2d426dd1a4a55677721ae5adf17"
with open("artifacts/year/zones.csv") as f:
    ids = {int(r["zone"]) for r in csv.DictReader(f)}
zones = {}
with shapefile.Reader(str(archive)) as reader:
    for item in reader.iterShapeRecords():
        i = item.record.LocationID
        geom = shape(item.shape.__geo_interface__).buffer(0).intersection(box(930000, 135000, 1100000, 265000))
        if geom.is_empty:
            continue
        parts = [p for p in get_parts(geom.simplify(45, preserve_topology=True)) if p.geom_type == "Polygon"]
        if parts:
            point = max(parts, key=lambda p:p.area).representative_point()
            zones[i] = dict(center=[round(point.x), round(point.y)],
                            parts=[[[round(x),round(y)] for x,y in p.exterior.coords] for p in parts])
assert ids <= zones.keys()
Path("dashboard/assets/zones.json").write_text(json.dumps(zones,separators=(",",":")))
