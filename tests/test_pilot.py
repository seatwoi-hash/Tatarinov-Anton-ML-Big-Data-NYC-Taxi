import csv
import json
import unittest
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
from pyarrow import orc, parquet

OUT = Path("artifacts/pilot")


def read(name):
    with (OUT / name).open() as f:
        return list(csv.DictReader(f))


class Pilot(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.series = defaultdict(list)
        for row in read("features.csv"):
            cls.series[int(row["zone"])].append(row)

    def test_raw_counts_and_selection(self):
        raw = parquet.read_table("data/bronze/yellow_tripdata_2024-01.parquet",
                                 columns=["PULocationID", "tpep_pickup_datetime"])
        hour = (raw[1].to_numpy().astype("datetime64[h]") - np.datetime64("2024-01-01T00")).astype(int)
        zone = raw[0].to_numpy()
        valid = (hour >= 0) & (hour < 744) & (zone >= 2) & (zone <= 263)
        counts = np.zeros((266, 744), dtype=int)
        np.add.at(counts, (zone[valid], hour[valid]), 1)
        top = np.argsort(-counts[:, :576].sum(axis=1), kind="stable")[:30]
        self.assertEqual(list(top), [int(r["zone"]) for r in read("zones.csv")])
        self.assertEqual(set(top), set(self.series))
        for z in top:
            np.testing.assert_array_equal(counts[z], [int(r["y"]) for r in self.series[z]])
        files = list(Path("data/silver/pilot/year=2024/month=1").glob("*.orc"))
        self.assertEqual({orc.ORCFile(p).compression for p in files}, {"ZSTD"})
        self.assertEqual(sum(orc.ORCFile(p).nrows for p in files), valid.sum())

    def test_history(self):
        for rows in self.series.values():
            history = []
            for i, row in enumerate(rows):
                dt = datetime(2024, 1, 1) + timedelta(hours=i)
                self.assertEqual(row["hour"], str(dt))
                self.assertEqual(int(row["hod"]), dt.hour)
                self.assertEqual(int(row["dow"]), dt.isoweekday() % 7 + 1)
                if i >= 168:
                    for k in (1, 3, 24, 168):
                        self.assertEqual(int(row[f"lag{k}"]), history[-k])
                    for k in (3, 24, 168):
                        self.assertAlmostEqual(float(row[f"avg{k}"]), sum(history[-k:]) / k)
                history.append(int(row["y"]))

    def test_scores(self):
        pred = read("predictions.csv")
        expected = [r for z in sorted(self.series) for r in self.series[z][576:]]
        self.assertEqual(len(pred), 5040)
        for key in ("hour", "zone", "y", "lag168"):
            self.assertEqual([r[key] for r in pred], [r[key] for r in expected])
        scores = json.loads((OUT / "metrics.json").read_text())
        y = np.array([int(r["y"]) for r in pred])
        for method in ("lr", "lag168"):
            err = np.abs(y - [float(r[method]) for r in pred])
            self.assertAlmostEqual(scores[method]["mae"], err.mean())
            self.assertAlmostEqual(scores[method]["rmse"], np.sqrt((err**2).mean()))
            self.assertAlmostEqual(scores[method]["wape_pct"], 100 * err.sum() / y.sum())
