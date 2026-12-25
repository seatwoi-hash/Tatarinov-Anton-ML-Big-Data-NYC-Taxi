import json
import math
import unittest
from pathlib import Path
from statistics import fmean

import pyarrow.parquet as pq

DIR = Path("artifacts/year/ml")


@unittest.skipUnless((DIR / "test.json").exists(), "Сначала выполните make train и make evaluate.")
class Forecasts(unittest.TestCase):
    def check_scores(self, split, result, size, month):
        data = pq.read_table(DIR / f"{split}_{result['model']}.parquet").to_pydict()
        self.assertEqual(len(data["y"]), size)
        self.assertEqual(len(set(zip(data["zone"], data["hour"]))), size)
        self.assertEqual(len(set(data["zone"])), 30)
        self.assertTrue(all(h.startswith(month) for h in data["hour"]))
        for key, scores in [("weekly", result["weekly"]), ("prediction", result["scores"])]:
            self.assertTrue(all(math.isfinite(v) and v >= 0 for v in data[key]))
            errors = [abs(p - y) for p, y in zip(data[key], data["y"])]
            self.assertAlmostEqual(fmean(errors), scores["mae"])
            self.assertAlmostEqual(math.sqrt(fmean(e*e for e in errors)), scores["rmse"])
            self.assertAlmostEqual(100 * sum(errors) / sum(data["y"]), scores["wape_pct"])
        del data["prediction"]
        return data

    def test_selection(self):
        choice = json.loads((DIR / "selection.json").read_text())
        results = choice["results"]
        self.assertEqual(set(results), {"linear", "forest", "gbt"})
        reference = None
        for report in results.values():
            self.assertTrue(report["reload_match"])
            pairs = self.check_scores("validation", report, 16530, "2024-11")
            if reference is not None:
                self.assertEqual(pairs, reference)
            reference = pairs
        best = min(results, key=lambda n: results[n]["scores"]["mae"])
        self.assertEqual(choice["winner"], best)
        test = json.loads((DIR / "test.json").read_text())
        self.assertEqual(test["model"], best)
        self.check_scores("test", test, 22320, "2024-12")
