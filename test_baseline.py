"""Baseline checks. Both pass in practice and reference modes - which is the problem."""
import unittest

from pipeline import run_pipeline


class BaselineTests(unittest.TestCase):
    def test_gold_total_equals_silver_rows(self):
        result = run_pipeline("practice")
        total = sum(g["admissions"] for g in result["gold"])
        self.assertEqual(total, len(result["silver"]))

    def test_no_duplicate_admission_ids_in_silver(self):
        result = run_pipeline("practice")
        ids = [r["admission_id"] for r in result["silver"]]
        self.assertEqual(len(ids), len(set(ids)))


if __name__ == "__main__":
    unittest.main()
