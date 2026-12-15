import unittest
from unittest.mock import patch

from sql_compare import cases, compare, typed


class ComparisonTests(unittest.TestCase):
    def test_matrix_has_unique_cases_and_reuses_prepared_sql(self):
        probes = list(cases())
        self.assertEqual(len(probes), len(set(probes)))
        prepared = [(sql, args) for mode, sql, args in probes if mode == "prepared"]
        self.assertGreater(len(prepared), len({sql for sql, _ in prepared}))
        self.assertEqual(len(probes), 400)

    def test_types_and_order_survive_normalization(self):
        self.assertNotEqual(typed([1]), typed([True]))
        self.assertNotEqual(typed([None]), typed(["None"]))
        self.assertNotEqual(typed([1, 2]), typed([2, 1]))
        self.assertEqual(typed({"a": 1, "b": 2}), typed({"b": 2, "a": 1}))

    def test_matching_errors_and_mismatches_fail_without_stopping_later_cases(self):
        probes = [("integer", f"SELECT {n}", None) for n in range(5)]
        error = {"error": "XX000"}
        one = {"rows": typed([(1,)])}
        two = {"rows": typed([(2,)])}
        with patch("sql_compare.cases", return_value=probes), patch(
                "sql_compare.run", side_effect=[error, error, one, two, two, two, error, one, one, error]):
            report = compare({"source": object(), "target": object()})
        self.assertEqual(report["total"], 5)
        self.assertEqual(report["reasons"], dict(all_error=1, result_difference=1, reference_error=1, target_error=1))
        self.assertEqual([f["sql"] for f in report["failures"]], ["SELECT 0", "SELECT 1", "SELECT 3", "SELECT 4"])
