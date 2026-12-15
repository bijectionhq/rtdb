import unittest
from unittest.mock import Mock, call

from commit_profile import measure, runs, summarize


class CommitProfileTests(unittest.TestCase):
    def test_rounds_balance_the_order(self):
        self.assertEqual(list(runs(["a", "b"], 2)), [(1, "a"), (1, "b"), (2, "b"), (2, "a")])

    def test_nearest_rank_p95_and_median_in_milliseconds(self):
        self.assertEqual(summarize(i * 1_000_000 for i in range(20, 0, -1)), dict(p50_ms=10.5, p95_ms=19))

    def test_zero_delay_still_times_both_reads(self):
        conn = Mock()
        conn.execute.return_value.fetchone.side_effect = [(1,), (1,), (2,)]
        result = measure(conn, 2, 1, 0)
        self.assertEqual(conn.execute.call_args_list[2:4], [call("SELECT 1"), call("SELECT 1")])
        self.assertIn("first_read", result)
        self.assertIn("second_read", result)

    def test_missing_rows_fail_the_batch(self):
        conn = Mock()
        conn.execute.return_value.fetchone.return_value = (1,)
        with self.assertRaisesRegex(ValueError, "expected 6"):
            measure(conn, 3, 2, None)
