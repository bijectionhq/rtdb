import io
import json
import re
import unittest
from unittest.mock import MagicMock, Mock, call, patch

from commit_profile import main, measure, runs, summarize
from temporal_compare import WriteTable, scale


class CommitProfileTests(unittest.TestCase):
    def test_rounds_balance_the_order(self):
        self.assertEqual(list(runs(["a", "b"], 2)), [(1, "a"), (1, "b"), (2, "b"), (2, "a")])

    def test_nearest_rank_p95_and_median_in_milliseconds(self):
        self.assertEqual(summarize(i * 1_000_000 for i in range(20, 0, -1)), dict(p50_ms=10.5, p95_ms=19))

    def test_zero_delay_still_times_both_reads(self):
        conn = Mock()
        conn.execute.return_value.fetchone.side_effect = [(1,), (1,), (2,)]
        result = measure(conn, 2, 1, 0, WriteTable())
        self.assertEqual(conn.execute.call_args_list[2:4], [call("SELECT 1"), call("SELECT 1")])
        self.assertIn("first_read", result)
        self.assertIn("second_read", result)

    def test_missing_rows_fail_the_batch(self):
        conn = Mock()
        conn.execute.return_value.fetchone.return_value = (1,)
        with self.assertRaisesRegex(ValueError, "expected 6"):
            measure(conn, 3, 2, None, WriteTable())

    def test_batch_rate_counts_only_new_rows(self):
        conn = Mock()
        conn.execute.return_value.fetchone.side_effect = [(3,), (9,)]
        target = WriteTable()
        measure(conn, 3, 1, None, target)
        with patch("commit_profile.time.perf_counter_ns", side_effect=[0, 0, 100, 100, 200, 200]):
            result = measure(conn, 3, 2, None, target)
        self.assertEqual(result["rows_per_sec"], 30_000_000)
        self.assertEqual(result["commits_per_sec"], 10_000_000)

    def test_scale_rejects_lost_earlier_rows(self):
        conn = MagicMock()
        conn.__enter__.return_value = conn
        conn.execute.return_value.fetchone.side_effect = [(2,), (3,)]
        target = WriteTable()
        measure(conn, 2, 1, None, target)
        with patch("temporal_compare.connect", return_value=conn):
            with self.assertRaisesRegex(ValueError, "expected 5"):
                scale("test", 2, 3, target)

    def test_fixed_table_covers_uneven_workers_batches_and_delays_across_rounds(self):
        keys = []
        checks = []
        opened = []

        def execute(sql):
            if sql == "SELECT 1":
                return Mock(fetchone=lambda: (1,))
            if sql == "SELECT COUNT(*) FROM docs WHERE v = 1":
                checks.append(len(keys) - 1)
                return Mock(fetchone=lambda: (checks[-1],))
            self.assertTrue(sql.startswith("INSERT INTO docs (_id,v) VALUES "))
            keys.extend(map(int, re.findall(r"\((-?\d+),", sql)))

        def connect(_):
            conn = MagicMock()
            opened.append(conn)
            conn.__enter__.return_value.execute.side_effect = execute
            return conn

        args = ["commit_profile.py", "test", "--fixed-table", "--rounds", "2",
                "--writes", "3", "--samples", "1", "--clients", "1", "2"]
        with (patch("sys.argv", args), patch("sys.stdout", new_callable=io.StringIO) as out,
              patch("temporal_compare.table", return_value="docs") as table,
              patch("commit_profile.connect", connect),
              patch("commit_profile.time.sleep") as sleep):
            main()
        table.assert_called_once()
        self.assertEqual(len(opened), 2)
        for conn in opened:
            conn.__exit__.assert_called_once()
        self.assertEqual(sorted(keys), list(range(-1, 100)))
        self.assertEqual(checks, [3, 6, 7, 15, 47, 48, 49, 50, 53, 56, 57, 65, 97, 98, 99, 100])
        self.assertEqual(sleep.call_args_list, [call(0.01), call(0.03)] * 2)
        reports = list(map(json.loads, out.getvalue().splitlines()))
        self.assertEqual([r["visible_rows"] for r in reports], [50, 100])
        self.assertGreater(reports[0]["delays"][0]["cycles_per_sec"], 0)
        for report in reports:
            for case in report["concurrency"] + report["batches"] + report["delays"]:
                self.assertNotIn("phases", case)

    def test_host_phases_pair_each_fixed_table_case_with_its_own_snapshot(self):
        args = ["commit_profile.py", "test", "--fixed-table", "--host-phases", "--rounds", "1",
                "--writes", "2", "--samples", "1", "--clients", "2"]
        replies = "".join(f'null\n{{"writer": {index}}}\n' for index in range(7))
        counts = iter([2, 3, 11, 43, 44, 45, 46])
        conn = MagicMock()
        conn.__enter__.return_value = conn

        def execute(sql):
            if sql.startswith("SELECT COUNT"):
                return Mock(fetchone=lambda: (next(counts),))
            if sql == "SELECT 1":
                return Mock(fetchone=lambda: (1,))

        conn.execute.side_effect = execute
        with (patch("sys.argv", args), patch("sys.stdout", new_callable=io.StringIO) as out,
              patch("sys.stdin", io.StringIO(replies)), patch("commit_profile.time.sleep"),
              patch("commit_profile.connect", return_value=conn)):
            main()
        *markers, line = out.getvalue().splitlines()
        self.assertEqual(markers, ["begin-case", "end-case"] * 7)
        report = json.loads(line)
        cases = report["concurrency"] + report["batches"] + report["delays"]
        self.assertEqual([case["phases"]["writer"] for case in cases], list(range(7)))
        self.assertEqual(report["visible_rows"], 46)
