import unittest
from datetime import datetime, timedelta, timezone

from temporal_compare import history


class HistoryTests(unittest.TestCase):
    def test_server_clocks_and_row_order_are_irrelevant(self):
        start = datetime(2020, 1, 1, tzinfo=timezone.utc)
        later = start + timedelta(days=1)
        def rows(t):
            return [(1, 4, start, None, t, t + timedelta(seconds=1)),
                    (1, 5, start, None, t + timedelta(seconds=1), None)]
        self.assertEqual(history(rows(start)), history(rows(later)[::-1]))
        changed = rows(later)
        changed[1] = (1, 5, start, None, later + timedelta(seconds=2), None)
        self.assertNotEqual(history(rows(start)), history(changed))

    def test_rejects_empty_intervals(self):
        t = datetime.now(timezone.utc)
        for row in [(1, 2, t, t, t, None), (1, 2, t, None, t, t)]:
            with self.assertRaises(ValueError):
                history([row])
