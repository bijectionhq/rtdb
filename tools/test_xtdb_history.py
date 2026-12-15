import unittest
import sqlite3
from datetime import datetime, timezone, timedelta

from xtdb_history import fingerprint, identifier, literal, replay_plan, timeline, time_mapping, verify_prefix, target_time


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)

    def test_orders_all_tables_on_one_timeline_with_deletes_before_replacements(self):
        t = datetime(2020, 1, 1, tzinfo=timezone.utc)
        later = t + timedelta(days=1)
        doc = (("_id", 1), ("v", "O'Brien"))
        times, tables = replay_plan(self.db, [("b", doc, t, None, later, None),
                            ("a", doc, t, later, t, later),
                            ("a", doc, t, later, later, None)], None)
        self.assertEqual(times, [t, later])
        self.assertEqual(tables, {"a", "b"})
        statements = [s for s, in self.db.execute("SELECT statement FROM events ORDER BY tick, phase, rowid")][1:]
        self.assertTrue(statements[0].startswith('DELETE FROM "public"."a"'))
        self.assertIn(" TO TIMESTAMP", statements[0])
        self.assertIn("O''Brien", statements[1])
        self.assertEqual(len(statements), 3)

    def test_preserves_types_and_quotes_identifiers(self):
        self.assertNotEqual(fingerprint({"x": [True]}), fingerprint({"x": [1]}))
        self.assertEqual(identifier('s.a"b').as_string(), '"s"."a""b"')
        self.assertIn('"a""b"', literal({'a"b': [2, True]}).as_string())
        with self.assertRaises(ValueError):
            literal(float("nan"))
        with self.assertRaises(ValueError):
            identifier("a.b.c")

    def test_timeline_preserves_closures_and_refuses_unaccounted_writes(self):
        self.assertEqual(time_mapping([(20, 2), (10, 1)], [1, 2]), {10: 1, 20: 2})
        for ticks in [[(10, 1)], [(10, 1), (10, 2)], [(10, 2), (20, 1)], [(10, 1), (30, 3)]]:
            with self.assertRaises(ValueError):
                time_mapping(ticks, [1, 2])
        self.assertEqual(timeline(["public.a", "b"]), timeline(["b", "a"]))
        with self.assertRaises(ValueError):
            timeline(["a", "public.a"])

    def test_resume_validates_all_tables_and_defers_future_closures(self):
        first = datetime(2020, 1, 1, tzinfo=timezone.utc)
        second = first + timedelta(days=1)
        recorded = second + timedelta(days=1)
        doc = (("_id", 1),)
        rows = [("a", doc, first, None, first, second), ("b", doc, first, None, first, None),
                ("a", doc, first, None, second, None)]
        times, _ = replay_plan(self.db, rows, None)
        actual = [("a", doc, first, None, recorded, None), ("b", doc, first, None, recorded, None)]
        ticks = [(recorded, first)]
        self.assertEqual(verify_prefix(self.db, actual, ticks, times), 1)
        self.assertEqual(verify_prefix(self.db, [], [], times), 0)
        for changed in [actual[:1], actual + actual, [("a", doc, first, second, recorded, None), actual[1]]]:
            with self.assertRaises(ValueError):
                verify_prefix(self.db, changed, ticks, times)
        for invalid in [[], [(recorded, second)], ticks + [(second, first)]]:
            with self.assertRaises(ValueError):
                verify_prefix(self.db, actual, invalid, times)

    def test_snapshot_mapping_uses_the_most_recent_source_commit(self):
        from unittest.mock import Mock
        target = Mock()
        first = datetime(2020, 1, 1, tzinfo=timezone.utc)
        second = first + timedelta(days=1)
        target.execute.return_value = [(0, 10, first, None), (1, 20, second, None)]
        self.assertIsNone(target_time(target, ["a"], first - timedelta(seconds=1)))
        self.assertEqual(target_time(target, ["a"], first + timedelta(hours=12)), 10)
        self.assertEqual(target_time(target, ["a"], second), 20)
        with self.assertRaises(ValueError):
            target_time(target, ["a"], first.replace(tzinfo=None))

    def test_checkpoint_ids_must_be_contiguous_and_unmodified(self):
        from xtdb_history import checkpoints
        from unittest.mock import Mock
        target = Mock()
        target.execute.return_value = [(0, 10, 1, None), (1, 20, 2, None)]
        self.assertEqual(checkpoints(target, "clock"), [(10, 1), (20, 2)])
        for marker in [(1, 20, 2, None), (0, 10, 1, 20)]:
            target.execute.return_value = [marker]
            with self.assertRaises(ValueError):
                checkpoints(target, "clock")

    def test_streamed_documents_preserve_nested_types_and_duplicate_multiplicity(self):
        source = datetime(2026, 1, 1, tzinfo=timezone.utc)
        target = source + timedelta(days=1)

        def rows(at, size):
            for i in range(size):
                doc = (("_id", i), ("payload", {"tags": ["é", None], "flag": True}))
                yield ("a", doc, source, None, at, None)

        times, tables = replay_plan(self.db, rows(source, 1000), None)
        self.assertEqual(tables, {"a"})
        self.assertEqual(times, [source])
        self.assertEqual(verify_prefix(self.db, rows(target, 1000), [(target, source)], times), 1)
        with self.assertRaisesRegex(ValueError, "missing target"):
            verify_prefix(self.db, rows(target, 999), [(target, source)], times)
        with self.assertRaisesRegex(ValueError, "outside the imported timeline"):
            verify_prefix(self.db, rows(source, 1000), [(target, source)], times)
        with self.assertRaisesRegex(ValueError, "unexpected target"):
            verify_prefix(self.db, [next(rows(target, 1))] * 2, [(target, source)], times)
