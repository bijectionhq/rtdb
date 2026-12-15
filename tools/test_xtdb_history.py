import unittest
import sqlite3
from datetime import datetime, time, timezone, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

from xtdb_history import (checkpoints, fingerprint, identifier, literal, replay_plan,
                          source_ticks, stamp, target_time, timeline, verify_prefix)


def marker_connection(rows):
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.stream.side_effect = lambda query: (row for row in rows)
    return conn


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)

    def test_orders_all_tables_on_one_timeline_with_deletes_before_replacements(self):
        t = datetime(2020, 1, 1, tzinfo=timezone.utc)
        later = t + timedelta(days=1)
        doc = (("_id", 1), ("v", "O'Brien"))
        tables = replay_plan(self.db, [
            ("b", doc, t, None, later, None),
            ("a", doc, t, later, t, later),
            ("a", doc, t, later, later, None),
        ], None)
        self.assertEqual(list(source_ticks(self.db)), [stamp(t), stamp(later)])
        self.assertEqual(list(source_ticks(self.db, 1)), [stamp(later)])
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

    def test_timeline_normalizes_schema_and_order(self):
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
        replay_plan(self.db, rows, None)
        actual = [("a", doc, first, None, recorded, None), ("b", doc, first, None, recorded, None)]
        ticks = [(stamp(recorded), stamp(first))]
        self.assertEqual(verify_prefix(self.db, actual, ticks), 1)
        self.assertEqual(verify_prefix(self.db, [], []), 0)
        for changed in [actual[:1], actual + actual, [("a", doc, first, second, recorded, None), actual[1]]]:
            with self.assertRaises(ValueError):
                verify_prefix(self.db, changed, ticks)
        with self.assertRaisesRegex(ValueError, "incomplete import timeline"):
            verify_prefix(self.db, actual, ticks, complete=True)
        for invalid in [[], [(stamp(recorded), stamp(second))], ticks + [(stamp(second), stamp(first))]]:
            with self.assertRaises(ValueError):
                verify_prefix(self.db, actual, invalid)

    def test_snapshot_mapping_uses_the_most_recent_source_commit(self):
        first = datetime(2020, 1, 1, tzinfo=timezone.utc)
        second = first + timedelta(days=1)
        translated = first + timedelta(days=100)
        following = translated + timedelta(seconds=1)
        target = marker_connection([(0, translated, first, None), (1, following, second, None)])
        self.assertIsNone(target_time(target, ["a"], first - timedelta(seconds=1)))
        self.assertEqual(target_time(target, ["a"], first + timedelta(hours=12)), translated)
        self.assertEqual(target_time(target, ["a"], second), following)
        with self.assertRaises(ValueError):
            target_time(target, ["a"], first.replace(tzinfo=None))
        target.execute.assert_not_called()

    def test_rejects_noncontiguous_edited_or_unordered_markers_even_after_requested_instant(self):
        first = datetime(2020, 1, 1, tzinfo=timezone.utc)
        second = first + timedelta(days=1)
        prefix = (0, first, first, None)
        later = (1, second, second, None)
        self.assertEqual(list(checkpoints(marker_connection([prefix, later]), "clock")),
                         [(stamp(first), stamp(first)), (stamp(second), stamp(second))])
        for bad in [(2, second, second, None), (True, second, second, None), (1, second, second, first),
                    (1, first, second, None), (1, second, first, None), (1, second, None, None),
                    (1, None, second, None), (1, second, first - timedelta(days=1), None)]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                target_time(marker_connection([prefix, bad]), ["a"], first)

    def test_many_distinct_ticks_stream_from_one_pass_iterators(self):
        first = datetime(2026, 1, 1, tzinfo=timezone.utc)
        later = first + timedelta(days=1)
        size = 2000

        def rows(base):
            for i in range(size):
                yield "a", (("_id", i),), first, None, base + timedelta(microseconds=i), None

        def ticks():
            for i in range(size):
                delta = timedelta(microseconds=i)
                yield stamp(later + delta), stamp(first + delta)

        replay_plan(self.db, rows(first), None)
        self.assertEqual(verify_prefix(self.db, rows(later), ticks(), complete=True), size)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM mapping").fetchone(), (size,))
        self.assertEqual(list(source_ticks(self.db, size - 1)), [stamp(first + timedelta(microseconds=size - 1))])

    def test_streamed_documents_preserve_nested_types_and_duplicate_multiplicity(self):
        source = datetime(2026, 1, 1, tzinfo=timezone.utc)
        target = source + timedelta(days=1)

        def rows(at, size):
            for i in range(size):
                doc = (("_id", i), ("payload", {"tags": ["é", None], "flag": True}))
                yield ("a", doc, source, None, at, None)

        tables = replay_plan(self.db, rows(source, 1000), None)
        self.assertEqual(tables, {"a"})
        self.assertEqual(list(source_ticks(self.db)), [stamp(source)])
        ticks = [(stamp(target), stamp(source))]
        self.assertEqual(verify_prefix(self.db, rows(target, 1000), ticks), 1)
        with self.assertRaisesRegex(ValueError, "missing target"):
            verify_prefix(self.db, rows(target, 999), ticks)
        with self.assertRaisesRegex(ValueError, "outside the imported timeline"):
            verify_prefix(self.db, rows(source, 1000), ticks)
        with self.assertRaisesRegex(ValueError, "unexpected target"):
            verify_prefix(self.db, [next(rows(target, 1))] * 2, ticks)

    def test_binary_literals_keep_leading_zeroes_and_empty_payloads(self):
        self.assertEqual(literal(bytes([0, 255, 128])).as_string(), "CAST('00ff80' AS BYTEA)")
        self.assertEqual(literal(b"").as_string(), "CAST('' AS BYTEA)")
        self.assertNotEqual(fingerprint(b""), fingerprint(""))

    def test_exact_decimal_literals_preserve_large_coefficients_and_explicit_scale(self):
        for text, expected in [
            ("9007199254740993.4500", "CAST('9007199254740993.4500' AS DECIMAL(20,4))"),
            ("-0.000123", "CAST('-0.000123' AS DECIMAL(6,6))"),
            ("1E+4", "CAST('10000' AS DECIMAL(5,0))"),
            ("0", "CAST('0' AS DECIMAL(1,0))"),
        ]:
            self.assertEqual(literal(Decimal(text)).as_string(), expected)
        for text in ["1E+64", "1E-65", "Infinity", "NaN"]:
            with self.assertRaises(ValueError):
                literal(Decimal(text))
        self.assertNotEqual(fingerprint(Decimal("1")), fingerprint(1))

    def test_local_temporal_values_remain_distinct_from_instants(self):
        local = datetime(2024, 10, 27, 2, 30, 0, 123456)
        self.assertEqual(literal(local).as_string(), "TIMESTAMP '2024-10-27T02:30:00.123456'")
        self.assertEqual(literal(local.time()).as_string(), "TIME '02:30:00.123456'")
        self.assertNotEqual(fingerprint(local), fingerprint(local.replace(tzinfo=timezone.utc)))
        with self.assertRaises(ValueError):
            stamp(local)
        with self.assertRaises(ValueError):
            literal(time(1, 2, 3, tzinfo=timezone.utc))
