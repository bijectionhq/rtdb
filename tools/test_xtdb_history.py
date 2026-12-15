import unittest
from datetime import datetime, timezone, timedelta

from xtdb_history import fingerprint, identifier, literal, replay_plan, timeline, translate


class ReplayTests(unittest.TestCase):
    def test_orders_all_tables_on_one_timeline_with_deletes_before_replacements(self):
        t = datetime(2020, 1, 1, tzinfo=timezone.utc)
        later = t + timedelta(days=1)
        doc = (("_id", 1), ("v", "O'Brien"))
        plan = replay_plan([("b", doc, t, None, later, None),
                            ("a", doc, t, later, t, later),
                            ("a", doc, t, later, later, None)])
        self.assertEqual(len(plan), 2)
        self.assertEqual(t, plan[0][0])
        statements = [s.as_string() for s in plan[1][1]]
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
        rows = [("a", (), 1, None, 10, 20)]
        self.assertEqual(translate(rows, [(20, 2), (10, 1)], [1, 2]), [("a", (), 1, None, 1, 2)])
        for ticks in [[(10, 1)], [(10, 1), (10, 2)], [(10, 2), (20, 1)], [(10, 1), (30, 2)]]:
            with self.assertRaises(ValueError):
                translate(rows, ticks, [1, 2])
        self.assertEqual(timeline(["public.a", "b"]), timeline(["b", "a"]))
        with self.assertRaises(ValueError):
            timeline(["a", "public.a"])
