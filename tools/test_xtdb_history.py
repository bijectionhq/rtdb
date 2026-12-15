import unittest
from datetime import datetime, timezone, timedelta

from xtdb_history import fingerprint, identifier, literal, replay_plan


class ReplayTests(unittest.TestCase):
    def test_orders_all_tables_on_one_timeline_with_deletes_before_replacements(self):
        t = datetime(2020, 1, 1, tzinfo=timezone.utc)
        later = t + timedelta(days=1)
        doc = (("_id", 1), ("v", "O'Brien"))
        plan = replay_plan([("b", doc, t, None, later, None),
                            ("a", doc, t, later, t, later),
                            ("a", doc, t, later, later, None)])
        self.assertEqual(len(plan), 2)
        self.assertIn("2020-01-01", plan[0][0].as_string())
        statements = [s.as_string() for s in plan[1][1]]
        self.assertTrue(statements[0].startswith('DELETE FROM "a"'))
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
