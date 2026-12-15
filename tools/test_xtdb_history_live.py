"""Integration tests requiring disposable XTDB_SOURCE and RTDB_TARGET databases."""
import os
import unittest
import uuid
from datetime import datetime, time
from decimal import Decimal

import psycopg

from xtdb_history import migrate, timeline, target_time, instant
from psycopg import sql


class InterruptAfterCommit:
    def __init__(self, target):
        self.target = target
        self.commits = 0

    def __getattr__(self, attr):
        return getattr(self.target, attr)

    def execute(self, query):
        result = self.target.execute(query)
        if query == "COMMIT":
            self.commits += 1
            if self.commits == 2:
                raise ConnectionError("lost commit acknowledgement")
        return result


@unittest.skipUnless(os.getenv("XTDB_SOURCE") and os.getenv("RTDB_TARGET"), "requires disposable servers")
class LiveReplay(unittest.TestCase):
    def test_interruption_after_correction_and_before_delete(self):
        names = ["resume_" + uuid.uuid4().hex for _ in range(2)]
        a, b = names
        clock = timeline(names)
        with (psycopg.connect(os.environ["XTDB_SOURCE"], autocommit=True, prepare_threshold=None) as source,
              psycopg.connect(os.environ["RTDB_TARGET"], autocommit=True, prepare_threshold=None) as target):
            with source.transaction():
                source.execute("SET TRANSACTION READ WRITE")
                for name in names:
                    source.execute(f"INSERT INTO {name} (_id, v, _valid_from) VALUES (1, 10, DATE '2020-01-01')")
            source.execute(f"UPDATE {a} FOR PORTION OF VALID_TIME FROM DATE '2021-01-01' "
                           "TO DATE '2022-01-01' SET v = 12 WHERE _id = 1")
            source.execute(f"DELETE FROM {a} FOR PORTION OF VALID_TIME FROM DATE '2023-01-01' WHERE _id = 1")
            with self.assertRaises(ConnectionError):
                migrate(source, InterruptAfterCommit(target), names, False)
            def markers():
                return target.execute(f"SELECT _id, _system_from FROM {clock} ORDER BY _id").fetchall()
            prefix = markers()
            self.assertEqual(len(prefix), 2)
            with self.assertRaises(ValueError):
                migrate(source, target, names, True)
            migrate(source, target, names[::-1], False, resume=True)
            completed = markers()
            self.assertEqual(len(completed), 3)
            self.assertEqual(prefix, completed[:2])
            first = source.execute(f"SELECT MIN(_system_from) FROM {a} FOR ALL VALID_TIME FOR ALL SYSTEM_TIME").fetchone()[0]
            translated = target_time(target, names, first)
            self.assertEqual(translated, prefix[0][1])
            query = sql.SQL("SELECT v FROM {} FOR VALID_TIME AS OF DATE '2021-06-01' "
                            "FOR SYSTEM_TIME AS OF {}").format(sql.Identifier(a), instant(translated))
            self.assertEqual(target.execute(query).fetchall(), [(10,)])
            migrate(source, target, names, True)
            migrate(source, target, names, False, resume=True)
            self.assertEqual(markers(), completed)
            target.execute(f"INSERT INTO {b} (_id, v) VALUES (2, 99)")
            with self.assertRaises(ValueError):
                migrate(source, target, names, False, resume=True)
            self.assertEqual(markers(), completed)

    def test_exact_numeric_and_local_temporal_columns(self):
        name = "typed_replay_" + uuid.uuid4().hex
        with (psycopg.connect(os.environ["XTDB_SOURCE"], autocommit=True, prepare_threshold=None) as source,
              psycopg.connect(os.environ["RTDB_TARGET"], autocommit=True, prepare_threshold=None) as target):
            source.execute(f"INSERT INTO {name} (_id, amount, scheduled, starts) "
                           "VALUES (1, CAST('9007199254740993.4500' AS DECIMAL(20,4)), "
                           "TIMESTAMP '2024-10-27T02:30:00.123456', TIME '02:30:00.123456')")
            migrate(source, target, [name], False)
            rows = target.execute(f"SELECT amount, scheduled, starts FROM {name} FOR ALL VALID_TIME").fetchall()
            self.assertEqual(rows, [(Decimal("9007199254740993.4500"), datetime(2024, 10, 27, 2, 30, 0, 123456),
                                     time(2, 30, 0, 123456))])
            self.assertEqual(rows[0][0].as_tuple().exponent, -4)

    def test_binary_payloads_round_trip_as_bytes(self):
        name = "binary_replay_" + uuid.uuid4().hex
        with (psycopg.connect(os.environ["XTDB_SOURCE"], autocommit=True, prepare_threshold=None) as source,
              psycopg.connect(os.environ["RTDB_TARGET"], autocommit=True, prepare_threshold=None) as target):
            source.execute(f"INSERT INTO {name} (_id, payload) "
                           "VALUES (1, CAST('00ff7f80' AS BYTEA)), (2, CAST('' AS BYTEA))")
            migrate(source, target, [name], False)
            rows = target.execute(f"SELECT payload FROM {name} FOR ALL VALID_TIME ORDER BY _id").fetchall()
            self.assertEqual(rows, [(bytes([0, 255, 127, 128]),), (b"",)])
