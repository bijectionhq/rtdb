import io
import json
import os
import re
import threading
import unittest
from contextlib import nullcontext
from unittest.mock import Mock, patch

from psycopg.errors import SerializationFailure

import writer_qualification as q


class QualificationTests(unittest.TestCase):
    def invoke(self, workload, *flags, **options):
        args = ["writer_qualification.py", "test", "--fixed-table", workload, *flags]
        env = {f"RTDB_QUALIFY_{key}": str(value) for key, value in options.items()}
        with (patch.dict(os.environ, env, clear=True), patch("sys.argv", args),
              patch("sys.stdout", new_callable=io.StringIO) as out):
            q.main()
        return [json.loads(line) for line in out.getvalue().splitlines()]

    def test_sweep_reuses_one_table_and_accepts_every_integer_client_count(self):
        def scale(env, clients, writes, target, phases):
            target.next_key += writes
            return dict(clients=clients, writes=writes)

        with patch.object(q, "scale", side_effect=scale):
            reports = self.invoke("fine")
            exhaustive = self.invoke("fine", CLIENTS="all", WRITES=256)
        self.assertEqual([r["clients"] for r in reports], list(q.FINE))
        self.assertEqual((q.FINE[0], q.FINE[-1]), (1, 256))
        self.assertTrue({3, 12, 24, 48, 56, 72, 96, 192} <= set(q.FINE))
        self.assertEqual(len({r["table"] for r in reports}), 1)
        self.assertEqual(reports[-1]["visible_rows"], 1024 * len(q.FINE))
        self.assertEqual([r["clients"] for r in exhaustive], list(range(1, 257)))
        self.assertEqual(exhaustive[-1]["visible_rows"], 256 * 256)

    def test_invalid_loads_fail_before_connecting(self):
        with patch.object(q, "connect") as connect, patch("sys.stderr", new_callable=io.StringIO):
            for workload, options in [
                ("fine", dict(CLIENTS="1 257")), ("fine", dict(CLIENTS="8", WRITES=7)),
                ("duration", dict(SECONDS=0)), ("duration", dict(CLIENTS="")),
                ("mixed", dict(CLIENTS=1)), ("hot-key", dict(CLIENTS=1)),
                ("disjoint", dict(CLIENTS="2 bad")),
            ]:
                with self.subTest(workload=workload, options=options), self.assertRaises(SystemExit):
                    self.invoke(workload, **options)
            connect.assert_not_called()

    def test_common_deadline_drains_inflight_and_excludes_setup_and_validation(self):
        keys = []
        events = []
        clock = threading.local()

        def phase(marker):
            events.append(marker)
            if marker == "end-case":
                return {"writes": len(keys) - 1, "keeper": {"failures": 0}}

        def execute(sql):
            if sql.startswith("SELECT COUNT"):
                events.append("check")
                return Mock(fetchone=lambda: (len(keys) - 1,))
            key = int(re.search(r"VALUES \((-?\d+),", sql)[1])
            keys.append(key)
            events.append("seed" if key < 0 else "write")
            if key >= 0:
                clock.now = 2 * q.NS

        with (patch.object(q, "connect", side_effect=lambda env: nullcontext(Mock(execute=execute))),
              patch.object(q, "host_phases", phase),
              patch.object(q.time, "perf_counter_ns", side_effect=lambda: getattr(clock, "now", 0))):
            reports = self.invoke("duration", "--host-phases", CLIENTS="2 3", SECONDS=1)
        self.assertEqual(sorted(keys), [-1, 0, 1, 2, 3, 4])
        self.assertEqual(events, ["seed", "begin-case", "write", "write", "end-case", "check",
                                  "begin-case", "write", "write", "write", "end-case", "check"])
        self.assertEqual([r["phases"]["writes"] for r in reports], [2, 5])
        self.assertEqual([r["visible_rows"] for r in reports], [2, 5])
        self.assertEqual([r["commits_per_sec"] for r in reports], [1, 1.5])
        self.assertEqual(reports[1]["elapsed_sec"], 2)
        self.assertEqual(reports[1]["write_latency"]["p99_ms"], 2000)

    def test_traced_case_with_failed_sync_cannot_qualify(self):
        case = dict(phases={"keeper": {"failures": 1}})
        with patch.object(q, "scale", return_value=case), self.assertRaisesRegex(ValueError, "WAL sync"):
            self.invoke("fine", "--host-phases", CLIENTS=1)

    def test_sustained_client_issues_until_but_never_at_deadline(self):
        now = 0

        def write(batch):
            nonlocal now
            start = now
            now += q.NS // 4
            batch.writes.append(q.Sample(start, now, len(batch.writes)))

        with patch.object(q.time, "perf_counter_ns", side_effect=lambda: now):
            _, report = q.window([write], 2, None)
        self.assertEqual(report["writes"], 8)
        self.assertEqual(report["commits_per_sec"], 4)
        self.assertIsNone(report["read_latency"])
        self.assertEqual(q.percentiles(i * 1_000_000 for i in range(100, 0, -1)),
                         dict(p50_ms=50, p95_ms=95, p99_ms=99))

    def test_conflicts_alone_cannot_qualify_and_worker_errors_escape(self):
        with (patch.object(q.time, "perf_counter_ns", side_effect=[0, 0, q.NS, q.NS]),
              self.assertRaisesRegex(ValueError, "no successful commits")):
            q.window([lambda batch: batch.conflicts.append(q.NS)], 1, None)
        with self.assertRaisesRegex(OSError, "connection lost"):
            q.window([Mock(side_effect=OSError("connection lost"))], 1, None)

    def test_mixed_and_disjoint_preserve_idle_keys_and_validate_every_counter(self):
        for workload, roles in [("mixed", (2, 2)), ("disjoint", (4, 0))]:
            rows = {}
            clock = threading.local()
            lock = threading.Lock()

            def execute(sql):
                with lock:
                    if sql.startswith("INSERT"):
                        rows.update((int(k), 0) for k in re.findall(r"\((\d+),0\)", sql))
                    elif sql.endswith("ORDER BY _id"):
                        return Mock(fetchall=lambda: sorted(rows.items()))
                    else:
                        key = int(re.search(r"WHERE _id = (\d+)", sql)[1])
                        if sql.startswith("UPDATE"):
                            self.assertIn("SET v = v + 1", sql)
                            self.assertTrue(sql.endswith("RETURNING _id,v"))
                            rows[key] += 1
                        else:
                            self.assertTrue(sql.startswith("SELECT _id,v"))
                        clock.now = q.NS
                        return Mock(fetchall=Mock(return_value=[(key, rows[key])]))

            with (self.subTest(workload=workload),
                  patch.object(q, "connect", side_effect=lambda env: nullcontext(Mock(execute=execute))),
                  patch.object(q.time, "perf_counter_ns", side_effect=lambda: getattr(clock, "now", 0))):
                first, second = self.invoke(workload, CLIENTS="4 2", SECONDS=1)
                self.assertEqual((first["writes"], first["reads"]), roles)
                self.assertEqual(first["counters"], [1] * roles[0])
                self.assertEqual(second["counters"], [2] * (roles[0] // 2) + [1] * (roles[0] // 2))

    def test_mixed_reads_obey_completed_and_inflight_increments_and_never_regress(self):
        writes = [q.Sample(10, 20, 6), q.Sample(30, 40, 7)]
        q.check_reads(5, writes, [q.Sample(1, 2, 5), q.Sample(11, 12, 6), q.Sample(41, 42, 7)])
        for reads in [[q.Sample(1, 2, 6)], [q.Sample(21, 22, 5)],
                      [q.Sample(11, 12, 6), q.Sample(13, 14, 5)]]:
            with self.assertRaises(ValueError):
                q.check_reads(5, writes, reads)

    def test_hot_key_merges_successes_in_value_order_and_excludes_refusals(self):
        conn = Mock()
        conn.execute.return_value.fetchall.side_effect = [[(0, 0)], [(0, 2)]]
        clock = threading.local()
        responses = iter([2, 1, None])
        lock = threading.Lock()

        def execute(sql):
            self.assertRegex(sql, r"WHERE _id = 0 RETURNING _id,v$")
            with lock:
                value = next(responses)
            clock.now = q.NS
            if value is None:
                raise Conflict()
            return Mock(fetchall=lambda: [(0, value)])

        connections = [conn, *(Mock(execute=execute) for _ in range(3)), conn]
        with (patch.object(q, "connect", side_effect=list(map(nullcontext, connections))),
              patch.object(q.time, "perf_counter_ns", side_effect=lambda: getattr(clock, "now", 0))):
            report, = self.invoke("hot-key", CLIENTS=3, SECONDS=1)
        self.assertEqual(report["counters"], [2])
        self.assertEqual(report["write_attempts"], 3)
        self.assertEqual(report["serialization_failures"], 1)
        self.assertEqual(report["commits_per_sec"], 2)
        self.assertEqual(report["conflict_latency"]["p50_ms"], 1000)

    def test_wrong_rows_missing_commits_and_impossible_order_fail(self):
        conn = Mock()
        for rows in [[], [(0, 1), (0, 1)], [(1, 1)], [(0, None)]]:
            conn.execute.return_value.fetchall.return_value = rows
            with self.assertRaises(ValueError):
                q.counter_worker(conn, "docs", 0, q.Role.WRITER)(q.Batch())
        conn.execute.return_value.fetchall.return_value = [(0, 1), (1, 3)]
        with self.assertRaises(ValueError):
            q.check_counters(conn, "docs", [2, 2])
        for writes in [[q.Sample(0, 1, 2)], [q.Sample(0, 1, 1), q.Sample(2, 3, 1)],
                       [q.Sample(2, 3, 1), q.Sample(0, 1, 2)]]:
            with self.assertRaises(ValueError):
                q.check_increments(0, writes)

    def test_only_hot_key_session_serialization_failures_are_counted(self):
        for role, error in [(q.Role.READER, Conflict()), (q.Role.WRITER, Conflict()),
                            (q.Role.CONTENDER, SerializationFailure()), (q.Role.CONTENDER, OSError())]:
            conn = Mock()
            conn.execute.side_effect = error
            with self.assertRaises(type(error)):
                q.counter_worker(conn, "docs", 0, role)(q.Batch())
            conn.execute.assert_called_once()

    def test_zipf_sampler_and_workload_flag_enforce_skew_and_conservation(self):
        sampler = q.ZipfSampler(1000, alpha=1.1)
        rng = q.random.Random(42)
        draws = [sampler.sample(rng) for _ in range(5000)]
        self.assertTrue(all(0 <= d < 1000 for d in draws))
        top_one_pct = sum(1 for d in draws if d < 10)
        self.assertGreater(top_one_pct / len(draws), 0.35)

        rows = {}
        clock = threading.local()
        lock = threading.Lock()
        ops = [0]

        def execute(sql):
            with lock:
                if sql.startswith("INSERT"):
                    rows.update((int(k), 0) for k in re.findall(r"\((\d+),0\)", sql))
                elif sql.startswith("SELECT COUNT(*)"):
                    return Mock(fetchall=lambda: [(len(rows), sum(rows.values()))])
                else:
                    key = int(re.search(r"WHERE _id = (\d+)", sql)[1])
                    if sql.startswith("UPDATE"):
                        rows[key] += 1
                    ops[0] += 1
                    if ops[0] >= 4:
                        clock.now = q.NS
                    return Mock(fetchall=Mock(return_value=[(key, rows[key])]))

        args = ["writer_qualification.py", "test", "--workload", "zipf99"]
        env = dict(RTDB_QUALIFY_CLIENTS="2", RTDB_QUALIFY_SECONDS="1",
                   RTDB_QUALIFY_ZIPF_KEYS="100", RTDB_QUALIFY_ZIPF_READ_PCT="50")
        with (patch.dict(os.environ, env, clear=True), patch("sys.argv", args),
              patch("sys.stdout", new_callable=io.StringIO) as out,
              patch.object(q, "connect", side_effect=lambda env: nullcontext(Mock(execute=execute))),
              patch.object(q.time, "perf_counter_ns", side_effect=lambda: getattr(clock, "now", 0))):
            q.main()
        report, = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual(report["workload"], "zipf99")
        self.assertEqual(report["key_count"], 100)
        self.assertEqual(report["zipf_alpha"], 1.1)
        self.assertEqual(report["total_counter_sum"], report["writes"])
        self.assertGreater(report["writes"], 0)


class Conflict(SerializationFailure):
    @property
    def diag(self):
        return Mock(message_detail='{"code":"rtdb.session/serialization-failure"}')
