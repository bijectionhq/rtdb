"""Run against disposable databases. Each invocation writes fresh tables via pgwire."""
import argparse
import json
import math
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import psycopg


def connect(env):
    return psycopg.connect(os.environ[env], autocommit=True, prepare_threshold=None,
                           connect_timeout=10)


def table():
    return "compare_" + uuid.uuid4().hex


def history(rows):
    # Compare transaction boundaries and simultaneity independently of server clocks.
    times = sorted({t for row in rows for t in row[4:] if t is not None})
    ranks = {t: i for i, t in enumerate(times)}
    normalized = []
    for key, value, start, end, recorded, superseded in rows:
        if recorded is None or (superseded is not None and superseded <= recorded):
            raise ValueError("invalid system interval")
        if start is None or (end is not None and end <= start):
            raise ValueError("invalid valid interval")
        normalized.append([key, value, start.timestamp(), end.timestamp() if end else None,
                           ranks[recorded], ranks.get(superseded)])
    return sorted(normalized, key=json.dumps)


def exercise(conn):
    name = table()
    conn.execute(f"INSERT INTO {name} (_id, v, _valid_from) VALUES (1, 10, DATE '2020-01-01')")
    conn.execute(f"UPDATE {name} FOR PORTION OF VALID_TIME FROM DATE '2021-01-01' "
                 "TO DATE '2022-01-01' SET v = 12 WHERE _id = 1")
    out = {}
    for year in (2020, 2021, 2022):
        out[str(year)] = conn.execute(
            f"SELECT v FROM {name} FOR VALID_TIME AS OF DATE '{year}-01-01'").fetchall()
    read = (f"SELECT _id,v,_valid_from,_valid_to,_system_from,_system_to FROM {name} "
            "FOR ALL VALID_TIME FOR ALL SYSTEM_TIME")
    corrected = conn.execute(read).fetchall()
    out["correction"] = history(corrected)
    first = min(row[4] for row in corrected)
    out["before_correction"] = conn.execute(
        f"SELECT v FROM {name} FOR VALID_TIME AS OF DATE '2021-06-01' "
        f"FOR SYSTEM_TIME AS OF TIMESTAMP '{first.isoformat()}'").fetchall()
    conn.execute(f"DELETE FROM {name} FOR PORTION OF VALID_TIME FROM DATE '2023-01-01' WHERE _id = 1")
    out["deletion"] = history(conn.execute(read).fetchall())
    conn.execute("BEGIN READ WRITE")
    try:
        conn.execute(f"INSERT INTO {name} (_id,v) VALUES (2,99)")
    finally:
        conn.execute("ROLLBACK")
    out["rollback"] = conn.execute(f"SELECT v FROM {name} WHERE _id = 2").fetchall()
    docs = table()
    conn.execute(f"INSERT INTO {docs} RECORDS {{_id: 1, n: 1, label: 'kept'}}, {{_id: 2, n: 2}}")
    conn.execute(f"PATCH INTO {docs} RECORDS {{_id: 1, n: 3}}")
    out["patch"] = conn.execute(f"SELECT _id, n, label FROM {docs} ORDER BY _id").fetchall()
    out["join"] = conn.execute(f"SELECT a.n, COUNT(*) FROM {docs} a JOIN {name} "
                               "FOR VALID_TIME AS OF DATE '2021-06-01' b ON a._id = b._id "
                               "GROUP BY a.n").fetchall()
    return out


def valid(result):
    return (all(result[str(y)] == [(v,)] for y, v in [(2020, 10), (2021, 12), (2022, 10)])
            and result["before_correction"] == [(10,)] and not result["rollback"]
            and len(result["correction"]) == 4 and len(result["deletion"]) == 5
            and result["patch"] == [(1, 3, "kept"), (2, 2, None)]
            and result["join"] == [(3, 1)])


class WriteTable:
    """One disposable table and the next unused key after the last checked case."""

    def __init__(self):
        self.name = table()
        self.next_key = 0

    def begin(self, conn):
        if self.next_key == 0:
            conn.execute(f"INSERT INTO {self.name} (_id,v) VALUES (-1,0)")
        return self.next_key

    def check(self, conn, added):
        expected = self.next_key + added
        count, = conn.execute(f"SELECT COUNT(*) FROM {self.name} WHERE v = 1").fetchone()
        if count != expected:
            raise ValueError(f"{count} visible rows, expected {expected}")
        self.next_key = expected


def scale(env, clients, writes, target, phases=None):
    with ExitStack() as stack:
        connections = [stack.enter_context(connect(env)) for _ in range(clients)]
        return scale_on(connections, writes, target, phases)


def scale_on(connections, writes, target, phases=None):
    """Run one checked case on exactly the supplied open connections."""
    name = target.name
    clients = len(connections)
    base = target.begin(connections[0])
    barrier = threading.Barrier(clients, timeout=30)

    def worker(index):
        conn = connections[index]
        samples = []
        barrier.wait()
        start = time.perf_counter_ns()
        for key in range(base + index, base + writes, clients):
            before = time.perf_counter_ns()
            conn.execute(f"INSERT INTO {name} (_id,v) VALUES ({key},1)")
            samples.append((time.perf_counter_ns() - before) / 1e6)
        return start, time.perf_counter_ns(), samples

    if phases:
        phases("begin-case")
    with ThreadPoolExecutor(clients) as pool:
        batches = list(pool.map(worker, range(clients)))
    diagnostics = phases("end-case") if phases else None
    elapsed = max(b[1] for b in batches) - min(b[0] for b in batches)
    latencies = sorted(ms for _, _, batch in batches for ms in batch)
    target.check(connections[0], writes)
    report = dict(clients=clients, writes=writes, commits_per_sec=writes * 1e9 / elapsed,
                  **{f"p{p}_ms": latencies[math.ceil(writes * p / 100) - 1] for p in (50, 95, 99)})
    if phases:
        report["phases"] = diagnostics
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("env", nargs="+", help="environment variables containing connection strings")
    parser.add_argument("--clients", nargs="+", type=int)
    parser.add_argument("--writes", type=int, default=200)
    args = parser.parse_args()
    if args.clients and not 0 < min(args.clients) <= max(args.clients) <= args.writes:
        parser.error("require 1 <= clients <= writes")
    results = {}
    failed = False
    for env in args.env:
        try:
            if args.clients:
                result = [scale(env, n, args.writes, WriteTable()) for n in args.clients]
            else:
                with connect(env) as conn:
                    result = exercise(conn)
                failed |= any(result != previous for previous in results.values())
                failed |= not valid(result)
            results[env] = result
            print(json.dumps({env: result}), flush=True)
        except (psycopg.Error, ValueError) as error:
            failed = True
            print(json.dumps({env: str(error)}), flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
