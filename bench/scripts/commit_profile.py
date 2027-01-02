"""Measure commit and first-read latency on isolated pgwire databases."""
import argparse
import json
import math
import statistics
import sys
import time
from contextlib import ExitStack

from temporal_compare import WriteTable, connect, scale_on


def summarize(samples_ns):
    ordered = sorted(samples_ns)
    return dict(p50_ms=statistics.median(ordered) / 1e6,
                p95_ms=ordered[math.ceil(0.95 * len(ordered)) - 1] / 1e6)


def host_phases(boundary):
    """The loopback host acknowledges the reset or returns the completed snapshot."""
    print(boundary, flush=True)
    return json.loads(sys.stdin.readline())


def measure(conn, rows, commits, pause_ms, target, phases=None):
    name = target.name
    base = target.begin(conn)
    writes, first, second = [], [], []
    if phases:
        phases("begin-case")
    start = time.perf_counter_ns()
    for offset in range(base, base + rows * commits, rows):
        values = ",".join(f"({key},1)" for key in range(offset, offset + rows))
        query = f"INSERT INTO {name} (_id,v) VALUES {values}"
        before = time.perf_counter_ns()
        conn.execute(query)
        writes.append(time.perf_counter_ns() - before)
        if pause_ms is not None:
            if pause_ms:
                time.sleep(pause_ms / 1000)
            for latencies in (first, second):
                before = time.perf_counter_ns()
                result = conn.execute("SELECT 1").fetchone()
                latencies.append(time.perf_counter_ns() - before)
                if result != (1,):
                    raise ValueError(f"unexpected read result {result}")
    elapsed = time.perf_counter_ns() - start
    diagnostics = phases("end-case") if phases else None
    target.check(conn, rows * commits)
    rate = commits * 1e9 / sum(writes)
    report = dict(rows_per_commit=rows, commits=commits, insert=summarize(writes),
                  commits_per_sec=rate, rows_per_sec=rows * rate)
    if pause_ms is not None:
        report.update(pause_ms=pause_ms, first_read=summarize(first), second_read=summarize(second),
                      cycles_per_sec=commits * 1e9 / elapsed)
    if phases:
        report["phases"] = diagnostics
    return report


def runs(names, rounds):
    for index in range(rounds):
        for name in (names if index % 2 == 0 else reversed(names)):
            yield index + 1, name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("env", nargs="+", help="names of environment variables holding connection strings")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--writes", type=int, default=96, help="total independent commits per client-count case")
    parser.add_argument("--samples", type=int, default=32, help="commits per batch-size and read-delay case")
    parser.add_argument("--clients", nargs="+", type=int, default=[1, 4, 8])
    parser.add_argument("--fixed-table", action="store_true", help="reuse one table per server across all cases and rounds")
    parser.add_argument("--host-phases", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    phases = host_phases if args.host_phases else None
    if args.rounds < 1 or args.samples < 1 or not 1 <= min(args.clients) <= max(args.clients) <= args.writes:
        parser.error("require positive rounds and samples, and 1 <= clients <= writes")
    tables = {name: WriteTable() for name in args.env} if args.fixed_table else {}
    # A client close can reach the server after the next case's login. Keep
    # one cohort per server, growing it only as far as the largest case.
    clients = {name: [] for name in args.env}
    with ExitStack() as stack:
        for number, name in runs(args.env, args.rounds):
            def target():
                return tables.get(name) or WriteTable()

            connections = clients[name]
            concurrency = []
            for n in args.clients:
                while len(connections) < n:
                    connections.append(stack.enter_context(connect(name)))
                concurrency.append(scale_on(connections[:n], args.writes, target(), phases))

            conn = connections[0]
            batches = [measure(conn, rows, args.samples, None, target(), phases) for rows in (1, 8, 32)]
            delays = [measure(conn, 1, args.samples, ms, target(), phases) for ms in (0, 10, 30)]
            report = dict(round=number, server=name, concurrency=concurrency, batches=batches, delays=delays)
            if args.fixed_table:
                report.update(table=tables[name].name, visible_rows=tables[name].next_key)
            print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
