"""Measure commit and first-read latency on isolated pgwire databases."""
import argparse
import json
import math
import statistics
import time

from temporal_compare import connect, scale, table


def summarize(samples_ns):
    ordered = sorted(samples_ns)
    return dict(p50_ms=statistics.median(ordered) / 1e6,
                p95_ms=ordered[math.ceil(0.95 * len(ordered)) - 1] / 1e6)


def measure(conn, rows, commits, pause_ms):
    name = table()
    conn.execute(f"INSERT INTO {name} (_id,v) VALUES (-1,0)")
    writes, first, second = [], [], []
    for offset in range(0, rows * commits, rows):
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
    count, = conn.execute(f"SELECT COUNT(*) FROM {name} WHERE v = 1").fetchone()
    if count != rows * commits:
        raise ValueError(f"{count} visible rows, expected {rows * commits}")
    report = dict(rows_per_commit=rows, commits=commits, insert=summarize(writes))
    if pause_ms is None:
        report.update(rows_per_sec=count * 1e9 / sum(writes))
    else:
        report.update(pause_ms=pause_ms, first_read=summarize(first), second_read=summarize(second))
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
    args = parser.parse_args()
    if args.rounds < 1 or args.samples < 1 or args.writes < 8:
        parser.error("require positive rounds and samples, and at least eight writes")
    for number, name in runs(args.env, args.rounds):
        concurrency = [scale(name, n, args.writes) for n in (1, 4, 8)]
        with connect(name) as conn:
            batches = [measure(conn, rows, args.samples, None) for rows in (1, 8, 32)]
            delays = [measure(conn, 1, args.samples, ms) for ms in (0, 10, 30)]
        print(json.dumps(dict(round=number, server=name, concurrency=concurrency,
                              batches=batches, delays=delays)), flush=True)


if __name__ == "__main__":
    main()
