"""Measure noisy-neighbor isolation: bulk scan + high-churn writer vs interactive OLTP databases."""
import argparse
import json
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from itertools import count

from temporal_compare import connect, table
from writer_qualification import NS, percentiles


def seed_table(conn, name, rows, payload_bytes):
    payload = "x" * payload_bytes
    for start in range(0, rows, 200):
        end = min(rows, start + 200)
        values = ",".join(f"({key},0,'{payload}')" for key in range(start, end))
        conn.execute(f"INSERT INTO {name} (_id,v,pad) VALUES {values}")


def run_oltp_phase(oltp_envs, oltp_tables, oltp_rows, oltp_clients, seconds,
                   noisy_env=None, noisy_table=None, scan_workers=0, churn_workers=0):
    stop = threading.Event()
    total_workers = oltp_clients + scan_workers + churn_workers
    start = None

    def release():
        nonlocal start
        start = time.perf_counter_ns()

    barrier = threading.Barrier(total_workers, action=release, timeout=30)
    churn_keys = count(oltp_rows + 1_000_000)
    churn_lock = threading.Lock()

    def oltp_worker(index, conn):
        rng = random.Random(0x0179_0001 ^ index)
        db_idx = index % len(oltp_tables)
        tname = oltp_tables[db_idx]
        read_ns = []
        write_ns = []
        barrier.wait()
        deadline = start + seconds * NS
        try:
            while not stop.is_set() and time.perf_counter_ns() < deadline:
                key = rng.randrange(oltp_rows)
                t0 = time.perf_counter_ns()
                if rng.randrange(10) < 8:
                    rows = conn.execute(f"SELECT _id,v FROM {tname} WHERE _id = {key}").fetchall()
                    if len(rows) != 1 or rows[0][0] != key:
                        raise ValueError(f"unexpected OLTP point lookup result: {rows!r}")
                    read_ns.append(time.perf_counter_ns() - t0)
                else:
                    rows = conn.execute(
                        f"UPDATE {tname} SET v = v + 1 WHERE _id = {key} RETURNING _id,v"
                    ).fetchall()
                    if len(rows) != 1 or rows[0][0] != key:
                        raise ValueError(f"unexpected OLTP update result: {rows!r}")
                    write_ns.append(time.perf_counter_ns() - t0)
        except Exception:
            stop.set()
            raise
        return ("oltp", read_ns, write_ns, time.perf_counter_ns())

    def scan_worker(conn):
        scans = 0
        rows_scanned = 0
        barrier.wait()
        deadline = start + seconds * NS
        try:
            while not stop.is_set() and time.perf_counter_ns() < deadline:
                count_rows, = conn.execute(f"SELECT COUNT(*) FROM {noisy_table}").fetchone()
                scans += 1
                rows_scanned += int(count_rows)
        except Exception:
            stop.set()
            raise
        return ("scan", scans, rows_scanned, time.perf_counter_ns())

    def churn_worker(conn):
        writes = 0
        payload = "n" * 512
        barrier.wait()
        deadline = start + seconds * NS
        try:
            while not stop.is_set() and time.perf_counter_ns() < deadline:
                with churn_lock:
                    base = next(churn_keys)
                values = ",".join(f"({base * 16 + off},{off},'{payload}')" for off in range(16))
                conn.execute(f"INSERT INTO {noisy_table} (_id,v,pad) VALUES {values}")
                writes += 1
        except Exception:
            stop.set()
            raise
        return ("churn", writes, 0, time.perf_counter_ns())

    with ExitStack() as stack, ThreadPoolExecutor(total_workers) as pool:
        futures = []
        for idx in range(oltp_clients):
            conn = stack.enter_context(connect(oltp_envs[idx % len(oltp_envs)]))
            futures.append(pool.submit(oltp_worker, idx, conn))
        for _ in range(scan_workers):
            conn = stack.enter_context(connect(noisy_env))
            futures.append(pool.submit(scan_worker, conn))
        for _ in range(churn_workers):
            conn = stack.enter_context(connect(noisy_env))
            futures.append(pool.submit(churn_worker, conn))
        results = [fut.result() for fut in futures]

    elapsed = max(item[3] for item in results) - start
    oltp_reads = [ns for kind, r, _, _ in results if kind == "oltp" for ns in r]
    oltp_writes = [ns for kind, _, w, _ in results if kind == "oltp" for ns in w]
    scans_completed = sum(a for kind, a, _, _ in results if kind == "scan")
    rows_scanned = sum(b for kind, _, b, _ in results if kind == "scan")
    churn_commits = sum(a for kind, a, _, _ in results if kind == "churn")

    return dict(
        seconds=seconds,
        elapsed_sec=elapsed / NS,
        oltp_clients=oltp_clients,
        oltp_reads=len(oltp_reads),
        oltp_writes=len(oltp_writes),
        oltp_reads_per_sec=len(oltp_reads) * NS / elapsed,
        oltp_commits_per_sec=len(oltp_writes) * NS / elapsed,
        oltp_read_latency=percentiles(oltp_reads),
        oltp_write_latency=percentiles(oltp_writes),
        noisy_scan_workers=scan_workers,
        noisy_churn_workers=churn_workers,
        noisy_scans_completed=scans_completed,
        noisy_rows_scanned=rows_scanned,
        noisy_churn_commits=churn_commits,
        noisy_churn_commits_per_sec=churn_commits * NS / elapsed,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("noisy_env", help="environment variable holding the noisy-neighbor database DSN")
    parser.add_argument("oltp_envs", nargs="+", help="environment variables holding interactive OLTP database DSNs")
    parser.add_argument("--seconds", type=int, default=int(os.environ.get("RTDB_NOISY_SECONDS", "15")))
    parser.add_argument("--oltp-clients", type=int, default=int(os.environ.get("RTDB_NOISY_OLTP_CLIENTS", "8")))
    parser.add_argument("--oltp-rows", type=int, default=int(os.environ.get("RTDB_NOISY_OLTP_ROWS", "500")))
    parser.add_argument("--noisy-rows", type=int, default=int(os.environ.get("RTDB_NOISY_ROWS", "4000")))
    parser.add_argument("--scan-workers", type=int, default=int(os.environ.get("RTDB_NOISY_SCAN_WORKERS", "2")))
    parser.add_argument("--churn-workers", type=int, default=int(os.environ.get("RTDB_NOISY_CHURN_WORKERS", "2")))
    args = parser.parse_args()
    if args.seconds < 1 or args.oltp_clients < 1 or args.oltp_rows < 1 or args.noisy_rows < 1:
        parser.error("require positive duration, client count, and row counts")
    if args.scan_workers < 0 or args.churn_workers < 0 or (args.scan_workers + args.churn_workers) == 0:
        parser.error("require at least one noisy scan or churn worker")

    noisy_table = table()
    with connect(args.noisy_env) as conn:
        seed_table(conn, noisy_table, args.noisy_rows, payload_bytes=256)

    oltp_tables = []
    for env in args.oltp_envs:
        name = table()
        with connect(env) as conn:
            seed_table(conn, name, args.oltp_rows, payload_bytes=64)
        oltp_tables.append(name)

    baseline = run_oltp_phase(
        args.oltp_envs, oltp_tables, args.oltp_rows, args.oltp_clients, args.seconds,
    )
    under_noise = run_oltp_phase(
        args.oltp_envs, oltp_tables, args.oltp_rows, args.oltp_clients, args.seconds,
        noisy_env=args.noisy_env, noisy_table=noisy_table,
        scan_workers=args.scan_workers, churn_workers=args.churn_workers,
    )

    def ratio(a, b):
        if not a or not b or b["p99_ms"] == 0:
            return None
        return a["p99_ms"] / b["p99_ms"]

    report = dict(
        scenario="noisy_neighbor",
        noisy_env=args.noisy_env,
        oltp_envs=args.oltp_envs,
        baseline=baseline,
        under_noise=under_noise,
        oltp_read_p99_ratio=ratio(under_noise["oltp_read_latency"], baseline["oltp_read_latency"]),
        oltp_write_p99_ratio=ratio(under_noise["oltp_write_latency"], baseline["oltp_write_latency"]),
    )
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
