"""Measure barrier-synchronized cold hydration storms across one or more RTDB databases."""
import argparse
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg

from temporal_compare import connect, table
from writer_qualification import NS, percentiles


def seed_databases(envs, seed_rows):
    tables = []
    for env in envs:
        name = table()
        with connect(env) as conn:
            for start in range(0, seed_rows, 200):
                end = min(seed_rows, start + 200)
                values = ",".join(f"({key},{key})" for key in range(start, end))
                conn.execute(f"INSERT INTO {name} (_id,v) VALUES {values}")
        tables.append((env, name))
    return tables


def run_wave(targets, burst_per_db, seed_rows, timeout_secs):
    total_workers = len(targets) * burst_per_db
    barrier = threading.Barrier(total_workers, timeout=max(30, timeout_secs))
    wave_start = None

    def worker(env, tname, key):
        nonlocal wave_start
        barrier.wait()
        t0 = time.perf_counter_ns()
        if wave_start is None:
            wave_start = t0
        try:
            with connect(env) as conn:
                rows = conn.execute(f"SELECT _id,v FROM {tname} WHERE _id = {key}").fetchall()
                if len(rows) != 1 or rows[0] != (key, key):
                    return ("error", time.perf_counter_ns() - t0, f"unexpected row {rows!r}")
            return ("ok", time.perf_counter_ns() - t0, None)
        except psycopg.Error as error:
            return ("error", time.perf_counter_ns() - t0, str(error))

    with ThreadPoolExecutor(total_workers) as pool:
        futures = []
        for env, tname in targets:
            for idx in range(burst_per_db):
                key = (idx * 37) % seed_rows
                futures.append(pool.submit(worker, env, tname, key))
        outcomes = [fut.result(timeout=timeout_secs) for fut in futures]

    ok_ns = [ns for status, ns, _ in outcomes if status == "ok"]
    errors = [msg for status, _, msg in outcomes if status != "ok"]
    return dict(
        offered=total_workers,
        completed=len(ok_ns),
        errors=len(errors),
        first_error=errors[0] if errors else None,
        latency=percentiles(ok_ns),
        max_ms=(max(ok_ns) / 1e6) if ok_ns else None,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("envs", nargs="+", help="environment variables holding cold target database DSNs")
    parser.add_argument("--burst-per-db", type=int, default=int(os.environ.get("RTDB_STORM_BURST_PER_DB", "8")))
    parser.add_argument("--seed-rows", type=int, default=int(os.environ.get("RTDB_STORM_SEED_ROWS", "200")))
    parser.add_argument("--settle-secs", type=float, default=float(os.environ.get("RTDB_STORM_SETTLE_SECS", "0")))
    parser.add_argument("--timeout-secs", type=int, default=int(os.environ.get("RTDB_STORM_TIMEOUT_SECS", "30")))
    args = parser.parse_args()
    if args.burst_per_db < 1 or args.seed_rows < 1 or args.timeout_secs < 1 or args.settle_secs < 0:
        parser.error("require positive burst, seed rows, timeout, and non-negative settle delay")

    targets = seed_databases(args.envs, args.seed_rows)
    if args.settle_secs > 0:
        time.sleep(args.settle_secs)

    cold_wave = run_wave(targets, args.burst_per_db, args.seed_rows, args.timeout_secs)
    warm_wave = run_wave(targets, args.burst_per_db, args.seed_rows, args.timeout_secs)

    report = dict(
        scenario="cold_wake_storm",
        databases=len(targets),
        burst_per_db=args.burst_per_db,
        seed_rows=args.seed_rows,
        cold_wave=cold_wave,
        warm_wave=warm_wave,
    )
    print(json.dumps(report), flush=True)
    if cold_wave["errors"] or warm_wave["errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
