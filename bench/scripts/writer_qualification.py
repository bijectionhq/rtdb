"""Qualify single-row pgwire workloads on one disposable RTDB table."""
import argparse
import json
import os
import random
import threading
import time
from bisect import bisect_left, bisect_right
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, field
from enum import Enum, auto
from itertools import count

from psycopg.errors import SerializationFailure

from commit_profile import host_phases
from temporal_compare import WriteTable, connect, scale, table


FINE = (1, 2, 3, 4, 5, 6, 7, 8, 12, 16, 20, 24, 28, 32, 40, 48, 56, 64,
        72, 80, 88, 96, 112, 128, 144, 160, 192, 224, 256)
OPERATING_POINTS = (8, 16, 32, 48, 64, 96)
NS = 1_000_000_000


@dataclass(frozen=True, slots=True)
class Sample:
    start: int
    end: int
    value: int


@dataclass
class Batch:
    writes: list[Sample] = field(default_factory=list)
    reads: list[Sample] = field(default_factory=list)
    conflicts: list[int] = field(default_factory=list)


class Role(Enum):
    READER = auto()
    WRITER = auto()
    CONTENDER = auto()


def percentiles(latencies):
    ordered = sorted(latencies)
    if not ordered:
        return None
    return {f"p{p}_ms": ordered[(len(ordered) * p - 1) // 100] / 1e6
            for p in (50, 95, 99)}


def insert_worker(conn, name, keys, lock):
    def insert(batch):
        with lock:
            key = next(keys)
        query = f"INSERT INTO {name} (_id,v) VALUES ({key},1)"
        start = time.perf_counter_ns()
        conn.execute(query)
        batch.writes.append(Sample(start, time.perf_counter_ns(), key))

    return insert


def session_conflict(error):
    try:
        detail = json.loads(error.diag.message_detail or "{}")
    except json.JSONDecodeError:
        return False
    return isinstance(detail, dict) and detail.get("code") == "rtdb.session/serialization-failure"


def counter_worker(conn, name, key, role):
    query = (f"SELECT _id,v FROM {name} WHERE _id = {key}" if role is Role.READER else
             f"UPDATE {name} SET v = v + 1 WHERE _id = {key} RETURNING _id,v")

    def request(batch):
        start = time.perf_counter_ns()
        try:
            rows = conn.execute(query).fetchall()
        except SerializationFailure as error:
            elapsed = time.perf_counter_ns() - start
            if role is not Role.CONTENDER or not session_conflict(error):
                raise
            batch.conflicts.append(elapsed)
            return
        end = time.perf_counter_ns()
        if (len(rows) != 1 or len(rows[0]) != 2 or rows[0][0] != key
                or any(type(value) is not int for value in rows[0])):
            raise ValueError(f"{query} returned {rows!r}")
        samples = batch.reads if role is Role.READER else batch.writes
        samples.append(Sample(start, end, rows[0][1]))

    return request


def window(workers, seconds, phases):
    """Release connected workers together and drain every operation begun before the deadline."""
    def release():
        nonlocal start
        if phases:
            phases("begin-case")
        start = time.perf_counter_ns()

    start = None
    barrier = threading.Barrier(len(workers), action=release, timeout=30)
    stop = threading.Event()

    def worker(request):
        batch = Batch()
        barrier.wait()
        deadline = start + seconds * NS
        try:
            while not stop.is_set() and time.perf_counter_ns() < deadline:
                request(batch)
        except Exception:
            stop.set()
            raise
        return batch, time.perf_counter_ns()

    with ThreadPoolExecutor(len(workers)) as pool:
        results = list(pool.map(worker, workers))
    diagnostics = phases("end-case") if phases else None
    elapsed = max(end for _, end in results) - start
    batches = [batch for batch, _ in results]
    if any(not (b.writes or b.reads or b.conflicts) for b in batches):
        raise ValueError("a client missed the entire measurement window")
    writes = [s.end - s.start for b in batches for s in b.writes]
    reads = [s.end - s.start for b in batches for s in b.reads]
    conflicts = [ns for b in batches for ns in b.conflicts]
    if not writes:
        raise ValueError("no successful commits")
    report = dict(clients=len(workers), seconds=seconds, elapsed_sec=elapsed / NS,
                  writes=len(writes), reads=len(reads), serialization_failures=len(conflicts),
                  write_attempts=len(writes) + len(conflicts),
                  commits_per_sec=len(writes) * NS / elapsed, reads_per_sec=len(reads) * NS / elapsed,
                  write_latency=percentiles(writes), read_latency=percentiles(reads),
                  conflict_latency=percentiles(conflicts))
    if phases:
        report["phases"] = diagnostics
    return batches, report


def check_increments(initial, writes):
    """In counter order, no call can finish before a preceding call has even started."""
    latest_start = 0
    for value, sample in enumerate(writes, initial + 1):
        if sample.value != value or sample.end < latest_start:
            raise ValueError(f"expected ordered increment {value}, got {sample}")
        latest_start = max(latest_start, sample.start)
    return initial + len(writes)


def check_reads(initial, writes, reads):
    """One sequential writer per key makes both endpoint lists sorted."""
    starts = [s.start for s in writes]
    ends = [s.end for s in writes]
    previous = initial
    for read in reads:
        floor = max(previous, initial + bisect_left(ends, read.start))
        ceiling = initial + bisect_right(starts, read.end)
        if not floor <= read.value <= ceiling:
            raise ValueError(f"read {read.value} outside [{floor}, {ceiling}]")
        previous = read.value


def check_counters(conn, name, expected):
    rows = conn.execute(f"SELECT _id,v FROM {name} ORDER BY _id").fetchall()
    wanted = list(enumerate(expected))
    if rows != wanted:
        raise ValueError(f"visible counters {rows!r}, expected {wanted!r}")


def counter_case(env, name, workload, clients, expected, seconds, phases):
    readers = clients // 2 if workload == "mixed" else 0
    writers = clients - readers
    if workload == "hot-key":
        assignments = [(Role.CONTENDER, 0)] * writers
    else:
        assignments = [(Role.WRITER, key) for key in range(writers)]
        assignments.extend((Role.READER, key) for key in range(readers))
    with ExitStack() as stack:
        workers = [counter_worker(stack.enter_context(connect(env)), name, key, role)
                   for role, key in assignments]
        batches, report = window(workers, seconds, phases)
    if workload == "hot-key":
        writes = sorted((s for batch in batches for s in batch.writes), key=lambda s: s.value)
        expected[0] = check_increments(expected[0], writes)
    else:
        for key, batch in enumerate(batches[:writers]):
            if key < readers:
                check_reads(expected[key], batch.writes, batches[key + writers].reads)
            expected[key] = check_increments(expected[key], batch.writes)
    with connect(env) as conn:
        check_counters(conn, name, expected)
    return dict(report, table=name, writers=writers, readers=readers,
                visible_rows=len(expected), counters=expected.copy())


def counters(env, workload, clients, seconds, phases):
    name = table()
    keys = {"mixed": (max(clients) + 1) // 2, "disjoint": max(clients), "hot-key": 1}
    expected = [0] * keys[workload]
    with connect(env) as conn:
        values = ",".join(f"({key},0)" for key in range(len(expected)))
        conn.execute(f"INSERT INTO {name} (_id,v) VALUES {values}")
        check_counters(conn, name, expected)
    for n in clients:
        yield counter_case(env, name, workload, n, expected, seconds, phases)


def duration_case(env, clients, seconds, target, phases):
    with ExitStack() as stack:
        connections = [stack.enter_context(connect(env)) for _ in range(clients)]
        keys = count(target.begin(connections[0]))
        lock = threading.Lock()
        workers = [insert_worker(conn, target.name, keys, lock) for conn in connections]
        _, report = window(workers, seconds, phases)
        target.check(connections[0], report["writes"])
        return report


def inserts(env, measure, clients, amount, phases):
    target = WriteTable()
    for n in clients:
        report = measure(env, n, amount, target, phases)
        yield dict(report, table=target.name, visible_rows=target.next_key)


class ZipfSampler:
    """Deterministic inverse-CDF Zipf(alpha) sampler over ranks 0..n-1."""

    def __init__(self, n, alpha=1.1):
        if n < 1:
            raise ValueError("Zipf key count must be positive")
        if alpha <= 0.0:
            raise ValueError("Zipf alpha must be positive")
        self.n = n
        self.alpha = alpha
        weights = [1.0 / ((rank + 1) ** alpha) for rank in range(n)]
        total = sum(weights)
        cumulative = []
        running = 0.0
        for weight in weights:
            running += weight / total
            cumulative.append(running)
        cumulative[-1] = 1.0
        self.cdf = cumulative

    def sample(self, rng):
        return bisect_left(self.cdf, rng.random())


def zipf99_worker(conn, name, sampler, hot_count, read_pct, mode, seed):
    """Mix true Zipf(alpha=1.1) and 99/1 bimodal hot-key reads/writes with conflict handling."""
    rng = random.Random(seed)
    cold_count = sampler.n - hot_count
    stats = dict(hot_ops=0, cold_ops=0)

    def pick_key():
        use_bimodal = mode == "bimodal" or (mode == "hybrid" and rng.random() < 0.5)
        if use_bimodal:
            if rng.random() < 0.99 or cold_count == 0:
                return rng.randrange(hot_count)
            return hot_count + rng.randrange(cold_count)
        return sampler.sample(rng)

    def request(batch):
        key = pick_key()
        if key < hot_count:
            stats["hot_ops"] += 1
        else:
            stats["cold_ops"] += 1
        is_read = rng.randrange(100) < read_pct
        query = (f"SELECT _id,v FROM {name} WHERE _id = {key}" if is_read else
                 f"UPDATE {name} SET v = v + 1 WHERE _id = {key} RETURNING _id,v")
        start = time.perf_counter_ns()
        try:
            rows = conn.execute(query).fetchall()
        except SerializationFailure as error:
            elapsed = time.perf_counter_ns() - start
            if is_read or not session_conflict(error):
                raise
            batch.conflicts.append(elapsed)
            return
        end = time.perf_counter_ns()
        if (len(rows) != 1 or len(rows[0]) != 2 or rows[0][0] != key
                or any(type(value) is not int for value in rows[0])):
            raise ValueError(f"{query} returned {rows!r}")
        samples = batch.reads if is_read else batch.writes
        samples.append(Sample(start, end, key))

    request.stats = stats
    return request


def zipf99_case(env, name, clients, key_count, alpha, read_pct, mode, expected_total, seconds, phases):
    sampler = ZipfSampler(key_count, alpha=alpha)
    hot_count = max(1, key_count // 100)
    with ExitStack() as stack:
        workers = [
            zipf99_worker(stack.enter_context(connect(env)), name, sampler, hot_count,
                          read_pct, mode, seed=0x51A7_9901 ^ (clients << 16) ^ idx)
            for idx in range(clients)
        ]
        _, report = window(workers, seconds, phases)
    hot_ops = sum(worker.stats["hot_ops"] for worker in workers)
    cold_ops = sum(worker.stats["cold_ops"] for worker in workers)
    new_total = expected_total + report["writes"]
    with connect(env) as conn:
        rows = conn.execute(f"SELECT COUNT(*), SUM(v) FROM {name}").fetchall()
        if len(rows) != 1 or rows[0][0] != key_count or rows[0][1] != new_total:
            raise ValueError(f"zipf99 conservation failed: got {rows!r}, expected ({key_count}, {new_total})")
    total_ops = hot_ops + cold_ops
    return new_total, dict(
        report, table=name, key_count=key_count, hot_key_count=hot_count,
        zipf_alpha=alpha, zipf_mode=mode, read_pct=read_pct,
        hot_ops=hot_ops, cold_ops=cold_ops,
        hot_key_fraction=(hot_ops / total_ops) if total_ops else 0.0,
        visible_rows=key_count, total_counter_sum=new_total,
    )


def zipf99(env, clients, seconds, phases, key_count, alpha, read_pct, mode):
    name = table()
    with connect(env) as conn:
        for start in range(0, key_count, 200):
            end = min(key_count, start + 200)
            values = ",".join(f"({key},0)" for key in range(start, end))
            conn.execute(f"INSERT INTO {name} (_id,v) VALUES {values}")
    expected_total = 0
    for n in clients:
        expected_total, report = zipf99_case(
            env, name, n, key_count, alpha, read_pct, mode, expected_total, seconds, phases
        )
        yield report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("env", help="environment variable holding the disposable database DSN")
    choices = ["fine", "duration", "mixed", "disjoint", "hot-key", "zipf99"]
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--fixed-table", choices=choices)
    group.add_argument("--workload", choices=choices)
    parser.add_argument("--host-phases", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    phases = host_phases if args.host_phases else None
    workload = args.fixed_table or args.workload
    clients = FINE if workload == "fine" else OPERATING_POINTS
    try:
        if "RTDB_QUALIFY_CLIENTS" in os.environ:
            counts = os.environ["RTDB_QUALIFY_CLIENTS"]
            clients = range(1, 257) if counts == "all" and workload == "fine" else tuple(map(int, counts.split()))
        if workload == "fine":
            writes = int(os.environ.get("RTDB_QUALIFY_WRITES", "1024"))
        else:
            seconds = int(os.environ.get("RTDB_QUALIFY_SECONDS", "30"))
        zipf_keys = int(os.environ.get("RTDB_QUALIFY_ZIPF_KEYS", "1000"))
        zipf_alpha = float(os.environ.get("RTDB_QUALIFY_ZIPF_ALPHA", "1.1"))
        zipf_read_pct = int(os.environ.get("RTDB_QUALIFY_ZIPF_READ_PCT", "80"))
        zipf_mode = os.environ.get("RTDB_QUALIFY_ZIPF_MODE", "hybrid")
    except ValueError as error:
        parser.error(str(error))
    minimum = 2 if workload in ("mixed", "hot-key") else 1
    if not clients or min(clients) < minimum or max(clients) > 256:
        parser.error(f"require {minimum} to 256 clients per case")
    if workload == "fine":
        if writes < max(clients):
            parser.error("require at least one fine-sweep write per client")
        cases = inserts(args.env, scale, clients, writes, phases)
    elif seconds < 1:
        parser.error("require a positive duration")
    elif workload == "duration":
        cases = inserts(args.env, duration_case, clients, seconds, phases)
    elif workload == "zipf99":
        if zipf_keys < 1 or zipf_alpha <= 0.0 or not 0 <= zipf_read_pct < 100 or zipf_mode not in ("zipf", "bimodal", "hybrid"):
            parser.error("invalid zipf99 parameters")
        cases = zipf99(args.env, clients, seconds, phases, zipf_keys, zipf_alpha, zipf_read_pct, zipf_mode)
    else:
        cases = counters(args.env, workload, clients, seconds, phases)
    for number, case in enumerate(cases, 1):
        if phases and case["phases"]["keeper"]["failures"] != 0:
            raise ValueError(f"case {number} failed WAL sync validation: {case['phases']['keeper']}")
        print(json.dumps(dict(round=number, server=args.env, workload=workload, **case)), flush=True)


if __name__ == "__main__":
    main()
