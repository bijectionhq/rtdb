#!/usr/bin/env python3
"""Measure parked RTDB deployments and concurrent replay on a disposable loopback cell."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from itertools import count
import json
import math
import os
from pathlib import Path
import tempfile
from threading import Barrier
import time
import uuid

from gateway_recovery_drill import Gateway, retryable_gateway_error
from local_gateway_recovery import LocalCase, directory, start_minio, wait_until, write_document


def open_gateway(gateway):
    def connect():
        try:
            return gateway.connect()
        except Exception as error:
            if not retryable_gateway_error(error, gateway.plan["database"], handshaking=True):
                raise
            return None

    return wait_until(connect, f"Flight session for {gateway.plan['database']}", timeout=30)


def install(fixture, name):
    deployment = str(uuid.uuid4())
    cell = fixture.cells["source"]["id"]

    def request(operation, expected, **fields):
        reply = fixture.regional_request("source", operation, name=name, authority=deployment, **fields)
        if reply["outcome"] == "deferred":
            return None
        assert reply["outcome"] == expected and reply["authority"] == deployment and reply["cell"] == cell, reply
        return reply

    wait_until(lambda: request("admit_install", "admitted", cell=cell, attempt=1), f"installation of {name}", timeout=60)
    binding = wait_until(lambda: request("active_binding", "active_binding"), f"active binding of {name}", timeout=60)
    plan = {**fixture.gateway_plan(fixture.flight), "database": f"{name}@{uuid.UUID(deployment).hex}"}
    return Gateway(plan, 5, uuid.uuid4()), binding["active_incarnation"]


def seed_replay(fixture, name, gateway, incarnation):
    client, options = open_gateway(gateway)
    try:
        checkpointed = gateway.put((client, options), 0, 1)
    finally:
        client.close()
    maintained = json.loads(fixture.command(f"{name}-checkpoint", fixture.multi, "maintain-application",
                                            "--deployment", name, "--node-control", fixture.cells["source"]["control"],
                                            "--cell-secret", fixture.secret))
    assert maintained["manifest"], maintained
    client, options = open_gateway(gateway)
    try:
        suffix = gateway.put((client, options), 0, 2)
        assert checkpointed["incarnation"] == suffix["incarnation"] == incarnation
        assert checkpointed["position"] < suffix["position"]
        return suffix
    finally:
        client.close()


def wake(gateway, suffix, start):
    start.wait(timeout=30)
    before = time.time_ns() / 1_000_000
    started = time.monotonic()
    try:
        rows = gateway.read_rows(suffix)
    except Exception as error:
        if not retryable_gateway_error(error, gateway.plan["database"], handshaking=True):
            raise
        return {"error": str(error)}
    after = time.time_ns() / 1_000_000
    elapsed_ms = (time.monotonic() - started) * 1000
    assert rows == {1: 1 ^ 0x5A5A, 2: 2 ^ 0x5A5A}, rows
    return {"elapsed_ms": elapsed_ms, "window_ms": [before, after]}


def latency(samples):
    if not samples:
        return None
    ordered = sorted(samples)
    return {"samples": len(ordered), "p50_ms": ordered[math.ceil(0.50 * len(ordered)) - 1],
            "p99_ms": ordered[math.ceil(0.99 * len(ordered)) - 1], "max_ms": ordered[-1]}


def sample(gateway, sequence, rate, samples, candidates, *, before_work=None):
    connection = open_gateway(gateway)
    try:
        if before_work is not None:
            before_work()
        with ThreadPoolExecutor(max_workers=max(1, len(candidates))) as pool:
            start = Barrier(1 + len(candidates))
            wakes = [pool.submit(wake, target, suffix, start) for target, suffix in candidates]
            start.wait(timeout=30)
            begin = time.monotonic()
            service_ms = []
            scheduled_ms = []
            commit_windows = []
            commit_errors = Counter()
            for index in range(samples):
                due = begin + index / rate
                time.sleep(max(0, due - time.monotonic()))
                before = time.monotonic()
                before_wall = time.time_ns() / 1_000_000
                try:
                    if connection is None:
                        connection = gateway.connect()
                    gateway.put(connection, 0, next(sequence))
                except Exception as error:
                    if not retryable_gateway_error(error, gateway.plan["database"], handshaking=connection is None):
                        raise
                    commit_errors[str(error)] += 1
                    if connection is not None:
                        connection[0].close()
                        connection = None
                    continue
                commit_windows.append([before_wall, time.time_ns() / 1_000_000])
                after = time.monotonic()
                service_ms.append((after - before) * 1000)
                scheduled_ms.append((after - due) * 1000)
            results = [future.result() for future in wakes]
    finally:
        if connection is not None:
            connection[0].close()
    return {"commit_service": latency(service_ms), "commit_from_scheduled_start": latency(scheduled_ms),
            "commit_attempts": samples, "commit_failures": dict(commit_errors),
            "wake_to_verified_read": latency([wake["elapsed_ms"] for wake in results if "elapsed_ms" in wake]),
            "wake_attempts": len(results), "wake_failures": dict(Counter(wake["error"] for wake in results if "error" in wake)),
            "commit_windows_ms": commit_windows, "wake_windows_ms": [wake["window_ms"] for wake in results if "window_ms" in wake]}


def file_bytes(root):
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def run(fixture, populations, rate, samples, burst):
    source = fixture.cells["source"]
    fixture.case = "cell-scale"
    source["installer"] = fixture.installer
    fixture.configure_journals()
    fixture.tls_and_broker()
    fixture.start_cell("source", fixture.writer_binding, node_options=("--park-after", "10"))
    fixture.start_gateway("source", fixture.writer_binding, install_capacity=populations[-1] + 1)
    foreground, _ = install(fixture, "foreground")
    sequence = count(1)
    previous = 0
    report = []

    def status(phase):
        return json.loads(fixture.command(phase, fixture.multi, "status", "--directory", source["directory"]))

    def is_parked(name):
        record = directory(source["directory"], {"deployment_by_name": {"name": name}})["optional_deployment"]
        return record is not None and record["lifecycle"] == "live" and record["holder"] is None

    for population in populations:
        candidates = []
        for index in range(previous, population):
            name = f"parked-{index}"
            gateway, incarnation = install(fixture, name)
            if len(candidates) < burst:
                candidates.append((name, gateway, seed_replay(fixture, name, gateway, incarnation)))
        waiting = [name for name, _, _ in candidates]
        wait_until(lambda: all(map(is_parked, waiting)), "parked replay candidates", timeout=60)
        before = status(f"population-{population}")
        assert before["deployments"] == 1 + population, before
        assert before["active"] == 0 and before["parked"] == 1 + population, before
        assert before["resident_idle"] == before["quarantined"] == 0, before
        directory_bytes = file_bytes(fixture.root / "source-directory")
        journal_fixture_bytes = file_bytes(fixture.root / "keepers")
        steady = sample(foreground, sequence, rate, samples, [])
        under_wake = sample(foreground, sequence, rate, samples, [(gateway, suffix) for _, gateway, suffix in candidates]) if candidates else None
        report.append({"parked": population, "directory_bytes": directory_bytes,
                       "journal_fixture_bytes": journal_fixture_bytes, "steady": steady, "under_wake": under_wake})
        write_document(fixture.output / f"measurements-{population}.json", report[-1])
        wait_until(lambda: is_parked("foreground") and all(map(is_parked, waiting)), "cell returns to parked", timeout=60)
        previous = population
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-dir", required=True, type=Path, help="Cargo target with the three local recovery fixture binaries")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--parked", nargs="+", type=int, default=[0, 8, 32])
    parser.add_argument("--writes-per-second", type=int, default=20)
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--wake-burst", type=int, default=4)
    args = parser.parse_args()
    if args.parked != sorted(set(args.parked)) or args.parked[0] != 0:
        parser.error("--parked must start at zero and increase")
    if min(args.writes_per_second, args.samples, args.wake_burst) < 1:
        parser.error("--writes-per-second, --samples, and --wake-burst must be positive")
    binaries = tuple(args.target_dir.resolve() / "debug" / binary for binary in
                     ("rtdb", "rtdb-multi", "examples/recovery-keeper-fixture"))
    for binary in binaries:
        if not os.access(binary, os.X_OK):
            parser.error(f"Missing executable {binary}")
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="rtdb-scale-", dir="/tmp") as work, ExitStack() as stack:
        root = Path(work).resolve()
        fixture_root = root / "fixture"
        fixture_root.mkdir(mode=0o700)
        objects, environment = start_minio(stack, root, output, os.environ)
        fixture = LocalCase(fixture_root, output, binaries, objects, environment, stack)
        report = run(fixture, args.parked, args.writes_per_second, args.samples, args.wake_burst)
        write_document(output / "measurements.json", report)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
