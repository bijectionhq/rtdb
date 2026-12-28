#!/usr/bin/env python3
"""Paired same-host budget benchmark comparing a baseline RTDB binary against a candidate RTDB binary."""

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from statistics import median

from budget_fixture import (
    ACCOUNT_COLUMNS, BATCH_ROWS, BENCHMARK_PASSWORD, CASES, COHORTS, ENGINE_BYTES, NATIVE_CACHE_BYTES,
    QUERY_BYTES, REGIONS, REGIONS_SQL, SAMPLES, SMALL_SQL, WARMUPS, dataset, server_configuration,
)

REPOSITORY = Path(__file__).resolve().parents[2]
ROLES = ("baseline", "candidate")
ENGINES = ROLES
REPETITIONS = 2
PORTS = (35432, 33000)
READY_SQL = "SELECT 1"
DEFAULT_MAX_LATENCY_RATIO = 1.05


class ProcessCancelled(BaseException):
    pass


def _cell(value):
    if value is None:
        return {"kind": "null"}
    if isinstance(value, bool):
        return {"kind": "bool", "value": value}
    if isinstance(value, int):
        return {"kind": "integer", "value": str(value)}
    if isinstance(value, float):
        return {"kind": "float", "value": repr(value)}
    if isinstance(value, Decimal):
        return {"kind": "decimal", "value": str(value)}
    if isinstance(value, str):
        return {"kind": "text", "value": value}
    if isinstance(value, (bytes, bytearray)):
        return {"kind": "bytes", "value": bytes(value).hex()}
    if isinstance(value, dt.datetime):
        return {"kind": "timestamp", "value": value.isoformat()}
    if isinstance(value, dt.date):
        return {"kind": "date", "value": value.isoformat()}
    if isinstance(value, (list, tuple)):
        return {"kind": "list", "value": [_cell(item) for item in value]}
    if isinstance(value, dict):
        return {"kind": "struct", "value": {str(k): _cell(v) for k, v in sorted(value.items())}}
    return {"kind": "text", "value": str(value)}


def rows(records):
    return [[_cell(cell) for cell in record] for record in records]


def digest(path):
    hasher = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def write_json(path, payload):
    Path(path).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def input_receipt(paths):
    return [{"path": str(path), "sha256": digest(path)} for path in paths]


def verify_inputs(records):
    for record in records:
        if digest(record["path"]) != record["sha256"]:
            raise ValueError(f"benchmark input changed during execution: {record['path']}")


def terminate(process, grace=60):
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=10)


class _CancellationOwner:
    def __init__(self):
        self._armed = False
        self._cleaning = False

    def arm(self):
        self._armed = True

    def begin_cleanup(self):
        self._cleaning = True


@contextmanager
def owned_cancellation(deferred=False):
    owner = _CancellationOwner()
    if not deferred:
        owner.arm()
    yield owner


def connect(database=None, user=None):
    import psycopg
    from psycopg.types.numeric import Int8Dumper
    from psycopg.types.string import StrDumper, TextLoader

    dbname = database or os.environ.get("PG_DATABASE", "rtdb")
    username = user or os.environ.get("PG_USER", "rtdb")
    connection = psycopg.connect(
        host="127.0.0.1", port=PORTS[0], user=username, dbname=dbname, password=BENCHMARK_PASSWORD,
        autocommit=True, connect_timeout=2, sslmode="disable", gssencmode="disable",
        options="", client_encoding="UTF8",
    )
    connection.adapters.register_dumper(int, Int8Dumper)
    connection.adapters.register_dumper(str, StrDumper)
    connection.adapters.register_loader("interval", TextLoader)
    return connection


@contextmanager
def deadline(connection, process, seconds):
    finished, expired = threading.Event(), threading.Event()

    def cancel():
        expired.set()
        try:
            connection.cancel_safe(timeout=5)
        except Exception:
            pass
        if not finished.wait(5) and process.poll() is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass

    timer = threading.Timer(seconds, cancel)
    timer.start()
    try:
        yield expired
    finally:
        finished.set()
        timer.cancel()
        timer.join()


def diagnostics(error):
    diag = getattr(error, "diag", None)
    fields = ("severity", "severity_nonlocalized", "message_primary", "message_detail", "message_hint",
              "statement_position", "internal_position", "internal_query", "context", "schema_name",
              "table_name", "column_name", "datatype_name", "constraint_name", "source_file",
              "source_line", "source_function")
    return {"type": type(error).__name__, "sqlstate": getattr(error, "sqlstate", None), "message": str(error),
            "fields": {key: value for key in fields if (value := getattr(diag, key, None)) is not None}}


def observe(connection, process, sql, timeout, *, parameters=None, prepare=False):
    outcome = {"sql": sql}
    with connection.cursor() as cursor, deadline(connection, process, timeout) as expired:
        start = time.perf_counter_ns()
        try:
            cursor.execute(sql, parameters, prepare=prepare)
            actual = cursor.fetchall()
        except Exception as error:
            outcome["error"] = diagnostics(error)
        elapsed = time.perf_counter_ns() - start
        if "error" not in outcome:
            try:
                outcome.update(rows=rows(actual), row_count=len(actual), command_tag=cursor.statusmessage,
                               columns=[{"name": col.name, "oid": col.type_code} for col in cursor.description])
            except Exception as error:
                outcome["error"] = diagnostics(error)
    outcome.update(elapsed_ns=elapsed, timeout=expired.is_set(), connection_broken=connection.broken,
                   server_exit=process.poll())
    return outcome


def matches(case, observation):
    return (not observation.get("timeout") and not observation.get("connection_broken")
            and observation.get("server_exit") is None and "error" not in observation
            and observation.get("rows") == rows(case["rows"])
            and [column["oid"] for column in observation.get("columns", [])] == case["oids"])


def row_digest(batches):
    content = hashlib.sha256()
    count = 0
    for batch in batches:
        for values in batch:
            normalized = [value.astimezone(dt.timezone.utc) if isinstance(value, dt.datetime) and value.tzinfo else value
                          for value in values]
            row, = rows([normalized])
            content.update(json.dumps(row, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8"))
            content.update(b"\n")
            count += 1
    return {"rows": count, "sha256": content.hexdigest()}


def seed(connection, process, scale):
    customers, accounts = dataset(scale)
    table = f"acc{scale}"

    def insert(name, columns, records):
        values = ", ".join(["%s"] * len(columns))
        sql = f"INSERT INTO {name} ({', '.join(columns)}) VALUES ({values})"
        for offset in range(0, len(records), BATCH_ROWS):
            with deadline(connection, process, 120) as timed_out, connection.transaction(), connection.cursor() as cursor:
                cursor.executemany(sql, records[offset:offset + BATCH_ROWS])
            if timed_out.is_set():
                raise TimeoutError(f"setup timed out for {name} at offset {offset}")

    with deadline(connection, process, 600) as timed_out:
        for sql in (SMALL_SQL, REGIONS_SQL):
            connection.execute(sql)
    if timed_out.is_set():
        raise TimeoutError("small/regions setup timed out")
    insert(f"cust{scale}", ("_id", "name", "tier"), customers)
    insert(table, ACCOUNT_COLUMNS, accounts)
    with deadline(connection, process, 600) as timed_out, connection.cursor() as cursor:
        cursor.execute(f"INSERT INTO nt{scale} (_id, obj, grp) "
                       f"SELECT _id, {{k: _id % 1000, t: ts}} AS obj, _id % 1000 AS grp FROM {table}")
    if timed_out.is_set():
        raise TimeoutError("nested timestamp setup timed out")
    checks = {}
    with deadline(connection, process, 300) as timed_out, connection.cursor() as cursor:
        for name, columns, records in (
            (table, ACCOUNT_COLUMNS, accounts),
            (f"cust{scale}", ("_id", "name", "tier"), customers),
            ("small", ("_id", "label"), [(i, f"L{i % 10}") for i in range(100)]),
            ("regions", ("_id", "rzone"), sorted((region, region.split("-")[0]) for region in REGIONS)),
        ):
            cursor.execute(f"SELECT {', '.join(columns)} FROM {name} ORDER BY _id", prepare=False)
            checks[name] = {"actual": row_digest(iter(lambda: cursor.fetchmany(BATCH_ROWS), [])),
                            "expected": row_digest([records])}
        cursor.execute(f"SELECT COUNT(*) FROM nt{scale}", prepare=False)
        checks[f"nt{scale}"] = {"actual": cursor.fetchone()[0], "expected": scale}
    if timed_out.is_set():
        raise TimeoutError("readback verification timed out")
    return checks


def allocator_limits(connection, process, receipt):
    with deadline(connection, process, 5) as expired:
        gauges = connection.execute(
            "SELECT tags, value FROM xt.metrics_gauges WHERE name = 'rtdb.allocator.memory.limit'",
            prepare=False,
        ).fetchall()
    if expired.is_set():
        raise TimeoutError("allocator limit query timed out")
    receipt.write_text(json.dumps(gauges, allow_nan=False) + "\n")
    return parse_allocator_limits(gauges)


def parse_allocator_limits(gauges):
    selected = {}
    for tags, value in gauges:
        key = tags.get("allocator")
        if key not in ("query", "memory-cache"):
            continue
        if key in selected:
            raise ValueError(f"multiple allocator limit metrics for {key}")
        value = float(value)
        if not value.is_integer() or value <= 0:
            raise ValueError(f"invalid allocator limit for {key}")
        selected[key] = int(value)
    return selected


def expected_limits(_role=None):
    return {"query": QUERY_BYTES, "memory-cache": NATIVE_CACHE_BYTES}


@contextmanager
def observe_spill(root, _role=None):
    stopped = threading.Event()
    pattern = ".tmp*/.tmp*"
    preexisting = set(root.glob(pattern))
    receipt = {"nonempty_files": {}, "error": None,
               "preexisting_files": sorted(str(path.relative_to(root)) for path in preexisting)}

    def sample():
        try:
            while not stopped.is_set():
                for path in root.glob(pattern):
                    if path in preexisting:
                        continue
                    try:
                        size = path.stat().st_size
                    except FileNotFoundError:
                        continue
                    if size > 0:
                        name = str(path.relative_to(root))
                        receipt["nonempty_files"][name] = max(size, receipt["nonempty_files"].get(name, 0))
                stopped.wait(0.02)
        except OSError as error:
            receipt["error"] = str(error)

    observer = threading.Thread(target=sample)
    observer.start()
    try:
        yield receipt
    finally:
        stopped.set()
        observer.join()


def analysis_column(observation, name):
    columns = [column["name"] for column in observation.get("columns", [])]
    if name not in columns:
        return []
    index = columns.index(name)
    return [row[index] for row in observation.get("rows", [])]


def analyze_peak(observation):
    values = analysis_column(observation, "query_peak_memory_bytes")
    if not values or any(cell["kind"] != "integer" for cell in values):
        return None
    return max(int(cell["value"]) for cell in values)


def start_ready(process):
    import psycopg

    end = time.monotonic() + 180
    while time.monotonic() < end:
        if process.poll() is not None:
            raise RuntimeError(f"server exited before readiness ({process.returncode})")
        try:
            connection = connect()
        except psycopg.OperationalError:
            time.sleep(0.1)
            continue
        try:
            outcome = observe(connection, process, READY_SQL, 5)
            if outcome.get("rows") != rows([[1]]) or outcome["timeout"]:
                raise RuntimeError(f"readiness query failed: {outcome}")
            return connection
        except BaseException:
            connection.close()
            raise
    raise TimeoutError("server did not become ready")


def config_command(role, args, config, spill, *, ready_file=None):
    environment = {"PATH": os.defpath, "LANG": "C.UTF-8", "TZ": "UTC", "TMPDIR": str(spill)}
    binary = args.baseline if role == "baseline" else args.candidate
    command = [str(binary), "run", "--config", str(config)]
    if ready_file is not None:
        command.extend(["--ready-file", str(ready_file)])
    return command, environment


def execute_cases(connection, process, role, cases, spill, report):
    for phase, repetitions in (("warmups", WARMUPS), ("samples", SAMPLES)):
        for case in cases:
            observations = report["cases"][case["id"]][phase]
            for _ in range(repetitions):
                observations.append(observe(connection, process, case["sql"], case["timeout"]))
    for case in cases:
        result = report["cases"][case["id"]]
        result["plan"] = observe(connection, process, "EXPLAIN " + case["sql"], case["timeout"])
        if case["id"] == "E3":
            with observe_spill(spill, role) as observed:
                result["analyze"] = observe(connection, process, "EXPLAIN ANALYZE " + case["sql"], case["timeout"])
            result["spill"] = observed
        else:
            result["analyze"] = observe(connection, process, "EXPLAIN ANALYZE " + case["sql"], case["timeout"])
        result["query_peak_bytes"] = analyze_peak(result["analyze"])
    report["follow_up"] = observe(connection, process, READY_SQL, 5)


def invocation(args, role, scale, cases, directory, config, *, seed_data=seed, execute=execute_cases,
               plan_sha256=None):
    directory.mkdir()
    report = {"role": role, "scale": scale, "cases": {p["id"]: {"warmups": [], "samples": []} for p in cases}}
    if plan_sha256 is not None:
        report["plan_sha256"] = plan_sha256
    process, stage = None, "start"
    with owned_cancellation(deferred=True) as owner:
        data = Path(tempfile.mkdtemp(dir=directory, prefix="data-"))
        try:
            for port in PORTS:
                with socket.socket() as probe:
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    probe.bind(("127.0.0.1", port))
            spill = data / "tmp"
            spill.mkdir()
            run_config = data / "config.yaml"
            run_config.write_text(
                server_configuration(data, certs_dir=getattr(args, "certs_dir", None)),
                encoding="utf-8",
            )
            ready_file = data / "ready.json"
            command, environment = config_command(role, args, run_config, spill, ready_file=ready_file)
            report.update(argv=command, environment=environment, configuration_sha256=digest(config))
            with (directory / "server.log").open("xb") as log:
                process = subprocess.Popen(command, env=environment, cwd=data, stdin=subprocess.DEVNULL,
                                           stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            owner.arm()
            with start_ready(process) as connection:
                stage = "allocator_before"
                report[stage] = allocator_limits(connection, process, directory / "allocator-before.json")
                if report[stage] != expected_limits(role):
                    raise ValueError(f"effective allocator limit does not match: {report[stage]}")
                stage = "setup"
                with deadline(connection, process, 5) as expired:
                    connection.execute("SET TIME ZONE 'UTC'", prepare=False)
                if expired.is_set():
                    raise TimeoutError("time zone setup timed out")
                report["version"] = observe(connection, process, "SELECT version()", 5)
                report[stage] = seed_data(connection, process, scale)
                if any(check["actual"] != check["expected"] for check in report[stage].values()):
                    raise ValueError("seeded rows differ from the expected dataset")
                stage = "queries"
                execute(connection, process, role, cases, spill, report)
                stage = "allocator_after"
                report[stage] = allocator_limits(connection, process, directory / "allocator-after.json")
                if Path(f"/proc/{process.pid}/status").exists():
                    status = Path(f"/proc/{process.pid}/status").read_text()
                    (directory / "server-proc-status.txt").write_text(status)
        except (ProcessCancelled, KeyboardInterrupt):
            report["failure"] = {"stage": stage, "type": "interrupted"}
            raise
        except Exception as error:
            report["failure"] = {"stage": stage, **diagnostics(error)}
        finally:
            owner.begin_cleanup()
            try:
                if process is not None:
                    report["exit_before_stop"] = process.poll()
                    terminate(process, grace=60)
                    report["exit_after_stop"] = process.returncode
                    report["clean_shutdown"] = report["exit_before_stop"] is None and process.returncode == 0
                shutil.rmtree(data)
            except Exception as error:
                report["cleanup_error"] = diagnostics(error)
                raise
            finally:
                write_json(directory / "execution.json", report)
    return report


def result_summary(case, report):
    result = report["cases"][case["id"]]
    failures = []
    for phase, required in (("warmups", WARMUPS), ("samples", SAMPLES)):
        attempts = result[phase]
        if len(attempts) != required or not all(matches(case, attempt) for attempt in attempts):
            failures.append(phase)
    for phase in ("plan", "analyze"):
        observation = result.get(phase, {})
        if (observation.get("timeout") or observation.get("connection_broken")
                or observation.get("server_exit") is not None or not observation.get("rows") or observation.get("error")):
            failures.append(phase)
    peak = result.get("query_peak_bytes")
    if type(peak) is not int or not 0 <= peak <= QUERY_BYTES:
        failures.append("query_peak")
    spill = result.get("spill", {})
    if case["id"] == "E3":
        operators = {cell["value"].lstrip(":") for cell in analysis_column(result.get("analyze", {}), "op")
                     if cell["kind"] == "text"}
        if not operators.intersection({"order-by", "sort", "spilled-sort"}):
            failures.append("external_sort_operator_unobserved")
        if spill.get("error") or not spill.get("nonempty_files"):
            failures.append("external_sort_spill_unobserved")
    follow_up = report.get("follow_up", {})
    if follow_up.get("timeout") or follow_up.get("error") or follow_up.get("rows") != rows([[1]]):
        failures.append("server_liveness")
    if report.get("failure") or report.get("cleanup_error") or not report.get("clean_shutdown"):
        failures.append("invocation")
    if any(report.get(phase) != expected_limits() for phase in ("allocator_before", "allocator_after")):
        failures.append("effective_budget")
    if failures:
        return {"qualifies": False, "excluded_from_throughput": failures, "samples_expected": SAMPLES,
                "samples_returned": len(result["samples"])}
    timings = [item["elapsed_ns"] for item in result["samples"]]
    elapsed = sum(timings) / 1e9
    return {"qualifies": True, "samples_expected": SAMPLES, "samples_returned": SAMPLES,
            "median_ms": median(timings) / 1e6, "queries_per_second": SAMPLES / elapsed,
            "logical_input_rows_per_second": SAMPLES * case["input_rows"] / elapsed,
            "returned_rows_per_second": SAMPLES * len(case["rows"]) / elapsed}


def compare_repetitions(comparison, *, max_latency_ratio=DEFAULT_MAX_LATENCY_RATIO):
    cases = {}
    for identifier, runs in comparison.items():
        qualified = all(len(runs[role]) == REPETITIONS and all(r["qualifies"] for r in runs[role])
                        for role in ROLES)
        result = {"qualifies": qualified, "runs": runs}
        if qualified:
            latency = {role: median(r["median_ms"] for r in runs[role]) for role in ROLES}
            ratio = latency["candidate"] / latency["baseline"]
            result.update(
                median_ms=latency,
                candidate_to_baseline_latency_ratio=ratio,
                within_budget=ratio <= max_latency_ratio,
            )
        cases[identifier] = result
    return cases


@contextmanager
def matched_inputs(args, plan, sources):
    import psycopg
    if not psycopg.capabilities.has_cancel_safe():
        raise ValueError("benchmark cancellation requires libpq 17 or newer")

    if args.output.is_relative_to(REPOSITORY):
        raise ValueError("the benchmark output directory must be outside the source checkout")
    artifact_inputs = input_receipt([args.baseline, args.candidate])
    args.output.mkdir(parents=True, mode=0o700)
    args.output_created = True
    with owned_cancellation():
        retained = [Path(__file__), Path(__file__).with_name("budget_fixture.py"), *sources]
        configurations = {}
        for role in ROLES:
            path = args.output / f"{role}.yaml"
            path.write_text(
                server_configuration(args.output / f"{role}-layout", certs_dir=getattr(args, "certs_dir", None)),
                encoding="utf-8",
            )
            configurations[role] = path
            retained.append(path)
        inputs = artifact_inputs + input_receipt(retained)
        build_info = {}
        for role, binary in (("baseline", args.baseline), ("candidate", args.candidate)):
            proc = subprocess.run([binary, "--build-info"], env={"PATH": os.defpath, "TZ": "UTC"},
                                  check=True, capture_output=True, timeout=15)
            build_info[role] = json.loads(proc.stdout)
        plan_path = args.output / "plan.json"
        write_json(plan_path, {
            "inputs": inputs,
            "build_info": build_info,
            "host": platform.platform(),
            "python": sys.version,
            "psycopg": psycopg.__version__,
            "libpq": psycopg.pq.version(),
            "engine_budget_bytes": ENGINE_BYTES,
            "engine_allocation_ceilings": expected_limits(),
            "repetitions_per_role": REPETITIONS,
            "max_latency_ratio": args.max_latency_ratio,
            **plan,
        })
        plan_sha256 = digest(plan_path)
        yield configurations, plan_sha256
        verify_inputs(inputs)
        if digest(plan_path) != plan_sha256:
            raise ValueError("the benchmark plan changed during execution")


def run(args):
    plan = {"samples_per_invocation": SAMPLES, "warmups_per_invocation": WARMUPS, "cases": CASES}
    with matched_inputs(args, plan, ()) as (configurations, plan_sha256):
        comparison = {case["id"]: {role: [] for role in ROLES} for case in CASES}
        for repetition in range(REPETITIONS):
            for role in ROLES if repetition % 2 == 0 else reversed(ROLES):
                for scale, cases in COHORTS:
                    name = f"{repetition}-{role}-{cases[0]['id']}"
                    report = invocation(args, role, scale, cases, args.output / name, configurations[role])
                    for case in cases:
                        comparison[case["id"]][role].append({"invocation": name, **result_summary(case, report)})
    cases = compare_repetitions(comparison, max_latency_ratio=args.max_latency_ratio)
    write_json(args.output / "comparison.json", {"cases": cases, "plan_sha256": plan_sha256})
    return 0 if all(case["qualifies"] and case.get("within_budget", False) for case in cases.values()) else 1


def benchmark_cli(description, run_benchmark):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--baseline", type=Path, required=True, help="Released baseline RTDB binary path")
    parser.add_argument("--candidate", type=Path, required=True, help="Candidate RTDB binary path under test")
    parser.add_argument(
        "--max-latency-ratio",
        type=float,
        default=DEFAULT_MAX_LATENCY_RATIO,
        help="Maximum acceptable candidate/baseline median latency ratio",
    )
    parser.add_argument("--output", type=Path, required=True, help="New directory outside the source checkout")
    parser.add_argument("--certs-dir", type=Path, help="Local cell certificate directory (ca.pem, node/control .pem/.key)")
    args = parser.parse_args()
    for name in ("baseline", "candidate", "output"):
        setattr(args, name, getattr(args, name).resolve())
    if args.certs_dir is not None:
        args.certs_dir = args.certs_dir.resolve()
    args.output_created = False
    try:
        return run_benchmark(args)
    except BaseException as error:
        if args.output_created:
            write_json(args.output / "failure.json", diagnostics(error))
        raise


if __name__ == "__main__":
    sys.exit(benchmark_cli(__doc__, run))
