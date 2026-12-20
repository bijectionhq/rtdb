#!/usr/bin/env python3
"""Unified deterministic simulation testing (DST) fleet runner for RTDB.

Builds and executes RTDB's DST binaries (`sim`, `sim_model`, `sim_wire` for both
`pgwire` and `adapter-server` + `flight-sql`), aggregates JSON receipts,
`Sometimes` coverage gates, `SimDiskStats`, `BUGGIFY` site telemetry, and
throughput (`seeds/sec`), and optionally runs the pinned regression & RAW
bit-for-bit replay corpus.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parent.parent


def build_test_binaries(
    release: bool,
    buggify: bool,
    build_jobs: int | None,
) -> dict[str, Path]:
    cmd = [
        "cargo",
        "test",
        "--no-run",
        "--message-format=json",
        "-p",
        "rtdb-host",
        "--test",
        "sim",
        "--test",
        "sim_model",
        "--test",
        "sim_wire",
    ]
    if release:
        cmd.append("--release")
    if buggify:
        cmd.extend(["--features", "rtdb-effects/buggify"])

    env = os.environ.copy()
    env.setdefault("CARGO_NET_GIT_FETCH_WITH_CLI", "true")
    if build_jobs is not None:
        env["CARGO_BUILD_JOBS"] = str(build_jobs)

    print(f"[dst-fleet] building binaries: {' '.join(cmd)}", flush=True)
    t0 = time.monotonic()
    proc = subprocess.run(
        cmd,
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr)
        raise SystemExit(proc.returncode)

    binaries: dict[str, Path] = {}
    for line in proc.stdout.splitlines():
        if not line.startswith("{"):
            continue
        msg = json.loads(line)
        if msg.get("reason") != "compiler-artifact":
            continue
        target = msg.get("target", {})
        name = target.get("name")
        exe = msg.get("executable")
        if name in ("sim", "sim_model", "sim_wire") and exe:
            binaries[name] = Path(exe)

    missing = {"sim", "sim_model", "sim_wire"} - binaries.keys()
    if missing:
        raise RuntimeError(f"failed to locate compiled test binaries: {sorted(missing)}")
    print(f"[dst-fleet] built 3 DST binaries in {time.monotonic() - t0:.2f}s", flush=True)
    return binaries


def run_test_filter(
    binary: Path,
    test_name: str,
    extra_env: dict[str, str],
    nocapture: bool = False,
) -> tuple[bool, float, str]:
    cmd = [str(binary), "--exact", test_name]
    if nocapture:
        cmd.append("--nocapture")
    env = os.environ.copy()
    env.update(extra_env)
    t0 = time.monotonic()
    proc = subprocess.run(
        cmd,
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    elapsed = time.monotonic() - t0
    return proc.returncode == 0, elapsed, proc.stdout


def run_regression_corpus(binaries: dict[str, Path]) -> list[dict[str, Any]]:
    checks = [
        ("sim", "full_cluster_chaos_seed_replays_bit_for_bit_identically"),
        ("sim", "full_cluster_boundary_cut_fault_and_double_failover_dst"),
        ("sim", "full_cluster_pinned_wave1_to_3_regression_seeds"),
        ("sim_model", "sim_model_seed_replays_bit_for_bit_identically"),
        ("sim_model", "pinned_wave1_to_3_regression_seeds"),
        ("sim_model", "idle_restart_publishes_covering_root_and_prunes_obsolete_segment_base_for_reclamation"),
        ("sim_wire", "wire_framing_and_backpressure_replays_bit_for_bit_identically"),
        ("sim_wire", "adapter_wire_framing_and_backpressure_replays_bit_for_bit_identically"),
        ("sim_wire", "sim_wire_pinned_regression_corpus"),
    ]
    results = []
    for bin_name, test_name in checks:
        print(f"[dst-fleet] regression: {bin_name}::{test_name} ...", flush=True)
        ok, elapsed, out = run_test_filter(binaries[bin_name], test_name, {})
        status = "PASS" if ok else "FAIL"
        print(f"[dst-fleet] regression: {bin_name}::{test_name} -> {status} ({elapsed:.2f}s)", flush=True)
        if not ok:
            sys.stderr.write(out)
        results.append(
            {
                "binary": bin_name,
                "test": test_name,
                "passed": ok,
                "elapsed_secs": round(elapsed, 3),
            }
        )
    return results


def merge_buggify(dst: dict[str, dict[str, int]], src: dict[str, dict[str, int]]) -> None:
    for site, stats in src.items():
        cur = dst.setdefault(site, {"active_seeds": 0, "hits": 0, "fires": 0})
        cur["active_seeds"] += int(stats.get("active_seeds", 0))
        cur["hits"] += int(stats.get("hits", 0))
        cur["fires"] += int(stats.get("fires", 0))


def main() -> int:
    parser = argparse.ArgumentParser(description="Run RTDB's unified DST fleet and aggregate receipts.")
    parser.add_argument("--sim-seeds", type=int, default=20, help="Number of full-cluster sim seeds (0 to skip)")
    parser.add_argument("--model-seeds", type=int, default=20, help="Number of sim_model seeds (0 to skip)")
    parser.add_argument("--wire-seeds", type=int, default=20, help="Number of pgwire + adapter wire seeds each (0 to skip)")
    parser.add_argument("--first-seed", type=int, default=1, help="First seed for all sweeps")
    parser.add_argument("--workers", type=int, default=4, help="Parallel worker threads per suite")
    parser.add_argument("--build-jobs", type=int, default=4, help="CARGO_BUILD_JOBS value")
    parser.add_argument("--release", dest="release", action="store_true", default=True, help="Build in --release mode (default)")
    parser.add_argument("--debug", dest="release", action="store_false", help="Build in debug mode")
    parser.add_argument("--buggify", dest="buggify", action="store_true", default=True, help="Enable rtdb-effects/buggify (default)")
    parser.add_argument("--no-buggify", dest="buggify", action="store_false", help="Disable rtdb-effects/buggify")
    parser.add_argument("--regression-corpus", action="store_true", help="Run pinned regression & RAW replay corpus")
    parser.add_argument("--receipt", type=Path, default=None, help="Write aggregated fleet receipt JSON to PATH")
    args = parser.parse_args()

    binaries = build_test_binaries(args.release, args.buggify, args.build_jobs)
    fleet_start = time.monotonic()

    regression_results: list[dict[str, Any]] = []
    any_failed = False

    if args.regression_corpus:
        regression_results = run_regression_corpus(binaries)
        if any(not r["passed"] for r in regression_results):
            any_failed = True

    suites_spec = [
        (
            "sim",
            "sim",
            "full_cluster_multi_seed_chaos_dst_preserves_linearizability_and_bitemporal_monotonicity",
            args.sim_seeds,
            {
                "RTDB_SIM_SEEDS": str(args.sim_seeds),
                "RTDB_SIM_FIRST": str(args.first_seed),
                "RTDB_SIM_THREADS": str(args.workers),
            },
            "RTDB_SIM_RECEIPT_PATH",
        ),
        (
            "sim_model",
            "sim_model",
            "seeded_model_workload_preserves_history_durability_and_cuts",
            args.model_seeds,
            {
                "RTDB_SIM_MODEL_SEEDS": str(args.model_seeds),
                "RTDB_SIM_MODEL_FIRST": str(args.first_seed),
                "RTDB_SIM_MODEL_THREADS": str(args.workers),
            },
            "RTDB_SIM_MODEL_RECEIPT_PATH",
        ),
        (
            "sim_wire_pgwire",
            "sim_wire",
            "wire_framing_and_backpressure_seeded_dst_sweep",
            args.wire_seeds,
            {
                "RTDB_SIM_WIRE_SEEDS": str(args.wire_seeds),
                "RTDB_SIM_WIRE_FIRST": str(args.first_seed),
                "RTDB_SIM_WIRE_THREADS": str(args.workers),
            },
            "RTDB_SIM_WIRE_RECEIPT_PATH",
        ),
        (
            "sim_wire_adapter_flight",
            "sim_wire",
            "adapter_wire_framing_and_backpressure_seeded_dst_sweep",
            args.wire_seeds,
            {
                "RTDB_SIM_WIRE_SEEDS": str(args.wire_seeds),
                "RTDB_SIM_WIRE_FIRST": str(args.first_seed),
                "RTDB_SIM_WIRE_THREADS": str(args.workers),
            },
            "RTDB_SIM_ADAPTER_WIRE_RECEIPT_PATH",
        ),
    ]

    suite_receipts: dict[str, Any] = {}
    merged_sometimes: dict[str, int] = {}
    merged_buggify: dict[str, dict[str, int]] = {}
    simdisk_stats: dict[str, Any] | None = None
    total_seeds = 0

    with tempfile.TemporaryDirectory(prefix="rtdb-dst-fleet-") as tmpdir:
        for suite_key, bin_name, test_name, seed_count, env_vars, receipt_env in suites_spec:
            if seed_count <= 0:
                continue
            receipt_file = Path(tmpdir) / f"{suite_key}.json"
            run_env = dict(env_vars)
            run_env[receipt_env] = str(receipt_file)
            print(
                f"[dst-fleet] sweep: {suite_key} ({seed_count} seeds, first={args.first_seed}, workers={args.workers}) ...",
                flush=True,
            )
            ok, elapsed, out = run_test_filter(binaries[bin_name], test_name, run_env, nocapture=True)
            status = "PASS" if ok else "FAIL"
            rate = seed_count / max(elapsed, 1e-6)
            print(
                f"[dst-fleet] sweep: {suite_key} -> {status} ({seed_count} seeds in {elapsed:.2f}s, {rate:.2f} seeds/s)",
                flush=True,
            )
            if not ok:
                any_failed = True
                sys.stderr.write(out)

            entry: dict[str, Any] = {
                "passed": ok,
                "seed_count": seed_count,
                "elapsed_secs": round(elapsed, 3),
                "seeds_per_sec": round(rate, 3),
            }
            if receipt_file.exists():
                data = json.loads(receipt_file.read_text())
                entry["receipt"] = data
                for gate, count in data.get("sometimes_hits", {}).items():
                    merged_sometimes[gate] = merged_sometimes.get(gate, 0) + int(count)
                merge_buggify(merged_buggify, data.get("buggify_sites", {}))
                if "simdisk_stats" in data:
                    simdisk_stats = data["simdisk_stats"]
            suite_receipts[suite_key] = entry
            total_seeds += seed_count

    fleet_elapsed = time.monotonic() - fleet_start
    fleet_rate = total_seeds / max(fleet_elapsed, 1e-6)
    unique_sites_hit = sum(1 for s in merged_buggify.values() if s["hits"] > 0)
    unique_sites_fired = sum(1 for s in merged_buggify.values() if s["fires"] > 0)
    total_buggify_fires = sum(s["fires"] for s in merged_buggify.values())

    summary = {
        "passed": not any_failed,
        "release": args.release,
        "buggify": args.buggify,
        "total_seeds": total_seeds,
        "elapsed_secs": round(fleet_elapsed, 3),
        "seeds_per_sec": round(fleet_rate, 3),
        "regression_corpus": regression_results,
        "suites": suite_receipts,
        "sometimes_hits": dict(sorted(merged_sometimes.items())),
        "simdisk_stats": simdisk_stats,
        "buggify_summary": {
            "unique_sites_hit": unique_sites_hit,
            "unique_sites_fired": unique_sites_fired,
            "total_fires": total_buggify_fires,
        },
        "buggify_sites": dict(sorted(merged_buggify.items())),
    }

    print("\n=== RTDB DST Fleet Summary ===", flush=True)
    print(
        f"Status: {'PASS' if not any_failed else 'FAIL'} | Seeds: {total_seeds} | "
        f"Time: {fleet_elapsed:.2f}s ({fleet_rate:.2f} seeds/s)",
        flush=True,
    )
    print(
        f"BUGGIFY: sites_hit={unique_sites_hit} sites_fired={unique_sites_fired} total_fires={total_buggify_fires}",
        flush=True,
    )
    if simdisk_stats:
        print(f"SimDiskStats: {json.dumps(simdisk_stats)}", flush=True)
    print(f"Sometimes gates hit: {len(merged_sometimes)}", flush=True)

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(json.dumps(summary, indent=2) + "\n")
        print(f"[dst-fleet] wrote aggregated receipt to {args.receipt}", flush=True)

    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
