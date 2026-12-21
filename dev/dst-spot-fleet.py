#!/usr/bin/env python3
"""Plan spot workers, merge their runner receipts, and print a Markdown summary.

Run each plan command from the repo root and collect receipts even when a
worker exits nonzero. A gate missing locally can be satisfied by another worker.
Use 'merge worker-*.json > fleet.json' then 'summary fleet.json'.
"""

import argparse
import json
import shlex
from collections import Counter, defaultdict
from pathlib import Path


def plan(args):
    totals = (args.sim_seeds, args.model_seeds, args.wire_seeds)
    n = args.workers_count
    if n < 1 or args.cores < 1 or not 0 <= args.fast_crypto_pct <= 100:
        raise ValueError("positive workers and cores and a percentage in 0..100 required")
    if min(totals) < 0 or args.first_seed < 0 or args.first_seed + max(totals) >= 2**64:
        raise ValueError("seed ranges must fit unsigned 64-bit sweep bounds")

    fast_count = (n * args.fast_crypto_pct + 50) // 100
    if 0 < args.fast_crypto_pct < 100:
        fast_count = min(n - 1, fast_count)
    specs = []
    offset = 0
    for i in range(n):
        # The runner has one base for all suites. Intersect each contiguous
        # suite range with this worker's slice of the longest range.
        remaining = max(totals) - offset
        width = (remaining + n - i - 1) // (n - i)
        # One receipt must expose the gates suppressed below eight seeds.
        if i == 0 and max(totals[:2]) >= 8:
            width = max(width, 8)
        sim, model, wire = (max(0, min(width, total - offset)) for total in totals)
        first = args.first_seed + offset
        receipt = f"worker-{i:04d}.json"
        fast = (i + 1) * fast_count // n > i * fast_count // n
        cmd = ["dev/run-dst-fleet.py", "--profile", args.profile,
               "--first-seed", str(first), "--sim-seeds", str(sim),
               "--model-seeds", str(model), "--wire-seeds", str(wire),
               "--workers", str(args.cores), "--shards", str(args.cores),
               "--shrink-mode", "none", "--receipt", receipt]
        if fast:
            cmd.append("--fast-crypto")
        if any(1 < count < 8 for count in (sim, model)):
            cmd.insert(0, "RTDB_DST_ALLOW_SHORT_RUN=1")
        specs.append(dict(worker=i, first_seed=first, sim_seeds=sim, model_seeds=model,
                          wire_seeds=wire, fast_crypto=fast, receipt=receipt,
                          command=shlex.join(cmd)))
        offset += width
    return specs


def shrink_command(worker, failure):
    # Rebuild from typed fields so a replay mask cannot bypass ddmin.
    features = []
    if worker["buggify"]:
        features.append("rtdb-effects/buggify")
    if worker["fast_crypto"]:
        features.append("dst-fast-crypto")
    cmd = ["env", "-u", "RTDB_DST_MASK", "RTDB_DST_NO_SHRINK=0",
           "RTDB_DST_FLEET_SHARD=1", f"RTDB_DST_SEED={failure['seed']}"]
    if "adaptive_steps" in failure:
        cmd.append(f"RTDB_SIM_ADAPTIVE_STEPS={failure['adaptive_steps']}")
    cmd.extend(["cargo", "test", "--locked", "--profile", worker["cargo_profile"]])
    if features:
        cmd.extend(["--features", ",".join(features)])
    cmd.extend(["-p", "rtdb-host", "--test", failure["target"], "--", "--exact",
                failure["test"], "--nocapture"])
    return shlex.join(cmd)


def metrics(rows, seeds):
    elapsed = max(row["elapsed_secs"] for row in rows)
    hits = Counter()
    sites = defaultdict(Counter)
    for row in rows:
        hits.update(row["sometimes_hits"])
        for site, stats in row["buggify_sites"].items():
            sites[site].update(stats)
    return dict(workers=len(rows), seed_count=seeds, elapsed_secs=elapsed,
                seeds_per_sec=round(seeds / max(elapsed, 1e-6), 3),
                sometimes_hits=hits, buggify_sites=sites,
                buggify_fires=sum(stats["fires"] for stats in sites.values()))


def merge_suite(name, workers):
    rows = []
    required = set()
    representatives = {}
    end = 0
    passed = True
    for worker in workers:
        entry = worker["suites"][name]
        data = entry["receipt"]
        if worker["seed_base"] < end:
            raise ValueError(f"overlapping worker ranges for {name}")
        end = worker["seed_base"] + entry["seed_count"]
        rows.append(data)
        required.update(data["required_gates"])
        passed &= (entry["passed"] or bool(entry["missing_gates"])) and all(
            shard["passed"] for shard in entry["shards"])
        passed &= entry["seed_count"] == data["seed_count"]
        for failure in data["failures"]:
            # The runner already normalizes volatile values in signature,
            # preserving panic site line numbers and anomaly codes.
            key = (failure["test"], failure["signature"])
            seed = failure.get("seed")
            valid = seed is not None and worker["seed_base"] <= seed < end
            rank = (not valid, seed if valid else failure["first_seed"])
            if key not in representatives or rank < representatives[key][0]:
                representatives[key] = (rank, failure, worker)

    result = metrics(rows, sum(row["seed_count"] for row in rows))
    if result["seed_count"] >= 8 and any(row.get("buggify_compiled") for row in rows):
        required.add("buggify_fired")
    missing = sorted(g for g in required if not result["sometimes_hits"][g])
    failures, commands = [], []
    for key in sorted(representatives):
        (invalid, _), failure, worker = representatives[key]
        failures.append(failure)
        if not invalid and "mask" not in failure:
            commands.append(shrink_command(worker, failure))
    return dict(result, passed=passed and not missing and not failures,
                required_gates=sorted(required), missing_gates=missing,
                failures=failures, unique_failures=len(failures), shrink_commands=commands)


def merge(workers):
    grouped = defaultdict(list)
    for worker in sorted(workers, key=lambda w: w["seed_base"]):
        for name in worker["suites"]:
            grouped[name].append(worker)
    suites = {name: merge_suite(name, grouped[name]) for name in sorted(grouped)}
    total = sum(w["total_seeds"] for w in workers)
    if total != sum(s["seed_count"] for s in suites.values()):
        raise ValueError("worker and suite seed totals disagree")
    result = metrics(workers, total)
    for field in ("required_gates", "missing_gates"):
        result[field] = [f"{name}:{gate}" for name, s in suites.items() for gate in s[field]]
    for field in ("failures", "shrink_commands"):
        result[field] = [item for s in suites.values() for item in s[field]]
    passed = all(s["passed"] for s in suites.values()) and all(
        r["passed"] for w in workers for r in w["regression_corpus"])
    return dict(result, suites=suites, total_seeds=total, passed=passed,
                unique_failures=len(result["failures"]))


def summary(fleet):
    print("| suite | seeds | workers | pass/fail | wall_s | seeds/s | buggify_fires | missing_gates | unique_failures |")
    print("|---|---:|---:|:---:|---:|---:|---:|---:|---:|")
    for name, row in [*sorted(fleet["suites"].items()), ("fleet", fleet)]:
        status = "PASS" if row["passed"] else "FAIL"
        print(f"| {name} | {row['seed_count']} | {row['workers']} | {status} | "
              f"{row['elapsed_secs']:.3f} | {row['seeds_per_sec']:.2f} | "
              f"{row['buggify_fires']} | {len(row['missing_gates'])} | {row['unique_failures']} |")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--workers-count", type=int, required=True)
    for suite in ("sim", "model", "wire"):
        p.add_argument(f"--{suite}-seeds", type=int, default=20)
    p.add_argument("--first-seed", type=int, default=1)
    p.add_argument("--profile", choices=("dst-farm", "dst", "dev", "release"), default="dst-farm")
    p.add_argument("--fast-crypto-pct", type=int, default=0)
    p.add_argument("--cores", type=int, default=64, help="parallel sweep processes per VM")
    sub.add_parser("merge").add_argument("receipts", nargs="+", type=Path)
    sub.add_parser("summary").add_argument("receipt", type=Path)
    args = parser.parse_args()
    try:
        if args.action == "summary":
            summary(json.loads(args.receipt.read_text()))
            return
        result = plan(args) if args.action == "plan" else merge(
            [json.loads(path.read_text()) for path in args.receipts])
        print(json.dumps(result, indent=2, sort_keys=True))
    except (OSError, KeyError, TypeError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
