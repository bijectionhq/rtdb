#!/usr/bin/env python3
"""Plan spot workers, generate eu-north-1 Graviton4 bootstrap scripts, merge receipts, and print summaries.

Run each plan command from the repo root and collect receipts even when a
worker exits nonzero. A gate missing locally can be satisfied by another worker.
Use 'merge worker-*.json > fleet.json' then 'summary fleet.json'.
Use 'bootstrap' to render eu-north-1 Graviton4 (`c8g.16xlarge` / `c8g.24xlarge`)
spot worker user-data wired with S3 sccache, `dst-frontier-v1` corpus sync,
`mold` fast linker, and workspace-only `--sancov`.
"""

import argparse
import json
import shlex
from collections import Counter, defaultdict
from pathlib import Path

DEFAULT_SPOT_REGION = "eu-north-1"
GRAVITON4_INSTANCE_CORES = {
    "c8g.16xlarge": 64,
    "c8g.24xlarge": 96,
}
DEFAULT_SPOT_INSTANCE_TYPE = "c8g.16xlarge"
DEFAULT_SCCACHE_BUCKET = "bijection-sccache-227022023689-eu-north-1"
DEFAULT_SCCACHE_S3_URI = f"s3://{DEFAULT_SCCACHE_BUCKET}"
DEFAULT_SCCACHE_KEY_PREFIX = "rust-v1/"
DEFAULT_FRONTIER_S3_URI = f"{DEFAULT_SCCACHE_S3_URI}/dst-frontier-v1/rtdb/frontier.json"


def target_package(target: str) -> str:
    return "rtdb-sim" if target == "sim_tree" else "rtdb-host"


def plan(args):
    tree_seeds = getattr(args, "tree_seeds", 0)
    totals = (args.sim_seeds, args.model_seeds, args.wire_seeds, tree_seeds)
    n = args.workers_count
    if n < 1 or args.cores < 1 or not 0 <= args.fast_crypto_pct <= 100:
        raise ValueError("positive workers and cores and a percentage in 0..100 required")
    if min(totals) < 0 or args.first_seed < 0 or args.first_seed + max(totals) >= 2**64:
        raise ValueError("seed ranges must fit unsigned 64-bit sweep bounds")

    sancov = bool(getattr(args, "sancov", False))
    frontier_s3 = bool(getattr(args, "frontier_s3", False))
    frontier_s3_uri = getattr(args, "frontier_s3_uri", None) or (DEFAULT_FRONTIER_S3_URI if frontier_s3 else None)
    frontier_rw_mode = getattr(args, "frontier_s3_rw_mode", "READ_WRITE")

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
        sim, model, wire, tree = (max(0, min(width, total - offset)) for total in totals)
        first = args.first_seed + offset
        receipt = f"worker-{i:04d}.json"
        fast = (i + 1) * fast_count // n > i * fast_count // n
        cmd = ["dev/run-dst-fleet.py", "--profile", args.profile,
               "--first-seed", str(first), "--sim-seeds", str(sim),
               "--model-seeds", str(model), "--wire-seeds", str(wire),
               "--workers", str(args.cores), "--shards", str(args.cores),
               "--shrink-mode", "none", "--receipt", receipt]
        if tree_seeds > 0:
            cmd.extend(["--tree-seeds", str(tree)])
        if fast:
            cmd.append("--fast-crypto")
        if sancov:
            cmd.append("--sancov")
        if frontier_s3_uri and tree > 0:
            cmd.extend(["--frontier-s3-uri", frontier_s3_uri, "--frontier-s3-rw-mode", frontier_rw_mode])
        if any(1 < count < 8 for count in (sim, model)):
            cmd.insert(0, "RTDB_DST_ALLOW_SHORT_RUN=1")
        spec = dict(worker=i, first_seed=first, sim_seeds=sim, model_seeds=model,
                    wire_seeds=wire, fast_crypto=fast, receipt=receipt,
                    command=shlex.join(cmd))
        if tree_seeds > 0:
            spec["tree_seeds"] = tree
        if sancov:
            spec["sancov"] = True
        if frontier_s3_uri and tree > 0:
            spec["frontier_s3_uri"] = frontier_s3_uri
        specs.append(spec)
        offset += width
    return specs


def render_spot_bootstrap(
    *,
    region: str = DEFAULT_SPOT_REGION,
    instance_type: str = DEFAULT_SPOT_INSTANCE_TYPE,
    sccache_bucket: str = DEFAULT_SCCACHE_BUCKET,
    sccache_prefix: str = DEFAULT_SCCACHE_KEY_PREFIX,
    sccache_rw_mode: str = "READ_WRITE",
    frontier_s3_uri: str = DEFAULT_FRONTIER_S3_URI,
    frontier_rw_mode: str = "READ_WRITE",
    sancov: bool = True,
    worker_command: str | None = None,
) -> dict:
    """Build an eu-north-1 Graviton4 spot worker bootstrap spec and user-data script."""
    if instance_type not in GRAVITON4_INSTANCE_CORES:
        raise ValueError(
            f"unsupported Graviton4 instance type {instance_type!r}; "
            f"expected one of {sorted(GRAVITON4_INSTANCE_CORES)}"
        )
    cores = GRAVITON4_INSTANCE_CORES[instance_type]
    if not sccache_prefix.endswith("/"):
        sccache_prefix = sccache_prefix + "/"
    if worker_command is None:
        cmd = [
            "python3", "dev/run-dst-fleet.py",
            "--profile", "dst",
            "--sim-seeds", "0",
            "--model-seeds", "0",
            "--wire-seeds", "0",
            "--tree-seeds", str(cores),
            "--shards", str(cores),
            "--workers", str(cores),
            "--build-jobs", str(cores),
            "--frontier-s3-uri", frontier_s3_uri,
            "--frontier-s3-rw-mode", frontier_rw_mode,
        ]
        if sancov:
            cmd.append("--sancov")
        worker_command = shlex.join(cmd)

    env_vars = {
        "AWS_REGION": region,
        "AWS_DEFAULT_REGION": region,
        "CARGO_NET_GIT_FETCH_WITH_CLI": "true",
        "CARGO_INCREMENTAL": "0",
        "RUSTC_WRAPPER": "sccache",
        "SCCACHE_BUCKET": sccache_bucket,
        "SCCACHE_REGION": region,
        "SCCACHE_S3_KEY_PREFIX": sccache_prefix,
        "SCCACHE_S3_USE_SSL": "true",
        "SCCACHE_S3_RW_MODE": sccache_rw_mode,
        "SCCACHE_MULTILEVEL_CHAIN": "disk,s3",
        "SCCACHE_MULTILEVEL_WRITE_ERROR_POLICY": "ignore",
        "SCCACHE_CACHE_ZSTD_LEVEL": "3",
        "RTDB_DST_FRONTIER_S3_URI": frontier_s3_uri,
        "RUSTFLAGS": "-Cforce-frame-pointers=yes --cfg aes_armv8 --cfg tokio_unstable -C link-arg=-fuse-ld=mold",
    }

    lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "",
        f"# RTDB DST Spot Worker Bootstrap ({region} / {instance_type}, {cores} vCPU Graviton4 aarch64)",
        "command -v mold >/dev/null 2>&1 || { echo 'mold fast linker missing' >&2; exit 1; }",
        "command -v sccache >/dev/null 2>&1 || { echo 'sccache missing' >&2; exit 1; }",
        "",
    ]
    for key, value in env_vars.items():
        lines.append(f"export {key}={shlex.quote(value)}")
    lines.extend([
        'export SCCACHE_BASEDIRS="${PWD}"',
        "",
        "# Verify sccache responsiveness before launching the DST fleet.",
        "sccache --show-stats >/dev/null 2>&1 || { sccache --stop-server >/dev/null 2>&1 || true; sccache --start-server; }",
        "",
        f"exec {worker_command}",
        "",
    ])
    return {
        "region": region,
        "instance_type": instance_type,
        "arch": "arm64",
        "vcpus": cores,
        "linker": "mold",
        "sancov": sancov,
        "sccache_s3_uri": f"s3://{sccache_bucket}/{sccache_prefix}",
        "frontier_s3_uri": frontier_s3_uri,
        "env": env_vars,
        "worker_command": worker_command,
        "user_data": "\n".join(lines),
    }


def shrink_command(worker, failure):
    # Rebuild from typed fields so a replay mask cannot bypass ddmin.
    features = []
    if worker["buggify"]:
        features.append("rtdb-effects/buggify")
    if worker["fast_crypto"]:
        features.append("dst-fast-crypto")
    if worker.get("sancov"):
        features.append("rtdb-effects/sancov")
    cmd = ["env", "-u", "RTDB_DST_MASK", "RTDB_DST_NO_SHRINK=0",
           "RTDB_DST_FLEET_SHARD=1", f"RTDB_DST_SEED={failure['seed']}"]
    if "adaptive_steps" in failure:
        cmd.append(f"RTDB_SIM_ADAPTIVE_STEPS={failure['adaptive_steps']}")
    cmd.extend(["cargo", "test", "--locked", "--profile", worker["cargo_profile"]])
    if features:
        cmd.extend(["--features", ",".join(features)])
    pkg = target_package(failure["target"])
    cmd.extend(["-p", pkg, "--test", failure["target"], "--", "--exact",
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
    p.add_argument("--tree-seeds", type=int, default=0)
    p.add_argument("--first-seed", type=int, default=1)
    p.add_argument("--profile", choices=("dst-farm", "dst", "dev", "release"), default="dst-farm")
    p.add_argument("--fast-crypto-pct", type=int, default=0)
    p.add_argument("--cores", type=int, default=64, help="parallel sweep processes per VM")
    p.add_argument("--sancov", action="store_true", help="enable workspace-only LLVM sancov instrumentation")
    p.add_argument("--frontier-s3", action="store_true", help="sync sim_tree frontier corpus with S3")
    p.add_argument("--frontier-s3-uri", type=str, default=None, help="override S3 frontier corpus URI")
    p.add_argument("--frontier-s3-rw-mode", choices=("READ_ONLY", "READ_WRITE"), default="READ_WRITE")

    b = sub.add_parser("bootstrap")
    b.add_argument("--region", default=DEFAULT_SPOT_REGION)
    b.add_argument("--instance-type", choices=sorted(GRAVITON4_INSTANCE_CORES), default=DEFAULT_SPOT_INSTANCE_TYPE)
    b.add_argument("--sccache-bucket", default=DEFAULT_SCCACHE_BUCKET)
    b.add_argument("--sccache-prefix", default=DEFAULT_SCCACHE_KEY_PREFIX)
    b.add_argument("--sccache-rw-mode", choices=("READ_ONLY", "READ_WRITE"), default="READ_WRITE")
    b.add_argument("--frontier-s3-uri", default=DEFAULT_FRONTIER_S3_URI)
    b.add_argument("--frontier-rw-mode", choices=("READ_ONLY", "READ_WRITE"), default="READ_WRITE")
    b.add_argument("--sancov", dest="sancov", action="store_true", default=True)
    b.add_argument("--no-sancov", dest="sancov", action="store_false")
    b.add_argument("--worker-command", default=None)
    b.add_argument("--format", choices=("json", "shell"), default="json")

    sub.add_parser("merge").add_argument("receipts", nargs="+", type=Path)
    sub.add_parser("summary").add_argument("receipt", type=Path)
    args = parser.parse_args()
    try:
        if args.action == "summary":
            summary(json.loads(args.receipt.read_text()))
            return
        if args.action == "bootstrap":
            spec = render_spot_bootstrap(
                region=args.region,
                instance_type=args.instance_type,
                sccache_bucket=args.sccache_bucket,
                sccache_prefix=args.sccache_prefix,
                sccache_rw_mode=args.sccache_rw_mode,
                frontier_s3_uri=args.frontier_s3_uri,
                frontier_rw_mode=args.frontier_rw_mode,
                sancov=args.sancov,
                worker_command=args.worker_command,
            )
            if args.format == "shell":
                print(spec["user_data"], end="")
            else:
                print(json.dumps(spec, indent=2, sort_keys=True))
            return
        result = plan(args) if args.action == "plan" else merge(
            [json.loads(path.read_text()) for path in args.receipts])
        print(json.dumps(result, indent=2, sort_keys=True))
    except (OSError, KeyError, TypeError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
