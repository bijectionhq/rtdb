#!/usr/bin/env python3
"""Unified deterministic simulation testing (DST) fleet runner for RTDB.

Builds and executes RTDB's DST binaries (`sim`, `sim_model`, `sim_wire` for both
`pgwire` and `adapter-server` + `flight-sql`), aggregates JSON receipts,
`Sometimes` coverage gates, `SimDiskStats`, `BUGGIFY` site telemetry, and
throughput (`seeds/sec`), and optionally runs the pinned regression & RAW
bit-for-bit replay corpus.

Workers pull chunks from a common queue.
Use --chunk-size for a fixed upper bound.
Replay every failing seed, then minimize one seed per distinct panic by default.
Use --replay-rate to check a deterministic fraction of successful seeds as well.
Use --shrink-mode inline for per-shard minimization or none for seed-only diagnostics.
Use --fast-crypto to enable dst-fast-crypto for eligible sweep seeds.
Sweeps default to RUST_LOG=warn and print a RUST_LOG=debug command for each reproducer.
Use RTDB_DST_ALLOW_SHORT_RUN=1 for cluster or model sweeps of 2–7 seeds.
Apply the printed seed and mask to the same standalone Rust sweep.
The fleet always uses its CLI seed ranges.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import platform
import re
import shlex
import signal
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from typing import Any, Literal, NamedTuple


ROOT = Path(__file__).resolve().parent.parent
DEFAULT_FIRST_SEED = 1
DEFAULT_SHARDS = 4
TRACE_RUST_LOG = (
    "warn,rtdb_embedded=debug,rtdb_tx=debug,rtdb_writer=debug,"
    "rtdb_client=debug,rtdb_database=debug,rtdb_log=debug"
)
DST_BINS_MANIFEST_NAME = ".dst-bins.json"
DOCTOR_DISK_CRITICAL_GIB = 5.0
DOCTOR_DISK_WARN_GIB = 30.0
REPLAY_LINE_RE = re.compile(r"^Replay:\s*(.+)$", re.MULTILINE)
DST_SEED_RE = re.compile(r"\bRTDB_DST_SEED=(\d+)\b")
DST_MASK_RE = re.compile(r"\bRTDB_DST_MASK=([^\s]+)")
ADAPTIVE_RE = re.compile(r"\bRTDB_SIM_ADAPTIVE_STEPS=([^\s]+)")
SANCOV_WRAPPER = ROOT / "dev" / "sancov-rustc-wrapper.sh"
DEFAULT_FRONTIER_S3_BUCKET = "bijection-sccache-227022023689-eu-north-1"
DEFAULT_FRONTIER_S3_REGION = "eu-north-1"
DEFAULT_FRONTIER_LIMIT = 64
FRONTIER_RECORDING_HEADER = "dst-run/1"
SANCOV_RUSTFLAGS = (
    "-C", "passes=sancov-module",
    "-C", "llvm-args=-sanitizer-coverage-level=3",
    "-C", "llvm-args=-sanitizer-coverage-trace-pc-guard",
)


class SuiteSpec(NamedTuple):
    name: str
    target: str
    package: str
    test: str
    prefix: str
    receipt_env: str
    default_seeds: int
    explicit_default_seeds: int
    aliases: tuple[str, ...]


SUITE_SPECS: tuple[SuiteSpec, ...] = (
    SuiteSpec(
        name="sim",
        target="sim",
        package="rtdb-host",
        test="full_cluster_multi_seed_chaos_dst_preserves_linearizability_and_bitemporal_monotonicity",
        prefix="RTDB_SIM",
        receipt_env="RTDB_SIM_RECEIPT_PATH",
        default_seeds=20,
        explicit_default_seeds=20,
        aliases=("sim", "cluster"),
    ),
    SuiteSpec(
        name="sim_model",
        target="sim_model",
        package="rtdb-host",
        test="seeded_model_workload_preserves_history_durability_and_cuts",
        prefix="RTDB_SIM_MODEL",
        receipt_env="RTDB_SIM_MODEL_RECEIPT_PATH",
        default_seeds=20,
        explicit_default_seeds=20,
        aliases=("sim_model", "model"),
    ),
    SuiteSpec(
        name="sim_wire_pgwire",
        target="sim_wire",
        package="rtdb-host",
        test="wire_framing_and_backpressure_seeded_dst_sweep",
        prefix="RTDB_SIM_WIRE",
        receipt_env="RTDB_SIM_WIRE_RECEIPT_PATH",
        default_seeds=20,
        explicit_default_seeds=20,
        aliases=("sim_wire_pgwire", "pgwire"),
    ),
    SuiteSpec(
        name="sim_wire_adapter_flight",
        target="sim_wire",
        package="rtdb-host",
        test="adapter_wire_framing_and_backpressure_seeded_dst_sweep",
        prefix="RTDB_SIM_WIRE",
        receipt_env="RTDB_SIM_ADAPTER_WIRE_RECEIPT_PATH",
        default_seeds=20,
        explicit_default_seeds=20,
        aliases=("sim_wire_adapter_flight", "adapter_wire", "adapter_flight", "adapter"),
    ),
    SuiteSpec(
        name="sim_tree",
        target="sim_tree",
        package="rtdb-sim",
        test="sim_tree_seeded_fleet_sweep",
        prefix="RTDB_SIM_TREE",
        receipt_env="RTDB_SIM_TREE_RECEIPT_PATH",
        default_seeds=0,
        explicit_default_seeds=20,
        aliases=("sim_tree", "tree"),
    ),
)
SUITE_BY_NAME: dict[str, SuiteSpec] = {spec.name: spec for spec in SUITE_SPECS}
ALL_TARGETS: tuple[str, ...] = tuple(dict.fromkeys(spec.target for spec in SUITE_SPECS))


def _build_suite_alias_map() -> dict[str, tuple[str, ...]]:
    mapping: dict[str, tuple[str, ...]] = {
        "all": tuple(spec.name for spec in SUITE_SPECS),
        "wire": ("sim_wire_pgwire", "sim_wire_adapter_flight"),
        "sim_wire": ("sim_wire_pgwire", "sim_wire_adapter_flight"),
    }
    for spec in SUITE_SPECS:
        mapping[spec.name] = (spec.name,)
        for alias in spec.aliases:
            mapping[alias] = (spec.name,)
    return mapping


SUITE_ALIAS_MAP: dict[str, tuple[str, ...]] = _build_suite_alias_map()


def target_package(target: str) -> str:
    """Return the workspace package that owns a DST integration test target."""
    return "rtdb-sim" if target == "sim_tree" else "rtdb-host"


def parse_suite_selection(raw_suites: list[str] | None) -> list[str] | None:
    """Parse repeatable / comma-separated --suite / --suites values into canonical suite names."""
    if not raw_suites:
        return None
    selected: list[str] = []
    seen: set[str] = set()
    tokens: list[str] = []
    for item in raw_suites:
        for part in item.split(","):
            token = part.strip().lower().replace("-", "_")
            if token:
                tokens.append(token)
    if not tokens:
        raise ValueError("--suite requires at least one suite name")
    for token in tokens:
        resolved = SUITE_ALIAS_MAP.get(token)
        if resolved is None:
            valid = ", ".join(sorted(SUITE_ALIAS_MAP))
            raise ValueError(f"unknown suite {token!r}; valid suites/aliases: {valid}")
        for name in resolved:
            if name not in seen:
                seen.add(name)
                selected.append(name)
    return selected


class Pgo(NamedTuple):
    mode: Literal["generate", "use"]
    path: str

    def cli_args(self) -> list[str]:
        return [f"--pgo-{self.mode}", self.path]

    def suffix(self) -> str:
        digest = hashlib.sha256(os.fsencode(self.path)).hexdigest()[:16]
        return f"-pgo-{self.mode}-{digest}"

    def prepare_build(self) -> str | None:
        """Prepare the output directory or fingerprint the merged profile for build caches."""
        path = Path(self.path)
        if self.mode == "generate":
            path.mkdir(parents=True, exist_ok=True)
            return None
        if not path.is_file():
            raise ValueError(f"--pgo-use requires an existing profdata file: {path}")
        digest = hashlib.sha256()
        with path.open("rb") as profile:
            for chunk in iter(lambda: profile.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()


def resolve_pgo(args: argparse.Namespace) -> Pgo | None:
    if args.pgo_generate is None and args.pgo_use is None:
        return None
    path = (args.pgo_generate or args.pgo_use).expanduser().resolve()
    if path.is_relative_to(ROOT.resolve()):
        raise ValueError("PGO paths must be outside the worktree to keep worktree paths out of RUSTFLAGS")
    if "\x1f" in str(path):
        raise ValueError("PGO paths cannot contain the Cargo flag separator")
    return Pgo("generate" if args.pgo_generate is not None else "use", str(path))


def dst_bins_cache_path(profile: str, *, root: Path | None = None) -> Path:
    base = ROOT if root is None else root
    return base / "target" / profile / DST_BINS_MANIFEST_NAME


def dst_bins_cache_key(
    package: str,
    test_target: str,
    *,
    buggify: bool,
    sancov: bool = False,
    fast_crypto: bool = False,
    pgo: Pgo | None = None,
) -> str:
    return (
        f"{package}:{test_target}"
        f":buggify={int(bool(buggify))}"
        f":sancov={int(bool(sancov))}"
        f":fast_crypto={int(bool(fast_crypto))}"
        + (pgo.suffix() if pgo else "")
    )


def load_dst_bins_cache(profile: str, *, root: Path | None = None) -> dict[str, Any]:
    path = dst_bins_cache_path(profile, root=root)
    if not path.is_file():
        return {"schema_version": 1, "profile": profile, "entries": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("entries"), dict):
            return data
    except (OSError, ValueError):
        pass
    return {"schema_version": 1, "profile": profile, "entries": {}}


def save_dst_bins_cache(
    profile: str,
    binaries: dict[str, Path],
    *,
    buggify: bool,
    sancov: bool = False,
    fast_crypto: bool = False,
    pgo: Pgo | None = None,
    root: Path | None = None,
) -> Path | None:
    """Persist resolved test executable paths into target/<profile>/.dst-bins.json."""
    existing_bins = {name: Path(exe) for name, exe in binaries.items() if Path(exe).is_file()}
    if not existing_bins:
        return None
    path = dst_bins_cache_path(profile, root=root)
    cache = load_dst_bins_cache(profile, root=root)
    entries = dict(cache.get("entries", {}))
    now = round(time.time(), 3)
    for target, exe in sorted(existing_bins.items()):
        pkg = target_package(target)
        key = dst_bins_cache_key(pkg, target, buggify=buggify, sancov=sancov, fast_crypto=fast_crypto, pgo=pgo)
        entries[key] = {
            "package": pkg,
            "test_target": target,
            "buggify": bool(buggify),
            "sancov": bool(sancov),
            "fast_crypto": bool(fast_crypto),
            "pgo": pgo._asdict() if pgo else None,
            "executable": str(exe.resolve()),
            "updated_at": now,
        }
    payload = {
        "schema_version": 1,
        "profile": profile,
        "entries": entries,
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = path.with_name(f"{path.name}.tmp.{os.getpid()}")
        tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        tmp_path.replace(path)
        return path
    except OSError:
        return None


def _is_executable_file(path: Path) -> bool:
    return path.is_file() and os.access(path, os.X_OK)


def scan_fallback_binary(profile: str, target: str, *, root: Path | None = None) -> Path | None:
    """Fallback scan of target/<profile>/deps/ and target/<profile>/build/*/*/out/."""
    base = ROOT if root is None else root
    profile_dirs = [base / "target" / profile]
    if profile == "dev":
        profile_dirs.append(base / "target" / "debug")
    name_re = re.compile(rf"^{re.escape(target)}(?:-[0-9a-fA-F]+)?$")
    candidates: list[Path] = []
    for pdir in profile_dirs:
        deps_dir = pdir / "deps"
        if deps_dir.is_dir():
            try:
                for entry in deps_dir.iterdir():
                    if name_re.match(entry.name) and _is_executable_file(entry):
                        candidates.append(entry)
            except OSError:
                pass
        build_dir = pdir / "build"
        if build_dir.is_dir():
            try:
                for out_dir in build_dir.glob("*/*/out"):
                    if not out_dir.is_dir():
                        continue
                    for entry in out_dir.iterdir():
                        if name_re.match(entry.name) and _is_executable_file(entry):
                            candidates.append(entry)
            except OSError:
                pass
    if not candidates:
        return None
    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    return candidates[0].resolve()


def resolve_prebuilt_binary(
    profile: str,
    target: str,
    *,
    buggify: bool,
    sancov: bool = False,
    fast_crypto: bool = False,
    pgo: Pgo | None = None,
    root: Path | None = None,
) -> tuple[Path | None, str]:
    """Resolve a prebuilt binary from .dst-bins.json, falling back to scanning target/<profile>/."""
    cache = load_dst_bins_cache(profile, root=root)
    pkg = target_package(target)
    key = dst_bins_cache_key(pkg, target, buggify=buggify, sancov=sancov, fast_crypto=fast_crypto, pgo=pgo)
    entry = cache.get("entries", {}).get(key)
    if isinstance(entry, dict):
        exe_str = entry.get("executable")
        if isinstance(exe_str, str) and exe_str:
            exe = Path(exe_str)
            if _is_executable_file(exe):
                return exe, "cache"
    # A filename scan cannot identify an instrumented or optimized build.
    if pgo or fast_crypto:
        return None, "missing"
    scanned = scan_fallback_binary(profile, target, root=root)
    if scanned is not None:
        return scanned, "scan"
    return None, "missing"


def load_skip_build_binaries(
    profile: str,
    targets: tuple[str, ...],
    *,
    buggify: bool,
    sancov: bool = False,
    fast_crypto: bool = False,
    pgo: Pgo | None = None,
    root: Path | None = None,
) -> tuple[dict[str, Path], list[str]]:
    binaries: dict[str, Path] = {}
    missing: list[str] = []
    for target in targets:
        exe, source = resolve_prebuilt_binary(
            profile,
            target,
            buggify=buggify,
            sancov=sancov,
            fast_crypto=fast_crypto,
            pgo=pgo,
            root=root,
        )
        if exe is None:
            missing.append(target)
        else:
            binaries[target] = exe
            if source == "scan":
                print(
                    f"[dst-fleet] --skip-build: using scanned binary for {target}: {exe} "
                    f"(not recorded in {dst_bins_cache_path(profile, root=root)})",
                    file=sys.stderr,
                    flush=True,
                )
    return binaries, missing


def list_suites(
    *,
    profile: str = "dst",
    buggify: bool = True,
    sancov: bool = False,
    fast_crypto: bool = False,
    pgo: Pgo | None = None,
    root: Path | None = None,
    out: Any = None,
) -> int:
    """Print every suite name, target, default seeds, and prebuilt/not-built status without cargo."""
    stream = sys.stdout if out is None else out
    print(
        f"RTDB DST suites (profile={profile}, buggify={'on' if buggify else 'off'}, "
        f"sancov={'on' if sancov else 'off'}, fast_crypto={'on' if fast_crypto else 'off'}):",
        file=stream,
    )
    rows: list[tuple[str, str, str, str, str, str]] = [
        ("suite", "aliases", "package", "target", "default_seeds", "status")
    ]
    for spec in SUITE_SPECS:
        exe, _ = resolve_prebuilt_binary(
            profile,
            spec.target,
            buggify=buggify,
            sancov=sancov,
            fast_crypto=fast_crypto,
            pgo=pgo,
            root=root,
        )
        short_aliases = ",".join(a for a in spec.aliases if a != spec.name) or "-"
        rows.append((
            spec.name,
            short_aliases,
            spec.package,
            spec.target,
            str(spec.default_seeds),
            "prebuilt" if exe is not None else "not-built",
        ))
    widths = [max(map(len, col)) for col in zip(*rows)]
    for row in rows:
        print("  ".join(val.ljust(w) for val, w in zip(row, widths)).rstrip(), file=stream)
    return 0


def fleet_repro_command(
    suite_name: str,
    seed: int,
    *,
    profile: str = "dst",
    buggify: bool = True,
    fast_crypto: bool = False,
    sancov: bool = False,
    pgo: Pgo | None = None,
    binaries_dir: Path | None = None,
) -> str:
    """Replay a failing seed with the same prebuilt or staged binary."""
    parts = [
        "python3",
        "dev/run-dst-fleet.py",
        "--suite",
        suite_name,
        *(["--binaries-dir", str(binaries_dir.resolve())] if binaries_dir else ["--skip-build"]),
        "--seed",
        str(seed),
        "--backtrace",
    ]
    if profile != "dst":
        parts.extend(["--profile", profile])
    if not buggify:
        parts.append("--no-buggify")
    if fast_crypto:
        parts.append("--fast-crypto")
    if sancov:
        parts.append("--sancov")
    if pgo:
        parts.extend(pgo.cli_args())
    return shlex.join(parts)


def format_failure_triage_banner(
    suite_name: str,
    *,
    seed: int,
    shard_first: int,
    shard_count: int,
    signature: str,
    repro_cmd: str,
) -> str:
    """Return a concise 3-line triage banner for stderr on any shard failure."""
    shard_end = shard_first + max(shard_count, 1) - 1
    clean_sig = " ".join(signature.split()) or "unknown failure"
    return "\n".join((
        f"[DST FAIL] suite={suite_name} seed={seed} shard={shard_first}..{shard_end} (count={shard_count})",
        f"[DST FAIL] reason={clean_sig}",
        f"[DST FAIL] repro: {repro_cmd}",
    ))


def _parse_sccache_hit_rate(text: str) -> str | None:
    overall = re.search(r"Cache hits?\s+rate\s+([0-9]+(?:\.[0-9]+)?)\s*%", text)
    rust_rate = re.search(r"Cache hits?\s+rate\s+\(Rust\)\s+([0-9]+(?:\.[0-9]+)?)\s*%", text)
    if overall:
        rate = f"{overall.group(1)}%"
        if rust_rate:
            return f"{rate} (Rust: {rust_rate.group(1)}%)"
        return rate
    hits_m = re.search(r"^Cache hits\s+(\d+)\s*$", text, re.MULTILINE)
    misses_m = re.search(r"^Cache misses\s+(\d+)\s*$", text, re.MULTILINE)
    if hits_m and misses_m:
        hits = int(hits_m.group(1))
        misses = int(misses_m.group(1))
        total = hits + misses
        if total == 0:
            return "n/a (0 requests)"
        return f"{(100.0 * hits / total):.2f}%"
    return None


def run_doctor(
    *,
    profile: str = "dst",
    buggify: bool = True,
    sancov: bool = False,
    fast_crypto: bool = False,
    pgo: Pgo | None = None,
    root: Path | None = None,
    env: dict[str, str] | None = None,
    which_fn: Any = None,
    disk_usage_fn: Any = None,
    run_fn: Any = None,
    plat: str | None = None,
    out: Any = None,
) -> int:
    """Preflight environment health check. Exits 0 if healthy, 1 on critical blockers."""
    base = ROOT if root is None else root
    cur_env = os.environ if env is None else env
    finder = shutil.which if which_fn is None else which_fn
    usage_fn = shutil.disk_usage if disk_usage_fn is None else disk_usage_fn
    runner = subprocess.run if run_fn is None else run_fn
    cur_plat = sys.platform if plat is None else plat
    stream = sys.stdout if out is None else out

    blockers: list[str] = []
    warnings: list[str] = []

    print(f"=== RTDB DST Doctor (profile={profile}) ===", file=stream)

    # 1. cargo availability (critical blocker)
    cargo_bin = finder("cargo")
    if cargo_bin:
        print(f"[OK]   cargo: {cargo_bin}", file=stream)
    else:
        blockers.append("cargo not found on PATH")
        print("[FAIL] cargo: not found on PATH", file=stream)

    # 2. sccache status + hit-rate (timeout=2s)
    sccache_bin = finder("sccache")
    if not sccache_bin:
        warnings.append("sccache not found")
        print("[WARN] sccache: not found on PATH", file=stream)
    else:
        try:
            proc = runner(
                [sccache_bin, "--show-stats"],
                cwd=base,
                env=dict(cur_env),
                capture_output=True,
                text=True,
                timeout=2,
                check=False,
            )
            if proc.returncode == 0:
                rate = _parse_sccache_hit_rate(proc.stdout) or "unknown"
                print(f"[OK]   sccache: {sccache_bin} (hit-rate: {rate})", file=stream)
            else:
                detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip().splitlines()[0]
                warnings.append("sccache stats unavailable")
                print(f"[WARN] sccache: {sccache_bin} (stats unavailable: {detail})", file=stream)
        except (OSError, subprocess.TimeoutExpired) as exc:
            warnings.append("sccache stats timed out")
            print(f"[WARN] sccache: {sccache_bin} (stats unavailable: {exc})", file=stream)

    # 3. fast linker status
    combined_flags = cur_env.get("CARGO_ENCODED_RUSTFLAGS", "") + " " + cur_env.get("RUSTFLAGS", "")
    if "-fuse-ld=" in combined_flags or "linker=" in combined_flags:
        print("[OK]   fast linker: configured via RUSTFLAGS", file=stream)
    elif cur_plat.startswith("linux"):
        mold_bin = finder("mold")
        lld_bin = finder("lld") or finder("ld.lld")
        if mold_bin:
            print(f"[OK]   fast linker: mold ({mold_bin})", file=stream)
        elif lld_bin:
            print(f"[OK]   fast linker: lld ({lld_bin})", file=stream)
        else:
            warnings.append("no mold/lld fast linker on Linux")
            print("[WARN] fast linker: not found (install mold or lld for faster Linux links)", file=stream)
    elif cur_plat == "darwin":
        print("[OK]   fast linker: macOS system ld (native; preserves sccache keys)", file=stream)
    else:
        print(f"[OK]   fast linker: system default ({cur_plat})", file=stream)

    # 4. free disk space (critical if < 5 GiB, warning if < 30 GiB)
    try:
        usage = usage_fn(base)
        free_gib = usage.free / float(1024 ** 3)
        if free_gib < DOCTOR_DISK_CRITICAL_GIB:
            blockers.append(f"free disk {free_gib:.1f} GiB < {DOCTOR_DISK_CRITICAL_GIB:.0f} GiB")
            print(
                f"[FAIL] disk: {free_gib:.1f} GiB free (< {DOCTOR_DISK_CRITICAL_GIB:.0f} GiB critical minimum)",
                file=stream,
            )
        elif free_gib < DOCTOR_DISK_WARN_GIB:
            warnings.append(f"low free disk ({free_gib:.1f} GiB < {DOCTOR_DISK_WARN_GIB:.0f} GiB)")
            print(
                f"[WARN] disk: {free_gib:.1f} GiB free (< {DOCTOR_DISK_WARN_GIB:.0f} GiB recommended)",
                file=stream,
            )
        else:
            print(f"[OK]   disk: {free_gib:.1f} GiB free", file=stream)
    except OSError as exc:
        warnings.append(f"disk check failed: {exc}")
        print(f"[WARN] disk: unable to inspect free space ({exc})", file=stream)

    # 5. prebuilt binaries count from .dst-bins.json
    cache_path = dst_bins_cache_path(profile, root=base)
    cache = load_dst_bins_cache(profile, root=base)
    entries = cache.get("entries", {})
    valid_total = 0
    for entry in entries.values():
        if isinstance(entry, dict) and isinstance(entry.get("executable"), str):
            if _is_executable_file(Path(entry["executable"])):
                valid_total += 1
    matching_targets = 0
    for target in ALL_TARGETS:
        key = dst_bins_cache_key(
            target_package(target),
            target,
            buggify=buggify,
            sancov=sancov,
            fast_crypto=fast_crypto,
            pgo=pgo,
        )
        entry = entries.get(key)
        if isinstance(entry, dict) and isinstance(entry.get("executable"), str):
            if _is_executable_file(Path(entry["executable"])):
                matching_targets += 1
    print(
        f"[OK]   prebuilt binaries: {matching_targets}/{len(ALL_TARGETS)} targets cached "
        f"({valid_total} valid total in {cache_path})",
        file=stream,
    )

    # 6. cargo metadata --no-deps --offline check (timeout=5s)
    if not cargo_bin:
        print("[FAIL] cargo metadata: skipped (cargo missing)", file=stream)
    else:
        try:
            meta = runner(
                [cargo_bin, "metadata", "--no-deps", "--offline", "--format-version", "1"],
                cwd=base,
                env=dict(cur_env),
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if meta.returncode == 0:
                pkg_count = None
                try:
                    parsed = json.loads(meta.stdout)
                    if isinstance(parsed, dict) and isinstance(parsed.get("packages"), list):
                        pkg_count = len(parsed["packages"])
                except ValueError:
                    pkg_count = None
                suffix = f" ({pkg_count} workspace packages)" if pkg_count is not None else ""
                print(f"[OK]   cargo metadata: ok{suffix}", file=stream)
            else:
                detail = (meta.stderr or meta.stdout or f"exit {meta.returncode}").strip().splitlines()[0]
                blockers.append(f"cargo metadata failed: {detail}")
                print(f"[FAIL] cargo metadata: failed ({detail})", file=stream)
        except (OSError, subprocess.TimeoutExpired) as exc:
            blockers.append(f"cargo metadata error: {exc}")
            print(f"[FAIL] cargo metadata: failed ({exc})", file=stream)

    status = "HEALTHY" if not blockers else f"UNHEALTHY ({len(blockers)} critical blocker(s))"
    print(f"Summary: {status}, {len(warnings)} warning(s)", file=stream)
    return 1 if blockers else 0


def extract_reproducer(output: str) -> dict[str, Any] | None:
    """Extract the `ddmin` Replay reproducer emitted by `support/shrink.rs`.

    >>> extract_reproducer("panicked\\nReplay: RTDB_SIM_ADAPTIVE_STEPS=0 RTDB_DST_SEED=42 RTDB_DST_MASK=1,5,9\\n")
    {'replay_line': 'RTDB_SIM_ADAPTIVE_STEPS=0 RTDB_DST_SEED=42 RTDB_DST_MASK=1,5,9', 'seed': 42, 'mask': '1,5,9', 'adaptive_steps': '0'}
    >>> extract_reproducer("Replay: RTDB_DST_SEED=7\\n")
    {'replay_line': 'RTDB_DST_SEED=7', 'seed': 7}
    >>> extract_reproducer("no replay line") is None
    True
    """
    matches = REPLAY_LINE_RE.findall(output)
    if not matches:
        return None
    replay_line = matches[-1].strip()
    info: dict[str, Any] = {"replay_line": replay_line}
    if "RTDB_DST_REPLAY_RATE=1 " in replay_line:
        info["sampled_replay"] = True
    seed_match = DST_SEED_RE.search(replay_line)
    if seed_match:
        info["seed"] = int(seed_match.group(1))
    mask_match = DST_MASK_RE.search(replay_line)
    if mask_match:
        info["mask"] = mask_match.group(1)
    adaptive_match = ADAPTIVE_RE.search(replay_line)
    if adaptive_match:
        info["adaptive_steps"] = adaptive_match.group(1)
    return info


PANIC_SITE = re.compile(r"panicked at ([^\n]+?\.rs:\d+)(?::\d+)?:[ \t]*")
ANOMALY = re.compile(r'\b(?:anomaly(?:[ _-]code)?|code)["\x27]?\s*[:=]\s*["\x27]?([\w.-]+)', re.I)


def failure_signature(output: str) -> str:
    """Identify the panic before Replay, ignoring subsequent worker join panics."""
    diagnostic = output.rsplit("\nReplay:", 1)[0]
    site = PANIC_SITE.search(diagnostic, max(0, diagnostic.rfind("panicked at ")))
    payload = diagnostic[site.end():] if site else diagnostic
    code = ANOMALY.search(payload)
    if site:
        message = payload.strip().partition("\n")[0]
    else:
        message = next((line.strip() for line in reversed(payload.splitlines())
                        if line.strip() and not line.startswith(("Replay:", "running ", "test "))),
                       "unknown failure")
    message = re.sub(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?Z?", "#", message)
    message = re.sub(r"\b(?:0x[\da-fA-F]+|\d+(?:\.\d+)?)(?:ns|us|ms|s)?\b", "#", message)
    parts = [site[1] if site else "", code[1] if code else "", message]
    return " ".join(filter(None, parts))


def feature_args(buggify: bool, fast_crypto: bool, sancov: bool = False) -> list[str]:
    features = []
    if buggify:
        features.append("rtdb-buggify/buggify")
    if fast_crypto:
        features.append("dst-fast-crypto")
    if sancov:
        features.append("rtdb-guidance/sancov")
    return ["--features", ",".join(features)] if features else []


def append_rustflags(env: dict[str, str], flags: tuple[str, ...] | list[str]) -> None:
    if not flags:
        return
    # Cargo splits plain RUSTFLAGS on spaces, including spaces in profile paths.
    if "CARGO_ENCODED_RUSTFLAGS" not in env and any(" " in flag for flag in flags):
        env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(env.get("RUSTFLAGS", "").split())
    # Setting RUSTFLAGS/CARGO_ENCODED_RUSTFLAGS overrides `.cargo/config.toml`'s `[build].rustflags`,
    # so always preserve `--cfg tokio_unstable` required by DeterministicEffects.
    if "CARGO_ENCODED_RUSTFLAGS" in env:
        existing = env["CARGO_ENCODED_RUSTFLAGS"]
        parts = [p for p in existing.split("\x1f") if p] if existing else []
        if "tokio_unstable" not in parts:
            parts.extend(["--cfg", "tokio_unstable"])
        parts.extend(flags)
        env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(parts)
    else:
        existing = env.get("RUSTFLAGS", "").strip()
        prefix = "" if "tokio_unstable" in existing else "--cfg tokio_unstable"
        joined = " ".join(flags)
        env["RUSTFLAGS"] = " ".join(p for p in (prefix, existing, joined) if p)


def host_target_triple(env: dict[str, str] | None = None) -> str:
    """Resolve the host target so PGO flags skip build scripts and proc macros."""
    proc = subprocess.run(
        ["rustc", "-vV"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if proc.returncode == 0:
        for line in proc.stdout.splitlines():
            if line.startswith("host:"):
                triple = line.split(":", 1)[1].strip()
                if triple:
                    return triple
    raise SystemExit("could not determine the rustc host target for PGO")


def apply_sancov_env(env: dict[str, str], *, sancov: bool) -> None:
    if not sancov:
        return
    wrapper = str(SANCOV_WRAPPER)
    current = env.get("RUSTC_WRAPPER", "").strip()
    if current and os.path.abspath(current) != os.path.abspath(wrapper):
        env["DST_INNER_RUSTC_WRAPPER"] = current
    env["RUSTC_WRAPPER"] = wrapper
    env.setdefault("DST_WORKSPACE_ROOT", str(ROOT))
    if "sccache" in os.path.basename(env.get("DST_INNER_RUSTC_WRAPPER", "")):
        env["CARGO_INCREMENTAL"] = "0"


def apply_fast_linker_env(env: dict[str, str], *, platform: str | None = None) -> str | None:
    """Auto-detect a fast linker (`mold`/`lld`) on Linux when not configured.

    A Mac keeps its own: a flag for the linker is part of the key of every library, so the fleet
    would compile all of them again, and RUSTFLAGS would replace the flags of `.cargo/config.toml`.
    """
    combined = env.get("CARGO_ENCODED_RUSTFLAGS", "") + " " + env.get("RUSTFLAGS", "")
    if "-fuse-ld=" in combined or "linker=" in combined:
        return None
    plat = sys.platform if platform is None else platform
    if plat.startswith("linux"):
        if shutil.which("mold"):
            append_rustflags(env, ("-C", "link-arg=-fuse-ld=mold"))
            return "mold"
        if shutil.which("lld") or shutil.which("ld.lld"):
            append_rustflags(env, ("-C", "link-arg=-fuse-ld=lld"))
            return "lld"
    return None


DARWIN_COMMAND_LINE_TOOLS_DIR = "/Library/Developer/CommandLineTools"
CARGO_PROGRESS_INTERVAL_SECONDS = 5.0
CARGO_PROGRESS_ARTIFACT_INTERVAL = 25
CARGO_MAX_ERROR_DIAGNOSTICS = 5
_CARGO_STDERR_ERROR_RE = re.compile(r"^error(?:\[[^\]]+\])?:")


def apply_sccache_env(env: dict[str, str], *, use_sccache: bool, which_fn: Any = None) -> None:
    if use_sccache and "RUSTC_WRAPPER" not in env:
        finder = shutil.which if which_fn is None else which_fn
        wrapper = finder("sccache")
        if wrapper:
            env["RUSTC_WRAPPER"] = wrapper
    if "sccache" in os.path.basename(env.get("RUSTC_WRAPPER", "")):
        env["CARGO_INCREMENTAL"] = "0"
    elif "CARGO_INCREMENTAL" not in env:
        env["CARGO_INCREMENTAL"] = "0"


def cache_safe_cargo_env(
    base_env: dict[str, str] | None = None,
    *,
    use_sccache: bool = True,
    system: str | None = None,
    which_fn: Any = None,
    clt_dir: str = DARWIN_COMMAND_LINE_TOOLS_DIR,
) -> dict[str, str]:
    """Return a copy of base_env with cache-safe Cargo defaults when absent.

    - On macOS (Darwin), sets DEVELOPER_DIR=/Library/Developer/CommandLineTools
      when DEVELOPER_DIR is absent and that directory exists.
    - Sets RUSTC_WRAPPER=<path-to-sccache> when RUSTC_WRAPPER is absent,
      use_sccache is True, and sccache is on PATH. Explicit overrides
      (including RUSTC_WRAPPER="") are preserved.
    - Defaults CARGO_INCREMENTAL=0 when absent (and forces 0 when sccache is active).
    - Never sets CARGO_TARGET_DIR or modifies RUSTFLAGS.
    """
    env = dict(os.environ if base_env is None else base_env)
    sys_name = platform.system() if system is None else system
    if sys_name.lower() == "darwin" and "DEVELOPER_DIR" not in env and os.path.isdir(clt_dir):
        env["DEVELOPER_DIR"] = clt_dir
    apply_sccache_env(env, use_sccache=use_sccache, which_fn=which_fn)
    return env


def _format_build_progress(label: str, elapsed_s: float, artifacts: int, latest: str | None = None) -> str:
    suffix = f" (latest: {latest})" if latest else ""
    crate_word = "crate" if artifacts == 1 else "crates"
    return f"[build {label}] {int(round(elapsed_s))}s: {artifacts} {crate_word} built{suffix}"


def stream_cargo_build_lines(
    lines: Any,
    *,
    label: str = "cargo",
    progress_out: Any = None,
    progress_interval: float = CARGO_PROGRESS_INTERVAL_SECONDS,
    artifact_interval: int = CARGO_PROGRESS_ARTIFACT_INTERVAL,
    max_errors: int = CARGO_MAX_ERROR_DIAGNOSTICS,
    clock: Any = time.monotonic,
    quiet: bool = False,
) -> dict[str, Any]:
    """Stream Cargo JSON+stderr lines, emitting throttled progress and capturing errors + executables."""
    out = sys.stderr if progress_out is None else progress_out
    started = clock()
    last_report = started
    artifacts = 0
    artifacts_since_report = 0
    latest: str | None = None
    executables: dict[str, Path] = {}
    json_errors: list[str] = []
    json_error_total = 0
    stderr_errors: list[str] = []
    stderr_error_total = 0
    stderr_tail: deque[str] = deque(maxlen=40)

    def emit(now: float) -> None:
        if quiet or out is None:
            return
        print(
            _format_build_progress(label, max(0.0, now - started), artifacts, latest),
            file=out,
            flush=True,
        )

    for raw_line in lines:
        stripped = raw_line.strip()
        if not stripped:
            continue
        parsed: dict[str, Any] | None = None
        if stripped.startswith("{"):
            try:
                candidate = json.loads(stripped)
                if isinstance(candidate, dict):
                    parsed = candidate
            except json.JSONDecodeError:
                parsed = None
        if parsed is not None:
            reason = parsed.get("reason")
            if reason == "compiler-artifact":
                artifacts += 1
                artifacts_since_report += 1
                target = parsed.get("target")
                target_name = target.get("name") if isinstance(target, dict) else None
                if isinstance(target_name, str) and target_name:
                    latest = target_name
                    exe = parsed.get("executable")
                    if exe:
                        executables[target_name] = Path(exe)
                now = clock()
                if artifacts_since_report >= artifact_interval or (now - last_report) >= progress_interval:
                    emit(now)
                    last_report = now
                    artifacts_since_report = 0
            elif reason == "compiler-message":
                message = parsed.get("message")
                if isinstance(message, dict) and message.get("level") == "error":
                    rendered = (message.get("rendered") or message.get("message") or "").rstrip()
                    if rendered:
                        json_error_total += 1
                        if len(json_errors) < max_errors:
                            json_errors.append(rendered)
            elif parsed.get("executable") and isinstance(parsed.get("target"), dict):
                target_name = parsed["target"].get("name")
                if isinstance(target_name, str) and target_name:
                    executables[target_name] = Path(parsed["executable"])
        else:
            stderr_tail.append(raw_line.rstrip("\n"))
            if _CARGO_STDERR_ERROR_RE.match(stripped):
                stderr_error_total += 1
                if len(stderr_errors) < max_errors:
                    stderr_errors.append(stripped)

    elapsed = max(0.0, clock() - started)
    if json_errors:
        errors, total_errors = json_errors, json_error_total
    else:
        errors, total_errors = stderr_errors, stderr_error_total
    return {
        "artifacts": artifacts,
        "latest": latest,
        "elapsed_seconds": elapsed,
        "executables": executables,
        "errors": errors,
        "total_errors": total_errors,
        "stderr_tail": list(stderr_tail),
    }


def _emit_cargo_build_result(
    code: int,
    label: str,
    summary: dict[str, Any],
    *,
    progress_out: Any = None,
    quiet: bool = False,
) -> None:
    out = sys.stderr if progress_out is None else progress_out
    if out is None:
        return
    if code == 0:
        if not quiet:
            print(
                _format_build_progress(
                    label,
                    summary["elapsed_seconds"],
                    summary["artifacts"],
                    summary["latest"],
                ),
                file=out,
                flush=True,
            )
        return
    print(
        f"[build {label}] failed (exit {code}) after "
        f"{int(round(summary['elapsed_seconds']))}s "
        f"({summary['artifacts']} crates built)",
        file=out,
        flush=True,
    )
    if summary["errors"]:
        for diag in summary["errors"]:
            print(diag, file=out, flush=True)
        omitted = summary["total_errors"] - len(summary["errors"])
        if omitted > 0:
            print(f"... and {omitted} more error(s)", file=out, flush=True)
    elif summary["stderr_tail"]:
        for line in summary["stderr_tail"]:
            print(line, file=out, flush=True)


def _s3_bin_cache_config(env: dict[str, str]):
    if env.get("RTDB_DST_NO_BIN_CACHE") == "1":
        return None
    bucket = (env.get("RTDB_DST_BIN_CACHE_BUCKET") or env.get("SCCACHE_BUCKET") or "").strip()
    if not bucket:
        return None
    aws_bin = shutil.which("aws")
    if not aws_bin:
        return None
    region = (env.get("RTDB_DST_BIN_CACHE_REGION") or env.get("SCCACHE_REGION") or "eu-north-1").strip()
    rw_mode = (env.get("RTDB_DST_BIN_CACHE_RW_MODE") or env.get("SCCACHE_S3_RW_MODE") or "READ_WRITE").strip().upper()
    return bucket, region, rw_mode != "READ_ONLY", aws_bin


def _rust_inputs_digest(paths: tuple[str, ...]) -> str | None:
    h = hashlib.sha256()
    try:
        trees = subprocess.run(
            ["git", "rev-parse", *(f"HEAD:{p}" for p in paths)],
            cwd=ROOT, capture_output=True, text=True, timeout=15, check=False,
        )
        if trees.returncode != 0:
            return None
        h.update(trees.stdout.encode("utf-8"))
        status = subprocess.run(
            ["git", "status", "--porcelain", "--", *paths],
            cwd=ROOT, capture_output=True, text=True, timeout=15, check=False,
        )
        if status.returncode != 0:
            return None
        for line in sorted(status.stdout.splitlines()):
            rel = line[3:].split(" -> ")[-1].strip().strip('"')
            h.update(line.encode("utf-8"))
            p = ROOT / rel
            if p.is_file():
                h.update(hashlib.sha256(p.read_bytes()).hexdigest().encode("utf-8"))
    except (OSError, subprocess.TimeoutExpired):
        return None
    return h.hexdigest()


def _dst_binary_cache_key(
    profile: str,
    buggify: bool,
    fast_crypto: bool,
    targets: tuple[str, ...],
    env: dict[str, str],
    sancov: bool = False,
    profdata_sha256: str | None = None,
) -> str | None:
    tree_sha = _rust_inputs_digest(("Cargo.toml", "Cargo.lock", "rust", ".cargo"))
    if not tree_sha:
        return None
    rustc = subprocess.run(["rustc", "--version"], cwd=ROOT, env=env, capture_output=True, text=True, timeout=15, check=False)
    rustc_ver = rustc.stdout.strip() if rustc.returncode == 0 else "unknown"
    payload = {
        "schema": "dst-bin-v2",
        "repo": "rtdb",
        "platform": f"{sys.platform}-{platform.machine().lower()}",
        "rustc": rustc_ver,
        "profile": profile,
        "buggify": buggify,
        "fast_crypto": fast_crypto,
        "sancov": sancov,
        "sancov_crates": env.get("DST_SANCOV_CRATES", ""),
        "targets": sorted(targets),
        "rustflags": env.get("CARGO_ENCODED_RUSTFLAGS") or env.get("RUSTFLAGS", ""),
        "tree_sha256": tree_sha,
    }
    if profdata_sha256:
        payload["profdata_sha256"] = profdata_sha256
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def _try_restore_dst_binaries(targets: tuple[str, ...], key: str, cfg) -> dict[str, Path] | None:
    bucket, region, _, aws_bin = cfg
    plat = f"{sys.platform}-{platform.machine().lower()}"
    dest_dir = ROOT / "target" / "dst-bin-cache" / key
    dest_dir.mkdir(parents=True, exist_ok=True)
    binaries: dict[str, Path] = {}
    for target in sorted(targets):
        dest = dest_dir / target
        if dest.is_file() and os.access(dest, os.X_OK):
            binaries[target] = dest
            continue
        gz_path = dest_dir / f"{target}.gz.tmp"
        s3_uri = f"s3://{bucket}/dst-bin-v1/rtdb/{plat}/{key}/{target}.gz"
        try:
            res = subprocess.run(
                [aws_bin, "--region", region, "s3", "cp", s3_uri, str(gz_path), "--only-show-errors"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180, check=False,
            )
            if res.returncode != 0 or not gz_path.is_file():
                gz_path.unlink(missing_ok=True)
                return None
            tmp_bin = dest_dir / f"{target}.tmp"
            with gzip.open(gz_path, "rb") as src, tmp_bin.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            gz_path.unlink(missing_ok=True)
            tmp_bin.chmod(0o755)
            tmp_bin.replace(dest)
            binaries[target] = dest
        except (OSError, subprocess.TimeoutExpired):
            gz_path.unlink(missing_ok=True)
            return None
    return binaries


def _try_store_dst_binaries(binaries: dict[str, Path], key: str, cfg) -> None:
    bucket, region, read_write, aws_bin = cfg
    if not read_write:
        return
    plat = f"{sys.platform}-{platform.machine().lower()}"
    with tempfile.TemporaryDirectory(prefix="rtdb-dst-bin-store-") as tmp:
        tmp_dir = Path(tmp)
        for target, exe_path in sorted(binaries.items()):
            if not exe_path.is_file():
                continue
            gz_path = tmp_dir / f"{target}.gz"
            s3_uri = f"s3://{bucket}/dst-bin-v1/rtdb/{plat}/{key}/{target}.gz"
            try:
                with exe_path.open("rb") as src, gzip.open(gz_path, "wb", compresslevel=3) as dst:
                    shutil.copyfileobj(src, dst)
                subprocess.run(
                    [aws_bin, "--region", region, "s3", "cp", str(gz_path), s3_uri, "--only-show-errors"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=240, check=False,
                )
            except (OSError, subprocess.TimeoutExpired):
                pass


def build_test_binaries(
    profile: str,
    buggify: bool,
    build_jobs: int | None,
    targets: tuple[str, ...] = ("sim", "sim_model", "sim_wire", "sim_tree"),
    *,
    use_sccache: bool = True,
    fast_crypto: bool = False,
    sancov: bool = False,
    use_fast_linker: bool = True,
    pgo: Pgo | None = None,
) -> dict[str, Path]:
    if not targets:
        return {}
    by_package: dict[str, list[str]] = {}
    for target in targets:
        by_package.setdefault(target_package(target), []).append(target)

    env = cache_safe_cargo_env(os.environ, use_sccache=use_sccache)
    env.setdefault("CARGO_NET_GIT_FETCH_WITH_CLI", "true")
    apply_sancov_env(env, sancov=sancov)
    if use_fast_linker:
        linker = apply_fast_linker_env(env)
        if linker:
            print(f"[dst-fleet] using fast linker: {linker}", flush=True)
    if build_jobs is not None:
        env["CARGO_BUILD_JOBS"] = str(build_jobs)
    profdata_sha256 = pgo.prepare_build() if pgo else None
    if pgo:
        append_rustflags(env, [f"-Cprofile-{pgo.mode}={pgo.path}"])

    cfg = _s3_bin_cache_config(env)
    cache_key = _dst_binary_cache_key(
        profile, buggify, fast_crypto, targets, env, sancov=sancov, profdata_sha256=profdata_sha256,
    ) if cfg else None
    if cfg and cache_key:
        restored = _try_restore_dst_binaries(targets, cache_key, cfg)
        if restored is not None:
            save_dst_bins_cache(
                profile,
                restored,
                buggify=buggify,
                sancov=sancov,
                fast_crypto=fast_crypto,
                pgo=pgo,
            )
            print(f"[dst-fleet] restored {len(restored)} DST binaries from S3 cache ({cache_key[:12]})", flush=True)
            return restored

    t0 = time.monotonic()
    target_args = ["--target", host_target_triple(env)] if pgo else []
    if profdata_sha256:
        # Replacing a merged profile in place leaves Cargo's RUSTFLAGS unchanged.
        target_args.extend(["--target-dir", f"target/dst-pgo/{profdata_sha256}"])
    binaries: dict[str, Path] = {}
    for package, pkg_targets in by_package.items():
        cmd = [
            "cargo",
            "test",
            "--no-run",
            "--locked",
            "--profile",
            profile,
            "--message-format=json-render-diagnostics",
            *target_args,
            "-p",
            package,
        ]
        for target in pkg_targets:
            cmd.extend(["--test", target])
        cmd.extend(feature_args(buggify, fast_crypto, sancov))

        label = ",".join(pkg_targets) if len(pkg_targets) <= 3 else f"{pkg_targets[0]}+{len(pkg_targets) - 1}"
        print(f"[dst-fleet] building binaries: {' '.join(cmd)}", flush=True)
        with subprocess.Popen(
            cmd,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            bufsize=1,
        ) as proc:
            assert proc.stdout is not None
            summary = stream_cargo_build_lines(proc.stdout, label=label)
            code = proc.wait()
        _emit_cargo_build_result(code, label, summary)
        if code != 0:
            raise SystemExit(code)

        wanted_pkg = set(pkg_targets)
        for name, exe in summary["executables"].items():
            if name in wanted_pkg:
                binaries[name] = exe

    missing = set(targets) - binaries.keys()
    if missing:
        raise RuntimeError(f"failed to locate compiled test binaries: {sorted(missing)}")
    save_dst_bins_cache(
        profile,
        binaries,
        buggify=buggify,
        sancov=sancov,
        fast_crypto=fast_crypto,
        pgo=pgo,
    )
    if cfg and cache_key:
        _try_store_dst_binaries(binaries, cache_key, cfg)
    print(f"[dst-fleet] built {len(binaries)} DST binaries in {time.monotonic() - t0:.2f}s", flush=True)
    return binaries


def staged_binary(
    directory: Path,
    target: str,
    profile: str,
    buggify: bool,
    fast_crypto: bool = False,
    sancov: bool = False,
    pgo: Pgo | None = None,
) -> Path:
    """Keep the profile and feature in the filename so replay flags match the build.

    >>> staged_binary(Path("bin"), "sim", "dst-farm", True).name
    'sim-dst-farm-buggify'
    >>> staged_binary(Path("bin"), "sim", "dst", False).name
    'sim-dst'
    >>> staged_binary(Path("bin"), "sim_tree", "dst", True, False, True).name
    'sim_tree-dst-buggify-sancov'
    """
    suffix = (
        ("-buggify" if buggify else "")
        + ("-fast-crypto" if fast_crypto else "")
        + ("-sancov" if sancov else "")
        + (pgo.suffix() if pgo else "")
    )
    return directory.resolve() / f"{target}-{profile}{suffix}"


# Processor seconds for one seed, or for one test of the regression corpus. A simulation that
# loops stays silent, and would hold up its campaign for ever. Processor time does not depend on what else runs.
SEED_CPU_SECS = 1800
# A test that waits uses no processor, so the clock ends it, after this many times its limit.
WALL_FACTOR = 10


def run_test_filter(
    binary: Path,
    test_name: str,
    extra_env: dict[str, str],
    nocapture: bool = False,
    cpu_secs: int | None = None,
) -> tuple[bool, float, str]:
    cpu_secs = cpu_secs or SEED_CPU_SECS
    # The shell sets the limit and becomes the test, so the kernel ends it (SIGXCPU).
    cmd = ["/bin/sh", "-c", f'ulimit -S -t {cpu_secs} && exec "$0" "$@"', str(binary), "--exact", test_name]
    if nocapture:
        cmd.append("--nocapture")
    env = os.environ.copy()
    # The fleet owns exact, disjoint ranges. Standalone replay pins must not override them.
    for prefix in ("RTDB_SIM", "RTDB_SIM_MODEL", "RTDB_SIM_WIRE", "RTDB_SIM_TREE"):
        env.pop(f"{prefix}_SEED", None)
        env.pop(f"{prefix}_SHARD", None)
    for key in ("RTDB_DST_SEED", "RTDB_DST_MASK", "RTDB_DST_FLEET_SHARD", "RTDB_DST_REPLAY_RATE"):
        env.pop(key, None)
    env.setdefault("RUST_MIN_STACK", "33554432")
    env.update(extra_env)
    t0 = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=cpu_secs * WALL_FACTOR,
        )
    except OSError as error:
        return False, time.monotonic() - t0, f"{binary}: {error}\n"
    except subprocess.TimeoutExpired as error:
        said = error.stdout or b""
        said = said if isinstance(said, str) else said.decode(errors="replace")
        return False, time.monotonic() - t0, said + no_end(test_name, extra_env, "waits")
    elapsed = time.monotonic() - t0
    output = proc.stdout
    if proc.returncode == -signal.SIGXCPU:
        output += no_end(test_name, extra_env, f"used its {cpu_secs} s of processor time")
    return proc.returncode == 0, elapsed, output


def no_end(test_name: str, env: dict[str, str], why: str) -> str:
    """Name the seeds of a test that was stopped, since it cannot name them itself.

    >>> no_end("sweep", {"RTDB_SIM_FIRST": "7", "RTDB_SIM_SEEDS": "2", "RUST_LOG": "warn"}, "waits")
    '\\nNO END: sweep waits (RTDB_SIM_FIRST=7 RTDB_SIM_SEEDS=2)\\n'
    """
    seeds = " ".join(f"{key}={value}" for key, value in env.items() if key.endswith(("_FIRST", "_SEEDS", "_SEED")))
    return f"\nNO END: {test_name} {why}{f' ({seeds})' if seeds else ''}\n"


def run_regression_corpus(
    binaries: dict[str, Path],
    pool: ThreadPoolExecutor,
    artifacts_dir: Path | None = None,
    *,
    rust_log: str | None = None,
    backtrace: bool = False,
    fail_fast: bool = False,
) -> list[dict[str, Any]]:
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
    if "sim_tree" in binaries:
        checks.append(("sim_tree", "the_same_choices_give_the_same_cluster"))
    checks = [(name, test) for name, test in checks if name in binaries]
    extra_env: dict[str, str] = {}
    if rust_log is not None:
        extra_env["RUST_LOG"] = rust_log
    if backtrace:
        extra_env["RUST_BACKTRACE"] = "1"
    results = []
    if fail_fast:
        for bin_name, test_name in checks:
            ok, elapsed, out = run_test_filter(binaries[bin_name], test_name, dict(extra_env))
            status = "PASS" if ok else "FAIL"
            print(f"[dst-fleet] regression: {bin_name}::{test_name} -> {status} ({elapsed:.2f}s)", flush=True)
            if not ok:
                sys.stderr.write(out)
                if artifacts_dir is not None:
                    failures_dir = artifacts_dir / "failures"
                    failures_dir.mkdir(parents=True, exist_ok=True)
                    (failures_dir / f"regression-{bin_name}-{test_name}.log").write_text(out)
            results.append(
                {
                    "binary": bin_name,
                    "test": test_name,
                    "passed": ok,
                    "elapsed_secs": round(elapsed, 3),
                }
            )
            if not ok:
                break
        return results
    futures = [pool.submit(run_test_filter, binaries[name], test, dict(extra_env)) for name, test in checks]
    for (bin_name, test_name), future in zip(checks, futures):
        ok, elapsed, out = future.result()
        status = "PASS" if ok else "FAIL"
        print(f"[dst-fleet] regression: {bin_name}::{test_name} -> {status} ({elapsed:.2f}s)", flush=True)
        if not ok:
            sys.stderr.write(out)
            if artifacts_dir is not None:
                failures_dir = artifacts_dir / "failures"
                failures_dir.mkdir(parents=True, exist_ok=True)
                (failures_dir / f"regression-{bin_name}-{test_name}.log").write_text(out)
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


class Suite(NamedTuple):
    name: str
    binary: Path
    test: str
    count: int
    prefix: str
    receipt_env: str
    cargo_test_target: str = ""


class ShardResult(NamedTuple):
    first: int
    count: int
    started: float
    finished: float
    passed: bool
    receipt: dict[str, Any] | None
    output: str
    failure_replays: tuple[dict[str, Any], ...] = ()


def shard_ranges(first: int, count: int, shards: int) -> list[tuple[int, int]]:
    """Return nonempty (first, count) pairs in seed order.

    >>> shard_ranges(7, 8, 3)
    [(7, 3), (10, 3), (13, 2)]
    >>> shard_ranges(0, 2, 5)
    [(0, 1), (1, 1)]
    >>> shard_ranges(1, 0, 4)
    []
    """
    width, extra = divmod(count, shards)
    return [
        (first + i * width + min(i, extra), width + int(i < extra))
        for i in range(min(shards, count))
    ]


def sweep_ranges(args: argparse.Namespace, count: int) -> list[tuple[int, int]]:
    if args.chunk_size is not None:
        end = args.first_seed + count
        return [(start, min(args.chunk_size, end - start))
                for start in range(args.first_seed, end, args.chunk_size)]
    return shard_ranges(args.first_seed, count, args.shards)


def check_recovery_traces(directory: Path, first: int, count: int, timeout: int = 1800) -> dict[str, Any]:
    """Replay the model runs' recovery traces through `rtdb-tracecheck`.

    Every seed must have left a trace. The last control reopens an accepted trace below its newest
    acknowledgement, which the checker must refuse, so a checker that accepts everything fails.
    """
    package = ROOT / "verification/rtdb"
    entry: dict[str, Any] = {"passed": False, "traces": 0, "acknowledgements": 0, "refused": [], "control": None}
    build = subprocess.run(["lake", "build", "rtdb-tracecheck"], cwd=package, capture_output=True, text=True, timeout=timeout)
    if build.returncode != 0:
        entry["error"] = f"rtdb-tracecheck did not build: {(build.stdout + build.stderr)[-2000:]}"
        return entry
    checker = package / ".lake/build/bin/rtdb-tracecheck"

    def replay(path: Path) -> tuple[int, str]:
        done = subprocess.run([str(checker), str(path)], capture_output=True, text=True, timeout=timeout)
        return done.returncode, (done.stdout + done.stderr).strip()

    witness = None
    for seed in range(first, first + count):
        path = directory / f"seed-{seed}.jsonl"
        if not path.is_file():
            entry["refused"].append({"seed": seed, "detail": "no trace"})
            continue
        entry["traces"] += 1
        code, detail = replay(path)
        if code != 0:
            entry["refused"].append({"seed": seed, "detail": detail})
            continue
        acknowledged = [event["ack"]["atPosition"] for event in map(json.loads, path.read_text().splitlines()) if "ack" in event]
        entry["acknowledgements"] += len(acknowledged)
        if acknowledged and witness is None:
            witness = path, max(acknowledged)
    if witness is not None:
        path, newest = witness
        control = directory / "control-lost-acknowledgement.jsonl"
        control.write_text(path.read_text() + json.dumps({"reopen": {"recovered": newest - 1}}) + "\n")
        code, detail = replay(control)
        entry["control"] = {"source": path.name, "caught": code != 0 and "lostAcknowledgement" in detail, "detail": detail}
    entry["passed"] = not entry["refused"] and bool(entry["control"]) and entry["control"]["caught"]
    return entry


def resolve_frontier_s3_config(
    env: dict[str, str],
    *,
    suite_name: str = "rtdb-cluster",
    enabled: bool = False,
    uri_override: str | None = None,
    rw_mode_override: str | None = None,
    which_fn: Any = shutil.which,
) -> dict[str, str] | None:
    """Resolve fail-open S3 frontier sync config for dst-engine suites."""
    if not enabled and not uri_override:
        return None
    aws_bin = which_fn("aws")
    if not aws_bin:
        return None
    bucket = (
        env.get("DST_FRONTIER_S3_BUCKET")
        or env.get("SCCACHE_BUCKET")
        or DEFAULT_FRONTIER_S3_BUCKET
    ).strip()
    region = (
        env.get("DST_FRONTIER_S3_REGION")
        or env.get("SCCACHE_REGION")
        or DEFAULT_FRONTIER_S3_REGION
    ).strip()
    uri = (uri_override or f"s3://{bucket}/dst-frontier-v2/rtdb/{suite_name}/frontier.txt").strip()
    raw_mode = (
        rw_mode_override
        or env.get("DST_FRONTIER_RW_MODE")
        or env.get("SCCACHE_S3_RW_MODE")
        or "READ_ONLY"
    ).strip().upper()
    rw_mode = "READ_WRITE" if raw_mode == "READ_WRITE" else "READ_ONLY"
    return {
        "aws_bin": aws_bin,
        "region": region,
        "uri": uri,
        "rw_mode": rw_mode,
    }


def split_frontier_recordings(text: str) -> list[str]:
    """Split concatenated dst-run/1 recordings into normalized blocks."""
    blocks: list[list[str]] = []
    current: list[str] = []
    for raw in text.splitlines():
        stripped = raw.strip()
        if stripped == FRONTIER_RECORDING_HEADER:
            if current:
                blocks.append(current)
            current = [FRONTIER_RECORDING_HEADER]
        elif current and stripped:
            current.append(raw.rstrip())
    if current:
        blocks.append(current)
    return ["\n".join(block) + "\n" for block in blocks if len(block) >= 3]


def merge_frontier_files(
    shard_files: list[Path],
    seed_file: Path | None,
    out_path: Path,
    *,
    limit: int = DEFAULT_FRONTIER_LIMIT,
) -> int:
    """Deterministically deduplicate and merge shard frontier files ahead of seed_file."""
    seen: set[str] = set()
    merged: list[str] = []
    sources: list[Path] = list(shard_files)
    if seed_file is not None and seed_file.is_file():
        sources.append(seed_file)
    for src in sources:
        if not src.is_file():
            continue
        try:
            text = src.read_text(encoding="utf-8")
        except OSError:
            continue
        for block in split_frontier_recordings(text):
            if block not in seen:
                seen.add(block)
                merged.append(block)
                if len(merged) >= limit:
                    break
        if len(merged) >= limit:
            break
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("".join(merged), encoding="utf-8")
    return len(merged)


def download_frontier_s3(
    cfg: dict[str, str],
    dest: Path,
    *,
    runner: Any = subprocess.run,
) -> bool:
    """Download the persistent S3 frontier fail-open (returns True when populated)."""
    try:
        proc = runner(
            [cfg["aws_bin"], "--region", cfg["region"], "s3", "cp", cfg["uri"], str(dest), "--only-show-errors"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=60,
            check=False,
        )
        return proc.returncode == 0 and dest.is_file() and dest.stat().st_size > 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def upload_frontier_s3(
    cfg: dict[str, str],
    src: Path,
    *,
    runner: Any = subprocess.run,
) -> bool:
    """Upload the merged frontier to S3 when rw_mode is READ_WRITE (fail-open offline)."""
    if cfg.get("rw_mode") != "READ_WRITE" or not src.is_file() or src.stat().st_size == 0:
        return False
    try:
        proc = runner(
            [cfg["aws_bin"], "--region", cfg["region"], "s3", "cp", str(src), cfg["uri"], "--only-show-errors"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=60,
            check=False,
        )
        return proc.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def run_shard(
    suite: Suite,
    first: int,
    count: int,
    directory: Path,
    shrink_mode: str = "unique",
    trace_dir: Path | None = None,
    frontier_file: Path | None = None,
    *,
    rust_log: str | None = None,
    backtrace: bool = False,
    replay_rate: float = 0.0,
    fast_crypto: bool = False,
) -> ShardResult:
    """Default only the sweep subprocess to warning-level logging.

    >>> from unittest.mock import patch
    >>> suite = Suite("sim", Path("sim"), "sweep", 8, "RTDB_SIM", "RTDB_SIM_RECEIPT_PATH")
    >>> with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True), patch("subprocess.run") as run:
    ...     run.return_value.returncode = 1
    ...     _ = run_shard(suite, 1, 8, Path(tmp))
    ...     print(run.call_args.kwargs["env"]["RUST_LOG"])
    ...     os.environ["RUST_LOG"] = "rtdb=trace"
    ...     _ = run_shard(suite, 1, 8, Path(tmp))
    ...     print(run.call_args.kwargs["env"]["RUST_LOG"])
    warn
    rtdb=trace
    """
    path = directory / f"{suite.name}-{first}.json"
    env = {
        "RUST_LOG": rust_log if rust_log is not None else os.environ.get("RUST_LOG", "warn"),
        f"{suite.prefix}_FIRST": str(first),
        f"{suite.prefix}_SEEDS": str(count),
        f"{suite.prefix}_THREADS": "1",
        suite.receipt_env: str(path),
        "RTDB_DST_NO_SHRINK": "0" if shrink_mode == "inline" else "1",
        "RTDB_DST_FLEET_SHARD": "1",
    }
    if backtrace:
        env["RUST_BACKTRACE"] = "1"
    if trace_dir is not None and suite.name == "sim_model":
        env["RTDB_SIM_RECOVERY_TRACE_DIR"] = str(trace_dir)
    if frontier_file is not None and suite.name == "sim_tree":
        env["DST_FRONTIER_FILE"] = str(frontier_file)
    if replay_rate:
        env["RTDB_DST_REPLAY_RATE"] = str(replay_rate)
    started = time.monotonic()
    budget = SEED_CPU_SECS * count * (2 if replay_rate else 1)
    ok, _, output = run_test_filter(suite.binary, suite.test, env, nocapture=True, cpu_secs=budget)
    finished = time.monotonic()
    data = None
    if ok or path.exists():
        try:
            receipt = json.loads(path.read_text())
            if not isinstance(receipt, dict) or receipt.get("suite") != suite.name:
                raise ValueError("unexpected suite")
            if receipt.get("seed_count") != count or receipt.get("seeds") != list(range(first, first + count)):
                raise ValueError("seed range mismatch")
            if not receipt.get("required_gates") or not receipt.get("coverage_min_seeds"):
                raise ValueError("missing suite coverage gates")
            if not {"sometimes_hits", "buggify_sites", "buggify_compiled", "failures"} <= receipt.keys():
                raise ValueError("missing sweep telemetry")
            if not isinstance(receipt["failures"], list) or not all(
                isinstance(f, dict) and isinstance(f.get("signature"), str) for f in receipt["failures"]
            ):
                raise ValueError("invalid failure records")
            if receipt.get("fast_crypto") is not fast_crypto:
                raise ValueError("binary fast-crypto mode differs from fleet request")
            sampled = receipt.get("replayed_seeds")
            if (not isinstance(sampled, list) or not all(isinstance(n, int) for n in sampled)
                    or sampled != sorted(set(sampled)) or not set(sampled).issubset(receipt["seeds"])
                    or (replay_rate == 1 and ok and sampled != receipt["seeds"])
                    or (not replay_rate and sampled)):
                raise ValueError("invalid or missing sampled replay telemetry")
            data = receipt
            ok = ok and not data.get("failures")
        except (OSError, ValueError) as error:
            ok = False
            output += f"\nInvalid shard receipt: {error}\n"
    return ShardResult(first, count, started, finished, ok, data, "" if ok else output)


def replay_failures(
    suite: Suite, result: ShardResult, directory: Path, args: argparse.Namespace,
    frontier_seed: Path | None, rust_log: str | None, backtrace: bool,
) -> ShardResult:
    """Retry each identified seed once, or the original range for an unattributed crash."""
    repro = extract_reproducer(result.output) or {}
    failures = (result.receipt or {}).get("failures", [])
    candidates = [repro.get("seed"), *(f.get("seed", f.get("first_seed")) for f in failures)]
    seeds = sorted({n for n in candidates if isinstance(n, int) and result.first <= n < result.first + result.count})
    ranges = [(seed, 1) for seed in seeds] or [(result.first, result.count)]
    attempts = []
    for first, count in ranges:
        with tempfile.TemporaryDirectory(dir=directory) as tmp:
            scratch = Path(tmp)
            frontier = None
            if suite.name == "sim_tree":
                frontier = scratch / "frontier.txt"
                if frontier_seed:
                    shutil.copyfile(frontier_seed, frontier)
            retry = run_shard(
                suite, first, count, scratch, "none", scratch if args.recovery_traces else None, frontier,
                rust_log=rust_log, backtrace=backtrace, replay_rate=args.replay_rate, fast_crypto=args.fast_crypto,
            )
            if failures:
                expected = {f.get("signature") for f in failures if f.get("seed", f.get("first_seed")) == first}
                actual = {f.get("signature") for f in (retry.receipt or {}).get("failures", [])}
                reproduced = bool(expected) and expected <= actual
            else:
                retry_seed = (extract_reproducer(retry.output) or {}).get("seed")
                reproduced = (not retry.passed and retry_seed == repro.get("seed")
                              and failure_signature(retry.output) == failure_signature(result.output))
            attempts.append({"first_seed": first, "seed_count": count, "reproduced": reproduced})
    return result._replace(failure_replays=tuple(attempts))


def shrink_failure(
    suite: Suite,
    record: dict[str, Any],
    artifacts_dir: Path | None,
    *,
    rust_log: str | None = None,
    backtrace: bool = False,
) -> None:
    seed = record["seed"]
    env = {
        "RTDB_DST_SEED": str(seed),
        "RTDB_DST_NO_SHRINK": "0",
        "RTDB_DST_FLEET_SHARD": "1",
        f"{suite.prefix}_THREADS": "1",
        "RUST_LOG": rust_log if rust_log is not None else os.environ.get("RUST_LOG", "warn"),
    }
    if backtrace:
        env["RUST_BACKTRACE"] = "1"
    if record.get("sampled_replay"):
        env["RTDB_DST_REPLAY_RATE"] = "1"
    if "adaptive_steps" in record:
        env["RTDB_SIM_ADAPTIVE_STEPS"] = record["adaptive_steps"]
    ok, elapsed, output = run_test_filter(suite.binary, suite.test, env, nocapture=True)
    record["shrink_elapsed_secs"] = round(elapsed, 3)
    if artifacts_dir is not None:
        directory = artifacts_dir / "failures"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / f"{suite.name}-{seed}.shrink.log").write_text(output)
    replay = extract_reproducer(output)
    if (not ok and replay and replay.get("seed") == seed and "mask" in replay
            and failure_signature(output) == record["signature"]):
        record.update(replay)
    else:
        print(f"[dst-fleet] no validated mask for {suite.name} seed={seed}", file=sys.stderr)


def summarize_suite(
    suite: Suite,
    results: list[ShardResult],
    artifacts_dir: Path | None = None,
    profile: str = "dst",
    buggify: bool = True,
    fast_crypto: bool = False,
    shrink_mode: str = "unique",
    sancov: bool = False,
    *,
    pgo: Pgo | None = None,
    binaries_dir: Path | None = None,
    rust_log: str | None = None,
    backtrace: bool = False,
    replay_rate: float = 0.0,
) -> dict[str, Any]:
    """Merge completed ranges in seed order and check coverage over the whole suite.

    >>> suite = Suite("sim", Path("sim"), "sweep", 8, "RTDB_SIM", "RTDB_SIM_RECEIPT_PATH")
    >>> def shard(first, started, gate):
    ...     return ShardResult(first, 4, started, started + 3, True, {
    ...         "seeds": list(range(first, first + 4)), "failures": [],
    ...         "required_gates": ["a", "b"], "coverage_min_seeds": 8,
    ...         "sometimes_hits": {gate: 1}, "simdisk_stats": {"writes": 2},
    ...         "buggify_compiled": False, "buggify_sites": {},
    ...     }, "")
    >>> entry = summarize_suite(suite, [shard(1, 1, "a"), shard(5, 0, "b")])
    [dst-fleet] sweep: sim -> PASS (8/8 seeds in 4.00s, 2.00 seeds/s)
    >>> entry["receipt"]["simdisk_stats"]
    {'writes': 4}
    >>> from contextlib import redirect_stderr
    >>> from io import StringIO
    >>> failure = ShardResult(1, 8, 0, 1, False, None, "Replay: RTDB_DST_SEED=3 RTDB_DST_MASK=2,4\\n")
    >>> with redirect_stderr(StringIO()) as log:
    ...     entry = summarize_suite(suite, [failure], profile="dst-farm")
    [dst-fleet] sweep: sim -> FAIL (0/8 seeds in 1.00s, 0.00 seeds/s)
    >>> command = entry["receipt"]["failures"][0]["command"]
    >>> command in log.getvalue()
    True
    >>> print(command)
    RUST_LOG=debug RTDB_DST_SEED=3 RTDB_DST_MASK=2,4 cargo test --locked --profile dst-farm --features rtdb-buggify/buggify -p rtdb-host --test sim -- --exact sweep --nocapture
    """
    elapsed = max(r.finished for r in results) - min(r.started for r in results)
    hits: Counter[str] = Counter()
    disk: Counter[str] = Counter()
    sites: dict[str, dict[str, int]] = {}
    seeds: list[int] = []
    required: set[str] = set()
    shards = []
    merged: dict[str, Any] = {"suite": suite.name, "fast_crypto": fast_crypto, "failures": []}
    sampled = []
    retries = []
    target_name = suite.cargo_test_target or suite.binary.name
    # Each summary owns one (suite, test) pair. Choose representatives in seed order.
    signatures: set[str] = set()
    attempted: set[str] = set()
    for result in results:
        retries.extend(result.failure_replays)
        shards.append({
            "first_seed": result.first,
            "seed_count": result.count,
            "passed": result.passed,
            "elapsed_secs": round(result.finished - result.started, 3),
        })
        if artifacts_dir is not None and result.receipt is not None:
            shards_dir = artifacts_dir / "shards"
            shards_dir.mkdir(parents=True, exist_ok=True)
            (shards_dir / f"{suite.name}-{result.first}.json").write_text(
                json.dumps(result.receipt, indent=2) + "\n"
            )
        if not result.passed:
            print(f"[dst-fleet] failed: {suite.name} first={result.first} count={result.count}", file=sys.stderr)
            sys.stderr.write(result.output)
            reproducer = extract_reproducer(result.output)
            signature = failure_signature(result.output)
            reported = (result.receipt or {}).get("failures", [])
            if reported:
                signatures.update(f["signature"] for f in reported)
            else:
                signatures.add(signature)
            failure_record: dict[str, Any] = {
                "suite": suite.name,
                "signature": signature,
                "target": target_name,
                "test": suite.test,
                "first_seed": result.first,
                "seed_count": result.count,
            }
            if reproducer is not None:
                failure_record.update(reproducer)
                seed = reproducer.get("seed")
                if (shrink_mode == "unique" and signature not in attempted
                        and seed is not None and result.first <= seed < result.first + result.count
                        and "mask" not in reproducer):
                    attempted.add(signature)
                    shrink_failure(
                        suite,
                        failure_record,
                        artifacts_dir,
                        rust_log=rust_log,
                        backtrace=backtrace,
                    )
                features_flag = "".join(f" {arg}" for arg in feature_args(buggify, fast_crypto, sancov))
                pkg = target_package(target_name)
                failure_record["command"] = (
                    f"RUST_LOG=debug {failure_record['replay_line']} cargo test --locked --profile {profile}{features_flag} "
                    f"-p {pkg} --test {target_name} -- --exact {suite.test} --nocapture"
                )
                print(f"[dst-fleet] replay: {failure_record['command']}", file=sys.stderr)
            failing_seed = failure_record.get("seed")
            if failing_seed is None and reported:
                failing_seed = reported[0].get("seed", reported[0].get("first_seed"))
            if failing_seed is None:
                failing_seed = result.first
            repro_cmd = fleet_repro_command(
                suite.name,
                failing_seed,
                profile=profile,
                buggify=buggify,
                fast_crypto=fast_crypto,
                sancov=sancov,
                pgo=pgo,
                binaries_dir=binaries_dir,
            )
            if replay_rate:
                repro_cmd += f" --replay-rate {replay_rate}"
            failure_record["fleet_repro"] = repro_cmd
            print(
                format_failure_triage_banner(
                    suite.name,
                    seed=failing_seed,
                    shard_first=result.first,
                    shard_count=result.count,
                    signature=signature,
                    repro_cmd=repro_cmd,
                ),
                file=sys.stderr,
                flush=True,
            )
            if reproducer or not result.receipt or not result.receipt.get("failures"):
                merged["failures"].append(failure_record)
            if artifacts_dir is not None:
                failures_dir = artifacts_dir / "failures"
                failures_dir.mkdir(parents=True, exist_ok=True)
                (failures_dir / f"{suite.name}-{result.first}.log").write_text(result.output)
                (failures_dir / f"{suite.name}-{result.first}.repro.json").write_text(
                    json.dumps(failure_record, indent=2) + "\n"
                )
        data = result.receipt
        if data is None:
            continue
        sampled.extend(data.get("replayed_seeds", []))
        seeds.extend(data["seeds"])
        hits.update(data["sometimes_hits"])
        disk.update(data.get("simdisk_stats", {}))
        merge_buggify(sites, data["buggify_sites"])
        for failure in data["failures"]:
            merged["failures"].append({"suite": suite.name, "test": suite.test, "target": target_name, **failure})
        merged["buggify_compiled"] = data["buggify_compiled"]
        if "adaptive_steps" in data:
            merged["adaptive_steps"] = data["adaptive_steps"]
        if suite.count >= data["coverage_min_seeds"]:
            required.update(data["required_gates"])
        if suite.count >= 8 and data["buggify_compiled"]:
            required.add("buggify_fired")

    missing = sorted(gate for gate in required if hits[gate] == 0)
    if missing:
        print(f"[dst-fleet] {suite.name} missing coverage: {', '.join(missing)}", file=sys.stderr)
    # The linker lists the fault sites of a program, so a suite that came to none has forgotten to enter its run.
    unmeasured = merged.get("buggify_compiled", False) and not any(site["hits"] for site in sites.values())
    if unmeasured:
        signature = f"FAULT SITES NOT MEASURED in {suite.name}"
        signatures.add(signature)
        merged["failures"].append({"suite": suite.name, "test": suite.test, "target": target_name,
                                   "first_seed": results[0].first, "signature": signature})
        print(f"[dst-fleet] FAULT SITES NOT MEASURED in {suite.name}", file=sys.stderr)
    passed = len(seeds) == suite.count and all(r.passed for r in results) and not missing and not unmeasured
    rate = len(seeds) / max(elapsed, 1e-6)
    print(
        f"[dst-fleet] sweep: {suite.name} -> {'PASS' if passed else 'FAIL'} "
        f"({len(seeds)}/{suite.count} seeds in {elapsed:.2f}s, {rate:.2f} seeds/s)",
        flush=True,
    )
    merged.update(
        unique_failures=len(signatures),
        replayed_seeds=sampled,
        failure_replays=retries,
        seeds=seeds,
        seed_count=len(seeds),
        elapsed_secs=round(elapsed, 3),
        seeds_per_sec=round(rate, 3),
        required_gates=sorted(required),
        sometimes_hits=dict(sorted(hits.items())),
        buggify_sites=dict(sorted(sites.items())),
        buggify_fires=sum(site["fires"] for site in sites.values()),
    )
    if disk:
        merged["simdisk_stats"] = dict(sorted(disk.items()))
    return {
        "passed": passed,
        "seed_count": suite.count,
        "elapsed_secs": merged["elapsed_secs"],
        "seeds_per_sec": merged["seeds_per_sec"],
        "missing_gates": missing,
        "shards": shards,
        "receipt": merged,
    }


def print_suite_table(entries: dict[str, Any]) -> None:
    if not entries:
        return
    rows = [("suite", "passed", "seeds", "elapsed", "seeds/s", "buggify_fires", "missing_gates", "unique_failures")]
    for name, entry in entries.items():
        data = entry["receipt"]
        rows.append((
            name, "yes" if entry["passed"] else "no", f"{data['seed_count']}/{entry['seed_count']}",
            f"{entry['elapsed_secs']:.2f}s", f"{entry['seeds_per_sec']:.2f}",
            str(data["buggify_fires"]), str(len(entry["missing_gates"])), str(data["unique_failures"]),
        ))
    widths = [max(map(len, column)) for column in zip(*rows)]
    for row in rows:
        print("  ".join(value.ljust(width) for value, width in zip(row, widths)).rstrip())


class _ExplicitAction(argparse.Action):
    """Store an option value while recording that the user explicitly passed it."""

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        setattr(namespace, self.dest, values)
        explicit = getattr(namespace, "_explicit_args", None)
        if explicit is None:
            explicit = set()
            setattr(namespace, "_explicit_args", explicit)
        explicit.add(self.dest)


def resolve_backtrace(args: argparse.Namespace) -> bool:
    if args.backtrace is True:
        return True
    if args.backtrace is False:
        return False
    return args.seed is not None


def resolve_rust_log(args: argparse.Namespace) -> str | None:
    if args.trace:
        return TRACE_RUST_LOG
    return args.rust_log


def resolve_suite_seeds(args: argparse.Namespace) -> dict[str, int]:
    """Compute per-suite seed counts from --suite/--suites, --seeds, --seed, and legacy flags."""
    explicit: set[str] = set(getattr(args, "_explicit_args", ()))
    selected = parse_suite_selection(args.suites)
    uniform_seeds = 1 if args.seed is not None else args.seeds

    pgwire_legacy = args.wire_seeds if args.pgwire_seeds is None else args.pgwire_seeds
    adapter_legacy = args.wire_seeds if args.adapter_wire_seeds is None else args.adapter_wire_seeds
    legacy_counts: dict[str, int] = {
        "sim": args.sim_seeds,
        "sim_model": args.model_seeds,
        "sim_wire_pgwire": pgwire_legacy,
        "sim_wire_adapter_flight": adapter_legacy,
        "sim_tree": args.tree_seeds,
    }
    legacy_explicit: dict[str, bool] = {
        "sim": "sim_seeds" in explicit,
        "sim_model": "model_seeds" in explicit,
        "sim_wire_pgwire": "pgwire_seeds" in explicit or "wire_seeds" in explicit,
        "sim_wire_adapter_flight": "adapter_wire_seeds" in explicit or "wire_seeds" in explicit,
        "sim_tree": "tree_seeds" in explicit,
    }

    if selected is not None:
        selected_set = set(selected)
        counts: dict[str, int] = {}
        for spec in SUITE_SPECS:
            if spec.name not in selected_set:
                counts[spec.name] = 0
            elif uniform_seeds is not None:
                counts[spec.name] = uniform_seeds
            elif legacy_explicit[spec.name]:
                counts[spec.name] = legacy_counts[spec.name]
            else:
                counts[spec.name] = spec.explicit_default_seeds
        return counts

    if uniform_seeds is None:
        return legacy_counts

    counts = {}
    for spec in SUITE_SPECS:
        base = legacy_counts[spec.name]
        if base == 0:
            counts[spec.name] = 0
        elif args.seed is not None:
            counts[spec.name] = 1
        elif legacy_explicit[spec.name]:
            counts[spec.name] = base
        else:
            counts[spec.name] = uniform_seeds
    return counts


def default_workers() -> int:
    return max(1, min(os.cpu_count() or 4, 16))


def argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run RTDB's unified DST fleet and aggregate receipts.")
    parser.add_argument(
        "--suite",
        "--suites",
        dest="suites",
        action="append",
        default=None,
        metavar="SUITE[,SUITE...]",
        help=(
            "Run only selected suite(s) (comma-separated or repeatable: "
            "sim, sim_model/model, sim_wire_pgwire/pgwire, "
            "sim_wire_adapter_flight/adapter_wire, sim_tree/tree, wire, all)"
        ),
    )
    parser.add_argument("--seeds", type=int, default=None, help="Number of seeds for all selected suites")
    parser.add_argument(
        "--seed",
        "--repro",
        type=int,
        default=None,
        help="Single-seed repro shorthand (first_seed=N, seeds=1, shards=1, workers=1, auto RUST_BACKTRACE=1)",
    )
    parser.add_argument("--sim-seeds", type=int, default=20, action=_ExplicitAction, help="Number of full-cluster sim seeds (0 to skip)")
    parser.add_argument("--model-seeds", type=int, default=20, action=_ExplicitAction, help="Number of sim_model seeds (0 to skip)")
    parser.add_argument("--wire-seeds", type=int, default=20, action=_ExplicitAction, help="Default number of pgwire + adapter wire seeds each (0 to skip)")
    parser.add_argument("--tree-seeds", type=int, default=0, action=_ExplicitAction, help="Number of distributed CoW multiverse sim_tree seeds (0 to skip)")
    parser.add_argument("--pgwire-seeds", type=int, default=None, action=_ExplicitAction, help="Override pgwire DST seed count (defaults to --wire-seeds)")
    parser.add_argument("--adapter-wire-seeds", type=int, default=None, action=_ExplicitAction, help="Override adapter+Flight wire DST seed count (defaults to --wire-seeds)")
    parser.add_argument("--first-seed", "--seed-base", dest="first_seed", type=int, default=DEFAULT_FIRST_SEED, action=_ExplicitAction, help="First seed (seed base) forwarded to *_FIRST for all sweeps")
    parser.add_argument("--shards", type=int, default=DEFAULT_SHARDS, action=_ExplicitAction, help="Use N balanced ranges per suite (automatic scheduling uses four per worker)")
    parser.add_argument("--chunk-size", type=int, help="Maximum seeds per work item, overriding --shards")
    replay = parser.add_mutually_exclusive_group()
    replay.add_argument("--replay-rate", type=float, default=0.0,
                        help="Deterministically repeat this fraction of sweep seeds (0 to 1, default 0)")
    replay.add_argument("--no-replay", dest="replay_rate", action="store_const", const=0.0,
                        help="Skip optional replay, retaining failure retries and the requested regression corpus")
    parser.add_argument(
        "--workers", type=int, action=_ExplicitAction,
        default=os.environ.get("RTDB_DST_WORKERS", default_workers()),
        help="Maximum concurrent test processes (default RTDB_DST_WORKERS or CPU count capped at 16, "
             "4 if unknown). --seed/--repro always uses 1.",
    )
    parser.add_argument("--build-jobs", type=int, default=4, help="CARGO_BUILD_JOBS value")
    parser.add_argument("--profile", choices=("dst", "dst-farm", "release", "dev"), default="dst", help="Cargo profile (default dst)")
    pgo = parser.add_mutually_exclusive_group()
    pgo.add_argument("--pgo-generate", type=Path, metavar="DIR",
                     help="Instrument binaries to write raw profiles to DIR outside the worktree")
    pgo.add_argument("--pgo-use", type=Path, metavar="PROFDATA",
                     help="Optimize binaries using a merged profile outside the worktree")
    build = parser.add_mutually_exclusive_group()
    build.add_argument("--build-only", type=Path, metavar="DIR", help="Stage all DST binaries in DIR and exit")
    build.add_argument("--binaries-dir", type=Path, metavar="DIR", help="Run binaries staged by --build-only with the same feature and PGO options")
    build.add_argument("--skip-build", action="store_true", help="Run binaries from target/<profile>/.dst-bins.json with the same feature and PGO options without invoking cargo")
    parser.add_argument("--list-suites", action="store_true", help="Print suites, targets, default seeds, and prebuilt status (no cargo invocation)")
    parser.add_argument("--doctor", action="store_true", help="Run environment preflight checks and exit 0 if healthy, 1 on critical blockers")
    bt = parser.add_mutually_exclusive_group()
    bt.add_argument("--backtrace", dest="backtrace", action="store_true", default=None, help="Force RUST_BACKTRACE=1 on test subprocesses")
    bt.add_argument("--no-backtrace", dest="backtrace", action="store_false", help="Suppress auto-enabling RUST_BACKTRACE=1 on --seed/--repro")
    log_group = parser.add_mutually_exclusive_group()
    log_group.add_argument("--trace", action="store_true", help=f"Set RUST_LOG={TRACE_RUST_LOG}")
    log_group.add_argument("--rust-log", dest="rust_log", default=None, metavar="SPEC", help="Set RUST_LOG=<SPEC> on test subprocesses")
    parser.add_argument("--fail-fast", action="store_true", help="Stop launching remaining shards/suites as soon as any shard fails")
    parser.add_argument("--buggify", dest="buggify", action="store_true", default=True, help="Enable rtdb-buggify/buggify (default)")
    parser.add_argument("--fast-crypto", action="store_true", help="Enable dst-fast-crypto for eligible sweep seeds")
    parser.add_argument("--sancov", action="store_true", help="Enable rtdb-guidance/sancov and LLVM PC-guard coverage instrumentation")
    parser.add_argument("--no-buggify", dest="buggify", action="store_false", help="Disable rtdb-buggify/buggify")
    parser.add_argument("--regression-corpus", action="store_true", help="Run pinned regression & RAW replay corpus")
    parser.add_argument("--receipt", type=Path, default=None, help="Write aggregated fleet receipt JSON to PATH")
    parser.add_argument("--artifacts-dir", type=Path, default=None, help="Write per-shard JSON receipts and ddmin failure reproducers to DIR")
    parser.add_argument("--recovery-traces", type=Path, metavar="DIR",
                        help="Record each sim_model seed's recovery trace in DIR and replay it through rtdb-tracecheck")
    parser.add_argument("--shrink-mode", choices=("unique", "inline", "none"), default="unique",
                        help="Shrink once per distinct panic after the sweep (default), per shard, or never")
    parser.add_argument("--no-sccache", action="store_true", help="Skip automatic sccache detection")
    parser.add_argument("--no-fast-linker", action="store_true", help="Skip automatic mold/lld fast-linker detection")
    parser.add_argument(
        "--frontier-s3",
        action="store_true",
        help="Warm-start sim_tree from S3 dst-frontier-v2/ and upload merged frontier in READ_WRITE mode",
    )
    parser.add_argument(
        "--frontier-s3-uri",
        default=None,
        help="Override S3 URI for persistent dst-frontier-v2/ corpus (implies --frontier-s3)",
    )
    parser.add_argument(
        "--frontier-rw-mode",
        choices=("READ_ONLY", "READ_WRITE"),
        default=None,
        help="S3 frontier access mode (default READ_ONLY unless DST_FRONTIER_RW_MODE/SCCACHE_S3_RW_MODE=READ_WRITE)",
    )
    return parser


def main() -> int:
    parser = argument_parser()
    args = parser.parse_args()
    try:
        pgo = resolve_pgo(args)
    except (OSError, RuntimeError, ValueError) as err:
        parser.error(str(err))

    if args.list_suites:
        return list_suites(
            profile=args.profile,
            buggify=args.buggify,
            sancov=args.sancov,
            fast_crypto=args.fast_crypto,
            pgo=pgo,
        )

    if args.doctor:
        return run_doctor(
            profile=args.profile,
            buggify=args.buggify,
            sancov=args.sancov,
            fast_crypto=args.fast_crypto,
            pgo=pgo,
        )

    if not 0 <= args.replay_rate <= 1:
        parser.error("--replay-rate must be between 0 and 1")
    if args.chunk_size is not None and args.chunk_size < 1:
        parser.error("--chunk-size must be positive")
    if args.shards < 1 or args.workers < 1 or args.build_jobs < 1:
        parser.error("--shards, --workers (RTDB_DST_WORKERS) and --build-jobs must be positive")

    if args.seed is not None:
        if args.seeds is not None:
            parser.error("--seed cannot be combined with --seeds")
        if args.first_seed != DEFAULT_FIRST_SEED:
            parser.error("--seed cannot be combined with --first-seed")
        if args.seed < 0 or args.seed >= 2**64:
            parser.error("--seed must fit unsigned 64-bit bounds")
        args.first_seed = args.seed
        args.shards = 1
        args.workers = 1
    elif "shards" not in getattr(args, "_explicit_args", set()):
        args.shards = 4 * args.workers

    if args.seeds is not None and args.seeds < 0:
        parser.error("--seeds must be non-negative")

    try:
        selected_suites = parse_suite_selection(args.suites)
        suite_seeds = resolve_suite_seeds(args)
    except ValueError as err:
        parser.error(str(err))

    def build(targets: tuple[str, ...]) -> dict[str, Path]:
        try:
            return build_test_binaries(
                args.profile, args.buggify, args.build_jobs, targets,
                use_sccache=not args.no_sccache, fast_crypto=args.fast_crypto,
                sancov=args.sancov, use_fast_linker=not args.no_fast_linker, pgo=pgo,
            )
        except (OSError, ValueError) as err:
            parser.error(str(err))

    if args.build_only is not None:
        build_targets = (
            tuple(dict.fromkeys(SUITE_BY_NAME[name].target for name in selected_suites))
            if selected_suites is not None
            else ALL_TARGETS
        )
        binaries = build(build_targets)
        args.build_only.mkdir(parents=True, exist_ok=True)
        for target, binary in binaries.items():
            shutil.copy(
                binary,
                staged_binary(args.build_only, target, args.profile, args.buggify, args.fast_crypto, args.sancov, pgo),
            )
        return 0

    sim_seeds = suite_seeds["sim"]
    model_seeds = suite_seeds["sim_model"]
    pgwire_seeds = suite_seeds["sim_wire_pgwire"]
    adapter_wire_seeds = suite_seeds["sim_wire_adapter_flight"]
    tree_seeds = suite_seeds["sim_tree"]

    counts = (sim_seeds, model_seeds, pgwire_seeds, adapter_wire_seeds, tree_seeds)
    if min(counts) < 0 or args.first_seed < 0 or args.first_seed + max(counts) >= 2**64:
        parser.error("seed counts and ranges must fit unsigned 64-bit sweep bounds")

    if args.recovery_traces is not None:
        if model_seeds == 0 or args.shrink_mode == "inline":
            parser.error("--recovery-traces needs sim_model seeds, and an inline shrink would overwrite their traces")
        args.recovery_traces = args.recovery_traces.resolve()
        args.recovery_traces.mkdir(parents=True, exist_ok=True)
        # A trace of an earlier run can never stand in for a seed that left none.
        for stale in args.recovery_traces.glob("*.jsonl"):
            stale.unlink()

    if os.environ.get("RTDB_DST_ALLOW_SHORT_RUN") != "1" and any(1 < size < 8 for size in counts[:2]):
        parser.error("cluster and model sweeps require 8+ seeds, a single seed, or RTDB_DST_ALLOW_SHORT_RUN=1")

    needed_set: set[str] = {
        spec.target
        for spec in SUITE_SPECS
        if suite_seeds[spec.name] > 0
    }
    if args.regression_corpus:
        if selected_suites is None:
            needed_set.update(("sim", "sim_model", "sim_wire"))
            if tree_seeds > 0:
                needed_set.add("sim_tree")
        else:
            needed_set.update(SUITE_BY_NAME[name].target for name in selected_suites)
    needed_targets = tuple(sorted(needed_set))

    if args.skip_build:
        binaries, missing_targets = load_skip_build_binaries(
            args.profile,
            needed_targets,
            buggify=args.buggify,
            sancov=args.sancov,
            fast_crypto=args.fast_crypto,
            pgo=pgo,
        )
        if missing_targets:
            cache_file = dst_bins_cache_path(args.profile)
            rebuild_flags = [f"--profile {args.profile}"]
            if not args.buggify:
                rebuild_flags.append("--no-buggify")
            if args.fast_crypto:
                rebuild_flags.append("--fast-crypto")
            if args.sancov:
                rebuild_flags.append("--sancov")
            if pgo:
                rebuild_flags.append(shlex.join(pgo.cli_args()))
            if selected_suites is not None:
                rebuild_flags.append(f"--suite {','.join(selected_suites)}")
            print(
                f"[dst-fleet] --skip-build failed: prebuilt DST binary not found for target(s): "
                f"{', '.join(missing_targets)}\n"
                f"  checked: {cache_file} (buggify={args.buggify}, sancov={args.sancov}, "
                f"fast_crypto={args.fast_crypto}, pgo={pgo})\n"
                f"  fix: build first without --skip-build, e.g.:\n"
                f"    python3 dev/run-dst-fleet.py {' '.join(rebuild_flags)} --seed 1",
                file=sys.stderr,
                flush=True,
            )
            return 1
    elif args.binaries_dir is None:
        binaries = build(needed_targets)
    else:
        binaries = {
            name: staged_binary(args.binaries_dir, name, args.profile, args.buggify, args.fast_crypto, args.sancov, pgo)
            for name in needed_targets
        }
        for binary in binaries.values():
            if not binary.is_file() or not os.access(binary, os.X_OK):
                parser.error(f"missing or non-executable DST binary: {binary}")

    backtrace = resolve_backtrace(args)
    rust_log = resolve_rust_log(args)

    fleet_start = time.monotonic()
    suites = [
        Suite(
            spec.name,
            binaries[spec.target],
            spec.test,
            suite_seeds[spec.name],
            spec.prefix,
            spec.receipt_env,
            spec.target,
        )
        for spec in SUITE_SPECS
        if spec.target in binaries
    ]
    suite_receipts: dict[str, Any] = {}
    merged_sometimes: Counter[str] = Counter()
    merged_buggify: dict[str, dict[str, int]] = {}
    simdisk_stats = None
    total_seeds = 0

    with tempfile.TemporaryDirectory(prefix="rtdb-dst-fleet-") as tmpdir, ThreadPoolExecutor(
        max_workers=args.workers
    ) as pool:
        tmp_path = Path(tmpdir)
        frontier_receipt: dict[str, Any] | None = None
        frontier_cfg = (
            resolve_frontier_s3_config(
                os.environ,
                suite_name="rtdb-cluster",
                enabled=args.frontier_s3,
                uri_override=args.frontier_s3_uri,
                rw_mode_override=args.frontier_rw_mode,
            )
            if tree_seeds > 0
            else None
        )
        frontier_seed_file: Path | None = None
        frontier_downloaded = False
        frontier_loaded = 0
        tree_shard_frontier_files: list[Path] = []
        local_file = os.environ.get("DST_FRONTIER_FILE", os.environ.get("RTDB_SIM_TREE_FRONTIER_FILE", "")).strip()
        local_frontier = ROOT / local_file if local_file and tree_seeds and not frontier_cfg else None
        if local_frontier and local_frontier.is_file():
            frontier_seed_file = local_frontier
        if frontier_cfg is not None:
            seed_path = tmp_path / "sim_tree-frontier-seed.txt"
            frontier_downloaded = download_frontier_s3(frontier_cfg, seed_path)
            if frontier_downloaded:
                frontier_seed_file = seed_path
                frontier_loaded = len(split_frontier_recordings(seed_path.read_text(encoding="utf-8")))
                print(
                    f"[dst-fleet] sim_tree warm-started {frontier_loaded} frontier recordings from {frontier_cfg['uri']}",
                    flush=True,
                )

        regression_results = (
            run_regression_corpus(
                binaries,
                pool,
                args.artifacts_dir,
                rust_log=rust_log,
                backtrace=backtrace,
                fail_fast=args.fail_fast,
            )
            if args.regression_corpus
            else []
        )
        any_failed = any(not r["passed"] for r in regression_results)

        completed: dict[Suite, list[ShardResult]] = {}
        if args.fail_fast and any_failed:
            print("[dst-fleet] --fail-fast: skipping sweep shards after regression failure", file=sys.stderr, flush=True)
        else:
            queue = deque((suite, first, count) for suite in suites
                          for first, count in sweep_ranges(args, suite.count))
            in_flight = {}
            by_suite: dict[Suite, list[ShardResult]] = {}
            while queue or in_flight:
                while queue and len(in_flight) < args.workers:
                    suite, first, count = queue.popleft()
                    frontier = None
                    if (frontier_cfg or local_frontier) and suite.name == "sim_tree":
                        frontier = tmp_path / f"sim_tree-frontier-{first}.txt"
                        if frontier_seed_file is not None:
                            shutil.copyfile(frontier_seed_file, frontier)
                        tree_shard_frontier_files.append(frontier)
                    future = pool.submit(
                        run_shard, suite, first, count, tmp_path, args.shrink_mode, args.recovery_traces,
                        frontier, rust_log=rust_log, backtrace=backtrace, replay_rate=args.replay_rate,
                        fast_crypto=args.fast_crypto,
                    )
                    in_flight[future] = suite
                done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
                for future in done:
                    suite = in_flight.pop(future)
                    result = future.result()
                    by_suite.setdefault(suite, []).append(result)
                    if args.fail_fast and not result.passed and queue:
                        print(
                            f"[dst-fleet] --fail-fast: stopping after failure in {suite.name} "
                            f"(skipped {len(queue)} remaining shard(s))", file=sys.stderr, flush=True,
                        )
                        queue.clear()
            # Retry only after draining the queue. Never mix retry receipts into coverage.
            pending_retries = {
                (suite, result.first): pool.submit(
                    replay_failures, suite, result, tmp_path, args, frontier_seed_file, rust_log, backtrace,
                )
                for suite, results in by_suite.items() for result in results if not result.passed
            }
            for suite in suites:
                if suite in by_suite:
                    completed[suite] = [
                        result if result.passed else pending_retries[suite, result.first].result()
                        for result in sorted(by_suite[suite], key=lambda r: r.first)
                    ]
        if local_frontier and tree_shard_frontier_files:
            merge_frontier_files(
                tree_shard_frontier_files, frontier_seed_file, local_frontier,
                limit=int(os.environ.get("DST_FRONTIER_LIMIT", DEFAULT_FRONTIER_LIMIT)),
            )
        if frontier_cfg is not None:
            merged_path = tmp_path / "sim_tree-frontier-merged.txt"
            limit = int(os.environ.get("DST_FRONTIER_LIMIT", DEFAULT_FRONTIER_LIMIT))
            merged_count = merge_frontier_files(
                tree_shard_frontier_files,
                frontier_seed_file,
                merged_path,
                limit=limit,
            )
            uploaded = upload_frontier_s3(frontier_cfg, merged_path) if merged_count > 0 else False
            if uploaded:
                print(
                    f"[dst-fleet] sim_tree uploaded {merged_count} frontier recordings to {frontier_cfg['uri']}",
                    flush=True,
                )
            frontier_receipt = {
                "uri": frontier_cfg["uri"],
                "rw_mode": frontier_cfg["rw_mode"],
                "downloaded": frontier_downloaded,
                "loaded": frontier_loaded,
                "merged": merged_count,
                "uploaded": uploaded,
            }
        for suite, results in completed.items():
            entry = summarize_suite(
                suite,
                results,
                shrink_mode=args.shrink_mode,
                artifacts_dir=args.artifacts_dir,
                profile=args.profile,
                buggify=args.buggify,
                fast_crypto=args.fast_crypto,
                sancov=args.sancov,
                pgo=pgo,
                binaries_dir=args.binaries_dir,
                rust_log=rust_log,
                backtrace=backtrace,
                replay_rate=args.replay_rate,
            )
            suite_receipts[suite.name] = entry
            any_failed |= not entry["passed"]
            data = entry["receipt"]
            total_seeds += data["seed_count"]
            merged_sometimes.update(data["sometimes_hits"])
            merge_buggify(merged_buggify, data["buggify_sites"])
            if "simdisk_stats" in data:
                simdisk_stats = data["simdisk_stats"]

    recovery_traces = None
    if args.recovery_traces is not None:
        try:
            recovery_traces = check_recovery_traces(args.recovery_traces, args.first_seed, model_seeds)
        except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
            recovery_traces = {"passed": False, "error": str(error)}
        any_failed |= not recovery_traces["passed"]

    fleet_elapsed = time.monotonic() - fleet_start
    fleet_rate = total_seeds / max(fleet_elapsed, 1e-6)
    unique_sites_hit = sum(1 for s in merged_buggify.values() if s["hits"] > 0)
    unique_sites_fired = sum(1 for s in merged_buggify.values() if s["fires"] > 0)
    total_buggify_fires = sum(s["fires"] for s in merged_buggify.values())

    receipts = [entry["receipt"] for entry in suite_receipts.values()]
    retries = [retry for data in receipts for retry in data["failure_replays"]]
    summary = {
        "passed": not any_failed,
        "chunk_size": args.chunk_size,
        "replay": {
            "rate": args.replay_rate,
            "sampled": sum(len(data["replayed_seeds"]) for data in receipts),
            "failure_attempts": len(retries),
            "failures_reproduced": sum(retry["reproduced"] for retry in retries),
        },
        "shrink_mode": args.shrink_mode,
        "cargo_profile": args.profile,
        "pgo": pgo._asdict() if pgo else None,
        "seed_base": args.first_seed,
        "shards": args.shards,
        "workers": args.workers,
        "buggify": args.buggify,
        "fast_crypto": args.fast_crypto,
        "sancov": args.sancov,
        "total_seeds": total_seeds,
        "elapsed_secs": round(fleet_elapsed, 3),
        "seeds_per_sec": round(fleet_rate, 3),
        "regression_corpus": regression_results,
        "suites": suite_receipts,
        "frontier_s3": frontier_receipt,
        "recovery_traces": recovery_traces,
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

    print_suite_table(suite_receipts)
    if recovery_traces is not None:
        print(f"[dst-fleet] recovery traces: {json.dumps(recovery_traces)}", flush=True)

    if args.receipt is not None:
        args.receipt.parent.mkdir(parents=True, exist_ok=True)
        args.receipt.write_text(json.dumps(summary, indent=2) + "\n")
        print(f"[dst-fleet] wrote aggregated receipt to {args.receipt}", flush=True)

    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
