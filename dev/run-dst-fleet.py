#!/usr/bin/env python3
"""Unified deterministic simulation testing (DST) fleet runner for RTDB.

Builds and executes RTDB's DST binaries (`sim`, `sim_model`, `sim_wire` for both
`pgwire` and `adapter-server` + `flight-sql`), aggregates JSON receipts,
`Sometimes` coverage gates, `SimDiskStats`, `BUGGIFY` site telemetry, and
throughput (`seeds/sec`), and optionally runs the pinned regression & RAW
bit-for-bit replay corpus.

By default, replay one seed per distinct panic after all sweep shards finish.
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
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, NamedTuple


ROOT = Path(__file__).resolve().parent.parent
REPLAY_LINE_RE = re.compile(r"^Replay:\s*(.+)$", re.MULTILINE)
DST_SEED_RE = re.compile(r"\bRTDB_DST_SEED=(\d+)\b")
DST_MASK_RE = re.compile(r"\bRTDB_DST_MASK=([^\s]+)")
ADAPTIVE_RE = re.compile(r"\bRTDB_SIM_ADAPTIVE_STEPS=([^\s]+)")
DEFAULT_FRONTIER_S3_URI = "s3://bijection-sccache-227022023689-eu-north-1/dst-frontier-v1/rtdb/frontier.json"
DEFAULT_FRONTIER_MAX_ENTRIES = 64
SANCOV_WRAPPER = ROOT / "dev" / "sancov-rustc-wrapper.sh"
DEFAULT_SCCACHE_HEALTH_TIMEOUT_SECS = 3.0
MACOS_HOMEBREW_LD64_LLD = "/opt/homebrew/bin/ld64.lld"
SANCOV_RUSTFLAGS = (
    "-C", "passes=sancov-module",
    "-C", "llvm-args=-sanitizer-coverage-level=3",
    "-C", "llvm-args=-sanitizer-coverage-trace-pc-guard",
)


def target_package(target: str) -> str:
    """Return the workspace package that owns a DST integration test target."""
    return "rtdb-sim" if target == "sim_tree" else "rtdb-host"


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
        features.append("rtdb-effects/buggify")
    if fast_crypto:
        features.append("dst-fast-crypto")
    if sancov:
        features.append("rtdb-effects/sancov")
    return ["--features", ",".join(features)] if features else []


def append_rustflags(env: dict[str, str], flags: tuple[str, ...] | list[str]) -> None:
    if not flags:
        return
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
    """Resolve the active rustc host target triple (required so sancov RUSTFLAGS skip build scripts)."""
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
    return "x86_64-unknown-linux-gnu" if sys.platform.startswith("linux") else "aarch64-apple-darwin"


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
    """Auto-detect a fast linker (`mold`/`lld` on Linux, full-path `ld64.lld` on macOS) when not configured."""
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
    elif plat == "darwin":
        ld64_lld = shutil.which("ld64.lld")
        if not ld64_lld and Path(MACOS_HOMEBREW_LD64_LLD).is_file():
            ld64_lld = MACOS_HOMEBREW_LD64_LLD
        if ld64_lld:
            append_rustflags(env, ("-C", f"link-arg=-fuse-ld={ld64_lld}"))
            return "ld64.lld"
    return None


def _lineage_key(record: dict[str, Any]) -> tuple[Any, ...]:
    steps = tuple(
        (
            int(step.get("depth", 0)),
            int(step.get("step_offset", 0)),
            str(step.get("mutation", "")),
            int(step.get("child_seed", 0)),
        )
        for step in record.get("steps", [])
    )
    return (str(record.get("suite", "")), int(record.get("root_seed", 0)), steps)


def merge_frontier_corpora(
    corpora: list[dict[str, Any]],
    *,
    max_entries: int = DEFAULT_FRONTIER_MAX_ENTRIES,
) -> dict[str, Any]:
    """Deterministically merge frontier corpora, bounding by rarity, depth, and edge coverage."""
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for corpus in corpora:
        for raw in corpus.get("records", []):
            if not isinstance(raw, dict):
                continue
            key = _lineage_key(raw)
            rec = {
                "suite": str(raw.get("suite", "")),
                "depth": int(raw.get("depth", 0)),
                "rarity_score_milli": int(raw.get("rarity_score_milli", 0)),
                "feature_mask": int(raw.get("feature_mask", 0)),
                "edge_count": int(raw.get("edge_count", 0)),
                "root_seed": int(raw.get("root_seed", 0)),
                "steps": [
                    {
                        "depth": int(s.get("depth", 0)),
                        "step_offset": int(s.get("step_offset", 0)),
                        "mutation": str(s.get("mutation", "RandomDiverge")),
                        "child_seed": int(s.get("child_seed", 0)),
                    }
                    for s in raw.get("steps", [])
                ],
            }
            existing = by_key.get(key)
            if existing is None:
                by_key[key] = rec
            else:
                existing["rarity_score_milli"] = max(existing["rarity_score_milli"], rec["rarity_score_milli"])
                existing["depth"] = max(existing["depth"], rec["depth"])
                existing["edge_count"] = max(existing["edge_count"], rec["edge_count"])
                existing["feature_mask"] = existing["feature_mask"] | rec["feature_mask"]

    records = sorted(
        by_key.values(),
        key=lambda r: (
            -r["rarity_score_milli"],
            -r["depth"],
            -r["edge_count"],
            -int(r["feature_mask"]).bit_count(),
            r["suite"],
            r["root_seed"],
            len(r["steps"]),
        ),
    )
    if max_entries > 0:
        records = records[:max_entries]
    return {"version": 1, "records": records}


def load_frontier_file(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {"version": 1, "records": []}
    try:
        data = json.loads(path.read_text())
        if isinstance(data, dict) and isinstance(data.get("records"), list):
            return data
    except (OSError, ValueError) as error:
        print(f"[dst-fleet] warning: could not read frontier file {path}: {error}", file=sys.stderr)
    return {"version": 1, "records": []}


def save_frontier_file(path: Path, corpus: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(corpus, indent=2) + "\n")


def download_frontier_s3(s3_uri: str, dest: Path) -> bool:
    aws = shutil.which("aws")
    if not aws:
        print(f"[dst-fleet] frontier S3 download skipped (aws CLI not found): {s3_uri}", file=sys.stderr)
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        proc = subprocess.run(
            [aws, "s3", "cp", s3_uri, str(dest)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
    except OSError as error:
        print(f"[dst-fleet] frontier S3 download failed offline fallback: {error}", file=sys.stderr)
        return False
    if proc.returncode != 0:
        print(
            f"[dst-fleet] frontier S3 download unavailable (offline/missing object fallback): "
            f"{proc.stderr.strip() or f'exit {proc.returncode}'}",
            file=sys.stderr,
        )
        return False
    return dest.is_file()


def upload_frontier_s3(src: Path, s3_uri: str, rw_mode: str) -> bool:
    if rw_mode.upper() != "READ_WRITE":
        return False
    if not src.is_file():
        return False
    aws = shutil.which("aws")
    if not aws:
        print(f"[dst-fleet] frontier S3 upload skipped (aws CLI not found): {s3_uri}", file=sys.stderr)
        return False
    try:
        proc = subprocess.run(
            [aws, "s3", "cp", str(src), s3_uri],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
    except OSError as error:
        print(f"[dst-fleet] frontier S3 upload failed offline fallback: {error}", file=sys.stderr)
        return False
    if proc.returncode != 0:
        print(
            f"[dst-fleet] frontier S3 upload failed (non-fatal fallback): "
            f"{proc.stderr.strip() or f'exit {proc.returncode}'}",
            file=sys.stderr,
        )
        return False
    return True


def apply_sccache_env(env: dict[str, str], *, use_sccache: bool) -> None:
    if use_sccache and "RUSTC_WRAPPER" not in env:
        wrapper = shutil.which("sccache")
        if wrapper:
            env["RUSTC_WRAPPER"] = wrapper
    if "sccache" in os.path.basename(env.get("RUSTC_WRAPPER", "")):
        env["CARGO_INCREMENTAL"] = "0"


def _probe_sccache(wrapper: str, env: dict[str, str], timeout_secs: float) -> bool:
    try:
        proc = subprocess.run(
            [wrapper, "--show-stats"],
            cwd=ROOT,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout_secs,
            check=False,
        )
        return proc.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def ensure_sccache_healthy(
    env: dict[str, str],
    *,
    timeout_secs: float = DEFAULT_SCCACHE_HEALTH_TIMEOUT_SECS,
    platform: str | None = None,
) -> bool:
    """Verify sccache responds within `timeout_secs`, auto-heal once, or bypass RUSTC_WRAPPER cleanly."""
    wrapper = env.get("RUSTC_WRAPPER", "").strip()
    if "sccache" not in os.path.basename(wrapper):
        return True
    if _probe_sccache(wrapper, env, timeout_secs):
        return True

    plat = sys.platform if platform is None else platform
    if plat == "darwin":
        launchctl = shutil.which("launchctl")
        if launchctl:
            try:
                subprocess.run(
                    [launchctl, "kickstart", "-k", f"gui/{os.getuid()}/com.bijection.sccache"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=timeout_secs,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired):
                pass
        if _probe_sccache(wrapper, env, timeout_secs):
            print("[dst-fleet] auto-healed com.bijection.sccache via launchctl kickstart", flush=True)
            return True

    for flag in ("--stop-server", "--start-server"):
        try:
            subprocess.run(
                [wrapper, flag],
                cwd=ROOT,
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=timeout_secs,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            pass

    if _probe_sccache(wrapper, env, timeout_secs):
        print("[dst-fleet] auto-healed sccache via server restart", flush=True)
        return True

    print(
        f"[dst-fleet] warning: sccache ({wrapper}) failed {timeout_secs:.1f}s healthcheck after auto-heal; "
        "bypassing RUSTC_WRAPPER",
        file=sys.stderr,
        flush=True,
    )
    env["RUSTC_WRAPPER"] = ""
    return False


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
) -> dict[str, Path]:
    if not targets:
        return {}
    by_package: dict[str, list[str]] = {}
    for target in targets:
        by_package.setdefault(target_package(target), []).append(target)

    env = os.environ.copy()
    env.setdefault("CARGO_NET_GIT_FETCH_WITH_CLI", "true")
    if sys.platform == "darwin":
        env.setdefault("DEVELOPER_DIR", "/Library/Developer/CommandLineTools")
    apply_sccache_env(env, use_sccache=use_sccache)
    ensure_sccache_healthy(env)
    apply_sancov_env(env, sancov=sancov)
    if use_fast_linker:
        linker = apply_fast_linker_env(env)
        if linker:
            print(f"[dst-fleet] using fast linker: {linker}", flush=True)
    if build_jobs is not None:
        env["CARGO_BUILD_JOBS"] = str(build_jobs)

    cfg = _s3_bin_cache_config(env)
    cache_key = _dst_binary_cache_key(profile, buggify, fast_crypto, targets, env, sancov=sancov) if cfg else None
    if cfg and cache_key:
        restored = _try_restore_dst_binaries(targets, cache_key, cfg)
        if restored is not None:
            print(f"[dst-fleet] restored {len(restored)} DST binaries from S3 cache ({cache_key[:12]})", flush=True)
            return restored

    t0 = time.monotonic()
    binaries: dict[str, Path] = {}
    for package, pkg_targets in by_package.items():
        cmd = [
            "cargo",
            "test",
            "--no-run",
            "--locked",
            "--profile",
            profile,
            "--message-format=json",
            "-p",
            package,
        ]
        for target in pkg_targets:
            cmd.extend(["--test", target])
        cmd.extend(feature_args(buggify, fast_crypto, sancov))

        print(f"[dst-fleet] building binaries: {' '.join(cmd)}", flush=True)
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

        wanted_pkg = set(pkg_targets)
        for line in proc.stdout.splitlines():
            if not line.startswith("{"):
                continue
            msg = json.loads(line)
            if msg.get("reason") != "compiler-artifact":
                continue
            target = msg.get("target", {})
            name = target.get("name")
            exe = msg.get("executable")
            if name in wanted_pkg and exe:
                binaries[name] = Path(exe)

    missing = set(targets) - binaries.keys()
    if missing:
        raise RuntimeError(f"failed to locate compiled test binaries: {sorted(missing)}")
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
    )
    return directory.resolve() / f"{target}-{profile}{suffix}"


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
    # The fleet owns exact, disjoint ranges. Standalone replay pins must not override them.
    for prefix in ("RTDB_SIM", "RTDB_SIM_MODEL", "RTDB_SIM_WIRE", "RTDB_SIM_TREE"):
        env.pop(f"{prefix}_SEED", None)
        env.pop(f"{prefix}_SHARD", None)
    for key in ("RTDB_DST_SEED", "RTDB_DST_MASK", "RTDB_DST_FLEET_SHARD"):
        env.pop(key, None)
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
        )
    except OSError as error:
        return False, time.monotonic() - t0, f"{binary}: {error}\n"
    elapsed = time.monotonic() - t0
    return proc.returncode == 0, elapsed, proc.stdout


def run_regression_corpus(
    binaries: dict[str, Path],
    pool: ThreadPoolExecutor,
    artifacts_dir: Path | None = None,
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
        checks.append(("sim_tree", "distributed_cow_multiverse_replays_bit_for_bit_identically"))
    results = []
    futures = [pool.submit(run_test_filter, binaries[name], test, {}) for name, test in checks]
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


def run_shard(
    suite: Suite,
    first: int,
    count: int,
    directory: Path,
    shrink_mode: str = "unique",
    trace_dir: Path | None = None,
    frontier_seed_file: Path | None = None,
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
        "RUST_LOG": os.environ.get("RUST_LOG", "warn"),
        f"{suite.prefix}_FIRST": str(first),
        f"{suite.prefix}_SEEDS": str(count),
        f"{suite.prefix}_THREADS": "1",
        suite.receipt_env: str(path),
        "RTDB_DST_NO_SHRINK": "0" if shrink_mode == "inline" else "1",
        "RTDB_DST_FLEET_SHARD": "1",
    }
    if trace_dir is not None and suite.name == "sim_model":
        env["RTDB_SIM_RECOVERY_TRACE_DIR"] = str(trace_dir)
    if suite.name == "sim_tree":
        shard_frontier = directory / f"frontier-{suite.name}-{first}.json"
        if frontier_seed_file is not None and frontier_seed_file.is_file():
            shutil.copy(frontier_seed_file, shard_frontier)
        env["RTDB_VOPR_FRONTIER_FILE"] = str(shard_frontier)
    started = time.monotonic()
    ok, _, output = run_test_filter(suite.binary, suite.test, env, nocapture=True)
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
            data = receipt
            ok = ok and not data.get("failures")
        except (OSError, ValueError) as error:
            ok = False
            output += f"\nInvalid shard receipt: {error}\n"
    return ShardResult(first, count, started, finished, ok, data, "" if ok else output)


def shrink_failure(suite: Suite, record: dict[str, Any], artifacts_dir: Path | None) -> None:
    seed = record["seed"]
    env = {
        "RTDB_DST_SEED": str(seed),
        "RTDB_DST_NO_SHRINK": "0",
        "RTDB_DST_FLEET_SHARD": "1",
        f"{suite.prefix}_THREADS": "1",
        "RUST_LOG": os.environ.get("RUST_LOG", "warn"),
    }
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
    RUST_LOG=debug RTDB_DST_SEED=3 RTDB_DST_MASK=2,4 cargo test --locked --profile dst-farm --features rtdb-effects/buggify -p rtdb-host --test sim -- --exact sweep --nocapture
    """
    elapsed = max(r.finished for r in results) - min(r.started for r in results)
    hits: Counter[str] = Counter()
    disk: Counter[str] = Counter()
    sites: dict[str, dict[str, int]] = {}
    seeds: list[int] = []
    required: set[str] = set()
    shards = []
    merged: dict[str, Any] = {"suite": suite.name, "failures": []}
    target_name = suite.cargo_test_target or suite.binary.name
    # Each summary owns one (suite, test) pair. Choose representatives in seed order.
    signatures: set[str] = set()
    attempted: set[str] = set()
    for result in results:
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
                    shrink_failure(suite, failure_record, artifacts_dir)
                features_flag = "".join(f" {arg}" for arg in feature_args(buggify, fast_crypto, sancov))
                pkg = target_package(target_name)
                failure_record["command"] = (
                    f"RUST_LOG=debug {failure_record['replay_line']} cargo test --locked --profile {profile}{features_flag} "
                    f"-p {pkg} --test {target_name} -- --exact {suite.test} --nocapture"
                )
                print(f"[dst-fleet] replay: {failure_record['command']}", file=sys.stderr)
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
        seeds.extend(data["seeds"])
        hits.update(data["sometimes_hits"])
        disk.update(data.get("simdisk_stats", {}))
        merge_buggify(sites, data["buggify_sites"])
        merged["failures"].extend(data["failures"])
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
    passed = all(r.passed for r in results) and not missing
    rate = len(seeds) / max(elapsed, 1e-6)
    print(
        f"[dst-fleet] sweep: {suite.name} -> {'PASS' if passed else 'FAIL'} "
        f"({len(seeds)}/{suite.count} seeds in {elapsed:.2f}s, {rate:.2f} seeds/s)",
        flush=True,
    )
    merged.update(
        unique_failures=len(signatures),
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


def argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run RTDB's unified DST fleet and aggregate receipts.")
    parser.add_argument("--sim-seeds", type=int, default=20, help="Number of full-cluster sim seeds (0 to skip)")
    parser.add_argument("--model-seeds", type=int, default=20, help="Number of sim_model seeds (0 to skip)")
    parser.add_argument("--wire-seeds", type=int, default=20, help="Default number of pgwire + adapter wire seeds each (0 to skip)")
    parser.add_argument("--tree-seeds", type=int, default=0, help="Number of distributed CoW multiverse sim_tree seeds (0 to skip)")
    parser.add_argument("--pgwire-seeds", type=int, default=None, help="Override pgwire DST seed count (defaults to --wire-seeds)")
    parser.add_argument("--adapter-wire-seeds", type=int, default=None, help="Override adapter+Flight wire DST seed count (defaults to --wire-seeds)")
    parser.add_argument("--first-seed", "--seed-base", dest="first_seed", type=int, default=1, help="First seed (seed base) forwarded to *_FIRST for all sweeps")
    parser.add_argument("--shards", type=int, default=4, help="Maximum nonempty ranges per suite (default 4)")
    parser.add_argument("--workers", type=int, default=4, help="Maximum concurrent test processes (default 4)")
    parser.add_argument("--build-jobs", type=int, default=4, help="CARGO_BUILD_JOBS value")
    parser.add_argument("--profile", choices=("dst", "dst-farm", "release", "dev"), default="dst", help="Cargo profile (default dst)")
    build = parser.add_mutually_exclusive_group()
    build.add_argument("--build-only", type=Path, metavar="DIR", help="Stage all DST binaries in DIR and exit")
    build.add_argument("--binaries-dir", type=Path, metavar="DIR", help="Run binaries staged by --build-only without building")
    parser.add_argument("--buggify", dest="buggify", action="store_true", default=True, help="Enable rtdb-effects/buggify (default)")
    parser.add_argument("--fast-crypto", action="store_true", help="Enable dst-fast-crypto for eligible sweep seeds")
    parser.add_argument("--sancov", action="store_true", help="Enable rtdb-effects/sancov and LLVM PC-guard coverage instrumentation")
    parser.add_argument("--no-buggify", dest="buggify", action="store_false", help="Disable rtdb-effects/buggify")
    parser.add_argument("--regression-corpus", action="store_true", help="Run pinned regression & RAW replay corpus")
    parser.add_argument("--receipt", type=Path, default=None, help="Write aggregated fleet receipt JSON to PATH")
    parser.add_argument("--artifacts-dir", type=Path, default=None, help="Write per-shard JSON receipts and ddmin failure reproducers to DIR")
    parser.add_argument("--recovery-traces", type=Path, metavar="DIR",
                        help="Record each sim_model seed's recovery trace in DIR and replay it through rtdb-tracecheck")
    parser.add_argument("--frontier-file", type=Path, default=None, help="Local JSON frontier corpus path for sim_tree warm-start and merged export")
    parser.add_argument("--frontier-s3-uri", type=str, default=None, help=f"S3 URI for persistent frontier corpus sync (default with --frontier-s3: {DEFAULT_FRONTIER_S3_URI})")
    parser.add_argument("--frontier-s3", action="store_true", help="Enable persistent S3 frontier corpus sync using default bucket URI")
    parser.add_argument("--frontier-s3-rw-mode", choices=("READ_ONLY", "READ_WRITE"), default=None,
                        help="S3 frontier sync mode (defaults to SCCACHE_S3_RW_MODE or READ_ONLY)")
    parser.add_argument("--shrink-mode", choices=("unique", "inline", "none"), default="unique",
                        help="Shrink once per distinct panic after the sweep (default), per shard, or never")
    parser.add_argument("--no-sccache", action="store_true", help="Skip automatic sccache detection")
    parser.add_argument("--no-fast-linker", action="store_true", help="Skip automatic mold/lld fast-linker detection")
    return parser


def main() -> int:
    parser = argument_parser()
    args = parser.parse_args()

    if args.shards < 1 or args.workers < 1 or args.build_jobs < 1:
        parser.error("--shards, --workers and --build-jobs must be positive")
    if args.build_only is not None:
        binaries = build_test_binaries(
            args.profile, args.buggify, args.build_jobs,
            use_sccache=not args.no_sccache, fast_crypto=args.fast_crypto,
            sancov=args.sancov, use_fast_linker=not args.no_fast_linker,
        )
        args.build_only.mkdir(parents=True, exist_ok=True)
        for target, binary in binaries.items():
            shutil.copy(
                binary,
                staged_binary(args.build_only, target, args.profile, args.buggify, args.fast_crypto, args.sancov),
            )
        return 0

    pgwire_seeds = args.wire_seeds if args.pgwire_seeds is None else args.pgwire_seeds
    adapter_wire_seeds = args.wire_seeds if args.adapter_wire_seeds is None else args.adapter_wire_seeds
    counts = (args.sim_seeds, args.model_seeds, pgwire_seeds, adapter_wire_seeds, args.tree_seeds)
    if min(counts) < 0 or args.first_seed < 0 or args.first_seed + max(counts) >= 2**64:
        parser.error("seed counts and ranges must fit unsigned 64-bit sweep bounds")

    if args.recovery_traces is not None:
        if args.model_seeds == 0 or args.shrink_mode == "inline":
            parser.error("--recovery-traces needs sim_model seeds, and an inline shrink would overwrite their traces")
        args.recovery_traces = args.recovery_traces.resolve()
        args.recovery_traces.mkdir(parents=True, exist_ok=True)
        # A trace of an earlier run can never stand in for a seed that left none.
        for stale in args.recovery_traces.glob("*.jsonl"):
            stale.unlink()

    if os.environ.get("RTDB_DST_ALLOW_SHORT_RUN") != "1" and any(1 < size < 8 for size in counts[:2]):
        parser.error("cluster and model sweeps require 8+ seeds, a single seed, or RTDB_DST_ALLOW_SHORT_RUN=1")

    needed_targets = tuple(
        sorted(
            {"sim", "sim_model", "sim_wire", *({"sim_tree"} if args.tree_seeds > 0 else set())}
            if args.regression_corpus
            else {
                name
                for name, count in (
                    ("sim", args.sim_seeds),
                    ("sim_model", args.model_seeds),
                    ("sim_wire", max(pgwire_seeds, adapter_wire_seeds)),
                    ("sim_tree", args.tree_seeds),
                )
                if count > 0
            }
        )
    )
    if args.binaries_dir is None:
        binaries = build_test_binaries(
            args.profile, args.buggify, args.build_jobs, needed_targets,
            use_sccache=not args.no_sccache, fast_crypto=args.fast_crypto,
            sancov=args.sancov, use_fast_linker=not args.no_fast_linker,
        )
    else:
        binaries = {
            name: staged_binary(args.binaries_dir, name, args.profile, args.buggify, args.fast_crypto, args.sancov)
            for name in needed_targets
        }
        for binary in binaries.values():
            if not binary.is_file() or not os.access(binary, os.X_OK):
                parser.error(f"missing or non-executable DST binary: {binary}")
    fleet_start = time.monotonic()
    suites = [
        suite
        for suite in (
            Suite(
                "sim", binaries["sim"],
                "full_cluster_multi_seed_chaos_dst_preserves_linearizability_and_bitemporal_monotonicity",
                args.sim_seeds, "RTDB_SIM", "RTDB_SIM_RECEIPT_PATH", "sim",
            ) if "sim" in binaries else None,
            Suite(
                "sim_model", binaries["sim_model"],
                "seeded_model_workload_preserves_history_durability_and_cuts",
                args.model_seeds, "RTDB_SIM_MODEL", "RTDB_SIM_MODEL_RECEIPT_PATH", "sim_model",
            ) if "sim_model" in binaries else None,
            Suite(
                "sim_wire_pgwire", binaries["sim_wire"],
                "wire_framing_and_backpressure_seeded_dst_sweep",
                pgwire_seeds, "RTDB_SIM_WIRE", "RTDB_SIM_WIRE_RECEIPT_PATH", "sim_wire",
            ) if "sim_wire" in binaries else None,
            Suite(
                "sim_wire_adapter_flight", binaries["sim_wire"],
                "adapter_wire_framing_and_backpressure_seeded_dst_sweep",
                adapter_wire_seeds, "RTDB_SIM_WIRE", "RTDB_SIM_ADAPTER_WIRE_RECEIPT_PATH", "sim_wire",
            ) if "sim_wire" in binaries else None,
            Suite(
                "sim_tree", binaries["sim_tree"],
                "sim_tree_seeded_fleet_sweep",
                args.tree_seeds, "RTDB_SIM_TREE", "RTDB_SIM_TREE_RECEIPT_PATH", "sim_tree",
            ) if "sim_tree" in binaries else None,
        )
        if suite is not None
    ]
    frontier_s3_uri = args.frontier_s3_uri or (DEFAULT_FRONTIER_S3_URI if args.frontier_s3 else None)
    frontier_rw_mode = args.frontier_s3_rw_mode or os.environ.get("SCCACHE_S3_RW_MODE", "READ_ONLY")
    suite_receipts: dict[str, Any] = {}
    merged_sometimes: Counter[str] = Counter()
    merged_buggify: dict[str, dict[str, int]] = {}
    simdisk_stats = None
    total_seeds = 0
    frontier_summary: dict[str, Any] | None = None

    with tempfile.TemporaryDirectory(prefix="rtdb-dst-fleet-") as tmpdir, ThreadPoolExecutor(
        max_workers=args.workers
    ) as pool:
        tmp_path = Path(tmpdir)
        seed_frontier_path: Path | None = None
        seed_corpora: list[dict[str, Any]] = []
        s3_downloaded = False
        if args.frontier_file is not None and args.frontier_file.is_file():
            seed_corpora.append(load_frontier_file(args.frontier_file))
        if frontier_s3_uri:
            s3_local = tmp_path / "frontier-s3-in.json"
            s3_downloaded = download_frontier_s3(frontier_s3_uri, s3_local)
            if s3_downloaded:
                seed_corpora.append(load_frontier_file(s3_local))
        if seed_corpora:
            seed_frontier_path = tmp_path / "frontier-seed.json"
            save_frontier_file(seed_frontier_path, merge_frontier_corpora(seed_corpora))

        regression_results = (
            run_regression_corpus(binaries, pool, args.artifacts_dir) if args.regression_corpus else []
        )
        any_failed = any(not r["passed"] for r in regression_results)
        # Submit all ranges before waiting. Workers take the next free task while summaries
        # and failure logs are emitted in declaration order, independent of completion order.
        pending = {
            suite: [
                pool.submit(
                    run_shard,
                    suite,
                    first,
                    count,
                    tmp_path,
                    args.shrink_mode,
                    args.recovery_traces,
                    seed_frontier_path,
                )
                for first, count in shard_ranges(args.first_seed, suite.count, args.shards)
            ]
            for suite in suites if suite.count
        }
        # No shrink competes with a sweep worker.
        completed = {suite: [future.result() for future in jobs] for suite, jobs in pending.items()}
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
            )
            suite_receipts[suite.name] = entry
            any_failed |= not entry["passed"]
            data = entry["receipt"]
            total_seeds += data["seed_count"]
            merged_sometimes.update(data["sometimes_hits"])
            merge_buggify(merged_buggify, data["buggify_sites"])
            if "simdisk_stats" in data:
                simdisk_stats = data["simdisk_stats"]

        # Deterministically merge all shard frontiers with initial local + S3 corpora.
        shard_frontiers = sorted(tmp_path.glob("frontier-*.json"))
        if args.frontier_file is not None or frontier_s3_uri or shard_frontiers:
            all_corpora = list(seed_corpora)
            for sf in shard_frontiers:
                if sf.name in ("frontier-s3-in.json", "frontier-seed.json"):
                    continue
                all_corpora.append(load_frontier_file(sf))
            merged_frontier = merge_frontier_corpora(all_corpora)
            out_frontier = args.frontier_file or (tmp_path / "frontier-merged.json")
            save_frontier_file(out_frontier, merged_frontier)
            s3_uploaded = False
            if frontier_s3_uri:
                s3_uploaded = upload_frontier_s3(out_frontier, frontier_s3_uri, frontier_rw_mode)
            frontier_summary = {
                "records": len(merged_frontier["records"]),
                "s3_uri": frontier_s3_uri,
                "s3_rw_mode": frontier_rw_mode if frontier_s3_uri else None,
                "s3_downloaded": s3_downloaded,
                "s3_uploaded": s3_uploaded,
                "local_file": str(args.frontier_file) if args.frontier_file is not None else None,
            }

    recovery_traces = None
    if args.recovery_traces is not None:
        try:
            recovery_traces = check_recovery_traces(args.recovery_traces, args.first_seed, args.model_seeds)
        except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
            recovery_traces = {"passed": False, "error": str(error)}
        any_failed |= not recovery_traces["passed"]

    fleet_elapsed = time.monotonic() - fleet_start
    fleet_rate = total_seeds / max(fleet_elapsed, 1e-6)
    unique_sites_hit = sum(1 for s in merged_buggify.values() if s["hits"] > 0)
    unique_sites_fired = sum(1 for s in merged_buggify.values() if s["fires"] > 0)
    total_buggify_fires = sum(s["fires"] for s in merged_buggify.values())

    summary = {
        "passed": not any_failed,
        "shrink_mode": args.shrink_mode,
        "cargo_profile": args.profile,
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
        "recovery_traces": recovery_traces,
        "sometimes_hits": dict(sorted(merged_sometimes.items())),
        "simdisk_stats": simdisk_stats,
        "frontier": frontier_summary,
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
