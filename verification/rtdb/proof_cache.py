#!/usr/bin/env python3
"""Content-addressed AWS S3 cache for RTDB Lean 4 and Verus proof runs.

Reuses the shared sccache S3 bucket (`BIJECTION_PROOF_CACHE_BUCKET` or
`SCCACHE_BUCKET`) under `lean-v1/` and `verus-v1/`. Fail-open on any S3 error.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
from typing import Any


DEFAULT_REGION = "eu-north-1"
DEFAULT_TIMEOUT_SECONDS = 120


@dataclass(frozen=True)
class CacheConfig:
    bucket: str
    region: str
    read_write: bool
    aws_bin: str


def cache_config() -> CacheConfig | None:
    if os.environ.get("BIJECTION_PROOF_CACHE_DISABLE") == "1":
        return None
    bucket = (
        os.environ.get("BIJECTION_PROOF_CACHE_BUCKET")
        or os.environ.get("SCCACHE_BUCKET")
        or ""
    ).strip()
    if not bucket:
        return None
    aws_bin = shutil.which("aws")
    if not aws_bin:
        return None
    region = (
        os.environ.get("BIJECTION_PROOF_CACHE_REGION")
        or os.environ.get("SCCACHE_REGION")
        or DEFAULT_REGION
    ).strip()
    rw_mode = (
        os.environ.get("BIJECTION_PROOF_CACHE_RW_MODE")
        or os.environ.get("SCCACHE_S3_RW_MODE")
        or "READ_WRITE"
    ).strip().upper()
    return CacheConfig(
        bucket=bucket,
        region=region,
        read_write=rw_mode != "READ_ONLY",
        aws_bin=aws_bin,
    )


def host_platform_id() -> str:
    return f"{sys.platform}-{platform.machine().lower()}"


def compute_key(namespace: str, payload: dict[str, Any]) -> str:
    canonical = json.dumps(
        {"namespace": namespace, **payload},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _aws_cmd(cfg: CacheConfig, *args: str) -> list[str]:
    return [cfg.aws_bin, "--region", cfg.region, *args]


def _s3_exists(cfg: CacheConfig, key: str) -> bool:
    try:
        res = subprocess.run(
            _aws_cmd(cfg, "s3api", "head-object", "--bucket", cfg.bucket, "--key", key),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=30,
            check=False,
        )
        return res.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _s3_download(cfg: CacheConfig, key: str, dest: Path, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> bool:
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        res = subprocess.run(
            _aws_cmd(cfg, "s3", "cp", f"s3://{cfg.bucket}/{key}", str(dest), "--only-show-errors"),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout,
            check=False,
        )
        return res.returncode == 0 and dest.is_file()
    except (OSError, subprocess.TimeoutExpired):
        return False


def _s3_upload(cfg: CacheConfig, src: Path, key: str, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> bool:
    if not cfg.read_write or not src.is_file():
        return False
    try:
        res = subprocess.run(
            _aws_cmd(cfg, "s3", "cp", str(src), f"s3://{cfg.bucket}/{key}", "--only-show-errors"),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout,
            check=False,
        )
        return res.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def get_cached_result(
    prefix: str,
    area_name: str,
    key: str,
    expected_digests: dict[str, str],
) -> dict[str, Any] | None:
    cfg = cache_config()
    if cfg is None:
        return None
    s3_key = f"{prefix}/{area_name}/{key}.json"
    with tempfile.TemporaryDirectory(prefix="proof-cache-get-") as tmp:
        dest = Path(tmp) / "result.json"
        if not _s3_download(cfg, s3_key, dest, timeout=45):
            return None
        try:
            data = json.loads(dest.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
    if not isinstance(data, dict):
        return None
    if data.get("status") != "PASS" or data.get("input_digests") != expected_digests:
        return None
    return data


def put_cached_result(prefix: str, area_name: str, key: str, result: dict[str, Any]) -> bool:
    cfg = cache_config()
    if cfg is None or not cfg.read_write:
        return False
    if result.get("status") != "PASS":
        return False
    s3_key = f"{prefix}/{area_name}/{key}.json"
    with tempfile.TemporaryDirectory(prefix="proof-cache-put-") as tmp:
        src = Path(tmp) / "result.json"
        src.write_text(json.dumps(result, sort_keys=True) + "\n", encoding="utf-8")
        return _s3_upload(cfg, src, s3_key, timeout=45)


def _tar_dir(src_dir: Path, archive: Path) -> bool:
    if not src_dir.is_dir():
        return False
    try:
        with tarfile.open(archive, "w:gz", compresslevel=3) as tf:
            tf.add(src_dir, arcname=src_dir.name)
        return archive.is_file()
    except OSError:
        return False


def _untar_into(archive: Path, parent_dir: Path) -> bool:
    try:
        parent_dir.mkdir(parents=True, exist_ok=True)
        with tarfile.open(archive, "r:gz") as tf:
            base = parent_dir.resolve()
            for member in tf.getmembers():
                target = (parent_dir / member.name).resolve()
                if not target.is_relative_to(base):
                    return False
            tf.extractall(parent_dir)
        return True
    except (OSError, tarfile.TarError):
        return False


def _sanitize_segment(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in value)


def _pinned_lake_packages(lean_dir: Path) -> list[tuple[str, str]]:
    manifest = lean_dir / "lake-manifest.json"
    if not manifest.is_file():
        return []
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    out: list[tuple[str, str]] = []
    for pkg in data.get("packages") or []:
        name = str(pkg.get("name") or "").strip()
        rev = str(pkg.get("rev") or "").strip()
        if name and rev:
            out.append((name, rev))
    return out


def restore_lean_build(lean_dir: Path, lean_version: str, repo: str, exact_key: str | None = None) -> str | None:
    cfg = cache_config()
    if cfg is None:
        return None
    arch = _sanitize_segment(host_platform_id())
    ver = _sanitize_segment(lean_version)
    repo_seg = _sanitize_segment(repo)

    for pkg_name, rev in _pinned_lake_packages(lean_dir):
        pkg_dir = lean_dir / ".lake" / "packages" / pkg_name
        pkg_build = pkg_dir / ".lake" / "build"
        if not pkg_dir.is_dir() or (pkg_build / "lib" / "lean").is_dir():
            continue
        pkg_key = f"lean-v1/pkg/{arch}/{ver}/{_sanitize_segment(pkg_name)}-{rev}.tar.gz"
        with tempfile.TemporaryDirectory(prefix="lean-pkg-restore-") as tmp:
            archive = Path(tmp) / "pkg.tar.gz"
            if _s3_download(cfg, pkg_key, archive, timeout=180):
                _untar_into(archive, pkg_dir / ".lake")

    local_build = lean_dir / ".lake" / "build"
    if (local_build / "lib" / "lean").is_dir():
        return None

    candidates: list[tuple[str, str]] = []
    if exact_key:
        candidates.append(("exact", f"lean-v1/build/{arch}/{ver}/{repo_seg}/{exact_key}.tar.gz"))
    candidates.append(("warm", f"lean-v1/warm/{arch}/{ver}/{repo_seg}/main.tar.gz"))

    for kind, s3_key in candidates:
        with tempfile.TemporaryDirectory(prefix="lean-build-restore-") as tmp:
            archive = Path(tmp) / "build.tar.gz"
            if _s3_download(cfg, s3_key, archive, timeout=240):
                if _untar_into(archive, lean_dir / ".lake"):
                    return kind
    return None


def store_lean_build(lean_dir: Path, lean_version: str, repo: str, exact_key: str | None = None) -> bool:
    cfg = cache_config()
    if cfg is None or not cfg.read_write:
        return False
    arch = _sanitize_segment(host_platform_id())
    ver = _sanitize_segment(lean_version)
    repo_seg = _sanitize_segment(repo)

    for pkg_name, rev in _pinned_lake_packages(lean_dir):
        pkg_build = lean_dir / ".lake" / "packages" / pkg_name / ".lake" / "build"
        if not (pkg_build / "lib" / "lean").is_dir():
            continue
        pkg_key = f"lean-v1/pkg/{arch}/{ver}/{_sanitize_segment(pkg_name)}-{rev}.tar.gz"
        if _s3_exists(cfg, pkg_key):
            continue
        with tempfile.TemporaryDirectory(prefix="lean-pkg-store-") as tmp:
            archive = Path(tmp) / "pkg.tar.gz"
            if _tar_dir(pkg_build, archive):
                _s3_upload(cfg, archive, pkg_key, timeout=180)

    local_build = lean_dir / ".lake" / "build"
    if not (local_build / "lib" / "lean").is_dir():
        return False
    uploaded = False
    with tempfile.TemporaryDirectory(prefix="lean-build-store-") as tmp:
        archive = Path(tmp) / "build.tar.gz"
        if not _tar_dir(local_build, archive):
            return False
        if exact_key:
            exact_s3 = f"lean-v1/build/{arch}/{ver}/{repo_seg}/{exact_key}.tar.gz"
            uploaded = _s3_upload(cfg, archive, exact_s3, timeout=240) or uploaded
        warm_s3 = f"lean-v1/warm/{arch}/{ver}/{repo_seg}/main.tar.gz"
        uploaded = _s3_upload(cfg, archive, warm_s3, timeout=240) or uploaded
    return uploaded


def _read_lean_version(lean_dir: Path) -> str:
    tc = lean_dir / "lean-toolchain"
    if tc.is_file():
        return tc.read_text(encoding="utf-8").strip()
    return "unknown"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("lean-restore", "lean-store"):
        p = sub.add_parser(name)
        p.add_argument("--lean-dir", type=Path, required=True)
        p.add_argument("--repo", required=True)
        p.add_argument("--lean-version", default=None)
        p.add_argument("--key", default=None)
    args = parser.parse_args(argv)
    lean_dir = args.lean_dir.resolve()
    lean_ver = args.lean_version or _read_lean_version(lean_dir)
    if args.cmd == "lean-restore":
        kind = restore_lean_build(lean_dir, lean_ver, args.repo, exact_key=args.key)
        print(f"[proof-cache] lean-restore ({args.repo}): {kind or 'miss'}", flush=True)
    else:
        ok = store_lean_build(lean_dir, lean_ver, args.repo, exact_key=args.key)
        print(f"[proof-cache] lean-store ({args.repo}): {'stored' if ok else 'skipped'}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
