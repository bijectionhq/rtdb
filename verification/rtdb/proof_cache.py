#!/usr/bin/env python3
"""Content-addressed AWS S3 cache for Lean 4, Verus, TLA+ and Link proof runs.

Reuses the shared sccache S3 bucket (`BIJECTION_PROOF_CACHE_BUCKET` or
`SCCACHE_BUCKET`, else `DEFAULT_BUCKET`) under dedicated prefixes (`lean-v1/`, `verus-v1/`, `tla-v1/`,
`link-v1/`). All operations are fail-open: missing credentials, offline runs,
or S3 errors fall back to running the prover directly.

JSON results also have a local disk tier, so a repeated run asks S3 nothing. A
`CaseRecord` holds every passing case of one proof unit in one object: a unit
with hundreds of controls costs one request, and an edited control misses alone.
`BIJECTION_PROOF_CACHE_LOCAL_ONLY=1` leaves S3 out.

`mirror_records` and `recorded` let a reader find the passes of every machine
without the key, which can name a platform or a tool that this one lacks.

This file is the same in Bijection, RTDB and Logkeeper. Change all three.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Iterator
import configparser
from contextlib import contextmanager
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from threading import Lock, local
import time
from typing import Any
import urllib.parse


DEFAULT_REGION = "eu-north-1"
DEFAULT_BUCKET = "bijection-sccache-227022023689-eu-north-1"
CACHE_PROFILE = "bijection-sccache"
DEFAULT_TIMEOUT_SECONDS = 120

_S3_STATE_LOCK = Lock()
_CONNECTIONS = local()
_CREDENTIALS: dict[str | None, dict[str, Any]] = {}
_WARNED: set[str] = set()
_FAILURES = 0
_ASK_AGAIN = 0.0


@dataclass(frozen=True)
class CacheConfig:
    """Where results are kept. An empty bucket names the local tier alone."""

    bucket: str
    region: str
    read_write: bool
    aws_bin: str
    profile: str | None = None


LOCAL_TIER_ALONE = CacheConfig(bucket="", region="", read_write=False, aws_bin="")


def _warn(kind: str, message: str) -> None:
    """Say once in a process why results are not shared. The run goes on."""
    with _S3_STATE_LOCK:
        if kind in _WARNED:
            return
        _WARNED.add(kind)
    print(f"[proof-cache] WARNING: {message}", file=sys.stderr, flush=True)


def _cache_profile() -> str | None:
    """The AWS profile that owns the cache, where this machine has it.

    The default identity of a machine can be one that deploys, or a login that
    ended, and then every request fails. CI has no such profile and brings keys.
    """
    home = Path.home() / ".aws"
    for variable, default, header in (
        ("AWS_SHARED_CREDENTIALS_FILE", home / "credentials", f"[{CACHE_PROFILE}]"),
        ("AWS_CONFIG_FILE", home / "config", f"[profile {CACHE_PROFILE}]"),
    ):
        try:
            text = Path(os.environ.get(variable) or default).read_text(encoding="utf-8")
        except OSError:
            continue
        if header in (line.strip() for line in text.splitlines()):
            return CACHE_PROFILE
    return None


def cache_config() -> CacheConfig | None:
    if os.environ.get("BIJECTION_PROOF_CACHE_DISABLE") == "1":
        return None
    if os.environ.get("BIJECTION_PROOF_CACHE_LOCAL_ONLY") == "1":
        return LOCAL_TIER_ALONE
    profile = _cache_profile()
    bucket = (
        os.environ.get("BIJECTION_PROOF_CACHE_BUCKET")
        or os.environ.get("SCCACHE_BUCKET")
        or (DEFAULT_BUCKET if profile else "")
    ).strip()
    if not bucket:
        _warn("bucket", f"no AWS profile {CACHE_PROFILE} and no bucket, so results stay on this machine")
        return LOCAL_TIER_ALONE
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
        aws_bin=shutil.which("aws") or "",
        profile=profile,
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
    # A profile named here also wins over keys in the environment.
    identity = ["--profile", cfg.profile] if cfg.profile else []
    return [cfg.aws_bin, *identity, "--region", cfg.region, *args]


def _credentials(cfg: CacheConfig) -> dict[str, str]:
    """The keys of the cache's identity: its profile, else the environment, else what `aws` finds."""
    with _S3_STATE_LOCK:
        known = _CREDENTIALS.get(cfg.profile)
        if known is not None and known["until"] > time.time():
            return known["keys"]
        names = ("aws_access_key_id", "aws_secret_access_key", "aws_session_token")
        keys: dict[str, str] = {}
        if cfg.profile:
            profiles = configparser.RawConfigParser()
            profiles.read(os.environ.get("AWS_SHARED_CREDENTIALS_FILE") or Path.home() / ".aws/credentials")
            if profiles.has_section(cfg.profile):
                keys = {name: profiles.get(cfg.profile, name, fallback="") for name in names}
        else:
            keys = {name: os.environ.get(name.upper(), "") for name in names}
        if not keys.get("aws_access_key_id") or not keys.get("aws_secret_access_key"):
            if not cfg.aws_bin:
                raise OSError("no AWS credentials, and the aws command is missing")
            found = subprocess.run(_aws_cmd(cfg, "configure", "export-credentials", "--format", "process"),
                                   capture_output=True, text=True, timeout=30, check=False)
            if found.returncode != 0:
                raise OSError(f"no AWS credentials: {found.stderr.strip()[-200:]}")
            answer = json.loads(found.stdout)
            keys = dict(zip(names, (answer["AccessKeyId"], answer["SecretAccessKey"], answer.get("SessionToken", ""))))
        # Keys that end are read again long before the shortest session does.
        _CREDENTIALS[cfg.profile] = {"keys": keys, "until": time.time() + 300}
        return keys


def _signed_headers(cfg: CacheConfig, method: str, host: str, path: str, query: str) -> dict[str, str]:
    """AWS Signature Version 4. TLS protects the body, so the signature leaves it out."""
    keys = _credentials(cfg)
    now = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    headers = {"host": host, "x-amz-content-sha256": "UNSIGNED-PAYLOAD", "x-amz-date": now}
    if keys["aws_session_token"]:
        headers["x-amz-security-token"] = keys["aws_session_token"]
    names = ";".join(headers)
    request = "\n".join([method, path, query, *(f"{name}:{value}" for name, value in headers.items()), "", names, "UNSIGNED-PAYLOAD"])
    scope = f"{now[:8]}/{cfg.region}/s3/aws4_request"
    text = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(request.encode()).hexdigest()])
    key = f"AWS4{keys['aws_secret_access_key']}".encode()
    for part in scope.split("/"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
    credential = f"Credential={keys['aws_access_key_id']}/{scope}"
    return {**headers, "authorization": f"AWS4-HMAC-SHA256 {credential}, SignedHeaders={names}, Signature={signature}"}


def _request(cfg: CacheConfig, method: str, key: str, timeout: int, *, source: Path | None = None,
             dest: Path | None = None) -> http.client.HTTPResponse:
    """Send one request on this thread's open connection. The response is read and has its status and headers."""
    endpoint = urllib.parse.urlsplit(os.environ.get("BIJECTION_PROOF_CACHE_ENDPOINT")
                                     or f"https://{cfg.bucket}.s3.{cfg.region}.amazonaws.com")
    path = "/" + urllib.parse.quote(key, safe="/-_.~")
    for attempt in (0, 1):
        connection = getattr(_CONNECTIONS, "open", None)
        reused = connection is not None
        try:
            if connection is None:
                kind = http.client.HTTPConnection if endpoint.scheme == "http" else http.client.HTTPSConnection
                connection = _CONNECTIONS.open = kind(endpoint.netloc, timeout=10)
                connection.connect()
            connection.sock.settimeout(timeout)
            headers = _signed_headers(cfg, method, endpoint.netloc, path, "")
            if source is None:
                connection.request(method, path, headers=headers)
            else:
                with source.open("rb") as body:
                    size = str(os.fstat(body.fileno()).st_size)
                    connection.request(method, path, body=body, headers={**headers, "content-length": size})
            response = connection.getresponse()
            if dest is not None and response.status == 200:
                with dest.open("wb") as out:
                    shutil.copyfileobj(response, out, 1 << 20)
                if dest.stat().st_size != int(response.headers["content-length"]):
                    raise http.client.IncompleteRead(b"")
            else:
                detail = response.read()
                if response.status >= 300 and response.status != 404:
                    code = re.search(rb"<Code>([^<]*)</Code>", detail)
                    raise OSError(f"S3 answered {response.status} {code[1].decode() if code else response.reason}")
            return response
        except (OSError, http.client.HTTPException):
            if connection is not None:
                connection.close()
            _CONNECTIONS.open = None
            # S3 closes a connection that was idle. Anything else is an answer.
            if attempt or not reused:
                raise
    raise AssertionError("unreachable")


def _ask(cfg: CacheConfig, method: str, key: str, timeout: int, **files: Path) -> http.client.HTTPResponse | None:
    """The response when S3 did what was asked, else None. Three failures in a row end the asking for a minute."""
    global _FAILURES, _ASK_AGAIN
    if not cfg.bucket or time.monotonic() < _ASK_AGAIN:
        return None
    try:
        response = _request(cfg, method, key, timeout, **files)
    except (OSError, ValueError, KeyError, http.client.HTTPException, subprocess.SubprocessError) as error:
        _warn(method, f"S3 did not take a {method}, so this machine shares less: {error or type(error).__name__}")
        with _S3_STATE_LOCK:
            _FAILURES += 1
            if _FAILURES >= 3:
                _FAILURES, _ASK_AGAIN = 0, time.monotonic() + 60
        return None
    _FAILURES = 0
    return response if response.status == 200 else None


def _s3_exists(cfg: CacheConfig, key: str) -> bool:
    return _ask(cfg, "HEAD", key, 30) is not None


def _s3_download(cfg: CacheConfig, key: str, dest: Path, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> bool:
    dest.parent.mkdir(parents=True, exist_ok=True)
    return _ask(cfg, "GET", key, timeout, dest=dest) is not None


def _s3_upload(cfg: CacheConfig, src: Path, key: str, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> bool:
    return cfg.read_write and src.is_file() and _ask(cfg, "PUT", key, timeout, source=src) is not None


def _share(cfg: CacheConfig, key: str) -> bool:
    """Upload one local entry, and remember it when that failed, so that a later run does it."""
    if not cfg.read_write:
        return False
    path = local_tier() / key
    owed = path.with_suffix(".unshared")
    if _s3_upload(cfg, path, key, timeout=45):
        owed.unlink(missing_ok=True)
        return True
    try:
        owed.touch()
    except OSError:
        pass
    return False


def _is_owed(cfg: CacheConfig, key: str) -> bool:
    return cfg.read_write and (local_tier() / key).with_suffix(".unshared").exists()


def local_tier() -> Path:
    override = os.environ.get("BIJECTION_PROOF_CACHE_DIR")
    if override:
        return Path(override)
    if sys.platform == "darwin":
        return Path.home() / "Library/Caches/bijection/proof-results"
    return Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "bijection/proof-results"


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _write_local(key: str, data: dict[str, Any]) -> Path | None:
    """Replace one local entry atomically: another run may be reading it."""
    path = local_tier() / key
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, suffix=".tmp", delete=False) as out:
            out.write(json.dumps(data, sort_keys=True) + "\n")
        os.replace(out.name, path)
    except OSError:
        return None
    return path


def _fetch_remote(cfg: CacheConfig, key: str) -> dict[str, Any] | None:
    with tempfile.TemporaryDirectory(prefix="proof-cache-get-") as tmp:
        dest = Path(tmp) / "result.json"
        return _read_json(dest) if _s3_download(cfg, key, dest, timeout=45) else None


def _is_pass(data: dict[str, Any] | None, expected_digests: dict[str, str]) -> bool:
    return (
        data is not None
        and data.get("status") == "PASS"
        and data.get("exit_code", 0) == 0
        and data.get("input_digests") == expected_digests
    )


def get_cached_result(
    prefix: str,
    area_name: str,
    key: str,
    expected_digests: dict[str, str],
) -> dict[str, Any] | None:
    """Fetch and validate a cached PASS gate result from the local tier, then S3."""
    cfg = cache_config()
    if cfg is None:
        return None
    s3_key = f"{prefix}/{area_name}/{key}.json"
    data = _read_json(local_tier() / s3_key)
    if _is_pass(data, expected_digests):
        if _is_owed(cfg, s3_key):
            _share(cfg, s3_key)
        return data
    data = _fetch_remote(cfg, s3_key)
    if not _is_pass(data, expected_digests):
        return None
    _write_local(s3_key, data)
    return data


def put_cached_result(prefix: str, area_name: str, key: str, result: dict[str, Any]) -> bool:
    """Store a verified PASS gate result locally and in S3."""
    cfg = cache_config()
    if cfg is None or result.get("status") != "PASS" or result.get("exit_code", 0) != 0:
        return False
    s3_key = f"{prefix}/{area_name}/{key}.json"
    return _write_local(s3_key, result) is not None and _share(cfg, s3_key)


def mirror_records(prefix: str, *patterns: str) -> bool:
    """Copy the bucket's results under `prefix` that match a pattern to this machine, for `recorded` to read."""
    cfg = cache_config()
    if cfg is None or not cfg.bucket or not cfg.aws_bin:
        return False
    target = local_tier() / "mirror" / prefix
    includes = [argument for pattern in patterns for argument in ("--include", pattern)]
    try:
        target.mkdir(parents=True, exist_ok=True)
        result = subprocess.run(
            _aws_cmd(cfg, "s3", "sync", f"s3://{cfg.bucket}/{prefix}/", str(target),
                     "--exclude", "*", *includes, "--only-show-errors"),
            stdout=subprocess.DEVNULL,
            timeout=DEFAULT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def recorded(prefix: str, name: str) -> Iterator[dict[str, Any]]:
    """Every result kept for `name`, by this machine and in the mirror, whatever inputs it had."""
    for tier in (local_tier(), local_tier() / "mirror"):
        for path in sorted((tier / prefix / name).glob("*.json")):
            if (data := _read_json(path)) is not None:
                yield data


class CaseRecord:
    """The passing cases of one proof unit whose inputs hash to `key`.

    `pass_case` is the only writer, and callers reach it only after a case met
    its declared outcome, so a failure is never recorded. Each case has its own
    key inside the record. Two runs that extend one record at the same time can
    drop each other's additions, which costs a repeated run and no soundness.
    `toolchain` is kept beside the cases, so that a machine without those tools
    can form the same key.
    """

    def __init__(self, prefix: str, name: str, key: str, toolchain: dict[str, str] | None = None) -> None:
        self._config = cache_config()
        self._path = f"{prefix}/{name}/{key}.json"
        self._key = key
        self._toolchain = toolchain
        self._cases: dict[str, dict[str, Any]] = {}
        self._remote: set[str] = set()
        self._lock = Lock()

    def _entries(self, data: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
        cases = data.get("cases") if data is not None and data.get("key") == self._key else None
        if not isinstance(cases, dict):
            return {}
        return {case: result for case, result in cases.items() if isinstance(result, dict)}

    def load(self, wanted: set[str]) -> CaseRecord:
        """Read the local tier, and S3 only when a wanted case is missing there.

        A record that already answers from the local tier is taken for uploaded,
        unless its upload failed.
        """
        if self._config is not None:
            self._cases = self._entries(_read_json(local_tier() / self._path))
            if not wanted <= self._cases.keys():
                remote = self._entries(_fetch_remote(self._config, self._path))
                self._remote = set(remote)
                if remote.keys() - self._cases.keys():
                    self._cases = {**remote, **self._cases}
                    self._save()
            elif not _is_owed(self._config, self._path):
                self._remote = set(self._cases)
        return self

    def get(self, case: str) -> dict[str, Any] | None:
        return self._cases.get(case)

    def _save(self) -> Path | None:
        toolchain = {"toolchain": self._toolchain} if self._toolchain is not None else {}
        return _write_local(self._path, {"key": self._key, **toolchain, "cases": self._cases})

    def pass_case(self, case: str, result: dict[str, Any]) -> None:
        if self._config is None:
            return
        with self._lock:
            self._cases[case] = result
            self._save()

    def publish(self) -> bool:
        """Upload the record when it holds a case that S3 was not seen to hold."""
        if self._config is None or not self._config.read_write:
            return False
        with self._lock:
            if self._cases.keys() <= self._remote:
                return False
            remote = self._entries(_fetch_remote(self._config, self._path))
            self._cases = {**remote, **self._cases}
            if self._save() is None or not _share(self._config, self._path):
                return False
            self._remote = set(self._cases)
            return True


def _tar_dir(src_dir: Path, archive: Path) -> bool:
    """Pack a directory under its own name. A worktree can hold it as a link, so the link is followed."""
    if not src_dir.is_dir():
        return False
    tar_bin = shutil.which("tar")
    if tar_bin:
        try:
            env = {**os.environ, "GZIP": "-1", "COPYFILE_DISABLE": "1"}
            res = subprocess.run(
                [tar_bin, "-C", str(src_dir.parent), "-czf", str(archive), f"{src_dir.name}/."],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=env,
                timeout=300,
                check=False,
            )
            if res.returncode == 0 and archive.is_file():
                return True
        except (OSError, subprocess.TimeoutExpired):
            pass
    try:
        with tarfile.open(archive, "w:gz", compresslevel=1) as tf:
            tf.add(src_dir.resolve(), arcname=src_dir.name)
        return archive.is_file()
    except OSError:
        return False


def _untar_into(archive: Path, parent_dir: Path) -> bool:
    try:
        parent_dir.mkdir(parents=True, exist_ok=True)
        base = parent_dir.resolve()
        tar_bin = shutil.which("tar")
        if tar_bin:
            listing = subprocess.run(
                [tar_bin, "-tzf", str(archive)],
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            if listing.returncode == 0:
                safe = True
                for line in listing.stdout.splitlines():
                    if not line:
                        continue
                    target = (parent_dir / line).resolve()
                    if not target.is_relative_to(base):
                        safe = False
                        break
                if not safe:
                    return False
                res = subprocess.run(
                    [tar_bin, "-C", str(parent_dir), "-xzf", str(archive)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=300,
                    check=False,
                )
                if res.returncode == 0:
                    return True
        with tarfile.open(archive, "r:gz") as tf:
            for member in tf.getmembers():
                target = (parent_dir / member.name).resolve()
                if not target.is_relative_to(base):
                    return False
            tf.extractall(parent_dir)
        return True
    except (OSError, tarfile.TarError, subprocess.TimeoutExpired):
        return False


def _pinned_lake_packages(lean_dir: Path) -> list[tuple[str, str, Path]]:
    """The name, revision and `.lake` directory of each package that the manifest pins."""
    manifest = lean_dir / "lake-manifest.json"
    if not manifest.is_file():
        return []
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    out: list[tuple[str, str, Path]] = []
    for pkg in data.get("packages") or []:
        name = str(pkg.get("name") or "").strip()
        rev = str(pkg.get("rev") or "").strip()
        if name and rev:
            out.append((name, rev, lean_dir / ".lake/packages" / name / (pkg.get("subDir") or "") / ".lake"))
    return out


def _sanitize_segment(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in value)


def _restore_build(cfg: CacheConfig, key: str, lake_dir: Path, timeout: int) -> bool:
    """Put a shared build in `lake_dir`, whole or not at all.

    A checkout can have a link at `build`, so the build goes where that points.
    An archive that holds no Lean build counts as absent.
    """
    lake_dir.mkdir(parents=True, exist_ok=True)
    target = (lake_dir / "build").resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".lean-restore-", dir=target.parent) as tmp:
        archive, unpacked = Path(tmp) / "build.tar.gz", Path(tmp) / "out"
        if not _s3_download(cfg, key, archive, timeout=timeout) or not _untar_into(archive, unpacked):
            return False
        build = unpacked / "build"
        if build.is_symlink() or not (build / "lib/lean").is_dir():
            _warn(key, f"the shared Lean build {key} holds no build, so it is not used")
            return False
        try:
            if target.is_dir() and any(target.iterdir()):
                shutil.copytree(build, target, symlinks=True, dirs_exist_ok=True)
            else:
                build.replace(target)
        except OSError:
            return False
    return True


def restore_lean_build(
    lean_dir: Path,
    lean_version: str,
    repo: str,
    exact_key: str | None = None,
) -> str | None:
    """Seed `.lake/build` (and pinned dependency builds) from S3 before `lake build`.

    Lake's own `.trace` hashes verify every `.olean` against current sources and
    imports, so restoring a warm snapshot is sound and gives incremental builds
    in cold worktrees and fresh CI runners.
    """
    cfg = cache_config()
    if cfg is None:
        return None
    arch = _sanitize_segment(host_platform_id())
    ver = _sanitize_segment(lean_version)
    repo_seg = _sanitize_segment(repo)
    _seed_packages(lean_dir)

    # 1. Restore pinned dependency package builds (e.g., rtdb, logkeeper inside bijection).
    for pkg_name, rev, pkg_lake in _pinned_lake_packages(lean_dir):
        if not pkg_lake.parent.is_dir() or (pkg_lake / "build/lib/lean").is_dir():
            continue
        pkg_key = f"lean-v1/pkg/{arch}/{ver}/{_sanitize_segment(pkg_name)}-{rev}.tar.gz"
        _restore_build(cfg, pkg_key, pkg_lake, timeout=180)

    # 2. Restore local `.lake/build` if not already populated on disk.
    local_build = lean_dir / ".lake" / "build"
    if (local_build / "lib" / "lean").is_dir():
        return None
    # Lake shares the builds of this machine's checkouts by itself, which is newer and costs no download.
    shared = _lake_cache(lean_dir) / "outputs"
    if exact_key is None and shared.is_dir() and repo.lower() in (package.name.lower() for package in shared.iterdir()):
        return "lake-cache"

    candidates: list[tuple[str, str]] = []
    if exact_key:
        candidates.append(("exact", f"lean-v1/build/{arch}/{ver}/{repo_seg}/{exact_key}.tar.gz"))
    candidates.append(("warm", f"lean-v1/warm/{arch}/{ver}/{repo_seg}/main.tar.gz"))

    for kind, s3_key in candidates:
        if _restore_build(cfg, s3_key, lean_dir / ".lake", timeout=240):
            return kind
    return None


def store_lean_build(
    lean_dir: Path,
    lean_version: str,
    repo: str,
    exact_key: str | None = None,
    *,
    update_warm: bool = True,
) -> bool:
    """Upload `.lake/build` (and pinned dependency builds) to S3 in READ_WRITE mode."""
    cfg = cache_config()
    if cfg is None or not cfg.read_write:
        return False
    arch = _sanitize_segment(host_platform_id())
    ver = _sanitize_segment(lean_version)
    repo_seg = _sanitize_segment(repo)

    # 1. Upload pinned dependency builds once per (arch, lean_version, pkg, rev).
    for pkg_name, rev, pkg_lake in _pinned_lake_packages(lean_dir):
        pkg_build = pkg_lake / "build"
        if not (pkg_build / "lib" / "lean").is_dir():
            continue
        pkg_key = f"lean-v1/pkg/{arch}/{ver}/{_sanitize_segment(pkg_name)}-{rev}.tar.gz"
        if _s3_exists(cfg, pkg_key):
            continue
        with tempfile.TemporaryDirectory(prefix="lean-pkg-store-") as tmp:
            archive = Path(tmp) / "pkg.tar.gz"
            if _tar_dir(pkg_build, archive):
                _s3_upload(cfg, archive, pkg_key, timeout=180)

    # 2. Upload `.lake/build` to exact key and warm snapshot.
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
        if update_warm:
            warm_s3 = f"lean-v1/warm/{arch}/{ver}/{repo_seg}/main.tar.gz"
            uploaded = _s3_upload(cfg, archive, warm_s3, timeout=240) or uploaded
    return uploaded


def clone_tree(source: Path, target: Path) -> bool:
    """Copy a directory, sharing its blocks where the file system can."""
    if not source.is_dir() or target.exists():
        return False
    source = source.resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    flags = ["-cR"] if sys.platform == "darwin" else ["-R", "--reflink=auto"]
    if subprocess.run(["cp", *flags, str(source), str(target)], capture_output=True, check=False).returncode == 0:
        return True
    shutil.rmtree(target, ignore_errors=True)
    return False


def _lake_cache(lean_dir: Path) -> Path:
    """Where Lake keeps the artifacts of a toolchain for every checkout (`enableArtifactCache` in the lakefile)."""
    toolchain = _read_lean_version(lean_dir).replace("/", "--").replace(":", "---")
    return Path(os.environ.get("ELAN_HOME") or Path.home() / ".elan") / "toolchains" / toolchain / "lake/cache"


def _seed_packages(lean_dir: Path) -> None:
    """Give a new checkout its Lake packages: those of a sibling with the same pins, else a clone by Lake.

    Mathlib alone is gigabytes of clone and build. Lake checks the revisions
    that it finds, so a copy is as good as a clone of its own.
    """
    packages = lean_dir / ".lake/packages"
    manifest = lean_dir / "lake-manifest.json"
    if packages.exists() or not manifest.is_file():
        return
    pins = manifest.read_bytes()
    git = ["git", "-C", str(lean_dir)]
    prefix = subprocess.run([*git, "rev-parse", "--show-prefix"], capture_output=True, text=True, check=False).stdout.strip()
    trees = subprocess.run([*git, "worktree", "list", "--porcelain"], capture_output=True, text=True, check=False).stdout
    for line in trees.splitlines():
        sibling = Path(line.removeprefix("worktree ")) / prefix
        try:
            same = line.startswith("worktree ") and (sibling / "lake-manifest.json").read_bytes() == pins
        except OSError:
            continue
        if same and clone_tree(sibling / ".lake/packages", packages):
            print(f"[proof-cache] Lake packages from {sibling}", flush=True)
            return
    lake = Path(os.environ.get("ELAN_HOME") or Path.home() / ".elan") / "bin/lake"
    subprocess.run([str(lake), "resolve-deps"], cwd=lean_dir, check=False)


def seed_lean_build(lean_dir: Path, repo: str) -> str | None:
    """Give a package without a Lean build its packages and the shared build of `repo`."""
    kind = restore_lean_build(lean_dir, _read_lean_version(lean_dir), repo)
    if kind is not None:
        print(f"[proof-cache] lean-restore ({repo}): {kind}", flush=True)
    return kind


WARM_BUILD_LASTS = 20 * 3600
UNUSED_ARTIFACT_LASTS = 14 * 24 * 3600


def _refresh_warm_build(lean_dir: Path, repo: str) -> None:
    """Share this build when it is complete and the shared one is a day old. The caller does not wait."""
    cfg = cache_config()
    if cfg is None or not cfg.read_write or not cfg.bucket:
        return
    built = sum(1 for _ in (lean_dir / ".lake/build/lib/lean").rglob("*.olean"))
    if built < 0.9 * sum(1 for source in lean_dir.rglob("*.lean") if ".lake" not in source.parts):
        return
    version = _read_lean_version(lean_dir)
    key = "/".join(["lean-v1/warm", _sanitize_segment(host_platform_id()), _sanitize_segment(version),
                    _sanitize_segment(repo), "main.tar.gz"])
    present = _ask(cfg, "HEAD", key, 30)
    if present is not None and int(present.headers["content-length"]) > 1 << 20:
        if time.time() - parsedate_to_datetime(present.headers["last-modified"]).timestamp() < WARM_BUILD_LASTS:
            return
    command = [sys.executable, str(Path(__file__).resolve()), "lean-store", "--lean-dir", str(lean_dir), "--repo", repo]
    if os.environ.get("CI"):
        subprocess.run(command, check=False)
    else:
        subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         start_new_session=True)


def _trim_lake_cache(lean_dir: Path) -> None:
    """Once a day, remove the artifacts that no checkout links to and nothing touched for two weeks."""
    cache = _lake_cache(lean_dir)
    stamp, now = cache / "trimmed", time.time()
    try:
        if not cache.is_dir() or (stamp.exists() and now - stamp.stat().st_mtime < 24 * 3600):
            return
        stamp.touch()
        for artifact in os.scandir(cache / "artifacts"):
            held = artifact.stat(follow_symlinks=False)
            # A link that goes away changes st_ctime, so the two weeks start there.
            if held.st_nlink == 1 and now - held.st_ctime > UNUSED_ARTIFACT_LASTS:
                os.unlink(artifact.path)
    except OSError:
        return


@contextmanager
def cached_lean_build(lean_dir: Path, repo: str) -> Iterator[None]:
    """Seed a Lean build before it starts, and share it afterwards.

    Lake decides from its own traces what is still current, so an old snapshot
    costs time and never a wrong answer.
    """
    seed_lean_build(lean_dir, repo)
    yield
    _refresh_warm_build(lean_dir, repo)
    _trim_lake_cache(lean_dir)


_LEAN_IMPORT_RE = re.compile(r"^\s*(?:(?:public|private|meta)\s+)*import\s+(?:all\s+)?(\S+)", re.MULTILINE)
_LEAN_INCLUDE_RE = re.compile(r'\binclude_str\s+"([^"]+)"')


def lean_reads(lean_dir: Path, source: Path, text: str) -> set[Path]:
    """Where one Lean source's imports and included text would be in this package.

    A path need not exist. An import may belong to a pinned package, or name a
    file that a change deleted.
    """
    imported = (lean_dir.joinpath(*match[1].split(".")).with_suffix(".lean") for match in _LEAN_IMPORT_RE.finditer(text))
    included = ((source.parent / match[1]).resolve() for match in _LEAN_INCLUDE_RE.finditer(text))
    return {*imported, *included}


def lean_closure(lean_dir: Path, texts: dict[Path, str]) -> set[Path]:
    """Every file of this package that the given Lean sources reach."""
    pending = [path for source, text in texts.items() for path in lean_reads(lean_dir, source, text)]
    seen: set[Path] = set()
    while pending:
        path = pending.pop()
        if path in seen or not path.is_file():
            continue
        seen.add(path)
        if path.suffix == ".lean":
            pending.extend(lean_reads(lean_dir, path, path.read_text(encoding="utf-8")))
    return seen


def affected_lean_sources(lean_dir: Path, sources: list[Path], changed: set[Path]) -> list[Path]:
    """The sources that are changed or that reach a changed file, in the given order."""
    readers: dict[Path, set[Path]] = {}
    for source in sources:
        for path in lean_reads(lean_dir, source, source.read_text(encoding="utf-8")):
            readers.setdefault(path, set()).add(source)
    pending = list(changed)
    affected: set[Path] = set()
    while pending:
        path = pending.pop()
        if path not in affected:
            affected.add(path)
            pending.extend(readers.get(path, ()))
    return [source for source in sources if source in affected]


LEAN_PINS = ("lean-toolchain", "lakefile.lean", "lakefile.toml", "lake-manifest.json")
LEAN_MODULES = "lean-v1/modules"


def lean_digests(lean_dir: Path, modules: Iterable[str]) -> dict[str, str]:
    """For each module of this package that `modules` reach, one digest of all that its build reads.

    The pins stand for the toolchain, the options and the pinned packages. No
    platform is in a digest: what Lean accepts does not depend on it.
    """
    lean_dir = lean_dir.resolve()
    contents: dict[Path, str] = {}
    reads: dict[Path, set[Path]] = {}
    pending = [lean_dir.joinpath(*name.split(".")).with_suffix(".lean") for name in modules]
    while pending:
        path = pending.pop()
        if path in reads or not path.is_file():
            continue
        data = path.read_bytes()
        contents[path] = hashlib.sha256(data).hexdigest()
        reads[path] = lean_reads(lean_dir, path, data.decode("utf-8")) if path.suffix == ".lean" else set()
        pending.extend(reads[path])
    pins = {name: hashlib.sha256((lean_dir / name).read_bytes()).hexdigest()
            for name in LEAN_PINS if (lean_dir / name).is_file()}
    digests = {}
    for source in reads:
        if source.suffix != ".lean" or not source.is_relative_to(lean_dir):
            continue
        closure: set[Path] = set()
        pending = [source]
        while pending:
            path = pending.pop()
            if path in reads and path not in closure:
                closure.add(path)
                pending.extend(reads[path])
        digests[".".join(source.relative_to(lean_dir).with_suffix("").parts)] = compute_key(LEAN_MODULES, {
            "pins": pins,
            "sources": {os.path.relpath(path, lean_dir): contents[path] for path in closure},
        })
    return digests


def record_lean_pass(lean_dir: Path, repo: str, modules: Iterable[str]) -> bool:
    """Record that Lake built `modules`, and so every module of the package that they reach.

    Call it only after that build succeeded on the sources that are on disk now.
    """
    digests = lean_digests(lean_dir, modules)
    if not digests:
        return False
    return put_cached_result(LEAN_MODULES, repo, compute_key(LEAN_MODULES, digests), {
        "status": "PASS",
        "modules": digests,
    })


def build_lean_modules(lean_dir: Path, repo: str, lake: str, patterns: list[str]) -> int:
    """Build the named modules, `NAME.+` for a module and all below it, and record the pass."""
    if os.environ.get("BIJECTION_LOCAL_EXECUTION") != "owner-authorized":
        print("a Lean build requires BIJECTION_LOCAL_EXECUTION=owner-authorized", file=sys.stderr)
        return 2
    sources: list[Path] = []
    for pattern in patterns:
        base = lean_dir.joinpath(*pattern.removesuffix(".+").split("."))
        module = base.with_suffix(".lean")
        below = sorted(base.rglob("*.lean")) if pattern.endswith(".+") else []
        if not module.is_file() and not below:
            print(f"no Lean module {pattern} in {lean_dir}", file=sys.stderr)
            return 2
        sources.extend([module, *below] if module.is_file() else below)
    modules = [".".join(source.relative_to(lean_dir).with_suffix("").parts) for source in sources]
    try:
        # A build that fails shares nothing, because the exception skips it.
        with cached_lean_build(lean_dir, repo):
            # `+` names a module, so that a library of the same name is not meant.
            subprocess.run([lake, "build", *(f"+{name}" for name in modules)], cwd=lean_dir, check=True)
    except subprocess.CalledProcessError as error:
        return error.returncode
    record_lean_pass(lean_dir, repo, modules)
    return 0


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
    build = sub.add_parser("lean-build", help="build Lean modules and record the pass")
    build.add_argument("--lean-dir", type=Path, required=True)
    build.add_argument("--repo", required=True)
    build.add_argument("--lake", default=str(Path.home() / ".elan/bin/lake"))
    build.add_argument("modules", nargs="+", metavar="MODULE")
    args = parser.parse_args(argv)
    lean_dir = args.lean_dir.resolve()
    if args.cmd == "lean-build":
        return build_lean_modules(lean_dir, args.repo, args.lake, args.modules)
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
