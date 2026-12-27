#!/usr/bin/env python3
"""Content-addressed AWS S3 cache for Lean 4, Verus, TLA+ and Link proof runs.

Reuses the shared sccache S3 bucket (`BIJECTION_PROOF_CACHE_BUCKET` or
`SCCACHE_BUCKET`, else `DEFAULT_BUCKET`) under dedicated prefixes (`lean-v1/`,
`verus-v1/`, `tla-v1/`, `link-v1/`). All operations are fail-open: missing credentials, offline runs,
or S3 errors fall back to running the prover directly.

JSON results also have a local disk tier, so a repeated run asks S3 nothing. A
`CaseRecord` holds every passing case of one proof unit in one object: a unit
with hundreds of controls costs one request, and an edited control misses alone.
`BIJECTION_PROOF_CACHE_LOCAL_ONLY=1` leaves S3 out.

Lean builds are not here but in Lake's own artifact cache, which every checkout
of a machine shares. The service com.bijection.turbocache gives them to the other
machines, and this file only tells Lake what the service has.

`mirror_records` and `recorded` let a reader find the passes of every machine
without the key, which can name a platform or a tool that this one lacks.

This file is the same in RTDB and Logkeeper. Change both.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
import configparser
from contextlib import contextmanager
from dataclasses import dataclass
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
import tempfile
from threading import Lock, local
import time
from typing import Any
import urllib.parse
import urllib.request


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
             dest: Path | None = None) -> int:
    """Send one request on this thread's open connection and return the status."""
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
            # An answer with `Connection: close` leaves no socket behind.
            if connection.sock is None:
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
            return response.status
        except (OSError, http.client.HTTPException):
            if connection is not None:
                connection.close()
            _CONNECTIONS.open = None
            # S3 closes a connection that was idle. Anything else is an answer.
            if attempt or not reused:
                raise
    raise AssertionError("unreachable")


def _ask(cfg: CacheConfig, method: str, key: str, timeout: int, **files: Path) -> int | None:
    """The status of a request, or None when S3 gave none. Three failures in a row end the asking for a minute."""
    global _FAILURES, _ASK_AGAIN
    if not cfg.bucket or time.monotonic() < _ASK_AGAIN:
        return None
    try:
        status = _request(cfg, method, key, timeout, **files)
    except (OSError, ValueError, KeyError, http.client.HTTPException, subprocess.SubprocessError) as error:
        _warn(method, f"S3 did not take a {method}, so this machine shares less: {error or type(error).__name__}")
        with _S3_STATE_LOCK:
            _FAILURES += 1
            if _FAILURES >= 3:
                _FAILURES, _ASK_AGAIN = 0, time.monotonic() + 60
        return None
    _FAILURES = 0
    return status


def _s3_download(cfg: CacheConfig, key: str, dest: Path, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> bool:
    dest.parent.mkdir(parents=True, exist_ok=True)
    return _ask(cfg, "GET", key, timeout, dest=dest) == 200


def _s3_upload(cfg: CacheConfig, src: Path, key: str, timeout: int = DEFAULT_TIMEOUT_SECONDS) -> bool:
    return cfg.read_write and src.is_file() and _ask(cfg, "PUT", key, timeout, source=src) == 200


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


LEAN_SERVICE = "http://127.0.0.1:4227/lean-v2"
# The program that serves it to CI. A development Mac has it from the cache setup tool in Bijection.
LEAN_SERVICE_LINUX = "/".join(("tools", "turbocache-5", "turbocache-linux-amd64"))
LEAN_SERVICE_LINUX_SHA256 = "c04f34585508094df1976c53484760e0d4789ae516a05da0d4066a98d364a906"
LAKE_CONFIG = f"""\
[[cache.service]]
name = "bijection"
kind = "s3"
artifactEndpoint = "{LEAN_SERVICE}/artifacts"
revisionEndpoint = "{LEAN_SERVICE}/index"
"""
LEAN_KEPT_DAYS = 7


def _run_lake(lean_dir: Path, *args: str, timeout: int = 900) -> subprocess.CompletedProcess[str]:
    """Run Lake for the cache. A failure costs work and never the answer of a build."""
    lake = shutil.which("lake") or str(Path.home() / ".elan/bin/lake")
    # The service signs the requests to S3. Lake only wants some key.
    env = {**os.environ, "LAKE_CACHE_KEY": "local:local"}
    env.pop("LEAN_PATH", None)
    try:
        return subprocess.run(
            [lake, *args], cwd=lean_dir, env=env, capture_output=True, text=True, timeout=timeout, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return subprocess.CompletedProcess(args, 1, "", str(error))


def _lean_service_mode() -> str:
    """READ_WRITE or READ_ONLY from the service of this machine, and "" from none."""
    try:
        with urllib.request.urlopen(f"{LEAN_SERVICE}/status", timeout=3) as answer:
            return answer.read().decode().strip()
    except OSError:
        return ""


def shared_tool(key: str, sha256: str) -> Path | None:
    """A program that the bucket keeps for every machine, or None. The digest decides what it is."""
    path = local_tier().with_name("tools") / sha256 / key.rsplit("/", 1)[-1]
    if path.is_file():
        return path
    cfg = cache_config()
    if cfg is None or not cfg.bucket:
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        fetched = Path(tmp) / "tool"
        if not _s3_download(cfg, key, fetched):
            return None
        if hashlib.sha256(fetched.read_bytes()).hexdigest() != sha256:
            _warn(key, f"{key} has another digest than the one that is pinned")
            return None
        os.replace(fetched, path)
    return path


def find_java(override: str | None = None) -> Path | None:
    """A Java that runs. The `java` of macOS is a stub that fails when none is installed for it."""
    candidates = [Path(override)] if override else []
    if home := os.environ.get("JAVA_HOME"):
        candidates.append(Path(home) / "bin/java")
    mise = Path.home() / ".local/share/mise/installs/java"
    candidates += [mise / name / "bin/java" for name in ("temurin-21", "temurin-21.0", "temurin-latest")]
    candidates += sorted(mise.glob("*/bin/java"), reverse=True)
    if found := shutil.which("java"):
        candidates.append(Path(found))
    for java in candidates:
        try:
            if java.is_file() and subprocess.run([java, "-version"], capture_output=True, timeout=10).returncode == 0:
                return java.resolve()
        except (OSError, subprocess.TimeoutExpired):
            pass
    return None


def _start_ci_service(cfg: CacheConfig) -> None:
    """Start the service on a CI runner, which has the credentials of its job."""
    program = shared_tool(LEAN_SERVICE_LINUX, LEAN_SERVICE_LINUX_SHA256)
    if program is None:
        return
    program.chmod(0o755)
    subprocess.Popen([program], start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env={
        **os.environ, "TURBOCACHE_BUCKET": cfg.bucket, "TURBOCACHE_REGION": cfg.region,
        "TURBOCACHE_RW_MODE": "READ_WRITE" if cfg.read_write else "READ_ONLY",
    })
    config = Path.home() / ".lake/config.toml"
    if not config.exists():
        config.parent.mkdir(exist_ok=True)
        config.write_text(LAKE_CONFIG, encoding="utf-8")
    for _ in range(20):
        if _lean_service_mode():
            return
        time.sleep(0.25)


def _lean_mode() -> str:
    """How this run uses the shared Lean builds: READ_WRITE, READ_ONLY or "" for not at all."""
    cfg = cache_config()
    if cfg is None or not cfg.bucket:
        return ""
    if not _lean_service_mode() and os.environ.get("CI") and host_platform_id() == "linux-x86_64":
        _start_ci_service(cfg)
    mode = _lean_service_mode()
    if not mode:
        _warn("lean", "nothing serves Lean builds on port 4227, so they stay on this machine: "
              "run the cache setup tool on Bijection’s main branch")
    return mode if cfg.read_write else mode and "READ_ONLY"


def _lean_scope(lean_dir: Path, package: str) -> str:
    """Oleans depend on the platform and the toolchain, and Lake's digests are short."""
    return "/".join(re.sub(r"[^A-Za-z0-9._-]", "_", part) for part in (host_platform_id(), _read_lean_version(lean_dir), package))


def _pinned_lake_packages(lean_dir: Path) -> list[tuple[str, str]]:
    manifest = _read_json(lean_dir / "lake-manifest.json") or {}
    return [(str(package["name"]), str(package["rev"])) for package in manifest.get("packages") or []
            if package.get("name") and package.get("rev")]


def _unused_since(path: Path, days: int) -> bool:
    try:
        return time.time() - path.lstat().st_mtime > days * 86400
    except OSError:
        return False


def seed_lean_packages(lean_dir: Path) -> bool:
    """Give a checkout its pinned packages. True when it had none of them, or others.

    A machine keeps one source tree of each revision. A checkout gets a copy
    that shares its blocks, where Lake would fetch it again from GitHub.
    """
    pinned = _pinned_lake_packages(lean_dir)
    pins = compute_key("lean-packages", {"packages": pinned})
    stamp = lean_dir / ".lake/cached-pins"
    if not pinned or (stamp.is_file() and stamp.read_text(encoding="utf-8") == pins):
        return False
    kept = local_tier().with_name("lean-packages")
    packages = lean_dir / ".lake/packages"
    for name, rev in pinned:
        if clone_tree(kept / f"{name}-{rev}", packages / name):
            os.utime(kept / f"{name}-{rev}")
    # Lake checks each revision, and fetches what is missing.
    if _run_lake(lean_dir, "env", "true").returncode != 0:
        return True
    for name, rev in pinned:
        target, copy = kept / f"{name}-{rev}", kept / f".{name}-{rev}.{os.getpid()}"
        if target.exists() or not clone_tree(packages / name, copy):
            continue
        # The builds of a package are in Lake's cache, so only its sources are kept.
        for build in [copy / ".lake", *copy.glob("*/*/.lake")]:
            shutil.rmtree(build, ignore_errors=True)
        try:
            copy.rename(target)
        except OSError:
            shutil.rmtree(copy, ignore_errors=True)
    for old in kept.glob("*") if kept.is_dir() else ():
        if _unused_since(old, 14):
            shutil.rmtree(old, ignore_errors=True)
    stamp.write_text(pins, encoding="utf-8")
    return True


def restore_lean_build(lean_dir: Path, repo: str) -> bool:
    """Tell Lake which module builds the shared cache has. It fetches one when a build needs it.

    Lake names a build by the digest of its inputs, so an entry is never out of
    date. True when the checkout had other packages before, or none.
    """
    if cache_config() is None:
        return False
    new_packages = seed_lean_packages(lean_dir)
    if _lean_mode():
        names = [(repo, ())]
        if new_packages:
            names += [(name, (f"--package={name}",)) for name, _ in _pinned_lake_packages(lean_dir)]
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda entry: _run_lake(
                lean_dir, "cache", "get", *entry[1], "--service=bijection", f"--scope={_lean_scope(lean_dir, entry[0])}",
                "--mappings-only", "--force-download", "--max-revs=1",
            ), names))
    return new_packages


def store_lean_build(lean_dir: Path, repo: str, targets: Iterable[str] = (), *, packages: bool = True) -> bool:
    """Share the builds of `targets`, by default the default ones, and of the packages below them.

    Call it after that build: Lake only lists here what it has. It lists the
    builds that passed when others fail, and compiles the failing ones again to
    do so, which leaving out the targets without a build avoids.
    """
    def failed(name: str) -> bool:
        module = Path(*name.removeprefix("+").split(".")).with_suffix(".lean")
        return (lean_dir / module).is_file() and not (lean_dir / ".lake/build/lib/lean" / module.with_suffix(".olean")).is_file()

    named = list(targets)
    targets = [name for name in named if not failed(name)]
    if named and not targets:
        return False
    _trim_lake_cache(lean_dir)
    if _lean_mode() != "READ_WRITE":
        return False
    names: list[tuple[str, tuple[str, ...]]] = [(repo, ())]
    if packages:
        names += [(name, (f"--package={name}",)) for name, _ in _pinned_lake_packages(lean_dir)]
    stored = False
    with tempfile.TemporaryDirectory(prefix="lean-store-") as tmp:
        built = Path(tmp) / "built.jsonl"
        for name, package in names:
            scope = _lean_scope(lean_dir, name)
            built.unlink(missing_ok=True)
            _run_lake(lean_dir, "build", *targets, "-o", str(built), *package)
            if not built.is_file():
                return stored
            version, *lines = built.read_text(encoding="utf-8").splitlines()
            try:
                with urllib.request.urlopen(f"{LEAN_SERVICE}/index/{scope}/all.jsonl", timeout=60) as answer:
                    shared = set(answer.read().decode().splitlines())
            except OSError:
                shared = set()
            new = [line for line in lines if line not in shared]
            if not new:
                continue
            built.write_text("\n".join([version, *new, ""]), encoding="utf-8")
            result = _run_lake(lean_dir, "cache", "put", str(built), *package, "--service=bijection", f"--scope={scope}")
            if result.returncode != 0:
                _warn("lean-store", f"Lean builds stay on this machine: {result.stderr.strip()[-300:]}")
                return stored
            print(f"[proof-cache] lean-store ({name}): {len(new)} module builds", flush=True)
            stored = True
    return stored


def _trim_lake_cache(lean_dir: Path) -> None:
    """Once a day, remove the builds that no checkout holds and that are a week old."""
    directory = _run_lake(lean_dir, "env", "printenv", "LAKE_CACHE_DIR", timeout=60).stdout.strip()
    if not directory:
        return
    stamp = Path(directory) / "trimmed"
    if stamp.exists() and not _unused_since(stamp, 1):
        return
    try:
        stamp.touch()
        for artifact in os.scandir(Path(directory) / "artifacts"):
            # A checkout holds an olean by a link to the same file.
            if artifact.stat().st_nlink == 1 and _unused_since(Path(artifact.path), LEAN_KEPT_DAYS):
                os.unlink(artifact.path)
    except OSError:
        return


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


@contextmanager
def cached_lean_build(lean_dir: Path, repo: str, targets: Iterable[str] = ()) -> Iterator[None]:
    """Use the shared Lean builds in a build of `targets`, and share what it adds.

    A module that fails keeps no other module from being shared.
    """
    new_packages = restore_lean_build(lean_dir, repo)
    try:
        yield
    finally:
        store_lean_build(lean_dir, repo, targets, packages=new_packages)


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
    if os.environ.get("RTDB_LOCAL_EXECUTION") != "owner-authorized":
        print("a Lean build requires RTDB_LOCAL_EXECUTION=owner-authorized", file=sys.stderr)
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
        # `+` names a module, so that a library of the same name is not meant.
        targets = [f"+{name}" for name in modules]
        with cached_lean_build(lean_dir, repo, targets):
            subprocess.run([lake, "build", *targets], cwd=lean_dir, check=True)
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
    build = sub.add_parser("lean-build", help="build Lean modules and record the pass")
    build.add_argument("--lean-dir", type=Path, required=True)
    build.add_argument("--repo", required=True)
    build.add_argument("--lake", default=str(Path.home() / ".elan/bin/lake"))
    build.add_argument("modules", nargs="+", metavar="MODULE")
    args = parser.parse_args(argv)
    lean_dir = args.lean_dir.resolve()
    if args.cmd == "lean-build":
        return build_lean_modules(lean_dir, args.repo, args.lake, args.modules)
    if args.cmd == "lean-restore":
        restore_lean_build(lean_dir, args.repo)
    else:
        store_lean_build(lean_dir, args.repo)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
