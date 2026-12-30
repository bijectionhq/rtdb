"""The workspace that Cargo Verus checks: a copy of the product's, in which the crates also depend on `vstd`.

No manifest and no lock file of the product names Verus. Cargo reads the manifest of every dependency that a lock file
holds, also of an optional one whose feature is off. So one such entry makes each clean machine clone the Verus
repository for an ordinary build.

The copy lies under `target/`, where the product's `.cargo/config.toml` still applies, and keeps its own lock file and
build folder. A file is written only when its content changed, so Cargo builds no more again than it must. The copy's
lock file is the product's plus Verus: the run stops if anything else in it moved.

A crate that the product takes from Git may opt in as well. Cargo Verus then compiles it under the ghost cfg, and Cargo gives
it no `vstd`. So the checkout that Cargo made of it is copied beside the workspace in the same way, and the workspace takes
every crate of that repository from there. Its lock file names them without a source, and that alone may differ.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib

GIT = "https://github.com/verus-lang/verus.git"
REVISION = "9da409bde488f7e8c74c66116249d817629f96fa"  # the release of Verus that the areas use
# What Verus needs from crates.io and the product may lack.
BROUGHT = {("convert_case", "0.4.0")}
PLACE = "target/verus-workspace"
UPSTREAM = "target/verus-upstream"  # not below PLACE, where its crates would be members of that workspace
SYNC_STATE = ".verus-sync-state.json"
VERUS = re.compile(r'verus-lang/verus|^\s*vstd\s*[.=]|^name = "(?:vstd|verus_\w+)"', re.M)
OFFLINE_MISS_MARKERS = (
    "no matching package",
    "with --offline",
    "because --offline",
    "in offline mode",
    "offline mode",
    "without network",
    "network access",
    "not cached",
    "failed to load source",
    "failed to get `",
    "cannot fetch",
    "attempting to make an http request",
)
_FICLONE = 0x40049409
_CLONEFILE = None
if sys.platform == "darwin":
    try:
        _libc = ctypes.CDLL(None)
        if hasattr(_libc, "clonefile"):
            _CLONEFILE = _libc.clonefile
            _CLONEFILE.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
            _CLONEFILE.restype = ctypes.c_int
    except OSError:
        _CLONEFILE = None


def cargo_home(env: dict[str, str] | None = None) -> Path:
    source = os.environ if env is None else env
    if configured := source.get("CARGO_HOME"):
        return Path(configured)
    if home := source.get("HOME"):
        return Path(home) / ".cargo"
    return Path.home() / ".cargo"


def vstd_cached(env: dict[str, str] | None = None) -> bool:
    """Whether `$CARGO_HOME` already holds the pinned `vstd` checkout and crates registry cache."""
    home = cargo_home(env)
    registry = home / "registry"
    if not any((registry / part).is_dir() for part in ("cache", "index", "src")):
        return False
    checkouts = home / "git" / "checkouts"
    if not checkouts.is_dir():
        return False
    for repo in checkouts.glob("verus-*"):
        if not repo.is_dir():
            continue
        try:
            for entry in repo.iterdir():
                if entry.is_dir() and len(entry.name) >= 7 and REVISION.startswith(entry.name):
                    return True
        except OSError:
            continue
    return False


def offline_enabled(env: dict[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    if source.get("BIJECTION_VERUS_ONLINE") == "1":
        return False
    return vstd_cached(source)


def with_offline(command: list[str]) -> list[str]:
    if "--offline" in command:
        return list(command)
    updated = list(command)
    if "--locked" in updated:
        updated.insert(updated.index("--locked") + 1, "--offline")
    elif "--" in updated:
        updated.insert(updated.index("--"), "--offline")
    else:
        updated.append("--offline")
    return updated


def is_offline_cache_miss(output: str) -> bool:
    lowered = output.lower()
    return any(marker in lowered for marker in OFFLINE_MISS_MARKERS)


def run_cargo(command: list[str], *, cwd: Path, env: dict[str, str] | None = None,
              offline: bool | None = None, **kwargs):
    """Run a Cargo command with `--offline` by default when cached, falling back online once on cache miss."""
    use_offline = offline_enabled(env) if offline is None else offline
    run_kwargs = dict(kwargs)
    if env is not None:
        run_kwargs["env"] = env
    if not use_offline:
        return subprocess.run(command, cwd=cwd, **run_kwargs)
    offline_cmd = with_offline(command)
    offline_kwargs = dict(run_kwargs)
    injected_stderr = False
    if "stderr" not in offline_kwargs and not offline_kwargs.get("capture_output"):
        offline_kwargs["stderr"] = subprocess.PIPE
        offline_kwargs.setdefault("text", True)
        injected_stderr = True
    try:
        result = subprocess.run(offline_cmd, cwd=cwd, **offline_kwargs)
    except subprocess.CalledProcessError as error:
        diagnostic = (error.stderr or "") + (error.stdout or "")
        if isinstance(diagnostic, bytes):
            diagnostic = diagnostic.decode("utf-8", errors="replace")
        if is_offline_cache_miss(diagnostic):
            return subprocess.run(command, cwd=cwd, **run_kwargs)
        if injected_stderr and error.stderr:
            sys.stderr.write(error.stderr if isinstance(error.stderr, str) else error.stderr.decode("utf-8", errors="replace"))
        raise
    if isinstance(result, subprocess.CompletedProcess) and result.returncode != 0:
        diagnostic = (result.stderr or "") + (result.stdout or "")
        if isinstance(diagnostic, bytes):
            diagnostic = diagnostic.decode("utf-8", errors="replace")
        if is_offline_cache_miss(diagnostic):
            return subprocess.run(command, cwd=cwd, **run_kwargs)
        if injected_stderr and result.stderr:
            sys.stderr.write(result.stderr if isinstance(result.stderr, str) else result.stderr.decode("utf-8", errors="replace"))
    return result


def copy_file_cow(source: Path, target: Path) -> None:
    """Copy a file using CoW reflink when available (`clonefile` / `FICLONE`), falling back to `shutil.copy2`."""
    if _CLONEFILE is not None:
        try:
            if _CLONEFILE(os.fsencode(source), os.fsencode(target), 0) == 0:
                return
        except OSError:
            pass
    elif sys.platform.startswith("linux"):
        try:
            with source.open("rb") as src_fd, target.open("wb") as dst_fd:
                fcntl.ioctl(dst_fd.fileno(), _FICLONE, src_fd.fileno())
            shutil.copystat(source, target)
            return
        except OSError:
            target.unlink(missing_ok=True)
    shutil.copy2(source, target)


def listed(root: Path) -> list[str]:
    """The files of the checkout, new ones included and ignored ones left out."""
    names = subprocess.check_output(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=root)
    return [name for name in names.decode().split("\0") if name]


def product_names_verus(root: Path, files: list[str] | None = None) -> list[tuple[str, int]]:
    """Each manifest and lock file of the product that names Verus, with the first line that does."""
    found = []
    for file in listed(root) if files is None else files:
        if file.rpartition("/")[2] in ("Cargo.toml", "Cargo.lock") and (root / file).is_file():
            text = (root / file).read_text()
            if match := VERUS.search(text):
                found.append((file, text.count("\n", 0, match.end()) + 1))
    return found


def keep_dev_deps(env: dict[str, str] | None = None) -> bool:
    """True when `BIJECTION_VERUS_KEEP_DEV_DEPS=1` opts out of stripping dev-only Cargo.toml sections."""
    active = os.environ if env is None else env
    return active.get("BIJECTION_VERUS_KEEP_DEV_DEPS") == "1"


def _scan_toml_line(line: str, multiline_delim: str | None, bracket_depth: int) -> tuple[str | None, int]:
    """Advance multi-line string and bracket/brace nesting state across one TOML line."""
    i = 0
    n = len(line)
    in_single = False
    in_double = False
    while i < n:
        ch = line[i]
        if multiline_delim is not None:
            if multiline_delim == '"""' and ch == "\\":
                i += 2
                continue
            if line.startswith(multiline_delim, i):
                quote = multiline_delim[0]
                end = i + 3
                while end < n and line[end] == quote:
                    end += 1
                multiline_delim = None
                i = end
                continue
            i += 1
            continue
        if in_double:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_double = False
            i += 1
            continue
        if in_single:
            if ch == "'":
                in_single = False
            i += 1
            continue
        if ch == "#":
            break
        if line.startswith('"""', i):
            multiline_delim = '"""'
            i += 3
            continue
        if line.startswith("'''", i):
            multiline_delim = "'''"
            i += 3
            continue
        if ch == '"':
            in_double = True
            i += 1
            continue
        if ch == "'":
            in_single = True
            i += 1
            continue
        if ch in "[{":
            bracket_depth += 1
        elif ch in "]}":
            bracket_depth = max(0, bracket_depth - 1)
        i += 1
    return multiline_delim, bracket_depth


def _parse_table_header(line: str) -> dict | None:
    """Parse a standalone TOML table or array-of-tables header line, returning None if it is not one."""
    if not line.lstrip().startswith("["):
        return None
    try:
        parsed = tomllib.loads(line)
    except tomllib.TOMLDecodeError:
        return None
    return parsed if isinstance(parsed, dict) and len(parsed) == 1 else None


def _is_dev_table_header(parsed: dict) -> bool:
    """True when a parsed TOML table header is a dev-only Cargo section never needed by `cargo verus focus`."""
    key, val = next(iter(parsed.items()))
    if key == "dev-dependencies" and isinstance(val, dict):
        return True
    if key == "target" and isinstance(val, dict) and len(val) == 1:
        cfg_val = next(iter(val.values()))
        if isinstance(cfg_val, dict) and len(cfg_val) == 1 and isinstance(cfg_val.get("dev-dependencies"), dict):
            return True
    if key in ("test", "bench", "example") and isinstance(val, list):
        return True
    return False


def strip_dev_sections(manifest: str) -> str:
    """Remove `[dev-dependencies]`, `[dev-dependencies.*]`, `[target.<cfg>.dev-dependencies*]`,
    `[[test]]`, `[[bench]]`, and `[[example]]` sections from a Cargo.toml string while preserving
    every other section byte-for-byte."""
    out: list[str] = []
    multiline_delim: str | None = None
    bracket_depth = 0
    skipping = False
    for line in manifest.splitlines(keepends=True):
        if multiline_delim is None and bracket_depth == 0:
            header = _parse_table_header(line)
            if header is not None:
                skipping = _is_dev_table_header(header)
                if not skipping:
                    out.append(line)
                continue
        multiline_delim, bracket_depth = _scan_toml_line(line, multiline_delim, bracket_depth)
        if not skipping:
            out.append(line)
    stripped = "".join(out)
    try:
        orig_doc = tomllib.loads(manifest)
        new_doc = tomllib.loads(stripped)
    except tomllib.TOMLDecodeError:
        return stripped
    dev_deps = set(orig_doc.get("dev-dependencies", ()))
    for cfg in orig_doc.get("target", {}).values():
        if isinstance(cfg, dict):
            dev_deps.update(cfg.get("dev-dependencies", ()))
    kept_deps = set(new_doc.get("dependencies", ())) | set(new_doc.get("build-dependencies", ()))
    for cfg in new_doc.get("target", {}).values():
        if isinstance(cfg, dict):
            kept_deps.update(cfg.get("dependencies", ()))
            kept_deps.update(cfg.get("build-dependencies", ()))
    removed = dev_deps - kept_deps
    if not removed or not new_doc.get("features"):
        return stripped
    bad_items = set()
    for items in new_doc["features"].values():
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, str):
                continue
            dep = item.removeprefix("dep:").split("/", 1)[0].removesuffix("?")
            if dep in removed:
                bad_items.add(item)
    if not bad_items:
        return stripped
    for item in sorted(bad_items, key=len, reverse=True):
        quoted = re.escape(f'"{item}"')
        stripped = re.sub(rf",\s*{quoted}", "", stripped)
        stripped = re.sub(rf"{quoted}\s*,\s*", "", stripped)
        stripped = re.sub(quoted, "", stripped)
    return stripped


def with_vstd(manifest: str) -> str:
    """The manifest of a crate that opts into Cargo Verus, with the dependency. Any other stays as it is."""
    if tomllib.loads(manifest).get("package", {}).get("metadata", {}).get("verus", {}).get("verify") is not True:
        return manifest
    line = f'vstd = {{ git = "{GIT}", rev = "{REVISION}" }}\n'
    amended, count = re.subn(r"^\[dependencies\][^\n]*\n", lambda head: head[0] + line, manifest, count=1, flags=re.M)
    return amended if count else f"{manifest}\n[dependencies]\n{line}"


def opted_from_git(metadata: dict) -> dict[str, dict[str, Path]]:
    """Each Git source of the product in which some crate opts into Cargo Verus, with the manifests of its crates."""
    found: dict[str, dict[str, Path]] = {}
    opted = set()
    for package in metadata["packages"]:
        source = package.get("source") or ""
        if not source.startswith("git+") or source.startswith(f"git+{GIT}"):
            continue
        found.setdefault(source, {})[package["name"]] = Path(package["manifest_path"])
        if ((package.get("metadata") or {}).get("verus") or {}).get("verify") is True:
            opted.add(source)
    return {source: found[source] for source in sorted(opted)}


def taken_from_git(root: Path, rust: str) -> dict[str, dict[str, Path]]:
    lock = root / "Cargo.lock"
    if not any(source.startswith("git+") for _, _, source, _ in packages(lock.read_text())):
        return {}
    answer = run_cargo(["cargo", f"+{rust}", "metadata", "--locked", "--format-version", "1"], cwd=root, check=True,
                       stdout=subprocess.PIPE, text=True)
    return opted_from_git(json.loads(answer.stdout))


def fill_upstream(root: Path, sources: dict[str, dict[str, Path]]) -> tuple[str, str]:
    """Copy the checkout of each source. Returns the lines by which the workspace takes its crates, and their identity."""
    by_url: dict[str, list[str]] = {}
    identity = hashlib.sha256()
    copied: list[tuple[str, Path, Path, dict[str, Path]]] = []
    canonical: dict[str, Path] = {}
    for source, crates in sources.items():
        checkout = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True,
                                                cwd=next(iter(crates.values())).parent).strip()).resolve()
        url, _, revision = source.removeprefix("git+").partition("#")
        url = url.partition("?")[0]
        place = root / UPSTREAM / f"{url.rpartition('/')[2].removesuffix('.git')}-{revision[:12]}"
        place.mkdir(parents=True, exist_ok=True)
        identity.update(source.encode() + b"\0" + fill(checkout, place).encode())
        copied.append((url, checkout, place, crates))
        for name, manifest in sorted(crates.items()):
            folder = place / manifest.resolve().parent.relative_to(checkout)
            is_vendor = "vendor" in folder.relative_to(place).parts
            if name not in canonical or (not is_vendor and "vendor" in canonical[name].parts):
                canonical[name] = folder
    prod_patches_all = tomllib.loads((root / "Cargo.toml").read_text()).get("patch", {})
    for url, checkout, place, crates in copied:
        prod_patches = prod_patches_all.get(url, {})
        upstream_manifest = place / "Cargo.toml"
        if upstream_manifest.is_file():
            utxt = upstream_manifest.read_text()
            changed = False
            for pname, pspec in prod_patches.items():
                if isinstance(pspec, dict) and "path" in pspec:
                    rel = Path(os.path.relpath(root / PLACE / pspec["path"], place)).as_posix()
                    utxt2 = re.sub(
                        rf'^({re.escape(pname)}\s*=\s*\{{[^}}]*path\s*=\s*)"[^"]*"',
                        lambda m: m.group(1) + json.dumps(rel),
                        utxt,
                        flags=re.M,
                    )
                    if utxt2 != utxt:
                        utxt = utxt2
                        changed = True
            for pname, target_folder in canonical.items():
                if target_folder.parent == place or place in target_folder.parents:
                    continue
                rel = Path(os.path.relpath(target_folder, place)).as_posix()
                utxt2 = re.sub(
                    rf'^({re.escape(pname)}\s*=\s*\{{[^}}]*path\s*=\s*)"vendor/[^"]*"',
                    lambda m: m.group(1) + json.dumps(rel),
                    utxt,
                    flags=re.M,
                )
                if utxt2 != utxt:
                    utxt = utxt2
                    changed = True
            if changed:
                upstream_manifest.write_text(utxt)
                identity.update(utxt.encode())
        entries = by_url.setdefault(url, [])
        for name, manifest in sorted(crates.items()):
            folder = canonical[name]
            entries.append(f"{name} = {{ path = {json.dumps(Path(os.path.relpath(folder, root / PLACE)).as_posix())} }}\n")
    patches = []
    for url, entries in by_url.items():
        patches.append(f'\n[patch."{url}"]\n')
        patches.extend(entries)
    return "".join(patches), identity.hexdigest()


def _load_sync_state(place: Path) -> dict[str, list[int]]:
    state_path = place / SYNC_STATE
    if not state_path.is_file():
        return {}
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    files = data.get("files") if isinstance(data, dict) else None
    return files if isinstance(files, dict) else {}


def _save_sync_state(place: Path, files: dict[str, list[int]]) -> None:
    state_path = place / SYNC_STATE
    with tempfile.NamedTemporaryFile("w", dir=place, delete=False, encoding="utf-8") as out:
        json.dump({"version": 1, "files": files}, out, separators=(",", ":"), sort_keys=True)
        out.write("\n")
    Path(out.name).replace(state_path)


def fill(root: Path, place: Path, patches: str = "") -> str:
    """Bring the copy up to the checkout, with `patches` at the end of its root manifest. Returns the identity of what its
    lock file depends on."""
    identity = hashlib.sha256()
    strip_dev = not keep_dev_deps()
    identity.update(b"strip_dev=" + (b"1" if strip_dev else b"0") + b"\0")
    kept = {"Cargo.lock", SYNC_STATE}
    prev_state = _load_sync_state(place)
    next_state: dict[str, list[int]] = {}
    root_res, place_res = root.resolve(), place.resolve()
    place_prefix = (place_res.relative_to(root_res).as_posix() + "/") if place_res.is_relative_to(root_res) and place_res != root_res else ""
    for name in sorted(listed(root)):
        if place_prefix and name.startswith(place_prefix):
            continue
        source, target = root / name, place / name
        if name == "Cargo.lock":
            identity.update(source.read_bytes())
        # Cargo finds the product's configuration above the copy, and would apply a second one twice.
        if name == "Cargo.lock" or name.startswith(".cargo/") or not (source.is_file() or source.is_symlink()):
            continue
        kept.add(name)
        target.parent.mkdir(parents=True, exist_ok=True)
        if source.is_symlink():
            if not target.is_symlink() or os.readlink(target) != os.readlink(source):
                target.unlink(missing_ok=True)
                target.symlink_to(os.readlink(source))
            continue
        if target.name == "Cargo.toml":
            content = source.read_bytes()
            text = content.decode()
            if strip_dev:
                text = strip_dev_sections(text)
            text = with_vstd(text)
            if name == "Cargo.toml" and patches:
                for section in patches.split("\n[patch."):
                    if not section.strip():
                        continue
                    header, _, body = section.partition("\n")
                    hdr = "[patch." + header
                    if hdr in text:
                        text = text.replace(hdr + "\n", hdr + "\n" + body, 1)
                    else:
                        text = text + "\n" + hdr + "\n" + body
            content = text.encode()
            identity.update(name.encode() + b"\0" + content)
            if not target.is_file() or target.is_symlink() or target.read_bytes() != content:
                target.unlink(missing_ok=True)
                target.write_bytes(content)
            continue
        src_st = source.stat()
        if target.is_file() and not target.is_symlink():
            dst_st = target.stat()
            recorded = [src_st.st_size, src_st.st_mtime_ns, dst_st.st_size, dst_st.st_mtime_ns]
            if prev_state.get(name) == recorded:
                next_state[name] = recorded
                continue
            if dst_st.st_size == src_st.st_size and target.read_bytes() == source.read_bytes():
                next_state[name] = recorded
                continue
        target.unlink(missing_ok=True)
        copy_file_cow(source, target)
        dst_st = target.stat()
        next_state[name] = [src_st.st_size, src_st.st_mtime_ns, dst_st.st_size, dst_st.st_mtime_ns]
    if next_state != prev_state or not (place / SYNC_STATE).is_file():
        _save_sync_state(place, next_state)
    for folder, folders, files in os.walk(place):
        if Path(folder) == place and "target" in folders:
            folders.remove("target")
        for name in files:
            path = Path(folder) / name
            if path.relative_to(place).as_posix() not in kept:
                path.unlink()
    for folder, _, _ in os.walk(place, topdown=False):
        path = Path(folder)
        if path == place or path == place / "target" or (place / "target") in path.parents:
            continue
        try:
            path.rmdir()
        except OSError:
            pass
    return identity.hexdigest()


def packages(lock: str) -> set[tuple[str, str, str, str]]:
    return {(package["name"], package["version"], package.get("source", ""), package.get("checksum", ""))
            for package in tomllib.loads(lock).get("package", [])}


def strayed(product: str, own: str, copied: dict[str, dict[str, Path]] | None = None,
            allow_pruned: bool = False) -> list[str]:
    """What differs between the two lock files beside Verus and what it brings. A copied crate only loses its source.
    When `allow_pruned` is True (dev-only manifest sections stripped), packages that Cargo dropped without adding a
    replacement for the same crate name are ignored."""
    before = {(name, version, "" if name in (copied or {}).get(source, ()) else source, checksum)
              for name, version, source, checksum in packages(product)}
    after = packages(own)
    added = {package for package in after - before
             if package[2] != f"git+{GIT}?rev={REVISION}#{REVISION}" and package[:2] not in BROUGHT}
    if allow_pruned:
        added_names = {package[0] for package in added}
        removed = {package for package in before - after if package[0] in added_names}
    else:
        removed = before - after
    return sorted(f"{name} {version}" for name, version, *_ in added | removed)


@contextmanager
def workspace(root: Path, rust: str) -> Iterator[Path]:
    """The copy, up to date and resolved. One run at a time holds it, so its files may be edited meanwhile."""
    place = root / PLACE
    place.mkdir(parents=True, exist_ok=True)
    with (place.parent / f"{place.name}.guard").open("w") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        strip_dev = not keep_dev_deps()
        copied = taken_from_git(root, rust)
        patches, upstream = fill_upstream(root, copied)
        identity = fill(root, place, patches) + upstream
        stamp, lock = place.parent / f"{place.name}.resolved", place / "Cargo.lock"
        if not (lock.is_file() and stamp.is_file() and stamp.read_text() == identity):
            stamp.unlink(missing_ok=True)
            product = (root / "Cargo.lock").read_text()
            lock.write_text(product)
            # Cargo adds what is missing from the lock file and keeps the rest.
            run_cargo(["cargo", f"+{rust}", "metadata", "--format-version", "1"], cwd=place, check=True,
                      stdout=subprocess.DEVNULL)
            if moved := strayed(product, lock.read_text(), copied, allow_pruned=strip_dev):
                raise SystemExit("the lock file of the Verus workspace differs from the product's in " + ", ".join(moved))
            stamp.write_text(identity)
        yield place
