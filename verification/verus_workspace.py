"""The workspace that Cargo Verus checks: a copy of the product's, in which the crates also depend on `vstd`.

No manifest and no lock file of the product names Verus. Cargo reads the manifest of every dependency that a lock file
holds, also of an optional one whose feature is off. So one such entry makes each clean machine clone the Verus
repository for an ordinary build.

The copy lies under `target/`, where the product's `.cargo/config.toml` still applies, and keeps its own lock file and
build folder. A file is written only when its content changed, so Cargo builds no more again than it must. The copy's
lock file is the product's plus Verus: the run stops if anything else in it moved.

This file and `verus_workspace_selftest.py` are the same in RTDB and Bijection.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tomllib

GIT = "https://github.com/verus-lang/verus.git"
REVISION = "9da409bde488f7e8c74c66116249d817629f96fa"  # the release of Verus that the areas use
# What Verus needs from crates.io and the product may lack.
BROUGHT = {("convert_case", "0.4.0")}
PLACE = "target/verus-workspace"
VERUS = re.compile(r'verus-lang/verus|^\s*vstd\s*[.=]|^name = "(?:vstd|verus_\w+)"', re.M)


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


def with_vstd(manifest: str) -> str:
    """The manifest of a crate that opts into Cargo Verus, with the dependency. Any other stays as it is."""
    if tomllib.loads(manifest).get("package", {}).get("metadata", {}).get("verus", {}).get("verify") is not True:
        return manifest
    line = f'vstd = {{ git = "{GIT}", rev = "{REVISION}" }}\n'
    amended, count = re.subn(r"^\[dependencies\][^\n]*\n", lambda head: head[0] + line, manifest, count=1, flags=re.M)
    return amended if count else f"{manifest}\n[dependencies]\n{line}"


def fill(root: Path, place: Path) -> str:
    """Bring the copy up to the checkout. Returns the identity of what its lock file depends on."""
    identity = hashlib.sha256()
    kept = {"Cargo.lock"}
    for name in sorted(listed(root)):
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
        content = source.read_bytes()
        if target.name == "Cargo.toml":
            content = with_vstd(content.decode()).encode()
            identity.update(name.encode() + b"\0" + content)
        if not target.is_file() or target.is_symlink() or target.read_bytes() != content:
            target.unlink(missing_ok=True)
            target.write_bytes(content)
    for folder, folders, files in os.walk(place):
        if Path(folder) == place and "target" in folders:
            folders.remove("target")
        for name in files:
            path = Path(folder) / name
            if path.relative_to(place).as_posix() not in kept:
                path.unlink()
    return identity.hexdigest()


def packages(lock: str) -> set[tuple[str, str, str, str]]:
    return {(package["name"], package["version"], package.get("source", ""), package.get("checksum", ""))
            for package in tomllib.loads(lock).get("package", [])}


def strayed(product: str, own: str) -> list[str]:
    """What differs between the two lock files beside Verus and what it brings."""
    before, after = packages(product), packages(own)
    added = {package for package in after - before
             if package[2] != f"git+{GIT}?rev={REVISION}#{REVISION}" and package[:2] not in BROUGHT}
    return sorted(f"{name} {version}" for name, version, *_ in added | (before - after))


@contextmanager
def workspace(root: Path, rust: str) -> Iterator[Path]:
    """The copy, up to date and resolved. One run at a time holds it, so its files may be edited meanwhile."""
    place = root / PLACE
    place.mkdir(parents=True, exist_ok=True)
    with (place.parent / f"{place.name}.guard").open("w") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        identity = fill(root, place)
        stamp, lock = place.parent / f"{place.name}.resolved", place / "Cargo.lock"
        if not (lock.is_file() and stamp.is_file() and stamp.read_text() == identity):
            stamp.unlink(missing_ok=True)
            product = (root / "Cargo.lock").read_text()
            lock.write_text(product)
            # Cargo adds what is missing from the lock file and keeps the rest.
            subprocess.run(["cargo", f"+{rust}", "metadata", "--format-version", "1"], cwd=place, check=True,
                           stdout=subprocess.DEVNULL)
            if moved := strayed(product, lock.read_text()):
                raise SystemExit("the lock file of the Verus workspace differs from the product's in " + ", ".join(moved))
            stamp.write_text(identity)
        yield place
