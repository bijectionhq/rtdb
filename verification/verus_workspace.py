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
import fcntl
import hashlib
import json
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
UPSTREAM = "target/verus-upstream"  # not below PLACE, where its crates would be members of that workspace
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
    answer = subprocess.run(["cargo", f"+{rust}", "metadata", "--locked", "--format-version", "1"], cwd=root, check=True,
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


def fill(root: Path, place: Path, patches: str = "") -> str:
    """Bring the copy up to the checkout, with `patches` at the end of its root manifest. Returns the identity of what its
    lock file depends on."""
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
            text = with_vstd(content.decode())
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


def strayed(product: str, own: str, copied: dict[str, dict[str, Path]] | None = None) -> list[str]:
    """What differs between the two lock files beside Verus and what it brings. A copied crate only loses its source."""
    before = {(name, version, "" if name in (copied or {}).get(source, ()) else source, checksum)
              for name, version, source, checksum in packages(product)}
    after = packages(own)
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
        copied = taken_from_git(root, rust)
        patches, upstream = fill_upstream(root, copied)
        identity = fill(root, place, patches) + upstream
        stamp, lock = place.parent / f"{place.name}.resolved", place / "Cargo.lock"
        if not (lock.is_file() and stamp.is_file() and stamp.read_text() == identity):
            stamp.unlink(missing_ok=True)
            product = (root / "Cargo.lock").read_text()
            lock.write_text(product)
            # Cargo adds what is missing from the lock file and keeps the rest.
            subprocess.run(["cargo", f"+{rust}", "metadata", "--format-version", "1"], cwd=place, check=True,
                           stdout=subprocess.DEVNULL)
            if moved := strayed(product, lock.read_text(), copied):
                raise SystemExit("the lock file of the Verus workspace differs from the product's in " + ", ".join(moved))
            stamp.write_text(identity)
        yield place
