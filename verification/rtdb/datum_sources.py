"""Immutable geometry inputs shared by Verus areas, shell checks and Lean links."""

from functools import cache
import io
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tomllib

CRATE = Path("datum/geometry")


@cache
def geometry(root):
    """Read the locked tree from local Git objects, never a mutable checkout."""
    dep = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["dependencies"]["bijection-geometry"]
    revision = dep["rev"]
    if dep["git"] != "https://github.com/bijectionhq/datum.git" or not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("expected a full Datum geometry Git pin")
    locked = tomllib.loads((root / "Cargo.lock").read_text())["package"]
    if [p.get("source") for p in locked if p["name"] == "bijection-geometry"] != [
        f"git+{dep['git']}?rev={revision}#{revision}"
    ]:
        raise ValueError("Cargo.lock and Cargo.toml disagree on Datum geometry")
    return archive_sources(root, revision, "Cargo.toml", "geometry")


def archive_sources(root, revision, *paths):
    """Read the selected paths from a pinned Datum commit without a checkout."""
    cargo = Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo")
    repos = [root / "verification/rtdb/.lake/packages/datum", *sorted((cargo / "git/db").glob("datum-*"))]
    if os.environ.get("DATUM_OBJECTS"):
        repos.insert(0, Path(os.environ["DATUM_OBJECTS"]))
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_NO_LAZY_FETCH"] = "1"
    for repo in repos:
        if not repo.is_dir():
            continue
        result = subprocess.run(
            ["git", "--no-replace-objects", "archive", "--format=tar", revision, *paths],
            cwd=repo, env=env, capture_output=True,
        )
        if result.returncode:
            continue
        with tarfile.open(fileobj=io.BytesIO(result.stdout)) as archive:
            return {Path("datum") / member.name: archive.extractfile(member).read()
                    for member in archive if member.isfile()}
    raise ValueError(f"set DATUM_OBJECTS to a Git repository containing {revision}")


def read_bytes(root, relative):
    path = Path(relative)
    if path.is_relative_to(CRATE):
        try:
            return geometry(root)[path]
        except KeyError:
            raise FileNotFoundError(2, "missing pinned Datum source", str(root / path)) from None
    return (root / path).read_bytes()
