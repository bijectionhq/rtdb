"""Local procedural macro inputs shared by the bindings gate and Verus runners."""

from pathlib import Path
import re


def crates(config):
    names = config.get("macros", [])
    if not isinstance(names, list) or not all(
        isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", name) for name in names
    ):
        raise ValueError("macros must be a list of crate names")
    return [Path("rust/crates") / name for name in names]


def inputs(root, config, changed=()):
    paths = set()
    for crate in crates(config):
        # Keep the two required files visible even when the checkout is incomplete.
        paths.update((crate / "Cargo.toml", crate / "src/lib.rs"))
        paths.update(path.relative_to(root) for path in (root / crate / "src").rglob("*.rs") if path.is_file())
        # A deleted module still selects its areas even though it no longer contributes a digest.
        paths.update(path.relative_to(root) for path in changed
                     if path.suffix == ".rs" and path.is_relative_to(root / crate / "src"))
    return paths
