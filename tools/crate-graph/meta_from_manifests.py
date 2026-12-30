"""Emit the workspace metadata used by the static crate-graph checks.

Only local manifests and target entrypoints are read. External dependencies
are recorded as declared, without a resolved registry or Git dependency graph.
"""

import argparse
import json
from pathlib import Path
import sys
import tomllib


DEPENDENCY_TABLES = (
    ("dependencies", None),
    ("dev-dependencies", "dev"),
    ("build-dependencies", "build"),
)


def read_manifest(path):
    with path.open("rb") as stream:
        return tomllib.load(stream)


def dependencies(manifest, directory, workspace_deps, root):
    tables = [(None, manifest), *manifest.get("target", {}).items()]
    for target, table in tables:
        for key, kind in DEPENDENCY_TABLES:
            for alias, spec in table.get(key, {}).items():
                fields = spec if isinstance(spec, dict) else {"version": spec}
                base = directory
                features = list(fields.get("features", ()))
                default_features = fields.get("default-features", True)
                if fields.get("workspace"):
                    inherited = workspace_deps[alias]
                    inherited = inherited if isinstance(inherited, dict) else {"version": inherited}
                    # A member adds features to the workspace entry; only the workspace entry can turn defaults off.
                    features = [*inherited.get("features", ()), *features]
                    default_features = inherited.get("default-features", True)
                    fields = {**inherited, **fields}
                    base = root
                name = fields.get("package", alias)
                path = (base / fields["path"]).resolve() if "path" in fields else None
                yield {
                    "name": name,
                    "rename": alias if name != alias else None,
                    "req": fields.get("version", "*"),
                    "source": None if path else f"git+{fields['git']}" if "git" in fields else "registry",
                    "kind": kind,
                    "optional": fields.get("optional", False),
                    "target": target,
                    "features": features,
                    "uses_default_features": default_features,
                }, path


def validate_features(path, deps, features):
    """RTDB reserves optional dependencies and dep: activation for normal links."""
    optional = set()
    for dep in deps:
        if not dep["optional"]:
            continue
        alias = dep["rename"] or dep["name"]
        if dep["kind"] is not None:
            raise ValueError(f"{path}: [{dep['kind']}-dependencies] {alias} cannot be optional")
        optional.add(alias)
    for feature, items in features.items():
        for item in items:
            if item.startswith("dep:") and item[4:] not in optional:
                raise ValueError(f"{path}: feature {feature} names {item}, which needs an optional normal dependency")


def discovered_targets(directory):
    for file in sorted(directory.glob("*.rs")):
        if file.is_file():
            yield file.stem, file
    for file in sorted(directory.glob("*/main.rs")):
        if file.is_file():
            yield file.parent.name, file


def targets(manifest, directory):
    def target(name, kinds, path):
        return {"name": name, "kind": kinds, "src_path": str(path)}

    package = manifest["package"]
    name = package["name"]
    lib = manifest.get("lib", {})
    lib_path = directory / lib.get("path", "src/lib.rs")
    if "lib" in manifest or (package.get("autolib", True) and lib_path.is_file()):
        kinds = ["proc-macro"] if lib.get("proc-macro") else lib.get("crate-type", ["lib"])
        yield target(lib.get("name", name.replace("-", "_")), kinds, lib_path)

    for kind, plural, subdirectory in (
        ("bin", "bins", "src/bin"),
        ("test", "tests", "tests"),
        ("example", "examples", "examples"),
        ("bench", "benches", "benches"),
    ):
        discovered = dict(discovered_targets(directory / subdirectory))
        main = directory / "src/main.rs"
        if kind == "bin" and main.is_file():
            discovered[name] = main
        explicit = {}
        for entry in manifest.get(kind, ()):
            entry_name = entry["name"]
            path = directory / entry["path"] if "path" in entry else discovered[entry_name]
            explicit[entry_name] = path
            yield target(entry_name, [kind], path)
        if package.get(f"auto{plural}", True):
            explicit_paths = set(explicit.values())
            for inferred_name, path in discovered.items():
                if inferred_name not in explicit and path not in explicit_paths:
                    yield target(inferred_name, [kind], path)

    build = package.get("build", True)
    if build:
        path = directory / ("build.rs" if build is True else build)
        if isinstance(build, str) or path.is_file():
            yield target("build-script-build", ["custom-build"], path)


def metadata(root):
    root = root.resolve()
    root_manifest = read_manifest(root / "Cargo.toml")
    workspace = root_manifest["workspace"]
    excluded = {path.resolve() for pattern in workspace.get("exclude", ()) for path in root.glob(pattern)}
    pending = {
        directory.resolve()
        for pattern in workspace.get("members", ())
        for directory in root.glob(pattern)
        if (directory / "Cargo.toml").is_file()
    } - excluded
    if "package" in root_manifest:
        pending.add(root)

    packages = {}
    while pending:
        directory = pending.pop()
        path = directory / "Cargo.toml"
        manifest = read_manifest(path)
        package = manifest["package"]
        version = package.get("version", "0.0.0")
        if isinstance(version, dict):
            if version.get("workspace") is not True:
                raise ValueError(f"{path}: package.version must be a version string or inherit from the workspace")
            version = workspace["package"]["version"]
        deps = []
        packages[directory] = {
            "id": f"{directory.as_uri()}#{package['name']}",
            "name": package["name"],
            "version": version,
            "manifest_path": str(path),
            "dependencies": deps,
            "targets": list(targets(manifest, directory)),
            "features": manifest.get("features", {}),
        }
        for dep, local_path in dependencies(manifest, directory, workspace.get("dependencies", {}), root):
            deps.append(dep)
            if (local_path is not None and local_path.is_relative_to(root)
                    and local_path not in excluded and local_path not in packages):
                pending.add(local_path)
        validate_features(path, deps, packages[directory]["features"])

    members = [packages[directory] for directory in sorted(packages)]
    return {
        "workspace_root": str(root),
        "workspace_members": [package["id"] for package in members],
        "packages": members,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, nargs="?", default=Path(__file__).resolve().parents[2])
    args = parser.parse_args()
    try:
        meta = metadata(args.root)
    except ValueError as error:
        parser.error(str(error))
    json.dump(meta, sys.stdout)
    print()
