#!/usr/bin/env python3
"""Package a clean revision and retain source, build, image, and extracted artifact digests."""

import argparse
import json
import os
import re
import sys
import tarfile
import tomllib
import uuid
from pathlib import Path


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from release_support import REPOSITORY, Commands, digest, git, image_record, owned_cancellation, verify_native_build_info, write_json


def declared_capabilities(path):
    """A source revision's declared capabilities (capabilities.json): `{api, features}`, features sorted and unique."""
    capabilities = json.loads(Path(path).read_text())
    features = capabilities.get("features") if isinstance(capabilities, dict) else None
    if (not isinstance(capabilities, dict) or set(capabilities) != {"api", "features"}
            or capabilities["api"] != "rtdb.adapter.v1" or not isinstance(features, list)
            or not all(isinstance(feature, str) and re.fullmatch(r"[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+", feature) for feature in features)
            or features != sorted(set(features))):
        raise ValueError("capabilities.json must be {api: rtdb.adapter.v1, features: sorted unique dotted names}")
    return capabilities


RUST_SOURCE = [".cargo", "Cargo.toml", "Cargo.lock", "LICENSE", "rust"]


def immutable_image(value):
    if not re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}", value):
        raise ValueError("base images must include an immutable repository@sha256 digest")
    return value


def selected_features(matrix, platform):
    if (not isinstance(matrix, dict) or set(matrix) != {"schema_version", "platforms", "features"}
            or matrix["schema_version"] != 1 or not isinstance(matrix["platforms"], list)
            or platform not in matrix["platforms"]):
        raise ValueError("release selection is absent from the source matrix")
    features = matrix["features"]
    if not isinstance(features, list) or not features or any(
        not isinstance(feature, str) or not re.fullmatch(r"rtdb-cli/[a-z0-9-]+", feature) for feature in features
    ):
        raise ValueError("release feature selection is invalid")
    return features


def capture_driver_inputs(repository, paths):
    return {"revision": git(repository, "rev-parse", "HEAD"),
            "git_tree": git(repository, "rev-parse", "HEAD^{tree}"),
            "files": [{"path": str(path.relative_to(repository)), "sha256": digest(path)} for path in paths]}


def verify_driver_inputs(repository, captured):
    if git(repository, "rev-parse", "HEAD") != captured["revision"] or git(repository, "status", "--porcelain", "--untracked-files=all"):
        raise ValueError("release driver checkout changed during packaging")
    for item in captured["files"]:
        if digest(repository / item["path"]) != item["sha256"]:
            raise ValueError(f"release driver input changed during packaging: {item['path']}")


def source_snapshot(commands, repository, revision, paths, directory):
    _, archive = commands.run("source-archive", ["git", "-C", str(repository), "archive", "--format=tar", revision, "--", *paths])
    directory.mkdir()
    with tarfile.open(archive, "r:") as source:
        source.extractall(directory, filter="data")
    files = []
    for path in sorted(directory.rglob("*")):
        if path.is_symlink():
            files.append({"path": str(path.relative_to(directory)), "symlink": str(path.readlink())})
        elif path.is_file():
            files.append({"path": str(path.relative_to(directory)), "sha256": digest(path), "mode": path.stat().st_mode & 0o777})
    return {"revision": revision, "git_tree": git(repository, "rev-parse", revision + "^{tree}"),
            "archive_selection": paths, "archive_sha256": digest(archive), "files": files}


def retain_tzdb(context, override=None):
    source = override if override is not None else context / "rust/crates/storage-encoding/data/tzdb/2026e.dat"
    if not source.is_file():
        raise ValueError("selected TZDB input must be a regular file")
    with source.open("rb") as stream:
        data = stream.read(1024 * 1024 + 1)
    if not data or len(data) > 1024 * 1024:
        raise ValueError("selected TZDB input must contain at most one MiB")
    selected = context / "release-tzdb.dat"
    selected.write_bytes(data)
    return {"sha256": digest(selected), "bytes": len(data), "selection": "override" if override is not None else "bundled"}


LOGKEEPER_GIT = "https://github.com/bijectionhq/logkeeper.git"
LOGKEEPER_CORE = frozenset({"logkeeper"})
DATUM_GIT = "https://github.com/bijectionhq/datum.git"
DATUM_PACKAGES = {
    "bijection-effects", "bijection-geometry", "bijection-outbound", "bijection-object-store", "bijection-sim-wire",
    "keyhome", "dst-engine", "fault-sites",
}


def package_repository(name):
    if name in DATUM_PACKAGES:
        return DATUM_GIT
    if name == "logkeeper" or name.startswith("logkeeper-"):
        return LOGKEEPER_GIT
    return None


def workspace_pins(repository):
    dependencies = tomllib.loads((repository / "Cargo.toml").read_text())["workspace"]["dependencies"]
    pins = {}
    for alias, dependency in dependencies.items():
        spec = dependency if isinstance(dependency, dict) else {}
        name = spec.get("package", alias)
        expected = package_repository(name)
        if not expected and not package_repository(alias) and spec.get("git") not in (LOGKEEPER_GIT, DATUM_GIT):
            continue
        if not expected or spec.get("git") != expected or alias != name:
            raise ValueError(f"Cargo.toml: {alias} must select its package from the owning repository")
        revision = spec.get("rev")
        if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision) or revision == "0" * 40:
            raise ValueError(f"Cargo.toml: {alias} must pin an exact commit")
        if pins.setdefault(name, revision) != revision:
            raise ValueError(f"Cargo.toml: conflicting pins for {name}")
    return pins


def locked_pins(lockfile):
    packages = tomllib.loads(lockfile.read_text())["package"]
    pins = {}
    for package in packages:
        name = package["name"]
        source = package.get("source", "")
        expected = package_repository(name)
        if not expected:
            if not source.startswith("git+" + LOGKEEPER_GIT):
                continue
            expected = LOGKEEPER_GIT
        repository = "git+" + expected
        if name in pins:
            raise ValueError(f"release Cargo.lock must select exactly one {name} package")
        match = re.fullmatch(re.escape(repository) + r"\?rev=([0-9a-f]{40})#\1", source)
        if match is None or match[1] == "0" * 40:
            raise ValueError(f"release Cargo.lock must pin {name} to its exact commit at {expected}")
        pins[name] = match[1]
    return pins


def logkeeper_source(pins, source, required):
    """Each upstream supplies a single coherent revision of its own packages."""
    datum = DATUM_PACKAGES & pins.keys()
    if len({pins[name] for name in datum}) > 1:
        raise ValueError(f"{source}: Datum packages {sorted(datum)} must name one rev")
    names = pins.keys() - DATUM_PACKAGES
    if not required <= names:
        raise ValueError(f"{source} lacks Logkeeper packages {sorted(required - names)}")
    revisions = {pins[name] for name in names}
    if len(revisions) != 1:
        raise ValueError(f"{source}: every Logkeeper workspace dependency must name one rev")
    return revisions.pop(), names


def declared_logkeeper_source(repository):
    return logkeeper_source(workspace_pins(repository), "Cargo.toml", LOGKEEPER_CORE)


def locked_logkeeper_revision(lockfile, required=LOGKEEPER_CORE):
    revision, _ = logkeeper_source(locked_pins(lockfile), "Cargo.lock", required)
    return revision


def selected_logkeeper_revision(repository):
    """Bind the product lock to the workspace declarations in the same source snapshot."""
    declared = workspace_pins(repository)
    revision, names = logkeeper_source(declared, "Cargo.toml", LOGKEEPER_CORE)
    locked = locked_pins(repository / "Cargo.lock")
    resolved, _ = logkeeper_source(locked, "Cargo.lock", names)
    if resolved != revision:
        raise ValueError("Cargo.lock: product Logkeeper resolution differs from Cargo.toml")
    for name in sorted(DATUM_PACKAGES & declared.keys()):
        if locked.get(name) != declared[name]:
            raise ValueError(f"Cargo.lock: {name} resolution differs from Cargo.toml")
    return revision


def verify_source_labels(image, capabilities, hosted_fields):
    labels = image.get("Config", {}).get("Labels", {})
    for label, declared in (("io.rtdb.capabilities", capabilities), ("io.rtdb.hosted-config-fields", hosted_fields)):
        try:
            attested = json.loads(labels.get(label))
        except (TypeError, ValueError):
            raise ValueError(f"packaged multi image requires a JSON object in {label}") from None
        if not isinstance(declared, dict) or attested != declared:
            raise ValueError(f"packaged multi image {label} differs from its source revision")


def extract_artifacts(commands, image, output):
    name = "rtdb-release-" + uuid.uuid4().hex
    destination = output / "artifacts"
    destination.mkdir()
    paths = {"rtdb": "/usr/local/bin/rtdb",
             "build.json": "/usr/share/rtdb/build.json", "tzdb.dat": "/usr/share/rtdb/tzdb.dat"}
    entrypoint = ["--entrypoint", "/bin/sh", image["Id"], "-ec",
                  "grep -Fq libjemalloc.so.2 /proc/$$/maps\n/usr/local/bin/rtdb --build-info"]
    volumes, inspected = set(), False
    primary, cleanup_errors = None, []
    def capture_container():
        _, inspection = commands.run("inspect-artifact-container", ["docker", "inspect", name])
        containers = json.loads(inspection.read_bytes())
        if len(containers) != 1 or containers[0].get("Image") != image["Id"] or containers[0].get("Config", {}).get("Labels", {}).get("io.rtdb.release") != name:
            raise ValueError("artifact container does not belong to this release extraction")
        for mount in containers[0].get("Mounts", []):
            if mount.get("Type") == "volume":
                volume = mount.get("Name")
                if not isinstance(volume, str) or not volume:
                    raise ValueError("artifact container has an unnamed volume")
                volumes.add(volume)
        return containers[0]
    with owned_cancellation() as owner:
        try:
            commands.run("artifact-container", ["docker", "create", "--name", name, "--label", "io.rtdb.release=" + name, *entrypoint])
            capture_container()
            inspected = True
            for filename, source in paths.items():
                commands.run("extract-" + filename.replace(".", "-"), ["docker", "cp", name + ":" + source, str(destination / filename)])
            _, report = commands.run("artifact-build-info", ["docker", "start", "--attach", name])
            state = capture_container().get("State", {})
            if state.get("Running") is not False or state.get("Status") != "exited" or state.get("ExitCode") != 0:
                raise ValueError("packaged allocator and build-information checks did not complete successfully")
            lines = report.read_text().splitlines()
            if len(lines) != 1:
                raise ValueError("rtdb must emit one build-information record")
            write_json(destination / "rtdb-build-info.json", json.loads(lines[0]))
        except BaseException as error:
            primary = error
        finally:
            owner.begin_cleanup()
            if not inspected:
                try:
                    capture_container()
                    inspected = True
                except BaseException as error:
                    cleanup_errors.append(error)
            removals = []
            if inspected:
                removals.append(("remove-artifact-container", ["docker", "rm", "--force", name]))
                removals.extend((f"remove-artifact-volume-{index}", ["docker", "volume", "rm", "--force", volume]) for index, volume in enumerate(sorted(volumes)))
            for action, command in removals:
                try:
                    commands.run(action, command, timeout=120)
                except BaseException as error:
                    cleanup_errors.append(error)
            checks = [("check-artifact-container", ["docker", "ps", "--all", "--quiet", "--filter", "label=io.rtdb.release=" + name], None)]
            checks.extend((f"check-artifact-volume-{index}", ["docker", "volume", "ls", "--quiet", "--filter", "name=" + volume], volume) for index, volume in enumerate(sorted(volumes)))
            for action, command, volume in checks:
                try:
                    _, remaining = commands.run(action, command, timeout=30)
                    names = remaining.read_text().splitlines()
                    if (volume is None and names) or volume in names:
                        raise RuntimeError(f"release artifact resource did not drain: {volume or name}")
                except BaseException as error:
                    cleanup_errors.append(error)
            try:
                write_json(output / "extraction-lifecycle.json", {"container": name, "volumes": sorted(volumes),
                    "primary_error": str(primary) if primary else None, "cleanup_errors": [str(error) for error in cleanup_errors],
                    "drained": inspected and not cleanup_errors})
            except BaseException as error:
                cleanup_errors.append(error)
    if primary is not None and cleanup_errors:
        raise BaseExceptionGroup("release extraction and resource cleanup failed", [primary, *cleanup_errors])
    if primary is not None:
        raise primary
    if cleanup_errors:
        raise BaseExceptionGroup("release extraction resource cleanup failed", cleanup_errors)
    return [{"path": str(path.relative_to(output)), "sha256": digest(path), "bytes": path.stat().st_size} for path in sorted(destination.iterdir())]


def build(args):
    build_jobs = os.environ.get("CARGO_BUILD_JOBS")
    if build_jobs is not None and not re.fullmatch(r"[1-9][0-9]*", build_jobs):
        raise ValueError("CARGO_BUILD_JOBS must be a positive integer")
    immutable_image(args.builder_image)
    immutable_image(args.runtime_image)
    if args.timeout <= 0 or not re.fullmatch(r"\d{8}T\d{6}Z", args.debian_snapshot):
        raise ValueError("release timeout or Debian snapshot timestamp is invalid")
    if git(REPOSITORY, "status", "--porcelain", "--untracked-files=all"):
        raise ValueError("release packaging requires a clean source checkout")
    driver_inputs = capture_driver_inputs(REPOSITORY, [
        Path(__file__).resolve(), HERE / "matrix.json", HERE / "Dockerfile", HERE / "build-git/git",
        HERE / "multi-entrypoint.sh", HERE / "release_support.py", HERE / "capabilities.json",
    ])
    revision = driver_inputs["revision"]
    input_digests = {item["path"]: item["sha256"] for item in driver_inputs["files"]}
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    try:
        with owned_cancellation():
            commands = Commands(output / "commands", args.timeout)
            write_json(output / "driver-inputs.json", driver_inputs)
            source_directory = output / "context"
            sources = source_snapshot(commands, REPOSITORY, revision, RUST_SOURCE, source_directory)
            write_json(output / "source-manifest.json", sources)
            source_hash = digest(output / "source-manifest.json")
            epoch = git(REPOSITORY, "show", "-s", "--format=%ct", revision)
            version = tomllib.loads((source_directory / "Cargo.toml").read_text())["workspace"]["package"]["version"]
            matrix = json.loads((source_directory / "rust/release/matrix.json").read_bytes())
            features = selected_features(matrix, args.platform)
            metadata = {"schema_version": 1, "engine": "rust", "revision": revision, "source_dirty": False,
                        "source_manifest_sha256": source_hash, "version": version, "variant": "multi",
                        "features": features, "platform": args.platform,
                        "builder_image": args.builder_image, "runtime_image": args.runtime_image,
                        "debian_snapshot": args.debian_snapshot, "source_date_epoch": int(epoch), "test_hooks": False,
                        "tzdb": retain_tzdb(source_directory, args.tzdb),
                        "logkeeper_revision": selected_logkeeper_revision(source_directory),
                        "capabilities": declared_capabilities(source_directory / "rust/release/capabilities.json")}
            write_json(source_directory / "release-input.json", metadata)
            commands.run("docker-version", ["docker", "version"])
            commands.run("buildx-version", ["docker", "buildx", "version"])
            image_file = output / "image.id"
            # The build's own tag names the loaded image on either image store; with the containerd store the
            # inspectable image ID is the manifest digest, not the config digest --iidfile records.
            tag = "rtdb-release-build:" + uuid.uuid4().hex
            command = ["docker", "buildx", "build", "--load", "--provenance=false", "--platform", args.platform,
                       "--iidfile", str(image_file), "--tag", tag, "--build-arg", "SOURCE_DATE_EPOCH=" + epoch]
            command += ["--file", str(source_directory / "rust/release/Dockerfile"),
                        "--build-arg", "RUST_IMAGE=" + args.builder_image, "--build-arg", "RUNTIME_IMAGE=" + args.runtime_image,
                        "--build-arg", "DEBIAN_SNAPSHOT=" + args.debian_snapshot,
                        "--build-arg", "RTDB_FEATURES=" + ",".join(features),
                        "--build-arg", "RTDB_REVISION=" + revision, "--build-arg", "RTDB_VERSION=" + version,
                        "--build-arg", "RTDB_LOGKEEPER_REVISION=" + metadata["logkeeper_revision"]]
            if build_jobs is not None:
                command += ["--build-arg", "CARGO_BUILD_JOBS=" + build_jobs]
            fields = json.loads((source_directory / "rust/crates/host-config/src/config/hosted-fields.json").read_text())
            command += ["--target", "multi",
                        "--label", "io.rtdb.hosted-config-fields=" + json.dumps(fields, separators=(",", ":")),
                        "--label", "io.rtdb.capabilities=" + json.dumps(metadata["capabilities"], sort_keys=True, separators=(",", ":"))]
            command.append(str(source_directory))
            commands.run("server-image-build", command)
            if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_file.read_text().strip()):
                raise ValueError("image build did not emit one immutable image ID")
            image = image_record(commands, tag, "server")
            expected_arch = args.platform.split("/")[1]
            if image["Os"] != "linux" or image["Architecture"] != expected_arch:
                raise ValueError("packaged image architecture differs from requested platform")
            labels = image.get("Config", {}).get("Labels", {})
            if labels.get("org.opencontainers.image.revision") != revision:
                raise ValueError("packaged image revision label differs from build source")
            if labels.get("io.rtdb.logkeeper-revision") != metadata["logkeeper_revision"]:
                raise ValueError("packaged image Logkeeper revision differs from release Cargo.lock")
            verify_source_labels(image, metadata["capabilities"], fields)
            artifacts = extract_artifacts(commands, image, output)
            compiled = verify_native_build_info({item["path"]: output / item["path"] for item in artifacts}, metadata)
            archive = output / f"rtdb-rust-multi-{expected_arch}.docker.tar"
            commands.run("save-server-image", ["docker", "image", "save", "--output", str(archive), image["Id"]])
            verify_driver_inputs(REPOSITORY, driver_inputs)
            manifest = {**metadata, "artifact_kind": "server_image", "image_id": image["Id"], "build_command": command,
                        "image": image, "artifacts": artifacts, "image_archive": {"path": archive.name, "sha256": digest(archive), "bytes": archive.stat().st_size},
                        "build_driver_sha256": input_digests["rust/release/build.py"], "qualification": "built_unqualified",
                        "driver_revision": driver_inputs["revision"], "driver_inputs_sha256": digest(output / "driver-inputs.json"),
                        "compatibility_claim": "none", "release_matrix_sha256": input_digests["rust/release/matrix.json"],
                        "compiled_build_info": compiled}
            write_json(output / "package.json", manifest)
            return manifest
    except BaseException as error:
        write_json(output / "failure.json", {"schema_version": 1, "qualification": "failed", "error": str(error)})
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", required=True)
    parser.add_argument("--builder-image", required=True)
    parser.add_argument("--runtime-image", required=True)
    parser.add_argument("--debian-snapshot", default="20261115T000000Z")
    parser.add_argument("--tzdb", type=Path, help="Native OpenJDK TZDB data to retain and compile instead of the bundled data")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=3600)
    args = parser.parse_args()
    build(args)


if __name__ == "__main__":
    main()
