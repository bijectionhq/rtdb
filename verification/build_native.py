"""Build test artifacts for verification/run.py from one committed RTDB revision."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tarfile
import tempfile

from native_cases import CASES


ROOT = Path(__file__).resolve().parents[1]


def build_cargo(case, source, target):
    selector = ["--lib"] if case.target == "lib" else ["--test", case.target]
    features = ["--features", ",".join(case.features)] if case.features else []
    completed = subprocess.run(
        ["cargo", "test", "--locked", "--no-run", "--message-format=json",
         "-p", case.package, *selector, *features],
        cwd=source, text=True, stdout=subprocess.PIPE, check=True, timeout=3600,
        env=os.environ | {
            # Relative, and with the debug information of the profile: both are part of each cache key.
            "CARGO_TARGET_DIR": os.path.relpath(target, source),
            "CARGO_INCREMENTAL": "0",
        },
    )
    artifacts = [json.loads(line) for line in completed.stdout.splitlines() if line.startswith("{")]
    binaries = [artifact for artifact in artifacts if artifact.get("reason") == "compiler-artifact"
                and artifact["profile"]["test"] and artifact.get("executable")]
    if len(binaries) != 1:
        raise ValueError(f"{case.name}: expected exactly one matching test executable")
    return Path(binaries[0]["executable"])


def build_case(case, revision, source, target, destination):
    mutation = case.mutation
    if mutation:
        file, before, after = mutation
        path = source / file
        original = path.read_bytes()
        content = original.decode()
        if content.count(before) != 1:
            raise ValueError(f"{case.name}: the mutation must bind one occurrence in {file}")
        path.write_text(content.replace(before, after, 1))
    try:
        if case.standalone is None:
            built = build_cargo(case, source, target)
        else:
            target.mkdir(exist_ok=True)
            built = target / case.name
            subprocess.run(
                ["rustc", "--edition=2024", "--test", str(source / case.standalone), "-o", str(built)],
                cwd=source, check=True, timeout=3600,
            )
        executable = destination / case.name
        shutil.copyfile(built, executable)
        with executable.open("rb") as handle:
            digest = hashlib.file_digest(handle, "sha256").hexdigest()
        manifest = {
            **case.identity(revision, platform.system(), platform.machine()),
            "executable": executable.name,
            "sha256": digest,
        }
        (destination / f"{case.name}.json").write_text(json.dumps(manifest, indent=2) + "\n")
    finally:
        if mutation:
            path.write_bytes(original)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True, help="commit to archive and build")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--case", required=True, choices=CASES, action="append")
    args = parser.parse_args()
    if os.environ.get("BIJECTION_LOCAL_EXECUTION") != "owner-authorized":
        parser.error("local proof execution requires BIJECTION_LOCAL_EXECUTION=owner-authorized")
    revision = subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", f"{args.revision}^{{commit}}"], cwd=ROOT, text=True,
    ).strip()
    destination = args.output.resolve()
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="rtdb-native-build-") as directory:
        source = Path(directory) / "source"
        source.mkdir()
        with subprocess.Popen(["git", "archive", "--format=tar", revision], cwd=ROOT, stdout=subprocess.PIPE) as git:
            with tarfile.open(fileobj=git.stdout, mode="r|") as archive:
                archive.extractall(source, filter="data")
            if git.wait():
                raise ValueError(f"Could not archive {revision}")
        if (source / "verification/native_cases.py").read_bytes() != Path(__file__).with_name("native_cases.py").read_bytes():
            raise ValueError("the artifact recipe differs from the committed revision")
        target = Path(directory) / "target"
        for name in dict.fromkeys(args.case):
            build_case(CASES[name], revision, source, target, destination)


if __name__ == "__main__":
    main()
