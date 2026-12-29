"""Check inventory coverage for designated models, Verus inputs and shell registrations."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import subprocess
import sys

from gate import ERRORS, HERE, ROOT
from run_area import PINS, area_inputs, manifests

MODEL_ROOTS = (
    # The proof run record exists only after a successful in-place run.
    str((HERE.parent / "in_place_verified.json").relative_to(ROOT)),
    "verification/verus",
    "verification/rtdb/shells/",
    "verification/rtdb/dependencies/",
    "verification/rtdb/selftest-stale.allow",
    "verification/rtdb/RTDB.lean",
    ":(glob)verification/rtdb/RTDB/**/*.lean",
)
FIELDS = ("path", "area", "tool", "verdict", "owner", "target", "basis", "state")
LANES = {
    "r-w0-infra", "r-w1-core", "r-w1-log-link", "r-w2-fold", "r-w2-replication", "r-w3-reclaim",
    "r-w3-storage", "r-w4-query", "r-w4-temporal", "r-w5-compaction", "r-w6-tenure",
    "r-w7-erase", "r-w9-retire-docs", "r-w10-system", "r-w10-trace", "r-w11-adapter",
    "eg-multi-agent", "eg-multi-route", "eg-multi-holder", "eg-multi-serve", "eg-w2-sim", "eg-w8-access",
    "r-shard-placement", "r-shard-xact",
    "s3e", "s3e-d11",
    "math-core-rtdb-coverage", "rtdb-recovery",
    # Holistic redesign passes own the crates they create (stable tags; lanes come and go).
    *(f"pass-{p}" for p in "ABCDEFGHIJKLMNOP"),
}
VERDICTS = {"keep", "port", "merge", "rewrite", "retire", "move", "park"}
BASES = {"design", "inferred", "S3-R9", "S3-R11"}


def tracked_paths(*roots):
    result = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *roots],
        cwd=ROOT, text=True,
    )
    return {path for path in result.split("\0") if path and (ROOT / path).is_file()}


def model_inputs(broken=None):
    """Every (path, area) that a row has to cover. An area that mounts a missing file has no list of inputs: with `broken`
    its manifest is put there with that file, and without it the error stands."""
    paths = {(path, "-") for path in tracked_paths(*MODEL_ROOTS)}
    for area, manifest in manifests().items():
        # The pins say which release an area is proved against, so the runner hashes them and a moved pin voids a pass.
        # They hold no model and no source, and feed no law that a row could name.
        try:
            inputs = area_inputs(manifest)
        except FileNotFoundError as error:
            if broken is None:
                raise
            broken[area] = manifest, Path(error.filename)
            continue
        paths.update((str(path.relative_to(ROOT)), area) for path in inputs
                     if path.relative_to(ROOT).as_posix() not in PINS)
    return paths


def inventory():
    with (HERE / "inventory.tsv").open(newline="") as file:
        reader = csv.DictReader(file, delimiter="\t")
        if tuple(reader.fieldnames or ()) != FIELDS:
            raise ValueError(f"inventory columns must be {', '.join(FIELDS)}")
        rows = {}
        for line, row in enumerate(reader, 2):
            key = row["path"], row["area"]
            path = Path(row["path"])
            if (None in row or not all(row.values()) or path.is_absolute() or ".." in path.parts
                    or row["owner"] not in LANES or row["verdict"] not in VERDICTS
                    or row["basis"] not in BASES
                    or row["state"] not in {"active", "retired"}):
                raise ValueError(f"inventory.tsv:{line}: invalid row")
            if key in rows:
                raise ValueError(f"inventory.tsv:{line}: duplicate input {key}")
            rows[key] = row
        return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--meta", type=Path, help="check the inventory of this workspace metadata snapshot")
    args = parser.parse_args()
    try:
        if args.meta and Path(json.loads(args.meta.read_text())["workspace_root"]).resolve() != ROOT:
            raise ValueError("metadata and inventory refer to different workspaces")
        broken = {}
        actual = model_inputs(broken)
        rows = inventory()
        # Nobody can tell which rows of an area that mounts a missing file are right, so its one error stands for them.
        active = {key for key, row in rows.items() if row["state"] == "active" and key[1] not in broken}
        errors = [f"area {area} mounts {missing.relative_to(ROOT).as_posix()}, which does not exist"
                  for area, (_, missing) in sorted(broken.items())]
        errors.extend(f"unclassified: {path} (area {area})" for path, area in sorted(actual - active))
        errors.extend(f"missing active input: {path} (area {area})" for path, area in sorted(active - actual))
        if errors:
            raise ValueError("\n".join(errors))
        print(f"{len(active)} model, Verus and shell input rows covered")
        return 0
    except ERRORS as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
