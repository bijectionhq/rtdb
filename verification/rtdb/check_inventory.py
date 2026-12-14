"""Check inventory coverage for designated models, Verus inputs and shell registrations."""

import argparse
import csv
from pathlib import Path
import subprocess
import sys

from gate import ERRORS, HERE, ROOT
from run_area import area_inputs, manifests

MODEL_ROOTS = (
    *(f"verification/{tool}" for tool in (
        "lean", "multi", "ordered-index", "tla", "alloy", "maude", "mcrl2", "hyperltl",
        "smt", "verus", "future",
    )),
    *(f"dev/{tool}" for tool in ("lean", "tla")),
    "verification/rtdb/shells/",
    "verification/rtdb/dependencies/",
    "verification/rtdb/selftest-stale.allow",
    "verification/rtdb/RTDB/Cell/Membership.lean",
    "verification/rtdb/RTDB/Recovery/Cursor.lean",
    "verification/rtdb/RTDB/System/Compose/ByteRange.lean",
    "verification/rtdb/RTDB/System/Execution/ErasureRead.lean",
    "verification/rtdb/RTDB/System/Execution/HeldEvidence.lean",
    "verification/rtdb/RTDB/System/Execution/Port.lean",
    "verification/rtdb/RTDB/System/Execution/Sessions.lean",
)
FIELDS = ("path", "area", "tool", "verdict", "owner", "target", "basis", "state")
LANES = {
    "r-w0-infra", "r-w1-core", "r-w1-log-link", "r-w2-fold", "r-w2-replication", "r-w3-reclaim",
    "r-w3-storage", "r-w4-query", "r-w4-temporal", "r-w5-compaction", "r-w6-tenure",
    "r-w7-erase", "r-w9-retire-docs", "r-w10-system", "r-w10-trace", "r-w11-adapter", "lk-w9",
    "eg-multi-agent", "eg-multi-route", "eg-multi-holder", "eg-multi-serve", "eg-w2-sim", "eg-w8-access",
    "r-shard-placement", "r-shard-xact",
    "s3e", "s3e-d11",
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


def model_inputs():
    paths = {(path, "-") for path in tracked_paths(*MODEL_ROOTS)}
    for area, manifest in manifests().items():
        paths.update((str(path.relative_to(ROOT)), area) for path in area_inputs(manifest))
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
    parser.parse_args()
    try:
        actual = model_inputs()
        rows = inventory()
        active = {key for key, row in rows.items() if row["state"] == "active"}
        errors = [f"unclassified: {path} (area {area})" for path, area in sorted(actual - active)]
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
