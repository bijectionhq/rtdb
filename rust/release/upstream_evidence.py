#!/usr/bin/env python3
"""Judge the Logkeeper proof records that RTDB's foreign contracts rest on, at the Logkeeper commit RTDB links.

Each leaf of `verification/verus/foreign_contracts/leaves.json` whose model calls Logkeeper names a `discharge`: the
Logkeeper Verus unit (`verus/<area>`), its committed record path, and the shipped file and functions the unit must
cover. The revision is not stored in the leaf: it is the Logkeeper commit `Cargo.toml` pins and `Cargo.lock` resolves,
the code RTDB links. The record is read at that commit from a supplied Git database (`git cat-file`, nothing is
fetched), and every input and toolchain digest it names is recomputed from that commit's blobs.

States, first match wins:
`unknown` (no Git database, the commit is not in it, or the record is unreadable) · `absent` (no record at the commit) ·
`conflict` (the record is another unit's) · `failed` · `unsupported` (any other outcome) · `toolchain` (a pin file
differs at the commit) · `stale` (an input differs or is gone at the commit) · `missing` (the record does not cover
every named function in the named file) · `current`.
RTDB's own Verus evidence never discharges an upstream assumption.
"""

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from build import selected_logkeeper_revision
from release_support import REPOSITORY

OWNER = "https://github.com/bijectionhq/logkeeper.git"
LEAVES = "verification/verus/foreign_contracts/leaves.json"
AREAS = "verification/verus"
MAX_RECORD_BYTES = 1024 * 1024
REVISION = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
UNIT = re.compile(r"verus/([a-z0-9_]+)")
FUNCTION = re.compile(r"[a-z_][a-z0-9_]*")
LISTED = 3


class Unavailable(Exception):
    """The Logkeeper commit cannot be read here, so nothing about its record is known."""


def discharges(repository):
    """Every foreign contract's declared discharge, with the RTDB Verus units that select it, keyed by contract.

    A malformed declaration is RTDB's own source error and raises.
    """
    leaves = json.loads((repository / LEAVES).read_bytes())
    relied = {}
    for manifest in sorted((repository / AREAS).glob("*/area.json")):
        for name in json.loads(manifest.read_bytes()).get("foreign_contracts", []):
            relied.setdefault(name, []).append(f"verus/{manifest.parent.name}")
    declared = {}
    for name, leaf in sorted(leaves.items()):
        discharge = leaf.get("discharge")
        if not isinstance(discharge, dict) or set(discharge) != {"unit", "record", "file", "functions"}:
            raise ValueError(f"{LEAVES}: {name} must name its upstream discharge (unit, record, file, functions)")
        unit = UNIT.fullmatch(discharge["unit"]) if isinstance(discharge["unit"], str) else None
        functions = discharge["functions"]
        if (unit is None or discharge["record"] != f"{AREAS}/{unit[1]}/evidence.json"
                or not isinstance(discharge["file"], str) or not discharge["file"].endswith(".rs")
                or not isinstance(functions, list) or not functions or functions != sorted(set(functions))
                or not all(isinstance(function, str) and FUNCTION.fullmatch(function) for function in functions)):
            raise ValueError(f"{LEAVES}: {name} has a malformed discharge")
        if name not in relied:
            raise ValueError(f"{LEAVES}: no Verus area selects {name}")
        declared[name] = {"model": leaf["model"], "relied_by": relied[name], **discharge}
    return declared


class Commit:
    """Blobs of one commit in one Git database, read without fetching."""

    def __init__(self, git_dir, revision):
        self.git_dir, self.revision = Path(git_dir), revision
        if self._git("cat-file", "-e", f"{revision}^{{commit}}").returncode != 0:
            raise Unavailable(f"the Logkeeper Git database {git_dir} lacks commit {revision}; fetch the locked commit")

    def _git(self, *args):
        return subprocess.run(["git", "--git-dir", str(self.git_dir), *args], capture_output=True)

    def blob(self, path):
        """The bytes at `path`, or None when the commit holds no file there."""
        spec = f"{self.revision}:{path}"
        if self._git("cat-file", "-e", spec).returncode != 0:
            return None
        kind = self._git("cat-file", "-t", spec)
        if kind.returncode != 0 or kind.stdout.strip() != b"blob":
            return None
        read = self._git("cat-file", "blob", spec)
        if read.returncode != 0:
            raise Unavailable(f"cannot read {spec}: {read.stderr.decode(errors='replace').strip()}")
        return read.stdout


def changed(commit, digests):
    """The listed paths whose bytes at the commit are absent or hash differently, in path order."""
    differing = []
    for path, recorded in sorted(digests.items()):
        data = commit.blob(path)
        if data is None or hashlib.sha256(data).hexdigest() != recorded:
            differing.append(path)
    return differing


def listed(paths):
    shown = ", ".join(paths[:LISTED])
    return shown + (f" and {len(paths) - LISTED} more" if len(paths) > LISTED else "")


def digests(value):
    return (isinstance(value, dict)
            and all(isinstance(path, str) and isinstance(digest, str) and SHA256.fullmatch(digest)
                    for path, digest in value.items()))


def judge(discharge, revision, commit):
    """One assumption's state and detail; `source`, `result` and `premises` come from a readable record."""
    unit, record_path = discharge["unit"], discharge["record"]
    if commit is None:
        return {"state": "unknown", "detail": f"No Logkeeper Git database was supplied; give one holding {revision} to read {record_path}"}
    try:
        data = commit.blob(record_path)
    except Unavailable as error:
        return {"state": "unknown", "detail": str(error)}
    if data is None:
        return {"state": "absent", "detail": f"Logkeeper publishes no {record_path} at {revision}; ask its proof owner to publish a passed run of {unit}"}
    try:
        if len(data) > MAX_RECORD_BYTES:
            raise ValueError("the record exceeds its byte limit")
        record = json.loads(data, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
        if (not isinstance(record, dict) or record.get("schema") != 1
                or not isinstance(record.get("source"), str) or not REVISION.fullmatch(record["source"])
                or not isinstance(record.get("result"), str) or not SHA256.fullmatch(record["result"])
                or not digests(record.get("inputs")) or not record["inputs"]
                or not digests(record.get("toolchain")) or not record["toolchain"]
                or not isinstance(record.get("covers"), list)):
            raise ValueError("it lacks schema 1, source, result, inputs, toolchain or covers")
        premises = record.get("premises", [])
        if not isinstance(premises, list) or not all(isinstance(premise, str) and premise.strip() for premise in premises):
            raise ValueError("its premises are not a list of statements")
    except ValueError as error:
        return {"state": "unknown", "detail": f"{record_path} at {revision} is unreadable: {error}"}
    found = {"source": record["source"], "result": record["result"], "premises": premises}
    try:
        if record.get("unit") != unit:
            return {**found, "state": "conflict", "detail": f"{record_path} at {revision} is a record of {record.get('unit')!r}, not {unit}"}
        if record.get("outcome") == "failed":
            return {**found, "state": "failed", "detail": f"{unit} failed at {record['source']}: {record.get('failure')}"}
        if record.get("outcome") != "passed":
            return {**found, "state": "unsupported", "detail": f"{unit} reports outcome {record.get('outcome')!r}, which discharges nothing"}
        if pins := changed(commit, record["toolchain"]):
            return {**found, "state": "toolchain", "detail": f"{unit} ran at {record['source']}; its toolchain pin {listed(pins)} differs at {revision}: rerun it"}
        if inputs := changed(commit, record["inputs"]):
            return {**found, "state": "stale", "detail": f"{unit} ran at {record['source']}; {listed(inputs)} changed by {revision}: rerun it"}
    except Unavailable as error:
        return {"state": "unknown", "detail": str(error)}
    covered = set()
    for entry in record["covers"]:
        if isinstance(entry, dict) and entry.get("file") == discharge["file"] and isinstance(entry.get("functions"), list):
            covered.update(function for function in entry["functions"] if isinstance(function, str))
    if lacking := [function for function in discharge["functions"] if function not in covered]:
        return {**found, "state": "missing", "detail": f"{unit} covers no control-checked {', '.join(lacking)} in {discharge['file']}"}
    drift = "" if record["source"] == revision else f"; recorded at {record['source']} with every input unchanged"
    return {**found, "state": "current", "detail": f"{unit} passed for {discharge['file']} at {revision}{drift}"}


def assumptions(repository, revision, git_dir=None):
    """One assumption per foreign contract, sorted by contract, judged at the linked Logkeeper `revision`."""
    commit = None
    unavailable = None
    if git_dir is not None:
        try:
            commit = Commit(git_dir, revision)
        except Unavailable as error:
            unavailable = str(error)
    entries = []
    for name, discharge in discharges(repository).items():
        judged = {"state": "unknown", "detail": unavailable} if unavailable else judge(discharge, revision, commit)
        entries.append({
            "contract": name, "relied_by": discharge["relied_by"], "model": discharge["model"],
            "owner": OWNER, "unit": discharge["unit"], "revision": revision, "record": discharge["record"],
            "file": discharge["file"], "functions": discharge["functions"], **judged,
        })
    return entries


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--logkeeper-git", type=Path,
                        help="a Git database holding the Logkeeper commit Cargo.lock pins (for example Cargo's git/db checkout)")
    args = parser.parse_args()
    revision = selected_logkeeper_revision(REPOSITORY)
    for entry in assumptions(REPOSITORY, revision, args.logkeeper_git):
        print(f"{entry['contract']}: {entry['state']}: {entry['detail']}")


if __name__ == "__main__":
    main()
