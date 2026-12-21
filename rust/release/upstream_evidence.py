#!/usr/bin/env python3
"""Judge the Logkeeper proof records that RTDB's foreign contracts rest on, at the Logkeeper commit RTDB links.

Each leaf of `verification/verus/foreign_contracts/leaves.json` whose model calls Logkeeper names a `discharge`: the
Logkeeper Verus unit (`verus/<area>`) and the shipped file and functions the unit must cover. The revision is not
stored in the leaf: it is the Logkeeper commit `Cargo.toml` pins and `Cargo.lock` resolves, the code RTDB links.

Records live in Logkeeper's evidence store, the Git ref `refs/logkeeper/evidence`, never in the source tree. The store
is keyed by unit, closure path set `P` and input closure `C`: `<unit>/<P>/paths.json` lists the closure's paths, and
`<unit>/<P>/<C>/<R>/evidence.json` is a sealed schema 2 record with result `R`, beside its SSH signature.
A record applies to the linked commit when the commit's bytes at every listed path hash to `C`, whatever commit it ran
at; a path set that does not list the unit's `area.json` applies to nothing.
It counts only when its bytes are canonical and sealed, it names that unit, closure and inputs and assumes nothing (a
non-empty `assumes` is undefined in schema 2), a principal of `verification/verus/evidence-signers` at the linked
commit signed it, its cases are complete for `area.json` there, and its toolchain pin is the commit's. This mirrors
Logkeeper's reference `verification/verus/run.py` `judge`. Everything is read from a supplied Git database (`git`,
`ssh-keygen`); nothing is fetched, and the store commit read is reported.

A record state says no counted record of the unit applies, never that a claim failed:
`unknown` (no Git database, it lacks the commit or the store, or a read or `ssh-keygen` failed) · `absent` (the store
holds no record of the unit) · `stale` (records exist only for closures the commit's bytes differ from) · `toolchain`
(records of the closure ran on another pin) · `partial` (their cases are incomplete) · `untrusted` (no evidence signer
at the commit signed them) · `unreadable` (their bytes break the store's format or seal) · `conflict` (counted records
both passed and failed).
A claim state judges the counted records:
`failed` (all failed) · `missing` (they passed but do not cover every named function of the named file) · `premised`
(they passed and cover every named function, but state premises they leave to RTDB as caller) · `current` (they passed,
cover every named function and leave no premise).
A premise is discharged only by a cited caller claim that states it, and no leaf cites one, so a premised unit never
discharges (Bijection `Transition.Assumption.uncited`, `AdmissionPremise.published_overclaims`).
RTDB's own Verus evidence never discharges an upstream assumption.
"""

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from build import selected_logkeeper_revision
from release_support import REPOSITORY

OWNER = "https://github.com/bijectionhq/logkeeper.git"
STORE = "refs/logkeeper/evidence"
SIGNERS = "verification/verus/evidence-signers"
NAMESPACE = "logkeeper-evidence"
PIN = "verification/verus/toolchain.json"
LEAVES = "verification/verus/foreign_contracts/leaves.json"
AREAS = "verification/verus"
MAX_RECORD_BYTES = 1024 * 1024
REVISION = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
UNIT = re.compile(r"verus/([a-z0-9_]+)")
FUNCTION = re.compile(r"[a-z_][a-z0-9_]*")
CASE = re.compile(r"[a-zA-Z0-9_-]+")
RECORD_STATES = ("unknown", "absent", "stale", "toolchain", "partial", "untrusted", "unreadable", "conflict")
CLAIM_STATES = ("failed", "missing", "premised", "current")
# When no record counts, the state names the nearest miss: the first of these any applying record reached.
REFUSALS = ("toolchain", "partial", "untrusted", "unreadable")


class Unavailable(Exception):
    """The Logkeeper commit or its evidence store cannot be read here, so nothing about a record is known."""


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
        if not isinstance(discharge, dict) or set(discharge) != {"unit", "file", "functions"}:
            raise ValueError(f"{LEAVES}: {name} must name its upstream discharge (unit, file, functions)")
        functions = discharge["functions"]
        if (not isinstance(discharge["unit"], str) or UNIT.fullmatch(discharge["unit"]) is None
                or not isinstance(discharge["file"], str) or not discharge["file"].endswith(".rs")
                or not isinstance(functions, list) or not functions or functions != sorted(set(functions))
                or not all(isinstance(function, str) and FUNCTION.fullmatch(function) for function in functions)):
            raise ValueError(f"{LEAVES}: {name} has a malformed discharge")
        if name not in relied:
            raise ValueError(f"{LEAVES}: no Verus area selects {name}")
        declared[name] = {"model": leaf["model"], "relied_by": relied[name], **discharge}
    return declared


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    """Logkeeper's canonical JSON (`verification/verus/run.py`): sorted keys, `,` and `:` separators, ASCII escapes."""
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def reject_constant(value):
    raise ValueError(f"it holds the non-JSON constant {value}")


class Logkeeper:
    """One Logkeeper Git database: the linked commit's blobs and the evidence store at one store commit, read
    without fetching."""

    def __init__(self, git_dir, revision):
        self.git_dir, self.revision = Path(git_dir), revision
        if self._git("cat-file", "-e", f"{revision}^{{commit}}").returncode != 0:
            raise Unavailable(f"the Logkeeper Git database {git_dir} lacks commit {revision}; fetch the locked commit")
        store = self._git("rev-parse", "--verify", "--quiet", f"{STORE}^{{commit}}")
        if store.returncode != 0:
            raise Unavailable(f"the Logkeeper Git database {git_dir} lacks {STORE}; fetch {STORE}:{STORE}")
        self.store = store.stdout.decode().strip()

    def _git(self, *args):
        return subprocess.run(["git", "--git-dir", str(self.git_dir), *args], capture_output=True)

    def _object(self, spec):
        if self._git("cat-file", "-e", spec).returncode != 0:
            return None
        kind = self._git("cat-file", "-t", spec)
        if kind.returncode != 0 or kind.stdout.strip() != b"blob":
            return None
        read = self._git("cat-file", "blob", spec)
        if read.returncode != 0:
            raise Unavailable(f"cannot read {spec}: {read.stderr.decode(errors='replace').strip()}")
        return read.stdout

    def blob(self, path):
        """The bytes at `path` in the linked commit, or None when it holds no file there."""
        return self._object(f"{self.revision}:{path}")

    def stored(self, path):
        """The bytes at `path` in the evidence store, or None."""
        return self._object(f"{self.store}:{path}")

    def directories(self, path):
        """The names of the store's directories directly under `path`, sorted; none when it holds no such tree."""
        listed = self._git("ls-tree", "-z", f"{self.store}:{path}")
        if listed.returncode != 0:
            return []
        names = []
        for line in listed.stdout.split(b"\0"):
            meta, _, name = line.partition(b"\t")
            if meta.split(b" ")[1:2] == [b"tree"]:
                names.append(name.decode(errors="replace"))
        return sorted(names)

    def signer(self, data, signature, signers):
        """The principal of the `signers` file whose signature over `data` verifies in the evidence namespace, or None."""
        with tempfile.TemporaryDirectory() as directory:
            allowed, sig = Path(directory) / "allowed_signers", Path(directory) / "evidence.json.sig"
            allowed.write_bytes(signers)
            sig.write_bytes(signature)
            try:
                found = subprocess.run(["ssh-keygen", "-Y", "find-principals", "-f", str(allowed), "-s", str(sig)],
                                       capture_output=True)
                principals = re.split(r"[\s,]+", found.stdout.decode(errors="replace")) if found.returncode == 0 else []
                for principal in principals:
                    if principal and subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(allowed), "-I", principal,
                                                     "-n", NAMESPACE, "-s", str(sig)], input=data,
                                                    capture_output=True).returncode == 0:
                        return principal
            except OSError as error:
                raise Unavailable(f"cannot run ssh-keygen to check evidence signatures: {error}") from error
        return None


def digests(value):
    return (isinstance(value, dict) and bool(value)
            and all(isinstance(path, str) and isinstance(digest, str) and SHA256.fullmatch(digest)
                    for path, digest in value.items()))


def closures(logkeeper, unit):
    """Each `(P, C, inputs, area)` of the unit whose `paths.json` hashes to `P`, lists the unit's `area.json`, and
    names only paths the linked commit holds: `inputs` maps each to the SHA-256 of its bytes there, `C` is the
    digest of `inputs`, and `area` is the `area.json` bytes there. Any other path set applies to nothing."""
    area_json = f"{AREAS}/{UNIT.fullmatch(unit)[1]}/area.json"
    applying = []
    for pathset in logkeeper.directories(unit):
        data = logkeeper.stored(f"{unit}/{pathset}/paths.json")
        try:
            paths = json.loads(data) if data is not None and sha(data) == pathset else None
        except ValueError:
            paths = None
        if not isinstance(paths, list) or not all(isinstance(path, str) for path in paths) or area_json not in paths:
            continue
        blobs = {path: logkeeper.blob(path) for path in paths}
        if all(blob is not None for blob in blobs.values()):
            inputs = {path: sha(blob) for path, blob in blobs.items()}
            applying.append((pathset, sha(canonical(inputs)), inputs, blobs[area_json]))
    return applying


def complete(record, area):
    """Whether the record's cases are the area's: `baseline` then every control in order when it passed, that
    sequence's prefix ending at the failed case when it failed. None when `area` is no area declaration."""
    try:
        expected = ["baseline", *json.loads(area)["controls"]]
    except (TypeError, ValueError, KeyError):
        return None
    names = [case.get("name") if isinstance(case, dict) else None for case in record["cases"]]
    if record["outcome"] == "passed":
        return names == expected
    failure = record.get("failure")
    return (bool(names) and names == expected[:len(names)]
            and isinstance(failure, dict) and failure.get("case") == names[-1])


def counted(logkeeper, unit, pathset, closure, inputs, area, result, pin):
    """`(record, signer, None)` for the record at `<unit>/<P>/<C>/<R>` when it counts at the linked commit, else
    `(None, None, refusal)`."""
    location = f"{unit}/{pathset}/{closure}/{result}"
    data = logkeeper.stored(f"{location}/evidence.json")
    try:
        if data is None or len(data) > MAX_RECORD_BYTES:
            raise ValueError("no record of bounded size")
        record = json.loads(data, parse_constant=reject_constant)
        if not isinstance(record, dict) or canonical(record) != data:
            raise ValueError("not canonical JSON")
        body = {key: value for key, value in record.items() if key != "result"}
        observed = record.get("observed", {})
        if (record.get("schema") != 2 or record.get("result") != result or sha(canonical(body)) != result
                or record.get("unit") != unit or record.get("closure") != closure or record.get("inputs") != inputs
                or record.get("outcome") not in ("passed", "failed") or record.get("assumes", []) != []
                or not isinstance(record.get("source"), str) or not REVISION.fullmatch(record["source"])
                or not digests(record.get("toolchain")) or not isinstance(record.get("covers"), list)
                or not isinstance(record.get("cases"), list) or not isinstance(observed, dict)
                or not all(value is None or isinstance(value, str) for value in observed.values())):
            raise ValueError("not a sealed schema 2 record of this unit and closure")
        premises = record.get("premises", [])
        if not isinstance(premises, list) or not all(isinstance(premise, str) and premise.strip() for premise in premises):
            raise ValueError("its premises are not a list of statements")
    except ValueError:
        return None, None, "unreadable"
    signature, signers = logkeeper.stored(f"{location}/evidence.json.sig"), logkeeper.blob(SIGNERS)
    signer = None if signature is None or signers is None else logkeeper.signer(data, signature, signers)
    if signer is None:
        return None, None, "untrusted"
    whole = complete(record, area)
    if not whole:
        return None, None, "unreadable" if whole is None else "partial"
    if record["toolchain"] != {PIN: pin}:
        return None, None, "toolchain"
    return record, signer, None


REFUSED = {
    "toolchain": "records of {unit} for this closure ran on another {pin} than {revision} pins: rerun it",
    "partial": "records of {unit} for this closure lack cases its area.json at {revision} declares: rerun it",
    "untrusted": "no record of {unit} for this closure is signed by a principal of {signers} at {revision}{why}",
    "unreadable": "records of {unit} for this closure break the store's format or seal: ask Logkeeper's proof owner to republish it",
}


def covered(records, file):
    """The functions every record covers with a negative control in `file`."""
    sets = []
    for record in records:
        functions = set()
        for entry in record["covers"]:
            if isinstance(entry, dict) and entry.get("file") == file and isinstance(entry.get("functions"), list):
                functions.update(function for function in entry["functions"] if isinstance(function, str))
        sets.append(functions)
    return set.intersection(*sets)


def assess(logkeeper, discharge, revision):
    unit = discharge["unit"]
    if not logkeeper.directories(unit):
        return {"state": "absent", "detail": f"Logkeeper's evidence store {logkeeper.store} holds no record of {unit}; ask its proof owner to publish a passed run"}
    pin = logkeeper.blob(PIN)
    records, refusals = [], set()
    for pathset, closure, inputs, area in closures(logkeeper, unit):
        for result in logkeeper.directories(f"{unit}/{pathset}/{closure}"):
            record, signer, refusal = (None, None, "unreadable") if not SHA256.fullmatch(result) else counted(
                logkeeper, unit, pathset, closure, inputs, area, result, None if pin is None else sha(pin))
            if record is not None:
                records.append((record, {"source": record["source"], "result": result, "paths": pathset,
                                         "closure": closure, "signer": signer,
                                         "observed": {tool: value for tool, value in record.get("observed", {}).items() if value is not None}}))
            else:
                refusals.add(refusal)
    if not records:
        if refusal := next((name for name in REFUSALS if name in refusals), None):
            why = "" if logkeeper.blob(SIGNERS) is not None else "; it names no signer: the Logkeeper owner must commit the verification machine's key"
            return {"state": refusal, "detail": REFUSED[refusal].format(unit=unit, revision=revision, pin=PIN, signers=SIGNERS, why=why)}
        return {"state": "stale", "detail": f"Logkeeper holds records of {unit} only for input closures whose bytes differ at {revision}: rerun it there or link a Logkeeper commit a record covers"}
    listed = sorted((entry for _, entry in records), key=lambda entry: entry["result"])
    outcomes = sorted({record["outcome"] for record, _ in records})
    checked = "; ".join(f"{record['outcome']} at {entry['source']} by {entry['signer']}" for record, entry in records)
    if len(outcomes) > 1:
        return {"state": "conflict", "detail": f"signed records of {unit} at {revision} disagree: {checked}"}
    premises = []
    for record, _ in records:
        premises.extend(premise for premise in record.get("premises", []) if premise not in premises)
    found = {"records": listed, "premises": premises, "toolchain": sha(pin)}
    if outcomes == ["failed"]:
        failures = "; ".join(str(record.get("failure")) for record, _ in records)
        return {**found, "state": "failed", "detail": f"{unit} failed: {checked}; {failures}"}
    lacking = [name for name in discharge["functions"]
               if name not in covered([record for record, _ in records], discharge["file"])]
    if lacking:
        return {**found, "state": "missing", "detail": f"{unit} covers no control-checked {', '.join(lacking)} in {discharge['file']}"}
    if premises:
        return {**found, "state": "premised", "detail": f"{unit} passed for {discharge['file']} at {revision} only under "
                f"premises it leaves to RTDB, which no RTDB claim meets: {'; '.join(premises)}"}
    return {**found, "state": "current", "detail": f"{unit} passed for {discharge['file']} at {revision}: {checked}"}


def judge(logkeeper, discharge, revision):
    """One assumption's state at `revision`. A claim state carries every counted record with its verified signer and
    attested `observed` toolchain, the records' `premises`, and the declared `toolchain` pin digest they ran on."""
    try:
        return assess(logkeeper, discharge, revision)
    except Unavailable as error:
        return {"state": "unknown", "detail": str(error)}


def account(repository, revision, git_dir=None):
    """The evidence store commit read (`{"ref": STORE}` alone when none was) and one assumption per foreign
    contract, sorted by contract, judged at the linked Logkeeper `revision`."""
    logkeeper, unavailable = None, None
    if git_dir is None:
        unavailable = f"No Logkeeper Git database was supplied; give one holding {revision} and {STORE}"
    else:
        try:
            logkeeper = Logkeeper(git_dir, revision)
        except Unavailable as error:
            unavailable = str(error)
    entries = []
    for name, discharge in discharges(repository).items():
        state = {"state": "unknown", "detail": unavailable} if logkeeper is None else judge(logkeeper, discharge, revision)
        entries.append({
            "contract": name, "relied_by": discharge["relied_by"], "model": discharge["model"],
            "owner": OWNER, "unit": discharge["unit"], "revision": revision,
            "file": discharge["file"], "functions": discharge["functions"], **state,
        })
    evidence = {"ref": STORE} if logkeeper is None else {"ref": STORE, "commit": logkeeper.store}
    return {"evidence": evidence, "assumptions": entries}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--logkeeper-git", type=Path,
                        help=f"a Git database holding the Logkeeper commit Cargo.lock pins and {STORE}")
    args = parser.parse_args()
    revision = selected_logkeeper_revision(REPOSITORY)
    judged = account(REPOSITORY, revision, args.logkeeper_git)
    print(f"{STORE}: {judged['evidence'].get('commit', 'not read')}")
    for entry in judged["assumptions"]:
        print(f"{entry['contract']}: {entry['state']}: {entry['detail']}")


if __name__ == "__main__":
    main()
