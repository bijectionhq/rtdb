#!/usr/bin/env python3
"""Judge the Logkeeper proof records that RTDB's foreign contracts rest on, at the Logkeeper commit RTDB links.

Each leaf of `verification/verus/foreign_contracts/leaves.json` whose model calls Logkeeper names a `discharge`: the
Logkeeper Verus unit (`verus/<area>`) and the shipped file and functions the unit must cover. The revision is not
stored in the leaf: it is the Logkeeper commit `Cargo.toml` pins and `Cargo.lock` resolves, the code RTDB links.

Records live in Logkeeper's evidence store, the Git ref `refs/logkeeper/evidence`, never in the source tree. The store
is keyed by unit, closure path set `P` and input closure `C`: `<unit>/<P>/paths.json` lists the closure's paths, and
`<unit>/<P>/<C>/<R>/evidence.json` is a sealed schema 2 record with result `R`, beside its SSH signature. A record
applies to the linked commit when the commit's bytes at every listed path hash to `C`, whatever commit it ran at.
It counts only when its bytes are canonical and sealed, it names that unit, closure and inputs, a principal of
`verification/verus/evidence-signers` at the linked commit signed it, its cases are complete for `area.json`, and its
toolchain pin is the commit's. Everything is read from a supplied Git database (`git`, `ssh-keygen`); nothing is
fetched, and the store commit read is reported.

A record state says no counted record of the unit applies, never that a claim failed:
`unknown` (no Git database, it lacks the commit or the store, or a read failed) · `absent` (the store holds no record
of the unit) · `stale` (records exist only for closures the commit's bytes differ from) · `toolchain` (records of the
closure ran on another pin) · `partial` (their cases are incomplete) · `untrusted` (no evidence signer at the commit
signed them) · `unreadable` (their bytes break the store's format or seal) · `conflict` (counted records disagree, or
assumed units form a cycle).
A claim state judges the counted records:
`failed` (all failed) · `missing` (they passed but do not cover every named function of the named file) · `assumes` (a
unit they assume, transitively, is not `current`) · `current` (they passed, cover every named function, and every
assumed unit is current).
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
CLAIM_STATES = ("failed", "missing", "assumes", "current")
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

    def signed(self, data, signature, signers):
        """Whether a principal of the `signers` file signed `data` in the evidence namespace."""
        with tempfile.TemporaryDirectory() as directory:
            allowed, sig = Path(directory) / "allowed_signers", Path(directory) / "evidence.json.sig"
            allowed.write_bytes(signers)
            sig.write_bytes(signature)
            try:
                found = subprocess.run(["ssh-keygen", "-Y", "find-principals", "-f", str(allowed), "-s", str(sig)],
                                       capture_output=True)
                for principal in found.stdout.decode(errors="replace").split() if found.returncode == 0 else []:
                    verified = subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(allowed), "-I", principal,
                                               "-n", NAMESPACE, "-s", str(sig)], input=data, capture_output=True)
                    if verified.returncode == 0:
                        return True
            except OSError as error:
                raise Unavailable(f"cannot run ssh-keygen to check evidence signatures: {error}") from error
        return False


def digests(value):
    return (isinstance(value, dict) and bool(value)
            and all(isinstance(path, str) and isinstance(digest, str) and SHA256.fullmatch(digest)
                    for path, digest in value.items()))


def closures(logkeeper, unit):
    """`(applying, unreadable)`: each `(P, C)` of the unit whose listed paths all exist at the linked commit, with
    `C` the digest of their bytes there, and the count of path sets whose `paths.json` is malformed."""
    applying, unreadable = [], 0
    for pathset in logkeeper.directories(unit):
        data = logkeeper.stored(f"{unit}/{pathset}/paths.json")
        try:
            paths = json.loads(data) if data is not None and sha(data) == pathset else None
        except ValueError:
            paths = None
        if (not isinstance(paths, list) or not paths or not all(isinstance(path, str) for path in paths)
                or paths != sorted(set(paths)) or canonical(paths) != data):
            unreadable += 1
            continue
        inputs = {}
        for path in paths:
            if (blob := logkeeper.blob(path)) is None:
                break
            inputs[path] = sha(blob)
        else:
            applying.append((pathset, sha(canonical(inputs)), inputs))
    return applying, unreadable


def complete(record, area):
    """Whether the record's cases are the area's: `baseline` then every control in order when it passed, that
    sequence's prefix ending at the failed case when it failed."""
    try:
        expected = ["baseline", *json.loads(area)["controls"]]
    except (TypeError, ValueError, KeyError):
        return False
    names = [case.get("name") if isinstance(case, dict) else None for case in record["cases"]]
    if record["outcome"] == "passed":
        return names == expected
    failure = record.get("failure")
    return (bool(names) and names == expected[:len(names)]
            and isinstance(failure, dict) and failure.get("case") == names[-1])


def counted(logkeeper, unit, pathset, closure, inputs, result, pin):
    """The record at `<unit>/<P>/<C>/<R>` when it counts at the linked commit, else the refusal it reaches."""
    location = f"{unit}/{pathset}/{closure}/{result}"
    data = logkeeper.stored(f"{location}/evidence.json")
    try:
        if data is None or len(data) > MAX_RECORD_BYTES:
            raise ValueError("no record of bounded size")
        record = json.loads(data, parse_constant=reject_constant)
        if not isinstance(record, dict) or canonical(record) != data:
            raise ValueError("not canonical JSON")
        body = {key: value for key, value in record.items() if key != "result"}
        if (record.get("schema") != 2 or record.get("result") != result or sha(canonical(body)) != result
                or record.get("unit") != unit or record.get("closure") != closure or record.get("inputs") != inputs
                or not isinstance(record.get("source"), str) or not REVISION.fullmatch(record["source"])
                or record.get("outcome") not in ("passed", "failed")
                or not digests(record.get("toolchain")) or set(record["toolchain"]) != {PIN}
                or not isinstance(record.get("covers"), list) or not isinstance(record.get("cases"), list)):
            raise ValueError("not a sealed schema 2 record of this unit and closure")
        premises = record.get("premises", [])
        if not isinstance(premises, list) or not all(isinstance(premise, str) and premise.strip() for premise in premises):
            raise ValueError("its premises are not a list of statements")
        assumed = record.get("assumes", [])
        if (not isinstance(assumed, list) or not all(isinstance(name, str) and UNIT.fullmatch(name) for name in assumed)
                or assumed != sorted(set(assumed)) or unit in assumed):
            raise ValueError("its assumes is not a sorted list of distinct other verus/<area> units")
    except ValueError:
        return None, "unreadable"
    signature, signers = logkeeper.stored(f"{location}/evidence.json.sig"), logkeeper.blob(SIGNERS)
    if signature is None or signers is None or not logkeeper.signed(data, signature, signers):
        return None, "untrusted"
    if not complete(record, logkeeper.blob(f"{AREAS}/{UNIT.fullmatch(unit)[1]}/area.json")):
        return None, "partial"
    if record["toolchain"][PIN] != pin:
        return None, "toolchain"
    return record, None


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


def assess(logkeeper, unit, revision, discharge, judged, reached):
    if not logkeeper.directories(unit):
        return {"state": "absent", "detail": f"Logkeeper's evidence store {logkeeper.store} holds no record of {unit}; ask its proof owner to publish a passed run"}
    applying, malformed = closures(logkeeper, unit)
    pin = logkeeper.blob(PIN)
    records, refusals = [], set()
    for pathset, closure, inputs in applying:
        for result in logkeeper.directories(f"{unit}/{pathset}/{closure}"):
            record, refusal = (None, "unreadable") if not SHA256.fullmatch(result) else counted(
                logkeeper, unit, pathset, closure, inputs, result, None if pin is None else sha(pin))
            if record is not None:
                records.append({**record, "paths": pathset})
            else:
                refusals.add(refusal)
    if not records:
        if refusal := next((name for name in REFUSALS if name in refusals), None):
            why = "" if logkeeper.blob(SIGNERS) is not None else "; it names no signer: the Logkeeper owner must commit the verification machine's key"
            return {"state": refusal, "detail": REFUSED[refusal].format(unit=unit, revision=revision, pin=PIN, signers=SIGNERS, why=why)}
        if malformed and not applying:
            return {"state": "unreadable", "detail": f"{malformed} closure path set(s) of {unit} in the store are malformed and none other applies at {revision}"}
        return {"state": "stale", "detail": f"Logkeeper holds records of {unit} only for input closures whose bytes differ at {revision}: rerun it there"}
    outcomes = sorted({record["outcome"] for record in records})
    listed = sorted(({"source": record["source"], "result": record["result"], "paths": record["paths"],
                      "closure": record["closure"]} for record in records), key=lambda entry: entry["result"])
    if len(outcomes) > 1:
        return {"state": "conflict", "detail": f"counted records of {unit} at {revision} both passed and failed: " + ", ".join(entry["result"] for entry in listed)}
    premises = []
    for record in records:
        premises.extend(premise for premise in record.get("premises", []) if premise not in premises)
    found = {"records": listed, "premises": premises, "toolchain": sha(pin)}
    if outcomes == ["failed"]:
        first = records[0]
        return {**found, "state": "failed", "detail": f"{unit} failed at {first['source']}: {first.get('failure')}"}
    if discharge is not None and (lacking := [name for name in discharge["functions"] if name not in covered(records, discharge["file"])]):
        return {**found, "state": "missing", "detail": f"{unit} covers no control-checked {', '.join(lacking)} in {discharge['file']}"}
    assumed, held = {}, None
    for name in sorted({name for record in records for name in record.get("assumes", [])}):
        upstream = judge_unit(logkeeper, name, revision, None, judged, (*reached, unit))
        for entry in [{"unit": name, "state": upstream["state"], **({"records": upstream["records"]} if "records" in upstream else {})},
                      *upstream.get("assumes", [])]:
            if entry["unit"] != unit:
                assumed.setdefault(entry["unit"], entry)
        if held is None and upstream["state"] != "current":
            held = name, upstream
    if assumed:
        found["assumes"] = [assumed[name] for name in sorted(assumed)]
    if held is not None:
        return {**found, "state": "assumes", "detail": f"{unit} passed but assumes {held[0]}, which is {held[1]['state']}: {held[1]['detail']}"}
    sources = sorted({entry["source"] for entry in listed})
    drift = "" if sources == [revision] else f"; run at {', '.join(sources)} over the same closure bytes"
    subject = discharge["file"] if discharge is not None else "its closure"
    return {**found, "state": "current", "detail": f"{unit} passed for {subject} at {revision}{drift}"}


def judge_unit(logkeeper, unit, revision, discharge, judged, reached=()):
    """`unit`'s state at `revision`, memoised in `judged` for assumed units. With a `discharge`, the records must also
    cover its file's functions. Every unit they assume is judged the same way; `reached` is the chain here."""
    if unit in reached:
        return {"state": "conflict", "detail": f"Logkeeper's records assume each other in a cycle: {' -> '.join((*reached, unit))}"}
    if discharge is None and unit in judged:
        return judged[unit]
    try:
        result = assess(logkeeper, unit, revision, discharge, judged, reached)
    except Unavailable as error:
        result = {"state": "unknown", "detail": str(error)}
    if discharge is None:
        judged[unit] = result
    return result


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
    judged, entries = {}, []
    for name, discharge in discharges(repository).items():
        state = ({"state": "unknown", "detail": unavailable} if logkeeper is None
                 else judge_unit(logkeeper, discharge["unit"], revision, discharge, judged))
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
