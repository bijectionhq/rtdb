#!/usr/bin/env python3
"""Judge which Logkeeper contract a release targets, and what Logkeeper attests about it.

RTDB and Logkeeper release on their own. What joins them is the contract version: Logkeeper's `LOG_FORMAT`, the number
that its records, its wire and its stores share and that it moves with every break. Two revisions with one contract
version interoperate, whatever else differs between them.

`rust/release/logkeeper-contract.json` is the one place that states contract versions:

* `linked`: the revision that `Cargo.toml` pins, and its contract version. A test of `rtdb-deploy` compares the version with
  the `LOG_FORMAT` that the linked crate has, and a statement about another revision than the pinned one is refused.
* `keepers_behind`: how many versions a keeper may be behind the linked contract, 0 or 1. The accepted keepers are those
  at N, and at N-1 where it is 1. It is 0 while Logkeeper replaces its formats without a negotiation.
* `revisions`: the contract version of each Logkeeper commit beside the linked one that this release names.
* `attesters`: the SSH public key of each party whose attestations count.

An attestation is one signed JSON document that Logkeeper publishes about a commit:
`{"schema": 1, "contract": N, "revision": <commit>, "outcome": "passed" | "failed", "attester": <name>}`, with its
`ssh-keygen -Y sign` signature under the namespace `logkeeper-contract` beside it as `<file>.sig`.
RTDB checks who signed it, which commit and contract it is about and what it says. It does not ask how Logkeeper came to
it: which prover ran, over which files, is Logkeeper's own matter.
A revision without one is `unattested`. That is told in the manifest and never read as a pass.

`rust/release/logkeeper-reliance.json` and the leaves of `verification/verus/foreign_contracts/leaves.json` name the
functions of the contract that RTDB calls or assumes.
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
NAMESPACE = "logkeeper-contract"
CONTRACT = "rust/release/logkeeper-contract.json"
LEAVES = "verification/verus/foreign_contracts/leaves.json"
AREAS = "verification/verus"
RELIANCE = "rust/release/logkeeper-reliance.json"
SOURCES = "rust/crates/*/src/**/*.rs"
# A path or a use declaration that starts at a Logkeeper crate, up to the end of its names.
KEEPER_PATH = re.compile(r"\blogkeeper_\w+::([\w:]*(?:\{[^;]*)?)")
MAX_ATTESTATION_BYTES = 64 * 1024
REVISION = re.compile(r"[0-9a-f]{40}")
FUNCTION = re.compile(r"[a-z_][a-z0-9_]*")
ATTESTER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
PUBLIC_KEY = re.compile(r"[a-z0-9@.-]+ [A-Za-z0-9+/]+={0,2}")


def unique_fields(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError(f"duplicate Logkeeper selection field {key!r}")
        fields[key] = value
    return fields


def decoded(data):
    return json.loads(data, object_pairs_hook=unique_fields)


def is_version(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def stated(repository):
    """What `logkeeper-contract.json` states, with a well-formed `linked`."""
    statement = decoded((repository / CONTRACT).read_bytes())
    if not isinstance(statement, dict) or set(statement) != {"linked", "keepers_behind", "revisions", "attesters"}:
        raise ValueError(f"{CONTRACT}: must state linked, keepers_behind, revisions and attesters")
    linked = statement["linked"]
    if (not isinstance(linked, dict) or set(linked) != {"revision", "version"} or not isinstance(linked["revision"], str)
            or not REVISION.fullmatch(linked["revision"]) or not is_version(linked["version"])):
        raise ValueError(f"{CONTRACT}: linked is one full commit and its contract version")
    return statement


def linked_contract_ref(repository):
    """The revision whose contract version `logkeeper-contract.json` states as the linked one."""
    return stated(repository)["linked"]["revision"]


class Contract:
    """The contract version that RTDB links, and what `logkeeper-contract.json` decides about other revisions."""

    def __init__(self, repository, linked):
        decided = stated(repository)
        if decided["linked"]["revision"] != linked:
            raise ValueError(f"{CONTRACT}: states the contract of another Logkeeper revision than the linked {linked}")
        self.version = decided["linked"]["version"]
        behind, revisions, attesters = decided["keepers_behind"], decided["revisions"], decided["attesters"]
        if isinstance(behind, bool) or behind not in (0, 1):
            raise ValueError(f"{CONTRACT}: a keeper is at most one contract version behind")
        if not isinstance(revisions, dict) or not all(
                REVISION.fullmatch(revision) and is_version(version) for revision, version in revisions.items()):
            raise ValueError(f"{CONTRACT}: revisions maps a full commit to its contract version")
        if not isinstance(attesters, dict) or not all(
                ATTESTER.fullmatch(name) and isinstance(key, str) and PUBLIC_KEY.fullmatch(key) for name, key in attesters.items()):
            raise ValueError(f"{CONTRACT}: attesters maps a name to one SSH public key")
        if linked in revisions:
            raise ValueError(f"{CONTRACT}: gives the linked revision a second contract version")
        self.oldest_keeper = max(1, self.version - behind)
        self.revisions = {**revisions, linked: self.version}
        self.attesters = attesters

    def of(self, revision):
        if revision not in self.revisions:
            raise ValueError(f"{CONTRACT}: states no contract version for Logkeeper {revision}")
        return self.revisions[revision]

    def same(self, revision, what):
        """`what` has to target the linked contract itself."""
        if (version := self.of(revision)) != self.version:
            raise ValueError(f"{what} targets Logkeeper contract {version}, and RTDB links contract {self.version}")
        return version

    def keeper(self, revision, what):
        """`what` runs beside this release, so its contract has to be one that the linked client accepts."""
        version = self.of(revision)
        if not self.oldest_keeper <= version <= self.version:
            raise ValueError(f"{what} has Logkeeper contract {version}, and this release accepts "
                             f"{self.oldest_keeper} to {self.version}")
        return version


def signed_by(document, signature, attester, key):
    """Whether `attester` signed `document` with `key`."""
    with tempfile.TemporaryDirectory() as directory:
        allowed, signed = Path(directory) / "attesters", Path(directory) / "attestation.sig"
        allowed.write_text(f'{attester} namespaces="{NAMESPACE}" {key}\n')
        signed.write_bytes(signature)
        return subprocess.run(
            ["ssh-keygen", "-Y", "verify", "-f", str(allowed), "-I", attester, "-n", NAMESPACE, "-s", str(signed)],
            input=document, capture_output=True,
        ).returncode == 0


def bounded(path):
    with path.open("rb") as stream:
        data = stream.read(MAX_ATTESTATION_BYTES + 1)
    if len(data) > MAX_ATTESTATION_BYTES:
        raise ValueError(f"{path.name}: is longer than an attestation")
    return data


def attestation(contract, path):
    """The attestation in `path`, once its signature, its contract version and its outcome are checked."""
    path = Path(path)
    document, signature = bounded(path), bounded(path.with_name(path.name + ".sig"))
    claimed = decoded(document)
    if (not isinstance(claimed, dict) or set(claimed) != {"schema", "contract", "revision", "outcome", "attester"}
            or isinstance(claimed["schema"], bool) or claimed["schema"] != 1 or not is_version(claimed["contract"])
            or not isinstance(claimed["revision"], str) or not REVISION.fullmatch(claimed["revision"])
            or claimed["outcome"] not in ("passed", "failed") or not isinstance(claimed["attester"], str)):
        raise ValueError(f"{path.name}: is no Logkeeper contract attestation")
    attester = claimed["attester"]
    if attester not in contract.attesters:
        raise ValueError(f"{path.name}: {CONTRACT} trusts no attester {attester!r}")
    if not signed_by(document, signature, attester, contract.attesters[attester]):
        raise ValueError(f"{path.name}: the signature is not one of {attester}")
    if claimed["contract"] != contract.of(claimed["revision"]):
        raise ValueError(f"{path.name}: attests contract {claimed['contract']} for Logkeeper {claimed['revision']}, "
                         f"and RTDB takes it for {contract.of(claimed['revision'])}")
    if claimed["outcome"] != "passed":
        raise ValueError(f"{path.name}: {attester} attests that Logkeeper {claimed['revision']} does not meet its contract")
    return {"revision": claimed["revision"], "attester": attester, "sha256": hashlib.sha256(document).hexdigest()}


def conformance(contract, revisions, paths=()):
    """What is attested about each revision that the release names, sorted by revision."""
    attested = {}
    for entry in (attestation(contract, path) for path in paths):
        if entry["revision"] not in revisions:
            raise ValueError(f"the release names no Logkeeper {entry['revision']}, which an attestation is about")
        if entry["revision"] in attested:
            raise ValueError(f"Logkeeper {entry['revision']} has two attestations; give one")
        attested[entry["revision"]] = {"attester": entry["attester"], "sha256": entry["sha256"]}
    return [{"revision": revision, "contract": contract.of(revision),
             "state": "attested" if revision in attested else "unattested", **attested.get(revision, {})}
            for revision in sorted(set(revisions))]


def well_formed(source, name, functions):
    """The functions that one claim names. A malformed claim is RTDB's own source error and raises."""
    if (not isinstance(functions, list) or not functions or not all(isinstance(function, str) for function in functions)
            or functions != sorted(set(functions)) or not all(map(FUNCTION.fullmatch, functions))):
        raise ValueError(f"{source}: {name} must name the contract functions it rests on")
    return functions


def foreign(repository):
    """Every foreign contract's functions, with the RTDB Verus units that select it, keyed by contract."""
    relied = {}
    for manifest in sorted((repository / AREAS).glob("*/area.json")):
        for name in json.loads(manifest.read_bytes()).get("foreign_contracts", []):
            relied.setdefault(name, []).append(f"verus/{manifest.parent.name}")
    declared = {}
    for name, leaf in sorted(json.loads((repository / LEAVES).read_bytes()).items()):
        functions = well_formed(LEAVES, name, leaf.get("functions"))
        if name not in relied:
            raise ValueError(f"{LEAVES}: no Verus area selects {name}")
        declared[name] = {"model": leaf["model"], "relied_by": relied[name], "functions": functions}
    return declared


def shipped(repository):
    """Every claim that RTDB's shipped code rests on without a foreign contract, keyed by contract.

    No RTDB proof assumes one, so `relied_by` is empty and `model` is the shipped source that calls the functions.
    """
    declared = {}
    for name, claim in sorted(json.loads((repository / RELIANCE).read_bytes()).items()):
        if (not isinstance(claim, dict) or set(claim) != {"caller", "functions"} or not isinstance(claim["caller"], str)
                or not claim["caller"].startswith("rust/crates/") or not claim["caller"].endswith(".rs")):
            raise ValueError(f"{RELIANCE}: {name} must name exactly its shipped caller and the functions it calls")
        declared[name] = {"model": claim["caller"], "relied_by": [], "functions": well_formed(RELIANCE, name, claim["functions"])}
    return declared


def words(code):
    """Every name `code` holds."""
    return set(re.findall(r"\w+", code))


def path_words(code):
    """Every name `code` writes in a path or use declaration through a Logkeeper crate."""
    return {word for path in KEEPER_PATH.findall(code) for word in words(path)}


def reliance(repository, functions, read=words):
    """The production sources of RTDB whose code names each function, from one pass over `SOURCES`.

    A scan is no observation of reliance: an alias, wrapper, re-export or method that hides the name is not followed.
    `words` also lists a same-named item, `path_words` does not. Files of `tests` modules are left out.
    """
    if not functions:
        return {}
    named = {function: [] for function in functions}
    for path in sorted(repository.glob(SOURCES)):
        relative = path.relative_to(repository)
        if "tests" in relative.parts or relative.name == "tests.rs":
            continue
        for function in read(re.sub(r"//.*", "", path.read_text(encoding="utf-8"))) & named.keys():
            named[function].append(relative.as_posix())
    return named


def relied(named, functions, basis="name-scan"):
    """One contract's part of `reliance`, per file. `complete` is never true: nothing here establishes it."""
    files = {}
    for function in functions:
        for file in named[function]:
            files.setdefault(file, []).append(function)
    return {"basis": basis, "complete": False,
            "files": [{"file": file, "functions": names} for file, names in sorted(files.items())]}


def assumptions(repository):
    """Every claim RTDB makes on the Logkeeper contract with its `reliance`, sorted by contract."""
    declared = {}
    for claims, read, basis in ((foreign(repository), words, "name-scan"), (shipped(repository), path_words, "path-scan")):
        if repeated := claims.keys() & declared.keys():
            raise ValueError(f"{RELIANCE}: {', '.join(sorted(repeated))} is already a foreign contract")
        named = reliance(repository, {function for claim in claims.values() for function in claim["functions"]}, read)
        declared |= {name: {**claim, "reliance": relied(named, claim["functions"], basis)} for name, claim in claims.items()}
    return [{"contract": name, "owner": OWNER, **claim} for name, claim in sorted(declared.items())]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--attestation", type=Path, action="append", default=[],
                        help="A Logkeeper contract attestation, beside its .sig; repeat it for each revision")
    args = parser.parse_args()
    linked = selected_logkeeper_revision(REPOSITORY)
    contract = Contract(REPOSITORY, linked)
    print(f"RTDB links Logkeeper contract {contract.version} and accepts keepers from {contract.oldest_keeper}")
    for entry in conformance(contract, {linked}, args.attestation):
        print(f"{entry['revision']}: contract {entry['contract']}: {entry['state']}")


if __name__ == "__main__":
    main()
