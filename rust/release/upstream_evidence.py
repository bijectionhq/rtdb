#!/usr/bin/env python3
"""Judge the Logkeeper proof records that RTDB's foreign contracts rest on, at the Logkeeper commit RTDB links.

Each leaf of `verification/verus/foreign_contracts/leaves.json` whose model calls Logkeeper names a `discharge`: the
Logkeeper Verus unit (`verus/<area>`) and the shipped file and functions the unit must cover. The revision is not
stored in the leaf: it is the Logkeeper commit `Cargo.toml` pins and `Cargo.lock` resolves, the code RTDB links.

Records live in Logkeeper's evidence store, the tree of the Git ref `refs/logkeeper/evidence`, never in the source
tree. `head` names the current signed statement `history/<H>/statement.json`. That statement names its ancestors and,
per unit, digests every admission and withdrawal they made, so one signature makes the unit's listing complete.
A schema 3 record `<unit>/<P>/<C>/<R>/evidence.json` is keyed by its closure path set `P`, input closure `C` and
result `R`; `admitted/<H>` and `withdrawn/<H>` beside it name the statements that added and retracted it.
A record applies to the linked commit when the commit's bytes at every path of `P` hash to `C`, whatever commit it ran
at. This mirrors Logkeeper's reference `verification/verus/run.py`, and also compares a pass's attested tools with the
pin. Everything is read from a supplied Git database (`git`, `ssh-keygen`); nothing is fetched.

The evidence signers are read at the trust revision, which `rust/release/logkeeper-evidence.json` pins apart from the
linked commit so that a rotated or removed key is seen; null means the linked commit. A signature is judged at its
statement's own time and never at the wall clock.
The history must hold every retained checkpoint `{genesis, head}`: the reviewed one in that file, the previous
release's, and Logkeeper's own at the trust revision. With none, loss before this read cannot be detected.
The head's signer is trusted to have carried its ancestors' records forward; only Logkeeper's own full audit
(`run.py --retain`), which writes a checkpoint, replays that.

Trust is asymmetric. A passed record counts when a statement that admitted it verifies now and none withdrew it; a
failed record counts whoever admitted it, until a signer trusted now withdraws it.

A record state discharges nothing and never says that a claim failed:
`unknown` (no Git database, it lacks a commit or the store, or a read or `ssh-keygen` failed) · `unreadable` (the
head, a statement or a record breaks the format) · `truncated` (what is stored is not what the history signed) ·
`untrusted` (no evidence signer signed the head, or admitted the unit's passes) · `rewound` (the history lacks a
retained checkpoint) · `absent` (the history admits no record of the unit) · `stale` (only for closures the commit's
bytes differ from) · `toolchain` (on another pin or other tools) · `partial` (cases are missing) · `withdrawn` ·
`conflict` (counted records both passed and failed).
A claim state judges the counted records:
`failed` (all failed) · `missing` (they passed but do not cover every named function of the named file) · `premised`
(they passed and cover every named function, but state a premise on one that they leave to RTDB as caller) · `current`
(they passed, cover every named function and leave no premise on one).
A premise is discharged only by a cited caller claim that states it, and no leaf cites one, so a premised unit never
discharges (Bijection `Transition.Assumption.uncited`, `AdmissionPremise.published_overclaims`).
RTDB's own Verus evidence never discharges an upstream assumption.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from build import selected_logkeeper_revision
from release_support import REPOSITORY

OWNER = "https://github.com/bijectionhq/logkeeper.git"
STORE = "refs/logkeeper/evidence"
SIGNERS = "verification/verus/evidence-signers"
CHECKPOINT = "verification/verus/evidence-checkpoint.json"
NAMESPACE = "logkeeper-evidence"
PIN = "verification/verus/toolchain.json"
LEAVES = "verification/verus/foreign_contracts/leaves.json"
AREAS = "verification/verus"
RETAINED = "rust/release/logkeeper-evidence.json"
SOURCES = "rust/crates/*/src/**/*.rs"
MAX_RECORD_BYTES = 1024 * 1024
REVISION = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
UNIT = re.compile(r"verus/([a-z0-9_]+)")
LOCATION = re.compile(r"verus/[a-z0-9_]+(?:/[0-9a-f]{64}){3}")
FUNCTION = re.compile(r"[a-z_][a-z0-9_]*")
CASE = re.compile(r"[a-zA-Z0-9_-]+")
PRINCIPAL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._@+-]*")
WINDOW = re.compile(r'valid-(?:after|before)="?([^",\s]*)', re.IGNORECASE)
STATEMENT = {"schema", "genesis", "predecessors", "ancestors", "units", "admitted", "withdrawn", "signer", "time"}
CLAIM_STATES = ("failed", "missing", "premised", "current")
# Only over these is anything judged, and only these move the checkpoint.
SOUND_HISTORIES = ("first-contact", "extends")
# When no record counts, the state names the first of these that refused an applying record.
REFUSALS = ("toolchain", "partial", "withdrawn", "untrusted")


class Unavailable(Exception):
    """A Logkeeper commit or its evidence store cannot be read here, so nothing about a record is known."""


class Refused(Exception):
    """What the store holds cannot be judged: `state` names why, and no record of it is carried."""

    def __init__(self, state, detail):
        super().__init__(detail)
        self.state = state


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


def reliance(repository, functions):
    """The production sources of RTDB whose code names each function, from one pass over `SOURCES`.

    A name scan is no observation of reliance: a same-named item is listed, and an alias, wrapper or method that hides
    the name is not followed. Files of `tests` modules are left out.
    """
    if not functions:
        return {}
    word = re.compile(r"\b(?:" + "|".join(sorted(functions)) + r")\b")
    named = {function: [] for function in functions}
    for path in sorted(repository.glob(SOURCES)):
        relative = path.relative_to(repository)
        if "tests" in relative.parts or relative.name == "tests.rs":
            continue
        code = re.sub(r"//.*", "", path.read_text(encoding="utf-8"))
        for function in set(word.findall(code)):
            named[function].append(relative.as_posix())
    return named


def relied(named, functions):
    """One contract's part of `reliance`, per file. `complete` is never true: nothing here establishes it."""
    files = {}
    for function in functions:
        for file in named[function]:
            files.setdefault(file, []).append(function)
    return {"basis": "name-scan", "complete": False,
            "files": [{"file": file, "functions": names} for file, names in sorted(files.items())]}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    """Logkeeper's canonical JSON (`verification/verus/run.py`): sorted keys, `,` and `:` separators, ASCII escapes."""
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def reject_constant(value):
    raise ValueError(f"it holds the non-JSON constant {value}")


def decoded(data, what):
    """The object whose canonical bytes are `data`."""
    if data is None or len(data) > MAX_RECORD_BYTES:
        raise ValueError(f"{what} is missing or exceeds {MAX_RECORD_BYTES} bytes")
    value = json.loads(data, parse_constant=reject_constant)
    if not isinstance(value, dict) or canonical(value) != data:
        raise ValueError(f"{what} is not canonical JSON")
    return value


def digests(value):
    return (isinstance(value, dict) and bool(value)
            and all(isinstance(path, str) and isinstance(digest, str) and SHA256.fullmatch(digest)
                    for path, digest in value.items()))


def texts(value):
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def named_digests(value):
    """Whether `value` is a sorted list of distinct SHA-256 names."""
    return texts(value) and value == sorted(set(value)) and all(SHA256.fullmatch(name) for name in value)


def checkpoint(value, source):
    """The `{genesis, head}` a reader retained, or None when both are null."""
    if isinstance(value, dict) and set(value) == {"genesis", "head"}:
        if value["genesis"] is None and value["head"] is None:
            return None
        if all(isinstance(name, str) and SHA256.fullmatch(name) for name in value.values()):
            return value
    raise ValueError(f"{source} must retain a genesis and a head statement digest, or null for both")


def retained_evidence(repository):
    """RTDB's reviewed `(trust revision or None, checkpoint or None)`. A malformed one is RTDB's own source error."""
    pinned = json.loads((repository / RETAINED).read_bytes())
    if not isinstance(pinned, dict) or set(pinned) != {"trust_revision", "checkpoint"}:
        raise ValueError(f"{RETAINED} must name exactly a trust_revision and a checkpoint")
    trust = pinned["trust_revision"]
    if trust is not None and (not isinstance(trust, str) or REVISION.fullmatch(trust) is None):
        raise ValueError(f"{RETAINED}: trust_revision must be a full Logkeeper commit or null")
    return trust, checkpoint(pinned["checkpoint"], RETAINED)


class Logkeeper:
    """One Logkeeper Git database: the linked commit's blobs, the trust revision's signers and the evidence store at one
    store commit, read without fetching."""

    def __init__(self, git_dir, revision, trust=None):
        self.git_dir, self.revision, self.trust = Path(git_dir), revision, trust or revision
        for commit in dict.fromkeys((self.revision, self.trust)):
            if self._git("cat-file", "-e", f"{commit}^{{commit}}").returncode != 0:
                raise Unavailable(f"the Logkeeper Git database {git_dir} lacks commit {commit}; fetch it")
        store = self._git("rev-parse", "--verify", "--quiet", f"{STORE}^{{commit}}")
        if store.returncode != 0:
            raise Unavailable(f"the Logkeeper Git database {git_dir} lacks {STORE}; fetch {STORE}:{STORE}")
        self.store = store.stdout.decode().strip()
        signers = self._object(f"{self.trust}:{SIGNERS}") or b""
        # OpenSSH reads a window without `Z` in the reader's zone, so such a line names nobody.
        lines = [line for line in signers.decode(errors="replace").splitlines() if line.strip() and not line.startswith("#")]
        self.signers = "".join(f"{line}\n" for line in lines if all(end.endswith("Z") for end in WINDOW.findall(line)))
        self._statements = {}

    def _git(self, *args):
        return subprocess.run(["git", "--no-replace-objects", "--git-dir", str(self.git_dir), *args], capture_output=True)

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

    def files(self, directory):
        """The paths of the store's files under `directory`, relative to it; none when it holds no such tree."""
        listed = self._git("ls-tree", "-r", "-z", "--name-only", "--full-tree", self.store, "--", f"{directory}/")
        if listed.returncode != 0:
            raise Unavailable(f"cannot list {directory} of {self.store}: {listed.stderr.decode(errors='replace').strip()}")
        return [name.decode(errors="replace").removeprefix(f"{directory}/") for name in listed.stdout.split(b"\0") if name]

    def own_checkpoint(self):
        """The checkpoint Logkeeper itself retains at the trust revision."""
        data = self._object(f"{self.trust}:{CHECKPOINT}")
        try:
            return None if data is None else checkpoint(json.loads(data), CHECKPOINT)
        except ValueError as error:
            raise Refused("unreadable", f"{error} at {self.trust}") from error

    def statement(self, name):
        """`(statement, trusted)` for `history/<name>`; `trusted` when its signer verifies at its own time now."""
        if name not in self._statements:
            data = self.stored(f"history/{name}/statement.json")
            statement = decoded(data, f"statement {name}")
            if sha(data) != name:
                raise ValueError(f"statement {name} is not filed under its digest")
            if (set(statement) != STATEMENT or type(statement["schema"]) is not int or statement["schema"] != 1
                    or not named_digests(statement["predecessors"])
                    or (statement["genesis"] is None) != (statement["predecessors"] == [])
                    or statement["genesis"] is not None and not named_digests([statement["genesis"]])
                    or not named_digests([statement["ancestors"]])
                    or not isinstance(statement["units"], dict) or statement["units"] and not digests(statement["units"])
                    or not texts(statement["admitted"]) or statement["admitted"] != sorted(set(statement["admitted"]))
                    or not isinstance(statement["withdrawn"], dict)
                    or not all(isinstance(reason, str) and reason.strip() for reason in statement["withdrawn"].values())
                    or not all(LOCATION.fullmatch(place) for place in [*statement["admitted"], *statement["withdrawn"]])
                    or not isinstance(statement["signer"], str) or not PRINCIPAL.fullmatch(statement["signer"])
                    or not isinstance(statement["time"], str)
                    or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", statement["time"], re.ASCII)):
                raise ValueError(f"statement {name} is not a schema 1 statement")
            signed_at = datetime.strptime(statement["time"], "%Y-%m-%dT%H:%M:%SZ")
            signature = self.stored(f"history/{name}/statement.json.sig")
            self._statements[name] = statement, self._verifies(data, signature, statement["signer"], signed_at)
        return self._statements[name]

    def _verifies(self, data, signature, principal, signed_at):
        if signature is None or not self.signers:
            return False
        with tempfile.TemporaryDirectory() as directory:
            allowed, sig = Path(directory) / "allowed_signers", Path(directory) / "statement.json.sig"
            allowed.write_text(self.signers)
            sig.write_bytes(signature)
            try:
                return subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(allowed), "-I", principal, "-n", NAMESPACE,
                                       "-s", str(sig), "-O", f"verify-time={signed_at:%Y%m%d%H%M%S}"], input=data,
                                      env={**os.environ, "TZ": "UTC0"}, capture_output=True).returncode == 0
            except OSError as error:
                raise Unavailable(f"cannot run ssh-keygen to check evidence signatures: {error}") from error


class History:
    """The store's signed history, opened against every retained `(source, checkpoint)`. Any fault refuses every unit."""

    def __init__(self, logkeeper, retained):
        self.logkeeper = logkeeper
        named = re.fullmatch(rb"([0-9a-f]{64})\n", logkeeper.stored("head") or b"")
        if named is None:
            raise Refused("unreadable", f"{STORE} at {logkeeper.store} names no head statement")
        self.head = named[1].decode()
        try:
            self.statement, trusted = logkeeper.statement(self.head)
        except ValueError as error:
            raise Refused("unreadable", str(error)) from error
        ancestors = {name.split("/")[0] for name in logkeeper.files("history")} - {self.head}
        if sha(canonical(sorted(ancestors))) != self.statement["ancestors"]:
            raise Refused("truncated", f"the statements stored under history are not the ancestors that {self.head} signed")
        self.genesis = self.statement["genesis"] or self.head
        if not {*self.statement["predecessors"], self.genesis} <= {*ancestors, self.head}:
            raise Refused("unreadable", f"statement {self.head} names a predecessor or genesis outside its ancestors")
        if not trusted:
            raise Refused("untrusted", f"no principal of {SIGNERS} at {logkeeper.trust} signed the head statement {self.head}"
                          + ("" if logkeeper.signers else "; it names no signer: the Logkeeper owner must commit the verification machine's key"))
        for source, kept in retained:
            if kept["genesis"] != self.genesis or kept["head"] not in {*ancestors, self.head}:
                raise Refused("rewound", f"the history at {self.head} does not hold the statement {kept['head']} that {source} "
                                         "retained: it was rewound or replaced")

    def listing(self, unit):
        """Every location of the unit with the statements that admitted and withdrew it, as the head signed it."""
        table, ancestral = {}, {}
        own = {"admitted": set(), "withdrawn": set()}
        for path in self.logkeeper.files(unit):
            parts = path.split("/")
            if len(parts) != 5 or parts[3] not in own:
                continue
            place, kind, name = "/".join(parts[:3]), parts[3], parts[4]
            table.setdefault(place, {"admitted": [], "withdrawn": []})[kind].append(name)
            if name == self.head:
                own[kind].add(f"{unit}/{place}")
            else:
                ancestral.setdefault(place, {"admitted": [], "withdrawn": []})[kind].append(name)
        for rows in (table, ancestral):
            for row in rows.values():
                row["admitted"].sort()
                row["withdrawn"].sort()
        signed = {kind: {place for place in self.statement[kind] if place.startswith(f"{unit}/")} for kind in own}
        if own != signed or (sha(canonical(ancestral)) if ancestral else None) != self.statement["units"].get(unit):
            raise Refused("truncated", f"the stored admissions and withdrawals of {unit} are not those the head {self.head} signed")
        return table

    def statements(self, location, names, kind):
        """Each named statement of the record at `location`, with whether its signer is trusted now."""
        found = []
        for name in names:
            try:
                statement, trusted = self.logkeeper.statement(name)
            except ValueError as error:
                raise Refused("truncated", str(error)) from error
            if location not in statement[kind]:
                raise Refused("truncated", f"statement {name} does not list {location} as {kind}")
            found.append({"statement": name, "signer": statement["signer"], "time": statement["time"], "trusted": trusted})
        return found


def ran_on(observed, pin):
    """Whether the attested tools are the pinned Verus, Rust and Z3, as Logkeeper's runner compares them. A tool the
    run could not read is not the pinned one."""
    try:
        declared = json.loads(pin)
        rust = observed.get("rust")
        return (all(observed.get(tool) is not None and observed.get(tool) == declared[tool] for tool in ("verus", "z3"))
                and rust is not None and (rust == declared["rust"] or rust.startswith(declared["rust"] + "-")))
    except (TypeError, ValueError, KeyError):
        return False


def closures(logkeeper, unit, pathsets):
    """Each `(P, C, inputs, area)` of the unit's path sets that lists the unit's `area.json` and names only paths the
    linked commit holds: `inputs` maps each to the SHA-256 of its bytes there, `C` is the digest of `inputs`, and
    `area` is the `area.json` bytes there."""
    area_json = f"{AREAS}/{UNIT.fullmatch(unit)[1]}/area.json"
    applying = []
    for pathset in pathsets:
        data = logkeeper.stored(f"{unit}/{pathset}/paths.json")
        try:
            paths = json.loads(data) if data is not None and sha(data) == pathset else None
        except ValueError:
            paths = None
        if not texts(paths):
            raise Refused("truncated", f"{unit}/{pathset}/paths.json is missing or altered")
        if area_json not in paths:
            continue
        blobs = {path: logkeeper.blob(path) for path in paths}
        if all(blob is not None for blob in blobs.values()):
            inputs = {path: sha(blob) for path, blob in blobs.items()}
            applying.append((pathset, sha(canonical(inputs)), inputs, blobs[area_json]))
    return applying


def complete(record, area):
    """Whether the record's cases are the area's: `baseline` then every control in order when it passed, that
    sequence's prefix ending at the failed case when it failed. An `area` that declares no controls completes no run."""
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


def stored_record(logkeeper, unit, location, closure, inputs):
    """The schema 3 record at `location`, with its transcripts present. One the history admitted that is missing or
    altered is `truncated`; one whose sealed content is not a record of this unit and closure is `unreadable`."""
    result = location.rsplit("/", 1)[1]
    try:
        record = decoded(logkeeper.stored(f"{location}/evidence.json"), location)
        if record.get("result") != result or sha(canonical({key: value for key, value in record.items() if key != "result"})) != result:
            raise ValueError(f"{location} does not hold the result it is filed under")
    except ValueError as error:
        raise Refused("truncated", str(error)) from error
    observed, callers, premises, unchecked = (record.get(key) for key in ("observed", "callers", "premises", "unchecked"))
    cases = record.get("cases")
    if (type(record.get("schema")) is not int or record["schema"] != 3
            or record.get("unit") != unit or record.get("closure") != closure or record.get("inputs") != inputs
            or record.get("outcome") not in ("passed", "failed") or record.get("assumes") != []
            or not isinstance(record.get("source"), str) or not REVISION.fullmatch(record["source"])
            or not digests(record.get("toolchain")) or not isinstance(record.get("covers"), list)
            or not isinstance(observed, dict) or not all(value is None or isinstance(value, str) for value in observed.values())
            or callers != {} and not digests(callers)
            or not isinstance(premises, list) or not all(
                isinstance(premise, dict) and set(premise) == {"functions", "statement"} and texts(premise["functions"])
                and isinstance(premise["statement"], str) and premise["statement"].strip() for premise in premises)
            or not isinstance(unchecked, list) or not all(
                isinstance(entry, dict) and set(entry) == {"file", "line", "text"} and isinstance(entry["file"], str)
                and type(entry["line"]) is int and entry["line"] > 0 and isinstance(entry["text"], str) for entry in unchecked)
            or not isinstance(cases, list) or not all(
                isinstance(case, dict) and isinstance(case.get("name"), str) and CASE.fullmatch(case["name"]) for case in cases)):
        raise Refused("unreadable", f"{location} is not a schema 3 record of this unit and closure: ask Logkeeper's proof owner to withdraw and republish it")
    for case in cases:
        for stream in ("stdout", "stderr"):
            transcript = logkeeper.stored(f"{location}/{case['name']}.{stream}")
            if transcript is None or sha(transcript) != case.get(stream):
                raise Refused("truncated", f"the transcript {location}/{case['name']}.{stream} is missing or altered")
    return record


def refusal(record, admitted, withdrawn, area, pin):
    """Why an applying record does not count, or None. A pass needs trust now; a failure needs only its admission."""
    passed = record["outcome"] == "passed"
    if withdrawn if passed else any(entry["trusted"] for entry in withdrawn):
        return "withdrawn"
    if passed and not any(entry["trusted"] for entry in admitted):
        return "untrusted"
    if not complete(record, area):
        return "partial"
    if pin is None or record["toolchain"] != {PIN: sha(pin)} or passed and not ran_on(record["observed"], pin):
        return "toolchain"
    return None


REFUSED = {
    "toolchain": "records of {unit} for this closure ran on another {pin} than {revision} pins, or observed other tools: rerun it",
    "partial": "records of {unit} for this closure lack cases its area.json at {revision} declares: rerun it",
    "withdrawn": "every other record of {unit} for this closure was withdrawn: rerun it",
    "untrusted": "no passed record of {unit} for this closure was admitted by a principal of {signers} trusted at {trust}: rerun or re-attest it",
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


def stated_premises(records):
    """Each distinct premise of the records, identified by the SHA-256 of its exact statement and the functions it
    binds (none: the whole unit), with the results stating it."""
    premises = {}
    for record, entry in records:
        for premise in record["premises"]:
            key = sha(premise["statement"].encode()), tuple(sorted(set(premise["functions"])))
            premises.setdefault(key, (premise["statement"], set()))[1].add(entry["result"])
    return [{"sha256": identity, "functions": list(functions), "statement": statement, "results": sorted(results)}
            for (identity, functions), (statement, results) in sorted(premises.items())]


def binding(premises, functions):
    """The premises left on any of the relied `functions`: those that name one, and those of the whole unit."""
    return [premise for premise in premises if not premise["functions"] or set(premise["functions"]) & set(functions)]


def callers_changed(logkeeper, record):
    """The caller files the record attributes whose bytes differ at the linked commit. They never change a state."""
    return [path for path, digest in sorted(record.get("callers", {}).items())
            if (blob := logkeeper.blob(path)) is None or sha(blob) != digest]


def assess(history, discharge):
    """One discharge's state over a sound history, with every counted and every refused record of its closures."""
    logkeeper, unit = history.logkeeper, discharge["unit"]
    revision, pin = logkeeper.revision, logkeeper.blob(PIN)
    listing = {place: row for place, row in history.listing(unit).items() if row["admitted"]}
    records, refused = [], []
    for pathset, closure, inputs, area in closures(logkeeper, unit, sorted({place.split("/")[0] for place in listing})):
        for place, row in sorted(listing.items()):
            if not place.startswith(f"{pathset}/{closure}/"):
                continue
            location, result = f"{unit}/{place}", place.rsplit("/", 1)[1]
            record = stored_record(logkeeper, unit, location, closure, inputs)
            admitted = history.statements(location, row["admitted"], "admitted")
            withdrawn = history.statements(location, row["withdrawn"], "withdrawn")
            if reason := refusal(record, admitted, withdrawn, area, pin):
                refused.append({"paths": pathset, "closure": closure, "result": result, "outcome": record["outcome"], "reason": reason})
                continue
            records.append((record, {
                "source": record["source"], "result": result, "paths": pathset, "closure": closure,
                "outcome": record["outcome"], "admitted": admitted,
                "observed": {tool: value for tool, value in record["observed"].items() if value is not None},
                "unchecked": record["unchecked"], "callers_changed": callers_changed(logkeeper, record),
            }))
    found = {
        "records": sorted((entry for _, entry in records), key=lambda entry: (entry["result"], entry["paths"])),
        "refused": sorted(refused, key=lambda entry: (entry["result"], entry["paths"])),
        "premises": stated_premises(records), **({"toolchain": sha(pin)} if records else {}),
    }

    def state(name, detail):
        return {**found, "state": name, "detail": detail}

    if not listing:
        return state("absent", f"the history at {history.head} admits no record of {unit}; ask Logkeeper's proof owner to publish a passed run")
    if not records:
        if reason := next((name for name in REFUSALS if name in {entry["reason"] for entry in refused}), None):
            return state(reason, REFUSED[reason].format(unit=unit, revision=revision, trust=logkeeper.trust, pin=PIN, signers=SIGNERS))
        return state("stale", f"Logkeeper holds records of {unit} only for input closures whose bytes differ at {revision}: rerun it there or link a Logkeeper commit a record covers")
    outcomes = {record["outcome"] for record, _ in records}
    checked = "; ".join(f"{entry['outcome']} at {entry['source']}, admitted by "
                        + ", ".join(sorted({one["signer"] for one in entry["admitted"]})) for _, entry in records)
    if len(outcomes) > 1:
        return state("conflict", f"records of {unit} at {revision} disagree: {checked}")
    if outcomes == {"failed"}:
        failures = "; ".join(str(record.get("failure")) for record, _ in records)
        return state("failed", f"{unit} failed: {checked}; {failures}")
    checks = covered([record for record, _ in records], discharge["file"])
    if lacking := [name for name in discharge["functions"] if name not in checks]:
        return state("missing", f"{unit} covers no control-checked {', '.join(lacking)} in {discharge['file']}")
    if left := binding(found["premises"], discharge["functions"]):
        return state("premised", f"{unit} passed for {discharge['file']} at {revision} only under premises it leaves to RTDB, "
                                 f"which no RTDB claim meets: {'; '.join(premise['statement'] for premise in left)}")
    return state("current", f"{unit} passed for {discharge['file']} at {revision}: {checked}")


def unjudged(state, detail):
    return {"state": state, "detail": detail, "records": [], "refused": [], "premises": []}


def judge(history, discharge):
    """One assumption's state at the linked commit, with the counted `records`, the `refused` ones, the records'
    `premises`, and the `toolchain` pin digest the counted records ran on."""
    try:
        return assess(history, discharge)
    except Refused as error:
        return unjudged(error.state, str(error))
    except Unavailable as error:
        return unjudged("unknown", str(error))


def account(repository, revision, git_dir=None, previous=None):
    """The evidence store read with its history, and one assumption per foreign contract, sorted by contract, judged at
    the linked Logkeeper `revision`. `previous` is the `checkpoint` the previous release's account left.

    The `checkpoint` returned is what the next account must extend: this history's when it is sound, else `previous`
    unchanged, so a history that lost statements never becomes the baseline."""
    trust, reviewed = retained_evidence(repository)
    retained = [(source, kept) for source, kept in (("rtdb", reviewed), ("previous-release", previous)) if kept is not None]
    evidence = {"ref": STORE, "trust_revision": trust or revision}
    history, state = None, "unread"
    if git_dir is None:
        detail = f"No Logkeeper Git database was supplied; give one holding {revision} and {STORE}"
    else:
        try:
            logkeeper = Logkeeper(git_dir, revision, trust)
            try:
                if (own := logkeeper.own_checkpoint()) is not None:
                    retained.append(("logkeeper", own))
                history = History(logkeeper, retained)
                state = "extends" if retained else "first-contact"
                detail = (f"{history.head} holds every retained checkpoint" if retained
                          else f"no checkpoint is retained: what was dropped before {history.head} cannot be detected")
            except Refused as error:
                state, detail = error.state, str(error)
            evidence["commit"] = logkeeper.store
        except Unavailable as error:
            detail = str(error)
    evidence["history"] = {"state": state, "detail": detail, "retained": [{"source": source, **kept} for source, kept in retained]}
    if history is not None:
        held = {"genesis": history.genesis, "head": history.head}
        evidence["statement"] = {**held, "signer": history.statement["signer"], "time": history.statement["time"]}
        evidence["checkpoint"] = held
    elif previous is not None:
        evidence["checkpoint"] = previous
    declared = discharges(repository)
    named = reliance(repository, {function for discharge in declared.values() for function in discharge["functions"]})
    entries = []
    for name, discharge in declared.items():
        entries.append({
            "contract": name, "relied_by": discharge["relied_by"], "model": discharge["model"],
            "owner": OWNER, "unit": discharge["unit"], "revision": revision,
            "file": discharge["file"], "functions": discharge["functions"],
            "reliance": relied(named, discharge["functions"]),
            **(unjudged("unknown" if state == "unread" else state, detail) if history is None else judge(history, discharge)),
        })
    return {"evidence": evidence, "assumptions": entries}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--logkeeper-git", type=Path,
                        help=f"a Git database holding the Logkeeper commit Cargo.lock pins, the trust revision {RETAINED} pins and {STORE}")
    args = parser.parse_args()
    revision = selected_logkeeper_revision(REPOSITORY)
    judged = account(REPOSITORY, revision, args.logkeeper_git)
    evidence = judged["evidence"]
    print(f"{STORE}: {evidence.get('commit', 'not read')}: {evidence['history']['state']}: {evidence['history']['detail']}")
    for entry in judged["assumptions"]:
        print(f"{entry['contract']}: {entry['state']}: {entry['detail']}")
        for refused in entry["refused"]:
            print(f"  refused {refused['outcome']} {refused['result']}: {refused['reason']}")


if __name__ == "__main__":
    main()
