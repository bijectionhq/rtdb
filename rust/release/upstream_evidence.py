#!/usr/bin/env python3
"""Judge the Logkeeper proof records that RTDB's proofs and shipped code rest on, at the Logkeeper commit RTDB links.

Each leaf of `verification/verus/foreign_contracts/leaves.json` whose model calls Logkeeper names a `discharge`: the
Logkeeper Verus unit (`verus/<area>`) and the shipped file and functions the unit must cover. The revision is not
stored in the leaf: it is the Logkeeper commit `Cargo.toml` pins and `Cargo.lock` resolves, the code RTDB links.
`rust/release/logkeeper-reliance.json` declares the same for the functions that shipped code calls and no RTDB proof
models. It is apart from the leaves, whose bytes are an input of the proofs that select one.

Records live in Logkeeper's evidence store, the tree of the Git ref `refs/logkeeper/evidence`, never in the source
tree. `head` names the current signed statement `history/<H>/statement.json`. That statement names its ancestors and,
per unit, digests every admission and withdrawal they made, so one signature makes the unit's listing complete.
A schema 3 record `<unit>/<P>/<C>/<R>/evidence.json` is keyed by its closure path set `P`, input closure `C` and
result `R`; `admitted/<H>` and `withdrawn/<H>` beside it name the statements that added and retracted it.
A record applies to the linked commit when the commit's bytes at every path of `P` hash to `C`, whatever commit it ran
at. This mirrors Logkeeper's reference `verification/verus/run.py`, and also compares a pass's attested tools with the
pin. Everything is read from a supplied Git database (`git`, `ssh-keygen`); nothing is fetched.

The trust root is read at the trust revision: the later of the linked commit and the one
`rust/release/logkeeper-evidence.json` pins so that a rotated, retired or removed key is seen before RTDB links it. It
must contain the trust revision of every previous release, so an older line cannot bring a key back.
A live key of `evidence-signers` counts wherever it signed. A key of `evidence-retired.json` counts only for its
reviewed `through` statement and that statement's ancestors. The time a statement gives decides nothing.
The history must hold every retained head: the reviewed checkpoint in that file, those of the previous releases,
Logkeeper's own at the trust revision, and every retirement's `through`. They show loss and give no key authority.
With none, loss before this read cannot be detected.
The statements must be the head and all it descends from, and a judged unit's listing exactly what those statements
admitted and withdrew, so no signer can drop an ancestor's record while extending it. The other units' listings and
every intermediate statement's own table are left to Logkeeper's full audit (`run.py --retain`).

Trust is asymmetric. A passed record counts when a trusted statement admitted it and none withdrew it; a failed record
counts whoever admitted it, until a trusted statement withdraws it.

A record state discharges nothing and never says that a claim failed:
`unknown` (no Git database, it lacks a commit or the store, the trust revision is behind one it must contain, or a read
or `ssh-keygen` failed) · `unreadable` (the trust root, the head, a statement or a record breaks the format) ·
`truncated` (what is stored is not what the history signed) · `untrusted` (no trusted key signed the head, or admitted
the unit's passes) · `rewound` (the history lacks a retained head) · `absent` (the history admits no record of the unit) · `stale` (only for closures the commit's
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
RETIRED = "verification/verus/evidence-retired.json"
CHECKPOINT = "verification/verus/evidence-checkpoint.json"
NAMESPACE = "logkeeper-evidence"
PIN = "verification/verus/toolchain.json"
LEAVES = "verification/verus/foreign_contracts/leaves.json"
AREAS = "verification/verus"
RETAINED = "rust/release/logkeeper-evidence.json"
RELIANCE = "rust/release/logkeeper-reliance.json"
SOURCES = "rust/crates/*/src/**/*.rs"
# What follows a Logkeeper crate's name: one path, or everything a use declaration lists to its semicolon.
KEEPER_PATH = re.compile(r"\blogkeeper_\w+::([\w:]*(?:\{[^;]*)?)")
MAX_RECORD_BYTES = 1024 * 1024
REVISION = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
UNIT = re.compile(r"verus/([a-z0-9_]+)")
LOCATION = re.compile(r"verus/[a-z0-9_]+(?:/[0-9a-f]{64}){3}")
FUNCTION = re.compile(r"[a-z_][a-z0-9_]*")
CASE = re.compile(r"[a-zA-Z0-9_-]+")
PRINCIPAL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._@+-]*")
# Options that would let a key's authority depend on a time its holder states.
TIMED = re.compile(r"\b(?:valid-after|valid-before|cert-authority)\b", re.IGNORECASE)
PUBLIC_KEY = re.compile(r"[a-z0-9@.-]+ [A-Za-z0-9+/]+={0,2}")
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


def well_formed(source, name, discharge):
    """The declared discharge of one claim. A malformed one is RTDB's own source error and raises."""
    if not isinstance(discharge, dict) or set(discharge) != {"unit", "file", "functions"}:
        raise ValueError(f"{source}: {name} must name its upstream discharge (unit, file, functions)")
    functions = discharge["functions"]
    if (not isinstance(discharge["unit"], str) or UNIT.fullmatch(discharge["unit"]) is None
            or not isinstance(discharge["file"], str) or not discharge["file"].endswith(".rs")
            or not isinstance(functions, list) or not functions or functions != sorted(set(functions))
            or not all(isinstance(function, str) and FUNCTION.fullmatch(function) for function in functions)):
        raise ValueError(f"{source}: {name} has a malformed discharge")
    return discharge


def discharges(repository):
    """Every foreign contract's declared discharge, with the RTDB Verus units that select it, keyed by contract."""
    leaves = json.loads((repository / LEAVES).read_bytes())
    relied = {}
    for manifest in sorted((repository / AREAS).glob("*/area.json")):
        for name in json.loads(manifest.read_bytes()).get("foreign_contracts", []):
            relied.setdefault(name, []).append(f"verus/{manifest.parent.name}")
    declared = {}
    for name, leaf in sorted(leaves.items()):
        discharge = well_formed(LEAVES, name, leaf.get("discharge"))
        if name not in relied:
            raise ValueError(f"{LEAVES}: no Verus area selects {name}")
        declared[name] = {"model": leaf["model"], "relied_by": relied[name], **discharge}
    return declared


def shipped(repository):
    """Every claim that RTDB's shipped code rests on without a foreign contract, keyed by contract.

    No RTDB proof assumes one, so `relied_by` is empty and `model` is the shipped source that calls the functions.
    """
    declared = {}
    for name, claim in sorted(json.loads((repository / RELIANCE).read_bytes()).items()):
        if (not isinstance(claim, dict) or set(claim) != {"caller", "discharge"} or not isinstance(claim["caller"], str)
                or not claim["caller"].startswith("rust/crates/") or not claim["caller"].endswith(".rs")):
            raise ValueError(f"{RELIANCE}: {name} must name exactly its shipped caller and its upstream discharge")
        declared[name] = {"model": claim["caller"], "relied_by": [], **well_formed(RELIANCE, name, claim["discharge"])}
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


def assumed(repository):
    """Every claim RTDB makes on Logkeeper with its `reliance`, keyed and sorted by contract."""
    declared = {}
    for claims, read, basis in ((discharges(repository), words, "name-scan"), (shipped(repository), path_words, "path-scan")):
        if repeated := claims.keys() & declared.keys():
            raise ValueError(f"{RELIANCE}: {', '.join(sorted(repeated))} is already a foreign contract")
        named = reliance(repository, {function for claim in claims.values() for function in claim["functions"]}, read)
        declared |= {name: {**claim, "reliance": relied(named, claim["functions"], basis)} for name, claim in claims.items()}
    return dict(sorted(declared.items()))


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


def signer_lines(signers):
    """The lines of an allowed signers file that name a key."""
    return [line for line in signers.splitlines() if line.strip() and not line.lstrip().startswith("#")]


def retirements(data, signers):
    """The retired keys that `data` lists, each `{signer, key, through}`. A key that is also live, or listed twice, has
    no one boundary, so the whole trust root is refused."""
    try:
        entries = [] if data is None else json.loads(data)
    except ValueError as error:
        raise ValueError(f"{RETIRED} is not JSON") from error
    if not isinstance(entries, list) or not all(
            isinstance(entry, dict) and set(entry) == {"signer", "key", "through"}
            and all(isinstance(value, str) for value in entry.values()) and PRINCIPAL.fullmatch(entry["signer"])
            and PUBLIC_KEY.fullmatch(entry["key"]) and SHA256.fullmatch(entry["through"]) for entry in entries):
        raise ValueError(f"{RETIRED} must list retired keys, each with its signer, key and through")
    keys = [entry["key"].split()[1] for entry in entries]
    if len(set(keys)) != len(keys):
        raise ValueError(f"{RETIRED} retires one key twice")
    if set(keys) & {field for line in signer_lines(signers) for field in line.split()}:
        raise ValueError(f"{RETIRED} retires a key that {SIGNERS} still holds")
    return entries


class Logkeeper:
    """One Logkeeper Git database: the linked commit's blobs, the trust revision's keys and checkpoint, and the evidence
    store at one store commit, read without fetching. `superseded` are the revisions that earlier releases trusted."""

    def __init__(self, git_dir, revision, trust=None, superseded=()):
        self.git_dir, self.revision = Path(git_dir), revision
        for commit in dict.fromkeys((revision, trust or revision)):
            if self._git("cat-file", "-e", f"{commit}^{{commit}}").returncode != 0:
                raise Unavailable(f"the Logkeeper Git database {git_dir} lacks commit {commit}; fetch it")
        self.trust = revision if trust is None or self._contains(revision, trust) else trust
        for older in dict.fromkeys((revision, *superseded)):
            if not self._contains(self.trust, older):
                raise Unavailable(f"the trust revision {self.trust} does not contain {older}, which RTDB links or an earlier release "
                                  f"trusted, so it may hold a key retired since: pin a later trust_revision in {RETAINED}, or fetch its whole history")
        store = self._git("rev-parse", "--verify", "--quiet", f"{STORE}^{{commit}}")
        if store.returncode != 0:
            raise Unavailable(f"the Logkeeper Git database {git_dir} lacks {STORE}; fetch {STORE}:{STORE}")
        self.store = store.stdout.decode().strip()
        self._statements = {}

    def _git(self, *args):
        return subprocess.run(["git", "--no-replace-objects", "--git-dir", str(self.git_dir), *args], capture_output=True)

    def _contains(self, later, earlier):
        """Whether `earlier` is `later` or one of its ancestors in this database."""
        return later == earlier or self._git("merge-base", "--is-ancestor", earlier, later).returncode == 0

    def _reviewed(self, path):
        """The bytes at `path` in the trust revision, or None only when its tree was read and names no such path."""
        listed = self._git("ls-tree", "-z", "--full-tree", self.trust, "--", path)
        if listed.returncode != 0:
            raise Unavailable(f"cannot list {path} at {self.trust}: {listed.stderr.decode(errors='replace').strip()}")
        if not listed.stdout:
            return None
        read = self._git("cat-file", "blob", f"{self.trust}:{path}")
        if read.returncode != 0:
            raise Unavailable(f"cannot read {path} at {self.trust}: {read.stderr.decode(errors='replace').strip()}")
        return read.stdout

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

    def trust_root(self):
        """`(live allowed signers, retirements, checkpoint or None)`, all at the one trust revision."""
        signers = (self._reviewed(SIGNERS) or b"").decode(errors="replace")
        retired, kept = self._reviewed(RETIRED), self._reviewed(CHECKPOINT)
        try:
            return ("".join(f"{line}\n" for line in signer_lines(signers) if not TIMED.search(line)), retirements(retired, signers),
                    None if kept is None else checkpoint(json.loads(kept), CHECKPOINT))
        except ValueError as error:
            raise Refused("unreadable", f"{error} at {self.trust}") from error

    def load(self, names):
        """Read every named statement not read yet through one Git process."""
        wanted = [name for name in names if name not in self._statements]
        if not wanted:
            return
        read = subprocess.run(["git", "--no-replace-objects", "--git-dir", str(self.git_dir), "cat-file", "--batch"], capture_output=True,
                              input="".join(f"{self.store}:history/{name}/statement.json\n" for name in wanted).encode())
        if read.returncode != 0:
            raise Unavailable(f"cannot read the history of {self.store}: {read.stderr.decode(errors='replace').strip()}")
        at = 0
        for name in wanted:
            end = read.stdout.index(b"\n", at)
            header, at = read.stdout[at:end].split(b" "), end + 1
            if header[-1] == b"missing":
                self._statements[name] = None
                continue
            size = int(header[-1])
            self._statements[name] = read.stdout[at:at + size] if header[-2] == b"blob" else None
            at += size + 1

    def statement(self, name):
        """The statement `history/<name>` holds, by content alone. Whether it is trusted is `History.trusted`."""
        held = self._statements.get(name)
        if isinstance(held, dict):
            return held
        data = held if name in self._statements else self.stored(f"history/{name}/statement.json")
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
        datetime.strptime(statement["time"], "%Y-%m-%dT%H:%M:%SZ")
        self._statements[name] = statement
        return statement

    def verifies(self, name, allowed_signers):
        """Whether the signature stored beside the statement `name` is its signer's under `allowed_signers`."""
        statement, signature = self.statement(name), self.stored(f"history/{name}/statement.json.sig")
        if signature is None or not allowed_signers:
            return False
        with tempfile.TemporaryDirectory() as directory:
            allowed, sig = Path(directory) / "allowed_signers", Path(directory) / "statement.json.sig"
            allowed.write_text(allowed_signers)
            sig.write_bytes(signature)
            try:
                return subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(allowed), "-I", statement["signer"], "-n", NAMESPACE,
                                       "-s", str(sig)], input=canonical(statement), capture_output=True).returncode == 0
            except OSError as error:
                raise Unavailable(f"cannot run ssh-keygen to check evidence signatures: {error}") from error


class History:
    """The store's signed history, opened against every retained `(source, checkpoint)`. A checkpoint without a genesis
    is a retirement's boundary. Any fault refuses every unit."""

    def __init__(self, logkeeper, live, retired, retained):
        self.logkeeper, self.live, self.retired = logkeeper, live, retired
        self._trusted, self._established = {}, {}
        named = re.fullmatch(rb"([0-9a-f]{64})\n", logkeeper.stored("head") or b"")
        if named is None:
            raise Refused("unreadable", f"{STORE} at {logkeeper.store} names no head statement")
        self.head = named[1].decode()
        try:
            self.statement = logkeeper.statement(self.head)
        except ValueError as error:
            raise Refused("unreadable", str(error)) from error
        self.names = {name.split("/")[0] for name in logkeeper.files("history")}
        if not all(SHA256.fullmatch(name) for name in self.names):
            raise Refused("unreadable", f"{STORE} at {logkeeper.store} files something other than a statement under history")
        if sha(canonical(sorted(self.names - {self.head}))) != self.statement["ancestors"]:
            raise Refused("truncated", f"the statements stored under history are not the ancestors that {self.head} signed")
        self.genesis = self.statement["genesis"] or self.head
        if not {*self.statement["predecessors"], self.genesis} <= self.names:
            raise Refused("unreadable", f"statement {self.head} names a predecessor or genesis outside its ancestors")
        if self.established(self.head) != self.names:
            raise Refused("truncated", f"{self.head} accounts for statements it does not descend from")
        if not self.trusted(self.head):
            raise Refused("untrusted", f"the head statement {self.head} is signed by no live key of {SIGNERS} at {logkeeper.trust}, nor by a "
                          f"key of {RETIRED} within its boundary: "
                          + ("the Logkeeper owner must attest it with a live key" if live else "the Logkeeper owner must commit the verification machine's key"))
        for source, kept in retained:
            if kept.get("genesis", self.genesis) != self.genesis or kept["head"] not in self.names:
                raise Refused("rewound", f"the history at {self.head} does not hold the statement {kept['head']} that {source} retained: "
                                         f"it was rewound or replaced. The Logkeeper owner must restore a {STORE} that contains it, "
                                         f"or a reviewed {RETAINED} must retain the new history")

    def established(self, through):
        """The statement `through` and its ancestors by `predecessors`, from their content alone; empty when the history
        does not hold it."""
        if through not in self._established:
            found, waiting = set(), [through] if through in self.names else []
            self.logkeeper.load(sorted(self.names))
            while waiting:
                name = waiting.pop()
                if name not in found:
                    found.add(name)
                    try:
                        waiting.extend(self.logkeeper.statement(name)["predecessors"])
                    except ValueError as error:
                        raise Refused("truncated", f"beneath {through}, {error}") from error
            self._established[through] = found
        return self._established[through]

    def trusted(self, name):
        """Whether a live key signed the statement, or a retired key whose boundary contains it."""
        if name not in self._trusted:
            signer = self.logkeeper.statement(name)["signer"]
            bounded = [f'{signer} namespaces="{NAMESPACE}" {entry["key"]}\n' for entry in self.retired
                       if entry["signer"] == signer and name in self.established(entry["through"])]
            self._trusted[name] = self.logkeeper.verifies(name, self.live + "".join(bounded))
        return self._trusted[name]

    def listing(self, unit):
        """Every location of the unit with the statements that admitted and withdrew it. It is refused unless it is what
        the head signed and what every statement of the history, by its own signed content, admitted and withdrew."""
        table, stated = {}, {}
        for path in self.logkeeper.files(unit):
            parts = path.split("/")
            if len(parts) == 5 and parts[3] in ("admitted", "withdrawn"):
                table.setdefault("/".join(parts[:3]), {"admitted": [], "withdrawn": []})[parts[3]].append(parts[4])
        for name in sorted(self.names):
            for kind in ("admitted", "withdrawn"):
                for location in self.logkeeper.statement(name)[kind]:
                    if location.startswith(f"{unit}/"):
                        row = stated.setdefault(location.removeprefix(f"{unit}/"), {"admitted": [], "withdrawn": []})
                        row[kind].append(name)
        for row in table.values():
            row["admitted"].sort()
            row["withdrawn"].sort()
        earlier = {place: before for place, row in stated.items()
                   if any((before := {kind: [name for name in names if name != self.head] for kind, names in row.items()}).values())}
        if table != stated or (sha(canonical(earlier)) if earlier else None) != self.statement["units"].get(unit):
            raise Refused("truncated", f"the admissions and withdrawals of {unit} that are stored, or that the head {self.head} signed, "
                                       "are not those its history made: ask the Logkeeper owner to audit it")
        return table

    def statements(self, location, names, kind):
        """Each named statement of the record at `location`, with whether it is trusted."""
        found = []
        for name in names:
            try:
                statement = self.logkeeper.statement(name)
            except ValueError as error:
                raise Refused("truncated", str(error)) from error
            if location not in statement[kind]:
                raise Refused("truncated", f"statement {name} does not list {location} as {kind}")
            found.append({"statement": name, "signer": statement["signer"], "time": statement["time"], "trusted": self.trusted(name)})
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
    """Whether the record's cases are the area's: `baseline`, every control in order and `mutants` when the area
    registers its generated mutants. A passed record holds them all, and a failed one that sequence's prefix ending at
    the failed case. An `area` that declares no controls completes no run."""
    try:
        declared = json.loads(area)
        expected = ["baseline", *declared["controls"], *(["mutants"] if "mutants" in declared else [])]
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
    "untrusted": "no passed record of {unit} for this closure was admitted by a live key of {signers} at {trust}, or by a key of {retired} within its boundary: publish it again under a live key",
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
            return state(reason, REFUSED[reason].format(unit=unit, revision=revision, trust=logkeeper.trust, pin=PIN, signers=SIGNERS, retired=RETIRED))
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


def account(repository, revision, git_dir=None, previous=()):
    """The evidence store read with its history, and one assumption per declared claim, sorted by contract, judged at
    the linked Logkeeper `revision`. `previous` holds the `evidence` accounts of earlier releases, newest last.

    The history must hold the checkpoint of every one: releases assembled side by side retain heads that neither
    contains. One of another genesis than the reviewed checkpoint is set aside, since that review accepted the
    replaced history.
    The `checkpoint` returned is this history's head when it is sound, else the newest previous one unchanged, so a
    history that lost statements never becomes the baseline."""
    trust, reviewed = retained_evidence(repository)
    released = []
    for kept in (entry.get("checkpoint") for entry in previous):
        if kept is not None and (reviewed is None or kept["genesis"] == reviewed["genesis"]):
            released = [*(other for other in released if other != kept), kept]
    retained = [*([] if reviewed is None else [("rtdb", reviewed)]), *(("previous-release", kept) for kept in released)]
    evidence = {"ref": STORE, "trust_revision": trust or revision}
    history, state = None, "unread"
    if git_dir is None:
        detail = f"No Logkeeper Git database was supplied; give one holding {revision} and {STORE}"
    else:
        try:
            logkeeper = Logkeeper(git_dir, revision, trust, [entry["trust_revision"] for entry in previous])
            evidence["trust_revision"] = logkeeper.trust
            try:
                live, retired, own = logkeeper.trust_root()
                if own is not None:
                    retained.append(("logkeeper", own))
                for through in dict.fromkeys(entry["through"] for entry in retired):
                    retained.append(("logkeeper-retired", {"head": through}))
                history = History(logkeeper, live, retired, retained)
                state = "extends" if retained else "first-contact"
                detail = (f"{history.head} holds every retained head" if retained
                          else f"no head is retained: what was dropped before {history.head} cannot be detected")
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
    elif released:
        evidence["checkpoint"] = released[-1]
    entries = []
    for name, discharge in assumed(repository).items():
        entries.append({
            "contract": name, "relied_by": discharge["relied_by"], "model": discharge["model"],
            "owner": OWNER, "unit": discharge["unit"], "revision": revision,
            "file": discharge["file"], "functions": discharge["functions"], "reliance": discharge["reliance"],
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
