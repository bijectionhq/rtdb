#!/usr/bin/env python3
"""Check whole crates with Cargo Verus, against their real dependencies.

A mounted area compiles single files beside stand-ins. This runner compiles the crate that ships. `in_place.json` holds
for each such crate:

    features   the cargo features it is checked with, beside `verus`
    required   the functions that must be verified: name in Verus's report -> source file
               (Verus names a method after the module that defines its type, not after the file of the `impl`)
    controls   edits of a required function's body or contract that must break the postcondition of a named function

An exit code of 0 does not show that a contract was checked: Verus passes silently over one inside an item marked
`verifier::external`, and Cargo prints nothing for a crate that it does not build again. So a run passes only when the
report of that run names every required function as verified. `require_verified_functions` in `run.py` is that check.

    in_place.py CRATE                    compare the registry with the source, and name each line that a file with
                                         contracts lacks (`in_place_gates.py`); runs no tool
    in_place.py CRATE --complete         write those lines; runs no tool
    in_place.py CRATE --names            compile under the ghost cfg and prove nothing. A failure leaves the rest unchecked
    in_place.py CRATE --verify           prove dirty modules and require solver evidence for their functions
    in_place.py CRATE --full             force a full proof
    in_place.py CRATE --plan             list dirty modules and functions without starting Verus
    in_place.py CRATE --controls [NAME]  prove the crate, then run its controls
    in_place.py CRATE --controls --batch-controls [--batch-size K]  group independent edits (default 8)

BIJECTION_VERUS_TARGET_DIR selects a persistent build directory relative to the checkout.
By default the workspace copy keeps its target/ and temporary Datum copies share target/verus-datum.

A pass writes `in_place_verified.json`: what the run named, and the digest of the source that it read. The census counts a
function of a whole crate by that record alone, and only while the interface and the function's body are current.

Every run works in the copy of the workspace that `verus_workspace.py` makes, with what the checkout holds, committed
or not. A crate comes after the crates below it: only their exported contracts reach it.
Controls focus on the functions or modules that must fail. They do not show what else an edit breaks.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib

sys.path.insert(0, str(Path(__file__).resolve().parent))
import in_place_gates  # noqa: E402
import mutants  # noqa: E402
import verus_workspace  # noqa: E402
from rtdb import datum_sources  # noqa: E402
from run import require_verified_functions, rust_function_at  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "verification/in_place.json"
VERIFIED = REGISTRY.with_name("in_place_verified.json")
RUST = "1.100.0"  # the release that this Verus is built with
GATED = re.compile(r'(?<!not\()\bfeature = "verus"')  # a condition that no area meets
# A loop with an invariant carries a macro attribute. The areas enable this for themselves.
HYGIENE = "#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]"


def manifest(root: Path, crate: str) -> dict:
    return tomllib.loads((root / crate / "Cargo.toml").read_text())


def controlled(root: Path) -> set[str]:
    """The files that a control of some mounted area changes or judges, and those whose missing control is registered."""
    register = root / "verification/vacuity_audit.tsv"
    rows = [row.split("\t") for row in register.read_text().splitlines()] if register.is_file() else []
    return {row[1] for row in rows if row[0] == "control" and row[2] == "owed"} | {
        place["file"] for area in root.glob("verification/verus/*/area.json")
            for control in json.loads(area.read_text()).get("controls", {}).values()
            for place in [*control.get("mutate", []), *control.get("expect", [])] if "file" in place}


def gaps(root: Path, crate: str, entry: dict) -> list[in_place_gates.Gap]:
    return in_place_gates.gaps(root, crate, manifest(root, crate)["package"]["name"].replace("-", "_"), entry)


def problems(root: Path, crate: str, entry: dict, *, product: Path | None = None) -> list[str]:
    """What the source already contradicts, before any tool runs."""
    product = product or root
    found = [f"{file}:{line}: names Verus, which every clean machine would then clone for an ordinary build"
             for file, line in verus_workspace.product_names_verus(product)]
    package = manifest(root, crate)["package"]
    if package.get("metadata", {}).get("verus", {}).get("verify") is not True:
        found.append(f"{crate} does not opt into Cargo Verus")
    channel = tomllib.loads((product / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    if channel != RUST:
        found.append(f"production builds with Rust {channel}, Verus with {RUST}")
    library_file = root / crate / "src/lib.rs"
    if not library_file.is_file() or HYGIENE not in library_file.read_text().splitlines():
        found.append(f"{crate}/src/lib.rs lacks {HYGIENE}")
    if not entry.get("required"):
        found.append(f"{crate} requires no function")
    library = package["name"].replace("-", "_")
    functions = {}
    for name, file in entry.get("required", {}).items():
        path = root / file
        if not name.startswith(f"{library}::") or not file.startswith(f"{crate}/src/"):
            found.append(f"{name} is not of {crate}")
        elif not path.is_file():
            found.append(f"{name}: {file} is missing")
        else:
            if file not in functions:
                functions[file] = set(re.findall(r"\bfn\s+(\w+)", path.read_text()))
            if name.rpartition("::")[2] not in functions[file]:
                found.append(f"{name} is not in {file}")
    for name, control in entry.get("controls", {}).items():
        if control["function"] not in entry.get("required", {}):
            found.append(f"control {name}: {control['function']} is not required")
        path = root / control["file"]
        if not control["file"].startswith(f"{crate}/src/") or not path.is_file():
            found.append(f"control {name}: {control['file']} is not a source of {crate}")
        elif path.read_text().count(control["find"]) != 1 or control["find"] == control["replace"]:
            found.append(f"control {name}: its edit must change exactly one place")
    here = {entry["required"].get(control["function"]) for control in entry.get("controls", {}).values()}
    # A contract that no control has ever broken may promise nothing. A file of laws alone runs nothing.
    found += [f"{file} has no control, here or in an area"
              for file in sorted(functions.keys() - here - controlled(product)) if "verus_spec(" in (root / file).read_text()]
    if missing := in_place_gates.gaps(root, crate, library, entry, area_root=product):
        found.extend(map(str, missing))
        if product == root:
            found.append(f"`python3 verification/in_place.py {crate} --complete` writes the lines above that have a text")
    return found


def other_commit(version: str) -> str | None:
    """What is wrong when Verus and the `vstd` that the copy depends on are not of one commit.

    Cargo Verus compares release names and refuses two of one commit, so its `--check-toolchain` is not used.
    """
    built = re.search(r"^\s*Version: \S+\.([0-9a-f]{7,40})\s*$", version, re.M)
    if built and verus_workspace.REVISION.startswith(built[1]):
        return None
    return f"Verus is of commit {built[1] if built else 'unknown'}, vstd is pinned at {verus_workspace.REVISION}"


def require_one_commit() -> str:
    tool = shutil.which("cargo-verus")
    if tool is None:
        raise SystemExit("cargo-verus is not on PATH")
    # Cargo Verus runs the `verus` that lies beside it.
    version = subprocess.run([Path(tool).resolve().with_name("verus"), "--version"], text=True, check=True,
                             capture_output=True).stdout
    if wrong := other_commit(version):
        raise SystemExit(wrong)
    return re.search(r"^\s*Version: (\S+)", version, re.M)[1]


def verus_env() -> dict[str, str]:
    env = os.environ.copy()
    if env.get("BIJECTION_Z3_CACHE_DISABLE") == "1" or "VERUS_Z3_PATH" in env:
        return env
    wrapper = shutil.which("verus-z3-cache") or shutil.which(str(Path.home() / ".local/bin/verus-z3-cache"))
    if wrapper:
        env["VERUS_Z3_PATH"] = str(Path(wrapper).absolute())
        if "VERUS_REAL_Z3_PATH" not in env:
            tool = shutil.which("cargo-verus") or shutil.which("verus")
            sibling = shutil.which(str(Path(tool).resolve().with_name("z3"))) if tool else None
            real = sibling or shutil.which("z3")
            if real and Path(real).resolve() != Path(wrapper).resolve():
                env["VERUS_REAL_Z3_PATH"] = str(Path(real).absolute())
    return env


@dataclass(frozen=True)
class Solver:
    spinoff_all: bool | None = None
    num_threads: int | None = None

    def flags(self, env: dict[str, str]) -> list[str]:
        isolate = self.spinoff_all
        if isolate is None:
            setting = env.get("BIJECTION_VERUS_SPINOFF_ALL")
            if setting not in (None, "0", "1"):
                raise SystemExit("BIJECTION_VERUS_SPINOFF_ALL must be 0 or 1")
            isolate = (Path(env.get("VERUS_Z3_PATH", "")).name == "verus-z3-cache"
                       if setting is None else setting == "1")
        threads = self.num_threads
        if threads is None:
            try:
                threads = int(env.get("BIJECTION_VERUS_THREADS", min(os.cpu_count() or 4, 8)))
            except ValueError:
                raise SystemExit("BIJECTION_VERUS_THREADS must be a positive integer") from None
        if threads < 1:
            raise SystemExit("--num-threads or BIJECTION_VERUS_THREADS must be a positive integer")
        return (["-V", "spinoff-all"] if isolate else []) + ["--num-threads", str(threads)]


def target_dir(root: Path, crate: str) -> str:
    if configured := os.environ.get("BIJECTION_VERUS_TARGET_DIR"):
        return os.path.relpath(ROOT / configured, root)
    if Path(crate) == datum_sources.CRATE:
        return os.path.relpath(ROOT / "target/verus-datum", root)
    return "target"


def command(name: str, entry: dict, target: str, *arguments: str) -> list[str]:
    # Never prefix with `name/`: Cargo resolves `name/feature` to a self-dev-dependency when one exists,
    # leaving the target crate's own `verus` feature off during `cargo check`.
    features = ",".join(["verus", *entry.get("features", [])])
    # `focus` proves this crate alone. Of the crates below it, it takes the exported contracts.
    return ["cargo", f"+{RUST}", "verus", "focus", "--locked", "--package", name,
            "--features", features, "--target-dir", target, "--", *arguments]


def execute(root: Path, crate: str, entry: dict, *arguments: str, solver: Solver = Solver()) -> tuple[int, str]:
    """Cargo repeats no report of a crate that it holds built, so the crate itself is always built again."""
    name = manifest(root, crate)["package"]["name"]
    env = verus_env()
    target = target_dir(root, crate)
    flags = [] if "--no-verify" in arguments else solver.flags(env)
    invocation = command(name, entry, target, *flags, *arguments)
    subprocess.run(["cargo", f"+{RUST}", "clean", "--locked", "--package", name, "--target-dir",
                    f"{target}/verus-partial"],  # where `focus` puts what it builds
                   cwd=root, check=True, capture_output=True, env=env)
    result = subprocess.run(invocation, cwd=root, text=True, check=False, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    return result.returncode, result.stdout


def report_of(output: str) -> dict | None:
    decoder = json.JSONDecoder()
    for start in re.finditer(r"^\{", output, re.MULTILINE):
        try:
            document, _ = decoder.raw_decode(output, start.start())
        except ValueError:
            continue
        if isinstance(document, dict) and isinstance(document.get("verification-results"), dict):
            return document
    return None


def verify(root: Path, crate: str, entry: dict, required: dict, *flags: str, solver: Solver = Solver()) -> None:
    status, output = execute(root, crate, entry, "--output-json", "--time-expanded", "--multiple-errors", "5",
                             *flags, solver=solver)
    print(output, end="")
    report = report_of("\n" + output)
    if report is None:
        raise SystemExit(f"{crate}: the run left no report, so nothing is verified")
    if status or not report["verification-results"].get("success"):
        raise SystemExit(f"{crate}: Verus refused the crate")
    try:
        require_verified_functions(report, required, crate)
    except ValueError as missing:
        raise SystemExit(str(missing)) from None
    print(f"{crate}: {len(required)} required functions verified")


WORD = re.compile(r"[A-Za-z0-9_]+")
RAW = re.compile(r'(?<![A-Za-z0-9_])[bc]?r(#*)"')
QUOTE = re.compile(r'''(?<![A-Za-z0-9_])(?:[bc]"|b')|"|'(?=\\|[^']')''')
CLOSE = {"(": ")", "[": "]", "{": "}"}
TEST = ["#", "[", "cfg", "(", "test", ")", "]"]


def rust_tokens(source: str) -> list[str]:
    source = source.replace("\r\n", "\n")
    tokens = []
    i = 0
    while i < len(source):
        start = i
        c = source[i]
        if c in " \t\r\n":
            i += 1
            continue
        if source.startswith("//", i):
            end = source.find("\n", i + 2)
            i = len(source) if end < 0 else end
            continue
        if source.startswith("/*", i):
            depth = 1
            i += 2
            while depth and i < len(source):
                if source.startswith("/*", i):
                    depth += 1
                    i += 2
                elif source.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if raw := RAW.match(source, i):
            close = '"' + raw[1]
            end = source.find(close, raw.end())
            i = len(source) if end < 0 else end + len(close)
        elif quoted := QUOTE.match(source, i):
            i = quoted.end()
            while i < len(source):
                ch = source[i]
                i += 1
                if ch == "\\":
                    i += 1
                elif ch == quoted[0][-1]:
                    break
        elif word := WORD.match(source, i + (c == "'")):
            i = word.end()
        else:
            i += 1
        tokens.append(source[start:i])
    return tokens


def brackets(tokens: list[str]) -> dict[int, int]:
    stack = []
    pairs = {}
    for i, token in enumerate(tokens):
        if token in CLOSE:
            stack.append(i)
        elif token in (")", "]", "}"):
            if not stack or CLOSE[tokens[stack[-1]]] != token:
                return {}
            opening = stack.pop()
            pairs[opening] = i
            pairs[i] = opening
    return pairs if not stack else {}


IGNORED_ATTRS = {"allow", "warn", "deny", "forbid", "expect", "doc", "inline", "cold", "must_use",
                 "deprecated", "track_caller", "non_exhaustive"}
IGNORED_DERIVES = {"Debug", "Display", "Serialize", "Deserialize"}


def ignored_attribute(attr: list[str]) -> bool:
    if not attr:
        return False
    if attr[0] in IGNORED_ATTRS:
        return len(attr) == 1 or attr[1] in ("(", "=", "[", "{")
    if attr[:2] != ["derive", "("] or attr[-1] != ")" or len(attr) <= 3:
        return False
    i = 2
    while i < len(attr) - 1:
        if attr[i:i + 2] == [":", ":"]:
            i += 2
        while WORD.fullmatch(attr[i]) and attr[i + 1:i + 3] == [":", ":"]:
            i += 3
        if attr[i] not in IGNORED_DERIVES:
            return False
        i += 1
        if i < len(attr) - 1 and attr[i] != ",":
            return False
        i += 1
    return True


def strip_ignored_rust_attrs(tokens: list[str]) -> list[str]:
    if "#" not in tokens:
        return tokens
    pairs = brackets(tokens)
    if not pairs:
        return tokens
    result = []
    start = i = 0
    while i < len(tokens):
        if tokens[i] == "macro_rules" and i + 3 < len(tokens) and tokens[i + 1] == "!" and tokens[i + 3] in CLOSE:
            i = pairs[i + 3] + 1
            continue
        if tokens[i] == "#":
            opening = i + (2 if tokens[i + 1:i + 2] == ["!"] else 1)
            if tokens[opening:opening + 1] == ["["]:
                end = pairs[opening]
                if ignored_attribute(tokens[opening + 1:end]):
                    result.extend(tokens[start:i])
                    start = end + 1
                i = end + 1
                continue
        i += 1
    return result + tokens[start:]


def normalize_private_uses(tokens: list[str]) -> list[str]:
    """Sort whole import statements only at file-level item boundaries."""
    if tokens.count("use") < 2:
        return tokens
    pairs = brackets(tokens)
    if not pairs and any(token in CLOSE or token in CLOSE.values() for token in tokens):
        return tokens
    result = []
    boundary = True
    i = 0
    while i < len(tokens):
        if not boundary or tokens[i] != "use":
            end = pairs[i] + 1 if tokens[i] in CLOSE else i + 1
            boundary = tokens[i] in (";", "{") or (tokens[i] == "[" and i >= 2 and tokens[i - 2:i] == ["#", "!"])
            result.extend(tokens[i:end])
            i = end
            continue
        run = []
        while i < len(tokens) and tokens[i] == "use":
            start = i
            while i < len(tokens) and tokens[i] != ";":
                i = pairs[i] + 1 if tokens[i] in CLOSE else i + 1
            if i == len(tokens):
                return tokens
            i += 1
            run.append(tokens[start:i])
        for statement in sorted(run):
            result.extend(statement)
    return result


def live_tokens(source: str, *, schema=5) -> list[str]:
    tokens = rust_tokens(source)
    pairs = brackets(tokens)
    live = []
    i = 0
    while i < len(tokens):
        if tokens[i] != "#" or tokens[i:i + 7] != TEST or not pairs:
            live.append(tokens[i])
            i += 1
            continue
        start = i
        i += 7
        while tokens[i:i + 2] == ["#", "["]:
            i = pairs[i + 1] + 1
        while i < len(tokens) and tokens[i] not in (";", "{", "}"):
            i = pairs[i] + 1 if tokens[i] in ("(", "[") else i + 1
        if i == len(tokens) or tokens[i] == "}":
            live.extend(tokens[start:i])
        else:
            i = pairs[i] + 1 if tokens[i] == "{" else i + 1
    # Outer attributes separate import runs even when the attribute itself is ignored.
    return strip_ignored_rust_attrs(normalize_private_uses(live)) if schema == 5 else live


KEEP = {"const", "spec", "proof", "open", "closed", "broadcast", "uninterp", "tracked"}
QUALIFIERS = {"pub", "async", "unsafe", "extern", "default", "exec", "safe"}


def function_modes(tokens, pairs, fn):
    modes, attrs = set(), set()
    i = fn - 1
    while i >= 0:
        token = tokens[i]
        if token in KEEP:
            modes.add(token)
            i -= 1
        elif token in QUALIFIERS or token.startswith('"'):
            i -= 1
        elif token == ")" and pairs[i] and tokens[pairs[i] - 1] == "pub":
            i = pairs[i] - 2
        elif token == "]" and tokens[max(0, pairs[i] - 2):pairs[i]] == ["#", "!"]:
            break
        elif token == "]" and pairs[i] and tokens[pairs[i] - 1] == "#":
            attr = set(tokens[pairs[i] + 1:i])
            attrs.update(attr & {"spec", "proof", "inline", "opaque", "broadcast_forall", "broadcast"})
            if "verus_spec" in attr:
                attrs.update(attr & {"open", "closed"})
            i = pairs[i] - 2
        else:
            if token not in (";", "{", "}"):
                attrs.add("unknown")
            break
    return modes, attrs


def plain_exec(tokens, pairs, fn):
    modes, attrs = function_modes(tokens, pairs, fn)
    return not modes and attrs <= {"broadcast"}


def closed_spec(tokens, pairs, fn):
    qualifiers = set()
    i = fn - 1
    while i >= 0:
        token = tokens[i]
        if token in KEEP or token in QUALIFIERS or token.startswith('"'):
            qualifiers.add(token)
            i -= 1
        elif token == ")" and pairs[i] and tokens[pairs[i] - 1] == "pub":
            i = pairs[i] - 2
        else:
            break
    return {"closed", "spec"} <= qualifiers and "open" not in qualifiers


def body_start(tokens, pairs, fn):
    i = fn + 2
    # A braced const generic or a block in a contract is not the body.
    # Keep ambiguous headers intact instead of eliding a specification.
    while i < len(tokens) and tokens[i] not in (";", "}"):
        if tokens[i] != "{":
            i = pairs[i] + 1 if tokens[i] in ("(", "[") else i + 1
            continue
        opening = i
        i = pairs[i] + 1
        if i < len(tokens) and tokens[i] in (
                "{", ",", ">", "<", "=", ".", ":", "+", "-", "*", "/", "%", "&", "|", "!", "as", "else",
                "where", "requires", "ensures", "decreases", "recommends", "opens_invariants", "no_unwind"):
            continue
        return opening
    return None


def interface_tokens(tokens: list[str], *, dependency=False) -> list[str]:
    pairs = brackets(tokens)
    if not pairs:
        return tokens
    result = []
    start = i = 0
    while i < len(tokens):
        if tokens[i] in ("(", "["):
            i = pairs[i] + 1
            continue
        if tokens[i] == "macro_rules" and i + 3 < len(tokens) and tokens[i + 1] == "!" and tokens[i + 3] in CLOSE:
            i = pairs[i + 3] + 1
            continue
        if tokens[i] != "fn" or i + 1 == len(tokens) or not WORD.fullmatch(tokens[i + 1]):
            i += 1
            continue
        opening = body_start(tokens, pairs, i)
        if opening is None:
            i += 2
            continue
        if plain_exec(tokens, pairs, i) or (dependency and closed_spec(tokens, pairs, i)):
            result.extend(tokens[start:opening + 1])
            start = pairs[opening]
        i = pairs[opening] + 1
    return result + tokens[start:]


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def compact(value) -> str:
    return sha(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode())


def impl_owner(header):
    parts, depth = [], 0
    for word in header:
        if word == "<":
            depth += 1
        elif word == ">" and depth:
            depth -= 1
        elif not depth:
            if word == "where":
                break
            if word == "for":
                parts.clear()
            else:
                parts.append(word)
    path = "".join(parts)
    if re.fullmatch(r"(?:bool|char|str|[iu](?:8|16|32|64|128|size)|f32|f64)", path):
        return "impl"
    match = re.fullmatch(r"(?:[A-Za-z0-9_]+::)*([A-Za-z0-9_]+)", path)
    return match[1] if match else "impl"


def function_items(tokens, pairs, start, stop, owner=""):
    """Only impls and verus! contain item lists we can safely focus."""
    i = start
    while i < stop:
        if tokens[i] == "fn" and i + 2 < stop and WORD.fullmatch(tokens[i + 1]) and tokens[i + 2] in ("(", "<"):
            opening = body_start(tokens, pairs, i)
            if opening is not None and opening < stop:
                yield owner, i, opening
                i = pairs[opening] + 1
                continue
        elif tokens[i] == "impl" and not owner:
            i += 1
            head = i
            while i < stop and tokens[i] not in ("{", ";"):
                i = pairs[i] + 1 if tokens[i] in ("(", "[") else i + 1
            if i < stop and tokens[i] == "{":
                yield from function_items(tokens, pairs, i + 1, pairs[i], impl_owner(tokens[head:i]))
            i = pairs.get(i, i) + 1
            continue
        elif tokens[i] in CLOSE:
            if i >= 2 and tokens[i - 2:i] == ["verus", "!"]:
                yield from function_items(tokens, pairs, i + 1, pairs[i], owner)
            i = pairs[i] + 1
            continue
        i += 1


@dataclass(frozen=True)
class ModuleIndex:
    interface: str
    bodies: dict[str, str]
    safe: set[str]
    kinds: dict[str, str]
    ambiguous: bool

    def changed(self, prior):
        old = prior.get("fn_bodies")
        if (self.ambiguous or prior.get("fn_granular") is False or prior.get("mod_interface") != self.interface
                or not isinstance(old, dict) or not old or old.keys() - self.bodies.keys()):
            return set()
        dirty = {key for key, digest in self.bodies.items() if old.get(key) != digest}
        return dirty if dirty <= self.safe else set()


def item_digest(value) -> str:
    return sha(json.dumps(value, separators=(",", ":")).encode())


def index_module(mod: str, files: dict[str, list[str]], *, schema=5) -> ModuleIndex:
    interfaces, bodies, safe, kinds, counts = [], {}, set(), {}, Counter()
    for file, tokens in sorted(files.items()):
        pairs = brackets(tokens)
        kept, start = [], 0
        if pairs:
            for owner, fn, opening in function_items(tokens, pairs, 0, len(tokens)):
                name = tokens[fn + 1]
                modes, attrs = function_modes(tokens, pairs, fn)
                if "const" in modes:
                    continue
                counts[name] += 1
                key = "::".join(filter(None, (file, owner, name)))
                if "spec" in modes or attrs & {"spec", "open", "closed"}:
                    kind = "spec"
                elif "broadcast" in modes or attrs & {"broadcast", "broadcast_forall"}:
                    kind = "broadcast_proof"
                elif "proof" in modes | attrs:
                    kind = "proof"
                else:
                    kind = "exec"
                kinds[key] = kind
                closing = pairs[opening]
                body = tokens[opening:closing + 1]
                bodies[key] = item_digest([schema, kind, body])
                if modes | attrs <= {"proof"}:
                    safe.add(key)
                    kept.extend(tokens[start:opening + 1])
                    start = closing
        interfaces.append([file, sha("\x1f".join(kept + tokens[start:]).encode())])
    return ModuleIndex(item_digest([schema, mod, interfaces]), bodies, safe, kinds, any(n > 1 for n in counts.values()))


def module_index(root: Path, crate: str, mod: str, files: list[str] | None = None) -> ModuleIndex:
    if files is None:
        files = [file for file in visible_files(root, crate)
                 if file.startswith((Path(crate) / "src").as_posix() + "/") and module_path_of(crate, file) == mod]
    return index_module(mod, {file: live_tokens((root / file).read_bytes().decode()) for file in files})


def module_interface_digest(root: Path, crate: str, mod: str, files: list[str] | None = None) -> str:
    return module_index(root, crate, mod, files).interface


def module_fn_bodies(root: Path, crate: str, mod: str, files: list[str] | None = None
                     ) -> tuple[dict[str, str], dict[str, str], bool]:
    index = module_index(root, crate, mod, files)
    return index.bodies, index.kinds, index.ambiguous


def file_digests(file: Path, *, tokens=None, schema=5) -> tuple[str, str, str]:
    """Body, defining crate interface and downstream interface, from one read."""
    data = file.read_bytes().replace(b"\r\n", b"\n")
    if file.name == "Cargo.toml" or (file.name == "build.rs" and (file.parent / "Cargo.toml").is_file()):
        return (sha(data),) * 3
    live = live_tokens(data.decode(), schema=schema)
    if tokens is not None:
        tokens[file] = live
    own = sha("\x1f".join(interface_tokens(live)).encode())
    dep = sha("\x1f".join(interface_tokens(live, dependency=True)).encode()) if "closed" in live else own
    return sha("\x1f".join(live).encode()), own, dep


def body_digest(file: Path) -> str:
    return file_digests(file)[0]


def interface_digest(file: Path) -> str:
    return file_digests(file)[1]


def dep_interface_digest(file: Path) -> str:
    return file_digests(file)[2]


def module_path_of(crate: str, file: str) -> str:
    rel = Path(file).relative_to(crate, "src").as_posix()
    if rel in ("lib.rs", "main.rs"):
        return ""
    return rel.removesuffix(".rs").removesuffix("/mod").replace("/", "::")


def visible_files(root: Path, crate: str) -> list[str]:
    listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", crate],
                            cwd=root, capture_output=True, check=True).stdout.decode()
    files = []
    for file in sorted(set(filter(None, listed.split("\0")))):
        rel = Path(file).relative_to(crate).as_posix()
        if rel in ("Cargo.toml", "build.rs") or (rel.startswith("src/") and rel.endswith(".rs")):
            if (root / file).is_file():
                files.append(file)
    return files


def dependencies(root: Path, crate: str) -> list[str]:
    root = root.resolve()
    workspace = manifest(root, ".").get("workspace", {}).get("dependencies", {}) if (root / "Cargo.toml").exists() else {}
    seen = {crate}
    pending = [crate]
    while pending:
        folder = pending.pop()
        cargo = manifest(root, folder)
        for group in (cargo, *cargo.get("target", {}).values()):
            for kind in ("dependencies", "build-dependencies"):
                for name, dep in group.get(kind, {}).items():
                    base = root / folder
                    if isinstance(dep, dict) and dep.get("workspace"):
                        dep = workspace.get(name)
                        base = root
                    if not isinstance(dep, dict) or "path" not in dep:
                        continue
                    path = (base / dep["path"]).resolve()
                    if path.is_relative_to(root):
                        child = path.relative_to(root).as_posix()
                        if child not in seen:
                            seen.add(child)
                            pending.append(child)
    return sorted(seen - {crate})


def module_body_digest(root: Path, crate: str, mod: str, files: list[str], *, bodies=None, schema=5) -> str:
    if bodies is None:
        bodies = {file: file_digests(root / file, schema=schema)[0] for file in files}
    return compact([5 if schema == 5 else 2, mod, [[file, bodies[file]] for file in sorted(files)]])


class Snapshot:
    """One checkout read, sharing file digests across the census's overlapping dependency closures."""

    def __init__(self, root: Path, crate: str, cache=None, *, schema=5):
        cache = {} if cache is None else cache

        tokens = {}
        own = {file: file_digests(root / file, tokens=tokens, schema=schema) for file in visible_files(root, crate)}
        cache[schema, crate] = own
        deps = []
        for dep in dependencies(root, crate):
            if (schema, dep) not in cache:
                cache[schema, dep] = {file: file_digests(root / file, schema=schema)
                                      for file in visible_files(root, dep)}
            deps.append([dep, [[file, digests[1 if schema == 2 else 2]]
                               for file, digests in cache[schema, dep].items()]])
        interfaces = [[file, digests[1]] for file, digests in own.items()]
        self.interface = compact([3 if schema == 4 else schema, interfaces, deps, []])
        self.bodies = {file: digests[0] for file, digests in own.items()}
        groups = {}
        for file in self.bodies:
            if file.startswith((Path(crate) / "src").as_posix() + "/"):
                groups.setdefault(module_path_of(crate, file), []).append(file)
        self.indexes = {mod: index_module(mod, {file: tokens[root / file] for file in files}, schema=schema)
                        for mod, files in sorted(groups.items())}
        # Bind all other inputs independently for proof-only edits.
        inputs = [[file, digest] for file, digest in interfaces if root / file not in tokens]
        module_interfaces = [[mod, idx.interface] for mod, idx in self.indexes.items()]
        self.proof_interface = item_digest([schema, inputs, module_interfaces, deps])
        self.modules = {mod: module_body_digest(root, crate, mod, files, bodies=self.bodies, schema=schema)
                        for mod, files in sorted(groups.items())}
        self.source = compact([5 if schema == 5 else 2, self.interface, list(self.modules.items())])


def crate_interface_digest(root: Path, crate: str) -> str:
    return Snapshot(root, crate).interface


def crate_source_digest(root: Path, crate: str) -> str:
    return Snapshot(root, crate).source


def keyword_line(source, function) -> int:
    """The line of the word `fn`, by which the census knows a function."""
    at = function.first
    while source.word(at) == "#":
        at = source.pairs[at + 1] + 1
    while source.word(at) != "fn":
        at += 1
    return source.line(source.tokens[at].start)


def lines_of(source, places) -> dict:
    """The line of each function by its key in `mutants.Source`. Functions that share a key, as those of the impls of a
    type for two traits, have none."""
    found = {}
    for function in source.functions():
        found.setdefault(places(function), []).append(keyword_line(source, function))
    return {name: lines[0] for name, lines in found.items() if name and len(lines) == 1}


def places(root: Path, crate: str, entry: dict, current: Snapshot | None = None) -> dict[str, dict[str, str]]:
    """The file and the line of each required function. One whose name fits several functions of its file has no line, so
    the census keeps it open."""
    package = manifest(root, crate)["package"]["name"].replace("-", "_")
    whole = in_place_gates.Crate(root, crate, package, entry)
    found: dict[str, dict[str, str]] = {}
    for file in sorted(set(entry["required"].values()) & whole.files.keys()):
        named = lines_of(whole.files[file], lambda function: whole.name(file, *whole.binding(function)))
        if current:
            index = current.indexes[module_path_of(crate, file)]
            live = declaration_lines(whole.files[file])
            for key, kind in index.kinds.items():
                path, leaf = function_id(key)
                if kind in ("proof", "broadcast_proof") and path == file and leaf in live:
                    owner = key.partition("::")[2].rpartition("::")[0]
                    if name := whole.name(file, owner, leaf):
                        named[name] = live[leaf]
        kept = {str(line): name for name, line in sorted(named.items(), key=lambda row: row[1])
                if entry["required"].get(name) == file}
        if kept:
            found[file] = kept
    return found


def locations(functions: dict) -> frozenset[tuple[str, int]]:
    return frozenset((file, int(line)) for file, lines in functions.items() for line in lines)


def matching_interface(current: Snapshot, run: dict) -> bool:
    if run.get("interface") == current.interface:
        return True
    if not run.get("interface") or run.get("proof_interface") != current.proof_interface:
        return False
    return any(index.kinds[key] == "proof" for mod, index in current.indexes.items()
               for key in index.changed(run.get("modules", {}).get(mod, {})))


def dirty_functions(index: ModuleIndex, item: dict) -> list[str] | None:
    """A missing selection requires module evidence."""
    changed = index.changed(item)
    if 0 < len(changed) < len(index.bodies):
        return sorted(changed)
    return None


def function_id(key):
    return key.partition("::")[0], key.rpartition("::")[2]


def declaration_lines(source):
    """Include proof functions, which the mutation engine deliberately excludes."""
    lines = defaultdict(list)
    for i, word in enumerate(source.words):
        if word == "fn":
            lines[source.word(i + 1).removeprefix("r#")].append(source.line(source.tokens[i].start))
    return {name: rows[0] for name, rows in lines.items() if len(rows) == 1}


def recorded(root: Path, path: Path) -> dict[str, tuple[frozenset[tuple[str, int]], int]]:
    """Count current locations, including siblings moved by a body edit."""
    if not path.is_file():
        return {}
    document = json.loads(path.read_text())
    cache = {}
    found = {}
    schema = document.get("schema")
    for crate, run in document["crates"].items():
        fresh = set()
        modules = run.get("modules")
        if schema in (2, 3, 4, 5) and modules and (root / crate / "Cargo.toml").is_file():
            current = Snapshot(root, crate, cache, schema=schema)
            if run.get("interface") == current.interface or (schema >= 4 and matching_interface(current, run)):
                for mod, item in modules.items():
                    if mod not in current.modules:
                        continue
                    if item.get("body") == current.modules[mod]:
                        fresh.update(locations(item["functions"]))
                    elif schema >= 4 and (dirty := dirty_functions(current.indexes[mod], item)):
                        changed = {function_id(key) for key in dirty}
                        for file, lines in item["functions"].items():
                            live = declaration_lines(mutants.Source(file, (root / file).read_text()))
                            for name in lines.values():
                                leaf = name.rpartition("::")[2]
                                if (file, leaf) not in changed and leaf in live:
                                    fresh.add((file, live[leaf]))
        found[crate] = frozenset(fresh), len(locations(run["functions"])) - len(fresh)
    return found


def records(path: Path) -> dict:
    if path.is_file():
        document = json.loads(path.read_text())
        if document.get("schema") in (2, 3, 4, 5):
            return document["crates"]
    return {}


def control_digest(edit: dict) -> str:
    return compact(dict(sorted(edit.items())))


def control_key(edit: dict, current: Snapshot, version: str) -> dict:
    file = edit["file"]
    return {"digest": control_digest(edit), "verus": version, "interface": current.interface,
            "file": file, "body": current.bodies[file]}


def record(root: Path, crate: str, current: Snapshot, version: str, modules: dict, controls: dict,
           path: Path) -> None:
    if crate_source_digest(root, crate) != current.source:
        raise SystemExit(f"{crate} changed during the run, so nothing is recorded")
    revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, text=True,
                              capture_output=True, check=True).stdout.strip()
    functions = {file: lines for item in modules.values() for file, lines in item["functions"].items()}
    crates = records(path)
    crates[crate] = {"revision": revision, "verus": version, "source": current.source,
                     "interface": current.interface, "proof_interface": current.proof_interface,
                     "modules": modules, "functions": functions,
                     "controls": controls}
    document = {
        "$comment": "Written by in_place.py after a run whose report named each of these functions. Never edit it.",
        "schema": 5, "crates": dict(sorted(crates.items()))}
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, encoding="utf-8") as out:
        json.dump(document, out, indent=2, ensure_ascii=False)
        out.write("\n")
    Path(out.name).replace(path)


def focus(module: str) -> tuple[str, ...]:
    return ("--verify-only-module", module) if module else ("--verify-root",)


def proof_home(whole: in_place_gates.Crate, file: str, at: int) -> str:
    inline = [mod for start, end, mod in whole.inline.get(file, ()) if start < at < end]
    return "::".join(filter(None, [whole.module(file), *inline]))


def proof_homes(whole: in_place_gates.Crate, file: str) -> dict[str, str]:
    """Resolve the defining module even for methods named after a type in another file."""
    homes = {}
    for function in whole.files[file].functions():
        name = whole.name(file, *whole.binding(function))
        if name:
            homes[name] = proof_home(whole, file, function.opening)
    return homes


def dirty_modules(required: dict, current: Snapshot, before: dict) -> dict[str, list[str] | None]:
    previous = before.get("modules", {})
    dirty = {}
    for mod, contracts in sorted(required.items()):
        item = previous.get(mod, {})
        named = {name: file for file, lines in item.get("functions", {}).items() for name in lines.values()}
        if contracts != named:
            dirty[mod] = None
        elif item.get("body") != current.modules[mod]:
            dirty[mod] = dirty_functions(current.indexes[mod], item)
    return dirty


def focused_contracts(whole, contracts, selection):
    """Resolve selectors to full report names, including unregistered proof helpers."""
    by_name = defaultdict(list)
    for name, file in contracts.items():
        by_name[file, name.rpartition("::")[2]].append(name)
    selected = {}
    for key in selection:
        file, leaf = function_id(key)
        matches = by_name[file, leaf]
        owner = key.partition("::")[2].rpartition("::")[0]
        name = whole.name(file, owner, leaf)
        if not name or (matches and matches != [name]) or leaf not in declaration_lines(whole.files[file]):
            return None
        selected[name] = file
    return selected


def prove(root: Path, crate: str, entry: dict, *, full=False, plan=False, controls=None, path=VERIFIED,
          solver: Solver = Solver(), batch_size=1) -> int:
    current = Snapshot(root, crate)
    before = records(path).get(crate, {})
    required = {}
    for name, file in entry["required"].items():
        required.setdefault(module_path_of(crate, file), {})[name] = file
    version = None if plan else require_one_commit()
    whole_crate = (full or not before.get("modules") or not matching_interface(current, before)
                   or (version is not None and before.get("verus") != version))
    dirty = dict.fromkeys(sorted(required)) if whole_crate else dirty_modules(required, current, before)
    if not dirty:
        print(f"{crate}: all modules fresh (0 dirty)")
    focused = {}
    if dirty and not whole_crate:
        package = manifest(root, crate)["package"]["name"].replace("-", "_")
        whole = in_place_gates.Crate(root, crate, package, entry)
        for mod, selection in dirty.items():
            if selection and (selected := focused_contracts(whole, required[mod], selection)):
                focused[mod] = selected
    if plan:
        for mod in dirty:
            detail = "whole crate" if whole_crate else "whole module"
            if mod in focused:
                detail = "dirty functions: " + ", ".join(name.rpartition("::")[2] for name in focused[mod])
            print(f"{crate}: {mod or '<root>'}: {detail}")
        return 0

    keys = {name: control_key(edit, current, version) for name, edit in entry.get("controls", {}).items()}
    cached = {name: key for name, key in keys.items() if before.get("controls", {}).get(name) == key}
    pending = [name for name in controls or () if name not in cached]
    if not dirty and not pending:
        return 0
    with verus_workspace.workspace(root, RUST) as tree:
        if crate_source_digest(root, crate) != current.source:
            raise SystemExit(f"{crate} changed while copying the workspace")
        if whole_crate:
            verify(tree, crate, entry, entry["required"], solver=solver)
        elif dirty:
            homes = {}
            for mod in dirty:
                # The digest uses filesystem paths. Verus follows Rust's #[path] overrides.
                selected = focused.get(mod)
                by_home = {}
                for name, file in (selected or required[mod]).items():
                    if file not in homes:
                        homes[file] = proof_homes(whole, file)
                    home = homes[file].get(name, whole.module(file))
                    flags = focus(home)
                    if selected:
                        flags += ("--verify-function", name.rpartition("::")[2])
                    by_home.setdefault(flags, {})[name] = file
                for flags, contracts in by_home.items():
                    verify(tree, crate, entry, contracts, *flags, solver=solver)
        modules = {}
        named = places(root, crate, entry, current)
        for mod in sorted(required):
            files = set(required[mod].values())
            index = current.indexes[mod]
            modules[mod] = {"body": current.modules[mod], "mod_interface": index.interface,
                            "fn_bodies": index.bodies,
                            "functions": {file: lines for file, lines in named.items() if file in files}}
            if index.ambiguous:
                modules[mod]["fn_granular"] = False
        passed = run_controls(tree, crate, entry, pending, solver, batch_size)
        cached.update({name: keys[name] for name in passed})
        record(root, crate, current, version, modules, cached, path)
        return 0 if passed == set(pending) else 1


def hidden_from_areas(root: Path) -> frozenset[tuple[str, int]]:
    """The (file, line) of each contract behind the feature `verus`. An area mounts a file without that feature, so it never
    sees such a contract. The census asks this."""
    listed = subprocess.run(["git", "grep", "-lzF", 'feature = "verus"', "--", "*.rs"], cwd=root, text=True,
                            capture_output=True, check=False).stdout
    found = set()
    for file in filter(None, listed.split("\0")):
        if not (root / file).is_file():
            continue
        source = mutants.Source(file, (root / file).read_text())
        for function in source.functions():
            head = source.render(function.first, function.opening)
            before = [part.rpartition("#")[2] for part in head.split("verus_spec(")[:-1]]
            if before and all(GATED.search(gate) for gate in before):
                found.add((file, keyword_line(source, function)))
    return frozenset(found)


def judged(output: str, root: Path, function: str, file: str) -> bool:
    """Whether the postcondition of `function` in `file` failed. No other error counts."""
    answer = mutants.answered(output, root)
    for where, line, category, _ in answer.failures:
        if category != "postcondition not satisfied" or where != file:
            continue
        try:
            if rust_function_at(root / where, line) == function.rpartition("::")[2]:
                return True
        except ValueError:
            continue
    return False


@dataclass(frozen=True)
class Control:
    name: str
    function: str
    file: str
    module: str
    unique: bool
    start: int
    end: int
    lines: range | None  # Only independent body edits can share a run.


def control_targets(root, crate, entry, names):
    package = manifest(root, crate)["package"]["name"].replace("-", "_")
    whole = in_place_gates.Crate(root, crate, package, entry)
    counts = Counter()
    definitions = defaultdict(list)
    for file, source in whole.files.items():
        # Include proof functions and methods on other types, even when absent from the registry.
        for at, word in enumerate(source.words):
            if word == "fn":
                counts[proof_home(whole, file, at), source.word(at + 1).removeprefix("r#")] += 1
        for fn in source.functions():
            full = whole.name(file, *whole.binding(fn))
            definitions[file, full].append(fn)

    for name in names:
        edit = entry["controls"][name]
        function = edit["function"]
        file = entry["required"][function]
        matches = definitions[file, function]
        fn = matches[0] if len(matches) == 1 else None
        module = module_path_of(crate, file)
        if whole.homes or file in whole.inline:
            module = proof_home(whole, file, fn.opening) if fn else whole.module(file)
        leaf = function.rpartition("::")[2]
        unique = counts[module, leaf] == 1
        source = whole.files[edit["file"]]
        start = source.text.index(edit["find"])
        end = start + len(edit["find"])
        lines = None
        # A changed contract or const fn can affect another control's caller.
        if fn and edit["file"] == file and "const" not in source.words[fn.first:fn.opening]:
            opening = source.tokens[fn.opening].end
            closing = source.tokens[fn.closing].start
            if opening <= start < closing and (end <= closing or (
                    end == closing + 1 and edit["replace"].endswith("}"))):
                lines = range(source.line(start), source.line(end - 1) + 1)
        yield Control(name, function, file, module, unique, start, end, lines)


def control_batches(targets, size):
    groups = []
    for target in targets:
        if size == 1 or target.lines is None:
            yield [target]
            continue
        for group in groups:
            if all(other.function != target.function and (
                    other.file != target.file or other.lines.stop <= target.lines.start
                    or target.lines.stop <= other.lines.start) for other in group):
                group.append(target)
                if len(group) == size:
                    groups.remove(group)
                    yield group
                break
        else:
            groups.append([target])
    yield from groups


def failed_functions(output: str) -> set[str]:
    report = report_of(output)
    if not report or report["verification-results"].get("success") is not False:
        return set()
    outcomes = defaultdict(list)
    for key in ("times-ms", "smt", "smt-run-module-times"):
        if not isinstance(report, dict):
            return set()
        report = report.get(key)
    if not isinstance(report, list):
        return set()
    for module in report:
        if not isinstance(module, dict) or not isinstance(module.get("function-breakdown"), list):
            return set()
        for row in module["function-breakdown"]:
            if not isinstance(row, dict):
                return set()
            name = row.get("function")
            if isinstance(name, str):
                owner, sep, leaf = name.rpartition("::")
                outcomes[owner + sep + leaf.removeprefix("_VERUS_VERIFIED_")].append(row.get("success"))
    return {name for name, results in outcomes.items() if len(results) == 1 and results[0] is False}


def attempt_controls(root, crate, entry, group, solver):
    edits = defaultdict(list)
    for target in group:
        edit = entry["controls"][target.name]
        edits[root / edit["file"]].append((target.start, target.end, edit["replace"]))
    flags = [flag for module in sorted({target.module for target in group}) for flag in focus(module)]
    single = len(group) == 1
    if single and group[0].unique:
        flags.extend(["--verify-function", group[0].function.rpartition("::")[2]])
    with ExitStack() as restore:
        for path, changes in edits.items():
            original = path.read_bytes()
            text = original.decode().replace("\r\n", "\n").replace("\r", "\n")
            for start, end, replacement in sorted(changes, reverse=True):
                text = text[:start] + replacement + text[end:]
            restore.callback(path.write_bytes, original)
            path.write_text(text)
        options = ("--output-json", "--time-expanded", "--multiple-errors", "5" if single else "100")
        _, output = execute(root, crate, entry, *options, *flags, solver=solver)
        if single and group[0].unique:
            # Generated method names can differ from their source spelling.
            results = mutants.summary(output)
            if (not results and "--verify-function" in output) or (results and (
                    results.get("encountered-vir-error") or results.get("verified") == results.get("errors") == 0)):
                _, output = execute(root, crate, entry, *options, *focus(group[0].module), solver=solver)
        failed = failed_functions(output)
        passed = {target.name for target in group
                  if (single and target.unique or target.function in failed)
                  and judged(output, root, target.function, target.file)}
    return passed, output


def control(root: Path, crate: str, entry: dict, name: str, *, solver: Solver, target=None) -> bool:
    target = target or next(control_targets(root, crate, entry, [name]))
    passed, output = attempt_controls(root, crate, entry, [target], solver)
    if not passed:
        print(f"control {name}: NOT refused as declared")
        print(output, end="")
    return bool(passed)


def run_controls(root, crate, entry, names, solver, batch_size):
    passed = set()
    if not names:
        return passed
    targets = control_targets(root, crate, entry, dict.fromkeys(names))
    for group in control_batches(targets, batch_size):
        if len(group) > 1:
            confirmed, _ = attempt_controls(root, crate, entry, group, solver)
            passed.update(confirmed)
        for target in group:
            if target.name in passed or control(root, crate, entry, target.name, solver=solver, target=target):
                passed.add(target.name)
                print(f"control {target.name}: broke {target.function}, as it must")
    return passed


def check_datum(args, entry: dict) -> int:
    """Focus on the pinned crate in isolation. Never attribute a pass to the RTDB adapter."""
    crate = args.crate
    sources = datum_sources.geometry(ROOT)
    with tempfile.TemporaryDirectory(prefix="rtdb-datum-") as directory:
        tree = Path(directory)
        for path, data in sources.items():
            if path.is_relative_to(crate):
                (tree / path).parent.mkdir(parents=True, exist_ok=True)
                (tree / path).write_bytes(data)
        if found := problems(tree, crate, entry, product=ROOT):
            raise SystemExit("\n".join(found))
        if not args.names and not args.verify and args.controls is None:
            print(f"{crate}: {len(entry['required'])} required functions, {len(entry['controls'])} controls")
            return 0
        require_one_commit()
        workspace = sources[Path("datum/Cargo.toml")].decode()
        workspace = re.sub(r"^members\s*=\s*\[.*?\]", f'members = ["{crate}"]', workspace, count=1, flags=re.M | re.S)
        (tree / "Cargo.toml").write_text(workspace)
        package = tree / crate / "Cargo.toml"
        package.write_text(verus_workspace.with_vstd(package.read_text()))
        lock = tree / "Cargo.lock"
        shutil.copyfile(ROOT / "Cargo.lock", lock)
        product = verus_workspace.packages(lock.read_text())
        subprocess.run(["cargo", f"+{RUST}", "metadata", "--format-version", "1"], cwd=tree,
                       check=True, stdout=subprocess.DEVNULL)
        local = ("bijection-geometry", manifest(tree, crate)["package"]["version"], "", "")
        for dep in verus_workspace.packages(lock.read_text()) - product:
            name, version, source, _ = dep
            if (dep == local or source == f"git+{verus_workspace.GIT}?rev={verus_workspace.REVISION}#{verus_workspace.REVISION}"
                    or (name, version) in verus_workspace.BROUGHT):
                continue
            raise SystemExit(f"{crate}: unexpected dependency {name} {version} from {source}")
        if args.names:
            return check_names(tree, crate, entry)
        solver = Solver(args.spinoff_all, args.num_threads)
        verify(tree, crate, entry, entry["required"], solver=solver)
        selected = args.controls or list(entry.get("controls", {}))
        if args.verify:
            return 0
        passed = run_controls(tree, crate, entry, selected, solver, args.batch_size if args.batch_controls else 1)
        return 0 if passed == set(selected) else 1


def check_names(tree: Path, crate: str, entry: dict) -> int:
    status, output = execute(tree, crate, entry, "--no-verify")
    print(output, end="")
    print("names: " + ("accepted, nothing proved" if status == 0 else "REFUSED; what Verus did not reach is unchecked"))
    return status


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("crate")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--complete", action="store_true")
    mode.add_argument("--names", action="store_true")
    mode.add_argument("--verify", action="store_true")
    mode.add_argument("--controls", nargs="*", metavar="NAME")
    parser.add_argument("--batch-controls", action="store_true", help="group independent negative controls")
    parser.add_argument("--batch-size", type=int, default=8, metavar="K", help="maximum controls per batch (default 8)")
    mode.add_argument("--dirty-modules", "--plan", dest="plan", action="store_true",
                      help="show source changes without starting Verus or checking its installed version")
    parser.add_argument("--full", action="store_true", help="force a full crate proof")
    parser.add_argument("--spinoff-all", action=argparse.BooleanOptionalAction,
                        help="isolate each function in Z3 (BIJECTION_VERUS_SPINOFF_ALL=0/1, automatic with verus-z3-cache)")
    parser.add_argument("--num-threads", type=int, metavar="N",
                        help="Verus worker count (BIJECTION_VERUS_THREADS, default CPU count capped at 8)")
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be a positive integer")
    if args.batch_controls and args.controls is None:
        parser.error("--batch-controls requires --controls")
    if args.num_threads is not None and args.num_threads < 1:
        parser.error("--num-threads must be a positive integer")
    if args.full:
        if args.names or args.complete or args.plan:
            parser.error("--full requires proof mode")
        args.verify = args.controls is None
    crates = json.loads(REGISTRY.read_text())["crates"]
    upstream = Path(args.crate) == datum_sources.CRATE
    if upstream:
        if args.complete:
            parser.error("pinned Datum sources are read-only")
        crates[args.crate] = json.loads((ROOT / "verification/rtdb/datum_geometry.json").read_text())
    if args.crate not in crates:
        parser.error(f"{args.crate} is not registered")
    entry = crates[args.crate]
    if unknown := set(args.controls or ()) - entry.get("controls", {}).keys():
        parser.error(f"unknown controls: {sorted(unknown)}")
    if args.controls is not None and not entry.get("controls"):
        raise SystemExit(f"{args.crate} registers no controls")
    if upstream:
        if args.plan:
            print(f"{args.crate}: pinned Datum always requires a full proof")
            return 0
        return check_datum(args, entry)
    if args.plan:
        return prove(ROOT, args.crate, entry, plan=True)
    if args.complete:
        rest = in_place_gates.write(ROOT, args.crate, gaps(ROOT, args.crate, entry))
        print("\n".join([*map(str, rest), f"{args.crate}: " + (f"{len(rest)} left to do by hand" if rest else "complete")]))
        return 1 if rest else 0
    if found := problems(ROOT, args.crate, entry):
        raise SystemExit("\n".join(found))
    if not args.names and not args.verify and args.controls is None:
        print(f"{args.crate}: {len(entry['required'])} required functions, {len(entry.get('controls', {}))} controls")
        return 0
    if args.names:
        require_one_commit()
        with verus_workspace.workspace(ROOT, RUST) as tree:
            return check_names(tree, args.crate, entry)
    selected = None if args.verify else args.controls or list(entry["controls"])
    return prove(ROOT, args.crate, entry, full=args.full, controls=selected,
                 solver=Solver(args.spinoff_all, args.num_threads), batch_size=args.batch_size if args.batch_controls else 1)


if __name__ == "__main__":
    raise SystemExit(main())
