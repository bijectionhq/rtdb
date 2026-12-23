#!/usr/bin/env python3
"""Derive the production proof census from source.

Every production Rust function with a body and every enum (a decision-bearing
type) gets exactly one status:

  verified      a Verus contract on the shipped code, mounted by a Verus area, or
                in a Cargo Verus crate whose in-place body controls are registered
  linked        registered against a Lean reference (generated or proved equal),
                or a composition unit whose semantic law is named in the scope file
  glue          makes no decision, judged only by glue.py from the syntax tree and the
                types and paths of the source (scope `mechanical_glue`): a body of
                projection, construction and forwarding whose every callee resolves to
                covered code or to a listed decision-free library operation
  trusted       an explicit TCB entry: external_body, verifier::external,
                admit() or assume( in the body, or a trusted scope entry
  open          decides something and is not yet covered
  shell         a reviewed shell: census-classified.tsv records the review, but
                glue.py rejects its body (in scope, not covered)
  out-of-scope  a scope entry or test code, with its reason

The scan is a pure source inventory: it reads files and runs no compiler,
prover or test. The same engine serves Bijection, RTDB and Logkeeper; each
repository supplies its own scope file (`census-scope.json`) and manual
classifications (`census-classified.tsv`) beside this script.

  census.py                 rewrite census.tsv and census-units.tsv
  census.py --check         fail if the committed tables differ from source
  census.py --items [PATH]  print one row per item (optionally under PATH)
  census.py --why PATH      say what keeps each open function under PATH from being glue
  census.py --score         print the scoreboard line
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from glue import certify  # noqa: E402  (same directory)

# `type` declarations decide nothing: listed, but outside both numerator and denominator.
STATUSES = ("verified", "linked", "glue", "trusted", "open", "shell", "out-of-scope", "type")
# A review records a shell that decides something. It never covers one, and nothing is
# labelled glue by hand: glue.py alone says what is glue.
SHELL_BASIS = "reviewed shell: "
MANUAL = {"shell", "trusted", "out-of-scope"}
TIERS = {"kernel", "composition", "out-of-scope", "trusted"}
TEST_DIRS = {"tests", "benches", "examples", "fuzz", "fuzz_targets", "testdata", "test_support"}
TEST_FILES = re.compile(r"(?:^|/)(?:tests?|[a-z0-9_]+_tests?|test_[a-z0-9_]+|build)\.rs$")
MODIFIERS = {
    "pub", "crate", "super", "self", "in", "async", "unsafe", "const", "extern",
    "default", "open", "closed", "spec", "proof", "exec", "tracked", "ghost", "uninterp",
}
FN = re.compile(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)")
ENUM = re.compile(r"\benum\s+([A-Za-z_][A-Za-z0-9_]*)")
VERUS_MACRO = re.compile(r"\bverus!\s*\{")
CONTRACT = re.compile(r"\b(?:requires|ensures|returns)\b")
# Code compiled only when no Verus build looks (neither a mount nor Cargo Verus's
# `verus` feature): the verified body is not the shipped one.
SHIPPED_ONLY = re.compile(r"#\s*\[\s*cfg\s*\(\s*not\s*\(\s*verus_keep_ghost\s*\)\s*\)\s*\]"
                          r"|\bcfg!\s*\(\s*not\s*\(\s*verus_keep_ghost\s*\)\s*\)")
# A contract whose Verus build checks a body the shipped build does not run.
TWIN_BASIS = "contract checks a Verus-only body; the shipped body differs"
UNUSED_LINK = "linked to an unused definition"
UNCHECKED_BODY = re.compile(r"\bproof\s*\{[^{}]*(?<![.\w])(?:admit\s*\(\s*\)|assume\s*\()")
PATH_ATTR = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')
INCLUDE = re.compile(r'\binclude!\s*\(\s*"([^"]+)"\s*\)')
MOD_DECL = re.compile(r"\bmod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;")


# ---------------------------------------------------------------- lexing

def blank(source: str) -> str:
    """Replace comments and the contents of string and char literals with spaces.

    Newlines and every other offset are preserved, so positions in the result
    are positions in the source. Quotes stay so `extern "C"` remains a token.
    """
    out = list(source)
    i, n = 0, len(source)

    def wipe(a: int, b: int) -> None:
        for k in range(a, min(b, n)):
            if out[k] != "\n":
                out[k] = " "

    while i < n:
        c = source[i]
        if c == "/" and i + 1 < n and source[i + 1] == "/":
            j = source.find("\n", i)
            j = n if j < 0 else j
            wipe(i, j)
            i = j
        elif c == "/" and i + 1 < n and source[i + 1] == "*":
            depth, j = 1, i + 2
            while j < n and depth:
                if source.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif source.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            wipe(i, j)
            i = j
        elif c in "rb" and (i == 0 or not (source[i - 1].isalnum() or source[i - 1] == "_")):
            m = re.match(r'(?:br|rb|r)(#*)"', source[i:i + 260])
            if m:
                close = '"' + m.group(1)
                start = i + m.end()
                j = source.find(close, start)
                j = n if j < 0 else j
                wipe(start, j)
                i = j + len(close)
            elif source.startswith('b"', i):
                i += 1
            elif source.startswith("b'", i):
                i += 1
            else:
                i += 1
        elif c == '"':
            j = i + 1
            while j < n and source[j] != '"':
                j += 2 if source[j] == "\\" else 1
            wipe(i + 1, j)
            i = j + 1
        elif c == "'":
            m = re.match(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^\\'\n])'", source[i:i + 14])
            if m:
                wipe(i + 1, i + m.end() - 1)
                i += m.end()
            else:
                i += 1  # a lifetime or label
        else:
            i += 1
    return "".join(out)


def matching(code: str, pos: int) -> int:
    """Index of the bracket closing the one at `pos` (or len(code) - 1)."""
    pairs = {"{": "}", "(": ")", "[": "]"}
    stack = []
    for j in range(pos, len(code)):
        c = code[j]
        if c in pairs:
            stack.append(pairs[c])
        elif c in ")]}":
            if stack and stack[-1] == c:
                stack.pop()
                if not stack:
                    return j
            elif not stack:
                return j
    return len(code) - 1


def item_end(code: str, pos: int) -> tuple[int, int]:
    """From `pos`, find the item's body: (open brace, close brace) or (-1, end at `;`)."""
    depth = 0
    j = pos
    while j < len(code):
        c = code[j]
        if c in "([":
            depth += 1
        elif c in ")]":
            depth -= 1
        elif depth <= 0 and c == "{":
            return j, matching(code, j)
        elif depth <= 0 and c == ";":
            return -1, j
        j += 1
    return -1, len(code) - 1


def attributes_before(code: str, pos: int) -> tuple[int, str]:
    """Skip modifiers and attributes before an item keyword; return (start, attribute text)."""
    j = pos
    attrs: list[str] = []
    while True:
        k = j
        while k > 0 and code[k - 1].isspace():
            k -= 1
        if k == 0:
            return k, " ".join(attrs)
        prev = code[k - 1]
        if prev == "]":
            depth, a = 0, k - 1
            while a >= 0:
                if code[a] == "]":
                    depth += 1
                elif code[a] == "[":
                    depth -= 1
                    if depth == 0:
                        break
                a -= 1
            b = a - 1
            if b >= 0 and code[b] == "!":
                b -= 1
            if b >= 0 and code[b] == "#":
                attrs.append(code[b:k])
                j = b
                continue
            return k, " ".join(attrs)
        if prev == ")":
            a = k - 1
            depth = 0
            while a >= 0:
                if code[a] == ")":
                    depth += 1
                elif code[a] == "(":
                    depth -= 1
                    if depth == 0:
                        break
                a -= 1
            before = code[max(0, a - 8):a].rstrip()
            if before.endswith("pub"):
                j = a
                continue
            return k, " ".join(attrs)
        if prev == '"':
            a = code.rfind('"', 0, k - 1)
            if a >= 0 and code[max(0, a - 7):a].rstrip().endswith("extern"):
                j = a
                continue
            return k, " ".join(attrs)
        m = re.search(r"[A-Za-z_][A-Za-z0-9_]*$", code[max(0, k - 40):k])
        if m and m.group(0) in MODIFIERS:
            j = k - len(m.group(0))
            continue
        return k, " ".join(attrs)


def modifiers_before(code: str, start: int, pos: int) -> set[str]:
    return set(re.findall(r"[A-Za-z_]+", re.sub(r"#!?\[[^\]]*\]", " ", code[start:pos]))) & MODIFIERS


# ---------------------------------------------------------------- per-file scan

class Region:
    __slots__ = ("start", "end", "test", "ghost", "external", "verus")

    def __init__(self, start, end, test=False, ghost=False, external=False, verus=False):
        self.start, self.end = start, end
        self.test, self.ghost, self.external, self.verus = test, ghost, external, verus


def gated(attrs: str, flag: str) -> bool:
    """A `#[cfg(...)]` that requires `flag` (not `cfg_attr`, not `not(flag)`)."""
    for m in re.finditer(r"#!?\[\s*cfg\s*\((.*?)\)\s*\]", attrs, re.S):
        body = m.group(1)
        if re.search(rf"\b{flag}\b", body) and not re.search(rf"not\s*\(\s*{flag}\b", body):
            if not body.strip().startswith("any"):
                return True
    return False


def is_test_attr(attrs: str) -> bool:
    return gated(attrs, "test") or bool(re.search(r"#\[\s*(?:[a-z_]+::)*test\b", attrs))


def is_ghost_attr(attrs: str) -> bool:
    return gated(attrs, "verus_keep_ghost") or gated(attrs, "verus_verify")


def is_external_attr(attrs: str) -> bool:
    return bool(re.search(r"verifier::external\b(?!_)|verifier\s*\(\s*external\s*\)", attrs))


def impl_trait(code: str, pos: int) -> str:
    """The last path segment of the trait an `impl` at `pos` implements, or ''."""
    head = code[pos:code.find("{", pos)] if code.find("{", pos) >= 0 else ""
    m = re.search(r"([A-Za-z_][A-Za-z0-9_]*)\s*(?:<[^{}]*>)?\s+for\b", head)
    return m.group(1) if m else ""



def scan(text: str, impl_contracts: dict | None = None) -> dict:
    """`impl_contracts` maps an attribute macro that emits its impl inside `verus!`
    to {trait: [methods whose contract the trait declares]}."""
    code = blank(text)
    head = code[:4000]
    file_test = bool(re.search(r"#!\[\s*cfg\s*\(\s*test\s*\)\s*\]", head))
    file_ghost = bool(re.search(r"#!\[\s*cfg\s*\(\s*verus_keep_ghost\s*\)\s*\]", head))
    regions: list[Region] = []
    gated_mods: dict[str, str] = {}

    for m in VERUS_MACRO.finditer(code):
        brace = code.index("{", m.start())
        start, attrs = attributes_before(code, m.start())
        regions.append(Region(brace, matching(code, brace), test=is_test_attr(attrs),
                              ghost=is_ghost_attr(attrs), verus=True))
    contracted_impls: list[tuple[int, int, set[str]]] = []
    for m in re.finditer(r"\b(mod|impl|trait)\b", code):
        start, attrs = attributes_before(code, m.start())
        if not attrs:
            continue
        if m.group(1) == "impl" and impl_contracts:
            for macro, traits in impl_contracts.items():
                if re.search(rf"#\[\s*(?:[A-Za-z_][A-Za-z0-9_]*\s*::\s*)*{macro}\b", attrs):
                    methods = traits.get(impl_trait(code, m.end()))
                    brace, end = item_end(code, m.end())
                    if methods and brace >= 0:
                        contracted_impls.append((brace, end, set(methods)))
        test, ghost, external = is_test_attr(attrs), is_ghost_attr(attrs), is_external_attr(attrs)
        if not (test or ghost or external):
            continue
        brace, end = item_end(code, m.end())
        if brace < 0 and m.group(1) == "mod":
            decl = MOD_DECL.match(code, m.start())
            if decl:
                path = PATH_ATTR.search(text[start:m.start()])
                gated_mods[path.group(1) if path else decl.group(1)] = "test" if test else "ghost" if ghost else "external"
            continue
        if brace >= 0:
            regions.append(Region(brace, end, test=test, ghost=ghost, external=external))

    def inside(pos):
        return [r for r in regions if r.start < pos < r.end]

    items = []
    for kind, pattern in (("fn", FN), ("enum", ENUM)):
        for m in pattern.finditer(code):
            start, attrs = attributes_before(code, m.start())
            mods = modifiers_before(code, start, m.start())
            around = inside(m.start())
            if kind == "fn" and (mods & {"spec", "proof"}):
                continue
            if any(r.ghost for r in around) or is_ghost_attr(attrs) or file_ghost:
                continue
            brace, end = item_end(code, m.end())
            if kind == "fn" and brace < 0:
                continue  # a declaration without a body decides nothing
            in_verus = any(r.verus for r in around)
            sig = code[m.end():brace] if brace >= 0 else ""
            contract = bool(
                re.search(r"verus_spec\s*\(", attrs) and CONTRACT.search(attrs)
            ) or (in_verus and bool(CONTRACT.search(sig)))
            if kind == "fn" and not contract and any(
                    a < m.start() < b and m.group(1) in methods for a, b, methods in contracted_impls):
                # The macro emits this impl inside verus!, where Verus checks the
                # method against the contract its trait declares.
                contract = True
            if kind == "enum":
                # A type is in Verus's view when it is declared in verus! or carries a Verus attribute.
                contract = in_verus or "verus" in attrs
            body = code[brace:end] if brace >= 0 else ""
            items.append({
                "kind": kind,
                "name": m.group(1),
                "line": text.count("\n", 0, m.start()) + 1,
                "test": file_test or is_test_attr(attrs) or any(r.test for r in around),
                "external": is_external_attr(attrs) or "external_body" in attrs
                or any(r.external for r in around),
                "unchecked": bool(UNCHECKED_BODY.search(body)) and kind == "fn",
                "divergent": kind == "fn" and bool(SHIPPED_ONLY.search(body)),
                "contract": contract,
            })
    return {"items": items, "gated_mods": gated_mods}


# ---------------------------------------------------------------- repository model

class Repo:
    def __init__(self, root: Path, scope_path: Path):
        self.root = root
        self.scope = json.loads(scope_path.read_text())
        self.units = sorted(self.scope["units"], key=lambda u: -len(u["prefix"]))
        for unit in self.units:
            if unit["tier"] not in TIERS:
                raise SystemExit(f"census-scope.json: unknown tier {unit['tier']!r} for {unit['prefix']}")
            if unit["tier"] != "kernel" and not unit.get("reason"):
                raise SystemExit(f"census-scope.json: {unit['prefix']} needs a reason")

    def git_files(self, *patterns: str) -> list[str]:
        out = subprocess.check_output(["git", "ls-files", "-z", "--", *patterns], cwd=self.root, text=True)
        return sorted(p for p in out.split("\0") if p and (self.root / p).is_file())

    def production(self) -> list[str]:
        excluded = tuple(self.scope.get("exclude", []))
        return [p for p in self.git_files("*.rs") if not p.startswith(excluded)]

    def crate_of(self, path: str) -> str:
        parent = Path(path).parent
        while True:
            if (self.root / parent / "Cargo.toml").is_file():
                return str(parent) if str(parent) != "." else self.scope.get("root_crate", ".")
            if parent == Path("."):
                return self.scope.get("root_crate", ".")
            parent = parent.parent

    def own_crates(self) -> set[str]:
        """Package and library names of the repository's crates outside the trusted tier."""
        names: set[str] = set()
        for manifest in self.git_files("Cargo.toml", "*/Cargo.toml"):
            if self.unit_rule(manifest)["tier"] == "trusted":
                continue
            text = (self.root / manifest).read_text(errors="replace")
            for section in ("package", "lib"):
                m = re.search(rf"(?ms)^\[{section}\]\s*\n(?:[^\[]*?\n)?name\s*=\s*\"([^\"]+)\"", text)
                if m:
                    names.add(m.group(1).replace("-", "_"))
        return names

    def unit_rule(self, path: str) -> dict:
        for unit in self.units:
            if path.startswith(unit["prefix"]):
                return unit
        return {"prefix": "", "tier": "kernel"}

    def mounts(self) -> dict[str, set[str]]:
        """Shipped files each Verus area stages for its units.

        With a `verus_staging` scope entry (the runner's own source graph), a file counts
        as mounted exactly when the runner stages it for some unit. Without one, every
        area is a single unit and the files reachable from its directory by #[path],
        include! or a manifest source are mounted. In both cases an area with units may
        not list `model_modules` at area level: the runner stages only unit mounts, so
        such a list would claim sources that no proof reads.
        """
        if self.scope.get("verus_staging"):
            return self.staged_mounts()
        mounted: dict[str, set[str]] = defaultdict(set)
        for root in self.scope.get("verus_areas", []):
            base = self.root / root
            for manifest in sorted(base.glob("*/area.json")):
                area = manifest.parent.name
                pending = [p for p in manifest.parent.rglob("*.rs")]
                data = json.loads(manifest.read_text())
                reject_area_modules(manifest, data)
                units = data.get("units") or {area: data}
                for unit in units.values():
                    for module in unit.get("model_modules", []):
                        if module.get("source"):
                            pending.append(self.root / module["source"])
                seen: set[Path] = set()
                while pending:
                    source = pending.pop().resolve()
                    if source in seen or not source.is_file():
                        continue
                    seen.add(source)
                    try:
                        rel = str(source.relative_to(self.root))
                    except ValueError:
                        continue
                    if not rel.startswith("verification/"):
                        mounted[rel].add(area)
                    text = blank_keep_strings(source.read_text(errors="replace"))
                    for target in PATH_ATTR.findall(text) + INCLUDE.findall(text):
                        pending.append(source.parent / target)
        return mounted

    def graph(self):
        """The runner's source graph module named by `verus_staging`, or None."""
        if not self.scope.get("verus_staging"):
            return None
        if not hasattr(self, "_graph"):
            graph_path = (self.root / self.scope["verus_staging"]).resolve()
            sys.path.insert(0, str(graph_path.parent))
            try:
                self._graph = __import__(graph_path.stem)
            finally:
                sys.path.pop(0)
        return self._graph

    def staged_mounts(self) -> dict[str, set[str]]:
        """Use the runner's source graph: a file is mounted when some unit stages it."""
        graph = self.graph()
        mounted: dict[str, set[str]] = defaultdict(set)
        support = graph.load_support_modules(self.root)
        for root in self.scope.get("verus_areas", []):
            for manifest in sorted((self.root / root).glob("*/area.json")):
                area = manifest.parent.name
                data = graph.load_verus_area(manifest)
                reject_area_modules(manifest, data)
                for unit in graph.area_units(area, data).values():
                    for rel in graph.resolve_unit(self.root, area, unit, support, []):
                        if rel.endswith(".rs") and not rel.startswith("verification/"):
                            mounted[rel].add(area)
        return mounted

    def in_place_controlled(self) -> dict[str, str]:
        """Cargo Verus crates (`[package.metadata.verus] verify = true`) with registered controls.

        A crate verified in place by Cargo Verus counts like a Verus area once the
        in-place registry holds at least one body control on that crate's own files:
        the mutation must make the crate's own run fail the mutated function's
        postcondition. Maps the crate directory to the registry's name for the basis.
        """
        entry = self.scope.get("in_place_controls")
        if not entry:
            return {}
        registry = json.loads((self.root / entry).read_text())
        controlled: dict[str, str] = {}
        for crate, controls in registry.get("crates", {}).items():
            manifest = self.root / crate / "Cargo.toml"
            if not manifest.is_file():
                raise SystemExit(f"{entry}: {crate} has no Cargo.toml")
            if not re.search(r"(?ms)^\[package\.metadata\.verus\]\s*\n[^\[]*?^verify\s*=\s*true\b",
                             manifest.read_text()):
                raise SystemExit(f"{entry}: {crate} has not opted into Cargo Verus")
            if not controls:
                raise SystemExit(f"{entry}: {crate} registers no controls")
            for name, control in controls.items():
                if not control.get("file", "").startswith(crate + "/"):
                    raise SystemExit(f"{entry}: {name} mutates {control.get('file')} outside {crate}")
                for key in ("item", "declaration", "find"):
                    if not control.get(key):
                        raise SystemExit(f"{entry}: {name} needs {key}")
                if not isinstance(control.get("replace"), str) or control["replace"] == control["find"]:
                    raise SystemExit(f"{entry}: {name} needs a replace that differs from its find")
                path = self.root / control["file"]
                text = path.read_text() if path.is_file() else ""
                if not re.search(rf"\bfn\s+{re.escape(control['declaration'])}\b", text):
                    raise SystemExit(f"{entry}: {name} declaration {control['declaration']} is not in {control['file']}")
                if graph := self.graph():
                    try:  # the runner's own edit: `find` once within the declaration
                        graph.mutate_source(text, control)
                    except ValueError as error:
                        raise SystemExit(f"{entry}: {name}: {error}")
            controlled[crate] = f"cargo-verus {crate}"
        return controlled

    def links(self) -> dict[tuple[str, str], str]:
        linked: dict[tuple[str, str], str] = {}
        self.registrations: list[tuple[str, str]] = []
        for entry in self.scope.get("links", []):
            if entry.endswith(".py"):  # a live registry: the module's links(root)
                path = (self.root / entry).resolve()
                sys.path.insert(0, str(path.parent))
                try:
                    registry = __import__(path.stem)
                finally:
                    sys.path.pop(0)
                linked.update(registry.links(self.root))
                continue
            data = json.loads((self.root / entry).read_text())
            if "registrations" in data:  # Bijection Link registrations
                for reg in data["registrations"]:
                    if reg.get("lean"):
                        linked[(reg["source"], reg["function"])] = reg["lean"]
                        self.registrations.append((reg["source"], reg["function"]))
            else:  # RTDB specs.json: area -> file -> {rust function: lean}
                for files in data.values():
                    for source, functions in files.items():
                        for function, lean in functions.items():
                            if lean:
                                linked[(source, function)] = lean
        return linked

    def unused_links(self, linked) -> set[tuple[str, str]]:
        """Links whose Lean definition no theorem reaches, by the module named in `lean_reach`
        (its `LeanIndex` and `lean_backing`: lexical reach from every non-link theorem)."""
        entry = self.scope.get("lean_reach")
        if not entry:
            return set()
        path = (self.root / entry).resolve()
        sys.path.insert(0, str(path.parent))
        try:
            reach = __import__(path.stem)
        finally:
            sys.path.pop(0)
        index = reach.LeanIndex()
        guarantees = json.loads(reach.GUARANTEES.read_text())["guarantees"]
        backing = reach.lean_backing(index, guarantees)
        return {key for key, lean in linked.items() if backing.get(lean) is None}

    def link_issues(self) -> tuple[list, list]:
        """Registrations naming a function absent from its source, and registrations on Verus models."""
        stale, models, texts = [], [], {}
        for source, function in getattr(self, "registrations", []):
            if source.startswith("verification/"):
                models.append((source, function))
                continue
            if source not in texts:
                file = self.root / source
                texts[source] = blank(file.read_text(errors="replace")) if file.is_file() else None
            name = function.rsplit("::", 1)[-1]
            if texts[source] is None or not re.search(rf"\bfn\s+{re.escape(name)}\b", texts[source]):
                stale.append((source, function))
        return sorted(set(stale)), sorted(set(models))

    def manual(self) -> dict[tuple[str, str], tuple[str, str]]:
        path = HERE / "census-classified.tsv"
        out = {}
        if not path.is_file():
            return out
        with path.open(newline="") as f:
            for row in csv.DictReader(f, delimiter="\t"):
                if row["status"] not in MANUAL or not row["reason"].strip():
                    raise SystemExit(f"census-classified.tsv: {row['path']} {row['item']}: "
                                     f"status must be one of {sorted(MANUAL)} with a reason")
                out[(row["path"], row["item"])] = (row["status"], row["reason"])
        return out


def reject_area_modules(manifest: Path, data: dict) -> None:
    if "units" in data and data.get("model_modules"):
        listed = sorted({m.get("source", m.get("name", "?")) for m in data["model_modules"]})
        raise SystemExit(f"{manifest}: area-level model_modules in an area with units are staged by no unit; "
                         f"mount each in a unit or drop it: {', '.join(listed)}")


def blank_keep_strings(text: str) -> str:
    return re.sub(r"//[^\n]*", "", text)


def path_is_test(path: str) -> bool:
    parts = path.split("/")
    return bool(TEST_DIRS & set(parts[:-1])) or bool(TEST_FILES.search(path))


def resolve_gated(path: str, name: str) -> list[str]:
    here = Path(path)
    stem_dir = here.parent if here.name in {"mod.rs", "lib.rs", "main.rs"} else here.parent / here.stem
    if name.endswith(".rs"):
        return [str((here.parent / name))]
    return [str(stem_dir / f"{name}.rs"), str(stem_dir / name / "mod.rs")]


def census(repo: Repo):
    files = repo.production()
    mounted = repo.mounts()
    controlled = repo.in_place_controlled()
    linked = repo.links()
    # A link counts only when some theorem uses its Lean definition (scope `lean_reach`).
    unused = repo.unused_links(linked)
    manual = repo.manual()
    used_manual: set[tuple[str, str]] = set()
    scanned = {}
    gated_files: dict[str, str] = {}
    for path in files:
        scanned[path] = scan((repo.root / path).read_text(errors="replace"), repo.scope.get("impl_contracts"))
        for name, why in scanned[path]["gated_mods"].items():
            for target in resolve_gated(path, name):
                gated_files[str(Path(target))] = why
    # A gated module gates every file below it.
    def gate_of(path: str) -> str | None:
        p = Path(path)
        if path in gated_files:
            return gated_files[path]
        for parent in p.parents:
            if str(parent) == ".":
                break
            for key in (str(parent.with_suffix(".rs")), str(parent / "mod.rs")):
                if key in gated_files and key != path:
                    return gated_files[key]
        return None

    rows = []
    for path in files:
        rule = repo.unit_rule(path)
        gate = gate_of(path)
        if gate == "ghost":
            continue
        file_test = path_is_test(path) or gate == "test"
        areas = sorted(mounted.get(path, ()))
        for item in scanned[path]["items"]:
            name = item["name"]
            key = (path, name)
            if file_test or item["test"]:
                status, basis = "out-of-scope", "test code"
            elif rule["tier"] == "out-of-scope":
                status, basis = "out-of-scope", rule["reason"]
            elif item["kind"] == "enum":
                status, basis = "type", "type declaration"
            elif rule["tier"] == "trusted":
                status, basis = "trusted", rule["reason"]
            elif item["external"] or item["unchecked"] or gate == "external":
                status = "trusted"
                basis = "admit/assume in body" if item["unchecked"] else "verifier external"
            elif item.get("divergent") and item["contract"]:
                status, basis = "open", TWIN_BASIS
            elif key in linked and key not in unused and item["kind"] == "fn":
                status, basis = "linked", linked[key]
            elif ((path, name + "_spec") in linked and (path, name + "_spec") not in unused
                  and item["contract"] and areas):
                # The exec function's contract equates it with the registered spec.
                status, basis = "linked", linked[(path, name + "_spec")]
            elif (key in unused and item["kind"] == "fn") or (
                    (path, name + "_spec") in unused and item["contract"] and areas):
                # Its contract or link equates it with a Lean definition no theorem uses:
                # a transliteration that constrains nothing.
                status, basis = "open", UNUSED_LINK
            elif areas and item["contract"]:
                status, basis = "verified", ",".join(areas)
            elif item["contract"] and repo.crate_of(path) in controlled:
                status, basis = "verified", controlled[repo.crate_of(path)]
            elif rule["tier"] == "composition":
                law = rule.get("law")
                status, basis = ("linked", f"composition law {law}") if law else ("open", "composition: law owed")
            else:
                status = "open"
                if areas:
                    basis = "mounted without its own contract"
                elif item["contract"]:
                    basis = "contract not mounted by any area"
                else:
                    basis = "-"
            reviewed = None
            if status == "open":
                for probe in (key, (path, "*")):
                    if probe in manual:
                        status, basis = manual[probe]
                        used_manual.add(probe)
                        break
                if status == "shell":
                    status, reviewed = "open", basis  # glue.py may still certify it
            rows.append({
                "path": path, "line": item["line"], "kind": item["kind"], "name": name,
                "unit": repo.crate_of(path), "tier": "test" if basis == "test code" else rule["tier"],
                "status": status, "basis": basis, "item": item, "reviewed": reviewed,
            })
    stale = sorted(set(manual) - used_manual)
    if repo.scope.get("mechanical_glue"):
        certify(rows, repo.scope["mechanical_glue"], repo.root, files,
                [u["prefix"] for u in repo.units if u["tier"] == "trusted"])
    certified, needed = set(), set()
    for r in rows:
        if r.get("reviewed") is None:
            continue
        # A review is found by its item, or by "*" for its whole file.
        entry = next(e for e in ((r["path"], r["name"]), (r["path"], "*")) if e in manual)
        if r["status"] == "glue":
            certified.add(entry)
        elif r["status"] == "open":
            r["status"], r["basis"] = "shell", SHELL_BASIS + r["reviewed"]
            needed.add(entry)
    # Several functions of a file can share a name: the review stays while one needs it.
    stale += sorted(certified - needed)
    return rows, stale


# ---------------------------------------------------------------- tables

def tally(rows):
    c = Counter(r["status"] for r in rows)
    return [c[s] for s in STATUSES]


def score(counts) -> tuple[int, int, float]:
    by = dict(zip(STATUSES, counts))
    covered = by["verified"] + by["linked"] + by["glue"]
    in_scope = sum(counts) - by["out-of-scope"] - by["type"]
    return covered, in_scope, (100.0 * covered / in_scope if in_scope else 0.0)


def scoreboard(name: str, rows, issues=None) -> str:
    counts = tally(rows)
    covered, in_scope, pct = score(counts)
    by = dict(zip(STATUSES, counts))
    kernel = [r for r in rows if r["tier"] == "kernel"]
    kc, ki, kp = score(tally(kernel))
    # Two numbers beside the strict one. A reviewed shell is no decision left to prove, so it
    # leaves the first denominator; the second says how much rests on a review and no proof.
    deciding = in_scope - by["shell"]
    return (f"{name}: covered {covered}/{in_scope} in scope = {pct:.2f}% "
            f"[decisions covered {covered}/{deciding} = {100.0 * covered / deciding if deciding else 0.0:.2f}%; "
            f"shells reviewed {by['shell']}/{in_scope} = {100.0 * by['shell'] / in_scope if in_scope else 0.0:.2f}%] "
            f"(verified {by['verified']}, linked {by['linked']}, glue {by['glue']}; "
            f"trusted {by['trusted']}, open {by['open']}, reviewed shell {by['shell']}; "
            f"out of scope {by['out-of-scope']}; "
            f"types {by['type']}); kernel tier {kc}/{ki} = {kp:.2f}%; "
            f"Verus-only twins {sum(r['basis'] == TWIN_BASIS for r in rows)}; "
            f"unused links {sum(r['basis'] == UNUSED_LINK for r in rows)}"
            + (f"; stale Link registrations {len(issues[0])}, on Verus models {len(issues[1])}" if issues else ""))


def render(rows, name: str, issues=None) -> tuple[str, str]:
    header = ["path", "unit", "tier", "items"] + list(STATUSES) + ["areas"]
    by_file = defaultdict(list)
    for r in rows:
        by_file[r["path"]].append(r)
    out = io.StringIO()
    w = csv.writer(out, delimiter="\t", lineterminator="\n")
    w.writerow(header)
    for path in sorted(by_file):
        rs = by_file[path]
        areas = sorted({a for r in rs if r["status"] == "verified" for a in r["basis"].split(",")})
        tiers = sorted({r["tier"] for r in rs})
        w.writerow([path, rs[0]["unit"], "+".join(tiers), len(rs), *tally(rs), ";".join(areas) or "-"])
    by_unit = defaultdict(list)
    for r in rows:
        by_unit[(r["unit"], r["tier"] if r["tier"] != "test" else "-")].append(r)
    units = io.StringIO()
    w = csv.writer(units, delimiter="\t", lineterminator="\n")
    w.writerow(["unit", "tier", "items"] + list(STATUSES) + ["covered_pct"])
    merged = defaultdict(list)
    for (unit, _), rs in by_unit.items():
        merged[unit].extend(rs)
    for unit in sorted(merged):
        rs = merged[unit]
        tiers = sorted({r["tier"] for r in rs} - {"test"}) or ["test"]
        c, i, p = score(tally(rs))
        w.writerow([unit, "+".join(tiers), len(rs), *tally(rs), f"{p:.2f}" if i else "-"])
    c, i, p = score(tally(rows))
    w.writerow(["TOTAL", "-", len(rows), *tally(rows), f"{p:.2f}"])
    units.write(f"# {scoreboard(name, rows, issues)}\n")
    return out.getvalue(), units.getvalue()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--items", nargs="?", const="", metavar="PATH")
    parser.add_argument("--why", metavar="PATH")
    parser.add_argument("--score", action="store_true")
    args = parser.parse_args(argv)
    scope_path = HERE / "census-scope.json"
    scope = json.loads(scope_path.read_text())
    root = (HERE / scope["root"]).resolve()
    repo = Repo(root, scope_path)
    rows, stale = census(repo)
    name = scope["name"]
    issues = repo.link_issues() if repo.registrations else None
    if args.items is not None:
        w = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
        w.writerow(["path", "line", "kind", "name", "unit", "tier", "status", "basis"])
        for r in rows:
            if r["path"].startswith(args.items):
                w.writerow([r[k] for k in ("path", "line", "kind", "name", "unit", "tier", "status", "basis")])
        return 0
    if args.why is not None:
        for r in rows:
            if r["path"].startswith(args.why) and "reason" in r:
                print(f"{r['path']}:{r['line']} {r['name']} {r['reason']}")
        return 0
    files_tsv, units_tsv = render(rows, name, issues)
    if args.score:
        print(scoreboard(name, rows, issues))
        return 0
    targets = {HERE / "census.tsv": files_tsv, HERE / "census-units.tsv": units_tsv}
    for entry in stale:
        print(f"stale classification (no open item needs it): {entry[0]} {entry[1]}", file=sys.stderr)
    for source, function in (issues or ([], []))[0]:
        print(f"stale Link registration (no such function): {source} {function}", file=sys.stderr)
    for source, function in (issues or ([], []))[1]:
        print(f"Link registration on a Verus model, shipped binding owed: {source} {function}", file=sys.stderr)
    if args.check:
        bad = [str(p.relative_to(root)) for p, text in targets.items()
               if not p.is_file() or p.read_text() != text]
        if bad or stale:
            print("census differs from source: " + ", ".join(bad), file=sys.stderr)
            return 1
        return 0
    for p, text in targets.items():
        p.write_text(text)
    print(scoreboard(name, rows, issues))
    return 0


if __name__ == "__main__":
    sys.exit(main())
