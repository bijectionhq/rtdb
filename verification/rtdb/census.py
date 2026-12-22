#!/usr/bin/env python3
"""Derive the production proof census from source.

Every production Rust function with a body and every enum (a decision-bearing
type) gets exactly one status:

  verified      a Verus contract on the shipped code, mounted by a Verus area, or
                in a Cargo Verus crate whose in-place body controls are registered
  linked        registered against a Lean reference (generated or proved equal),
                or a composition unit whose semantic law is named in the scope file
  glue          makes no decision, judged mechanically only (scope `mechanical_glue`,
                see the section of that name below): a body
                with no branch, loop, early exit, comparison, arithmetic, cast,
                indexing, closure, boolean literal or bare `None` answer, whose every call resolves
                to covered code or to a listed decision-free library operation; a `?` is
                allowed only directly on such a call's result (error propagation)
  trusted       an explicit TCB entry: external_body, verifier::external,
                admit() or assume( in the body, or a trusted scope entry
  open          decides something and is not yet covered
  shell         a reviewed shell: census-classified.tsv labels it glue, but the
                mechanical rule rejects its body (in scope, not covered)
  out-of-scope  a scope entry or test code, with its reason

The scan is a pure source inventory: it reads files and runs no compiler,
prover or test. The same engine serves Bijection, RTDB and Logkeeper; each
repository supplies its own scope file (`census-scope.json`) and manual
classifications (`census-classified.tsv`) beside this script.

  census.py                 rewrite census.tsv and census-units.tsv
  census.py --check         fail if the committed tables differ from source
  census.py --items [PATH]  print one row per item (optionally under PATH)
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
# `type` declarations decide nothing: listed, but outside both numerator and denominator.
STATUSES = ("verified", "linked", "glue", "trusted", "open", "shell", "out-of-scope", "type")
# A manual `glue` label the mechanical rule rejects: a reviewed shell, in scope and not covered.
SHELL_BASIS = "reviewed shell (mechanical glue rule rejects the body): "
MANUAL = {"glue", "trusted", "out-of-scope"}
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


IMPL = re.compile(r"\bimpl\b")
STRUCT = re.compile(r"\bstruct\s+([A-Za-z_][A-Za-z0-9_]*)")
# Wrappers a field's methods reach through (Deref, or a lock guard the scan read as trusted).
FIELD_WRAPPERS = {"Arc", "Rc", "Box", "Mutex", "RwLock", "Cell", "RefCell", "OnceLock", "OnceCell"}


def skip_generics(head: str) -> str:
    """`head` without a leading `<...>` (an impl's own generics)."""
    h = head.lstrip()
    if not h.startswith("<"):
        return h
    depth = 0
    for j, c in enumerate(h):
        depth += {"<": 1, ">": -1}.get(c, 0)
        if depth == 0:
            return h[j + 1:]
    return ""


def type_name(text: str) -> str:
    """The type a type expression names, through references and FIELD_WRAPPERS: the
    last path segment (`&mut store::Holdoffs<K>` -> `Holdoffs`, `Arc<Mutex<X>>` -> `X`)."""
    while True:
        m = re.match(r"\s*(?:&\s*(?:'[A-Za-z_]\w*\s+)?(?:mut\s+)?)?(?:dyn\s+)?"
                     r"((?:[A-Za-z_]\w*\s*::\s*)*)([A-Za-z_]\w*)\s*(<)?", text)
        if not m:
            return ""
        if m.group(2) in FIELD_WRAPPERS and m.group(3):
            text = text[m.end():]
            continue
        return m.group(2)


def impl_owners(code: str) -> list[tuple[int, int, str]]:
    """(open brace, close brace, self type) of each `impl` block."""
    out = []
    for m in IMPL.finditer(code):
        brace = code.find("{", m.end())
        semi = code.find(";", m.end())
        if brace < 0 or 0 <= semi < brace:
            continue
        head = skip_generics(code[m.end():brace])
        head = re.split(r"\bwhere\b", head)[0]
        target = re.search(r"\bfor\s+(.*)$", head, re.S)
        out.append((brace, matching(code, brace), type_name(target.group(1) if target else head)))
    return out


def struct_fields(code: str) -> dict[str, dict[str, str]]:
    """Each braced struct of a file: field name -> the type it names (see type_name)."""
    out: dict[str, dict[str, str]] = {}
    for m in STRUCT.finditer(code):
        brace = code.find("{", m.end())
        semi = code.find(";", m.end())
        if brace < 0 or 0 <= semi < brace or "(" in code[m.end():brace]:
            continue
        body, depth, part, parts = code[brace + 1:matching(code, brace)], 0, "", []
        for c in body:
            depth += {"<": 1, "(": 1, "[": 1, "{": 1, ">": -1, ")": -1, "]": -1, "}": -1}.get(c, 0)
            if c == "," and depth == 0:
                parts.append(part)
                part = ""
            else:
                part += c
        parts.append(part)
        fields = {}
        for field in parts:
            f = re.match(r"\s*(?:#\[[^\]]*\]\s*)*(?:pub\s*(?:\([^)]*\))?\s*)?([a-z_][A-Za-z0-9_]*)\s*:(?!:)(.*)$",
                         field, re.S)
            if f:
                fields[f.group(1)] = type_name(f.group(2))
        out[m.group(1)] = fields
    return out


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

    owners = impl_owners(code)
    fields = struct_fields(code)

    def owner_at(pos):
        enclosing = [o for o in owners if o[0] < pos < o[1]]
        return max(enclosing)[2] if enclosing else None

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
                "body": body,
                "sig": sig,
                "owner": owner_at(m.start()) if kind == "fn" else None,
                "fields": fields.get(owner_at(m.start()) or "", {}) if kind == "fn" else {},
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
                if status == "glue":
                    # Glue is mechanical only: a manual label is a review, and the body
                    # still has to pass the mechanical rule to count as covered.
                    status, reviewed = "open", basis
            rows.append({
                "path": path, "line": item["line"], "kind": item["kind"], "name": name,
                "unit": repo.crate_of(path), "tier": "test" if basis == "test code" else rule["tier"],
                "status": status, "basis": basis, "item": item, "reviewed": reviewed,
            })
    stale = sorted(set(manual) - used_manual)
    if repo.scope.get("mechanical_glue"):
        mechanical_glue(rows, repo.scope["mechanical_glue"], repo)
    for r in rows:
        if r.get("reviewed") is None:
            continue
        if r["status"] == "glue":
            r["basis"] = f"{r['basis']}; reviewed: {r['reviewed']}"
        elif r["status"] == "open":
            r["status"], r["basis"] = "shell", SHELL_BASIS + r["reviewed"]
    return rows, stale


# ---------------------------------------------------------------- mechanical glue
#
# A function is mechanical glue when the scan proves it decides nothing: its body
# has no branch, loop, early exit (a `?` directly on a call's result is propagation,
# not a decision), comparison, arithmetic, cast, indexing or closure, every macro it expands is on the trusted list, and every call it makes
# resolves to covered code (verified, linked or glue) or to a decision-free
# library operation on the trusted list. Resolution is by name and conservative:
# a call counts only when EVERY production function of that name in the
# repository is covered, and a name that std also uses for a deciding operation
# (comparison, arithmetic, Option/Result/iterator combinators, lookups) never
# counts. Glue is the greatest fixpoint: a set of branch-free functions that only
# call each other decides nothing.

# `true` and `false`, and a body that is only `None`, are rejected too: a constant answer to a
# question is a decision fixed in code.
GLUE_KEYWORDS = re.compile(r"\b(?:if|match|while|for|loop|else|unsafe|async|as|continue|break|yield|dyn|impl|true|false)\b")
USE = re.compile(r"\buse\s+([^;]+);")
GLUE_OPERATORS = re.compile(r"<|>|\+|-|/|%|\^|\||==|!=|&&")
AWAIT = re.compile(r"\.\s*await\s*$")


def propagates_call(inner: str, at: int) -> bool:
    """Whether the `?` at `at` applies directly to a named call's result (`f(x)?`, `x.f()?`,
    `f(x).await?`). Its error propagation then decides nothing the call does not: the call
    itself must still be covered or trusted. A `?` on anything else, or on a macro, decides."""
    j = at - 1
    while j >= 0 and inner[j].isspace():
        j -= 1
    if (m := AWAIT.search(inner[:j + 1])):
        j = m.start() - 1
        while j >= 0 and inner[j].isspace():
            j -= 1
    if j < 0 or inner[j] != ")":
        return False
    depth = 0
    while j >= 0:
        depth += {")": 1, "(": -1}.get(inner[j], 0)
        if depth == 0:
            break
        j -= 1
    k = j - 1
    while k >= 0 and inner[k].isspace():
        k -= 1
    name = re.search(r"[A-Za-z_][A-Za-z0-9_]*$", inner[:k + 1])
    return bool(name) and name.group(0) not in RUST_KEYWORDS and name.group(0) not in ("if", "match", "while")
TURBOFISH = re.compile(r"::\s*<")
CALL = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*(!\s*)?[\(\[\{]")
BINDING = re.compile(r"\blet\s+(?:mut\s+)?([a-z_][A-Za-z0-9_]*)|\b([a-z_][A-Za-z0-9_]*)\s*:(?!:)")
RUST_KEYWORDS = {"return", "let", "mut", "ref", "move", "in", "where", "Self", "self", "crate", "super",
                 "struct", "enum", "const", "static", "fn", "type", "use", "mod", "pub"}
# Names std gives to a deciding operation; a call by one of these names is never glue.
STD_DECIDING = re.compile(
    r"^(?:min|max|cmp|partial_cmp|eq|ne|lt|le|gt|ge|clamp|abs|pow|signum|sum|product|count|fold|any|all|"
    r"position|rposition|parse|expect|ok|err|then|then_some|retain|entry|zip|chain|rev|nth|step_by|"
    r"filter.*|find.*|map.*|flat_map|flatten|and.*|or.*|xor|unwrap.*|checked_.*|saturating_.*|wrapping_.*|"
    r"overflowing_.*|is_.*|contains.*|starts_with|ends_with|strip_.*|get.*|try_.*|sort.*|dedup.*|"
    r"binary_search.*|split.*|rsplit.*|min_by.*|max_by.*|take.*|skip.*|first.*|last.*|div.*|rem.*|add.*|"
    r"sub.*|mul.*|neg|not|bit.*|shl.*|shr.*|insert.*|remove.*|push.*|pop.*|extend.*|truncate|resize.*|"
    r"swap.*|replace.*|drain.*|copy_from_slice|clone_from_slice|fill.*|chunks.*|windows|lines|trim.*|"
    r"len|capacity|reserve.*|clear|collect|next.*|peek.*|from_str.*|from_utf8.*|to_string|to_le.*|"
    r"to_be.*|from_le.*|from_be.*|unwrap|recv.*|send.*|lock|read|write|poll.*|select.*|join.*|spawn.*|"
    r"wait.*|notify.*|elapsed|now|duration_since)$")


# Building a std collection (22 Dec coordinator ruling): growing or filtering one by
# `extend`, `insert`, `push`, `push_back`, `push_front` or `retain` decides nothing of its own.
# A `retain` predicate must be a named covered function (a closure is rejected already);
# retain through a local value decides. A repository method of these names counts only by
# its own coverage (resolved by type or file, or by name when unresolved).
STD_BUILDING = {"extend", "insert", "push", "push_back", "push_front", "retain"}
STD_COLLECTIONS = {"Vec", "VecDeque", "BTreeSet", "BTreeMap", "HashSet", "HashMap", "BinaryHeap", "String"}
PREDICATE = re.compile(r"\s*((?:[A-Za-z_][A-Za-z0-9_]*\s*::\s*)*)([A-Za-z_][A-Za-z0-9_]*)\s*$")


# The std deciding names that stay deciding on a receiver the source does not type, even
# when a repository function shares the name: comparisons, arithmetic and Option/Result
# accessors, which std defines on the primitive and prelude types any local value can
# have. Every other STD_DECIDING name decides only on a library receiver type or when no
# repository function has the name (22 Dec coordinator ruling: a pattern matches std
# receiver types or paths, never a repository method).
STD_CORE = re.compile(
    r"^(?:min|max|cmp|partial_cmp|eq|ne|lt|le|gt|ge|clamp|abs|pow|signum|neg|not|unwrap|expect|ok|err|"
    r"then|then_some|is_some.*|is_none.*|is_ok.*|is_err.*|unwrap_or.*|map_or.*|checked_.*|saturating_.*|"
    r"wrapping_.*|overflowing_.*|div.*|rem.*|add.*|sub.*|mul.*|bit.*|shl.*|shr.*)$")


# A std::sync lock guard: `.lock()`, `.read()` or `.write()` with no argument, then
# `.unwrap()`, `.expect("...")` or `?` on the poison result. Taking the guard is a
# trusted library call (assumptions: lock semantics). The shape is std's: tokio's
# guards need `.await`, I/O read/write take arguments.
# A parking_lot guard (22 Dec coordinator ruling) is the bare call: parking_lot locks
# do not poison, so nothing follows it, and in a file that names parking_lot an
# `.unwrap()`, `.expect(...)` or `?` after the call applies to the guarded value and
# decides. A file that names spin or lock_api (custom lock implementations) takes no
# trusted guard.
STD_LOCK_GUARD = re.compile(
    r"\.\s*(?:lock|read|write)\s*\(\s*\)\s*(?:\.\s*unwrap\s*\(\s*\)|\.\s*expect\s*\(\s*\"[^\"]*\"\s*\)|\?)")
PARKING_LOT_GUARD = re.compile(
    r"\.\s*(?:lock|read|write)\s*\(\s*\)(?!\s*(?:\.\s*(?:unwrap|expect)\b|\?))")
PARKING_LOT = re.compile(r"\bparking_lot\b")
OTHER_LOCKS = re.compile(r"\b(?:spin|lock_api)\b")


def std_locks(code: str):
    """The lock guard shape a file takes as trusted: STD_LOCK_GUARD, PARKING_LOT_GUARD
    in a file that names parking_lot, or None in a file that names spin or lock_api."""
    if OTHER_LOCKS.search(code):
        return None
    return PARKING_LOT_GUARD if PARKING_LOT.search(code) else STD_LOCK_GUARD


def library_imports(code: str, is_local) -> set[str]:
    """Names a file imports from outside the repository (`use std::future::pending;`)."""
    names: set[str] = set()
    for m in USE.finditer(code):
        tree = re.sub(r"\s+", "", m.group(1))
        root = tree.split("::", 1)[0].lstrip(":")
        if root in ("crate", "super", "self") or is_local(root):
            continue
        for leaf in re.findall(r"([A-Za-z_][A-Za-z0-9_]*)(?:as([A-Za-z_][A-Za-z0-9_]*))?(?=[,}]|$)", tree):
            names.add(leaf[1] or leaf[0])
    return names


def receiver(inner: str, dot: int) -> str | None:
    """The receiver of the method call whose `.` is at `dot`: `self`, `field:<name>` for
    `self.<name>`, `var:<name>` for a plain name (typed when it is a parameter), or None
    when the source does not name it this simply."""
    head = inner[:dot].rstrip()
    m = re.search(r"(?<![.\w:])(self|[a-z_][A-Za-z0-9_]*)((?:\s*\.\s*[A-Za-z_][A-Za-z0-9_]*)*)$", head)
    if not m or (m.group(1) != "self" and m.group(1) in RUST_KEYWORDS):
        return None
    path = re.findall(r"[A-Za-z_][A-Za-z0-9_]*", m.group(2))
    if m.group(1) == "self":
        if not path:
            return "self"
        if len(path) == 1:
            return "field:" + path[0]
    elif not path:
        return "var:" + m.group(1)
    return "chain:" + ".".join([m.group(1), *path])


# Types the standard library or a vendored crate defines, so the repository owns none of
# their methods except by an impl that names the type (`impl Trait for u64`), which the
# callee resolution finds first. A method call on one of them is a library call.
LIBRARY_TYPES = {
    "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize",
    "f32", "f64", "bool", "char", "str", "String", "Vec", "VecDeque", "BTreeMap", "BTreeSet",
    "HashMap", "HashSet", "BinaryHeap", "Option", "Result", "Duration", "SystemTime", "Path",
    "PathBuf", "OsStr", "OsString", "Bytes", "BytesMut", "Cow",
}


def parameter_types(sig: str) -> dict[str, str]:
    """A signature's parameters that bind a plain name: name -> the type it names."""
    h = sig.lstrip()
    if h.startswith("<"):
        h = skip_generics(h)
    start = h.find("(")
    if start < 0:
        return {}
    inner, depth, part, parts = h[start + 1:matching(h, start)], 0, "", []
    for c in inner:
        depth += {"<": 1, "(": 1, "[": 1, "{": 1, ">": -1, ")": -1, "]": -1, "}": -1}.get(c, 0)
        if c == "," and depth == 0:
            parts.append(part)
            part = ""
        else:
            part += c
    parts.append(part)
    out = {}
    for param in parts:
        f = re.match(r"\s*(?:mut\s+)?([a-z_][A-Za-z0-9_]*)\s*:(?!:)\s*(.*)$", param, re.S)
        if f and not re.match(r"\s*(?:impl|dyn)\b", f.group(2)):
            out[f.group(1)] = type_name(f.group(2))
    return out


def glue_calls(item: dict, config: dict, imported: set[str] = frozenset(), is_local=lambda root: False,
               locks=None):
    """The calls of a branch-free body as (qualifier, name), or None if the body decides.
    With `locks` (a guard pattern, see std_locks), taking that lock guard is a trusted
    library call."""
    body, sig = item["body"], item["sig"]
    if not body or item["kind"] != "fn" or item.get("divergent"):
        return None
    inner = body[1:-1]
    if locks is not None:
        inner = locks.sub(lambda m: " " * len(m.group(0)), inner)
    if "#[cfg" in inner.replace(" ", "") or GLUE_KEYWORDS.search(inner):
        return None
    if inner.strip() == "None":
        return None  # an absent answer fixed in code, like a boolean literal
    if TURBOFISH.search(inner):
        return None
    if GLUE_OPERATORS.search(inner.replace("->", "  ").replace("=>", "  ")):
        return None
    if not all(propagates_call(inner, m.start()) for m in re.finditer(r"\?", inner)):
        return None
    for m in re.finditer(r"[*&!\[]", inner):
        j = m.start() - 1
        while j >= 0 and inner[j].isspace():
            j -= 1
        prev = inner[j] if j >= 0 else "("
        if m.group(0) == "!":
            # a macro bang directly follows its name; anything else is negation
            if not (j == m.start() - 1 and (prev.isalnum() or prev == "_")):
                return None
            continue
        if m.group(0) == "[" and prev in "!#":
            continue
        if prev.isalnum() or prev in "_)]'":
            word = re.search(r"[A-Za-z_][A-Za-z0-9_]*$", inner[:j + 1])
            if not (word and word.group(0) in {"mut", "return", "in", "let"} and m.group(0) != "["):
                return None  # binary arithmetic, bit operation or indexing
    bound = {a or b for a, b in BINDING.findall(sig + " " + inner)}
    calls = []
    for m in CALL.finditer(inner):
        name, bang = m.group(1), m.group(2)
        if inner[m.end() - 1] != "(" and not bang:
            continue  # a struct literal or block, not a call
        if bang:
            if name not in config.get("macros", []):
                return None
            continue
        if name in RUST_KEYWORDS:
            continue
        if name[0].isupper():
            continue  # a tuple struct or variant constructor
        j = m.start() - 1
        while j >= 0 and inner[j].isspace():
            j -= 1
        if j >= 0 and inner[j] == ".":
            calls.append((".", name, receiver(inner, j)))
            if name == "retain":
                # its argument is the predicate it runs: a named function, called like one
                arg = inner[m.end():matching(inner, m.end() - 1)]
                if (p := PREDICATE.fullmatch(arg)):
                    segs = [x for x in re.split(r"\s*::\s*", p.group(1)) if x]
                    local = not segs and p.group(2) in bound
                    calls.append(("pred:" + ("" if local else segs[-1] if segs else "."), p.group(2), None))
            continue
        if j >= 1 and inner[j - 1:j + 1] == "::":
            q = re.search(r"([A-Za-z_][A-Za-z0-9_]*)\s*$", inner[:j - 1])
            q = q.group(1) if q else ""
            path = inner[max(0, j - 200):j - 1]
            root = re.search(r"(?:^|[^A-Za-z0-9_:])([A-Za-z_][A-Za-z0-9_]*)(?:\s*::\s*[A-Za-z_][A-Za-z0-9_]*)*\s*$", path)
            root = root.group(1) if root else q
            segs = re.search(r"((?:[A-Za-z_][A-Za-z0-9_]*\s*::\s*)*[A-Za-z_][A-Za-z0-9_]*)\s*$", inner[:j - 1])
            segs = re.sub(r"\s+", "", segs.group(1)) if segs else q
            if root in imported or root in ("std", "core", "alloc") or (
                    "::" in path[-80:] and root not in ("crate", "super", "self", "Self") and not is_local(root)):
                calls.append(("use:" + segs, name, None))  # a library path
            else:
                calls.append((q, name, None))
            continue
        if name in bound or (j >= 0 and inner[j] in ")]"):
            return None  # a call through a local value
        calls.append(("use" if name in imported else "", name, None))
    if re.search(r"[)\]]\s*\(", inner):
        return None  # a call through a computed value
    return calls


RESOLUTION: Counter = Counter()  # callees of glue candidates resolved by type or file, or by name only


def mechanical_glue(rows, config: dict, repo: "Repo") -> None:
    root = repo.root
    covered_names: dict[str, list] = defaultdict(list)
    library_names = {r["name"] for r in rows if r["kind"] == "fn" and r["tier"] == "trusted"}
    # A crate root is the repository's own when a listed prefix starts it or a
    # package outside the trusted tier carries its name.
    prefixes, own = tuple(config.get("local_crates", [])), repo.own_crates()

    def is_local(name: str) -> bool:
        return name in own or name.startswith(prefixes)
    imports: dict[str, set[str]] = {}
    # Each struct's field types by struct name, for field paths; a name two files define
    # with different fields resolves no field.
    type_fields: dict[str, dict[str, str]] = {}
    locked: dict[str, object] = {}
    for r in rows:
        if r["kind"] == "fn" and r["tier"] not in ("test", "out-of-scope") and r["status"] != "out-of-scope":
            if not (r["tier"] == "trusted" and r["status"] == "trusted"):  # library side: see trusted lists
                covered_names[r["name"]].append(r)
    trusted_paths = {tuple(entry.split("::")) for entry in config.get("paths", [])}

    def path_trusted(segs: str, name: str) -> bool:
        """A library path is listed when an entry's segments end the call's path."""
        segs = tuple(segs.split("::"))
        return any(e[-1] == name and len(e) - 1 <= len(segs) and segs[len(segs) - len(e) + 1:] == e[:-1]
                   for e in trusted_paths)
    by_owner: dict[tuple[str, str], list] = defaultdict(list)
    free: dict[tuple[str, str], list] = defaultdict(list)
    for defs in covered_names.values():
        for d in defs:
            owner = d["item"].get("owner")
            if owner:
                by_owner[(owner, d["name"])].append(d)
            else:
                free[(d["path"], d["name"])].append(d)
                free[(Path(d["path"]).stem if Path(d["path"]).stem != "mod" else Path(d["path"]).parent.name,
                      d["name"])].append(d)

    def recv_type(r, recv: str | None) -> str:
        """The type the source gives a method call's receiver, or "" when it gives none.
        A field path (`self.inner.charged`, `log.inner.charged`) follows each struct's
        field types, through lock and pointer wrappers, while every step names one type."""
        item = r["item"]
        if recv and recv.startswith("chain:"):
            root, *path = recv[6:].split(".")
            kind = recv_type(r, "self" if root == "self" else "var:" + root)
            for field in path:
                kind = type_fields.get(kind, {}).get(field, "") if kind else ""
            return kind
        if recv == "self":
            return item.get("owner") or ""
        if recv and recv.startswith("field:"):
            return item.get("fields", {}).get(recv[6:], "")
        if recv and recv.startswith("var:"):
            if "params" not in item:
                item["params"] = parameter_types(item["sig"])
            return item["params"].get(recv[4:], "")
        return ""

    def resolve(r, qualifier: str, name: str, recv: str | None):
        """The repository functions a call names, decided by the impl type or file the
        source makes determinable; None when only its name is known."""
        item = r["item"]
        if qualifier == "Self" or recv == "self":
            found = by_owner.get((item.get("owner") or "", name))
        elif recv and recv != "self":
            found = by_owner.get((recv_type(r, recv), name))
        elif qualifier and qualifier not in (".", "use") and not qualifier.startswith("use:"):
            found = by_owner.get((qualifier, name)) or free.get((qualifier, name))
        elif qualifier == "":
            found = free.get((r["path"], name))
        else:
            found = None
        return found or None
    trusted_methods = set(config.get("methods", []))
    trusted_bare = set(config.get("functions", []))
    for path in sorted({r["path"] for r in rows if r["kind"] == "fn" and r["tier"] not in ("test", "out-of-scope")}):
        code = blank((root / path).read_text(errors="replace"))
        for kind, fields in struct_fields(code).items():
            type_fields[kind] = fields if type_fields.get(kind, fields) == fields else {}
    candidates = {}
    for i, r in enumerate(rows):
        if r["status"] == "open" and r["kind"] == "fn":
            if r["path"] not in imports:
                code = blank((root / r["path"]).read_text(errors="replace"))
                imports[r["path"]] = library_imports(code, is_local)
                locked[r["path"]] = std_locks(code)
            calls = glue_calls(r["item"], config, imports[r["path"]], is_local, locked[r["path"]])
            if calls is not None:
                candidates[i] = [(q, n, recv, resolve(r, q[5:].replace(".", ""), n, None) if q.startswith("pred:")
                                  else resolve(r, q, n, recv)) for q, n, recv in calls]
    for calls in candidates.values():
        for q, n, recv, found in calls:
            if found is not None:
                RESOLUTION["typed"] += 1
            elif not q.startswith("use") and covered_names.get(n):
                RESOLUTION["by_name"] += 1
    glue = set(candidates)

    def covered(r) -> bool:
        return r["status"] in ("verified", "linked", "glue") or id(r) in glue_ids

    def r_fields(i: int) -> dict:
        return rows[i]["item"].get("fields", {})

    while True:
        glue_ids = {id(rows[i]) for i in glue}
        drop = set()
        for i in glue:
            retained = None  # the retain call a `pred:` entry passes its argument to
            for qualifier, name, recv, found in candidates[i]:
                if qualifier.startswith("pred:"):
                    if retained is not None:
                        continue  # a repository retain: its argument is a value it takes
                    if qualifier == "pred:":
                        drop.add(i)  # std retain through a local predicate
                        break
                    qualifier = qualifier[5:].replace(".", "")
                retained = found if name == "retain" and qualifier == "." else None
                if qualifier.startswith("use:"):
                    if path_trusted(qualifier[4:], name):
                        continue
                    drop.add(i)
                    break
                if found is not None:
                    # The source names the callee's type or file: its own coverage decides,
                    # whatever std calls a method of that name.
                    if not all(covered(d) for d in found):
                        drop.add(i)
                        break
                    continue
                if qualifier and (qualifier, name) in trusted_paths:
                    continue
                if qualifier == "." and recv_type(rows[i], recv) in LIBRARY_TYPES:
                    # a method of a library type the repository does not implement:
                    # only the decision-free library list counts
                    if name in trusted_methods or name in STD_BUILDING:
                        continue
                    drop.add(i)
                    break
                if qualifier == "." and name in STD_BUILDING:
                    # a std collection field, or no repository method of the name but covered ones
                    if r_fields(i).get((recv or "")[6:]) in STD_COLLECTIONS and (recv or "").startswith("field:"):
                        continue
                    if name not in library_names and all(covered(d) for d in covered_names.get(name, [])):
                        continue
                    drop.add(i)
                    break
                if STD_DECIDING.match(name) and (qualifier not in ("", ".") or STD_CORE.match(name)
                                                  or not covered_names.get(name)):
                    drop.add(i)
                    break
                if qualifier == "use":  # an imported library function
                    if name in trusted_bare:
                        continue
                    drop.add(i)
                    break
                if qualifier == "." and name in library_names and name not in trusted_methods:
                    drop.add(i)  # a vendored library may own the method
                    break
                # `into` runs the target's `From::from`; `default()` a type's Default.
                defs = covered_names.get(name, []) + covered_names.get(config.get("aliases", {}).get(name, ""), [])
                if not defs:
                    library = trusted_methods if qualifier == "." else trusted_bare if not qualifier else set()
                    if name in library:
                        continue
                    drop.add(i)
                    break
                if not all(covered(d) for d in defs):
                    drop.add(i)
                    break
        if not drop:
            break
        glue -= drop
    for i in glue:
        rows[i]["status"], rows[i]["basis"] = "glue", "mechanical: no branch, calls only covered code"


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
    return (f"{name}: covered {covered}/{in_scope} in scope = {pct:.2f}% "
            f"(verified {by['verified']}, linked {by['linked']}, glue {by['glue']}; "
            f"trusted {by['trusted']}, open {by['open']}, reviewed shell {by['shell']}; "
            f"out of scope {by['out-of-scope']}; "
            f"types {by['type']}); kernel tier {kc}/{ki} = {kp:.2f}%; "
            f"Verus-only twins {sum(r['basis'] == TWIN_BASIS for r in rows)}; "
            f"unused links {sum(r['basis'] == UNUSED_LINK for r in rows)}"
            + (f"; glue callees resolved by type or file {RESOLUTION['typed']}, by name only {RESOLUTION['by_name']}"
               if RESOLUTION else "")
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
    files_tsv, units_tsv = render(rows, name, issues)
    if args.score:
        print(scoreboard(name, rows, issues))
        return 0
    targets = {HERE / "census.tsv": files_tsv, HERE / "census-units.tsv": units_tsv}
    for entry in stale:
        print(f"stale classification (no open item matches): {entry[0]} {entry[1]}", file=sys.stderr)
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
