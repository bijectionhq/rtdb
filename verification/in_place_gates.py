"""What a file with contracts still lacks before Cargo Verus can check it with its whole crate.

An area mounts a file with `verus_keep_ghost` and without the feature `verus`. Cargo Verus sets both and compiles every
item of the crate. So such a file needs lines that its area does not ask for:

    gate       what an area leaves out must be there for the crate: `not(verus_keep_ghost)` becomes OPEN
    module     its `mod` line, or that of a module around it, opts in
    type       a type with derives opts in, or Verus checks the derived code of a type that it does not know
    register   `in_place.json` names each function with a contract, by the module of its type

`in_place.json` holds the exceptions of a crate: `areas_only` lists files that stay proved in their areas, `in_part` those
of which only the functions with a contract are checked, so that the module and its types need no line, and `left_out`
counts the items of a file that Cargo Verus must not see.

This only reads text, with the lexer of `mutants.py`. It does not see that a public contract reads a private field, nor a
derive that a macro writes.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import posixpath
import re

import mutants

OPEN = 'any(not(verus_keep_ghost), feature = "verus")'
CARGO = 'all(verus_keep_ghost, feature = "verus")'
MODULE = f"#[cfg_attr({CARGO}, verifier::verify)]"
REGISTRY = "verification/in_place.json"
# Verus knows these derives of a type that opted in. It must be told to leave the code of serde alone.
KNOWN = {"Debug", "PartialEq", "Eq", "Hash", "Default", "PartialOrd", "Ord"}
SERDE = ("Serialize", "Deserialize")
TESTED = re.compile(r"\btest\b")
# A lint says nothing to Verus.
LINT = re.compile(r"\s*#!?\[cfg_attr\(not\(verus_keep_ghost\), (?:allow|deny|warn)\(")


@dataclass(frozen=True, order=True)
class Gap:
    file: str
    line: int
    text: str             # The whole line that has to stand there, or what to do where nothing can be written.
    instead: bool = False  # It replaces the line. Otherwise it goes above it.
    written: bool = True
    name: str = ""        # For the registry: the function. `text` is then its file.

    def __str__(self) -> str:
        if self.name:
            return f"{REGISTRY}: add {json.dumps(self.name)}: {json.dumps(self.text)}"
        return f"{self.file}:{self.line}: " + (
            self.text if not self.written else f"{'write' if self.instead else 'add above'}: {self.text.strip()}")


class Crate:
    def __init__(self, root: Path, crate: str, library: str, entry: dict):
        self.root, self.source, self.library, self.entry = root, f"{crate}/src/", library, entry
        self.files = {path.relative_to(root).as_posix(): mutants.Source(path.relative_to(root).as_posix(), path.read_text())
                      for path in sorted((root / self.source).rglob("*.rs"))}
        self.types: dict[str, set[str]] = {}
        self.private_types: dict[str, set[str]] = {}
        self.homes: dict[str, tuple[str, str]] = {}  # A file named by `#[path]` to the file that names it, and the module.
        for file, source in self.files.items():
            for at, word in enumerate(source.words):
                if word == "mod" and source.word(at + 2) == ";":
                    for _, text in attributes(source, at):
                        if named := re.fullmatch(r'#\[path = "([^"]+)"\]', text):
                            target = posixpath.normpath(posixpath.join(posixpath.dirname(file), named[1]))
                            self.homes[target] = (file, source.word(at + 1))
        self.inline: dict[str, list[tuple[int, int, str]]] = {}
        self.modules: dict[str, tuple[str, int, bool]] = {}  # A file's module to its `mod` line, and whether that opts in.
        for file, source in self.files.items():
            for at, word in enumerate(source.words):
                if word in ("struct", "enum", "union") and source.tokens[at + 1].kind == "word":
                    name = source.word(at + 1)
                    self.types.setdefault(name, set()).add(file)
                    if source.word(at - 1) != "pub" and not (
                        source.word(at - 1) == ")" and source.word(at - 2) == "crate"
                    ):
                        self.private_types.setdefault(name, set()).add(file)
                elif word == "mod" and source.word(at + 2) == "{" and at + 2 in source.pairs:
                    self.inline.setdefault(file, []).append((at + 2, source.pairs[at + 2], source.word(at + 1).removeprefix("r#")))
                elif word == "mod" and source.word(at + 2) == ";":
                    above = [folder for folder in (self.module(file), source.word(at + 1)) if folder]
                    attrs = " ".join(text for _, text in attributes(source, at))
                    marked = "verifier::verify" in attrs or "verus_verify" in attrs
                    self.modules["::".join(above)] = (file, source.line(source.tokens[at].start), marked)

        # Verus numbers trait impls on primitive and array types within their module.
        # Each binding must identify one shipped method and require its own solver result.
        self.impls = {}
        for file, bindings in entry.get("impl_owners", {}).items():
            keys = [method.key for method in self.files[file].functions()]
            for key, impl in bindings.items():
                if keys.count(key) != 1 or not re.fullmatch(r"impl&%[0-9]+(?:::[A-Za-z0-9_]+)?", impl):
                    raise ValueError(f"{file}: invalid impl binding {key} to {impl}")
                path = "::".join(filter(None, (library, self.module(file), impl, key.rpartition("::")[2])))
                if path in self.impls.values():
                    raise ValueError(f"{file}: duplicate solver name {path}")
                self.impls[file, key] = path

    def module(self, file: str) -> str:
        if file in self.homes:
            above, own = self.homes[file]
            return "::".join(filter(None, (self.module(above), own)))
        name = file.removeprefix(self.source).removesuffix(".rs").removesuffix("/mod")
        # A #[path] on a directory's mod.rs also names the prefix of its descendants.
        parent = posixpath.dirname(name)
        while parent:
            mounted = f"{self.source}{parent}/mod.rs"
            if mounted in self.homes:
                tail = name.removeprefix(parent + "/").replace("/", "::")
                return f"{self.module(mounted)}::{tail}"
            parent = posixpath.dirname(parent)
        return "" if name in ("lib", "main") else name.replace("/", "::")

    def opted_in(self, module: str) -> bool:
        parts = module.split("::")
        return any(self.modules.get("::".join(parts[:count]), ("", 0, False))[2] for count in range(1, len(parts) + 1))

    def binding(self, function: mutants.Function) -> tuple[str, str]:
        """Free functions belong to their enclosing modules. Methods follow their type."""
        owner, _, name = function.key.rpartition("::")
        if owner:
            return owner, name
        modules = [module for start, end, module in self.inline.get(function.file, ()) if start < function.opening < end]
        return "", "::".join([*modules, name])

    def name(self, file: str, owner: str, function: str) -> str | None:
        """How Verus names the function: a method stands under the module that defines its type."""
        key = f"{owner}::{function}" if owner else function
        if (file, key) in self.impls:
            return self.impls[file, key]
        homes = self.types.get(owner, set()) if owner else {file}
        if len(homes) > 1 and file not in homes:  # Namesakes: the one beside or directly below the file.
            dirs = {posixpath.dirname(file), file.removesuffix(".rs")}
            near = {home for home in homes if posixpath.dirname(home) in dirs}
            homes = near if near else homes - self.private_types.get(owner, set())
        home = file if file in homes else next(iter(homes)) if len(homes) == 1 else None
        return home and "::".join(filter(None, (self.library, self.module(home), owner, function)))


def attributes(source: mutants.Source, at: int) -> list[tuple[int, str]]:
    """The attributes of the item whose keyword stands at `at`, each with the token that starts it."""
    if source.word(at - 1) == ")" and source.word(source.pairs.get(at - 1, 0) - 1) == "pub":
        at = source.pairs[at - 1] - 1
    elif source.word(at - 1) == "pub":
        at -= 1
    found = []
    while source.word(at - 1) == "]" and source.word(source.pairs.get(at - 1, 0) - 1) == "#":
        end, at = at, source.pairs[at - 1] - 1
        found.append((at, source.render(at, end)))
    return found[::-1]


def gates(source: mutants.Source, allowed: int) -> list[Gap]:
    found, left = [], []
    for number, line in enumerate(source.text.split("\n"), 1):
        code = line.partition("//")[0]
        if "not(verus_keep_ghost)" not in code.replace(OPEN, "") or TESTED.search(code) or LINT.match(code):
            continue
        if re.match(r"\s*#\[cfg_attr\(not\(verus_keep_ghost\), derive\(", code):
            found.append(Gap(source.file, number, line.replace("not(verus_keep_ghost)", OPEN, 1), True))
        else:
            left.append(Gap(source.file, number, f"Cargo Verus misses this item: write #[cfg({OPEN})], or ask the lead if Verus "
                            "can't read it", written=False))
    # `Ghost` has no `Debug`. So a type with ghost state keeps that derive for rustc alone, and counts as left out.
    return found + left if len(found) + len(left) > allowed else []


def marks(source: mutants.Source) -> list[Gap]:
    """The line that each type with derives lacks. In `verus!` a type has opted in."""
    found = []
    blocks = [(at + 2, source.pairs[at + 2]) for at, word in enumerate(source.words)
              if word == "verus" and source.word(at + 1) == "!" and at + 2 in source.pairs]
    tests = [(at, source.item_end(at, len(source.words))) for at, word in enumerate(source.words)
             if word == "#" and at + 1 in source.pairs and not source.shipped(at + 1)
             and TESTED.search(source.render(at, source.pairs[at + 1]))]
    for at, word in enumerate(source.words):
        if word not in ("struct", "enum") or any(first < at < last for first, last in blocks + tests):
            continue
        above = attributes(source, at)
        derived = {name.rpartition("::")[2] for _, text in above for group in re.findall(r"\bderive\(([^)]*)\)", text)
                   if "derive(" in text for name in re.split(r"\s*,\s*", group)}
        serde = [name for name in SERDE if name in derived]
        mark = " ".join(text for _, text in above if re.search(r"\bverus_verify\b|verifier::external\b", text))
        if not mark and derived & (KNOWN | set(SERDE)):
            told = f"({', '.join(f'external_derive({name})' for name in serde)})" if serde else ""
            line = source.line(source.tokens[at].start)
            indent = re.match(r"[ \t]*", source.text.split("\n")[line - 1])[0]
            found.append(Gap(source.file, line, f"{indent}#[cfg_attr({CARGO}, vstd::prelude::verus_verify{told})]"))
        elif mark and "verifier::external)" not in mark:
            if untold := [name for name in serde if f"external_derive({name})" not in mark]:
                found.append(Gap(source.file, source.line(source.tokens[at].start), "its verus_verify needs "
                                 + ", ".join(f"external_derive({name})" for name in untold), written=False))
    return found


def gaps(root: Path, crate: str, library: str, entry: dict, *, area_root: Path | None = None) -> list[Gap]:
    """Every line that the crate's files with contracts lack."""
    whole = Crate(root, crate, library, entry)
    skipped, required = set(entry.get("areas_only", ())), entry.get("required", {})
    found, names = [], {}
    asked: dict[str, set[tuple[str, str]]] = {}
    for area in sorted((area_root or root).glob("verification/verus/*/area.json")):
        for function, file in json.loads(area.read_text()).get("required_functions", {}).items():
            parts = function.split("::")
            if parts[0] in ("alloc", "core", "std"):
                continue
            asked.setdefault(file, set()).add((parts[-2] if parts[-2][:1].isupper() else "", parts[-1]))
    for file, source in whole.files.items():
        if file in skipped:
            continue
        module = whole.module(file)
        contracts = set()
        area = asked.get(file, set())
        matched = set()
        for function in source.functions():
            owner, _, name = function.key.rpartition("::")
            head = source.render(function.first, function.opening)
            if "verus_spec(" in head and 'not(feature = "verus")' not in head.partition("verus_spec(")[0]:
                contracts.add(whole.binding(function))
            if (owner, name) in area:
                matched.add((owner, name))
                contracts.add(whole.binding(function))
        for owner, name in area - matched:
            if not owner and file in whole.inline:
                hits = [at for at, word in enumerate(source.words)
                        if word == "fn" and source.word(at + 1).removeprefix("r#") == name]
                if len(hits) == 1:
                    modules = [mod for start, end, mod in whole.inline[file] if start < hits[0] < end]
                    name = "::".join([*modules, name])
            contracts.add((owner, name))
        if not contracts and not (module and whole.opted_in(module)):
            continue
        whole_file = file not in entry.get("in_part", ())
        found += gates(source, entry.get("left_out", {}).get(file, 0)) + (marks(source) if whole_file else [])
        if whole_file and module and contracts and not whole.opted_in(module) and (place := whole.modules.get(module)):
            text = whole.files[place[0]].text.split("\n")[place[1] - 1]
            found.append(Gap(place[0], place[1], re.match(r"[ \t]*", text)[0] + MODULE))
        for owner, name in contracts:
            path = whole.name(file, owner, name)
            if path is None:
                found.append(Gap(file, 1, f"register {owner}::{name} in {REGISTRY}: several files or none define {owner}", written=False))
            elif path not in required:
                names[path] = file
    return sorted(set(found)) + [Gap(REGISTRY, 0, file, name=name) for name, file in sorted(names.items())]


def write(root: Path, crate: str, found: list[Gap]) -> list[Gap]:
    """Write what can be written. Returns the rest."""
    for file in {gap.file for gap in found if gap.written and not gap.name}:
        lines = (root / file).read_text().split("\n")
        # From the end, so that the numbers of the lines above stay. A line is replaced before one goes above it.
        for gap in sorted((gap for gap in found if gap.file == file and gap.written), key=lambda gap: (-gap.line, not gap.instead)):
            lines[gap.line - 1:gap.line if gap.instead else gap.line - 1] = [gap.text]
        (root / file).write_text("\n".join(lines))
    if names := {gap.name: gap.text for gap in found if gap.name}:
        registry = json.loads((root / REGISTRY).read_text())
        required = registry["crates"][crate].setdefault("required", {})
        registry["crates"][crate]["required"] = dict(sorted((required | names).items()))
        (root / REGISTRY).write_text(json.dumps(registry, indent=2, ensure_ascii=False) + "\n")
    return [gap for gap in found if not gap.written]
