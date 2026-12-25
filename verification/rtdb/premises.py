"""Contracts that hold only for a type with a lawful order, a faithful `==` or a faithful clone.

Verus checks such a generic contract for every type that meets the premise. If no shipped type does, or nothing shows that
one does, the contract promises nothing to the code that calls it, and a caller that Verus doesn't read is told by nobody.
So the function counts as open until a row of `census-premises.tsv` names a law for it:

    path    function or *    area::law    the shipped types

The law is a proof function that its area requires, or, as `crate directory::law`, one that the crate's own run requires. It has no type parameter, its `ensures` gives everything that the
premise asks for, and it names each type of the row. That the row lists every type that ships is for a reader to check,
since the text of a call does not say its types.

A premise is found by its words: vstd's `obeys_...` about a type parameter, or a specification `lawful` of one with a
trait bound, both also through the specifications that a contract names. Not found is a premise on what a closure
answers, and one in the contract of a trait.

A contract can also ask something of an argument that only Verus sees: `with Ghost(x)`, or a parameter under
`cfg(verus_keep_ghost)`. The function that ships has no such argument, so a caller that Verus doesn't read is told by nobody
what it owes. Such a function counts as open until every shipped call that is surely one of it gives the argument.
"""

from __future__ import annotations

import csv
import json
import re
import subprocess
from collections import defaultdict
from pathlib import Path

LAWS = "census-premises.tsv"
UNGIVEN = "its contract asks something of an argument that no shipped caller gives, or not every one"
UNMET = "its contract holds for lawful types only, and no law names those that ship"
WORD = re.compile(r"\b(obeys_(?:eq|cmp|partial_cmp|concrete_eq|deep_eq|key_model|clone)\w*)\b")
SPEC = re.compile(r"\b(spec|proof)\s+fn\s+(\w+)\s*")
IMPL = re.compile(r"\bimpl\s*(?=<)")
CALL = re.compile(r"\b(\w+)\s*(?:::\s*<[^;{}()]*>)?\s*\(")
USE = re.compile(r"\buse\b[^;]*;")
GHOST = r"(?:\w+\s*::\s*)*(?:Ghost|Tracked)"
WITH = re.compile(rf"\b(?:Ghost|Tracked)\s*\(\s*(?:mut\s+)?(\w+)\s*\)\s*:")
UNDER = re.compile(rf"#\s*\[\s*cfg\s*\(\s*verus_keep_ghost\s*\)\s*\]\s*(\w+)\s*:\s*{GHOST}\b")
CLAUSE = re.compile(r"\b(requires|ensures|decreases|returns|opens_invariants|no_unwind)\b")
GIVES = re.compile(r"\bproof_with!\s*[({\[]|\bverus_spec\s*\(\s*(?:\w+\s*=>\s*)?with\b")
GIVEN = re.compile(rf"verus_keep_ghost|\b{GHOST}\s*\(")
CALLED = re.compile(r"(?<![\w.])(?:(\w+)\s*::\s*)?([a-z_]\w*)\s*(?:::\s*<[^;(){}]{0,80}>\s*)?\(")
METHOD = re.compile(r"\.\s*([a-z_]\w*)\s*(?:::\s*<[^;(){}]{0,80}>\s*)?\(")
# What an order that obeys all of vstd's laws gives besides.
STRONGER = {"obeys_cmp": {"obeys_cmp_spec", "obeys_partial_cmp_spec", "obeys_eq_spec", "obeys_cmp_ord", "obeys_cmp_partial_ord",
                          "obeys_eq_spec_properties", "obeys_partial_cmp_spec_properties"}}


def generics_end(code: str, at: int) -> int:
    depth = 0
    for i in range(at, len(code)):
        if code[i] == "<":
            depth += 1
        elif code[i] == ">" and code[i - 1] not in "-=":
            depth -= 1
            if not depth:
                return i + 1
    return at


def parameters(code: str, at: int) -> dict[str, bool]:
    """The type parameters of a list that opens at `at`, each with whether a trait bounds it."""
    if code[at:at + 1] != "<":
        return {}
    found, depth, start = {}, 0, at + 1
    end = generics_end(code, at)
    for i in range(at + 1, end):
        last = i == end - 1
        if last or code[i] == "," and not depth:
            said = re.match(r"\s*([A-Za-z_]\w*)\s*(:?)", code[start:i])
            if said and said[1] != "const":
                found[said[1]] = bool(said[2])
            start = i + 1
        elif code[i] in "<([":
            depth += 1
        elif code[i] in ">)]" and code[i - 1] not in "-=":
            depth -= 1
    return found


def imported(tree: str, module: str, used: dict[str, set[str]]) -> None:
    """Each name of a `use` tree with the module that it is taken from."""
    depth, start = 0, 0
    for i, c in enumerate(tree + ","):
        depth += (c == "{") - (c == "}")
        if c != "," or depth:
            continue
        path, brace, rest = tree[start:i].partition("{")
        start = i + 1
        parts = [part.strip() for part in path.split("::")]
        if brace:
            imported(rest.rpartition("}")[0], ([module] + [part for part in parts if part])[-1], used)
        elif parts[-1]:
            used[re.split(r"\s+as\s+", parts[-1])[-1]].add(parts[-2] if len(parts) > 1 else module)


def called(path: str) -> str:
    """The module that a file is."""
    here = Path(path)
    return here.parent.name if here.stem in ("mod", "lib", "main") else here.stem


def read(code: str, item_end, functions, tests=()) -> dict | None:
    """What a file says of premises. `functions` are the (position, line, name, attributes) of those with a contract, and
    `tests` the spans of code that ships in no build."""
    around = []
    for m in IMPL.finditer(code):
        brace, end = item_end(code, m.end())
        if brace >= 0:
            around.append((brace, end, parameters(code, m.end())))

    def outer(at: int) -> dict[str, bool]:
        return {name: bound for a, b, own in around if a < at < b for name, bound in own.items()}

    specs, laws = {}, {}
    for m in SPEC.finditer(code):
        brace, end = item_end(code, m.end())
        if m[1] == "spec":
            specs[m[2]] = ({**outer(m.start()), **parameters(code, m.end())}, code[brace:end] if brace >= 0 else "")
        else:
            laws[m[2]] = (bool(parameters(code, m.end())), code[m.end():brace if brace >= 0 else end])
    contracts, verus_only = {}, []
    for at, line, name, attrs in functions:
        signature = re.compile(r"\bfn\s+\w+\s*").match(code, at)
        brace, end = item_end(code, signature.end())
        told = code[signature.end():brace if brace >= 0 else end]
        if asked_of_verus(attrs, told):
            verus_only.append((line, name, not re.search(r"^[^(]*\(\s*(?:&\s*(?:'\w+\s+)?)?(?:mut\s+)?self\b", told[generics_end(told, 0) if told[:1] == "<" else 0:])))
        if types := {**outer(at), **parameters(code, signature.end())}:
            contracts[line, name] = (types, attrs + " " + told)
    used = defaultdict(set)
    for use in USE.findall(code):
        imported(use[3:-1], "", used)
    for module, name in re.findall(r"\b(\w+)\s*::\s*(\w+)", code):
        used[name].add(module)
    used = {name: frozenset(modules) for name, modules in used.items()}
    return {"specs": specs, "laws": laws, "contracts": contracts, "used": used, "verus_only": verus_only, "calls": calls(code, tests)}


def asked_of_verus(attrs: str, signature: str) -> list[str]:
    """The arguments of a function that only Verus sees and that its `requires` names."""
    first = CLAUSE.search(attrs)
    names = [*(WITH.findall(attrs[:first.start()]) if first else ()), *UNDER.findall(signature)]
    asked, at = "", None
    for clause in [*CLAUSE.finditer(attrs), None]:
        if at is not None:
            asked += attrs[at:clause.start() if clause else len(attrs)]
        at = clause.end() if clause and clause[1] == "requires" else None
    return [name for name in names if re.search(rf"\b{name}\b", asked)]


def closing(code: str, at: int) -> int:
    """The end of the bracket that opens at `at`."""
    depth = 0
    for i in range(at, len(code)):
        depth += (code[i] in "([{") - (code[i] in ")]}")
        if not depth:
            return i + 1
    return len(code)


def calls(code: str, tests: list[tuple[int, int]]) -> dict:
    """The names that are called with an argument that only Verus sees, the (module, name) called without one, and the names
    of the functions of the file."""
    gave, plain = set(), set()
    # `proof_with!` and an attribute give the argument to a call of the statement that follows.
    spans = []
    for m in GIVES.finditer(code):
        start = closing(code, m.end() - 1) if code[m.end() - 1] in "({[" else closing(code, code.index("(", m.start()))
        end = code.find(";", start)
        spans.append((start, end if end >= 0 else len(code)))
    for pattern in (CALLED, METHOD):
        for m in pattern.finditer(code):
            if any(a <= m.start() < b for a, b in tests) or re.search(r"\bfn\s*$", code[max(0, m.start() - 8):m.start()]):
                continue
            module, name = m.groups() if pattern is CALLED else (None, m[1])
            if any(a <= m.start() < b for a, b in spans) or GIVEN.search(code, m.end(), closing(code, m.end() - 1)):
                gave.add(name)
            elif pattern is CALLED:
                plain.add((module or "", name))
    own = frozenset(re.findall(r"\bfn\s+(\w+)", code))
    return {"gave": frozenset(gave), "plain": frozenset(plain), "own": own}


def ungiven(files: dict[str, dict], crate_of) -> set[tuple[str, int, str]]:
    """The (path, line, name) of each function whose contract asks something of an argument that only Verus sees, which no
    shipped call gives, or which one that is surely a call of it leaves out. A call is surely one of it when it names the
    function's module, or stands bare in the same file, or beside an import from that module where no function of the file has the name."""
    gave = set().union(*(said["calls"]["gave"] for said in files.values()))
    found = set()
    for path, said in files.items():
        here = called(path)
        for line, name, free in said["verus_only"]:
            if name in gave and not (free and any(
                    crate_of(at) == crate_of(path) and ((here, name) in other["calls"]["plain"] or ("", name) in other["calls"]["plain"]
                                                        and (at == path or here in other["used"].get(name, ()) and name not in other["calls"]["own"]))
                    for at, other in files.items())):
                continue
            found.add((path, line, name))
    return found


def fresh(root: Path, read_file) -> list[tuple[str, int, str]]:
    """The functions of `ungiven` whose premise no pushed commit holds. `read_file` is `read` of a file's text. Only the crates
    of the changed files are read, so a call from another crate is not seen."""
    def git(*arguments: str) -> str:
        return subprocess.run(["git", *arguments], cwd=root, capture_output=True, text=True, check=False).stdout

    def content(path: str) -> str:
        return (root / path).read_text(encoding="utf-8") if (root / path).is_file() else ""

    commits = git("rev-list", "--no-merges", "HEAD", "--not", "--remotes").split()
    base = f"{commits[-1]}^" if commits else "HEAD"
    changed = git("diff", "--name-only", "--no-renames", "-z", base, "--", "*.rs").split("\0")
    changed += git("ls-files", "-z", "--others", "--exclude-standard", "--", "*.rs").split("\0")
    new = {}
    for path in filter(None, changed):
        if "/src/" in path and ((text := content(path)) and ("Ghost" in text or "Tracked" in text)):
            before = git("show", f"{base}:{path}")
            old = {name for _, name, _ in read_file(before)["verus_only"]} if before else set()
            if names := {name for _, name, _ in read_file(text)["verus_only"]} - old:
                new[path] = names
    found = []
    for crate in {path.partition("/src/")[0] for path in new}:
        files = {path: read_file(text) for path in git("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", f"{crate}/src").split("\0")
                 if path.endswith(".rs") and not re.search(r"(?:^|/)tests(?:/|\.rs$)|_tests\.rs$", path) and (text := content(path))}
        found += [(path, line, name) for path, line, name in ungiven(files, lambda path: crate) if name in new.get(path, ())]
    return sorted(found)


class Premises:
    def __init__(self, files: dict[str, dict], crate_of):
        self.files, self.crate_of = files, crate_of
        self.asks: dict[tuple[str, str], frozenset[str]] = {}
        self.where: dict[str, list[str]] = defaultdict(list)
        for path, said in files.items():
            for name in said["specs"]:
                self.where[name].append(path)
        moved = True
        while moved:
            moved = False
            for path, said in files.items():
                for name, (types, body) in said["specs"].items():
                    if not types:
                        continue
                    now = self.of(path, types, body)
                    if name == "lawful" and not now and any(types.values()):
                        now |= {"lawful"}
                    if now != self.asks.get((path, name), frozenset()):
                        self.asks[path, name], moved = now, True

    def meant(self, path: str, name: str) -> list[str]:
        """The files whose specification `name` a text of `path` can mean."""
        said = self.files[path]
        if name in said["specs"]:
            return [path]
        if name not in self.where or name not in said["used"]:
            return []
        # The file of the module that the text names, else any of its crate, else any.
        found = self.where[name]
        named = [p for p in found if called(p) in said["used"][name]]
        near = [p for p in named or found if self.crate_of(p) == self.crate_of(path)]
        return near or named or found

    def of(self, path: str, types, text: str) -> frozenset[str]:
        """What a text asks of its type parameters `types`; with None, what it says of any type."""
        said = set()
        for m in WORD.finditer(text):
            near = text[max(0, m.start() - 48):m.end() + 64]
            if types is None or any(re.search(rf"\b{name}\b", near) for name in types):
                said.add(m[1])
        for name in set(CALL.findall(text)):
            for at in self.meant(path, name):
                said |= self.asks.get((at, name), frozenset())
        return frozenset(said)


def given(said: frozenset[str]) -> set[str]:
    return set(said).union(*(STRONGER.get(word, set()) for word in said))


def unmet(root: Path, table: Path, areas: list[str], in_place: str | None, files: dict[str, dict], crate_of, read_file, drifted: list[str]) -> dict:
    """(path, line, name) -> what the premise asks, of each function whose premise no law gives. `read_file` gives
    what a file of the proofs says, and None where there is no such file."""
    files = dict(files)
    rows = []
    if table.is_file():
        rows = [row for row in csv.reader(table.read_text().splitlines(), delimiter="\t")
                if row and not row[0].startswith("#") and row[0] != "path"]
    found: dict[str, tuple[str, str] | None] = {}
    for law in {law.strip() for row in rows for law in row[2].split(",")}:
        area, _, name = law.partition("::")
        found[law] = None
        run = json.loads((root / in_place).read_text()).get("crates", {}).get(area, {}).get("required", {}) if in_place else {}
        if run:
            sources = {source for function, source in run.items() if function.rpartition("::")[2] == name} if isinstance(run, dict) else ()
            found[law] = (*sources, name) if len(sources) == 1 else None
        for base in areas:
            manifest = root / base / area / "area.json"
            if not manifest.is_file():
                continue
            data = json.loads(manifest.read_text())
            for unit in (data, *(data.get("units") or {}).values()):
                for function, source in (unit.get("required_functions") or {}).items():
                    if function.rpartition("::")[2] == name:
                        found[law] = (source, name)
                        if source not in files and (said := read_file(source)):
                            files[source] = said
    premises = Premises(files, crate_of)
    owed = {}
    for path, said in files.items():
        for (line, name), (types, text) in said["contracts"].items():
            if asks := premises.of(path, types, text):
                owed[path, line, name] = asks
    for path, function, named, types in rows:
        problem, gives, spoken = "", set(), ""
        for law in map(str.strip, named.split(",")):
            source, name = found[law] or ("", "")
            said = files.get(source, {"laws": {}})["laws"].get(name)
            if said is None:
                problem = f"{law} is no proof function that its area requires"
                break
            if said[0]:
                problem = f"{law} has a type parameter, so it speaks of no shipped type"
                break
            ensures = said[1].partition("ensures")[2]
            gives |= given(premises.of(source, None, ensures))
            spoken += ensures
        wanted = [t.strip() for t in types.split(";") if t.strip()]
        absent = [t for t in wanted if not re.search(rf"(?<!\w){re.escape(t)}(?!\w)", spoken)]
        if not problem and (absent or not wanted):
            problem = f"the law does not name {', '.join(absent) or 'any type'}"
        keys = [key for key in owed if key[0] == path and function in ("*", key[2])]
        if not problem and not keys:
            problem = "no contract there has such a premise"
        if problem:
            drifted.append(f"{table.name}: {path} {function}: {problem}")
            continue
        for key in keys:
            if owed[key] <= gives:
                owed.pop(key)
    return owed
