#!/usr/bin/env python3
"""Name every item of a proof area that stands where shipped code names another one.

A Verus area mounts shipped files and may define for itself what they import: a module `hashing` of
the area takes the place of the real one. What is proved then holds of the stand-in, and of the
shipped program only as far as the real item behaves as the stand-in does. No marker of Verus shows
this, so `vacuity_audit.py` cannot see it. This script resolves every path that a mounted shipped
file writes, once in the area and once in the real crate:

  same      the definition has the same text in both, so nothing is trusted. No row is needed, and a
            change of either side turns it into another one
  blank     a type with one value, as `()`. A body that passes on another value of the real type than
            its contract says is proved too, because the area can't tell the two apart
  carrier   a type of which the area keeps less, with values that differ. The mounted code only carries
            them, or the proof says nothing of the rest
  model     anything else: a function, a type or a constant with a body of its own

What a shipped file itself says to Verus and not to an ordinary build is the matter of `ghost_cfg.py`.

`stand-ins.tsv` is the register: `path`, `item`, `class`, `until`, `trusts`. `trusts` says in what the
real item is trusted to behave as this one. `until` says what makes the row go: `crate` when a proof
of the whole crate reads the real item, `law` when it needs a proof or a specification of its own.

  stand_ins.py              the summary, with the covered functions that rest on a stand-in
  stand_ins.py --items      one line for each stand-in: its place, areas, users and the real item
  stand_ins.py --functions  one line for each covered function that rests on one
  stand_ins.py --check      refuse a stand-in without a row, and a row that no stand-in needs

A covered function rests on a stand-in when its own text or the type it belongs to names one in every
area that verifies it. It stays covered. One that only calls such a function is not counted here.

The script reads sources and runs no compiler, prover or test. It is the same in RTDB and Logkeeper.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import pickle
import re
import sys
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import census  # noqa: E402  (same directory)
import glue  # noqa: E402  (same directory)
from census_cache import Results  # noqa: E402  (same directory)
from rust_ast import IDENT, Adt, Alias, Const, Fn, ItemReader, Module, Trait, Tree, Unreadable  # noqa: E402

REGISTER = HERE / "stand-ins.tsv"
COLUMNS = ("path", "item", "class", "until", "trusts")
CLASSES, UNTIL = ("blank", "carrier", "model"), ("crate", "law")
BLANK = re.compile(r"type \w+ = \( \) ;|struct \w+ (?:;|\{ \}|\( \( \) \) ;)")
ITEMS = (Adt, Alias, Const, Fn, Trait)
WORDS = {Adt: ("struct", "enum", "union"), Alias: ("type",), Const: ("const", "static"), Fn: ("fn",), Trait: ("trait",)}


class Texts:
    """The files of one build, read as Verus or as an ordinary build reads them."""

    def __init__(self, texts, ghost: bool, readers: dict | None = None):
        """`readers` keeps what is read of a text for the next build that has the same one."""
        self.texts, self.ghost, self.readers = texts, ghost, {} if readers is None else readers

    def reader(self, path: str) -> ItemReader | None:
        text = self.texts[path]
        if text not in self.readers:
            try:
                self.readers[text] = ItemReader(text, "", self.ghost)
            except Unreadable:
                self.readers[text] = None
        return self.readers[text]

    def tree(self, path: str) -> Tree | None:
        reader = self.reader(path)
        if reader is None:
            return None
        module = Module("", (), "", None)
        reader.items(reader.cursor(), module)
        return Tree(module, reader)

    def spelled(self, item) -> str:
        """The tokens that define an item, without attributes, visibility and the path before a name."""
        reader = self.reader(item.module.file)
        tokens = reader.tokens
        for at in range(len(tokens) - 1):
            if tokens[at][1] in WORDS[type(item)] and tokens[at + 1][1] == item.name and (
                    not isinstance(item, Fn) or reader.line(at) == item.line):
                return " ".join(definition(reader, at))
        return ""


def definition(reader: ItemReader, at: int) -> list[str]:
    tokens, out, end = reader.tokens, [], None
    while at < len(tokens) and (end is None or at <= end):
        word = tokens[at][1]
        after = tokens[at + 1][1] if at + 1 < len(tokens) else ""
        if word == "#" and after == "[":
            at = reader.pairs[at + 1] + 1
        elif word == "pub":
            at += 1
            if after == "(" and tokens[at + 1][1] in ("crate", "super", "self", "in"):
                at = reader.pairs[at] + 1
        elif word == "::" and out and tokens[at - 1][0] == IDENT:
            out.pop()
            at += 1
        elif word == "," and after in (")", "}", "]", ">"):
            at += 1
        else:
            out.append(word)
            if end is None and word in ("(", "["):  # a `;` in here ends no item
                close = reader.pairs[at]
                out += definition_until(reader, at + 1, close)
                at = close
                out.append(tokens[at][1])
            elif end is None and word == "{":
                end = reader.pairs[at]
            elif end is None and word == ";":
                break
            at += 1
    return out


def definition_until(reader: ItemReader, first: int, last: int) -> list[str]:
    out, at = [], first
    while at < last:
        word, after = reader.tokens[at][1], reader.tokens[at + 1][1]
        if word == "#" and after == "[":
            at = reader.pairs[at + 1] + 1
            continue
        if word == "::" and out and reader.tokens[at - 1][0] == IDENT:
            out.pop()
        elif word != "pub" and not (word == "," and at + 1 == last):
            out.append(word)
        at += 1
    return out


def written(reader: ItemReader) -> dict[tuple[str, ...], list[int]]:
    """Every path that a file writes, with the places of its first segment."""
    tokens, out, at = reader.tokens, defaultdict(list), 0
    while at < len(tokens):
        first = at
        at += 1
        if tokens[first][0] != IDENT or first and tokens[first - 1][1] in ("::", "."):
            continue
        path = [tokens[first][1]]
        while at + 1 < len(tokens) and tokens[at][1] == "::" and tokens[at + 1][0] == IDENT:
            path.append(tokens[at + 1][1])
            at += 2
        out[tuple(path)].append(first)
    return out


def meant(index: glue.Index, path, module: Module):
    """The items that a path names, through every alias of a path."""
    out = []
    for item in index.path(path, module):
        if isinstance(item, tuple) and item and item[0] in ("assoc", "variant"):
            item = item[1]
        for _ in range(8):
            if not isinstance(item, Alias) or not item.ty or item.ty[0] != "path":
                break
            to = [t for t in index.path(tuple(name for name, _ in item.ty[1]), item.module) if t is not item]
            if len(to) != 1:
                break
            item = to[0]
        out.append(item)
    return out


def area_index(harness: str, texts: Texts) -> glue.Index:
    """The module tree of one area, as a crate of its own."""
    index = glue.Index.__new__(glue.Index)
    index.root, index.files, index.listed_macros = Path(), set(texts.texts), set()
    index.tree, index.modules = texts.tree, []
    index.fns, index.crates, index.found, index.kept = defaultdict(list), {}, {}, {}
    index.macro_names, index.unseen_traits = set(), set()
    index.externs = {"area": dict.fromkeys(re.findall(r"extern crate self as (\w+)", texts.texts[harness]), "area")}
    index.crates["area"] = index.load(Module("area", (), harness, None), harness, str(Path(harness).parent))
    return index


def of_type(fn: Fn) -> str:
    ty = fn.impl.self_ty if fn.impl is not None and not isinstance(fn.impl, Trait) else None
    return ty[1][-1][0] if ty and ty[0] == "path" else ""


def find(root: Path, scope_path: Path) -> tuple[dict, dict]:
    """The stand-ins by (path, item), and those each covered function of a mounted file names, by
    (path, line) -> {area: [stand-in, ..]}."""
    repo = census.Repo(root, scope_path)
    runs = []
    verify = repo.verify

    def note(*run):
        runs.append(run)
        verify(*run)

    repo.verify = note
    repo.mounts()
    shipped = {path: (root / path).read_text(errors="replace") for path in repo.production()}
    own, found = tuple(repo.scope["exclude"]), {}
    rests: dict = defaultdict(lambda: defaultdict(set))
    readers: dict = {}
    named: dict = {}  # stand-in -> the paths, and their files, that name it
    for area, harness, texts, _ in runs:
        if harness not in texts:
            continue
        read = Texts(texts, True, readers)
        index = area_index(harness, read)
        for module in index.modules:
            if module.file.startswith(own):
                continue
            reader = read.reader(module.file)
            spans = [(start(reader, fn), fn) for fn in module.fns if fn.span]
            here = defaultdict(set)
            for path, places in written(reader).items():
                for item in meant(index, path, module):
                    if not isinstance(item, ITEMS) or not item.module.file.startswith(own):
                        continue
                    key = (item.module.file, "::".join((*item.module.path, item.name)))
                    entry = found.setdefault(key, {"areas": set(), "users": set(), "text": read.spelled(item),
                                                   "kind": type(item).__name__, "real": set()})
                    entry["areas"].add(area)
                    entry["users"].add(module.file)
                    named.setdefault(key, set()).add((module.file, path))
                    here[item.name].add(key)
                    here[path[-1]].add(key)
                    for at in places:
                        for first, fn in spans:
                            if first <= at <= fn.span[1]:
                                rests[(module.file, fn.line)][area].add(key)
            # A method rests on what the definition of its type names.
            for _, fn in spans:
                for held in module.items.get(of_type(fn), ()) if here else ():
                    if isinstance(held, Adt):
                        for word in set(read.spelled(held).split()) & here.keys():
                            rests[(module.file, fn.line)][area] |= here[word]
    plain = Texts(shipped, False)
    trusted = [u["prefix"] for u in repo.units if u["tier"] == "trusted"]
    real = glue.find_index(repo.scope["mechanical_glue"], root, list(shipped), trusted, plain.tree)
    places = defaultdict(list)
    for module in real.modules:
        places[module.file].append(module)
    for key, entry in found.items():
        for file, path in named[key]:
            for module in places[file]:
                for item in meant(real, path, module):
                    if isinstance(item, ITEMS):
                        entry["real"].add((item.module.file, item.name, plain.spelled(item)))
                    elif isinstance(item, tuple):
                        entry["real"].add(("a library", "::".join(item), ""))
                if path[0] in module.uses and not entry["real"]:
                    entry["real"].add(("not read", "::".join(path), ""))
    # Only specifications name what no ordinary build has, so it stands for nothing.
    found = {key: entry for key, entry in found.items() if entry["real"]}
    for entry in found.values():
        entry["same"] = any(text and text == entry["text"] for _, _, text in entry["real"])
    return found, {place: dict(areas) for place, areas in rests.items()}


def start(reader: ItemReader, fn: Fn) -> int:
    at = fn.span[0]
    while at and not (reader.tokens[at][1] == "fn" and reader.line(at) == fn.line):
        at -= 1
    return at


def resting(found: dict, rests: dict, rows) -> list[tuple[dict, list]]:
    """The covered functions that name a stand-in of another text in every area that verifies them."""
    out = []
    for r in rows:
        areas = rests.get((r["path"], r["line"]))
        if r["status"] not in ("verified", "linked") or not areas:
            continue
        proving = r["basis"].split(",") if r["status"] == "verified" else list(areas)
        named = [[key for key in areas.get(area, ()) if key in found and not found[key]["same"]] for area in proving]
        if named and all(named):
            out.append((r, sorted({key for keys in named for key in keys})))
    return out


def register(path: Path = REGISTER) -> dict[tuple[str, str], dict]:
    out = {}
    with path.open(newline="") as f:
        reader = csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        if tuple(reader.fieldnames or ()) != COLUMNS:
            raise SystemExit(f"{path.name}: the columns are {', '.join(COLUMNS)}")
        for row in reader:
            key = (row["path"], row["item"])
            if key in out or row["class"] not in CLASSES or row["until"] not in UNTIL or not (row["trusts"] or "").strip():
                raise SystemExit(f"{path.name}: {' '.join(key)}: one row for each item, with a class of "
                                 f"{CLASSES}, until {UNTIL} and what is trusted")
            out[key] = row
    return out


def refusals(found: dict, rows: dict) -> list[str]:
    out = [f"{path} {item} stands for {', '.join(sorted(f'{f} {n}' for f, n, _ in entry['real'])) or 'an item not found'} "
           f"with another text, and {REGISTER.name} has no row for it"
           for (path, item), entry in sorted(found.items()) if not entry["same"] and (path, item) not in rows]
    out += [f"{REGISTER.name}: {path} {item}: a type with one value is `blank`, and no other item is"
            for (path, item), row in sorted(rows.items()) if (path, item) in found
            and (row["class"] == "blank") != bool(BLANK.fullmatch(found[(path, item)]["text"]))]
    return out + [f"{REGISTER.name}: {path} {item}: no stand-in needs this row"
                  for path, item in sorted(rows) if (path, item) not in found or found[(path, item)]["same"]]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    for name in ("--check", "--items", "--functions"):
        mode.add_argument(name, action="store_true")
    parser.add_argument("--no-cache", action="store_true")
    args = parser.parse_args(argv)
    scope_path = HERE / "census-scope.json"
    repo = census.Repo((HERE / json.loads(scope_path.read_text())["root"]).resolve(), scope_path)
    if not args.no_cache:
        repo.keep()
    keep = Results(repo.root, repo.engine)
    engine = Path(__file__).read_text()
    found, rests = pickle.loads(keep.of(f"stand-ins {hashlib.sha256(engine.encode()).hexdigest()[:24]}", repo.inputs,
                                        lambda: pickle.dumps(find(repo.root, scope_path))))
    differing = {key: entry for key, entry in found.items() if not entry["same"]}
    if args.check:
        refused = refusals(found, register())
        print("\n".join([*refused, f"stand_ins: {len(differing)} stand-ins, {len(found) - len(differing)} copies "
                                   f"of the same text; {len(refused)} refused"]))
        return 1 if refused else 0
    if args.items:
        for (path, item), e in sorted(differing.items()):
            print("\t".join((path, item, e["kind"], ",".join(sorted(e["areas"])), ",".join(sorted(e["users"])),
                             ",".join(sorted(f"{f} {n}" for f, n, _ in e["real"])))))
        return 0
    answer = keep.of("census", repo.inputs, lambda: census.summary(repo, repo.scope["name"]))
    on = resting(found, rests, pickle.loads(answer["rows"]))
    if args.functions:
        for r, keys in on:
            print(f"{r['path']}:{r['line']}\t{r['name']}\t{r['status']}\t" + ",".join(f"{p} {i}" for p, i in keys))
        return 0
    rows = register()
    kinds = {key: rows.get(key, {}).get("class", "model") for key in differing}
    rest = {kind: sum(any(kinds[key] == kind for key in keys) for _, keys in on) for kind in CLASSES}
    print(f"{repo.scope['name']}: {len(differing)} stand-ins in {len({a for e in differing.values() for a in e['areas']})} "
          f"areas; {len(on)} covered functions rest on one ("
          + ", ".join(f"{rest[kind]} on a {kind} of {sum(k == kind for k in kinds.values())}" for kind in CLASSES) + ")")
    return 0


if __name__ == "__main__":
    sys.exit(main())
