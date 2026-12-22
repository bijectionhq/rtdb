#!/usr/bin/env python3
"""Refuse executable code that differs between rustc and Verus.

`verus_keep_ghost` is set only under Verus. It may add contracts, proofs and
ghost state. If it changes an executable statement, Verus proves a program that
nobody runs. This check reads each shipped Rust file as every build compiles it:

    production  neither `verus_keep_ghost` nor the `verus` feature
    mounted     `verus_keep_ghost`: a proof unit includes the file by path
    cargo       `verus_keep_ghost` and the `verus` feature: Cargo Verus

It removes ghost code and compares the executable text of each item that Verus
checks with the item that production compiles under the same name:

    differs     the two bodies or signatures are not the same text
    unshipped   Verus checks a function or constant that production lacks
    shape       a type has other fields, variants or a different alias
    derive      Verus derives a trait that production does not implement
    import      one name is imported from items with different names
    module      one module name loads different files
    leak        production uses a name that only a Verus import binds
    cfg-macro   `cfg!` turns the choice of build into a value

A body under `external_body` is not checked by Verus, so it may differ. An item
that only production compiles is unverified, which the census reports.

`ghost_cfg.tsv` holds the reviewed exceptions. Each names an item, a rule, the
reason and a digest of what differs, so an edit to either side asks for a new
review. To review one, write its reason and the digest `unpinned`, then run
`--pin`. An unpinned entry, a changed one and one that matches nothing all fail.

Limits: this reads source text. It does not expand macros, so code inside
`quote!` counts as text of the macro that writes it. It evaluates no feature but
`verus`: a part behind another option is compared as present. It knows a ghost
value by its declaration in the same file. It does not compare the contract
model of a dependency with the crate that the model stands for.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Collection, Iterator
from concurrent.futures import ProcessPoolExecutor
import csv
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import posixpath
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mutants import OPENING, QUALIFIERS, Source  # noqa: E402

HERE = Path(__file__).resolve().parent
EXEMPTIONS = HERE / "ghost_cfg.tsv"
COLUMNS = ["file", "item", "rule", "digest", "reason"]
UNPINNED = "unpinned"
GHOST_CFG = {"verus_keep_ghost", "verus_keep_ghost_body"}
PRODUCTION = "production"
# Each build as (`verus_keep_ghost`, the `verus` feature).
BUILDS = {PRODUCTION: (False, False), "mounted": (True, False), "cargo": (True, True)}
GHOST_FUNCTIONS = {"spec", "proof", "axiom", "uninterp"}
GHOST_MACROS = {"proof", "proof_decl", "proof_with"}
GHOST_TYPES = {"Ghost", "Tracked"}
CONTRACT_CALLS = {"requires", "ensures", "invariant", "decreases"}
ITEM_WORDS = {"use", "fn", "struct", "enum", "union", "impl", "trait", "mod", "static", "type", "extern",
              "macro_rules"}
BLOCK_ITEMS = {"struct", "enum", "union", "trait", "impl", "mod", "extern", "macro_rules", "unsafe"}
NOT_SHIPPED = re.compile(r"^verification/|(^|/)(tests|benches|examples|fuzz)/")
# A Rust path that a harness mounts or an area registers, without its leading `../`.
MOUNT = re.compile(r'"(?:\.\./)*([^"\s]+\.rs)"')


@dataclass(frozen=True)
class Item:
    kind: str  # fn, const, type, impl, use, mod or macro.
    module: str
    owner: str
    name: str
    text: tuple[str, ...]
    line: int
    trusted: bool = False  # Verus takes the contract and does not check the body.
    body: tuple[str, ...] | None = None  # The body alone of a function inside `verus!`.
    derives: tuple[str, ...] = ()

    @property
    def key(self) -> tuple[str, str, str, str]:
        return self.kind, self.module, self.owner, self.name

    @property
    def path(self) -> str:
        return "::".join(part for part in (self.module, self.owner, self.name) if part)


@dataclass(frozen=True)
class Finding:
    file: str
    line: int
    rule: str
    item: str
    digest: str
    builds: tuple[str, ...]
    detail: str = ""

    @property
    def key(self) -> tuple[str, str, str]:
        return self.file, self.item, self.rule


def digest(rule: str, shipped: Collection[tuple[str, ...]], checked: Collection[tuple[str, ...]]) -> str:
    return hashlib.sha256(json.dumps([rule, sorted(shipped), sorted(checked)]).encode()).hexdigest()[:12]


class Program(Source):
    """One Rust file, read as each build compiles it."""

    def __init__(self, file: str, text: str):
        super().__init__(file, text)
        self.parent: list[int | None] = [None] * len(self.words)
        stack: list[int] = []
        for index in range(len(self.words)):
            if stack and self.pairs[stack[-1]] == index:
                stack.pop()
            self.parent[index] = stack[-1] if stack else None
            if self.pairs.get(index, -1) > index:
                stack.append(index)
        self.ghosts = self.ghost_names()

    # Attributes and configuration.

    def holds(self, start: int, end: int, build: str) -> bool | None:
        """Evaluate a `cfg` predicate for a build. An option it does not fix is None."""
        ghost, feature = BUILDS[build]
        name = self.word(start)
        if name in ("all", "any", "not") and self.word(start + 1) == "(":
            parts = [self.holds(first, last, build) for first, last in self.split(start + 2, self.pairs[start + 1])]
            if name == "not":
                return None if parts[0] is None else not parts[0]
            decisive = name == "any"
            return decisive if decisive in parts else (None if None in parts else not decisive)
        if name in GHOST_CFG:
            return ghost
        if name == "test":
            return False
        if name == "feature" and self.word(start + 2) == '"verus"':
            return feature
        return None

    def split(self, start: int, end: int) -> list[tuple[int, int]]:
        """The comma-separated parts of a group."""
        parts, first = [], start
        for index in self.top(start, end):
            if self.words[index] == ",":
                parts.append((first, index))
                first = index + 1
        return [*parts, (first, end)] if first < end else parts

    def attribute(self, index: int) -> tuple[str, int, int] | None:
        """(name, its token, one past the content) of the outer attribute at `index`."""
        if self.word(index) == "#" and self.word(index + 1) == "[" and index + 1 in self.pairs:
            return self.word(index + 2), index + 2, self.pairs[index + 1]
        return None

    def effective(self, attributes: list[tuple[str, int, int]], build: str) -> Iterator[tuple[int, int]]:
        """The attributes a build applies, with each `cfg_attr` opened."""
        for name, start, end in attributes:
            if name != "cfg_attr":
                yield start, end
                continue
            condition, *rest = self.split(start + 2, self.pairs[start + 1])
            if self.holds(*condition, build) is not False:
                yield from rest

    def past_attributes(self, index: int) -> int:
        while attribute := self.attribute(index):
            index = attribute[2] + 1
        return index

    def past_visibility(self, index: int) -> int:
        if self.word(index) != "pub":
            return index
        return self.pairs[index + 1] + 1 if self.word(index + 1) == "(" else index + 1

    # The extent of what an attribute applies to.

    def until(self, stop: str, start: int, end: int) -> int:
        return next((index + 1 for index in self.top(start, end) if self.words[index] == stop), end)

    def element(self, start: int, end: int) -> int:
        """One past a field, parameter or argument. A comma inside `<..>` does not end it."""
        angle = 0
        for index in self.top(start, end):
            word, before = self.words[index], self.word(index - 1)
            if word == "<" and (angle or before in ("::", "impl", "fn") or before[:1].isupper()):
                angle += 1
            elif word == ">" and angle:
                angle -= 1
            elif word == "," and not angle:
                return index + 1
        return end

    def macro(self, index: int) -> tuple[str, int] | None:
        """(name, opening delimiter) of the macro call whose path starts at `index`."""
        if index >= len(self.tokens) or (self.tokens[index].kind != "word" and self.words[index] != "::"):
            return None
        at = index + (self.word(index) == "::")
        while self.word(at + 1) == "::":
            at += 2
        if self.word(at + 1) == "!" and self.word(at + 2) in OPENING and at + 2 in self.pairs:
            return self.word(at), at + 2
        return None

    def extent(self, start: int) -> int:
        """One past the item, statement, field, arm or argument that the attributes at `start` apply to."""
        first = self.past_attributes(start)
        group = self.parent[start]
        end = len(self.words) if group is None else self.pairs[group]
        if group is not None and self.words[group] in ("(", "["):
            return self.element(first, end)
        if self.type_parameter(first):
            return first + 2 if self.word(first + 1) == "," else first + 1
        head = self.past_visibility(first)
        noun = head
        while self.word(noun) in QUALIFIERS or (noun > head and self.tokens[noun].kind == "string"):
            noun += 1
        if self.word(noun) == "fn":
            opening = self.body(noun, end)
            return self.until(";", noun, end) if opening is None else self.pairs[opening] + 1
        if self.word(head) in ("let", "const", "static", "type", "use") or self.word(noun) in ("type", "static", "use"):
            return self.until(";", head, end)
        if self.word(head) in BLOCK_ITEMS or self.word(noun) in BLOCK_ITEMS:
            return next((self.pairs[index] + 1 if self.words[index] == "{" else index + 1
                         for index in self.top(head, end) if self.words[index] in ("{", ";")), end)
        if self.word(first) == "{":
            return self.pairs[first] + 1
        if self.word(first) in ("if", "match", "while", "for", "loop"):
            at = first
            while True:
                opening = next((index for index in self.top(at, end) if self.words[index] == "{"), None)
                if opening is None:
                    return end
                at = self.pairs[opening] + 1
                if self.word(at) != "else":
                    return at
        if call := self.macro(first):
            past = self.pairs[call[1]] + 1
            if self.word(past) in (";", ","):
                return past + 1
            if self.words[call[1]] == "{":
                return past
        if self.word(head + 1) == ":":
            return self.element(head + 2, end)
        for index in self.top(first, end):
            if self.words[index] in (";", ","):
                return index + 1
            if self.words[index] == "=>":
                if self.word(index + 1) != "{":
                    return self.element(index + 1, end)
                past = self.pairs[index + 1] + 1
                return past + 1 if self.word(past) == "," else past
        return end

    def type_parameter(self, index: int) -> bool:
        """Whether a bare type parameter stands at `index`, as in `fn f<#[cfg(..)] V, T>`."""
        before = index - 1
        while self.word(before) == "]" and self.word(self.pairs[before] - 1) == "#":
            before = self.pairs[before] - 2
        return (self.word(before) in ("<", ",") and self.word(index)[:1].isupper()
                and self.word(index + 1) in (",", ">")
                and (self.parent[index] is None or self.words[self.parent[index]] == "{")
                and self.in_generics(before))

    def in_generics(self, index: int) -> bool:
        """Whether a `<` that follows `fn name` or `impl` is still open at `index`."""
        depth = 0
        while index >= 0 and self.words[index] not in (";", "{", "}"):
            word = self.words[index]
            if word in (")", "]"):
                index = self.pairs[index]
            depth += (word == ">") - (word == "<")
            if depth < 0:
                return self.word(index - 2) in ("fn", "struct", "enum", "trait") or self.word(index - 1) == "impl"
            index -= 1
        return False

    # Ghost code.

    def ghost_names(self) -> dict[str, list[tuple[int, int]]]:
        """Where each name holds a ghost value: a field in the whole file, a
        parameter in its function and a binding in its block."""
        names: dict[str, list[tuple[int, int]]] = defaultdict(list)
        self.ghosts = names
        for index, word in enumerate(self.words):
            if word in GHOST_TYPES and self.word(index + 1) == "<":
                before = index - 1
                while self.word(before) in ("mut", "&") or (before >= 0 and self.tokens[before].kind == "lifetime"):
                    before -= 1
                if self.word(before) == ":":
                    names[self.word(before - 1)].append(self.scope(before - 1))
            elif word == "let":
                name = index + 1 + (self.word(index + 1) == "mut")
                if self.word(name + 1) == "=":
                    end = self.until(";", name, len(self.words)) - 1
                    if self.ghost_value(name + 2, end):
                        names[self.word(name)].append(self.scope(name))
        return names

    def scope(self, name: int) -> tuple[int, int]:
        """The tokens in which the declaration at `name` holds."""
        group = self.parent[name]
        if group is None:
            return 0, len(self.words)
        close = self.pairs[group]
        if self.words[group] == "(":
            outer = self.parent[group]
            body = self.body(close + 1, len(self.words) if outer is None else self.pairs[outer])
            return name, close if body is None else self.pairs[body]
        if self.word(name - 1) in ("let", "mut"):
            return name, close
        return 0, len(self.words)

    def ghost_value(self, start: int, end: int) -> bool:
        """Whether an expression is only a ghost value."""
        while self.word(start) in ("&", "mut", "*"):
            start += 1
        call = self.macro(start)
        if call and call[0] == "verus_exec_expr":
            opening, close = call[1], self.pairs[call[1]]
            return close + 1 == end and self.ghost_value(opening + 1, close)
        if self.word(start) in GHOST_TYPES and self.word(start + 1) == "(":
            return self.pairs[start + 1] + 1 == end
        if self.word(start) == "self" and self.word(start + 1) == ".":
            start += 2
        return start + 1 == end and any(
            first <= start < last for first, last in self.ghosts.get(self.words[start], ()))

    def ghost_statements(self, start: int, end: int) -> bool:
        """Whether statements only change ghost state."""
        while start < end:
            if attribute := self.attribute(start):
                start = attribute[2] + 1
                continue
            call = self.macro(start)
            if self.words[start] == ";" or (call and call[0] in GHOST_MACROS):
                start = start + 1 if self.words[start] == ";" else self.pairs[call[1]] + 1
                continue
            stop = min(self.extent(start), end)
            last = stop - (self.word(stop - 1) == ";")
            equals = next((index for index in self.top(start, last) if self.words[index] == "="), None)
            if self.words[start] == "{":
                ghost = self.ghost_statements(start + 1, self.pairs[start])
            elif self.words[start] == "use":
                ghost = True
            elif self.words[start] == "let":
                ghost = equals is not None and self.ghost_value(equals + 1, last)
            elif equals is not None:
                ghost = self.ghost_value(start, equals) and self.ghost_value(equals + 1, last)
            else:
                # `vstd::prelude::ensures(..)` states a closure's contract.
                name = start + (self.word(start) == "::")
                while self.word(name + 1) == "::":
                    name += 2
                ghost = (self.word(name) in CONTRACT_CALLS and self.word(name + 1) == "("
                         and self.pairs[name + 1] + 1 == last)
            if not ghost:
                return False
            start = stop
        return True

    def ghost(self, start: int, stop: int) -> bool:
        """Whether a part that only Verus compiles, inside a body or declaration, is ghost."""
        first = self.past_attributes(start)
        end = stop - (self.word(stop - 1) == ",")
        if first >= end or self.type_parameter(first):
            return True
        head = self.past_visibility(first)
        if self.word(head + 1) == ":":
            kind = head + 2
            while self.word(kind) in ("&", "mut") or self.tokens[kind].kind == "lifetime":
                kind += 1
            while self.word(kind + 1) == "::":
                kind += 2
            return self.word(kind) in GHOST_TYPES or self.ghost_value(head + 2, end)
        return self.ghost_value(first, end) or self.ghost_statements(first, stop)

    def is_item(self, start: int) -> bool:
        first = self.past_visibility(self.past_attributes(start))
        group = self.parent[start]
        if group is not None and self.words[group] in ("(", "["):
            return False
        call = self.macro(first)
        if call:
            return call[0] == "verus"
        noun = first
        while self.word(noun) in QUALIFIERS:
            noun += 1
        return (self.word(noun) in ITEM_WORDS or self.word(first) in ("const", "assume_specification")
                or self.word(noun) == "assume_specification")

    # The executable text of each build.

    def cuts(self, build: str) -> dict[int, int]:
        """The parts a build leaves out, and the ghost parts that only Verus compiles."""
        cuts = {}
        index = 0
        while index < len(self.words):
            attribute = self.attribute(index)
            if attribute is None:
                index += 1
                continue
            name, start, end = attribute
            if name == "cfg":
                condition = start + 2, self.pairs[start + 1]
                absent = self.holds(*condition, build) is False
                if absent or (self.holds(*condition, PRODUCTION) is False and not self.is_item(index)
                              and self.ghost(index, self.extent(index))):
                    cuts[index] = max(self.extent(index), end + 1)
                    index = cuts[index]
                    continue
            index = end + 1
        return cuts

    def executable(self, start: int, end: int, cuts: dict[int, int]) -> tuple[str, ...]:
        """The tokens a build runs: no attribute, ghost macro, visibility or trailing comma."""
        out: list[str] = []
        while start < end:
            if start in cuts:
                start = cuts[start]
            elif attribute := self.attribute(start):
                start = attribute[2] + 1
            elif self.words[start] == "#" and self.word(start + 1) == "!" and self.word(start + 2) == "[":
                start = self.pairs[start + 2] + 1
            elif self.words[start] == "pub":
                start = self.past_visibility(start)
            elif (call := self.macro(start)) and call[0] in GHOST_MACROS:
                start = self.pairs[call[1]] + 1
                start += self.word(start) == ";"
            else:
                if self.words[start] in (")", "]", "}", ">") and out and out[-1] == ",":
                    out.pop()
                out.append(self.words[start])
                start += 1
        return tuple(out)

    def items(self, build: str) -> list[Item] | None:
        """The executable items of a build, or None when it leaves the whole file out."""
        index = 0
        while self.word(index) == "#" and self.word(index + 1) == "!" and self.word(index + 2) == "[":
            if self.word(index + 3) == "cfg" and self.holds(index + 5, self.pairs[index + 4], build) is False:
                return None
            index = self.pairs[index + 2] + 1
        found: list[Item] = []
        self.walk(index, len(self.words), build, self.cuts(build), found)
        for index, word in enumerate(self.words):
            if word == "cfg" and self.word(index + 1) == "!" and index + 2 in self.pairs:
                text = self.words[index:self.pairs[index + 2] + 1]
                if GHOST_CFG & set(text):
                    found.append(Item("macro", "", "", "cfg!", tuple(text), self.at(index)))
        return found

    def at(self, index: int) -> int:
        return self.line(self.tokens[index].start)

    def walk(self, index: int, end: int, build: str, cuts: dict[int, int], found: list[Item], *,
             module: str = "", owner: str = "", macro: bool = False, trusted: bool = False) -> None:
        attributes: list[tuple[str, int, int]] = []
        while index < end:
            if index in cuts:
                index, attributes = cuts[index], []
                continue
            if attribute := self.attribute(index):
                attributes.append(attribute)
                index = attribute[2] + 1
                continue
            if self.words[index] == "#" and self.word(index + 1) == "!" and index + 2 in self.pairs:
                index = self.pairs[index + 2] + 1
                continue
            call = self.macro(index)
            if call and call[0] == "verus":
                self.walk(call[1] + 1, self.pairs[call[1]], build, cuts, found,
                          module=module, owner=owner, macro=True, trusted=trusted)
                index, attributes = self.pairs[call[1]] + 1, []
                continue
            stop = max(self.extent(index), index + 1)
            applied = list(self.effective(attributes, build))
            self.item(index, stop, applied, build, cuts, found, module, owner, macro,
                      trusted or any(self.trusts(*part) for part in applied))
            index, attributes = stop, []

    def trusts(self, start: int, end: int) -> bool:
        words = self.words[start:end]
        return words[0] != "verus_spec" and bool({
            "external", "external_body", "external_fn_specification", "external_type_specification",
            "external_trait_specification",
        } & set(words))

    def item(self, index: int, stop: int, attributes: list[tuple[int, int]], build: str, cuts: dict[int, int],
             found: list[Item], module: str, owner: str, macro: bool, trusted: bool) -> None:
        head = noun = self.past_visibility(index)
        qualifiers = set()
        while noun < stop and (self.words[noun] in QUALIFIERS or (noun > head and self.tokens[noun].kind == "string")):
            qualifiers.add(self.words[noun])
            noun += 1
        word, name, line = self.word(noun), self.word(noun + 1), self.at(index)

        def add(kind: str, item: str, text: tuple[str, ...] | None = None, **more) -> None:
            text = self.executable(head, stop, cuts) if text is None else text
            found.append(Item(kind, module, owner, item, text, line, trusted, **more))

        if word == "fn":
            opening = self.body(noun, stop)
            if not qualifiers & GHOST_FUNCTIONS and opening is not None:
                add("fn", name, body=self.executable(opening, stop, cuts) if macro else None)
        elif "const" in qualifiers or word == "static":
            if not qualifiers & GHOST_FUNCTIONS:
                add("const", word if word != "static" else name)
        elif word in ("struct", "enum", "union", "type"):
            if not qualifiers & {"ghost", "tracked"}:
                derives = {self.words[at] for start, end in attributes if self.words[start] == "derive"
                           for at in range(start, end)
                           if self.words[at][:1].isupper() and self.word(at + 1) in (",", ")")}
                add("type", name, derives=tuple(sorted(derives)))
        elif word in ("impl", "trait"):
            opening = next((at for at in self.top(noun, stop) if self.words[at] == "{"), None)
            if opening is not None:
                header = self.header(noun, opening)
                add("impl", header, ())
                self.walk(opening + 1, self.pairs[opening], build, cuts, found,
                          module=module, owner=header, macro=macro, trusted=trusted)
        elif word == "mod":
            if self.word(noun + 2) == "{":
                self.walk(noun + 3, self.pairs[noun + 2], build, cuts, found,
                          module=f"{module}/{name}" if module else name, macro=macro, trusted=trusted)
            else:
                path = next((self.word(start + 2).strip('"') for start, _ in attributes
                             if self.words[start] == "path"), "")
                add("mod", name, (path,))
        elif word == "use" and not owner:
            for bound, leaf in self.imports(noun + 1, stop - 1):
                add("use", bound, (leaf,))

    def header(self, start: int, end: int) -> str:
        """An impl's trait and type, or a trait's name, without generics and bounds."""
        at, depth = start + 1, 0
        if self.word(at) == "<":
            while at < end:
                depth += (self.words[at] == "<") - (self.words[at] == ">")
                at += 1
                if not depth:
                    break
        words = []
        while at < end and self.words[at] != "where" and not (self.words[start] == "trait" and words):
            words.append(self.words[at])
            at += 1
        return "".join(f" {word} " if word == "for" else f"{word} " if word in ("dyn", "mut") else word
                       for word in words)

    def imports(self, start: int, end: int, last: str = "") -> Iterator[tuple[str, str]]:
        """(bound name, name of the imported item) of a use tree. A glob binds `*`."""
        prefix = last
        while start < end:
            word = self.words[start]
            if word == "{":
                for part in self.split(start + 1, self.pairs[start]):
                    yield from self.imports(*part, last)
                return
            if word == "as":
                yield self.word(start + 1), last
                return
            if word != "::":
                last = prefix if word == "self" and prefix else word
            start += 1
        if last:
            yield last, last


def read(job: tuple[str, str]) -> tuple[str, dict[str, list[Item] | None]]:
    root, file = job
    program = Program(file, (Path(root) / file).read_text(encoding="utf-8"))
    return file, {build: program.items(build) for build in BUILDS}


def children(file: str, item: Item) -> tuple[str, ...]:
    """The files a `mod name;` can load."""
    folder, base = posixpath.split(file)
    home = folder if base in ("mod.rs", "lib.rs", "main.rs") else posixpath.join(folder, base.removesuffix(".rs"))
    inner = posixpath.join(home, item.module) if item.module else home
    if item.text[0]:
        return (posixpath.normpath(posixpath.join(inner if item.module else folder, item.text[0])),)
    return posixpath.join(inner, f"{item.name}.rs"), posixpath.join(inner, item.name, "mod.rs")


def absent(files: dict[str, dict[str, list[Item] | None]], mounted: Collection[str]) -> dict[str, set[str]]:
    """The builds that do not load each file. A proof unit loads what it mounts, whatever the crate's modules say."""
    loaders: dict[str, dict[str, set[str]]] = defaultdict(lambda: {build: set() for build in BUILDS})
    for file, builds in files.items():
        for build, items in builds.items():
            for item in items or ():
                if item.kind == "mod":
                    for child in children(file, item):
                        if child in files:
                            loaders[child][build].add(file)
    gone = {file: {build for build, items in builds.items() if items is None} for file, builds in files.items()}
    changed = True
    while changed:
        changed = False
        for file, by_build in loaders.items():
            for build, parents in by_build.items():
                if build == "mounted" and file in mounted:
                    continue
                if build not in gone[file] and all(build in gone[parent] for parent in parents):
                    gone[file].add(build)
                    changed = True
    return gone


def compare(file: str, builds: dict[str, list[Item] | None], gone: Collection[str]) -> list[Finding]:
    """What Verus checks in one file that production does not run."""
    production = [] if PRODUCTION in gone else builds[PRODUCTION] or []
    shipped: dict[tuple, list[Item]] = defaultdict(list)
    for item in production:
        shipped[item.key].append(item)
    found: dict[tuple[int, str, str, str, str], list[str]] = defaultdict(list)

    def report(build: str, item: Item, rule: str, twins: list[Item], detail: str = "") -> None:
        texts = [twin.text for twin in twins]
        found[item.line, rule, item.path, digest(rule, texts, [(*item.text, detail)]), detail].append(build)

    for item in production:
        if item.kind == "macro":
            report(PRODUCTION, item, "cfg-macro", [])
    for build, items in builds.items():
        if build == PRODUCTION or build in gone:
            continue
        for item in items or ():
            twins = shipped[item.key]
            if item.kind == "use":
                if twins and item.name != "_" and all(twin.text != item.text for twin in twins):
                    report(build, item, "import", twins)
            elif item.kind == "mod":
                if twins and all(twin.text != item.text for twin in twins):
                    report(build, item, "module", twins)
            elif item.kind == "type":
                if not twins or item.trusted:
                    continue
                if all(twin.text != item.text for twin in twins):
                    report(build, item, "shape", twins)
                written = {name.split(" for ")[0].split("<")[0].rsplit("::", 1)[-1]
                           for kind, _, _, name in list(shipped)
                           if kind == "impl" and re.search(rf" for (?:.*::)?{re.escape(item.name)}(?:<|$)", name)}
                extra = set(item.derives) - {name for twin in twins for name in twin.derives} - written
                extra -= {"Structural", "StructuralEq"}
                if extra:
                    report(build, item, "derive", twins, ", ".join(sorted(extra)))
            elif item.kind in ("fn", "const") and not item.trusted:
                if not twins:
                    report(build, item, "unshipped", twins)
                elif item.body is None and all(twin.text != item.text for twin in twins):
                    report(build, item, "differs", twins)
                elif item.body is not None and not any(
                    twin.text[-len(item.body):] == item.body for twin in twins
                ):
                    # `verus!` writes the contract into the signature.
                    report(build, item, "differs", twins)
        for item in leaks(production, items or ()):
            report(build, item, "leak", [])
    return [Finding(file, line, rule, item, value, tuple(names), detail)
            for (line, rule, item, value, detail), names in sorted(found.items())]


def named(text: tuple[str, ...]) -> set[str]:
    """The capitalized names that an item takes from its module. A name after a
    separator is a path or a member, one before `:` is a field, and the item's
    own `use` statements bind the rest."""
    names, own, importing = set(), set(), False
    for before, word, after in zip(("", *text), text, (*text[1:], "")):
        importing = word == "use" or (importing and word != ";")
        if word[:1].isupper():
            if importing:
                own.add(word)
            elif before not in (".", "::") and after != ":":
                names.add(word)
    return names - own


def leaks(production: Collection[Item], checked: Collection[Item]) -> Iterator[Item]:
    """The imports that only Verus has and that production code of the same module names."""
    bound: dict[str, set[str]] = defaultdict(set)
    used: dict[str, set[str]] = defaultdict(set)
    for item in production:
        if item.kind == "use" or not item.owner:
            bound[item.module].add(item.name)
        if item.kind in ("fn", "const", "type"):
            used[item.module] |= named(item.text)
    for item in checked:
        if (item.kind == "use" and "*" not in bound[item.module] and item.name not in bound[item.module]
                and item.name in used[item.module]):
            yield item


def survey(root: Path) -> list[Finding]:
    listed = subprocess.check_output(["git", "ls-files", "-z", "--", "*.rs", "verification/**/area.json"],
                                     cwd=root, text=True).split("\0")
    texts = {path: (root / path).read_text(encoding="utf-8") for path in listed if path and (root / path).is_file()}
    paths = [path for path, text in texts.items() if path.endswith(".rs") and not NOT_SHIPPED.search(path)
             and "verus" in text]
    mounted = {mount for path, text in texts.items() if path.startswith("verification/")
               for mount in MOUNT.findall(text)}
    if not paths:
        raise SystemExit(f"{root} holds no Rust source that names Verus")
    with ProcessPoolExecutor() as pool:
        files = dict(pool.map(read, ((str(root), path) for path in paths), chunksize=16))
    gone = absent(files, mounted)
    return [finding for path in paths for finding in compare(path, files[path], gone[path])]


def differences(findings: Collection[Finding]) -> dict[tuple[str, str, str], str]:
    """One digest for all that a rule finds in one item."""
    found: dict[tuple[str, str, str], list[tuple[str, tuple[str, ...]]]] = defaultdict(list)
    for finding in findings:
        found[finding.key].append((finding.digest, finding.builds))
    return {key: hashlib.sha256(json.dumps(sorted(texts)).encode()).hexdigest()[:12] for key, texts in found.items()}


def load_exemptions(path: Path) -> tuple[dict[tuple[str, str, str], tuple[str, str]], list[str]]:
    """The digest and reason of each reviewed difference."""
    problems, exemptions = [], {}
    with path.open(encoding="utf-8", newline="") as lines:
        rows = csv.reader(lines, delimiter="\t", quoting=csv.QUOTE_NONE)
        if next(rows, None) != COLUMNS:
            return {}, [f"{path.name}: the header must be {' '.join(COLUMNS)}"]
        for number, row in enumerate(rows, 2):
            if len(row) != len(COLUMNS) or not all(cell.strip() for cell in row):
                problems.append(f"{path.name}:{number}: every column needs a value")
            elif tuple(row[:3]) in exemptions:
                problems.append(f"{path.name}:{number}: a second entry for the same difference")
            else:
                exemptions[tuple(row[:3])] = row[3], row[4]
    return exemptions, problems


def judge(findings: Collection[Finding], exemptions: dict[tuple[str, str, str], tuple[str, str]]) -> list[str]:
    """Every difference without a current review, and every review without a difference."""
    problems = []
    current = differences(findings)
    for finding in findings:
        reviewed = exemptions.get(finding.key, ("", ""))[0]
        if reviewed == current[finding.key]:
            continue
        state = ("" if not reviewed else " Its review is not pinned: run --pin." if reviewed == UNPINNED
                 else " It changed since its review.")
        detail = f" ({finding.detail})" if finding.detail else ""
        problems.append(f"{finding.file}:{finding.line}: {finding.rule}: {finding.item}{detail} "
                        f"[{', '.join(finding.builds)}].{state}")
    problems += [f"{EXEMPTIONS.name}: {' '.join(key)} matches nothing" for key in exemptions if key not in current]
    return problems


def pin(findings: Collection[Finding], exemptions: dict[tuple[str, str, str], tuple[str, str]]) -> str:
    """The table with the digest of each unpinned entry. A changed entry keeps its old digest."""
    current = differences(findings)
    rows = [(*key, current.get(key, value) if value == UNPINNED else value, reason)
            for key, (value, reason) in exemptions.items()]
    return "".join("\t".join(row) + "\n" for row in (COLUMNS, *rows))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pin", action="store_true", help="write the digest of each entry marked unpinned")
    args = parser.parse_args()
    root = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], cwd=HERE, text=True).strip())
    findings = survey(root)
    exemptions, problems = load_exemptions(EXEMPTIONS)
    if args.pin and not problems:
        EXEMPTIONS.write_text(pin(findings, exemptions), encoding="utf-8")
        exemptions, problems = load_exemptions(EXEMPTIONS)
    problems += judge(findings, exemptions)
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        print(f"{len(problems)} problems. Give both builds the same executable text, or review the difference "
              f"in {EXEMPTIONS.name}.", file=sys.stderr)
        return 1
    print(f"Verus and rustc compile the same executable code ({len(exemptions)} reviewed differences)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
