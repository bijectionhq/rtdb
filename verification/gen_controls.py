#!/usr/bin/env python3
"""Write the negative controls that a contracted function still lacks.

A negative control is one text edit and the diagnostic that must refuse it. This
tool reads each executable function with a Verus contract, finds its decisions,
and writes one edit for each that no registered control changes: an omitted
check, a dropped conjunct, a moved bound, an inverted comparison, a flipped
verdict. It compiles and proves nothing.

It cannot know that Verus refuses an edit. It states what the runner will compare
(the function and the category), and lists every reason for which that statement
can be wrong as a `doubt`. `--apply` registers only the edits without a doubt.
`--doubtful` registers the others too, for a person who then runs them.

Bijection, RTDB and Logkeeper carry the same file. Keep the copies identical.
The token tree and most operators are those of `mutants.py`. See GEN-CONTROLS.md.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from functools import cached_property
import json
import multiprocessing
import os
from pathlib import Path
import posixpath
import re
import subprocess
import sys
import tomllib

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "verus"), str(HERE)]

from mutants import (CLAUSES, CONTINUES, INTEGERS, KEYWORDS, OPENING, RELATIONS, Function, Source, lex)

ROOT = HERE.parent
POSTCONDITION = "postcondition not satisfied"
UNCHECKED = {"external_body", "external", "external_fn_specification", "external_trait_specification",
             "external_trait_extension", "assume_specification"}
# Methods of std whose specification in vstd has a precondition.
PARTIAL = {"unwrap", "expect", "unwrap_err", "expect_err", "swap", "remove", "insert", "split_at", "split_off",
           "copy_from_slice", "swap_remove", "index", "index_mut", "unwrap_unchecked"}
# How the runners of RTDB and Logkeeper find the function of a line: its contract and its signature
# must each begin one.
CONTRACT_LINE = re.compile(r"\s*#\[(?:cfg_attr\((?:verus_keep_ghost|all\(verus_keep_ghost, .*?\)), )?verus_spec\(")
SIGNATURE_LINE = re.compile(r"\s*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?fn \w+\s*[<(]")
ARITHMETIC = {"+", "-", "*", "/", "%", "+=", "-=", "*=", "/=", "%="}
STOPS = {";", ",", ":", "=>", "=", "||", "&&", "if", "while", "return", "let", "else", "match", "in", "|", "{", "}"}
EXTERNAL_FLAGS = ("--verify-module", "--verify-root", "--verify-only-module")
MODULE = re.compile(r"[ \t]*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;")
INCLUDED = re.compile(r'[^/"]*\binclude!\(\s*"([^"]+)"')
NAMED_FILE = re.compile(r'#\[\s*path\s*=\s*"([^"]+)"')
LINE_LIMIT = 6  # The most lines a find text may take.
SLUG_LIMIT = 90
# The order in which a function's edits are preferred: what an attacker or a race uses first.
KINDS = ("check", "conjunct", "bound", "inverted", "verdict", "either", "limit", "arm", "branch", "option",
         "constant", "update", "arithmetic")


@dataclass(frozen=True)
class Contract:
    result: str | None
    clauses: dict[str, list[tuple[int, int]]]
    trusted: bool

    @property
    def promises(self) -> list[tuple[int, int]]:
        return [*self.clauses.get("ensures", ()), *self.clauses.get("returns", ())]


@dataclass(frozen=True)
class Edit:
    """One decision made wrong: the text between two offsets and what replaces it."""
    kind: str
    start: int
    end: int
    text: str
    slug: str
    defect: str
    # Whether the edited condition holds more often, less often, or neither (0).
    direction: int = 0
    block: tuple[int, int] | None = None  # The block that the edited condition guards, as tokens.
    doubts: tuple[str, ...] = ()
    site: tuple[int, int] | None = None  # The decision that it changes, where the edit takes an operator with it.

    def overlaps(self, spans: Iterable[tuple[int, int]]) -> bool:
        start, end = self.site or (self.start, self.end)
        return any(start < high and low < max(end, start + 1) for low, high in spans)


@dataclass
class Candidate:
    file: str
    function: str
    registry: str
    unit: str
    name: str
    kind: str
    control: dict
    doubts: list[str]
    line: int
    crate: str | None = None

    def report(self) -> dict:
        return {key: value for key, value in {
            "name": self.name, "file": self.file, "line": self.line, "function": self.function, "kind": self.kind,
            "registry": self.registry, "unit": self.unit, "crate": self.crate, "doubts": self.doubts,
            "control": self.control,
        }.items() if value is not None}


# ---- Reading a contract ----------------------------------------------------------------------------


def split(source: Source, start: int, end: int) -> list[tuple[int, int]]:
    parts, first = [], start
    for index in source.top(start, end):
        if source.words[index] == ",":
            parts.append((first, index))
            first = index + 1
    parts.append((first, end))
    return [(low, high) for low, high in parts if low < high]


def absent(source: Source, start: int, end: int, package: bool) -> bool:
    """Whether a `cfg` predicate fails under Verus. Cargo Verus turns on a package's `verus` feature, an area does not."""
    text = source.render(start, end)
    if package:
        text = re.sub(r'feature\s*=\s*"verus"', "verus_keep_ghost", text)
    predicate = Source(source.file, text)
    return predicate.configuration(0, len(predicate.words), True) is False


def contract(source: Source, function: Function, package: bool = False) -> Contract | None:
    """The contract written on a function, in its attributes or in its header."""
    regions = []
    trusted = False
    at = function.first
    while source.word(at) == "#" and at + 1 in source.pairs:
        close = source.pairs[at + 1]
        words = source.words[at + 1:close]
        if words[1:3] == ["cfg_attr", "("]:
            comma = next((index for index in source.top(at + 4, source.pairs[at + 3]) if source.words[index] == ","), None)
            if comma is not None and absent(source, at + 4, comma, package):
                at = close + 1
                continue
        trusted = trusted or bool(UNCHECKED.intersection(words))
        for index in range(at + 1, close):
            if source.words[index] == "verus_spec" and source.word(index + 1) == "(":
                regions.append((index + 2, source.pairs[index + 1]))
        at = close + 1
    result = None
    if function.macro:
        name = next(index for index in range(at, function.opening) if source.words[index] == "fn")
        parameters = next(index for index in source.top(name + 2, function.opening) if source.words[index] == "(")
        after = source.pairs[parameters] + 1
        if source.word(after) == "->" and source.word(after + 1) == "(" and source.word(after + 3) == ":":
            result = source.word(after + 2)
        regions.append((after, function.opening))
    elif not regions:
        return None
    clauses: dict[str, list[tuple[int, int]]] = {}
    for start, end in regions:
        marks = [index for index in source.top(start, end) if source.words[index] in CLAUSES]
        arrow = next((index for index in source.top(start, marks[0] if marks else end)
                      if source.words[index] == "=>"), None)
        if arrow is not None:
            result = source.words[start]
        for mark, stop in zip(marks, [*marks[1:], end]):
            clauses.setdefault(source.words[mark], []).extend(split(source, mark + 1, stop))
    return Contract(result, clauses, trusted) if clauses else None


def decides(source: Source, promise: tuple[int, int], result: str | None) -> bool:
    """Whether a postcondition says what the result is, not only what it implies."""
    start, end = promise
    top = [source.words[index] for index in source.top(start, end)]
    if result is None or "==>" in top or "||" in top or "implies" in top:
        return False
    text = source.render(start, end)
    name, same = re.escape(result), r"(?:==|=~=|=~~=|<==>)"
    place = rf"{name}(?:@|\.view\(\))?(?: as (?:int|nat))?"
    return bool(re.match(rf"\(?{place}\)?\s*{same}\s*", text) or re.search(rf"{same}\s*{place}$", text))


def requiring(texts: Iterable[str]) -> set[str]:
    """The name of every function with a precondition, in either form of a contract."""
    found = set()
    for text in texts:
        for match in re.finditer(r"\brequires\b", text):
            spec, fn = text.rfind("verus_spec", 0, match.start()), text.rfind("fn ", 0, match.start())
            named = re.compile(r"\bfn\s+(?:r#)?(\w+)").search(text, match.start() if spec > fn else max(fn, 0))
            if named:
                found.add(named[1])
    return found


# ---- Finding the decisions -------------------------------------------------------------------------


def words_of(text: str, limit: int = 5) -> str:
    """A name for a piece of code."""
    words = [word.strip("_").lower() for word in re.findall(r"[A-Za-z_]\w*|\d+", text)]
    words = [word for word in words if word and word not in ("self", "crate", "super", "as", "ref", "mut", "false")]
    return "_".join(words[:limit])


def shown(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= 100 else f"{text[:97]}..."


class Body:
    """The decisions of one function."""

    def __init__(self, source: Source, function: Function, terms: Contract, partial: set[str]):
        self.source, self.function, self.terms, self.partial = source, function, terms, partial
        self.name = function.key.rpartition("::")[2]
        self.first, self.last = function.opening + 1, function.closing
        self.ghost = source.ghost(function)
        self.live = [index for index in range(self.first, self.last) if index not in self.ghost]

    def text(self, start: int, end: int) -> str:
        return self.source.render(start, end)

    def span(self, start: int, end: int) -> tuple[int, int]:
        tokens = self.source.tokens
        return tokens[start].start, tokens[end - 1].end

    @cached_property
    def conditions(self) -> list[tuple[int, int, int]]:
        """Each `if` as (first token of its condition, its block's braces)."""
        found = []
        for index in self.live:
            if self.source.words[index] == "if":
                opening = next((at for at in self.source.top(index + 1, self.last)
                                if self.source.words[at] in ("{", "=>")), None)
                if opening is not None and self.source.words[opening] == "{":
                    found.append((index + 1, opening, self.source.pairs[opening]))
        return found

    def guarded(self, index: int) -> tuple[int, int] | None:
        """The block of the condition that holds a token."""
        return next(((opening, closing) for start, opening, closing in self.conditions
                     if start <= index < opening), None)

    def refuses(self, block: tuple[int, int]) -> bool:
        words = self.source.words[slice(*block)]
        return "return" in words or "Err" in words

    def operand(self, index: int, step: int) -> tuple[int, int, str]:
        """One operand of the `&&` at `index`: its tokens and the word that ends it."""
        words, pairs = self.source.words, self.source.pairs
        at = index + step
        while self.first <= at < self.last:
            word = words[at]
            if word in STOPS or step > 0 and word in OPENING.values() or step < 0 and word in OPENING:
                break
            if at in pairs and (word in OPENING) == (step > 0):
                at = pairs[at]
            at += step
        low, high = (index + 1, at) if step > 0 else (at + 1, index)
        return low, high, self.source.word(at) if self.first <= at < self.last else ""

    def conjuncts(self) -> Iterator[Edit]:
        words = self.source.words
        for index in self.live:
            if words[index] != "&&" or not self.source.operand_before(index):
                continue
            block = self.guarded(index)
            for step in (-1, 1):
                low, high, stop = self.operand(index, step)
                if step < 0 and stop == "&&" or stop == "|" or low >= high or "let" in words[low:high]:
                    continue
                if step < 0 and words[index + 1] in ("match", "if", "unsafe", "loop"):
                    continue  # What is left would begin a statement.
                if step < 0 and stop == "=":
                    # `if let P = e && c`: the operand is the scrutinee, not a condition.
                    at = low
                    while at > self.first and words[at] not in ("let", ";", "{", "}"):
                        at -= 1
                    if words[at] == "let" and words[at - 1] in ("if", "while", "&&"):
                        continue
                dropped = self.text(low, high)
                tokens = self.source.tokens
                start, end = (tokens[index - 1].end, tokens[high - 1].end) if step > 0 else (
                    tokens[low].start, tokens[index + 1].start)
                yield Edit("conjunct", start, end, "", f"without_{words_of(dropped)}",
                           f"`{self.name}` no longer asks for `{shown(dropped)}`.", 1, block, site=self.span(low, high))

    @cached_property
    def tail(self) -> tuple[int, int] | None:
        """The expression that a body ends with, without the statements and the ghost code before it."""
        words, pairs = self.source.words, self.source.pairs
        # `matches!(..)` is masked with every other macro, but it is an answer.
        answers = {at for index in range(self.first, self.last - 2)
                   if words[index] in ("matches", "vec") and words[index + 1] == "!" and index + 2 in pairs
                   for at in range(index, pairs[index + 2] + 1)}
        ghost = self.ghost - answers
        start = self.first
        for index in self.source.top(self.first, self.last):
            after = pairs[index] + 1 if words[index] == "{" and index in pairs else None
            if words[index] == ";" or index in ghost:
                start = (after or index + 1) if words[index] != "(" else pairs[index] + 1
            elif after is not None and after < self.last and words[after] not in CONTINUES:
                start = after
        while start < self.last and (start in ghost or words[start] == ";"):
            start += 1
        return (start, self.last) if start < self.last else None

    def stands_on_lines(self) -> bool:
        """Whether the contract and the signature begin lines in the forms that a line-based runner reads."""
        source = self.source
        lines = source.text.splitlines()
        for at in range(self.function.first, self.function.opening):
            if source.words[at] == "verus_spec" and source.word(at + 1) == "(" \
                    and not CONTRACT_LINE.match(lines[source.line(source.tokens[at].start) - 1]):
                return False
        name = next(at for at in range(self.function.first, self.function.opening)
                    if source.words[at] == "fn" and source.word(at + 1).removeprefix("r#") == self.name)
        return bool(SIGNATURE_LINE.match(lines[source.line(source.tokens[name].start) - 1]))

    def edits(self) -> Iterator[Edit]:
        source, name = self.source, self.name
        words = source.words
        yield from self.conjuncts()
        for operator, first, last, replacement in sorted(set(source.edits(self.function)),
                                                         key=lambda site: (site[1], site[2], site[0], site[3] != "true", site[3])):
            start, end = self.span(first, last) if first < last else (0, 0)
            before = self.text(first, last)
            block = self.guarded(first)
            around = shown(self.text(*self.context(first, last)))
            if operator == "guard":
                if replacement != "false" or words[first - 1] != "if" or block is None:
                    continue
                kind = "check" if self.refuses(block) else "branch"
                loose = any(words[at] == "||" for at in source.top(first, last))
                text = f"false && ({source.text[start:end]})" if loose else f"false && {source.text[start:end]}"
                defect = (f"`{name}` omits the check `{shown(before)}`." if kind == "check"
                          else f"`{name}` never takes the branch of `{shown(before)}`.")
                shapes = kind == "check" or self.tail is not None and first >= self.tail[0]
                yield Edit(kind, start, end, text, f"omits_{words_of(before)}", defect, -1, block,
                           () if shapes else ("the branch is a statement, and the contract can ignore it",))
            elif operator == "relation":
                bound = words[first] in ("<", "<=", ">", ">=")
                direction = 0 if not bound else 1 if "=" in replacement else -1
                doubts = ()
                if bound and self.selects(first, block):
                    doubts = ("both sides of the bound are the answers, so they can be equal there",)
                elif bound and self.told_apart(first):
                    doubts = ("an earlier comparison already tells the two sides apart",)
                elif bound and self.terms.clauses.get("requires"):
                    doubts = ("a precondition can exclude the bound itself",)
                yield Edit("bound" if bound else "inverted", start, end, replacement,
                           f"{'moves_the_bound_of' if bound else 'inverts'}_{words_of(around)}",
                           f"`{name}` compares `{around}` with `{replacement}` in place of `{words[first]}`.",
                           direction, block, doubts)
            elif operator == "negation":
                end = source.tokens[first + 1].start
                yield Edit("inverted", start, end, "", f"inverts_{words_of(around)}",
                           f"`{name}` takes `{around}` without its negation.", 0, block)
            elif operator == "boolean" and words[first] == "||":
                yield Edit("either", start, end, "&&", f"wants_both_of_{words_of(around)}",
                           f"`{name}` wants both sides of `{around}` where one suffices.", -1, block)
            elif operator == "literal" and before in ("true", "false"):
                answer = words[first - 1] in ("{", "=>", "return", "}", ";") or (
                    words[first - 1] == "(" and words[first - 2] in ("Ok", "Some"))
                case = self.case(first)
                yield Edit("verdict", start, end, replacement,
                           f"answers_{replacement}{'_for_' + words_of(case, 4) if case else ''}",
                           f"`{name}` answers `{replacement}` where it must answer `{before}`{case and f' for `{case}`'}.",
                           0, None,
                           () if answer else ("the flag is an argument or a field, and the contract can ignore it",))
            elif operator == "literal":
                if not any(source.word(at) in RELATIONS and not self.shifts(at) for at in (first - 1, last)):
                    continue
                yield Edit("limit", start, end, replacement, f"moves_the_limit_{before}_of_{words_of(around)}",
                           f"`{name}` compares `{around}` with {replacement} in place of {before}.", 0, block,
                           ("both sides of the bound are the answers, so they can be equal there",)
                           if self.selects(first - 1 if words[first - 1] in RELATIONS else last, block) else ())
            elif operator == "arm":
                if {"return", "break", "continue"} & {token.text for token in lex(replacement)}:
                    continue  # With every arm leaving, the match has no value.
                case = self.case(first)
                # A block needs no comma before the next arm, and what replaces it can need one.
                comma = "" if source.word(last) in (",", "}") else ","
                yield Edit("arm", start, end, replacement + comma, f"confuses_{words_of(case, 4) or words_of(before)}",
                           f"`{name}` answers `{shown(replacement)}` where it must answer `{shown(before)}`"
                           f"{case and f' for `{case}`'}.")
            elif operator == "option":
                yield Edit("option", start, end, "None", f"forgets_{words_of(before)}",
                           f"`{name}` answers `None` in place of `{shown(before)}`.", 0, None,
                           () if words[first - 1] in ("{", "=>", "return", "}", ";")
                           else ("the option is an argument or a field, and the contract can ignore it",))
            elif operator == "method":
                swap = "inverted" if replacement.startswith("is_") else "arithmetic"
                yield Edit(swap, start, end, replacement, f"asks_{replacement}_for_{before}",
                           f"`{name}` calls `{replacement}` in place of `{before}` in `{around}`.", 0, block)
            elif operator == "arithmetic":
                yield Edit("arithmetic", start, end, replacement, f"miscounts_{words_of(around)}",
                           f"`{name}` computes `{around}` with `{replacement}` in place of `{before}`.", 0, block)
            elif operator == "statement":
                yield Edit("update", start, end, "" if source.word(last) == ";" else "()",
                           f"omits_{words_of(before)}", f"`{name}` omits `{shown(before)}`.")
            elif operator == "erase" and self.tail and replacement:
                if self.function.result[0] == "&" and (self.function.result[1] != "[" or ";" in self.function.result):
                    continue  # A reference to one value, or to an array of a length, has no such constant.
                start, end = self.span(*self.tail)
                yield Edit("constant", start, end, replacement, f"always_{'_'.join(re.findall(r'[a-z0-9]+', replacement.lower())) or 'empty'}",
                           f"`{name}` always ends with the answer `{replacement}`.")

    def context(self, first: int, last: int) -> tuple[int, int]:
        """The comparison or the operand around an edit, to name it."""
        words, pairs = self.source.words, self.source.pairs
        low, high = first, last
        while low > self.first and words[low - 1] not in STOPS and words[low - 1] not in OPENING:
            low = pairs.get(low - 1, low - 1)
        while high < self.last and words[high] not in STOPS and words[high] not in OPENING.values():
            high = pairs.get(high, high) + 1
        return low, high

    def selects(self, index: int, block: tuple[int, int] | None) -> bool:
        """`if a < b { a } else { b }`: the two branches agree at the bound."""
        words, pairs = self.source.words, self.source.pairs
        low, high = self.context(index, index + 1)
        sides = {self.plain(low, index), self.plain(index + 1, high)}
        for opening in self.live:
            # `match .. { Some(c) if c < b => c, _ => b }`
            if words[opening] == "{" and opening < index < pairs[opening] and any(
                    words[at] == "=>" for at in self.source.top(opening + 1, pairs[opening])):
                arms = self.source.arms(opening)
                own = next((at for at, (_, guard, arrow, _) in enumerate(arms) if guard < index < arrow), None)
                if own is not None:
                    answers = [self.plain(arrow + 1, end) for _, _, arrow, end in arms]
                    return answers[own] in sides and bool(sides & set(answers[own + 1:]))
        if block is None:
            return False
        answers = {self.plain(block[0] + 1, block[1])}
        after = block[1] + 1
        if self.source.word(after) == "else" and self.source.word(after + 1) == "{":
            other = after + 2, self.source.pairs[after + 1]
            answers.add(self.plain(*other))
            # Two bare names can be the two sides under other names.
            if all(re.fullmatch(r"[a-z_][\w.]*", self.text(*branch)) for branch in ((block[0] + 1, block[1]), other)) \
                    and not answers & {"true", "false"}:
                return True
            return answers <= sides
        return bool(sides & answers)

    def told_apart(self, index: int) -> bool:
        """Whether an earlier `==` or `!=` compares the operands of a bound."""
        def operands(at: int) -> set[str]:
            low, high = self.context(at, at + 1)
            return {self.plain(low, at), self.plain(at + 1, high)}

        return any(self.source.words[at] in ("==", "!=") and operands(at) == operands(index)
                   for at in self.live if at < index)

    @cached_property
    def implements(self) -> bool:
        """Whether the function is a trait's, whose own postconditions Verus checks as well."""
        words, pairs = self.source.words, self.source.pairs
        for opening in range(self.function.first - 1, -1, -1):
            if words[opening] == "{" and pairs.get(opening, 0) > self.function.closing:
                at = opening
                while at > 0 and words[at - 1] not in (";", "}", "{"):
                    at -= 1
                header = words[at:opening]
                return "impl" in header and any(
                    word == "for" and after != "<" for word, after in zip(header, [*header[1:], ""]))
        return False

    @cached_property
    def origins(self) -> dict[str, str]:
        """The value that each name bound by `Some(x)` or `Ok(x)` comes from."""
        words, pairs, found = self.source.words, self.source.pairs, {}
        for index in self.live:
            if words[index] in ("Some", "Ok") and words[index + 1] == "(" and pairs.get(index + 1) == index + 3:
                match = next((at for at in range(index, self.first - 1, -1) if words[at] == "match"
                              and any(low < index < pairs[low] for low in self.source.top(at + 1, self.last)
                                      if words[low] == "{")), None)
                if match is not None:
                    opening = next(at for at in self.source.top(match + 1, self.last) if words[at] == "{")
                    found[words[index + 2]] = self.text(match + 1, opening)
        return found

    def plain(self, start: int, end: int) -> str:
        """An operand without casts, references and parentheses, traced to where its name comes from."""
        words = self.source.words
        kept = [words[at] for at in range(start, end)
                if words[at] not in ("(", ")", "*", "&", "as", "Some", "Ok") and words[at - 1] != "as"
                and not (words[at] == "." and words[at + 1].isdigit() or words[at].isdigit() and words[at - 1] == ".")]
        if len(kept) == 1:
            return self.origins.get(kept[0], kept[0])
        return " ".join(kept)

    def shifts(self, index: int) -> bool:
        """Whether a token is half of `<<` or `>>`, which the lexer leaves apart."""
        words, tokens = self.source.words, self.source.tokens
        return words[index] in ("<", ">") and any(
            words[near] == words[index] and tokens[min(near, index)].end == tokens[max(near, index)].start
            for near in (index - 1, index + 1)) and any(self.source.operand_before(at) for at in (index - 1, index))

    def case(self, index: int) -> str:
        """The pattern of the match arm whose answer begins at `index`, to name the edit."""
        words, pairs = self.source.words, self.source.pairs
        if words[index - 1] == "{":
            index -= 1
        if words[index - 1] != "=>":
            return ""
        at = index - 1
        while at > self.first and words[at - 1] not in (",", "{", "}", ";"):
            at = pairs.get(at - 1, at - 1) if words[at - 1] in (")", "]") else at - 1
        return shown(self.text(at, index - 1))

    # What else can fail.

    def calls(self, start: int) -> set[str]:
        words = self.source.words
        return {words[at] for at in self.live if at >= start and words[at + 1] == "("
                and not (words[at - 1] == "." and words[at] in ("len", "is_empty"))
                and self.source.tokens[at].kind == "word" and words[at] not in KEYWORDS}

    def doubts(self, edit: Edit, invariants: bool, counted: bool) -> list[str]:
        """Each reason for which the runner can see something else than one refused postcondition."""
        source, words, tokens = self.source, self.source.words, self.source.tokens
        found = list(edit.doubts)
        if not any(decides(source, promise, self.terms.result) for promise in self.terms.promises):
            found.append("no postcondition says what the result is")
        if any(words[at] in ("while", "for", "loop") for at in self.live):
            found.append("a loop can fail its invariant first")
        after = next((at for at in range(self.first, self.last) if tokens[at].end > edit.start), self.last)
        # Whatever the edit removes no longer runs.
        rest = [at for at in self.live if at >= after and (edit.kind != "constant")]
        if any(at in self.ghost for at in range(after, self.last)
               if words[at] in ("assert", "proof", "proof_decl", "assume", "calc") ) and edit.kind != "constant":
            found.append("a later proof step can fail first")
        # A `-` before a name can overflow too, and a shift can leave its width.
        if any(words[at] in ARITHMETIC and (source.operand_before(at) or words[at] == "-"
                                            and tokens[at + 1].kind != "number") or self.shifts(at) for at in rest):
            found.append("later arithmetic can overflow first")
        if any(words[at] == "[" and source.operand_before(at) for at in rest):
            found.append("a later index can leave its bounds first")
        if called := sorted((self.calls(after) if rest else set()) & self.partial):
            found.append(f"a later call has a precondition: {', '.join(called[:4])}")
        if any(words[at] in ("|", "||") and not source.operand_before(at) for at in rest):
            found.append("a closure can own the failure")
        signature = self.source.words[self.function.first:self.function.opening]
        lends = any(pair == ("&", "mut") for pair in zip(signature, signature[1:]))
        if invariants and (lends or self.function.result not in (("bool",), *((size,) for size in INTEGERS))):
            found.append("the file declares a type invariant that can fail as well")
        if edit.kind in ("arithmetic", "update"):
            found.append(f"nothing here shows how the contract sees this {edit.kind}")
        if counted:
            exits = self.exits(edit, after)
            if len(self.terms.promises) != 1:
                found.append(f"the runner counts diagnostics, and {len(self.terms.promises)} postconditions can fail")
            elif exits != 1:
                found.append(f"the runner counts diagnostics, and {exits} exits can fail")
        return list(dict.fromkeys(found))

    def exits(self, edit: Edit, after: int) -> int:
        """How many exits of the function the edit can make wrong."""
        words = self.source.words

        def leaving(start: int, end: int) -> int:
            return sum(words[at] == "return" or words[at] == "?" and words[at - 1] != ":" for at in self.live
                       if start <= at < end)

        everywhere = leaving(after, self.last) + 1
        if edit.kind == "constant" or edit.block is None or not leaving(*edit.block):
            return everywhere
        within = leaving(*edit.block)
        if edit.direction > 0:
            return within
        return everywhere - within if edit.direction < 0 else everywhere


# ---- What the repository registers -----------------------------------------------------------------


@dataclass
class Unit:
    """One crate that the runner verifies, and the registry that holds its controls."""
    registry: str
    name: str
    files: dict[str, set[str]]
    flags: list[str]
    controls: dict[str, dict]
    minimum: int | None = None  # What a control's own minimum is, where the runner wants one.
    crate: str | None = None
    generated: bool = False  # Whether `mutants` already covers the unit.

    def verifies(self, file: str) -> bool:
        if file not in self.files:
            return False
        chosen = {self.flags[at + 1] for at, flag in enumerate(self.flags[:-1]) if flag == "--verify-module"}
        chosen |= {flag.partition("=")[2] for flag in self.flags if flag.startswith("--verify-module=")}
        return not chosen or bool(chosen & self.files[file])


class Mounts:
    """Which files a harness mounts, and as which modules."""

    def __init__(self, root: Path, overlays: dict[str, list[tuple[str, str]]] | None = None, package: bool = False):
        self.package = package
        self.root = root
        self.overlays = overlays or {}
        self.seen: dict[str, list[tuple[str | None, str]]] = {}

    def left_out(self, attributes: str) -> bool:
        """Whether the attributes of a module leave it out under Verus."""
        if "cfg(" not in attributes:
            return False
        source = Source("", attributes)
        return any(word == "cfg" and source.word(index + 1) == "(" and index + 1 in source.pairs
                   and absent(source, index + 2, source.pairs[index + 1], self.package)
                   for index, word in enumerate(source.words))

    def children(self, file: str) -> list[tuple[str | None, str]]:
        if file in self.seen:
            return self.seen[file]
        found: list[tuple[str | None, str]] = []
        path = self.root / file
        text = path.read_text(encoding="utf-8") if path.is_file() and file.endswith(".rs") else ""
        folder = posixpath.dirname(file)
        above = ""  # The attributes and comments since the last item.
        for line in text.splitlines():
            if match := INCLUDED.match(line):
                found.append((None, posixpath.normpath(posixpath.join(folder, match[1]))))
            if (match := MODULE.match(line)) and not self.left_out(above):
                explicit = NAMED_FILE.search(above)
                own = posixpath.basename(file) in ("mod.rs", "lib.rs", "main.rs", "proof.rs")
                options = [posixpath.join(folder, explicit[1])] if explicit else [
                    posixpath.join(base, tail) for base in (folder if own else file[:-3], folder)
                    for tail in (f"{match[1]}.rs", f"{match[1]}/mod.rs")]
                if target := next((posixpath.normpath(option) for option in options
                                   if (self.root / option).is_file()), None):
                    found.append((match[1], target))
            stripped = line.lstrip()
            above = above + line if stripped.startswith("#[") else above if stripped.startswith("//") else ""
        self.seen[file] = found
        return found

    def files(self, harness: Iterable[str], overlays: dict[str, list[tuple[str, str]]] | None = None) -> dict[str, set[str]]:
        mounted: dict[str, set[str]] = defaultdict(set)
        pending = [(file, "") for file in harness]
        while pending:
            file, module = pending.pop()
            if module in mounted[file] or module.count("::") > 8:
                continue
            mounted[file].add(module)
            for name, target in [*self.children(file), *self.overlays.get(file, ()), *(overlays or {}).get(file, ())]:
                pending.append((target, "::".join(filter(None, (module, name)))))
        return mounted


class Repository:
    """The three layouts of areas and controls."""

    def __init__(self, root: Path):
        self.root = root
        self.in_place = root / "verification/verus/in_place_controls.json"
        self.counted = False  # Whether the runner compares how often a diagnostic occurs.
        self.named_once = False  # Whether an expected function must have the only `fn` of its name.
        self.named_by_line = not self.in_place.is_file()
        self.qualified = False  # Whether `Type::name` names an expected function.
        if self.in_place.is_file():
            self.qualified = True
            self.units = [*self.kernel_units(), *self.crates()]
        else:
            folder = root / "verification/verus"
            self.counted = self.named_once = (folder / "run.py").is_file()
            self.units = list(self.areas(folder))

    def relative(self, path: Path) -> str:
        return path.relative_to(self.root).as_posix()

    def areas(self, folder: Path) -> Iterator[Unit]:
        """An RTDB or Logkeeper area: one crate whose controls stand in its manifest."""
        mounts = Mounts(self.root)
        for manifest in sorted(folder.glob("*/area.json")):
            config = json.loads(manifest.read_text(encoding="utf-8"))
            harness = [self.relative(manifest.with_name("proof.rs"))]
            minimum = max(1, config["min_verified_functions"] - 1) if "min_verified_functions" in config else None
            yield Unit(self.relative(manifest), manifest.parent.name, mounts.files(harness), config.get("flags", []),
                       config.get("controls", {}), minimum, generated="mutants" in config)

    def kernel_units(self) -> Iterator[Unit]:
        """A Bijection area: units in `area.json`, controls in `controls.json`."""
        support = self.root / "verification/verus/support_modules.json"
        shared = {parent: [(child["name"], child["source"]) for child in children]
                  for parent, children in json.loads(support.read_text(encoding="utf-8")).items()
                  if isinstance(children, list)}
        mounts = Mounts(self.root, shared)
        for manifest in sorted((self.root / "verification/verus").glob("*/area.json")):
            config = json.loads(manifest.read_text(encoding="utf-8"))
            path = manifest.with_name("controls.json")
            controls = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
            for name, unit in config.get("units", {manifest.parent.name: config}).items():
                harness = unit.get("harness", self.relative(manifest.with_name("proof.rs")))
                overlays = defaultdict(list)
                for module in unit.get("model_modules", []):
                    parent = posixpath.normpath(posixpath.join(posixpath.dirname(harness), module["parent"])) \
                        if module.get("parent") else harness
                    overlays[parent].append((module["name"], module["source"]))
                yield Unit(self.relative(path), name, mounts.files([harness], overlays), unit.get("flags", []),
                           {key: control for key, control in controls.items()
                            if isinstance(control, dict) and control.get("unit", manifest.parent.name) == name},
                           generated="mutants" in unit)

    def crates(self) -> Iterator[Unit]:
        """A Cargo package that Bijection verifies in place.

        The census counts a package's contracts as verified from its first control on, so a person registers that one.
        """
        mounts = Mounts(self.root, package=True)
        registry = json.loads(self.in_place.read_text(encoding="utf-8"))["crates"]
        for manifest in sorted((self.root / "crates").glob("**/Cargo.toml")):
            package = tomllib.loads(manifest.read_text(encoding="utf-8"))
            if package.get("package", {}).get("metadata", {}).get("verus", {}).get("verify") is not True:
                continue
            crate = self.relative(manifest.parent)
            if crate not in registry:
                continue
            files = mounts.files([f"{crate}/src/lib.rs"])
            controls = {
                name: {"mutate": [control], "expect": [{"file": control["file"], "function": control["declaration"],
                                                        "category": POSTCONDITION}]}
                for name, control in registry.get(crate, {}).items()}
            library = package.get("lib", {}).get("name", package["package"]["name"]).replace("-", "_")
            yield Unit(self.relative(self.in_place), library, files, [], controls, crate=crate)

    def unit_of(self, file: str) -> Unit | None:
        """The unit to control a file in: where it has controls, else the one that mounts the least."""
        found = [unit for unit in self.units if unit.verifies(file)]
        return min(found, key=lambda unit: (
            not any(edit["file"] == file for control in unit.controls.values() for edit in control.get("mutate", ())),
            unit.crate is not None, len(unit.files), unit.name), default=None)


def changed(edit: dict[str, str], text: str) -> tuple[int, int] | None:
    """The characters that a registered control changes, or None when its text has moved."""
    find, replace = edit["find"], edit["replace"]
    at = text.find(find)
    if at < 0 or not find:
        return None
    first = 0
    while first < min(len(find), len(replace)) and find[first] == replace[first]:
        first += 1
    last = 0
    while last < min(len(find), len(replace)) - first and find[-1 - last] == replace[-1 - last]:
        last += 1
    return at + first, max(at + first + 1, at + len(find) - last)


def occurrences(text: str, find: str) -> int:
    """How often a text occurs, overlaps included, as the strictest runner counts it."""
    count, at = 0, text.find(find)
    while at >= 0:
        count, at = count + 1, text.find(find, at + 1)
    return count


def anchor(source: Source, function: Function, edit: Edit) -> tuple[str, str] | None:
    """The fewest whole lines around an edit that occur once in the file, and their replacement."""
    text = source.text
    lines = [0, *(match.end() for match in re.finditer("\n", text)), len(text) + 1]
    low, high = source.line(edit.start) - 1, source.line(edit.end)
    floor, ceiling = function.first_line - 1, function.last_line
    for size in range(LINE_LIMIT):
        for above in range(size + 1):
            first, last = low - above, high + size - above
            if first < floor or last > ceiling or last - first > max(LINE_LIMIT, high - low):
                continue
            start, end = lines[first], lines[last] - 1
            while start < edit.start and text[start].isspace():
                start += 1
            while end > edit.end and text[end - 1].isspace():
                end -= 1
            find = text[start:end]
            if occurrences(text, find) == 1:
                return find, text[start:edit.start] + edit.text + text[edit.end:end]
    return None


def sound(source: Source, function: Function, find: str, replace: str) -> bool:
    """Whether the edit changes tokens of this body alone and leaves every delimiter paired."""
    first, last = source.tokens[function.first].start, source.tokens[function.closing].end
    at = source.text.find(find)
    # The find text can begin above the attributes or end below the body, in lines that it repeats.
    low, high = min(first, at), max(last, at + len(find))
    old = Source(source.file, source.text[low:high])
    new = Source(source.file, source.text[low:at] + replace + source.text[at + len(find):high])
    brackets = {*OPENING, *OPENING.values()}
    if old.words == new.words or len(new.pairs) != sum(
            token.text in brackets for token in new.tokens if token.kind == "symbol"):
        return False
    header = sum(token.start + low <= source.tokens[function.opening].start for token in old.tokens)
    tail = sum(token.start + low >= source.tokens[function.closing].start for token in old.tokens)
    return old.words[:header] == new.words[:header] and old.words[-tail:] == new.words[-tail:]


class Synthesizer:
    def __init__(self, root: Path, per_function: int = 1):
        self.root = root
        self.repository = Repository(root)
        self.per_function = per_function
        self.counts: Counter[str] = Counter()
        self._spans: dict[str, list[tuple[dict, list[tuple[int, int]]]]] = {}
        self.bare: list[dict] = []  # Functions with a contract, no control and no edit to offer.

    @cached_property
    def partial(self) -> set[str]:
        listed = subprocess.run(["git", "grep", "-lwz", "requires", "--", "*.rs"], cwd=self.root,
                                capture_output=True, text=True, check=False).stdout
        paths = [self.root / name for name in listed.split("\0") if name]
        return PARTIAL | requiring(path.read_text(encoding="utf-8") for path in paths if path.is_file())

    @cached_property
    def controls_of(self) -> dict[str, list[dict]]:
        """Every registered control by the files that it edits or that must refuse it."""
        found: dict[str, list[dict]] = defaultdict(list)
        for unit in self.repository.units:
            for control in unit.controls.values():
                for file in {site["file"] for key in ("mutate", "expect") for site in control.get(key, ())
                             if "file" in site}:
                    found[file].append(control)
        return found

    def files(self) -> list[str]:
        return sorted({file for unit in self.repository.units for file in unit.files
                       if file.endswith(".rs") and not file.startswith("verification/") and (self.root / file).is_file()})

    def since(self, revision: str, file: str) -> set[tuple[str, ...]]:
        shown = subprocess.run(["git", "show", f"{revision}:{file}"], cwd=self.root, capture_output=True,
                               text=True, check=False)
        old = Source(file, shown.stdout if shown.returncode == 0 else "")
        return {tuple(old.words[item.first:item.closing]) for item in old.functions()}

    def spans_of(self, source: Source) -> list[tuple[dict, list[tuple[int, int]]]]:
        """Each control that names a file, with what it changes there."""
        if source.file not in self._spans:
            self._spans[source.file] = [
                (control, [span for edit in control.get("mutate", ()) if edit["file"] == source.file
                           if (span := changed(edit, source.text))])
                for control in self.controls_of.get(source.file, ())]
        return self._spans[source.file]

    def covered(self, source: Source, function: Function, twins: int) -> tuple[bool, list[tuple[int, int]]]:
        """Whether a registered control must fail at this function, and what the controls change in it."""
        name = function.key.rpartition("::")[2]
        low, high = source.tokens[function.first].start, source.tokens[function.closing].end
        spans, met = [], False
        for control, changes in self.spans_of(source):
            here = [span for span in changes if low <= span[0] < high]
            spans.extend(here)
            met = met or any(site.get("file") == source.file and (
                site["function"] == function.key or site["function"] == name and (twins == 1 or bool(here)))
                for site in control.get("expect", ()))
        return met, spans

    def file(self, file: str, missing_only: bool, revision: str | None = None) -> list[Candidate]:
        text = (self.root / file).read_text(encoding="utf-8")
        if "verus_spec" not in text and "verus!" not in text:
            return []
        unit = self.repository.unit_of(file)
        if unit is None:
            self.counts["files outside every unit"] += 1
            return []
        if unit.generated:
            self.counts["files under generated mutants"] += 1
            return []
        source = Source(file, text)
        functions = source.functions()
        twins = Counter(function.key.rpartition("::")[2] for function in functions)
        keys = Counter(function.key for function in functions)
        old = self.since(revision, file) if revision else set()
        found = []
        for function in functions:
            if revision and tuple(source.words[function.first:function.closing]) in old:
                continue
            terms = contract(source, function, unit.crate is not None)
            if terms is None or terms.trusted:
                continue
            self.counts["contracted"] += 1
            if not terms.promises:
                self.counts["without a postcondition"] += 1
                continue
            name = function.key.rpartition("::")[2]
            met, spans = self.covered(source, function, twins[name])
            self.counts["controlled" if met else "uncontrolled"] += 1
            if met and missing_only:
                continue
            made = self.function(source, function, terms, unit, spans, twins[name], keys[function.key])
            if not made and not met:
                self.bare.append({"file": file, "function": function.key})
            found.extend(made)
        return found

    def function(self, source: Source, function: Function, terms: Contract, unit: Unit,
                 spans: list[tuple[int, int]], twins: int, same: int) -> list[Candidate]:
        body = Body(source, function, terms, self.partial)
        name = body.name
        invariants = "type_invariant" in source.text
        expected = name if twins == 1 or not self.repository.qualified or unit.crate else function.key
        # A control that replaces the whole answer leaves each decision in it untried.
        whole = body.span(*body.tail) if body.tail else (0, len(source.text))
        tried = [(low, high) for low, high in spans if low > whole[0] or high < whole[1]]
        rated = []
        for edit in body.edits():
            if edit.overlaps(spans if edit.kind == "constant" else tried):
                continue
            doubts = body.doubts(edit, invariants, self.repository.counted)
            if self.repository.named_by_line and not body.stands_on_lines():
                doubts.append("the runner cannot tell the function from the form of its first lines")
            if self.repository.named_by_line and body.implements:
                doubts.append("the trait can have postconditions of its own")
            if self.repository.named_once and sum(
                    word == "fn" and after == name for word, after in zip(source.words, source.words[1:])) > 1 or same > 1:
                doubts.append("another function of the file has this name")
            rated.append((bool(doubts), KINDS.index(edit.kind), edit.start, edit, doubts))
        chosen: list[Candidate] = []
        used: list[tuple[int, int]] = []
        for _, _, _, edit, doubts in sorted(rated, key=lambda item: item[:3]):
            if len(chosen) == self.per_function:
                break
            if edit.overlaps(used) or edit.kind == "constant" and chosen:
                continue
            texts = anchor(source, function, edit)
            if texts is None or not sound(source, function, *texts):
                continue
            if edit.kind != "constant":
                used.append(edit.site or (edit.start, max(edit.end, edit.start + 1)))
            chosen.append(self.candidate(source, function, expected, unit, edit, texts, doubts))
        return chosen

    def candidate(self, source: Source, function: Function, expected: str, unit: Unit, edit: Edit,
                  texts: tuple[str, str], doubts: list[str]) -> Candidate:
        find, replace = texts
        mutation = {"file": source.file, "find": find, "replace": replace}
        slug = words_of(f"{function.key.replace('::', '_')}_{edit.slug}", 99)[:SLUG_LIMIT].rstrip("_")
        if unit.crate:
            module = source.file.removeprefix(f"{unit.crate}/src/").removesuffix(".rs").removesuffix("/mod")
            path = "" if module in ("lib", "main") else module.replace("/", "::")
            slug = f"{path.replace('::', '_') or 'lib'}__{slug}"
            control = {"item": "::".join(filter(None, (unit.name, path, function.key))), "file": source.file,
                       "declaration": function.key.rpartition("::")[2], "find": find, "replace": replace}
        else:
            control = {"defect": edit.defect, "mutate": [mutation],
                       "expect": [{"file": source.file, "function": expected, "category": POSTCONDITION}]}
            if self.repository.qualified:
                slug = f"{unit.name}__{slug}"
                control = {"unit": unit.name, **control}
            if unit.minimum is not None:
                control["min_verified_functions"] = unit.minimum
        # Logkeeper names its controls with hyphens, and a file name carries them.
        if self.repository.counted:
            slug = slug.replace("_", "-")
        return Candidate(source.file, function.key, unit.registry, unit.name, slug, edit.kind, control, doubts,
                         source.line(edit.start), unit.crate)


    def named(self, candidates: list[Candidate]) -> list[Candidate]:
        """Give each candidate a name that its registry does not hold."""
        taken: dict[tuple[str, str | None], set[str]] = defaultdict(set)
        for unit in self.repository.units:
            taken[unit.registry, unit.crate].update(unit.controls)
        for candidate in candidates:
            names, slug, number = taken[candidate.registry, candidate.crate], candidate.name, 2
            while candidate.name in names:
                candidate.name, number = f"{slug}{'-' if self.repository.counted else '_'}{number}", number + 1
            names.add(candidate.name)
        return candidates

    def run(self, files: list[str], missing_only: bool, revision: str | None, jobs: int) -> list[Candidate]:
        """Read many files at once. A forked worker shares the registries that this process read."""
        if jobs == 1 or len(files) < 2 * jobs:
            return self.named([candidate for file in files for candidate in self.file(file, missing_only, revision)])
        self.partial, self.controls_of  # Computed once, before the fork.
        with multiprocessing.get_context("fork").Pool(jobs, _share, (self,)) as pool:
            answers = pool.map(_read, [(file, missing_only, revision) for file in files], chunksize=4)
        for _, counts, bare in answers:
            self.counts.update(counts)
            self.bare.extend(bare)
        return self.named([candidate for found, _, _ in answers for candidate in found])


_maker: Synthesizer | None = None


def _share(maker: Synthesizer) -> None:
    global _maker
    _maker = maker


def _read(task: tuple[str, bool, str | None]) -> tuple[list[Candidate], Counter[str], list[dict]]:
    _maker.counts, _maker.bare = Counter(), []
    return _maker.file(*task), _maker.counts, _maker.bare


# ---- Writing ---------------------------------------------------------------------------------------


def members(text: str, at: int) -> tuple[list[tuple[str, int, int, int]], int]:
    """The members of the JSON object at `at` as (key, key offset, value offset, end), and its closing brace."""
    decoder, found = json.JSONDecoder(), []

    def skip(place: int, also: str = "") -> int:
        while text[place].isspace() or text[place] in also:
            place += 1
        return place

    at = skip(at)
    if text[at] != "{":
        raise ValueError("not a JSON object")
    at = skip(at + 1)
    while text[at] != "}":
        key, end = decoder.raw_decode(text, at)
        value = skip(end, ":")
        _, stop = decoder.raw_decode(text, value)
        found.append((key, at, value, stop))
        at = skip(stop, ",")
    return found, at


def insert(text: str, path: tuple[str, ...], entries: dict[str, dict]) -> str:
    """Add members at the end of one object of a JSON document and leave every other byte alone."""
    at, indent = 0, 0
    for key in path:
        found, _ = members(text, at)
        value = next((value for name, _, value, _ in found if name == key), None)
        if value is None:
            if key != path[-1]:
                raise ValueError(f"no {key} in the registry")
            return insert(text, path[:-1], {key: entries})
        at, indent = value, indent + 2
    found, closing = members(text, at)
    body = json.dumps(entries, indent=2, ensure_ascii=False)[2:-2]
    pad = " " * indent
    body = "\n".join(f"{pad}{line}" for line in body.split("\n"))
    if found:
        end = found[-1][3]
        return f"{text[:end]},\n{body}{text[end:]}"
    return f"{text[:text.rfind('{', 0, closing) + 1]}\n{body}\n{pad}{text[closing:]}"


def register(root: Path, candidates: list[Candidate]) -> list[str]:
    grouped: dict[tuple[str, str | None], dict[str, dict]] = defaultdict(dict)
    for candidate in candidates:
        grouped[candidate.registry, candidate.crate][candidate.name] = candidate.control
    texts: dict[str, str] = {}
    for (registry, crate), entries in grouped.items():
        path = root / registry
        text = texts.get(registry) or (path.read_text(encoding="utf-8") if path.is_file() else "{}\n")
        place = ("crates", crate) if crate else ("controls",) if registry.endswith("area.json") else ()
        texts[registry] = insert(text, place, entries)
        json.loads(texts[registry])
    for registry, text in texts.items():
        (root / registry).write_text(text, encoding="utf-8")
    return sorted(texts)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", action="append", default=[], metavar="RS_PATH", help="a shipped Rust file (repeatable)")
    parser.add_argument("--unit", action="append", default=[], metavar="NAME", help="an area, a unit or a crate folder")
    parser.add_argument("--since", metavar="REV", help="only functions whose text or contract differs from this commit")
    parser.add_argument("--missing-only", action="store_true",
                        help="only functions at which no registered control must fail")
    parser.add_argument("--per-function", type=int, default=1, metavar="N", help="the most edits per function (default: 1)")
    parser.add_argument("--doubtful", action="store_true", help="with --apply, register edits with doubts too")
    parser.add_argument("--json", action="store_true", help="print every candidate as JSON")
    parser.add_argument("--jobs", type=int, default=max(1, min(6, (os.cpu_count() or 2) // 2)), metavar="N",
                        help="processes that read files")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--dry-run", action="store_true", help="print the candidates and write nothing (the default)")
    action.add_argument("--apply", action="store_true", help="register the candidates without a doubt")
    args = parser.parse_args()
    if args.doubtful and not args.apply:
        parser.error("--doubtful says what --apply registers")
    if args.per_function < 1 or args.jobs < 1:
        parser.error("--per-function and --jobs start at 1")
    maker = Synthesizer(ROOT, args.per_function)
    files = maker.files()
    if args.file:
        wanted = [Path(name).resolve().relative_to(ROOT).as_posix() if Path(name).is_absolute() or Path(name).is_file()
                  else posixpath.normpath(name) for name in args.file]
        if unknown := sorted({name for name in wanted if not (ROOT / name).is_file()}):
            parser.error(f"no such file: {', '.join(unknown)}")
        if loose := sorted(set(wanted) - set(files)):
            parser.error(f"no unit verifies {', '.join(loose)}")
        files = wanted
    if args.unit:
        chosen = [unit for unit in maker.repository.units
                  if {unit.name, unit.crate, unit.registry.split("/")[-2]} & set(args.unit)]
        if not chosen:
            parser.error(f"no unit named {', '.join(args.unit)}")
        files = [file for file in files if maker.repository.unit_of(file) in chosen]
    found = maker.run(files, args.missing_only, args.since, args.jobs)
    clear = [candidate for candidate in found if not candidate.doubts]
    written = register(ROOT, found if args.doubtful else clear) if args.apply else []
    if args.json:
        print(json.dumps({"counts": dict(maker.counts), "candidates": [candidate.report() for candidate in found],
                          "without_an_edit": maker.bare, "written": written}, indent=2, ensure_ascii=False))
        return 0
    for candidate in found:
        print(f"{candidate.file}:{candidate.line}  {candidate.unit}  {candidate.name}")
        if "defect" in candidate.control:
            print(f"    {candidate.control['defect']}")
        edit = candidate.control.get("mutate", [candidate.control])[0]
        for mark, text in (("-", edit["find"]), ("+", edit["replace"])):
            print("\n".join(f"    {mark} {line}" for line in text.split("\n")))
        for doubt in candidate.doubts:
            print(f"    doubt: {doubt}")
    print(", ".join(f"{count} {what}" for what, count in sorted(maker.counts.items())), file=sys.stderr)
    print(f"{len(found)} candidates, {len(clear)} without a doubt, {len(maker.bare)} functions without an edit"
          + (f"; wrote {len(written)} registries" if args.apply else ""), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
