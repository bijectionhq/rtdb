"""Generate negative controls from the token tree of shipped Rust functions.

A hand-written control names one text edit and the function that must refuse it.
This module derives the edits instead. It parses each shipped executable
function, applies a fixed set of operators to its body, and classifies the
verifier's answer to every mutant:

    killed        a proof obligation of the mutated function failed
    survived      the function still verifies, so its contract admits the defect
    stillborn     the mutant does not compile, so it tests nothing
    inconclusive  the solver gave up, or a failure has no location

A `probe` runs first. It places `assert(false)` at the entry of every function.
A function that accepts it is unreached: Verus does not check its body in this
unit, or its precondition is unsatisfiable. Either way no mutant of it could
ever be killed, so it is reported and never counted as covered.

What a kill does not show: a mutant is refused when Verus cannot prove it. That
is evidence that the contract constrains the mutated code, not a proof that the
mutant is wrong. Contracts are never mutated, so generated mutants do not
replace a control that weakens a contract and its body together to show that an
independent law still refuses the pair.

Ghost code is never mutated. A changed `assert` or loop invariant fails on its
own account and would report a kill that says nothing about the shipped code.

Every edit preserves the line count, so a diagnostic's line identifies the same
function in the original and in the mutated source. Verus checks a function
against the contracts of the others and never against their bodies, so one run
carries one mutant of each function.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
import posixpath
import re
import time


LEXEME = re.compile(
    r'''(?P<string>(?:[bc]?r(?P<hashes>\#*)".*?"(?P=hashes))|[bc]?"(?:\\.|[^"\\])*")
      | (?P<char>b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[^}]*\}|.)|[^\\'])')
      | (?P<lifetime>'[A-Za-z_]\w*)
      | (?P<word>(?:r\#)?[A-Za-z_]\w*)
      | (?P<number>[0-9]\w*(?:\.[0-9]\w*)?)
      | (?P<symbol><==>|==>|=~=|<<=|\.\.=|\.\.|::|->|=>|==|!=|<=|>=|&&|\|\||[-+*/%&|^]=|\S)''',
    re.VERBOSE | re.DOTALL,
)
OPENING = {"(": ")", "[": "]", "{": "}"}
HEADED = {"fn", "impl", "trait", "struct", "enum", "union", "mod"}
QUALIFIERS = {"async", "unsafe", "const", "extern", "default", "exec", "proof", "spec", "open",
              "closed", "broadcast", "axiom", "uninterp", "tracked", "ghost"}
CLAUSES = {"requires", "ensures", "returns", "invariant", "invariant_except_break", "decreases",
           "recommends", "opens_invariants", "no_unwind", "default_ensures"}
GHOST_CALLS = {"assert", "assume", "reveal", "reveal_with_fuel", "hide", "broadcast"}
KEYWORDS = {"as", "break", "const", "continue", "else", "fn", "for", "if", "impl", "in", "let",
            "loop", "match", "mut", "move", "ref", "return", "static", "struct", "enum", "type",
            "unsafe", "use", "where", "while", "dyn", "pub", "trait", "mod", "await"}
CONTINUES = {",", "&", "|", "=", "!", "<", ">", "+", "-", "*", "/", "%", ".", "?", "^", ")", "]",
             "&&", "||", "==", "!=", "<=", ">=", "==>", "<==>", "=~=", "=>", "..", "..=",
             "else", "{", *CLAUSES}
SWAPS = {
    "min": "max", "max": "min", "is_some": "is_none", "is_none": "is_some", "is_ok": "is_err",
    "is_err": "is_ok", "checked_add": "checked_sub", "checked_sub": "checked_add",
    "saturating_add": "saturating_sub", "saturating_sub": "saturating_add",
}
RELATIONS = {"<": "<=", "<=": "<", ">": ">=", ">=": ">", "==": "!=", "!=": "=="}
ARITHMETIC = {"+": "-", "-": "+", "+=": "-=", "-=": "+="}
INTEGERS = {f"{sign}{size}" for sign in "iu" for size in (8, 16, 32, 64, 128, "size")}
DECIMAL = re.compile(r"([0-9][0-9_]*)((?:[iu](?:8|16|32|64|128|size))?)")

# The proof obligations the pinned verifier can refuse, as it words them. A
# resource limit or an unsupported construct is not a refusal.
REFUTATIONS = {
    "assertion failed",
    "`bit_vector` assertion not satisfied",
    "postcondition not satisfied",
    "precondition not satisfied",
    "precondition not met: index in bounds for this access",
    "requires not satisfied",
    "loop invariant not satisfied",
    "invariant not satisfied before loop",
    "invariant not satisfied at end of loop body",
    "decreases not satisfied at end of loop",
    "decreases not satisfied at continue",
    "could not prove termination",
    "possible arithmetic underflow/overflow",
    "possible bit shift underflow/overflow",
    "possible division by zero",
    "may fail to meet its declared type invariant",
    "constructed value may fail to meet its declared type invariant",
    "value may fail to meet its declared type invariant after assignment",
    "unable to prove post-condition of closure",
    "unable to prove this pattern will successfully match",
    "Call to non-static function fails to satisfy `callee.requires(args)`",
}
IDENTIFIER_LIMIT = 120
HEADING = re.compile(r"^(error|warning|note|help)(?:\[\w+\])?: (.+)$")
PLACE = re.compile(r"^\s*(?:-->|:::) (.+?):(\d+):\d+\s*$")
GUTTER = re.compile(r"^\s*(\d+)\s*\|")


@dataclass(frozen=True)
class Token:
    kind: str
    text: str
    start: int
    end: int


def comment_end(source: str, at: int) -> int:
    if source.startswith("//", at):
        end = source.find("\n", at)
        return len(source) if end < 0 else end
    depth = 0
    while at < len(source):
        if source.startswith("/*", at):
            depth, at = depth + 1, at + 2
        elif source.startswith("*/", at):
            depth, at = depth - 1, at + 2
            if depth == 0:
                return at
        else:
            at += 1
    return at


def lex(source: str) -> list[Token]:
    tokens = []
    at = 0
    while at < len(source):
        if source[at].isspace():
            at += 1
        elif source.startswith(("//", "/*"), at):
            at = comment_end(source, at)
        else:
            match = LEXEME.match(source, at)
            tokens.append(Token(match.lastgroup if match.lastgroup != "hashes" else "string",
                                match[0], at, match.end()))
            at = match.end()
    return tokens


@dataclass(frozen=True)
class Function:
    file: str
    key: str
    first: int  # The first token of its attributes, and the first and last line it owns.
    first_line: int
    last_line: int
    opening: int  # The braces of its body.
    closing: int
    result: tuple[str, ...]
    macro: bool  # Written inside `verus! { .. }`.


@dataclass(frozen=True)
class Mutant:
    function: Function
    operator: str
    start: int
    end: int
    replacement: str
    identity: str

    @property
    def file(self) -> str:
        return self.function.file


class Source:
    """One Rust file as a token tree."""

    def __init__(self, file: str, text: str):
        self.file = file
        self.text = text
        self.tokens = lex(text)
        self.words = [token.text for token in self.tokens]
        self.pairs: dict[int, int] = {}
        stack: list[int] = []
        for index, token in enumerate(self.tokens):
            if token.text in OPENING:
                stack.append(index)
            elif token.kind == "symbol" and stack and token.text == OPENING[self.words[stack[-1]]]:
                opening = stack.pop()
                self.pairs[opening] = index
                self.pairs[index] = opening

    def word(self, index: int) -> str:
        return self.words[index] if 0 <= index < len(self.words) else ""

    def line(self, offset: int) -> int:
        return self.text.count("\n", 0, offset) + 1

    def top(self, start: int, end: int) -> Iterator[int]:
        """Token indexes at one delimiter level, stepping over each group."""
        while start < end:
            yield start
            start = (self.pairs.get(start, start) if self.words[start] in OPENING else start) + 1

    def render(self, start: int, end: int) -> str:
        """The tokens on one line, without comments. Adjacent tokens stay adjacent."""
        out = []
        for index in range(start, end):
            if out and self.tokens[index - 1].end != self.tokens[index].start:
                out.append(" ")
            out.append(self.words[index])
        return "".join(out)

    def body(self, start: int, end: int) -> int | None:
        """The brace that opens a body after its header or clauses. A brace whose
        group is followed by the rest of an expression belongs to a clause."""
        for index in self.top(start, end):
            if self.words[index] == ";":
                return None
            if self.words[index] == "{" and index in self.pairs:
                after = self.pairs[index] + 1
                if after >= end or self.words[after] not in CONTINUES:
                    return index
        return None

    # Configuration.

    def configuration(self, start: int, end: int, ghost: bool, features: frozenset[str] = frozenset()) -> bool | None:
        """Evaluate a `cfg` predicate for Verus (`ghost`) or for production, where
        an unnamed option is unknown."""
        name = self.word(start)
        if name in ("all", "any", "not") and self.word(start + 1) == "(":
            parts, first = [], start + 2
            close = self.pairs.get(start + 1, end)
            for index in self.top(start + 2, close):
                if self.words[index] == ",":
                    parts.append(self.configuration(first, index, ghost, features))
                    first = index + 1
            if first < close:
                parts.append(self.configuration(first, close, ghost, features))
            if name == "not":
                return None if parts[0] is None else not parts[0]
            decisive = name == "any"
            if decisive in parts:
                return decisive
            return None if None in parts else not decisive
        if name in ("verus_keep_ghost", "verus_keep_ghost_body"):
            return ghost
        if name == "test":
            return False
        if name == "feature" and self.word(start + 1) == "=" and features:
            feature = self.word(start + 2).strip('"')
            if ghost:
                return feature in features
            if feature == "verus":
                return False
        return False if ghost else None

    def shipped(self, opening: int, features: frozenset[str] = frozenset()) -> bool:
        """Whether the item under the attribute group at `opening` exists both in
        production and under Verus."""
        if self.word(opening + 1) != "cfg" or self.word(opening + 2) != "(":
            return self.word(opening + 1) != "test"
        close = self.pairs[opening + 2]
        return (self.configuration(opening + 3, close, True, features) is True
                and self.configuration(opening + 3, close, False, features) is not False)

    # Items.

    def item_end(self, start: int, end: int) -> int:
        """One past the statement, field, arm or item that starts at `start`. A comma in the head of an
        item, as in `impl<K, V>`, or in a type that ends at a semicolon does not end it."""
        while self.word(start) == "#" and start + 1 in self.pairs:
            start = self.pairs[start + 1] + 1
        head = start
        if self.word(head) == "pub":
            head = self.pairs.get(head + 1, head) + 1 if self.word(head + 1) == "(" else head + 1
        plain = self.word(head) in ("let", "use", "const", "static", "type")
        while self.word(head) in QUALIFIERS or (head > start and self.word(head - 1) == "extern"
                                                and self.word(head).endswith('"')):
            head += 1
        if self.word(head) in HEADED and self.tokens[min(head + 1, len(self.tokens) - 1)].text not in (":", ",", "="):
            opening = self.body(head, end)
            if opening is not None:
                return self.pairs[opening] + 1
            return next((index + 1 for index in self.top(head, end) if self.words[index] == ";"), end)
        semicolon = plain or self.word(start) == "return"
        for index in self.top(start, end):
            word = self.words[index]
            if word == ";" or word == "," and not plain:
                return index + 1
            if word == "{" and index in self.pairs and not semicolon:
                after = self.pairs[index] + 1
                if self.word(after) in (";", ","):
                    return after + 1
                # A braced proof is a statement even when the next expression starts with a unary operator.
                if self.word(index - 1) == "!" and self.word(index - 2) in ("proof", "proof_decl"):
                    return after
                if after >= end or self.words[after] not in CONTINUES:
                    return after
            if (word in ("(", "[") and self.word(index - 1) == "!" and self.tokens[index - 2].kind == "word"
                    and not semicolon and self.word(self.pairs.get(index, index) + 1) not in CONTINUES | {";"}):
                return self.pairs[index] + 1
        return end

    def functions(self, *, features: frozenset[str] = frozenset()) -> list[Function]:
        """Every shipped executable function with a body."""
        absent: set[int] = set()
        blocks: list[tuple[int, int]] = []
        impls: list[tuple[int, int, str]] = []
        found = []
        for index, word in enumerate(self.words):
            if word == "#" and self.word(index + 1) == "[" and index + 1 in self.pairs:
                if not self.shipped(index + 1, features):
                    absent.update(range(index, self.item_end(index, len(self.words))))
            elif word == "macro_rules" and self.word(index + 1) == "!":
                absent.update(range(index, self.pairs.get(index + 3, index) + 1))
            elif word == "verus" and self.word(index + 1) == "!" and index + 2 in self.pairs:
                blocks.append((index + 2, self.pairs[index + 2]))
            elif word == "impl" and self.word(index - 1) in ("", "}", ";", "{", "]", "unsafe", "default"):
                if implemented := self.implemented(index):
                    impls.append(implemented)
        for index, word in enumerate(self.words):
            if word != "fn" or index in absent or index + 1 >= len(self.tokens):
                continue
            if self.tokens[index + 1].kind != "word":
                continue
            start = index
            qualifiers = set()
            while start and (self.words[start - 1] in QUALIFIERS or self.tokens[start - 1].kind == "string"):
                start -= 1
                qualifiers.add(self.words[start])
            if qualifiers & {"spec", "proof", "axiom", "uninterp"}:
                continue
            if self.word(start - 1) == ")" and self.word(self.pairs.get(start - 1, 0) - 1) == "pub":
                start = self.pairs[start - 1] - 1
            elif self.word(start - 1) == "pub":
                start -= 1
            while self.word(start - 1) == "]" and self.word(self.pairs.get(start - 1, 0) - 1) == "#":
                start = self.pairs[start - 1] - 1
            parameters = next((at for at in self.top(index + 2, len(self.words)) if self.words[at] == "("), None)
            if parameters is None or parameters not in self.pairs:
                continue
            after = self.pairs[parameters] + 1
            opening = self.body(after, len(self.words))
            if opening is None:
                continue
            owner = next((name for first, last, name in reversed(impls) if first < index < last), None)
            name = self.words[index + 1].removeprefix("r#")
            closing = self.pairs[opening]
            found.append(Function(
                self.file, f"{owner}::{name}" if owner else name, start,
                self.line(self.tokens[start].start), self.line(self.tokens[closing].start),
                opening, closing, self.result(after, opening),
                any(first < index < last for first, last in blocks),
            ))
        return found

    def implemented(self, index: int) -> tuple[int, int, str] | None:
        depth = 0
        name = None
        for at in self.top(index + 1, len(self.words)):
            word = self.words[at]
            if word == "{":
                return (at, self.pairs[at], name) if name and at in self.pairs else None
            if word in (";", "=") and not depth:
                return None
            depth += (word == "<") - (word == ">")
            if word == "for" and not depth:
                name = None
            elif word == "where" and not depth:
                opening = self.body(at, len(self.words))
                return (opening, self.pairs[opening], name) if name and opening is not None else None
            elif not depth and self.tokens[at].kind == "word" and word not in KEYWORDS:
                name = word
        return None

    def result(self, start: int, opening: int) -> tuple[str, ...]:
        """The return type, without the name a contract gives the result."""
        if self.word(start) != "->":
            return ()
        start += 1
        if self.word(start) == "(" and self.word(start + 2) == ":":
            return tuple(self.words[start + 3:self.pairs[start]])
        end = next((at for at in self.top(start, opening) if self.words[at] in CLAUSES | {"where"}), opening)
        return tuple(self.words[start:end])

    # Regions of a body no operator may edit.

    def ghost(self, function: Function) -> set[int]:
        masked: set[int] = set()
        index = function.opening + 1
        while index < function.closing:
            if index in masked:
                index += 1
                continue
            word, after = self.words[index], self.word(index + 1)
            end = index + 1
            if word == "#" and after in ("[", "!"):
                group = index + 1 if after == "[" else index + 2
                end = self.pairs.get(group, group) + 1
                if not self.shipped(group):
                    end = self.item_end(index, function.closing)
                masked.update(range(index, end))
            elif self.tokens[index].kind == "word" and after == "!" and self.word(index + 2) in OPENING:
                end = self.pairs.get(index + 2, index + 2) + 1
                masked.update(range(index, end))
            elif word in ("Ghost", "Tracked") and after == "(":
                end = self.pairs[index + 1] + 1
                masked.update(range(index, end))
            elif word == "proof" and after == "{":
                end = self.pairs[index + 1] + 1
                masked.update(range(index, end))
            elif word == "let" and after in ("ghost", "tracked"):
                end = self.item_end(index, function.closing)
                masked.update(range(index, end))
            elif word in GHOST_CALLS and self.word(index - 1) not in (".", "::"):
                for at in self.top(index, function.closing):
                    end = at + 1
                    if self.words[at] == ";":
                        break
                    if self.words[at] == "{" and "by" in (self.word(at - 1), self.word(self.pairs.get(at - 1, 0) - 1)):
                        end = self.pairs[at] + 1
                        break
                masked.update(range(index, end))
            elif word in CLAUSES and self.word(index - 1) not in (".", "::"):
                opening = self.body(index, function.closing)
                end = opening if opening is not None else function.closing
                masked.update(range(index, end))
            index = end
        return masked

    def arms(self, opening: int) -> list[tuple[int, int, int, int]]:
        """Each match arm as (pattern, guard or arrow, arrow, one past its body)."""
        close = self.pairs[opening]
        arms = []
        start = opening + 1
        while start < close:
            while self.word(start) == "#" and start + 1 in self.pairs:
                start = self.pairs[start + 1] + 1
            arrow = next((at for at in self.top(start, close) if self.words[at] == "=>"), None)
            if arrow is None:
                break
            guard = next((at for at in self.top(start, arrow) if self.words[at] == "if"), arrow)
            end = close
            block = self.pairs.get(arrow + 1) if self.word(arrow + 1) == "{" else None
            if block is not None and self.word(block + 1) not in CONTINUES - {",", "{"}:
                end = block + 1
            else:
                end = next((at for at in self.top(arrow + 1, close) if self.words[at] == ","), close)
            arms.append((start, guard, arrow, end))
            start = end + (self.word(end) == ",")
        return arms

    def bindings(self, start: int, end: int) -> set[str]:
        return {
            self.words[at] for at in range(start, end)
            if self.tokens[at].kind == "word" and self.words[at][0].islower() and self.words[at] not in KEYWORDS
            and self.word(at - 1) != "::" and self.word(at + 1) not in ("::", "(", "{", ":", "!")
        }

    def operand_before(self, index: int) -> bool:
        token = self.tokens[index - 1]
        if token.kind == "word":
            return token.text not in KEYWORDS
        return token.kind in ("number", "string", "char") or token.text in (")", "]", "?")

    def spaced(self, index: int) -> bool:
        return (self.tokens[index - 1].end < self.tokens[index].start
                and self.tokens[index].end < self.tokens[index + 1].start)

    def compares(self, index: int) -> bool:
        """Whether `<` or `>` at `index` is a comparison, not a generic bracket or a shift."""
        if not self.operand_before(index) or self.word(index - 2) == "fn" and self.words[index] == "<":
            return False
        for near in (index - 1, index + 1):
            if self.words[near] == self.words[index] and (
                    self.tokens[min(near, index)].end == self.tokens[max(near, index)].start):
                return False
        if self.spaced(index):
            return True
        previous = self.tokens[index - 1]
        return self.words[index] == "<" and (previous.kind != "word" or previous.text.islower()) \
            and previous.text not in INTEGERS

    def edits(self, function: Function) -> Iterator[tuple[str, int, int, str]]:
        """Each operator site as (operator, first token, one past the last token, replacement)."""
        first, last = function.opening + 1, function.closing
        masked = self.ghost(function)
        nested = [other for other in range(first, last) if self.words[other] == "fn"]
        for at in nested:
            masked.update(range(at, self.item_end(at, last)))
        patterns: set[int] = set()
        matches: list[list[tuple[int, int, int, int]]] = []
        for index in range(first, last):
            if index in masked:
                continue
            word = self.words[index]
            if word == "let":
                patterns.update(range(index + 1, next(
                    (at for at in self.top(index + 1, last) if self.words[at] in ("=", ";")), index + 1)))
            elif word == "for":
                patterns.update(range(index + 1, next(
                    (at for at in self.top(index + 1, last) if self.words[at] == "in"), index + 1)))
            elif word == "match":
                opening = next((at for at in self.top(index + 1, last) if self.words[at] == "{"), None)
                if opening is not None and opening in self.pairs:
                    arms = self.arms(opening)
                    matches.append(arms)
                    for start, guard, _, _ in arms:
                        patterns.update(range(start, guard))
            elif word == "as":
                patterns.add(index + 1)

        for value in erased(function.result):
            yield "erase", first, last, value

        for arms in matches:
            for number, (start, guard, arrow, end) in enumerate(arms):
                if guard < arrow:
                    if "let" not in self.words[guard:arrow]:
                        yield "guard", guard + 1, arrow, "true"
                        yield "guard", guard + 1, arrow, "false"
                original = self.render(arrow + 1, end)
                for offset in range(1, len(arms)):
                    other_start, other_guard, other_arrow, other_end = arms[(number + offset) % len(arms)]
                    body = self.render(other_arrow + 1, other_end)
                    bound = self.bindings(other_start, other_guard)
                    if body != original and not bound.intersection(self.words[other_arrow + 1:other_end]):
                        yield "arm", arrow + 1, end, body
                        break

        for index in range(first, last):
            if index in masked or index in patterns:
                continue
            word, token = self.words[index], self.tokens[index]
            if word in ("if", "while") and not (word == "if" and any(
                    guard == index for arms in matches for _, guard, _, _ in arms)):
                opening = next((at for at in self.top(index + 1, last) if self.words[at] == "{"), None)
                condition = self.words[index + 1:opening] if opening is not None else []
                clause = next((at for at in self.top(index + 1, last) if self.words[at] in CLAUSES), last)
                end = min(clause, opening) if opening is not None else None
                if end is not None and "let" not in condition and condition[:1] not in (["match"], ["unsafe"], ["if"]):
                    yield "guard", index + 1, end, "false"
                    if word == "if":
                        yield "guard", index + 1, end, "true"
            elif word in RELATIONS and (word not in "<>" or self.compares(index)):
                yield "relation", index, index + 1, RELATIONS[word]
            elif word in ("&&", "||") and self.operand_before(index):
                yield "boolean", index, index + 1, "||" if word == "&&" else "&&"
            elif word == "!" and not self.operand_before(index):
                yield "negation", index, index + 1, ""
            elif word in ARITHMETIC and (len(word) == 2 or self.operand_before(index)) \
                    and self.tokens[index + 1].kind != "lifetime":
                yield "arithmetic", index, index + 1, ARITHMETIC[word]
            elif token.kind == "word" and word in SWAPS and self.word(index + 1) == "(":
                yield "method", index, index + 1, SWAPS[word]
            elif word in ("true", "false"):
                yield "literal", index, index + 1, "false" if word == "true" else "true"
            elif token.kind == "number" and self.word(index - 1) != ".":
                if number := DECIMAL.fullmatch(word):
                    yield "literal", index, index + 1, f"{int(number[1].replace('_', '')) + 1}{number[2]}"
            elif word == "Some" and self.word(index + 1) == "(" and self.word(index - 1) != "::":
                yield "option", index, self.pairs[index + 1] + 1, "None"

        for opening in range(function.opening, last):
            if self.words[opening] != "{" or opening not in self.pairs or opening in masked:
                continue
            start = opening + 1
            close = self.pairs[opening]
            for index in self.top(opening + 1, close):
                while start in masked:
                    start += 1
                if self.words[index] == ";" and index not in masked:
                    if start < index and self.drops(start, index):
                        yield "statement", start, index, ""
                    start = index + 1
                elif self.words[index] == "{" and self.word(self.pairs[index] + 1) not in CONTINUES | {";"}:
                    start = self.pairs[index] + 1

    def drops(self, start: int, end: int) -> bool:
        """Whether an expression statement can go without leaving a name undefined."""
        if self.words[start] in KEYWORDS or "=>" in (self.words[at] for at in self.top(start, end)):
            return False
        return any(self.words[at] == "(" or self.words[at] == "=" or re.fullmatch(r"[-+*/%&|^]=|<<=", self.words[at])
                   for at in self.top(start, end))

    def mutants(self, function: Function) -> list[Mutant]:
        """Every distinct mutant of one function, in a reproducible order."""
        seen = {tuple(self.words[function.opening:function.closing])}
        names: dict[str, int] = defaultdict(int)
        result = []
        sites = sorted(set(self.edits(function)), key=lambda edit: (edit[1], edit[2], edit[0], edit[3]))
        for operator, first, last, replacement in sites:
            changed = (*self.words[function.opening:first], *(token.text for token in lex(replacement)),
                       *self.words[last:function.closing])
            if changed in seen:
                continue
            seen.add(changed)
            start = self.tokens[first].start if first < last else self.tokens[function.opening].end
            end = self.tokens[last - 1].end if first < last else start
            identity = self.identity(function, operator, first, last, replacement)
            names[identity] += 1
            if names[identity] > 1:
                identity = f"{identity} #{names[identity]}"
            result.append(Mutant(function, operator, start, end, replacement, identity))
        return result

    def identity(self, function: Function, operator: str, first: int, last: int, replacement: str) -> str:
        """Name a mutant by the code it changes, so that editing that code retires the name."""
        if operator == "erase":
            return f"erase: body => {replacement or '{}'}"
        low, high = first, last
        if last - first == 1:
            stops = {";", ",", "=>", "=", "{", "}", "let", "if", "while", "return", "else", "match", "in",
                     *CLAUSES}
            for _ in range(4):
                if low > function.opening + 1 and self.words[low - 1] not in stops | {"(", "["} \
                        and self.word(self.pairs.get(low - 1, 0) - 1) != "#":
                    low = self.pairs.get(low - 1, low - 1)
                if high < function.closing and self.words[high] not in stops | {")", "]"}:
                    high = self.pairs.get(high, high) + 1
            # A bare operand is named by the binding or the call it belongs to.
            if (low, high) == (first, last):
                if self.words[low - 1] == "=":
                    while low > function.opening + 1 and self.words[low - 1] not in (";", "{", "}", ")"):
                        low = self.pairs.get(low - 1, low - 1)
                elif self.words[low - 1] in ("(", "[", ","):
                    group = next((at for at in range(low - 1, function.opening, -1)
                                  if self.words[at] in ("(", "[") and self.pairs.get(at, 0) >= high), None)
                    if group is not None:
                        low, high = group, self.pairs[group] + 1
                        while low > function.opening + 1 and (
                                self.tokens[low - 1].kind == "word" and self.words[low - 1] not in KEYWORDS
                                or self.words[low - 1] in (".", "::")):
                            low -= 1

        def joined(left: str, at: int, right: str) -> str:
            """Join two renderings, spaced as the tokens around `at` are."""
            apart = self.tokens[at - 1].end != self.tokens[at].start
            return f"{left}{' ' if apart and left and right else ''}{right}"

        before = self.render(low, high)
        after = joined(joined(self.render(low, first), first, replacement), last, self.render(last, high))
        text = f"{operator}: {before} => {after or '{}'}"
        if len(text) > IDENTIFIER_LIMIT:
            digest = hashlib.sha256(text.encode()).hexdigest()[:8]
            text = f"{text[:IDENTIFIER_LIMIT]}.. [{digest}]"
        return text

    def probe(self, function: Function) -> Mutant:
        at = self.tokens[function.opening].end
        if self.word(function.opening + 1) == "#" and self.word(function.opening + 2) == "!":
            raise ValueError(f"{self.file}: {function.key} opens with an inner attribute")
        text = " proof { assert(false); } " if function.macro else (
            " #[cfg(verus_keep_ghost)] ::vstd::prelude::proof! { assert(false); } ")
        return Mutant(function, "probe", at, at, text, "probe")


def erased(result: tuple[str, ...]) -> list[str]:
    """Constant bodies of a return type."""
    if result in ((), ("(", ")")):
        return [""]
    if result == ("bool",):
        return ["true", "false"]
    if len(result) == 1 and result[0] in INTEGERS:
        return ["0", "1"]
    if result[:2] == ("&", "["):
        return ["&[]"]
    opening = result.index("<") if "<" in result else len(result)
    name = result[opening - 1]
    if name == "Option" and result[-1] == ">":
        return ["None"]
    if name == "Vec" and result[-1] == ">":
        return ["Vec::new()"]
    if name == "Result" and result[-1] == ">":
        depth = 0
        end = len(result) - 1
        for index in range(opening + 1, len(result) - 1):
            word = result[index]
            depth += (word in "<([") - (word in ">)]")
            if word == "," and not depth:
                end = index
                break
        return [f"Ok({value or '()'})" for value in erased(result[opening + 1:end])]
    return []


def owner(functions: Iterable[Function], file: str, line: int) -> Function | None:
    """The innermost function that owns a line, its attributes and contract included."""
    return min((function for function in functions
                if function.file == file and function.first_line <= line <= function.last_line),
               key=lambda function: function.last_line - function.first_line, default=None)


def apply(texts: dict[str, str], mutants: Iterable[Mutant]) -> dict[str, str]:
    """Edit each file from its end, padding every edit to the lines it replaces."""
    changed = {}
    by_file = defaultdict(list)
    for mutant in mutants:
        by_file[mutant.file].append(mutant)
    for file, edits in by_file.items():
        text = texts[file]
        for mutant in sorted(edits, key=lambda edit: edit.start, reverse=True):
            replaced = text[mutant.start:mutant.end]
            padding = "\n" * (replaced.count("\n") - mutant.replacement.count("\n"))
            text = f"{text[:mutant.start]}{mutant.replacement}{padding}{text[mutant.end:]}"
        changed[file] = text
    return changed


def normal(words: list[str]) -> tuple[str, ...]:
    """Tokens up to a condition disabled as `false && rest`, the hand-written form of `false`."""
    out: list[str] = []
    index = 0
    while index < len(words):
        out.append(words[index])
        index += 1
        if out[-1] not in ("if", "while") or words[index:index + 2] != ["false", "&&"]:
            continue
        depth, end = 0, index
        while end < len(words) and (depth or words[end] != "{"):
            depth += (words[end] in OPENING) - (words[end] in OPENING.values())
            if not depth and words[end] == "||":
                break
            end += 1
        if end < len(words) and words[end] == "{":
            out.append("false")
            index = end
    return tuple(out)


def replaced(text: str, edit: dict[str, str]) -> str:
    """The text after one hand-written edit, whose find text occurs once."""
    return text.replace(edit["find"], edit["replace"], 1)


def subsuming(text: str, edits: list[dict[str, str]], refused: Iterable[tuple[str, int, str, str]],
              verdicts: Iterable[Verdict], mutate: Callable[[str, dict[str, str]], str] = replaced) -> Mutant | None:
    """The killed mutant that makes a hand-written control of one file redundant.

    Either it is the same code, or it edits only code the control also edits and
    every obligation that refuses the control refuses it too. `refused` holds the
    failures of the control, located in the source that it changed.
    """
    refused = set(refused)
    if not edits or not refused:
        return None
    file = edits[0]["file"]
    if any(edit["file"] != file for edit in edits):
        return None
    source = Source(file, text)
    changed = text
    for edit in edits:
        changed = mutate(changed, edit)
    control = Source(file, changed)
    before, after = source.words, control.words
    first = 0
    while first < min(len(before), len(after)) and before[first] == after[first]:
        first += 1
    last = 0
    while last < min(len(before), len(after)) - first and before[-1 - last] == after[-1 - last]:
        last += 1
    function = next((function for function in source.functions()
                     if function.opening < first and len(before) - last <= function.closing), None)
    if function is None:
        return None  # It edits a contract, a constant or several functions.
    edited = control.functions()
    for place, line, _, _ in refused:
        refuser = owner(edited, place, line)
        if refuser is None or refuser.key != function.key:
            return None  # Another function refuses it.
    # Clause lines below the edit moved with it.
    moved = changed.count("\n") - text.count("\n")
    start = source.tokens[first].start
    edited_line = source.line(start)

    def original(clause: str) -> str:
        path, _, line = clause.rpartition(":")
        return f"{path}:{int(line) - moved}" if path == file and int(line) > edited_line else clause

    wanted = {(category, original(clause)) for _, _, category, clause in refused}
    code = normal(after)
    end = source.tokens[len(before) - last - 1].end if len(before) - last > first else start
    finer = None
    for verdict in verdicts:
        mutant = verdict.mutant
        if verdict.state != "killed" or mutant.file != file or mutant.function.key != function.key:
            continue
        if normal([token.text for token in lex(apply({file: text}, [mutant])[file])]) == code:
            return mutant
        if finer is None and mutant.operator != "erase" and mutant.start < mutant.end \
                and start <= mutant.start and mutant.end <= end and wanted <= set(verdict.failures):
            finer = mutant
    return finer


@dataclass
class Attempt:
    """The verifier's answer to one mutated source tree.

    `rejected` holds the (file, line) of each compile error, or None when the
    proof obligations were discharged. Each failure is (file, line, category,
    clause), where the clause is the location of the refused obligation.
    """
    rejected: list[tuple[str, int]] | None = None
    failures: list[tuple[str, int, str, str]] = field(default_factory=list)
    complete: bool = True
    timed_out: bool = False


@dataclass
class Diagnostic:
    """One error of the verifier. `clause` is what it points at first, and `exit`
    is the end of the body that breaks a postcondition."""
    category: str
    clause: tuple[str, int] | None = None
    exit: tuple[str, int] | None = None


def staged_path(file: str, directory: Path) -> str:
    """The repository path of a file that a diagnostic names."""
    path = Path(file)
    if not path.is_absolute():
        return posixpath.normpath(file)
    try:
        return path.resolve().relative_to(directory.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def diagnostics(output: str, directory: Path) -> list[Diagnostic]:
    """Every error in the verifier's output, with its places in the staged tree."""
    found: list[Diagnostic] = []
    entry = file = line = None
    for text in output.splitlines():
        if heading := HEADING.match(text):
            entry = file = line = None
            if heading[1] == "error" and not heading[2].startswith("aborting due to"):
                entry = Diagnostic(heading[2].strip())
                found.append(entry)
        elif entry is None:
            continue
        elif place := PLACE.match(text):
            file, line = staged_path(place[1], directory), int(place[2])
            entry.clause = entry.clause or (file, line)
        elif gutter := GUTTER.match(text):
            line = int(gutter[1])
        elif file and entry.exit is None and ("at the end of the function body" in text or "at this exit" in text):
            entry.exit = file, line
    return found


def summary(output: str) -> dict | None:
    """The verification results of `--output-json`, or None when the verifier printed none."""
    decoder = json.JSONDecoder()
    for start in re.finditer(r"^\{", output, re.MULTILINE):
        try:
            document, _ = decoder.raw_decode(output, start.start())
        except ValueError:
            continue
        if isinstance(document, dict) and isinstance(results := document.get("verification-results"), dict):
            return results
    return None


def answered(output: str, directory: Path) -> Attempt:
    """Read the verifier's answer from its output, stdout and stderr together."""
    results = summary(output)
    found = diagnostics(output, directory)
    errors = results.get("errors") if results else None
    if not isinstance(errors, int) or results.get("encountered-vir-error") or (
            results.get("encountered-error") and not errors):
        # The source was refused before any proof obligation was checked.
        return Attempt(rejected=[entry.clause for entry in found if entry.clause])
    failures = []
    for entry in found:
        if entry.clause:
            # A contract can stand in a trait. The body that breaks it owns the failure.
            broken = entry.exit if entry.category == "postcondition not satisfied" else None
            file, line = broken or entry.clause
            failures.append((file, line, entry.category, f"{entry.clause[0]}:{entry.clause[1]}"))
    return Attempt(
        failures=failures,
        complete=len(failures) == len(found) and errors <= len(found) and (errors == 0) == (not found),
    )


@dataclass
class Verdict:
    mutant: Mutant
    state: str
    failures: tuple[tuple[str, str], ...] = ()  # (category, clause) in the mutated function


class Survey:
    """Judge every mutant of one unit's shipped functions."""

    def __init__(self, texts: dict[str, str], attempt: Callable[[dict[str, str]], Attempt], jobs: int = 1):
        self.texts = texts
        self.attempt = attempt
        self.jobs = max(1, jobs)
        self.sources = {file: Source(file, text) for file, text in sorted(texts.items())}
        self.functions = [function for source in self.sources.values() for function in source.functions()]
        self.runs = 0

    def judge(self, batch: list[Mutant]) -> list[Verdict]:
        """Judge mutants of distinct functions in one run, splitting it when an
        answer cannot be attributed."""
        if not batch:
            return []
        self.runs += 1
        answer = self.attempt(apply(self.texts, batch))

        def split() -> list[Verdict]:
            half = len(batch) // 2
            return self.judge(batch[:half]) + self.judge(batch[half:])

        if answer.timed_out:
            return split() if len(batch) > 1 else [Verdict(batch[0], "inconclusive")]
        if answer.rejected is not None:
            blamed = {owner(self.functions, file, line) for file, line in answer.rejected}
            stillborn = [mutant for mutant in batch if mutant.function in blamed]
            if len(batch) == 1:
                # A rejection with no location may be the harness failing, not the mutant.
                return [Verdict(batch[0], "stillborn" if answer.rejected else "inconclusive")]
            if not stillborn:
                return split()
            return [Verdict(mutant, "stillborn") for mutant in stillborn] + self.judge(
                [mutant for mutant in batch if mutant not in stillborn])
        located: dict[Function | None, set[tuple[str, str]]] = defaultdict(set)
        for file, line, category, clause in answer.failures:
            located[owner(self.functions, file, line)].add((category, clause))
        mutated = {mutant.function for mutant in batch}
        # A failure outside every mutated function means one function was checked
        # against the body of another. Judge the mutants apart.
        if len(batch) > 1 and located.keys() - mutated:
            return split()
        verdicts, unclear = [], []
        for mutant in batch:
            failures = tuple(sorted(located.get(mutant.function, ())))
            if any(category in REFUTATIONS for category, _ in failures):
                verdicts.append(Verdict(mutant, "killed", failures))
            elif failures:
                verdicts.append(Verdict(mutant, "inconclusive", failures))
            elif answer.complete:
                verdicts.append(Verdict(mutant, "survived"))
            else:
                unclear.append(mutant)
        if len(batch) == 1:
            return verdicts or [Verdict(batch[0], "inconclusive")]
        for mutant in unclear:
            verdicts.extend(self.judge([mutant]))
        return verdicts

    def rounds(self, batches: list[list[Mutant]]) -> list[Verdict]:
        with ThreadPoolExecutor(max_workers=self.jobs) as pool:
            return [verdict for verdicts in pool.map(self.judge, batches) for verdict in verdicts]

    def run(self) -> tuple[list[Function], list[Verdict]]:
        """The functions the probe did not reach, and a verdict for each mutant of the others."""
        probes = self.judge([self.sources[function.file].probe(function) for function in self.functions])
        # Only the planted assertion shows that the entry is reachable.
        reached = {
            verdict.mutant.function for verdict in probes
            if ("assertion failed", f"{verdict.mutant.file}:"
                f"{self.sources[verdict.mutant.file].line(verdict.mutant.start)}") in verdict.failures
        }
        unreached = [function for function in self.functions if function not in reached]
        pending = [self.sources[function.file].mutants(function) for function in self.functions if function in reached]
        depth = max(map(len, pending), default=0)
        verdicts = self.rounds([[mutants[number] for mutants in pending if number < len(mutants)]
                                for number in range(depth)])
        order = {id(mutant): place for place, mutant in enumerate(
            mutant for mutants in pending for mutant in mutants)}
        return unreached, sorted(verdicts, key=lambda verdict: order[id(verdict.mutant)])


def assess(functions: list[Function], unreached: list[Function], verdicts: list[Verdict],
           accepted: dict[str, dict[str, str]]) -> tuple[dict, list[str]]:
    """Report a unit's mutation coverage and every departure from its registration.

    `accepted` is `{"survivors": {"file::function": {identity: reason}},
    "unreached": {"file::function" or "file": reason}, "unmutated": {"file::function": reason}}`.
    A registration that no longer describes the result is a problem too.
    """
    problems = []
    unknown = accepted.keys() - {"survivors", "unreached", "unmutated"}
    if unknown:
        problems.append(f"unknown mutant registration {sorted(unknown)}")

    def name(function: Function) -> str:
        return f"{function.file}::{function.key}"

    waived_unreached = accepted.get("unreached", {})
    used = set()
    for function in unreached:
        entry = next((key for key in (name(function), function.file) if key in waived_unreached), None)
        if entry is None:
            problems.append(f"{name(function)} is unreached: `assert(false)` at its entry is not refused")
        used.add(entry)
    # A whole-file entry must describe the whole file.
    reached_files = {function.file for function in functions if function not in unreached}
    for entry in waived_unreached:
        if entry not in used or entry in reached_files:
            problems.append(f"{entry} is registered as unreached, but the probe reaches it")

    survivors = accepted.get("survivors", {})
    seen: set[tuple[str, str]] = set()
    counts: dict[str, int] = defaultdict(int)
    killed: set[Function] = set()
    for verdict in verdicts:
        counts[verdict.state] += 1
        where, identity = name(verdict.mutant.function), verdict.mutant.identity
        if verdict.state == "killed":
            killed.add(verdict.mutant.function)
        elif verdict.state != "stillborn":
            seen.add((where, identity))
            if identity not in survivors.get(where, {}):
                problems.append(f"{where} {verdict.state} mutant `{identity}`")
    for where, identities in survivors.items():
        for identity, reason in identities.items():
            if not reason.strip():
                problems.append(f"{where} accepts `{identity}` without a reason")
            if (where, identity) not in seen:
                problems.append(f"{where} accepts `{identity}`, which no longer survives")

    unmutated = accepted.get("unmutated", {})
    bare = {name(function) for function in functions if function not in unreached and function not in killed}
    problems.extend(f"{where} has no killed mutant" for where in sorted(bare - unmutated.keys()))
    problems.extend(f"{where} is registered as unmutated, but a mutant is killed or it is gone"
                    for where in sorted(unmutated.keys() - bare))
    reached = len(functions) - len(unreached)
    judged = counts["killed"] + counts["survived"] + counts["inconclusive"]
    return {
        "functions": len(functions),
        "reached": reached,
        "covered": len(killed),
        "killed": counts["killed"],
        "survived": counts["survived"],
        "inconclusive": counts["inconclusive"],
        "stillborn": counts["stillborn"],
        "score": round(counts["killed"] / judged, 4) if judged else None,
        "unreached": sorted(map(name, unreached)),
        "unmutated": sorted(bare),
    }, problems


def survey(texts: dict[str, str], attempt: Callable[[dict[str, str]], Attempt], accepted: dict[str, dict],
           controls: dict[str, tuple[list[dict[str, str]], Iterable[tuple[str, int, str, str]]]], jobs: int = 1,
           mutate: Callable[[str, dict[str, str]], str] = replaced) -> dict:
    """Judge every generated mutant of the shipped sources `texts` against the
    registration `accepted`, and name the hand-written controls they make redundant.
    `controls` holds the edits and the failures of each control that was refused."""
    started = time.monotonic()
    judged = Survey(texts, attempt, jobs)
    unreached, verdicts = judged.run()
    report, problems = assess(judged.functions, unreached, verdicts, accepted)
    subsumed = {}
    for name, (edits, refused) in sorted(controls.items()):
        if edits[0]["file"] in texts:
            if mutant := subsuming(texts[edits[0]["file"]], edits, refused, verdicts, mutate):
                subsumed[name] = f"{mutant.function.key} {mutant.identity}"
    return {
        **report,
        "runs": judged.runs,
        "seconds": round(time.monotonic() - started, 2),
        "problems": problems,
        "subsumed": subsumed,
        "mutants": [
            {
                "function": f"{verdict.mutant.file}::{verdict.mutant.function.key}",
                "mutant": verdict.mutant.identity,
                "state": verdict.state,
                "failures": [list(failure) for failure in verdict.failures],
            }
            for verdict in verdicts
        ],
    }


def headline(report: dict) -> str:
    """One line on a survey's result."""
    return (f"{report['covered']}/{report['reached']} functions covered  {report['killed']} killed  "
            f"{report['survived']} survived  {report['inconclusive']} inconclusive  {report['stillborn']} stillborn  "
            f"{len(report['unreached'])} unreached  {report['runs']} runs")
