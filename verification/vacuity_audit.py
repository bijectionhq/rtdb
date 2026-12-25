#!/usr/bin/env python3
"""Name every contract that a proof can meet without saying anything.

A prover answers "yes" to an empty question. This audit reads the Rust and Lean
sources, compiles nothing and looks for five ways in which a green proof is hollow:

- `control`: an executable function promises something (`ensures` or `returns`),
  and no negative control shows that a wrong body breaks the promise. A control
  counts when it expects a postcondition, an assertion or an invariant to fail
  in the function, when it changes the function's contract and expects a law to
  fail, or when the generated mutants of its unit cover the file.
- `ensures`: a promise that holds of every body: a clause that is `true` or
  compares a value with itself, a clause that repeats a `requires`, a contract that speaks of
  neither the result nor anything the function writes, or no contract at all on
  an executable function that returns or writes something.
- `requires`: a premise that no caller can meet: `false`, `a < a`, an empty
  interval, a condition beside its negation, or two variants of one value.
- `trust`: `assume`, `admit`, `axiom fn`, `external_body`, `assume_specification`
  or an external specification.
- `lean`: a theorem that proves `True`, an equation of a term with itself or its
  own hypothesis, one that assumes `False`, and a definition or theorem behind a
  `lean-link` or `-- verus:` marker that ignores a declared parameter. A
  `link_<function>` theorem must name the function.

`vacuity_audit.tsv` is the register: `hazard`, `path`, `verdict`, `items`,
`basis`, `reason`. The verdict is `accepted`, which stands for good, or `owed`,
which is debt. A `trust` row needs a basis, `document#text`, and the text must stand in that
document. `--check` refuses a finding without a row, a row whose basis is gone
and an accepted item that is no longer found. Its summary counts the owed
items among the refusals, although they alone do not fail it. An owed item
that is no longer found was paid: `--prune` drops it. `--owe` writes the owed `control` rows anew, so
a function that lands without a control shows as debt in the diff. Every other
hazard is judged by hand.

What it cannot see: it reads text, so a clause that is trivially true for a
reason of arithmetic or of a definition in another file passes. Whether an
area mounts a file is the binding checker's question. A function that Verus
verifies without `verus!`, `verus_spec` or `verus_verify` is not read.

The file is the same in Bijection, RTDB and Logkeeper, as is
`vacuity_audit_selftest.py`. Each has its own register.
"""

import argparse
import bisect
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
import csv
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from unsafe_sites import code  # noqa: E402  (the same file in the three repositories)

ROOT = Path(__file__).resolve().parents[1]
REGISTER = Path(__file__).with_suffix(".tsv")
HAZARDS = ("control", "ensures", "requires", "trust", "lean")
COLUMNS = ("hazard", "path", "verdict", "items", "basis", "reason")
VERDICTS = ("accepted", "owed")

UNREAD = re.compile(r"(?:^|/)(?:vendor|target|tests|benches|examples|fuzz|fuzz_targets|fixtures|testdata|node_modules|selftest)/"
                    r"|(?:^|/)(?:tests?|[a-z0-9_]+_tests?|build)\.rs$")

# ---------------------------------------------------------------- Rust

TOKEN = re.compile(r"[A-Za-z_]\w*|\d\w*|<==>|==>|<==|=~~=|=~=|===|!==|&&&|\|\|\||::|->|=>|&&|\|\||==|!=|<=|>=|\.\.=|\.\.|\S")
QUALIFIER = (r"(?:pub(?:\s*\([^)]*\))?|default|open(?:\s*\([^)]*\))?|closed|broadcast|uninterp|spec(?:\s*\(\s*checked\s*\))?|proof|axiom|exec"
             r"|const|async|unsafe|tracked|extern\s*(?:\"[^\"]*\")?)\s+")
FN = re.compile(rf"\b((?:{QUALIFIER})*)fn\s+(\w+)")
GHOST_MODE = re.compile(r"\b(spec|proof|axiom)\b")
ITEM = re.compile(rf"\s*(?:{QUALIFIER})*(fn|struct|enum|union|trait|type|const|static|impl)\b\s*(?:<[^{{;(]*?>\s*)?([\w:]*)")
IMPL = re.compile(r"\b(impl|trait)\b([^{;]*)\{")
MACRO = re.compile(r"\bverus!\s*([({\[])")
SPEC_ATTRIBUTE = re.compile(r"\bverus_(spec|verify)\b")
TEST_ITEM = re.compile(r"#\[cfg\(\s*(?:test|all\(\s*test\b[^\]]*)\s*\)+\]\s*(?:#\[[^\]]*\]\s*)*[^{;]*\{")
UNSEEN = re.compile(r"\bcfg\(\s*(?:test\b|not\(\s*verus_keep_ghost\s*\)\s*\))")
EXTERNAL = re.compile(r"\b(?:verifier\s*(?:::|\(\s*)|verus_verify\s*\(\s*)(external_body|external_type_specification|external_trait_specification"
                      r"|external_fn_specification|external)\b")
ASSUMED = re.compile(r"(?<![\w.:])(?:(assume)\s*\(|(admit)\s*\(\s*\))")
ASSUME_SPECIFICATION = re.compile(r"\bassume_specification\b")
SECTIONS = {"requires", "ensures", "returns", "decreases", "recommends", "opens_invariants", "no_unwind", "invariant",
            "invariant_except_break", "with"}
OPENERS, CLOSERS = {"(": ")", "[": "]", "{": "}"}, set(")]}")
UNSIGNED = {"nat": None, "u8": 2**8 - 1, "u16": 2**16 - 1, "u32": 2**32 - 1, "u64": 2**64 - 1, "u128": 2**128 - 1, "usize": None}
COMPARISONS = {"==", "!=", "<", "<=", ">", ">=", "=~=", "=~~=", "===", "!=="}
SAME = {"==", "<=", ">=", "=~=", "=~~=", "==="}
NEGATED = {"==": "!=", "!=": "==", "<": ">=", ">=": "<", ">": "<=", "<=": ">"}
# These failures say that the body no longer does what the contract says of it.
EXERCISED = re.compile(r"post-?condition|assertion|invariant")


class Source:
    """The blanked text of one Rust file with its brackets matched."""

    def __init__(self, text):
        self.text = code(text)
        self.close, self.open, stack = {}, {}, []
        for found in re.finditer(r"[()\[\]{}]", self.text):
            if found[0] in OPENERS:
                stack.append(found.start())
            elif stack:
                start = stack.pop()
                self.close[start], self.open[found.start()] = found.start(), start
        self.lines = [0] + [found.end() for found in re.finditer("\n", self.text)]

    def line(self, at):
        return bisect.bisect_right(self.lines, at)

    def tokens(self, start, end):
        return [(found[0], found.start()) for found in TOKEN.finditer(self.text, start, end)]

    def attributes(self, at):
        """The attributes that stand directly before the item at `at`."""
        out = []
        while True:
            at = len(self.text[max(0, at - 4000):at].rstrip()) + max(0, at - 4000)
            if not at or self.text[at - 1] != "]" or at - 1 not in self.open:
                return out
            start = self.open[at - 1]
            before = self.text[max(0, start - 1):start]
            if before != "#":
                return out
            out.append((start, at - 1))
            at = start - 1


def groups(tokens):
    """Pair each opening token with its closing one."""
    pairs, stack = {}, []
    for index, (word, _) in enumerate(tokens):
        if word in OPENERS:
            stack.append(index)
        elif word in CLOSERS and stack:
            pairs[stack.pop()] = index
    return pairs


def angles(tokens, index):
    """The index after the `>` that closes the `<` at `index`."""
    depth = 0
    while index < len(tokens):
        depth += {"<": 1, ">": -1}.get(tokens[index][0], 0)
        index += 1
        if depth == 0:
            return index
    return index


def sections(tokens, start=0, body=True, pairs=None):
    """The clause lists of a contract by keyword, and the index of the `{` or `;` that ends it (or None)."""
    pairs, out, current = groups(tokens) if pairs is None else pairs, {}, None
    index, blocks = start, 0
    while index < len(tokens):
        word = tokens[index][0]
        before = tokens[index - 1][0] if index else ""
        if word in SECTIONS and before not in (".", "::") and (word != "with" or index == start):
            current, blocks = out.setdefault(word, []), 0
            index += 1
            continue
        if word == ";" and body:
            return out, index
        if word in ("match", "if"):
            blocks += 1
        if word == "matches" and current is not None:
            # A pattern may have braces: `out matches Held { at } ==> ...`.
            ahead = index + 1
            while ahead < len(tokens) and re.fullmatch(r"\w+|::", tokens[ahead][0]):
                ahead += 1
            if ahead < len(tokens) and tokens[ahead][0] == "{" and ahead in pairs:
                current.extend(tokens[index:pairs[ahead] + 1])
                index = pairs[ahead] + 1
                continue
        if word == "{" and body:
            if blocks:
                blocks -= 1
            elif current is None or before != "else" and before not in COMPARISONS | {"==>", "<==>", "&&", "||", "&&&", "|||", "!", "requires", "ensures", "|", "=>"}:
                return out, index
        if word in OPENERS and index not in pairs:
            return out, None  # the text ends within the contract
        end = pairs.get(index, index)
        if current is not None:
            current.extend(tokens[index:end + 1])
        index = end + 1
    return out, None


def split(tokens, separators):
    """Split at the separators that stand outside brackets, binders and generic arguments.

    A quantifier reaches to the end of its clause, so only a comma splits behind one."""
    parts, current, depth, index, bound = [], [], 0, 0, False
    while index < len(tokens):
        word = tokens[index]
        if word in OPENERS:
            depth += 1
        elif word in CLOSERS:
            depth -= 1
        elif depth == 0 and word in ("forall", "exists", "choose") and tokens[index + 1:index + 2] == ["|"]:
            end = tokens.index("|", index + 2) if "|" in tokens[index + 2:] else len(tokens) - 1
            current.extend(tokens[index:end + 1])
            index, bound = end + 1, True
            continue
        elif word == "::" and tokens[index + 1:index + 2] == ["<"]:
            end = angles([(token, 0) for token in tokens], index + 1)
            current.extend(tokens[index:end])
            index = end
            continue
        if depth == 0 and word in separators and (not bound or separators == {","}):
            parts.append(current)
            current, bound = [], False
        else:
            current.append(word)
        index += 1
    return parts + [current]


def simple(tokens):
    """The expression without triggers and the parentheses around all of it."""
    out, index = [], 0
    while index < len(tokens):
        if tokens[index] == "#":
            ahead = index + (2 if tokens[index + 1:index + 2] == ["!"] else 1)
            if tokens[ahead:ahead + 1] == ["["]:
                depth = 0
                while ahead < len(tokens):
                    depth += {"[": 1, "]": -1}.get(tokens[ahead], 0)
                    ahead += 1
                    if depth == 0:
                        break
                index = ahead
                continue
        out.append(tokens[index])
        index += 1
    while len(out) > 1 and (out[0] in ("&&&", "|||") or out[0] in "({" and _encloses(out)):
        out = out[1:] if out[0] in ("&&&", "|||") else out[1:-1]
    return out


def _encloses(tokens):
    depth = 0
    for index, word in enumerate(tokens):
        depth += (word in OPENERS) - (word in CLOSERS)
        if depth == 0:
            return index == len(tokens) - 1
    return False


def clauses(tokens):
    return [part for part in (simple(part) for part in split([word for word, _ in tokens], {","})) if part]


def conjuncts(clause):
    clause = simple(clause)
    for separator in ("&&&", "&&"):
        if separator == "&&" and any(len(split(clause, {word})) > 1 for word in ("==>", "<==>", "||", "|||")):
            break
        parts = split(clause, {separator})
        if len(parts) > 1:
            return [atom for part in parts if part for atom in conjuncts(part)]
    return [clause]


def comparison(atom):
    """`(left, operator, right)` when the atom is one comparison."""
    parts = split(atom, COMPARISONS)
    if len(parts) != 2 or not all(parts) or len(split(atom, {"==>", "<==>", "&&", "||", "&&&", "|||", "is", "matches", "="})) > 1:
        return None
    return simple(parts[0]), atom[len(parts[0])], simple(parts[1])


def negation(atom):
    atom = simple(atom)
    if atom[:1] == ["!"] and (len(atom) == 2 or _operand(atom[1:])):
        return simple(atom[1:])
    if (found := comparison(atom)) and found[1] in NEGATED:
        return [*found[0], NEGATED[found[1]], *found[2]]
    return ["!", *atom]


def _operand(tokens):
    """Whether a `!` before these tokens negates all of them: one path, call or group."""
    return len(split(tokens, COMPARISONS | {"&&", "||", "==>", "<==>", "is", "matches", "+", "-", "*", "/"})) == 1


def called(tokens):
    """The name of the one call that the expression is."""
    if len(tokens) > 2 and re.fullmatch(r"\w+", tokens[-1]) is None:
        head = 0
        while head < len(tokens) and re.fullmatch(r"\w+|::|\.", tokens[head]):
            head += 1
        if head < len(tokens) and tokens[head] == "(" and _encloses(tokens[head:]):
            return tokens[head - 1] if head else None
    return None


def false(expression, constant):
    expression = simple(expression)
    if expression == ["false"] or expression == ["!", "true"] or constant.get(called(expression)) is False:
        return True
    if (found := comparison(expression)) and found[0] == found[2] and found[1] in ("!=", "!==", "<", ">"):
        return True
    parts = conjuncts(expression)
    return len(parts) > 1 and any(false(part, constant) for part in parts)


def holds(expression, constant, unsigned=()):
    """Why the expression is true of everything, or None."""
    expression = simple(expression)
    if expression in (["true"], ["!", "false"]):
        return "is `true`"
    if constant.get(called(expression)) is True:
        return f"calls `{called(expression)}`, whose body is `true`"
    if expression[:1] == ["forall"] and expression[1:2] == ["|"]:
        end = expression.index("|", 2) if "|" in expression[2:] else 1
        return holds(expression[end + 1:], constant, unsigned) if expression[end + 1:] else None
    if expression[:1] == ["match"] and expression[-1] == "}":
        start = next((index for index, word in enumerate(expression) if word == "{" and _encloses(expression[index:])), None)
        arms = [split(arm, {"=>"}) for arm in split(expression[start + 1:-1], {","}) if arm] if start else []
        if arms and all(len(arm) == 2 and simple(arm[1]) == ["true"] for arm in arms):
            return "is `true` in every arm"
        return None
    for separator in ("&&&", "|||", "<==>", "==>", "||", "&&"):
        parts = [part for part in split(expression, {separator}) if part]
        if len(parts) < 2:
            continue
        if separator in ("&&&", "&&"):
            return "is true in every part" if all(holds(part, constant, unsigned) for part in parts) else None
        if separator in ("|||", "||"):
            sides = [simple(part) for part in parts]
            if any(holds(side, constant, unsigned) for side in sides):
                return "has a part that is always true"
            return "joins a condition and its negation" if any(negation(side) in sides for side in sides) else None
        if separator == "==>":
            premises, last = parts[:-1], parts[-1]
            if any(false(premise, constant) for premise in premises):
                return "follows from `false`"
            if any(simple(last) in [simple(atom) for atom in conjuncts(premise)] for premise in premises):
                return "implies its own premise"
            return "concludes `true`" if holds(last, constant, unsigned) else None
        return "compares a condition with itself" if simple(parts[0]) == simple(parts[1]) and len(parts) == 2 else None
    if found := comparison(expression):
        left, operator, right = found
        if left == right and operator in SAME:
            return "compares a value with itself"
        low, high = (left, right) if operator == "<=" else (right, left) if operator == ">=" else (None, None)
        if low == ["0"] and high and ("".join(high) in unsigned or high[-4:] == [".", "len", "(", ")"]):
            return "says that an unsigned number is not negative"
    return None


def number(tokens):
    text = "".join(tokens).replace("_", "")
    found = re.fullmatch(r"(0x[0-9a-fA-F]+|\d+?)(?:u8|u16|u32|u64|u128|usize|nat|int|i\d+)?", text)
    return int(found[1], 0) if found and not re.fullmatch(r"0\d+", found[1]) else None


def contradiction(requires, unsigned, constant):
    """Why no caller can meet the clauses, or None."""
    atoms = [atom for clause in requires for atom in conjuncts(clause)]
    for atom in atoms:
        if false(atom, constant):
            return f"`{text_of(atom)}` is false"
    known = {tuple(atom) for atom in atoms}
    for atom in atoms:
        if tuple(negation(atom)) in known:
            return f"`{text_of(atom)}` stands beside its negation"
    variants = {}
    for atom in atoms:
        sides = split(atom, {"is"})
        if len(sides) == 2 and sides[1] and "!" not in sides[0] and len(split(atom, COMPARISONS | {"==>", "||", "&&"})) == 1:
            first = variants.setdefault(tuple(simple(sides[0])), sides[1][-1])
            if first != sides[1][-1] and re.fullmatch(r"\w+", first + sides[1][-1]):
                return f"`{text_of(sides[0])}` is both `{first}` and `{sides[1][-1]}`"
    # A cycle of `<` and `<=` with one `<` in it. Numbers are ordered among themselves.
    edges, terms = {}, {}
    def term(tokens):
        name = number(tokens)
        name = tuple(tokens) if name is None else name
        terms[name] = tokens
        return name
    def edge(low, high, strict):
        edges[low, high] = edges.get((low, high), False) or strict
    for atom in atoms:
        chain = split(atom, {"<", "<=", ">", ">=", "=="})
        if len(chain) < 2 or not all(chain) or len(split(atom, {"==>", "<==>", "||", "&&", "is", "matches", "="})) > 1:
            continue
        at = 0
        for left, right in zip(chain, chain[1:]):
            at += len(left)
            operator, low, high = atom[at], term(simple(left)), term(simple(right))
            at += 1
            if operator in (">", ">="):
                low, high = high, low
            edge(low, high, operator in ("<", ">"))
            if operator == "==":
                edge(high, low, False)
    for name in list(terms):
        if not isinstance(name, int) and ("".join(name) in unsigned or name[-4:] == (".", "len", "(", ")")):
            edge(term(["0"]), name, False)
            if limit := unsigned.get("".join(name)):
                edge(name, term([str(limit)]), False)
    numbers = sorted(name for name in terms if isinstance(name, int))
    for low, high in zip(numbers, numbers[1:]):
        edge(low, high, True)
    if len(terms) > 60:
        return None
    for middle in terms:
        for low in terms:
            if (low, middle) in edges:
                for high in terms:
                    if (middle, high) in edges:
                        edge(low, high, edges[low, middle] or edges[middle, high])
    for name in terms:
        if edges.get((name, name)):
            return f"`{text_of(terms[name])}` would have to be less than itself"
    return None


def text_of(tokens):
    text = " ".join(tokens)
    text = re.sub(r"\s*(::|\.(?!\.)|[)\],])", r"\1", re.sub(r"(::|(?<!\.)\.(?!\.)|[(\[!&])\s+", r"\1", text))
    text = re.sub(r"(\w) ([(\[])", r"\1\2", text)
    return text if len(text) <= 90 else text[:87] + "..."


def owners(source):
    """`(start, end, type, inherits)` of each impl and trait block."""
    out = []
    for found in IMPL.finditer(source.text):
        before = source.text[max(0, found.start() - 80):found.start()].rstrip()
        if before and not re.search(r"(?:[;{}\]]|\b(?:unsafe|default|pub|\)))$", before):
            continue
        end = source.close.get(found.end() - 1)
        if end is None:
            continue
        head = re.sub(r"\bwhere\b.*", "", found[2], flags=re.S)
        tokens = [word for word, _ in source.tokens(found.start(2), found.start(2) + len(head))]
        if tokens[:1] == ["<"]:
            tokens = tokens[angles([(word, 0) for word in tokens], 0):]
        depth, cut = 0, None
        for index, word in enumerate(tokens):
            depth += {"<": 1, ">": -1}.get(word, 0)
            if word == "for" and depth == 0:
                cut = index
        named, depth = "", 0
        for word in tokens[cut + 1 if cut is not None else 0:]:
            if word == "<" or word == ":" and found[1] == "trait":
                break
            if re.fullmatch(r"[A-Za-z_]\w*", word) and word not in ("dyn", "mut", "crate", "super", "self"):
                named = word
        out.append((found.start(), end, named or "?", cut is not None))
    return out


def rust(path, text):
    """The functions, trust sites and Lean markers of one file."""
    source = Source(text)
    text = source.text
    macros = [(found.end(), source.close.get(found.end() - 1, len(text))) for found in MACRO.finditer(text)]
    tests = [(found.start(), source.close.get(found.end() - 1, len(text))) for found in TEST_ITEM.finditer(text)]
    impls = owners(source)
    verified_impls = [(start, end) for start, end, _, _ in impls
                      if any(re.search(r"\bverus_verify\b", text[a:b]) and not EXTERNAL.search(text[a:b])
                             for a, b in source.attributes(start))]

    def within(spans, at):
        return any(start <= at < end for start, end in spans)

    def owner(at):
        best = max((span for span in impls if span[0] < at < span[1]), default=None)
        return (best[2], best[3]) if best else ("", False)

    functions, trusted, constant = [], [], {}
    spans = []
    for found in FN.finditer(text):
        at = found.start()
        if within(tests, at):
            continue
        attributes = source.attributes(at)
        said = " ".join(text[start:end] for start, end in attributes)
        if UNSEEN.search(said):
            continue
        inside = within(macros, at)
        attribute = next(((start, end) for start, end in attributes if re.search(r"\bverus_spec\b", text[start:end])), None)
        if not inside and attribute is None and not re.search(r"\bverus_verify\b", said) and not within(verified_impls, at) \
                and not EXTERNAL.search(said):
            continue
        # Read on until the body, or the semicolon in its place, comes into sight.
        window = 500
        while True:
            reach = min(len(text), found.end() + window)
            tokens = source.tokens(found.end(), reach)
            index = angles(tokens, 0) if tokens and tokens[0][0] == "<" else 0
            pairs = groups(tokens)
            parameters_end = pairs.get(index) if index < len(tokens) and tokens[index][0] == "(" else None
            contract, body = sections(tokens, parameters_end + 1, pairs=pairs) if parameters_end is not None else ({}, None)
            if body is not None or reach == len(text):
                break
            window *= 4
        if parameters_end is None:
            continue
        parameters = [word for word, _ in tokens[index + 1:parameters_end]]
        first = min((place for place, (word, _) in enumerate(tokens) if place > parameters_end and (word in SECTIONS or word in "{;" or word == "where")),
                    default=len(tokens))
        result = [word for word, _ in tokens[parameters_end + 1:first]]
        names = set()
        if result[:1] == ["->"]:
            result = result[1:]
            if result[:1] == ["("] and result[2:3] == [":"]:
                names.add(result[1])
            elif result[:3] == ["(", "mut", result[2] if len(result) > 2 else ""] and result[3:4] == [":"]:
                names.add(result[2])
        else:
            result = []
        contract_start = attributes[-1][0] if attributes else at
        if attribute is not None:
            start = text.index("verus_spec", attribute[0]) + len("verus_spec")
            start = re.compile(r"\s*").match(text, start).end()
            if start in source.close:
                inner = source.tokens(start + 1, source.close[start])
                begin = 0
                arrow = next((place for place, (word, _) in enumerate(inner) if word == "=>" and depth_at(inner, place) == 0), None)
                if arrow is not None and not any(word in SECTIONS - {"with"} for word, _ in inner[:arrow]):
                    names |= {word for word, _ in inner[:arrow] if re.fullmatch(r"[a-z_]\w*", word)}
                    begin = arrow + 1
                contract, _ = sections(inner, begin, body=False)
        mode = GHOST_MODE.search(found[1])
        body_start = tokens[body][1] if body is not None and tokens[body][0] == "{" else None
        body_end = source.close.get(body_start, len(text)) if body_start is not None else None
        holder, inherits = owner(at)
        name = f"{holder}::{found[2]}" if holder else found[2]
        if mode and mode[1] == "spec":
            value = {"true": True, "false": False}.get(text[body_start + 1:body_end].strip()) if body_start is not None else None
            # Several functions of one name are constant only together.
            constant[found[2]] = value if constant.get(found[2], value) == value else None
            continue
        kinds = sorted(set(EXTERNAL.findall(said)))
        # With a contract beside it, `external` stands for one configuration and another one checks the body.
        external = kinds == ["external"] and attribute is None
        kinds = [kind for kind in kinds if kind != "external"]
        if mode and mode[1] == "axiom":
            kinds.append("axiom fn")
        trusted.extend((name, kind, source.line(at)) for kind in kinds)
        if body_start is not None:
            spans.append((at, body_end, name))
        if external:
            continue
        functions.append({
            "name": name, "fn": found[2], "line": source.line(at), "mode": mode[1] if mode else "exec",
            "span": (contract_start, body_start if body_start is not None else at, body_end or at),
            "parameters": parameters, "result": result, "names": sorted(names),
            "contract": {word: clauses(part) for word, part in contract.items()},
            "body": body_start is not None, "inherits": inherits, "trusted": bool(kinds),
            "asserts": bool(body_start is not None and re.search(r"\bassert\b|\bassert_\w+|\b[a-z_]\w*\s*\(", text[body_start:body_end])),
        })

    for start, end in sorted(source.close.items()):
        if text[start] != "[" or text[max(0, start - 1)] != "#" or within(tests, start):
            continue
        external = EXTERNAL.search(text, start, end)
        if external is None or external[1] == "external":
            continue
        at = end + 1
        while found := re.compile(r"\s*#\s*(?=\[)").match(text, at):
            if found.end() not in source.close:
                break
            at = source.close[found.end()] + 1
        item = ITEM.match(text, at)
        if item and item[1] != "fn":
            trusted.append((item[2].split("::")[-1] or "impl", external[1], source.line(at)))
    for found in ASSUME_SPECIFICATION.finditer(text):
        if within(tests, found.start()):
            continue
        tokens = source.tokens(found.end(), min(len(text), found.end() + 1500))
        index = angles(tokens, 0) if tokens and tokens[0][0] == "<" else 0
        if index < len(tokens) and tokens[index][0] == "[" and tokens[index][1] in source.close:
            inside = "".join(word for word, _ in source.tokens(tokens[index][1] + 1, source.close[tokens[index][1]]))
            trusted.append((inside, "assume_specification", source.line(found.start())))
    for found in ASSUMED.finditer(text):
        if within(tests, found.start()) or re.search(r"\bfn\s*$", text[max(0, found.start() - 12):found.start()]):
            continue
        holder = max((span for span in spans if span[0] < found.start() < span[1]), default=None)
        if holder:
            trusted.append((holder[2], found[1] or found[2], source.line(found.start())))
    # Lean markers are comments, so they are read from the text itself.
    return {"path": path, "functions": functions, "trusted": sorted(set(trusted)), "constant": constant}


def depth_at(tokens, index):
    return sum((word in OPENERS) - (word in CLOSERS) for word, _ in tokens[:index])


def writes(parameters):
    """The parameters that a function may change, by name."""
    out = set()
    for part in split(parameters, {","}):
        joined = " ".join(part)
        if re.match(r"& (?:' \w+ |'\w+ )?mut self\b", joined):
            out.add("self")
        elif ":" in part and re.search(r"& (?:' \w+ |'\w+ )?mut\b", joined.split(":", 1)[1]):
            out |= {word for word in part[:part.index(":")] if re.fullmatch(r"[a-z_]\w*", word) and word != "mut"}
    return out


def numbers_of(parameters, result, names):
    """The unsigned parameters and results, each with its largest value where it is fixed."""
    out = {}
    for part in split(parameters, {","}):
        if ":" in part and len(part) == part.index(":") + 2 and part[-1] in UNSIGNED:
            out[part[part.index(":") - 1]] = UNSIGNED[part[-1]]
    if result and result[-1] == ")":
        result = result[:-1]
    if len(names) == 1 and result and result[-1] in UNSIGNED and len(result) in (1, 4):
        out[names[0]] = UNSIGNED[result[-1]]
    return out


def judge_function(path, function, constant):
    """The `ensures` and `requires` findings of one function."""
    contract = function["contract"]
    requires = [clause for word in ("requires",) for clause in contract.get(word, [])]
    ensures, returns = contract.get("ensures", []), contract.get("returns", [])
    unsigned = numbers_of(function["parameters"], function["result"], function["names"])
    known = {name: value for name, value in constant.items() if value is not None}
    out = []
    if why := contradiction(requires, unsigned, known):
        out.append(("requires", f"{why}, so no caller can meet it"))
    idle = [(clause, why) for clause in ensures if (why := holds(clause, known, unsigned))]
    stated = {tuple(atom) for clause in requires for atom in conjuncts(clause)}
    mutable = writes(function["parameters"])
    idle += [(clause, "repeats a `requires`") for clause in ensures
             if tuple(clause) in stated and not {"final", "old", *mutable, *function["names"]} & set(clause)]
    out += [("ensures", f"`{text_of(clause)}` {why}") for clause, why in idle]
    unit = function["result"] in ([], ["(", ")"])
    if function["mode"] != "exec" or function["inherits"] or not function["body"]:
        return out
    if not ensures and not returns:
        # Only a function that hands something back has something to promise.
        proof = path.startswith("verification/") and function["asserts"]
        if (not unit or mutable) and function["result"] != ["!"] and not proof and not function["trusted"]:
            out.append(("ensures", "promises nothing of what it returns or writes"))
    elif not returns and not idle and not function["trusted"] and ensures != [["false"]]:
        words = {word for clause in ensures for word in clause}
        if not words & ({"final", "call_ensures", *mutable} | set(function["names"])) and (not unit or mutable):
            out.append(("ensures", "its clauses speak of neither the result nor anything it writes"))
    return out


# ---------------------------------------------------------------- controls

def last(name):
    return name.split("::")[-1]


def controls(files):
    """`(expected failures, contract edits, mutated files, explained functions)` of the registered controls."""
    expected, edits, mutated, explained = [], [], set(), set()
    for text in files.values():
        value = json.loads(text)
        if not isinstance(value, dict):
            continue
        if isinstance(value.get("crates"), dict):  # in-place controls
            for listed in value["crates"].values():
                if isinstance(listed.get("required"), dict):  # RTDB's: each control names a required function
                    for control in listed.get("controls", {}).values():
                        name = "::".join(part for part in control["function"].split("::")[-2:] if part[:1].isupper() or part == last(control["function"]))
                        expected.append((listed["required"][control["function"]], name, [(control["file"], control["find"])]))
                    continue
                for control in listed.values():
                    name = control["declaration"]
                    holder = control["item"].split("::")[-2:-1]
                    if holder and holder[0][:1].isupper():
                        name = f"{holder[0]}::{last(name)}"
                    expected.append((control["file"], name, [(control["file"], control["find"])]))
            continue
        for unit in value.get("units", {}).values():
            if "mutants" in unit:
                mutated |= {unit["harness"], *(module["source"] for module in unit.get("model_modules", ()))}
                explained |= set(unit["mutants"].get("unmutated", ()))
                mutated -= set(unit["mutants"].get("unreached", ()))
        if isinstance(value.get("mutants"), dict):
            mutated |= set(value.get("caller_sources", ())) - set(value["mutants"].get("unreached", ()))
            explained |= set(value["mutants"].get("unmutated", ()))
        listed = value.get("controls", value)
        for control in listed.values() if isinstance(listed, dict) else ():
            if not isinstance(control, dict) or not isinstance(control.get("expect"), list):
                continue
            changes = [(change["file"], change.get("find", "")) for change in control.get("mutate", ()) if "file" in change]
            failures = [failure for failure in control["expect"] if EXERCISED.search(failure.get("category", ""))]
            expected += [(path, failure["function"], changes) for failure in failures if failure.get("function")
                         for path in ([failure["file"]] if "file" in failure else sorted({file for file, _ in changes}))]
            if failures:
                edits += changes
    return expected, edits, mutated, explained


def exercised(records, texts, registered):
    """The `(path, name)` of each function that a control exercises."""
    expected, edits, mutated, explained = registered
    by_name = defaultdict(list)
    for record in records:
        for function in record["functions"]:
            by_name[record["path"], function["fn"]].append(function)
    out = set()
    places = {}

    def place(path, find):
        if (path, find) not in places:
            places[path, find] = texts[path].find(find) if find and path in texts else -1
        return places[path, find]

    for path, name, changes in expected:
        candidates = by_name.get((path, last(name)), [])
        if "::" in name:
            candidates = [one for one in candidates if one["name"] == name or one["name"] == last(name)] or candidates
        if len(candidates) > 1:
            touched = [one for one in candidates
                       if any(file == path and one["span"][0] <= place(file, find) < one["span"][2] for file, find in changes)]
            candidates = touched or candidates
        out |= {(path, one["name"]) for one in candidates}
    headers = defaultdict(list)
    for record in records:
        for function in record["functions"]:
            headers[record["path"]].append((function["span"][0], function["span"][1], function["name"]))
    for path, find in set(edits):
        if path in headers and (at := place(path, find)) >= 0:
            out |= {(path, name) for start, end, name in headers[path] if start <= at < end}
    for record in records:
        for function in record["functions"]:
            if record["path"] in mutated or f"{record['path']}::{function['fn']}" in explained or f"{record['path']}::{function['name']}" in explained:
                out.add((record["path"], function["name"]))
    return out


# ---------------------------------------------------------------- Lean

LEAN_COMMENT = re.compile(r"--[^\n]*|/-|\"(?:\\.|[^\"\\])*\"")
LEAN_EDGE = re.compile(r"/-|-/")
LEAN_WORDS = re.compile(
    r"^[ \t]*(?:(?P<scope>namespace|section|noncomputable section|end|mutual)\b[ \t]*(?P<named>[\w.«»']*)"
    r"|(?:@\[[^\]\n]*\]\s*)*(?:(?:private|protected|noncomputable|nonrec|partial|unsafe|scoped|local|public)\s+)*"
    r"(?P<kind>theorem|lemma|def|abbrev|instance|structure|class|inductive|axiom|opaque)\s+(?P<name>[^\s:({\[⦃]+))", re.M)
LEAN_NEXT = re.compile(r"^(?:(?:theorem|lemma|def|abbrev|instance|structure|class|inductive|axiom|opaque|end|namespace|section|example"
                       r"|variable|open|private|protected|noncomputable|set_option|attribute|mutual|local|scoped|omit|include"
                       r"|deriving|public)\b|@\[|#)", re.M)
LEAN_TOKEN = re.compile(r"[A-Za-z_α-ωΑ-Ωℓ𝓤][\w'.!?α-ωΑ-Ω₀-₉ᵢⱼₐ-ₜ]*|\d+|:=|<->|->|=>|\S")
LEAN_OPEN, LEAN_CLOSE = "([{⟨⦃", ")]}⟩⦄"
LEAN_OPERATORS = {"=", "↔", "≤", "≥", "→", "∧", "∨", "<", ">", "≠", "->", "<->", "∈", "∣", "≃", "¬", "∀", "∃", "fun", "if", "let", ",", "|",
                  "$", "<|", "match", "⊆", "≡", "∘", "▸"}
CONTEXTUAL = re.compile(r"\b(?:assumption|simp_all|omega|grind|aesop|tauto|trivial|contradiction|decide|linarith|nlinarith|positivity|exact\?|subst_vars|bv_omega)\b"
                        r"|\[[^\]]*\*[^\]]*\]|at \*|‹")
MARKER = re.compile(r"^[ \t]*// lean-link: ([\w:]+)(?: = ([\w.'«»]+))?[ \t]*$", re.M)
BINDING = re.compile(r"^-- verus: (\S+) (\w+)", re.M)


def lean_code(text):
    """The Lean source with its comments and strings blanked, offsets kept."""
    out, at = [], 0
    while found := LEAN_COMMENT.search(text, at):
        out.append(text[at:found.start()])
        end = found.end()
        if found[0] == "/-":
            depth = 1
            while depth and (edge := LEAN_EDGE.search(text, end)):
                depth, end = depth + (1 if edge[0] == "/-" else -1), edge.end()
            end = len(text) if depth else end
        out.append(re.sub(r"[^\n]", " ", text[found.start():end]))
        at = end
    return "".join(out) + text[at:]


def lean_statement(text):
    """`(binders, conclusion, proof)` of a declaration, from the text after its name."""
    window = 600
    while True:
        out = _statement(text, [(found[0], found.start(), found.end()) for found in LEAN_TOKEN.finditer(text, 0, window)])
        if out or window >= len(text):
            return out or ([], [], "")
        window *= 4


def _statement(text, tokens):
    """The same from the first tokens, or None when they end before the statement does."""
    binders, index = [], 0
    if tokens and tokens[0][0].startswith(".{"):
        index = 1
    while index < len(tokens) and tokens[index][0] != ":" and tokens[index][0] != ":=":
        word = tokens[index][0]
        if word in LEAN_OPEN:
            depth, start = 0, index
            while index < len(tokens):
                depth += (tokens[index][0] in LEAN_OPEN) - (tokens[index][0] in LEAN_CLOSE)
                index += 1
                if depth == 0:
                    break
            binders.append((word, [token for token, _, _ in tokens[start + 1:index - 1]]))
        elif word == "|" or word == "where":
            return binders, [], text[tokens[index][1]:]
        else:
            binders.append(("(", [word]))
            index += 1
    conclusion, depth, start = [], 0, index + 1
    if index < len(tokens) and tokens[index][0] == ":=":
        return binders, [], text[tokens[index][2]:]
    let = 0
    for place in range(start, len(tokens)):
        word = tokens[place][0]
        depth += (word in LEAN_OPEN) - (word in LEAN_CLOSE)
        if depth == 0 and word in ("let", "have"):
            let += 1
        if depth == 0 and word == ":=" and let:
            let -= 1
        elif depth == 0 and word == ":=" or depth == 0 and word == "|" and tokens[place - 1][0] not in ("∣",) and text[:tokens[place][1]].rstrip(" ").endswith("\n"):
            return binders, conclusion, text[tokens[place][1 if word == "|" else 2]:]
        conclusion.append(word)
    return None


def lean_simple(tokens):
    while len(tokens) > 1 and tokens[0] == "(":
        depth = 0
        for index, word in enumerate(tokens):
            depth += (word in LEAN_OPEN) - (word in LEAN_CLOSE)
            if depth == 0:
                break
        if index != len(tokens) - 1:
            break
        tokens = tokens[1:-1]
    return tokens


def lean_split(tokens, separators):
    parts, current, depth = [], [], 0
    for word in tokens:
        depth += (word in LEAN_OPEN) - (word in LEAN_CLOSE)
        if depth == 0 and word in separators:
            parts.append(current)
            current = []
        else:
            current.append(word)
    return parts + [current]


def lean_vacuous(name, conclusion, hypotheses):
    """Why the statement says nothing, or None."""
    goal = lean_simple(conclusion)
    while goal[:1] == ["∀"] and "," in goal:
        parts = lean_split(goal, {","})
        goal = lean_simple(goal[len(parts[0]) + 1:])
    arrows = lean_split(goal, {"→", "->"})
    premises = [lean_simple(part) for part in arrows[:-1]]
    goal = lean_simple(arrows[-1])
    if goal == ["True"]:
        return "proves `True`"
    if ["False"] in premises or ["False"] in hypotheses:
        return "assumes `False`"
    if len(goal) > 0 and goal in premises + hypotheses:
        return "concludes one of its own hypotheses"
    for operator in ("=", "↔", "≤", "≥", "<->") if "refl" not in name.lower() else ():
        parts = lean_split(goal, {operator})
        if len(parts) == 2 and parts[0] and lean_simple(parts[0]) == lean_simple(parts[1]) and not any(word in LEAN_OPERATORS for word in parts[0]):
            return "compares a term with itself"
    return None


def named_binders(binders):
    """`(name, type, explicit)` of each named binder, in order."""
    out = []
    for bracket, tokens in binders:
        if bracket == "[" or ":" not in tokens:
            continue
        at = tokens.index(":")
        kind = tokens[at + 1:]
        if ":=" in kind:
            kind = kind[:kind.index(":=")]
        out += [(name, kind, bracket == "(") for name in tokens[:at]]
    return out


def mentions(name, tokens):
    return any(token == name or token.startswith(name + ".") for token in tokens)


def ignored(binders, statement, proof):
    """The explicit parameters that the statement does not speak of. A hypothesis may serve the proof alone."""
    listed, out = named_binders(binders), []
    for place, (name, kind, explicit) in enumerate(listed):
        if not explicit:
            continue
        rest = [token for _, other, _ in listed[place + 1:] for token in other] + statement
        if name.startswith("_"):
            if name == "_" or not mentions(name, rest):
                out.append(name)
            continue
        if mentions(name, rest):
            continue
        hypothesis = any(word in LEAN_OPERATORS for word in kind) or any(mentions(other, kind) for other, _, _ in listed)
        if hypothesis and (proof is None or CONTEXTUAL.search(proof) or re.search(rf"(?<![\w.]){re.escape(name)}(?![\w'])", proof)):
            continue
        out.append(name)
    return out


def lean(path, text):
    """The findings of one Lean file and the definitions that a marker may name."""
    blank = lean_code(text)
    scopes, declarations, findings = [], {}, []
    bound = {}
    for found in BINDING.finditer(text):
        bound[found.start()] = found
    marks = sorted(bound)
    entries = list(LEAN_WORDS.finditer(blank))
    for place, found in enumerate(entries):
        if found["scope"]:
            if found["scope"] == "end":
                if scopes:
                    scopes.pop()
            else:
                scopes.append(found["named"] if found["scope"] == "namespace" else "")
            continue
        kind, name = found["kind"], found["name"]
        if kind in ("structure", "class", "inductive", "instance", "axiom", "opaque"):
            continue
        qualified = ".".join([*(scope for scope in scopes if scope), name])
        stop = LEAN_NEXT.search(blank, found.end())
        end = stop.start() if stop else len(blank)
        body = blank[found.end():end]
        line = blank.count("\n", 0, found.start("name")) + 1
        if kind in ("theorem", "lemma"):
            binders, conclusion, proof = lean_statement(body)
            hypotheses = [lean_simple(type_) for _, type_, _ in named_binders(binders)]
            if why := lean_vacuous(name, conclusion, hypotheses):
                findings.append((name, line, why))
            if name.split(".")[-1].startswith("link_"):
                if unused := ignored(binders, conclusion, proof):
                    findings.append((name, line, f"ignores {', '.join(f'`{one}`' for one in unused)}"))
                words = [word for part in (conclusion, *(type_ for _, type_, _ in named_binders(binders))) for word in part]
                declarations[qualified] = ("link", line, words)
            continue
        declarations[qualified] = ("def", line, body)
        near = bisect.bisect_right(marks, found.start()) - 1
        previous = entries[place - 1].end() if place else 0
        if near >= 0 and marks[near] >= previous:
            if why := definition(body):
                findings.append((name, line, why))
    return {"path": path, "findings": findings, "declarations": declarations}


def definition(body):
    """Why a definition behind a marker says less than its signature, or None."""
    binders, kind, value = lean_statement(body)
    if not value.strip():
        return None
    tokens = LEAN_TOKEN.findall(value)
    if lean_simple(tokens) == ["True"]:
        return "is `True`"
    if tokens[:1] == ["|"]:
        return None
    unused = ignored(binders, kind + tokens, None)
    return f"ignores {', '.join(f'`{one}`' for one in unused)}" if unused else None


def markers(path, text):
    """`(area, function, target, line)` of each lean-link marker above a function."""
    out = []
    for found in MARKER.finditer(text):
        after = re.compile(r"(?:\s*(?://[^\n]*|#!?\[[^\n]*(?:\n(?![ \t]*(?:pub|fn|open|closed|spec|const|struct|enum|type)\b)[^\n]*)*?\]))*").match(text, found.end())
        item = re.compile(rf"\s*(?:{QUALIFIER})*fn\s+(\w+)").match(text, after.end())
        if item:
            out.append((found[1], item[1], found[2], text.count("\n", 0, found.start()) + 1))
    return out


# ---------------------------------------------------------------- the audit

def read_one(argument):
    path, root = argument
    text = (Path(root) / path).read_text(encoding="utf-8")
    if path.endswith(".lean"):
        if not LEAN_WORDS.search(text):
            return None
        return lean(path, text)
    out = rust(path, text) if "verus" in text else {"path": path, "functions": [], "trusted": [], "constant": {}}
    out["markers"] = markers(path, text) if "lean-link:" in text else []
    out["kept"] = text if out["functions"] else ""
    return out


def tracked(root):
    listing = subprocess.check_output(["git", "ls-files", "-z", "--", "*.rs", "*.lean", "verification/*.json"], cwd=root)
    paths = [path.decode() for path in listing.split(b"\0") if path]
    return [path for path in paths if not UNREAD.search(path) and (Path(root) / path).is_file()]


def promises(function):
    """Whether an executable function with a checked body has a contract that a control can break."""
    contract = function["contract"]
    return bool((contract.get("ensures") or contract.get("returns")) and function["mode"] == "exec" and function["body"]
                and not function["trusted"])


def judge(records, leans, registered):
    """Every finding: `(hazard, path, item, line, why)`."""
    out, texts = [], {record["path"]: record["kept"] for record in records if record["kept"]}
    shown = exercised(records, texts, registered)
    for record in records:
        path = record["path"]
        for function in record["functions"]:
            out += [(hazard, path, function["name"], function["line"], why)
                    for hazard, why in judge_function(path, function, record["constant"])]
            if promises(function) and (path, function["name"]) not in shown:
                out.append(("control", path, function["name"], function["line"], "no control breaks its promise"))
        out += [("trust", path, name, line, kind) for name, kind, line in record["trusted"]]
    definitions, links = {}, defaultdict(set)
    for record in leans:
        out += [("lean", record["path"], name, line, why) for name, line, why in record["findings"]]
        area = re.search(r"/areas/(\w+)/", record["path"])
        for name, (kind, line, body) in record["declarations"].items():
            if kind == "def":
                definitions[name] = (record["path"], line, body)
            elif area:
                links[area[1], name.split(".")[-1]].add((record["path"], line, tuple(body)))
    targets = set()
    for record in records:
        for scope, function, target, line in record["markers"]:
            for path, at, words in links.get((scope.split("::")[0], f"link_{function}"), ()):
                named = [word for word in words if word == function or not (target or "").endswith(word)]
                if not any(function in word.split(".") for word in named):
                    out.append(("lean", path, f"link_{function}", at, f"does not name `{function}`"))
            if target in definitions and target not in targets:
                targets.add(target)
                path, at, body = definitions[target]
                if why := definition(body):
                    out.append(("lean", path, target.split(".")[-1], at, f"{why}, and a lean-link names it"))
    return sorted(set(out))


def read(root, suffixes):
    """What `read_one` makes of each tracked source with one of `suffixes`, and the text of each file of controls."""
    paths = tracked(root)
    jsons = {path: (Path(root) / path).read_text(encoding="utf-8") for path in paths
             if path.endswith("area.json") or path.endswith("/controls.json") and "/link/" not in path or path.endswith(("in_place_controls.json", "/in_place.json"))}
    sources = [(path, str(root)) for path in paths if path.endswith(suffixes)]
    sources.sort(key=lambda one: -os.path.getsize(Path(root) / one[0]))
    with ProcessPoolExecutor(min(8, os.cpu_count() or 1)) as pool:
        return [record for record in pool.map(read_one, sources, chunksize=24) if record], jsons


def broken(root):
    """`(line, name)` of each executable function whose contract a control breaks, by path."""
    records, jsons = read(root, (".rs",))
    texts = {record["path"]: record["kept"] for record in records if record["kept"]}
    shown = exercised(records, texts, controls(jsons))
    return {record["path"]: [(function["line"], function["fn"]) for function in record["functions"]
                             if promises(function) and (record["path"], function["name"]) in shown]
            for record in records if record["functions"]}


def trusted_sites(root):
    """`(path, item, line, kind)` of everything that a Rust source takes as given."""
    return sorted({(record["path"], name, line, kind) for record in read(root, (".rs",))[0]
                   for name, kind, line in record["trusted"]})


def scan(root=ROOT):
    """Every finding of a tree, and how many functions promise something."""
    read_, jsons = read(root, (".rs", ".lean"))
    records = sorted((record for record in read_ if "functions" in record), key=lambda one: one["path"])
    if not any(record["functions"] for record in records) or not jsons:
        raise SystemExit("vacuity audit: no contract or no control was read")
    promised = {(record["path"], function["name"]) for record in records for function in record["functions"] if promises(function)}
    return judge(records, [record for record in read_ if "findings" in record], controls(jsons)), len(promised)


def register(text):
    rows = list(csv.DictReader(io.StringIO(text), delimiter="\t", quoting=csv.QUOTE_NONE))
    if rows and tuple(rows[0]) != COLUMNS:
        raise SystemExit(f"vacuity audit: the register's columns are {', '.join(COLUMNS)}")
    return rows


def spelled(name):
    """An item as one word of the register."""
    return re.sub(r"\s+", "", name)


def render(rows):
    ordered = sorted(rows, key=lambda row: (HAZARDS.index(row["hazard"]), row["path"], row["verdict"], row["basis"], row["reason"], row["items"]))
    return "\n".join(["\t".join(COLUMNS), *("\t".join(row[column] for column in COLUMNS) for row in ordered)]) + "\n"


def refusals(findings, rows, root=ROOT):
    """`(refused, paid)`: what the register does not explain, and the owed items that are gone."""
    found = {(hazard, path, spelled(item)) for hazard, path, item, _, _ in findings}
    explained, refused, paid, documents = set(), [], [], {}
    for row in rows:
        where = f"{REGISTER.name}: {row['hazard']} {row['path']}"
        if row["hazard"] not in HAZARDS or row["verdict"] not in VERDICTS or not row["items"] or not (row["reason"] or "").strip():
            refused.append(f"{where}: a row needs a hazard, a verdict, its items and a reason")
            continue
        if row["hazard"] == "trust":
            document, _, text = row["basis"].partition("#")
            if document not in documents:
                file = Path(root) / document
                documents[document] = file.read_text(encoding="utf-8") if document and file.is_file() else None
            if not text or documents[document] is None or text not in documents[document]:
                refused.append(f"{where}: its basis `{row['basis']}` is not in a document")
        for item in row["items"].split(" "):
            key = (row["hazard"], row["path"], item)
            if key in explained:
                refused.append(f"{where}: `{item}` has two rows")
            explained.add(key)
            if key not in found:
                if row["verdict"] == "owed":
                    paid.append(key)
                else:
                    refused.append(f"{where}: `{item}` is accepted and no longer found")
    for hazard, path, item, line, why in findings:
        if (hazard, path, spelled(item)) not in explained:
            refused.append(f"{path}:{line}: {hazard}: `{item}`: {why}")
    return refused, paid


def summed(findings, rows, refused):
    """What `--check` says first. An owed contract holds of every body like one without a row, so it is counted beside it."""
    found = {(hazard, path, spelled(item)) for hazard, path, item, _, _ in findings}
    owed = found & {(row["hazard"], row["path"], item) for row in rows if row["verdict"] == "owed" for item in row["items"].split(" ")}
    return f"{len(refused) + len(owed)} refusals: {len(owed)} owed by a row, {len(refused)} that no row explains"


def owe(findings, rows):
    """The rows with each `control` finding that none of them accepts or explains in its own words owed."""
    plain = "No negative control breaks the promise yet."
    kept = [row for row in rows if row["hazard"] != "control" or row["verdict"] == "accepted" or row["reason"] != plain]
    explained = {(row["path"], item) for row in kept if row["hazard"] == "control" for item in row["items"].split(" ")}
    owed = defaultdict(set)
    for hazard, path, item, _, _ in findings:
        if hazard == "control" and (path, spelled(item)) not in explained:
            owed[path].add(spelled(item))
    return kept + [dict(zip(COLUMNS, ("control", path, "owed", " ".join(sorted(items)), "", plain))) for path, items in owed.items()]


def crate(path):
    """The crate, proof area or Lean package that a file belongs to."""
    parts = path.split("/")
    if parts[0] == "verification":
        if "units" in parts:
            return "/".join(parts[:parts.index("units")])
        return "/".join(parts[:-1][:5])
    return "/".join(parts[:parts.index("src")]) or "." if "src" in parts else "/".join(parts[:-1]) or "."


def table(findings, verdicts, key):
    counts, open_ = defaultdict(Counter), Counter()
    for hazard, path, item, _, _ in {(h, p, spelled(i), 0, "") for h, p, i, _, _ in findings}:
        group = key(hazard, path)
        counts[group][hazard] += 1
        open_[group] += verdicts.get((hazard, path, item)) != "accepted"
    return counts, open_


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--summary", action="store_true", help="count the findings by hazard and verdict (the default)")
    parser.add_argument("--by-crate", action="store_true", help="count them by crate, proof area or Lean package")
    parser.add_argument("--check", action="store_true", help="refuse a finding that the register does not explain")
    parser.add_argument("--json", action="store_true", help="print every finding with its verdict")
    parser.add_argument("--prune", action="store_true", help="drop the owed items that are no longer found")
    parser.add_argument("--owe", action="store_true", help="write the owed `control` rows anew")
    parser.add_argument("--hazard", choices=HAZARDS, action="append", help="with --json, --summary or --by-crate: only this one")
    parser.add_argument("--path", default="", help="with --json, --summary or --by-crate: only files under this prefix")
    arguments = parser.parse_args()
    findings, promised = scan()
    rows = register(REGISTER.read_text(encoding="utf-8")) if REGISTER.is_file() else []
    if arguments.owe:
        rows = owe(findings, rows)
        REGISTER.write_text(render(rows), encoding="utf-8")
        if not (arguments.check or arguments.prune):
            return 0
    if arguments.check or arguments.prune:
        refused, paid = refusals(findings, rows)
        if arguments.prune and paid:
            for row in rows:
                row["items"] = " ".join(item for item in row["items"].split(" ") if (row["hazard"], row["path"], item) not in set(paid))
            REGISTER.write_text(render([row for row in rows if row["items"]]), encoding="utf-8")
            print(f"{len(paid)} paid items were dropped")
        elif paid:
            print(f"{len(paid)} owed items were paid: run --prune")
        if arguments.check:
            print(summed(findings, rows, refused), *refused, sep="\n")
        return 1 if refused and arguments.check else 0
    verdicts = {(row["hazard"], row["path"], item): row["verdict"] for row in rows for item in row["items"].split(" ")}
    findings = [one for one in findings if one[1].startswith(arguments.path) and (not arguments.hazard or one[0] in arguments.hazard)]
    if arguments.json:
        json.dump([{"hazard": hazard, "path": path, "line": line, "item": item, "why": why, "crate": crate(path),
                    "verdict": verdicts.get((hazard, path, spelled(item)), "unregistered")}
                   for hazard, path, item, line, why in findings], sys.stdout, indent=1, ensure_ascii=False)
        print()
        return 0
    if arguments.by_crate:
        counts, open_ = table(findings, verdicts, lambda hazard, path: crate(path))
        print("\t".join(("crate", *HAZARDS, "not accepted")))
        for group in sorted(counts, key=lambda one: (-open_[one], one)):
            print("\t".join((group, *(str(counts[group][hazard]) for hazard in HAZARDS), str(open_[group]))))
        return 0
    counts = Counter((hazard, verdicts.get((hazard, path, item), "unregistered"))
                     for hazard, path, item in {(hazard, path, spelled(item)) for hazard, path, item, _, _ in findings})
    print("\t".join(("hazard", *VERDICTS, "unregistered")))
    for hazard in HAZARDS:
        print("\t".join((hazard, *(str(counts[hazard, verdict]) for verdict in (*VERDICTS, "unregistered")))))
    if not arguments.hazard and not arguments.path:
        uncontrolled = sum(count for (hazard, _), count in counts.items() if hazard == "control")
        print(f"{promised - uncontrolled} of {promised} executable functions that promise something have a control that breaks the promise")
    return 0


if __name__ == "__main__":
    sys.exit(main())
