#!/usr/bin/env python3
"""Derive the production proof census from source.

Every production Rust function with a body and every enum (a decision-bearing
type) gets exactly one status:

  verified      a Verus contract on the shipped code, in a module that some Verus area
                verifies (a module that its flags leave out is only assumed), or
                in a Cargo Verus crate with registered body controls, when the crate's
                recorded run names the function and no file of the crate changed since
  linked        registered against a Lean reference (generated or proved equal),
                or a composition unit whose semantic law is named in the scope file
  glue          makes no decision, judged only by glue.py from the syntax tree and the
                types and paths of the source (scope `mechanical_glue`): a body of
                projection, construction and forwarding whose every callee resolves to
                covered code or to a listed decision-free library operation
                A call from RTDB into Logkeeper counts only by RTDB's own contract for it, and
                Logkeeper's own census answers for what stands behind it
  trusted       an explicit TCB entry: external_body, admit() or assume( in the body,
                a contract for a function of another crate (external_fn_specification),
                or a trusted scope entry
  open          decides something and is not yet covered. A function under verifier::external
                is open whatever contract it states: Verus does not read it, so nothing about
                it is proved and nothing is assumed. A type that is only named to Verus
                (external_type_specification) is no function: vacuity_audit.py lists it.
                Also a method whose trait states a contract, in an impl that Verus does not read:
                verified code that is generic in the trait relies on the contract, and nothing
                checks this body. It is never glue, however plain the body is
  schedule      order and time, which no proof of ours covers (`order_of`, and glue.py): a select,
                a timeout, a spawn, a poll, a guard held across an await, or a second durable
                write. It is not covered, also when its steps are proved. The basis names the
                model or the cancellation test of its order (scope `schedule`), or says "none".
                In an open function only the text is read, which does not see a second write
  shell         a reviewed shell: census-classified.tsv records the review, but
                glue.py rejects its body (in scope, not covered). Also the port of a plan
                over methods that are not covered: glue.py holds its names, without a review
  out-of-scope  a scope entry or test code, with its reason, or a function that
                census-test-only.tsv names and that no release build contains (scope
                `never_shipped`): release_gate.py reads its `cfg` gate and refuses the
                entry without one

The column `planted` counts the verified and linked functions whose contract a registered control
breaks, by the rule of vacuity_audit.py. That each control is refused as it says, only its run shows.
Glue has no contract, so it is never in this number.

The column `assumed_own` counts what verified code assumes of our own code: the open functions of the last
kind. A second line under census-units.tsv counts the trust that stands in no row, since a row is a function of
a shipped file: each axiom, `external_body` and `assume_specification`.

The scan is a pure source inventory: it reads files and runs no compiler,
prover or test. The same engine serves RTDB and Logkeeper; each
repository supplies its own scope file (`census-scope.json`) and manual
classifications (`census-classified.tsv`) beside this script.

  census.py                 rewrite census.tsv and census-units.tsv
  census.py --check         fail if the committed tables differ from source
  census.py --items [PATH]  print one row per item (optionally under PATH)
  census.py --why PATH      say what keeps each open function under PATH from being glue
  census.py --score         print the scoreboard line
  census.py --score --report-drift
                            the same, and every entry that no longer fits the source: an in-place
                            control's edit, or a function that a composition law covers. Without
                            the flag such entries stop the census, which names all of them

What a run reads of each file, and its answer, are kept in `.cache/census-v1` (census_cache.py),
under the content of every input. `--no-cache` neither reads nor writes there. A file that git
ignores is no input.
"""

from __future__ import annotations

import argparse
import ast
import csv
import gc
import io
import json
import pickle
import re
import subprocess
import sys
import tomllib
from bisect import bisect_left
from collections import Counter, defaultdict
from functools import lru_cache, partial
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from census_cache import Results, Sources, engine_digest, identities  # noqa: E402  (same directory)
from glue import PORT_BASIS, STEPS_PROVED, certify  # noqa: E402  (same directory)
try:  # only a repository with a list of functions for tests has it
    import release_gate  # noqa: E402  (same directory)
except ModuleNotFoundError:
    release_gate = None
from rust_ast import read_tree  # noqa: E402  (same directory)
import premises  # noqa: E402  (same directory)
sys.path.append(str(HERE.parent))  # RTDB has the audit one directory up
import vacuity_audit  # noqa: E402
AUDIT = tuple(Path(vacuity_audit.__file__).with_name(name) for name in ("vacuity_audit.py", "unsafe_sites.py"))
# The runner's own reading of an area: its module tree, and the modules that its flags verify.
RUNNER = next(folder for folder in (HERE.parent, HERE / "verus", HERE.parent / "verus")
              if (folder / "control_scope.py").is_file())
sys.path.append(str(RUNNER))
from control_scope import Harness, Layout, layout, rust_texts  # noqa: E402

# `type` declarations decide nothing: listed, but outside both numerator and denominator.
STATUSES = ("verified", "linked", "glue", "trusted", "open", "schedule", "shell", "out-of-scope", "type")
# A review records a shell that decides something. It never covers one, and nothing is
# labelled glue by hand: glue.py alone says what is glue.
SHELL_BASIS = "reviewed shell: "
MANUAL = {"shell", "trusted", "out-of-scope"}
# A package that a rule of the repository keeps out of every production build. Its functions keep their status, on a
# line of their own: they are no part of the shipped total, neither covered nor open.
UNSHIPPED = "not-shipped"
TIERS = {"kernel", "composition", "out-of-scope", "trusted", UNSHIPPED}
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
# A contract that an area mounts and hands to its callers, in a module that no area verifies or
# in code that a Verus build does not see.
EXTERNAL_BASIS = "verifier::external: Verus does not read it"
ASSUMED_BASIS = "contract assumed: mounted, but no area verifies it"
UNUSED_LINK = "linked to an unused definition"
# An impl without a Verus attribute: Verus passes over it in silence.
UNREAD_IMPL = "contract of its trait, in an impl that Verus does not read"
# Its status until glue.py is done: neither covered nor to be judged. Then it is open.
ASSUMED_OWN = "assumed of our own code"
# Open whatever the body looks like: no review and no glue rule takes such a function.
HELD_OPEN = "held open"
# Whether Verus reads such a contract at all is unknown until a run names its function.
UNNAMED_IN_PLACE = "contract that no in-place run of this source names"
UNCHECKED_BODY = re.compile(r"\bproof\s*\{[^{}]*(?<![.\w])(?:admit\s*\(\s*\)|assume\s*\()")
PATH_ATTR = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')
INCLUDE = re.compile(r'\binclude!\s*\(\s*"([^"]+)"\s*\)')
OWNERS = ("release_gate.py",) if release_gate else ()
# How far the audit's line of a function may lie from the census's.
NEAR = 3
MOD_DECL = re.compile(r"\bmod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;")


# ---------------------------------------------------------------- lexing

# What hides code: comments, raw strings, strings and char literals, in the order Rust reads them.
OPAQUE = re.compile(r"""
    //[^\n]*
  | (?P<block>/\*)
  | (?<!\w)(?:br|rb|r)(?P<raw>\#*)"
  | "(?P<str>(?:[^"\\]|\\.)*+)
  | '(?P<char>\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|[^\n])|[^\\'\n])'
""", re.X | re.S)
COMMENT_EDGE = re.compile(r"/\*|\*/")
INK = re.compile(r"[^\n]+")


@lru_cache(maxsize=2)  # one file is blanked by more than one reader in a row
def blank(source: str) -> str:
    """Replace comments and the contents of string and char literals with spaces.

    Newlines and every other offset are preserved, so positions in the result
    are positions in the source. Quotes stay so `extern "C"` remains a token.
    """
    out, done, n = [], 0, len(source)
    m = OPAQUE.search(source)
    while m:
        kind, end = m.lastgroup, m.end()
        if kind is None:
            a, b = m.start(), end
        elif kind == "block":
            a, depth = m.start(), 1
            while depth:
                edge = COMMENT_EDGE.search(source, end)
                if edge is None:
                    end = n
                    break
                depth, end = depth + (1 if edge.group() == "/*" else -1), edge.end()
            b = end
        elif kind == "raw":
            close = '"' + m.group("raw")
            a, b = end, source.find(close, end)
            b = n if b < 0 else b
            end = b + len(close)
        elif kind == "str":
            a, b = m.span("str")
            b = n if end >= n or source[end] != '"' else b
            end = b + 1
        else:
            a, b = m.span("char")
        out.append(source[done:a])
        hidden = source[a:b]
        out.append(INK.sub(lambda ink: " " * len(ink.group()), hidden) if "\n" in hidden else " " * len(hidden))
        done = b
        m = OPAQUE.search(source, end) if end < n else None
    out.append(source[done:])
    return "".join(out)


BRACKET = re.compile(r"[(){}\[\];]")
PAIRS = {"{": "}", "(": ")", "[": "]"}


@lru_cache(maxsize=16)
def brackets(code: str) -> tuple[list[int], dict[int, int]]:
    """Where the brackets and semicolons of `code` are, and the partner of each bracket. No
    bracket has a partner unless all of them pair up."""
    at, partner, stack = [], {}, []
    whole = True
    for m in BRACKET.finditer(code):
        j, c = m.start(), m.group()
        at.append(j)
        if c in PAIRS:
            stack.append(j)
        elif c != ";" and whole:
            if stack and PAIRS[code[stack[-1]]] == c:
                partner[j] = stack.pop()
                partner[partner[j]] = j
            else:
                whole = False
    return at, partner if whole and not stack else {}


def matching(code: str, pos: int) -> int:
    """Index of the bracket closing the one at `pos` (or len(code) - 1)."""
    at, partner = brackets(code)
    if code[pos:pos + 1] in PAIRS and pos in partner:
        return partner[pos]
    stack = []
    for i in range(bisect_left(at, pos), len(at)):
        c = code[at[i]]
        if c in PAIRS:
            stack.append(PAIRS[c])
        elif c != ";":
            if stack and stack[-1] == c:
                stack.pop()
                if not stack:
                    return at[i]
            elif not stack:
                return at[i]
    return len(code) - 1


def item_end(code: str, pos: int) -> tuple[int, int]:
    """From `pos`, find the item's body: (open brace, close brace) or (-1, end at `;`)."""
    at, partner = brackets(code)
    depth, i = 0, bisect_left(at, pos)
    while i < len(at):
        j = at[i]
        c = code[j]
        if c in "([":
            if depth == 0 and partner:  # nothing inside a bracket ends the item
                i = bisect_left(at, partner[j], i) + 1
                continue
            depth += 1
        elif c in ")]":
            depth -= 1
        elif depth <= 0 and c == "{":
            return j, matching(code, j)
        elif depth <= 0 and c == ";":
            return -1, j
        i += 1
    return -1, len(code) - 1


def before_space(code: str, k: int) -> int:
    """The end of the text before `k`, without the white space it ends in."""
    width = 64
    while k > 0:
        start = max(0, k - width)
        if kept := len(code[start:k].rstrip()):
            return start + kept
        k, width = start, width * 4
    return 0


def opening(code: str, k: int) -> int:
    """Index of the bracket that the one at `k` closes, counting only its own kind, or -1."""
    if (a := brackets(code)[1].get(k)) is not None:
        return a
    close = code[k]
    start = "[" if close == "]" else "("
    depth = 0
    for a in range(k, -1, -1):
        if code[a] == close:
            depth += 1
        elif code[a] == start:
            depth -= 1
            if depth == 0:
                return a
    return -1


def attributes_before(code: str, pos: int) -> tuple[int, str]:
    """Skip modifiers and attributes before an item keyword; return (start, attribute text)."""
    j = pos
    attrs: list[str] = []
    while True:
        k = before_space(code, j)
        if k == 0:
            return k, " ".join(attrs)
        prev = code[k - 1]
        if prev == "]":
            b = opening(code, k - 1) - 1
            if b >= 0 and code[b] == "!":
                b -= 1
            if b >= 0 and code[b] == "#":
                attrs.append(code[b:k])
                j = b
                continue
            return k, " ".join(attrs)
        if prev == ")":
            a = opening(code, k - 1)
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
        if prev in "{};,(<>=&|":
            return k, " ".join(attrs)
        m = re.search(r"[A-Za-z_][A-Za-z0-9_]*$", code[max(0, k - 40):k])
        if m and m.group(0) in MODIFIERS:
            j = k - len(m.group(0))
            continue
        return k, " ".join(attrs)


@lru_cache(maxsize=4096)
def spelled(text: str) -> frozenset[str]:
    return frozenset(re.findall(r"[A-Za-z_]+", re.sub(r"#!?\[[^\]]*\]", " ", text))) & MODIFIERS


def modifiers_before(code: str, start: int, pos: int) -> frozenset[str]:
    return spelled(code[start:pos])


# ---------------------------------------------------------------- order and time

ORDER = (
    ("selects", re.compile(r"\bselect(?:_biased)?!|(?<![.\w])select(?:_all|_ok)?\s*\(")),
    ("has a timeout", re.compile(r"(?<![.\w])timeout(?:_at)?\s*\(|\.timeout\s*\([^()]*(?:\([^()]*\)[^()]*)*\)\s*\.await")),
    ("spawns", re.compile(r"(?<!\w)spawn(?:_blocking|_local|_on)?\s*\(|\bJoinSet\b")),
    ("polls", re.compile(r"\bpoll_fn\s*\(|\.(?:try_)?poll(?:_\w+)?\s*\(")),
)
TAKES_GUARD = (r"\.(?:(?:try_)?(?:lock|read|write)(?:_owned|_arc)?\s*\(\s*\)"
               r"|(?:try_)?acquire(?:_many)?(?:_owned)?\s*\([^()]*\))")
OPENED = r"(?:\s*(?:\.await|\?|\.unwrap\(\)|\.expect\([^()]*\)|\.unwrap_or_else\([^()]*\)|\.map_err\([^;]*?\)))*\s*"
GUARD = re.compile(rf"\blet\s+(?:\w+\s*\(\s*)?(?:mut\s+)?(\w+)\s*\)?\s*(?::[^=;]+)?=[^;{{}}]*?{TAKES_GUARD}{OPENED}(?:;|\belse\b)")
GUARDED_BLOCK = re.compile(rf"\b(?:match|(?:if|while)\s+let\b[^=;{{}}]*=|for\b[^;{{}}]*?\bin\b)[^;{{}}]*?{TAKES_GUARD}[^;{{}}]*\{{")


def order_of(name: str, body: str) -> str | None:
    """Why the order of a function is not proved, by the text of its body, without its comments and
    strings. A function of ours with such a name counts too: this only ever takes from the count."""
    if name == "poll" or name.startswith("poll_"):
        return "polls"
    for why, pattern in ORDER:
        if pattern.search(body):
            return why
    if ".await" not in body:
        return None
    for m in GUARD.finditer(body):
        depth, end = 0, m.end()
        for end in range(m.end(), len(body)):
            depth += (body[end] == "{") - (body[end] == "}")
            if depth < 0:
                break
        held = re.split(rf"\bdrop\s*\(\s*{m[1]}\s*\)", body[m.end():end])[0]
        if ".await" in held:
            return "holds a guard across an await"
    for m in GUARDED_BLOCK.finditer(body):
        if ".await" in body[m.end():matching(body, m.end() - 1)]:
            return "holds a guard across an await"
    return None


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


@lru_cache(maxsize=4096)
def is_test_attr(attrs: str) -> bool:
    return gated(attrs, "test") or bool(re.search(r"#\[\s*(?:[a-z_]+::)*test\b", attrs))


@lru_cache(maxsize=4096)
def is_ghost_attr(attrs: str) -> bool:
    return gated(attrs, "verus_keep_ghost") or gated(attrs, "verus_verify")


@lru_cache(maxsize=4096)
def is_external_attr(attrs: str) -> bool:
    """Whether Verus is told to pass over the item."""
    return bool(re.search(r"(?:\bverifier\s*(?:::|\()|\bverus_verify\s*\()\s*external\b", attrs))


@lru_cache(maxsize=4096)
def is_trusted_attr(attrs: str) -> bool:
    """Whether Verus takes the item's contract as given."""
    return bool(re.search(r"\bexternal_body\b|\bexternal_fn_specification\b", attrs))


def impl_trait(code: str, pos: int) -> str:
    """The last path segment of the trait an `impl` at `pos` implements, or ''."""
    head = code[pos:code.find("{", pos)] if code.find("{", pos) >= 0 else ""
    m = re.search(r"([A-Za-z_][A-Za-z0-9_]*)\s*(?:<[^{}]*>)?\s+for\b", head)
    return m.group(1) if m else ""


def hidden_from_verus(tree: Layout) -> list[tuple[int, int]]:
    """The parts of a file that a Verus build does not compile: under a `cfg` that is false there,
    or in a `macro_rules!`."""
    source, hidden = tree.source, []
    for index, word in enumerate(source.words):
        inner = word == "#" and source.word(index + 1) == "!"
        group = index + 2 if inner else index + 1
        if word == "macro_rules" and source.word(index + 1) == "!" and index + 3 in source.pairs:
            first, last = index, source.pairs[index + 3]
        elif (word == "#" and source.word(group) == "[" and source.word(group + 1) == "cfg"
              and group + 2 in source.pairs
              and source.configuration(group + 3, source.pairs[group + 2], True) is False):
            # An inner attribute speaks for its whole file.
            first, last = index, len(source.words) - 1 if inner else source.item_end(index, len(source.words)) - 1
        else:
            continue
        hidden.append((source.tokens[first].start, source.tokens[last].end))
    return hidden


def trait_contracts(code: str, inside) -> tuple[dict[str, list[str]], list[tuple[int, int, str]], list[tuple[int, int, str]]]:
    """The traits of a file, each with the methods whose contract it declares, and the impls of a trait as
    (start, end, trait): those that Verus reads, and those without any Verus attribute. Verus checks each of
    the first against the trait's contract and passes over each of the second in silence."""
    declares: dict[str, set[str]] = defaultdict(set)
    impls, unread = [], []
    for m in re.finditer(r"\b(trait|impl)\b", code):
        trait = impl_trait(code, m.end()) if m[1] == "impl" else ""
        if m[1] == "impl" and not trait:
            continue
        start, attrs = attributes_before(code, m.start())
        if trait and code[max(start - 400, 0):start].rstrip()[-1:] not in ("", "}", "{", ";", "]"):
            continue  # a type in a signature
        within = any(r.verus for r in inside(m.start()))
        brace, end = item_end(code, m.end())
        if brace < 0:
            continue
        if trait:
            if within or re.search(r"\bverus_verify\b", attrs):
                impls.append((brace, end, trait))
            elif not re.search(r"\bverifier\b", attrs):
                unread.append((brace, end, trait))
            continue
        if not (name := re.match(r"\s*([A-Za-z_]\w*)", code[m.end():])):
            continue
        # The trait counts without a contract too: it can share its name with one of another crate.
        methods = declares[name[1]]
        for fn in FN.finditer(code, brace, end) if "verus" in code else ():
            at, said = attributes_before(code, fn.start())
            if modifiers_before(code, at, fn.start()) & {"spec", "proof"}:
                continue
            body, stop = item_end(code, fn.end())
            signature = code[fn.end():body if body >= 0 else stop]
            if re.search(r"verus_spec\s*\(", said) and CONTRACT.search(said) or within and CONTRACT.search(signature):
                methods.add(fn[1])
    return {name: sorted(methods) for name, methods in declares.items()}, impls, unread


def scan(text: str, impl_contracts: dict | None = None) -> dict:
    """`impl_contracts` maps an attribute macro that emits its impl inside `verus!`
    to {trait: [methods whose contract the trait declares]}."""
    code = blank(text)
    head = code[:4000]
    file_test = bool(re.search(r"#!\[\s*cfg\s*\(\s*test\s*\)\s*\]", head))
    file_ghost = bool(re.search(r"#!\[\s*cfg\s*\(\s*verus_keep_ghost\s*\)\s*\]", head))
    file_external = any(is_external_attr(m[0]) for m in re.finditer(r"#!\[[^\]]*\]", head))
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

    declares, implementing, passed_over = trait_contracts(code, inside)

    items = []
    ghostly, unchecked = "verus_keep_ghost" in code, "admit" in code or "assume" in code
    for kind, pattern in (("fn", FN), ("enum", ENUM)):
        line, counted = 1, 0
        for m in pattern.finditer(code):
            line, counted = line + code.count("\n", counted, m.start()), m.start()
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
            if kind == "fn" and is_test_attr(attrs):
                regions.append(Region(brace, end, test=True))  # what a test declares in its body is not shipped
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
            body = code[brace:end] if brace >= 0 and (ghostly or unchecked) else ""
            items.append({
                "kind": kind,
                "name": m.group(1),
                "line": line,
                "test": file_test or is_test_attr(attrs) or any(r.test for r in around),
                "external": file_external or is_external_attr(attrs) or any(r.external for r in around),
                "trusted": is_trusted_attr(attrs),
                "unchecked": bool(UNCHECKED_BODY.search(body)) and kind == "fn",
                "divergent": kind == "fn" and bool(SHIPPED_ONLY.search(body)),
                "contract": contract,
                "async": "async" in mods,
                "of": next((trait for a, b, trait in implementing if a < m.start() < b), None) if kind == "fn" else None,
                "unread": next((trait for a, b, trait in passed_over if a < m.start() < b), None)
                if kind == "fn" and not contract and "verus" not in attrs else None,
                "order": order_of(m.group(1), code[brace:end]) if kind == "fn" else None,
                "at": m.start(),
            })
    if "verus" in code:
        tree = layout(text)
        hidden = hidden_from_verus(tree)
        for item in items:  # its inline modules within the file, or None where Verus sees no such item
            unseen = any(first <= item["at"] < last for first, last in hidden)
            item["inside"] = None if unseen else tree.inline(item["at"])
    return {"items": items, "gated_mods": gated_mods, "declares": declares}


# The parts of a file's record in `census_cache.Sources`, each made from its text alone.
SCAN, TREE, NAMES, MOUNTS, GATES, PREMISES = range(6)


def read_source(macros: tuple[str, ...], impl_contracts: dict | None, text: str) -> tuple[bytes, ...]:
    """Everything the census reads in one Rust file."""
    names = frozenset(FN.findall(blank(text)))
    said = blank_keep_strings(text)
    scanned = scan(text, impl_contracts)
    mounts = PATH_ATTR.findall(said) + INCLUDE.findall(said)
    return tuple(pickle.dumps(part, protocol=5) for part in (
        scanned, read_tree(text, macros), names, mounts,
        release_gate.gates_in(text, sys.modules[__name__]) if release_gate else None, read_premises(text, scanned["items"])))


def read_premises(text: str, items: list[dict] = ()) -> dict | None:
    """What a file says of the types that its contracts hold for."""
    code = blank(text)
    return premises.read(code, item_end, [(i["at"], i["line"], i["name"], attributes_before(code, i["at"])[1])
                                          for i in items if i["kind"] == "fn" and i["contract"] and not i["test"]],
                         [(i["at"], item_end(code, i["at"])[1]) for i in items if i["kind"] == "fn" and i["test"]])


# ---------------------------------------------------------------- repository model

def gate_keys(directory: str) -> list[str]:
    """The files whose module holds everything in `directory`, nearest first."""
    out = []
    for parent in (Path(directory), *Path(directory).parents):
        if str(parent) == ".":
            break
        out += [str(parent.with_suffix(".rs")), str(parent / "mod.rs")]
    return out


class Repo:
    def __init__(self, root: Path, scope_path: Path):
        self.root = root
        self.scope = json.loads(scope_path.read_text())
        self.crates: dict[str, str] = {}
        self.engine: str | None = None
        self.known: Sources | None = None
        self.report_drift = False
        self.drifted: list[str] = []  # the entries that no longer fit the source
        self.units = sorted(self.scope["units"], key=lambda u: -len(u["prefix"]))
        for unit in self.units:
            if unit["tier"] not in TIERS:
                raise SystemExit(f"census-scope.json: unknown tier {unit['tier']!r} for {unit['prefix']}")
            if unit["tier"] != "kernel" and not unit.get("reason"):
                raise SystemExit(f"census-scope.json: {unit['prefix']} needs a reason")
            if unit["tier"] == UNSHIPPED:
                self.forbidden(unit)

    def forbidden(self, unit: dict) -> None:
        """The rule that keeps the package of `unit` out of production names that very package."""
        rule = unit.get("rule") or {}
        manifest, source = self.root / unit["prefix"] / "Cargo.toml", self.root / rule.get("file", "")
        package = tomllib.loads(manifest.read_text())["package"]["name"] if manifest.is_file() else None
        said = {word.value for node in (ast.parse(source.read_text()).body if source.is_file() else ())
                if isinstance(node, ast.Assign) and [t.id for t in node.targets if isinstance(t, ast.Name)] == [rule.get("list")]
                for word in ast.walk(node.value) if isinstance(word, ast.Constant)}
        if not package or package not in said:
            raise SystemExit(f"census-scope.json: {unit['prefix']} is {UNSHIPPED}, and no rule that it names forbids the package")

    def git_files(self, *patterns: str) -> list[str]:
        out = subprocess.check_output(["git", "ls-files", "-z", "--", *patterns], cwd=self.root, text=True)
        return sorted(p for p in out.split("\0") if p and (self.root / p).is_file())

    def production(self) -> list[str]:
        excluded = tuple(self.scope.get("exclude", []))
        return [p for p in self.git_files("*.rs") if not p.startswith(excluded)]

    def keep(self) -> None:
        """Keep what is read of the sources, and whole answers, in `.cache/census-v1`."""
        own = ("census.py", "census_cache.py", "glue.py", "premises.py", "rust_ast.py", *OWNERS, "census-scope.json")
        self.engine = engine_digest(*(HERE / name for name in own),
                                    *AUDIT, RUNNER / "control_scope.py", RUNNER / "mutants.py")

    def inputs(self) -> list[tuple[str, str]]:
        """The identity of every file that an answer can depend on, and which sources git tracks: only those count."""
        written = {str((HERE / name).relative_to(self.root)) for name in ("census.tsv", "census-units.tsv")}
        builds = self.scope.get("never_shipped", {}).get("release_builds", [])
        found = identities(self.root, "*.rs", "*Cargo.toml", "verification", *builds)
        tracked = "\0".join(self.git_files("*.rs"))
        return [("", tracked), *sorted(item for item in found.items() if item[0] not in written)]

    def sources(self, files: list[str]) -> Sources:
        """The records of `files`."""
        macros = tuple(sorted(self.scope.get("mechanical_glue", {}).get("macros", ())))
        read = partial(read_source, macros, self.scope.get("impl_contracts"))
        self.known = Sources(self.root, read, self.engine)
        self.known.prepare(files)
        return self.known

    def record(self, path: str, part: int):
        """One part of the record of `path`, or None when the census does not read that file."""
        return self.known.part(path, part) if self.known and path in self.known.blobs else None

    def check_schedule(self, ordered: dict, rows, scanned) -> None:
        """Each entry of the scope's `schedule` is of a schedule row and names a model in
        verification/tla, or a test function by its path."""
        found = {f"{r['path']}::{r['name']}" for r in rows if r["status"] == "schedule"}
        for entry, cover in ordered.items():
            if entry not in found:
                self.drifted.append(f"census-scope.json schedule: {entry} is no function of order and time")
            if not cover or set(cover) - {"model", "test"}:
                self.drifted.append(f"census-scope.json schedule: {entry} names no model and no test")
            model = self.root / "verification/tla" / cover.get("model", "")
            if "model" in cover and not (model.is_dir() or model.with_suffix(".tla").is_file()):
                self.drifted.append(f"census-scope.json schedule: {entry}: no model {cover['model']}")
            path, _, name = cover.get("test", "::").rpartition("::")
            if "test" in cover and not any(i["name"] == name and i["kind"] == "fn" for i in scanned.get(path, {"items": ()})["items"]):
                self.drifted.append(f"census-scope.json schedule: {entry}: no test {cover['test']}")

    def crate_of(self, path: str) -> str:
        directory = path.rpartition("/")[0]
        if directory not in self.crates:
            self.crates[directory] = self.find_crate(Path(directory))
        return self.crates[directory]

    def find_crate(self, parent: Path) -> str:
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

        A mounted file is not a verified one: `verifying` says which of its modules are.
        """
        self.verifying: dict[str, dict[tuple[str, ...], set[str]]] = defaultdict(lambda: defaultdict(set))
        # (file, function) -> the areas whose run fails unless the prover's report names it.
        self.required: dict[tuple[str, str], set[str]] = defaultdict(set)
        for root in self.scope.get("verus_areas", []):
            for manifest in sorted((self.root / root).glob("*/area.json")):
                data = json.loads(manifest.read_text())
                for unit in (data, *(data.get("units") or {}).values()):
                    for function, file in unit.get("required_functions", {}).items():
                        self.required[(file, function.rpartition("::")[2])].add(manifest.parent.name)
        if self.scope.get("verus_staging"):
            return self.staged_mounts()
        mounted: dict[str, set[str]] = defaultdict(set)
        real: dict[Path, tuple[Path, str] | None] = {}
        targets: dict[Path, list[Path]] = {}
        read = lru_cache(maxsize=None)(lambda source: source.read_text(errors="replace"))

        def resolved(path: Path) -> tuple[Path, str] | None:
            """A file of the repository, with its path there, or None."""
            if path not in real:
                source = path.resolve()
                inside = source.is_relative_to(self.root) and source.is_file()
                real[path] = (source, str(source.relative_to(self.root))) if inside else None
            return real[path]

        def mounts_of(source: Path, rel: str) -> list[Path]:
            if source not in targets:
                said = self.record(rel, MOUNTS)
                if said is None:
                    text = blank_keep_strings(source.read_text(errors="replace"))
                    said = PATH_ATTR.findall(text) + INCLUDE.findall(text)
                targets[source] = [source.parent / target for target in said]
            return targets[source]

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
                    found = resolved(pending.pop())
                    if found is None or found[0] in seen:
                        continue
                    source, rel = found
                    seen.add(source)
                    if not rel.startswith("verification/"):
                        mounted[rel].add(area)
                    pending += mounts_of(source, rel)
                texts = {str(source.relative_to(self.root)): source for source in seen}
                for unit in units.values():
                    self.verify(area, unit.get("harness", f"{root}/{area}/proof.rs"),
                                {rel: read(source) for rel, source in texts.items()}, unit.get("flags", []))
        return mounted

    def verify(self, area: str, harness: str, texts: dict[str, str], flags: list[str]) -> None:
        """Note in `verifying` the modules of each shipped file that a run of `harness` verifies: file ->
        inline modules within it -> areas. Verus takes the contracts of every other module as given."""
        tree = Harness(harness, texts, flags)
        for rel, places in tree.places.items():
            if rel.startswith("verification/"):
                continue
            for inside in {(), *tree.nested[rel]}:
                if any(tree.selects((*place, *inside)) for place in places):
                    self.verifying[rel][inside].add(area)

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
                    staged = graph.resolve_unit(self.root, area, unit, support, [])
                    self.verify(area, unit["harness"], rust_texts(staged), unit.get("flags", []))
                    for rel in staged:
                        if rel.endswith(".rs") and not rel.startswith("verification/"):
                            mounted[rel].add(area)
        return mounted

    def in_place_controlled(self) -> dict[str, tuple[str, frozenset[tuple[str, int]], int]]:
        """Cargo Verus crates (`[package.metadata.verus] verify = true`) with registered controls.

        The in-place registry must hold at least one body control on that crate's own
        files: the mutation must make the crate's own run fail the mutated function's
        postcondition. Of such a crate only the functions count that its run named. The
        runner beside the registry (`in_place.py`) keeps them, and says which record still
        fits the source. Maps the crate directory to the basis, the (file, line) of each
        named function, and how many functions an outdated record names.
        """
        entry = self.scope.get("in_place_controls")
        if not entry:
            return {}
        registry = json.loads((self.root / entry).read_text())
        runner = Path(entry).with_name("in_place.py")
        runs = self.module(str(runner)).recorded(self.root, self.root / runner.with_name("in_place_verified.json"))
        controlled: dict[str, tuple[str, frozenset[tuple[str, int]], int]] = {}
        for crate, entered in registry.get("crates", {}).items():
            # RTDB lists what a run must name beside the controls, and names the function of each.
            asked = entered.get("required")
            controls = entered if asked is None else entered.get("controls", {})
            manifest = self.root / crate / "Cargo.toml"
            if not manifest.is_file():
                raise SystemExit(f"{entry}: {crate} has no Cargo.toml")
            if not re.search(r"(?ms)^\[package\.metadata\.verus\]\s*\n[^\[]*?^verify\s*=\s*true\b",
                             manifest.read_text()):
                raise SystemExit(f"{entry}: {crate} has not opted into Cargo Verus")
            if not controls:  # nothing shows yet that its run can fail, so its functions stay open
                continue
            held = False
            for name, control in controls.items():
                if not control.get("file", "").startswith(crate + "/"):
                    raise SystemExit(f"{entry}: {name} mutates {control.get('file')} outside {crate}")
                for key in ("item", "declaration", "find") if asked is None else ("function", "find"):
                    if not control.get(key):
                        raise SystemExit(f"{entry}: {name} needs {key}")
                if not isinstance(control.get("replace"), str) or control["replace"] == control["find"]:
                    raise SystemExit(f"{entry}: {name} needs a replace that differs from its find")
                path = self.root / control["file"]
                text = path.read_text() if path.is_file() else ""
                if asked is not None:
                    if control["function"] not in asked or control["find"] not in text:
                        self.drifted.append(f"{entry}: {name} names no required function, or its text is gone")
                        continue
                    held = True
                    continue
                if not re.search(rf"\bfn\s+{re.escape(control['declaration'])}\b", text):
                    self.drifted.append(
                        f"{entry}: {name} declaration {control['declaration']} is not in {control['file']}")
                    continue
                if graph := self.graph():
                    try:  # the runner's own edit: `find` once within the declaration
                        graph.mutate_source(text, control)
                    except ValueError as error:
                        self.drifted.append(f"{entry}: {name}: {error}")
                        continue
                held = True
            if held:  # a drifted control shows nothing about its crate
                controlled[crate] = (f"cargo-verus {crate}", *runs.get(crate, (frozenset(), 0)))
        if self.drifted and not self.report_drift:
            raise SystemExit("\n".join(self.drifted))
        return controlled

    def module(self, entry: str):
        """The Python owner a scope entry names, imported from its own directory."""
        path = (self.root / entry).resolve()
        sys.path.insert(0, str(path.parent))
        try:
            return __import__(path.stem)
        finally:
            sys.path.pop(0)

    def hidden_from_areas(self) -> frozenset[tuple[str, int]]:
        """The (file, line) of each contract that a gate leaves out of every area, mounted or not."""
        entry = self.scope.get("in_place_controls")
        if not entry:
            return frozenset()
        return self.module(str(Path(entry).with_name("in_place.py"))).hidden_from_areas(self.root)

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
        stale, models, named = [], [], {}
        for source, function in getattr(self, "registrations", []):
            if source.startswith("verification/"):
                models.append((source, function))
                continue
            if source not in named:
                names = self.record(source, NAMES)
                if names is None and (file := self.root / source).is_file():
                    names = FN.findall(blank(file.read_text(errors="replace")))
                named[source] = names or ()
            if function.rsplit("::", 1)[-1] not in named[source]:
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

    def test_only(self) -> dict[tuple[str, str], tuple[str, str]]:
        """The functions that only tests, simulations or fuzzing have: (path, item) -> (gate, reason)."""
        path = HERE / "census-test-only.tsv"
        out: dict[tuple[str, str], tuple[str, str]] = {}
        if not path.is_file():
            return out
        with path.open(newline="") as f:
            for row in csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE):
                key = (row["path"], row["item"])
                if key in out or not (row["gate"] or "").strip() or not (row["reason"] or "").strip():
                    raise SystemExit(f"census-test-only.tsv: {row['path']} {row['item']}: "
                                     "one row for each function, with its gate and a reason")
                out[key] = (row["gate"], row["reason"])
        return out

    def release_gates(self, files: list[str]) -> "release_gate.Gates":
        """The gates of the source, once nothing that is released selects a feature of `never_shipped`."""
        said = self.scope.get("never_shipped", {})
        never = release_gate.Never(said)
        for manifest in self.git_files("Cargo.toml", "*/Cargo.toml", "*/*/Cargo.toml"):
            if self.unit_rule(manifest)["tier"] in ("out-of-scope", UNSHIPPED):
                continue
            for how in release_gate.selected((self.root / manifest).read_text(), never):
                raise SystemExit(f"{manifest}: {how}, which census-scope.json calls never shipped")
        for script in said.get("release_builds", []):
            for line in release_gate.commands((self.root / script).read_text(), never):
                raise SystemExit(f"{script}: a release build selects a feature that is never shipped: {line}")
        return release_gate.Gates(files, self.root, never, sys.modules[__name__],
                                  partial(self.record, part=GATES) if self.known else None)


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
    """The rows of the census, and the classifications that no open item needs."""
    collecting = gc.isenabled()
    gc.disable()  # millions of tokens and types live to the end, and none is a cycle to free
    try:
        return take_census(repo)
    finally:
        if collecting:
            gc.enable()


def take_census(repo: Repo):
    files = repo.production()
    sources = repo.sources(files)
    mounted = repo.mounts()
    controlled, gated = repo.in_place_controlled(), repo.hidden_from_areas()
    repo.outdated = sum(run[2] for run in controlled.values())
    marked = repo.test_only()
    gates = repo.release_gates(files) if marked else None
    used_marks: set[tuple[str, str]] = set()
    linked = repo.links()
    # A link counts only when some theorem uses its Lean definition (scope `lean_reach`).
    unused = repo.unused_links(linked)
    manual = repo.manual()
    used_manual: set[tuple[str, str]] = set()
    scanned = {}
    gated_files: dict[str, str] = {}
    for path in files:
        scanned[path] = sources.part(path, SCAN)
        for name, why in scanned[path]["gated_mods"].items():
            for target in resolve_gated(path, name):
                gated_files[str(Path(target))] = why
    # A trait of one name in two files could be either, so it gives no contract.
    declared: dict[str, list] = defaultdict(list)
    traits: dict[str, list[tuple[str, list[str]]]] = defaultdict(list)
    for path in files:
        for trait, methods in scanned[path]["declares"].items():
            traits[trait].append((repo.crate_of(path), methods))
            if methods:
                declared[trait].append(methods)

    def relied_on(path: str, item: dict) -> bool:
        """Whether the trait of this unread impl states a contract for the method. A trait of the impl's own
        crate is meant before one of the same name elsewhere. Of several, one with the contract is enough."""
        named = traits.get(item.get("unread") or "", [])
        own = [methods for crate, methods in named if crate == repo.crate_of(path)]
        return any(item["name"] in methods for methods in own or [methods for _, methods in named])

    # A gated module gates every file below it.
    holders: dict[str, list[str]] = {}

    def gate_of(path: str) -> str | None:
        if path in gated_files:
            return gated_files[path]
        directory = path.rpartition("/")[0]
        if directory not in holders:
            holders[directory] = [key for key in gate_keys(directory) if key in gated_files]
        return next((gated_files[key] for key in holders[directory]), None)

    told = {path: said for path in files if (said := sources.part(path, PREMISES))}
    ungiven = premises.ungiven({path: said for path, said in told.items() if not path_is_test(path) and gate_of(path) != "test"},
                               repo.crate_of)
    unmet = premises.unmet(
        repo.root, HERE / premises.LAWS, repo.scope.get("verus_areas", []), repo.scope.get("in_place_controls"), told, repo.crate_of,
        lambda path: read_premises((repo.root / path).read_text()) if (repo.root / path).is_file() else None, repo.drifted)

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
            # The areas that verify this function, and do not only take its contract as given.
            checking = (sorted(repo.verifying.get(path, {}).get(item.get("inside", ()), ()))
                        if item["kind"] == "fn" else [])
            proving = checking if item["contract"] and (path, item["line"]) not in gated else []
            if not proving and len(given := declared.get(item.get("of"), [])) == 1 and name in given[0]:
                # The contract stands in the trait. It counts where an area requires that the
                # prover's report names this function, since nothing in its own text would show
                # that Verus read it.
                proving = [area for area in checking if area in repo.required.get(key, ())]
            if file_test or item["test"]:
                status, basis = "out-of-scope", "test code"
            elif rule["tier"] == "out-of-scope":
                status, basis = "out-of-scope", rule["reason"]
            elif item["kind"] == "enum":
                status, basis = "type", "type declaration"
            elif rule["tier"] == "trusted":
                status, basis = "trusted", rule["reason"]
            elif item["external"] or gate == "external":
                status, basis = "open", EXTERNAL_BASIS
            elif item["trusted"] or item["unchecked"]:
                status = "trusted"
                basis = "admit/assume in body" if item["unchecked"] else "contract taken as given"
            elif item.get("divergent") and item["contract"]:
                status, basis = "open", TWIN_BASIS
            elif key in linked and key not in unused and checking:
                # Verus shows that the body is the definition that the link translates.
                status, basis = "linked", linked[key]
            elif ((path, name + "_spec") in linked and (path, name + "_spec") not in unused
                  and proving):
                # The exec function's contract equates it with the registered spec.
                status, basis = "linked", linked[(path, name + "_spec")]
            elif (key in unused and item["kind"] == "fn") or (
                    (path, name + "_spec") in unused and proving):
                # Its contract or link equates it with a Lean definition no theorem uses:
                # a transliteration that constrains nothing.
                status, basis = "open", UNUSED_LINK
            elif proving:
                status, basis = "verified", ",".join(proving)
            elif (item["contract"] and (run := controlled.get(repo.crate_of(path)))
                  and (path, item["line"]) in run[1]):
                status, basis = "verified", run[0]
            elif rule["tier"] == "composition":
                law = rule.get("law")
                status, basis = ("linked", f"composition law {law}") if law else ("open", "composition: law owed")
            else:
                status = "open"
                if item["contract"] and repo.crate_of(path) in controlled:
                    basis = UNNAMED_IN_PLACE
                elif areas and item["contract"]:
                    basis = ASSUMED_BASIS
                elif areas:
                    basis = "mounted without its own contract"
                elif item["contract"]:
                    basis = "contract not mounted by any area"
                else:
                    basis = "-"
            reviewed = None
            if status in ("verified", "linked") and (path, item["line"], name) in unmet:
                status, basis = HELD_OPEN, premises.UNMET
            elif status in ("verified", "linked") and (path, item["line"], name) in ungiven:
                status, basis = HELD_OPEN, premises.UNGIVEN
            shut = (gates.of_item(path, item["line"], name)
                    if key in marked and item["kind"] == "fn" and status != "out-of-scope" else [])
            if shut:
                # Another function of the same name without such a gate stays in scope.
                gate, why = marked[key]
                if " and ".join(shut) != gate:
                    raise SystemExit(f"census-test-only.tsv: {path} {name}: the source has the gate "
                                     f"{' and '.join(shut)!r}, not {gate!r}")
                used_marks.add(key)
                status, basis = "out-of-scope", f"in no release build, {gate}: {why}"
            stepped = status in ("verified", "linked") and item.get("async") and item.get("order")
            if stepped:  # a contract says what holds once the function answers, and no more
                status, basis = "schedule", item["order"] + STEPS_PROVED
            if status == "open":
                for probe in (key, (path, "*")):
                    if probe in manual:
                        status, basis = manual[probe]
                        used_manual.add(probe)
                        break
                if status == "shell":
                    status, reviewed = "open", basis  # glue.py may still certify it
                if status == "open" and relied_on(path, item):
                    status, basis, reviewed = HELD_OPEN, UNREAD_IMPL, None
            rows.append({
                "path": path, "line": item["line"], "kind": item["kind"], "name": name,
                "unit": repo.crate_of(path), "tier": "test" if basis == "test code" and rule["tier"] != UNSHIPPED else rule["tier"],
                "status": status, "basis": basis, "item": item, "reviewed": reviewed,
                **({"stepped": True, "order": item["order"]} if stepped else {}),
            })
    stale = sorted(set(manual) - used_manual)
    for path, name in sorted(set(marked) - used_marks):
        raise SystemExit(f"census-test-only.tsv: {path} {name}: no function in scope has this name and a gate "
                         "that keeps it out of every release build")
    stale = sorted(set(manual) - used_manual)
    if repo.scope.get("mechanical_glue"):
        certify(rows, repo.scope["mechanical_glue"], repo.root, files,
                [u["prefix"] for u in repo.units if u["tier"] == "trusted"], partial(sources.part, number=TREE))
    ordered = repo.scope.get("schedule", {})
    for r in rows:
        order = r["kind"] == "fn" and r["item"].get("order")
        if r["status"] == "open" and order and r["basis"] not in (EXTERNAL_BASIS, TWIN_BASIS, UNUSED_LINK, ASSUMED_BASIS,
                                                               UNNAMED_IN_PLACE):
            r["status"], r["order"] = "schedule", order
            r["basis"] = f"{order}; and it decides: {r.get('reason') or r['basis']}"
        if r["status"] == "schedule":
            r["cover"] = ordered.get(f"{r['path']}::{r['name']}", {})
            r["basis"] += "; order covered by " + (" and ".join(f"{k} {v}" for k, v in sorted(r["cover"].items())) or "none")
    for r in rows:
        if r["status"] == HELD_OPEN:
            r["status"], r["reason"] = "open", r["basis"]
    repo.check_schedule(ordered, rows, scanned)
    if repo.drifted and not repo.report_drift:
        raise SystemExit("\n".join(repo.drifted))
    certified, needed = set(), set()
    for r in rows:
        if r["status"] == "open" and r.get("port") and r.get("reviewed") is None:
            r["status"], r["basis"] = "shell", PORT_BASIS
        if r.get("reviewed") is None:
            continue
        # A review is found by its item, or by "*" for its whole file.
        entry = next(e for e in ((r["path"], r["name"]), (r["path"], "*")) if e in manual)
        if r["status"] == "glue" or r.get("stepped"):
            certified.add(entry)
        elif r["status"] == "schedule":
            needed.add(entry)  # what the review says of its decisions still holds
        elif r["status"] == "open":
            r["status"], r["basis"] = "shell", SHELL_BASIS + r["reviewed"]
            needed.add(entry)
    # Several functions of a file can share a name: the review stays while one needs it.
    stale += sorted(certified - needed)
    mark_broken(rows, vacuity_audit.broken(repo.root))
    return rows, stale


def mark_broken(rows, broken) -> None:
    """Say of each proved function whether a control breaks its contract, by the audit's own rule. The audit
    counts the line of a function after its attributes, so the two agree within a few lines."""
    for r in rows:
        if r["status"] in ("verified", "linked") and r["kind"] == "fn":
            r["broken"] = any(name == r["name"] and abs(line - r["line"]) <= NEAR for line, name in broken.get(r["path"], ()))


# ---------------------------------------------------------------- tables

def tally(rows):
    c = Counter(r["status"] for r in rows)
    return [c[s] for s in STATUSES]


def score(counts) -> tuple[int, int, float]:
    by = dict(zip(STATUSES, counts))
    covered = by["verified"] + by["linked"] + by["glue"]
    in_scope = sum(counts) - by["out-of-scope"] - by["type"]
    return covered, in_scope, (100.0 * covered / in_scope if in_scope else 0.0)


def shipped(rows) -> list:
    return [r for r in rows if r["tier"] != UNSHIPPED]


def unshipped_board(rows) -> str:
    """The packages that no production build may hold, counted apart."""
    apart = [r for r in rows if r["tier"] == UNSHIPPED]
    counts = tally(apart)
    covered, in_scope, _ = score(counts)
    return (f"beside the total, in packages that a rule keeps out of every production build "
            f"({', '.join(sorted({r['unit'] for r in apart})) or 'none'}): {in_scope} functions, covered {covered}, "
            f"open {dict(zip(STATUSES, counts))['open']}")


def strict(rows) -> tuple[int, str]:
    """How many functions have a contract that a planted error breaks, and their part of what is in scope."""
    found, (_, in_scope, _) = sum(r.get("broken", False) for r in rows), score(tally(rows))
    return found, f"{100.0 * found / in_scope:.2f}" if in_scope else "-"


def assumed(rows) -> int:
    """How many methods of our own code have a contract that a proof relies on and nothing checks."""
    return sum(r["basis"] == UNREAD_IMPL for r in rows)


def trust_line(root: Path) -> str:
    """What the proofs take as given beside the rows, found by the audit's own reader of a source."""
    by = defaultdict(set)
    for path, name, line, kind in vacuity_audit.trusted_sites(root):
        by[kind, path.startswith("verification/")].add((path, name, line))
    bodies, shipped_bodies = by["external_body", True], by["external_body", False]
    return (f"trust that is in no row: axioms {len(by['axiom fn', False]) + len(by['axiom fn', True])} "
            f"(in shipped files {len(by['axiom fn', False])}, in files of the proofs {len(by['axiom fn', True])}); "
            f"external bodies in shipped files {len(shipped_bodies)}; "
            f"external bodies in stand-ins {len(bodies)}, in {len({path for path, _, _ in bodies})} files; "
            f"assumed contracts of library functions "
            f"{len(by['assume_specification', False]) + len(by['assume_specification', True])}")


def scoreboard(name: str, rows, issues=None, outdated: int = 0) -> str:
    everything, rows = rows, shipped(rows)
    counts = tally(rows)
    covered, in_scope, pct = score(counts)
    by = dict(zip(STATUSES, counts))
    kernel = [r for r in rows if r["tier"] == "kernel"]
    kc, ki, kp = score(tally(kernel))
    # Two numbers beside the strict one. A reviewed shell is no decision left to prove, so it
    # leaves the first denominator; the second says how much rests on a review and no proof.
    deciding = in_scope - by["shell"]
    return (f"{name}: covered {covered}/{in_scope} in scope = {pct:.2f}% "
            f"[contract with a planted error {strict(rows)[0]}/{in_scope} = {strict(rows)[1]}%; "
            f"decisions covered {covered}/{deciding} = {100.0 * covered / deciding if deciding else 0.0:.2f}%; "
            f"shells reviewed {by['shell']}/{in_scope} = {100.0 * by['shell'] / in_scope if in_scope else 0.0:.2f}%] "
            f"(verified {by['verified']}, linked {by['linked']}, glue {by['glue']}; "
            f"trusted {by['trusted']}, open {by['open']}, schedule {by['schedule']}, reviewed shell {by['shell']}; "
            f"out of scope {by['out-of-scope']}; "
            f"types {by['type']}); kernel tier {kc}/{ki} = {kp:.2f}%; "
            f"Verus-only twins {sum(r['basis'] == TWIN_BASIS for r in rows)}; "
            f"unused links {sum(r['basis'] == UNUSED_LINK for r in rows)}; {order_board(rows)}; "
            f"{ASSUMED_OWN} {assumed(rows)}; "
            f"contracts for types that no law names {sum(r['basis'] == premises.UNMET for r in rows)}; "
            f"contracts on arguments that not every caller gives {sum(r['basis'] == premises.UNGIVEN for r in rows)}; "
            f"in-place contracts that no run names {sum(r['basis'] == UNNAMED_IN_PLACE for r in rows)}, "
            f"named by a run of older source {outdated}"
            + f"; contracts only assumed {sum(r['basis'] == ASSUMED_BASIS for r in rows)}"
            + (f"; stale Link registrations {len(issues[0])}, on Verus models {len(issues[1])}" if issues else "")
            + f"; {unshipped_board(everything)}")


def order_board(rows) -> str:
    """The second number: the functions of which order and time are left, and what covers them."""
    found = [r for r in rows if r["status"] == "schedule"]
    by = Counter("modelled" if "model" in r["cover"] else "tested" if "test" in r["cover"] else "none" for r in found)
    return (f"order and time {len(found)} (modelled {by['modelled']}, only tested {by['tested']}, none {by['none']}; "
            f"steps proved {sum(r.get('stepped', False) for r in found)})")


def render(rows, name: str, issues=None, outdated: int = 0, trust: str = "") -> tuple[str, str]:
    header = ["path", "unit", "tier", "items"] + list(STATUSES) + ["planted", "assumed_own", "areas"]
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
        w.writerow([path, rs[0]["unit"], "+".join(tiers), len(rs), *tally(rs), strict(rs)[0], assumed(rs), ";".join(areas) or "-"])
    by_unit = defaultdict(list)
    for r in rows:
        by_unit[(r["unit"], r["tier"] if r["tier"] != "test" else "-")].append(r)
    units = io.StringIO()
    w = csv.writer(units, delimiter="\t", lineterminator="\n")
    w.writerow(["unit", "tier", "items"] + list(STATUSES) + ["covered_pct", "planted", "planted_pct", "assumed_own"])
    merged = defaultdict(list)
    for (unit, _), rs in by_unit.items():
        merged[unit].extend(rs)
    for unit in sorted(merged):
        rs = merged[unit]
        tiers = sorted({r["tier"] for r in rs} - {"test"}) or ["test"]
        c, i, p = score(tally(rs))
        w.writerow([unit, "+".join(tiers), len(rs), *tally(rs), f"{p:.2f}" if i else "-", *strict(rs), assumed(rs)])
    total = shipped(rows)
    c, i, p = score(tally(total))
    w.writerow(["TOTAL", "-", len(total), *tally(total), f"{p:.2f}", *strict(total), assumed(total)])
    units.write(f"# {scoreboard(name, rows, issues, outdated)}\n# {trust}\n")
    return out.getvalue(), units.getvalue()


def summary(repo: Repo, name: str) -> dict:
    """Everything that the options of this script print, drifted controls included."""
    repo.report_drift = True
    rows, stale = census(repo)
    issues = repo.link_issues() if repo.registrations else None
    shown = ("path", "line", "kind", "name", "unit", "tier", "status", "basis", "reason")
    trust = trust_line(repo.root)
    return {"tables": render(rows, name, issues, repo.outdated, trust),
            "score": scoreboard(name, rows, issues, repo.outdated) + "\n" + trust, "stale": stale,
            "issues": issues, "drifted": repo.drifted,
            "rows": pickle.dumps([{k: r[k] for k in shown if k in r} for r in rows], protocol=5)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--items", nargs="?", const="", metavar="PATH")
    parser.add_argument("--why", metavar="PATH")
    parser.add_argument("--score", action="store_true")
    parser.add_argument("--report-drift", action="store_true")
    parser.add_argument("--no-cache", action="store_true")
    args = parser.parse_args(argv)
    gc.disable()  # for the whole run: a collection over a kept census takes seconds
    if args.report_drift and not args.score:
        parser.error("--report-drift goes with --score")
    scope_path = HERE / "census-scope.json"
    scope = json.loads(scope_path.read_text())
    root = (HERE / scope["root"]).resolve()
    repo = Repo(root, scope_path)
    if not args.no_cache:
        repo.keep()
    answer = Results(root, repo.engine).of("census", repo.inputs, lambda: summary(repo, scope["name"]))
    if answer["drifted"] and not args.report_drift:
        raise SystemExit("\n".join(answer["drifted"]))
    rows = pickle.loads(answer["rows"]) if args.items is not None or args.why is not None else ()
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
    if args.score:
        print(answer["score"])
        if args.report_drift:
            print(f"drifted entries: {len(answer['drifted'])}")
            for entry in answer["drifted"]:
                print(f"  {entry}")
        return 0
    (files_tsv, units_tsv), stale, issues = answer["tables"], answer["stale"], answer["issues"]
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
    print(answer["score"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
