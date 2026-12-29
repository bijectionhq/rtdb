#!/usr/bin/env python3
"""Find proof, control and inventory mistakes by reading, before a change lands.

    python3 verification/preflight.py             # what this branch touched
    python3 verification/preflight.py --all       # the whole repository
    python3 verification/preflight.py --json

It reads source text and starts no compiler, prover or solver, only Git. A
clean result says that none of the mistakes below was found. It never says that
a proof holds.

    control      a mutation finds its text exactly once, inside its declaration
    marker       a `lean-link` marker sits on a definition and names Lean that exists
    import       an imported or opened name of this repository exists
    lean-word    `meta`, `seal` or `unseal` is used as a plain name
    unknown      a core name such as `Nat.x` stands nowhere in the sources of the pinned Lean
    swallowed    inside `⟨a, b⟩`, `nomatch a` or `cases a` reads on over the comma
    deprecated   Lean 4.35 deprecates the name, and warnings are errors here
    spec-scope   `pub spec fn` lacks `open` or `closed`, or `open` shows a narrower name
    recursion    a recursive spec function has no `decreases`
    impl-mark    an `impl` holds a contract that Verus finds only under `verus_verify`
    ghost-arg    a `with Ghost(x)` argument has no type
    ghost-parse  `->0.1` or an unparenthesized `==> x matches P && q`
    twin         one function has a second body that only Verus sees
    census       a row of the census tables does not add up, or its table differs from `TOTAL`
    fuel         (advice) a recursive spec function is neither opaque nor revealed
    ...          and the rules of this repository, in `preflight_estate.py`

The core is shared with Logkeeper. `preflight_estate.py` owns the repository's
rules and the resolution of pinned sources.
"""

from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, replace
from functools import cache
import json
import os
from pathlib import Path
import pickle
import re
import subprocess
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
ADVICE = {"fuel", "ungiven"}


@dataclass(frozen=True, order=True)
class Finding:
    file: str
    line: int
    check: str
    message: str
    also: tuple[str, ...] = ()  # Other files whose edit can cause this finding.
    name: str = ""              # A Lean name that is missing: its removal causes this finding.


# Text.

def line_at(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def blank(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


LEAN_NOISE = re.compile(r"--[^\n]*|/-|\"(?:\\.|[^\"\\])*\"|(?<![\w'])'(?:\\[^\n]{1,8}?|[^\\'\n])'", re.S)
LEAN_NESTING = re.compile(r"/-|-/")


def mask_lean(text: str) -> str:
    """Blank comments, strings and characters. Offsets and lines stay."""
    out, at = [], 0
    while match := LEAN_NOISE.search(text, at):
        end = match.end()
        if match[0] == "/-":
            depth = 1
            while depth and (edge := LEAN_NESTING.search(text, end)):
                depth += 1 if edge[0] == "/-" else -1
                end = edge.end()
            if depth:
                end = len(text)
        out += text[at:match.start()], blank(text[match.start():end])
        at = end
    return "".join((*out, text[at:]))


RUST_NOISE = re.compile(
    r"//[^\n]*|/\*|b?r(?P<hashes>#*)\".*?\"(?P=hashes)|\"(?:\\.|[^\"\\])*\"|'(?:\\[^\n]{1,10}?|[^\\'\n])'", re.S)
RUST_NESTING = re.compile(r"/\*|\*/")


def mask_rust(text: str) -> str:
    out, at = [], 0
    while match := RUST_NOISE.search(text, at):
        end = match.end()
        if match[0] == "/*":
            depth = 1
            while depth and (edge := RUST_NESTING.search(text, end)):
                depth += 1 if edge[0] == "/*" else -1
                end = edge.end()
            if depth:
                end = len(text)
        out += text[at:match.start()], blank(text[match.start():end])
        at = end
    return "".join((*out, text[at:]))


BRACKET = re.compile(r"[][(){}]")


def closing(code: str, start: int) -> int:
    """The offset behind the bracket that closes the one at `start`."""
    depth = 0
    for match in BRACKET.finditer(code, start):
        depth += 1 if match[0] in "([{" else -1
        if not depth:
            return match.end()
    return len(code)


# Lean.

LEAN_MODIFIERS = {"private", "protected", "noncomputable", "public", "partial", "unsafe", "local", "scoped", "nonrec", "meta"}
LEAN_KINDS = {"def", "theorem", "lemma", "structure", "inductive", "abbrev", "class", "instance", "opaque", "axiom", "alias"}
# The first parts of the core names that a marker may name.
LEAN_CORE = {"Ordering", "Nat", "Int", "Bool", "List", "Option", "Prod", "Fin", "BitVec", "And", "Or", "Not", "Array", "String", "UInt64", "UInt8"}
CORE_NAME = re.compile(r"\b(?:Nat|Int|Bool|List|Option|Array|String|Fin|BitVec|Prod|Sum|Function|Classical|Decidable|Subtype|Char)"
                       r"\.[\w.'!?]*[\w'!?]")
GREEDY = re.compile(r"(?<![.\w])(?:nomatch|cases)[ \n]")
LEAN_BRACKET = re.compile(r"[][(){}⟨⟩,;\n]")
TYPE_KINDS = {"structure", "inductive", "class"}
LEAN_STARTS = LEAN_MODIFIERS | LEAN_KINDS | {"namespace", "section", "end", "import", "open", "mutual"}
LEAN_NAME = re.compile(r"\s*((?:«[^»]*»|[^\s:({\[⦃«,|])+)")
LEAN_MEMBER = re.compile(r"[ \t]*(?:\||(?:local |scoped |private |protected )?(?:syntax|macro|notation|elab|initialize|export|infix[lr]?|inductive)\b)")
LEAN_ATTRIBUTE = re.compile(r"\s*@\[[^\]]*\]")
LEAN_OPEN = re.compile(r"^[ \t]*open[ \t]+([\w.«»]+)[ \t]*\(([^)]*)\)", re.M)
LEAN_WORDS = re.compile(r"\b(?:meta|seal|unseal)\b(?!['»]|\.\w)")
META_COMMAND = re.compile(
    r"meta\s+(?:import|section|def|theorem|lemma|abbrev|instance|partial|unsafe|noncomputable|private|protected|"
    r"structure|inductive|class|opaque|initialize|builtin_initialize|if)\b|meta\s*:=\s*false")


@cache
def deprecated() -> dict[str, str]:
    rows = (HERE / "preflight_deprecated.tsv").read_text(encoding="utf-8").splitlines()
    return dict(row.split("\t") for row in rows if row and not row.startswith("#"))


@cache
def deprecated_heads() -> tuple[tuple[str, re.Pattern], ...]:
    """The first part of each deprecated name, as text to look for before a pattern runs."""
    heads = {name.partition(".")[0] + "." if "." in name else name for name in deprecated()}
    return tuple((head, re.compile(rf"\b{re.escape(head)}" + (r"[\w.'!?]+" if head.endswith(".") else r"(?![\w'!?])")))
                 for head in sorted(heads))


def unescaped(name: str) -> str:
    return name.replace("«", "").replace("»", "")


@dataclass(frozen=True)
class LeanFile:
    names: dict[str, str]           # Declared name to kind.
    spaces: tuple[str, ...]         # Namespaces that the file opens for declarations.
    imports: tuple[tuple[int, str], ...]
    core: tuple[tuple[str, int], ...]  # The core names that the file uses, each with its first line.
    opens: tuple[tuple[int, str, tuple[str, ...]], ...]


def lean_commands(code: str) -> LeanFile:
    names, spaces, imports, scopes = {}, set(), [], []
    for number, line in enumerate(code.split("\n"), 1):
        head = line.lstrip()
        while head.startswith("@[") and (attribute := LEAN_ATTRIBUTE.match(head)):
            head = head[attribute.end():].lstrip()
        word, _, rest = head.partition(" ")
        if word not in LEAN_STARTS:
            continue
        while word in LEAN_MODIFIERS:
            word, _, rest = rest.lstrip().partition(" ")
        if word == "import":
            target = rest.split()
            while target and target[0] in {"all", "public", "meta"}:
                target.pop(0)
            imports.extend((number, name) for name in target[:1])
        elif word == "namespace":
            scopes.append(unescaped(rest.strip()))
            spaces.add(".".join(filter(None, scopes)))
        elif word in {"section", "mutual"} and (word == "section" or not rest.strip()):
            scopes.append("")
        elif word == "end" and scopes and len(rest.split()) < 2:
            ended = unescaped(rest.strip())
            top = scopes.pop()
            # `end B` closes only the last part of `namespace A.B`.
            if ended and top.endswith("." + ended):
                scopes.append(top[:-len(ended) - 1])
        elif word in LEAN_KINDS and (match := LEAN_NAME.match(rest)):
            if word == "class" and match[1] == "inductive":
                match = LEAN_NAME.match(rest, match.end())
            if match:
                name = unescaped(match[1]).rstrip(".")
                name = name.removeprefix("_root_.") if name.startswith("_root_.") else ".".join(filter(None, (*scopes, name)))
                names[name] = word
    opens = tuple((line_at(code, match.start()), unescaped(match[1]), tuple(unescaped(match[2]).split()))
                  for match in LEAN_OPEN.finditer(code))
    return LeanFile(names, tuple(spaces), tuple(imports), (), opens)


def core_names(code: str) -> tuple[tuple[str, int], ...]:
    first = {}
    for match in CORE_NAME.finditer(code):
        if match[0] not in first and code[match.start() - 1:match.start()] != ".":
            first[match[0]] = match.start()
    return tuple((name, line_at(code, at)) for name, at in first.items())


def swallowed(code: str, at: int, one_line: bool) -> bool:
    """Whether a comma follows the term at `at`, before the `⟩` that holds both."""
    depth, comma = 0, False
    for match in LEAN_BRACKET.finditer(code, at):
        if match[0] in "([{⟨":
            depth += 1
        elif match[0] in ")]}⟩":
            if not depth:
                return comma and match[0] == "⟩"
            depth -= 1
        elif not depth and not comma:
            if match[0] == ",":
                # `cases x with | a => t, u` ends its terms before the comma.
                if one_line and re.search(r"\bwith\b|<;>|=>|\|", code[at:match.start()]):
                    return False
                comma = True
            elif match[0] == ";" or one_line:
                return False
    return False


def lean_findings(file: str, code: str) -> list[Finding]:
    found = []
    for match in GREEDY.finditer(code) if "⟨" in code else ():
        if swallowed(code, match.end(), match[0].startswith("cases")):
            word = match[0].strip()
            found.append(Finding(file, line_at(code, match.start()), "swallowed",
                                 f"`{word}` takes what stands behind the comma as one more term: write `({word} ...)`"))
    for match in LEAN_WORDS.finditer(code) if "meta" in code or "seal" in code else ():
        start = code.rfind("\n", 0, match.start()) + 1
        stop = code.find("\n", match.end())
        before, after = code[start:match.start()].rstrip(" "), code[match.end():stop if stop >= 0 else len(code)]
        if before[-1:] in {".", "«", "`", "'"}:
            continue
        # A constructor takes any word. A pattern does not.
        if before.endswith("|") and "=>" not in after:
            continue
        if match[0] == "meta" and META_COMMAND.match(code, match.start()):
            continue
        if match[0] != "meta" and before.strip() in {"", "local", "scoped"} and re.match(r" +[A-Za-z_«]", after):
            continue  # The command `seal f`.
        found.append(Finding(file, line_at(code, match.start()), "lean-word",
                             f"`{match[0]}` is a keyword of Lean 4.35: write «{match[0]}» or take another name"))
    old = deprecated()
    for head, pattern in deprecated_heads():
        for match in pattern.finditer(code) if head in code else ():
            if match[0] in old and code[match.start() - 1:match.start()] not in {".", "«", "'"}:
                new = old[match[0]]
                found.append(Finding(file, line_at(code, match.start()), "deprecated",
                                     f"`{match[0]}` is deprecated" + (f": use `{new}`" if new != "-" else "")))
    return found


# Rust under Verus.

SPEC = re.compile(
    r"(?P<vis>\bpub(?:\([^)]*\))?\s+)?(?P<mods>(?:(?:open|closed|uninterp|broadcast)(?:\([^)]*\))?\s+)*)"
    r"\bspec(?:\(checked\))?\s+fn\s+(?P<name>\w+)")
IMPL = re.compile(r"\b(?:impl\b[^{}]*?\bfor\b|trait\b)[^{}]*\{")
ANY_IMPL = re.compile(r"(?m)^(?P<attrs>(?:[ \t]*#\[[^\n]*\][ \t]*\n)*)[ \t]*impl\b[^{}]*\{")
TYPE_ITEM = re.compile(r"(?m)^[ \t]*(?P<vis>pub(?:\([^)]*\))?\s+)?(?:ghost\s+|tracked\s+)?(?:struct|enum)\s+(?P<name>\w+)")
NAMED_RESULT = re.compile(r"\bverus_spec\s*\(\s*\w+\s*=>")
NEXT_FN = re.compile(r"\bfn\s+(\w+)\s*(?:<[^{(]*>)?\s*\(")
CALL = re.compile(r"(?<![\w.:])(\w+)\s*\(")
WORD = re.compile(r"\b[A-Z]\w*\b")
NEXT_BRACKET = re.compile(r"[;{(\[]")
NEXT_WORD = re.compile(r"\s*(\w+|[^\w\s])?")
JOIN = re.compile(r"\s*(&&&?|\|\|)")
COLON = re.compile(r"\s*:")
RECEIVER = re.compile(r"\s*(?:&\s*(?:'\w+\s+)?)?(?:mut\s+)?self\b")
ITEM_FN = re.compile(r"[\s)\]]*(?:#\[[^\n]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+|async\s+|unsafe\s+)*fn\b")
NARROW_ITEM = re.compile(r"(?m)^(?P<vis>pub(?:\([^)]*\))?\s+)?(?:(?:open|closed|uninterp)\s+)*(?:const\s+)?(?:spec(?:\(checked\))?\s+)fn\s+(?P<name>\w+)")
GHOST_REGION = re.compile(r"\bverus_spec\s*(?=\()|\bproof(?:_decl)?!\s*(?=[({])|\b(?:spec(?:\(checked\))?|proof)\s+fn\b")
PLAIN_FN = re.compile(r"(?m)^(?P<indent>[ \t]*)(?P<attrs>(?:#\[[^\n]*\]\s*)+)(?:pub(?:\([^)]*\))?\s+)?(?:const\s+|async\s+|unsafe\s+)*fn\s+(?P<name>\w+)")
ACCESSOR = re.compile(r"->\d+\.\d+")
MATCHES = re.compile(r"==>\s*(?P<scrutinee>[\w.@:]+(?:\([^()]*\))?(?:[\w.@:()]*?))\s+matches\s+[\w:]+(?=\()")
CLAUSE_START = re.compile(r"&&&|[,;{]\s*\n|\bensures\b|\brequires\b|\binvariant\b|(?<!\|)\|(?!\|)")
WITH = re.compile(r"\bwith\s+(?=(?:Ghost|Tracked)\s*\()")
CLAUSE = re.compile(r"\b(?:requires|ensures|invariant|decreases|returns|opens_invariants|no_unwind)\b|->")
GHOST_NAME = re.compile(r"(?:Ghost|Tracked)\s*(?=\()")


def scope_rank(visibility: str | None) -> int:
    text = re.sub(r"\s", "", visibility or "")
    return {"": 0, "pub(self)": 0, "pub(super)": 1, "pub(crate)": 3, "pub": 4}.get(text, 2)


def function_body(code: str, start: int) -> tuple[int, int]:
    """The span of the body whose header starts at `start`, or an empty span.

    A contract may hold braces, so a body is the last braced group before an
    item ends: the group that no operator, comma or clause word follows.
    """
    at = start
    while match := NEXT_BRACKET.search(code, at):
        if match[0] == ";":
            return match.start(), match.start()
        end = closing(code, match.start())
        if match[0] == "{":
            after = NEXT_WORD.match(code, end)[1]
            before = code[:match.start()].rstrip()
            word = re.search(r"\w+$", before[-40:])
            if (after not in {",", "=", "&", "|", ".", "<", ">", "+", "-", ")", "else", "ensures", "requires", "decreases", "by", "via", "when"}
                    and not before.endswith(("=>", "==", "||", "&&", "=")) and not (word and word[0] in {"by", "else"})):
                return match.start(), end
        at = end
    return len(code), len(code)


def ghost_regions(code: str) -> tuple[list[int], list[int]]:
    starts, ends = [], []
    for match in GHOST_REGION.finditer(code):
        if ends and match.start() < ends[-1]:
            continue
        end = function_body(code, match.end())[1] if match[0].endswith("fn") else closing(code, match.end())
        starts.append(match.start())
        ends.append(end)
    return starts, ends


def inside(regions: tuple[list[int], list[int]], offset: int) -> bool:
    at = bisect_right(regions[0], offset) - 1
    return at >= 0 and offset < regions[1][at]


def rust_findings(file: str, code: str, reviewed: frozenset[tuple[str, str]] = frozenset()) -> list[Finding]:
    found = []

    def report(offset: int, check: str, message: str) -> None:
        found.append(Finding(file, line_at(code, offset), check, message))

    specs = list(SPEC.finditer(code)) if "spec" in code else []
    traits = [(item.start(), closing(code, item.end() - 1)) for item in IMPL.finditer(code)] if specs else []
    # What the file declares once, with how far each is visible.
    narrow: dict[str, int] = {}
    for match in (*NARROW_ITEM.finditer(code), *TYPE_ITEM.finditer(code)) if specs else ():
        narrow[match["name"]] = 9 if match["name"] in narrow else scope_rank(match["vis"])
    for match in specs:
        name, rank = match["name"], scope_rank(match["vis"])
        shown = re.search(r"\b(open|closed|uninterp)\b", match["mods"])
        in_trait = any(first < match.start() < last for first, last in traits)
        if not in_trait and rank and not shown:
            report(match.start(), "spec-scope", f"`{name}` is visible outside its module: mark the spec function `open` or `closed`")
        if not in_trait and not rank and shown and shown[1] == "open":
            report(match.start(), "spec-scope", f"`{name}` is `open` but not `pub`")
        header = code.find("(", match.end())
        if header < 0:
            continue
        behind = closing(code, header)
        first, last = function_body(code, behind)
        body = code[first:last]
        if shown and shown[1] == "open" and rank:
            # `open(super)` shows the body to `super` only, whoever can call the function.
            within = re.search(r"\bopen\s*(\([^)]*\))", match["mods"])
            rank = min(rank, scope_rank("pub" + within[1])) if within else rank
            whole = code[match.start():last]
            # Verus judges what the body names, not the types of the signature. `Tag::Leaf` is a variant.
            for used in sorted({*CALL.findall(body), *WORD.findall(re.sub(r"::\s*\w+", "", body))}):
                if used != name and narrow.get(used, 9) < rank and not re.search(rf"\b(?:let|fn)\s+{used}\b|\|[^|\n]*\b{used}\b[^|\n]*\|", whole):
                    report(match.start(), "spec-scope", f"open `{name}` names `{used}`, which is less visible")
        # `name(` inside a method is a free function of the same name.
        method = RECEIVER.match(code, header + 1)
        own = re.search(rf"\bSelf::{name}\s*\(" + (rf"|\bself\.{name}\s*\(" if method else rf"|(?<![\w.:]){name}\s*\("), body)
        if own and not in_trait:
            attributes = code[max(0, code.rfind("}", 0, match.start())):match.start()]
            if not re.search(r"\bdecreases\b", code[behind:first]):
                report(match.start(), "recursion", f"`{name}` calls itself and has no `decreases`")
            elif "opaque" not in attributes and not re.search(rf"\breveal(?:_with_fuel)?\s*\(\s*(?:\w+::)*{name}\b", code):
                report(match.start(), "fuel", f"`{name}` unfolds once by default: make it opaque, or reveal it with fuel where a proof needs more")

    regions = None
    for match in ACCESSOR.finditer(code) if "->" in code else ():
        regions = regions or ghost_regions(code)
        if inside(regions, match.start()):
            report(match.start(), "ghost-parse", f"`{match[0]}` reads as a decimal number: name the field, as in `->Some_0.0`")
    for match in MATCHES.finditer(code) if " matches " in code else ():
        after = JOIN.match(code, closing(code, match.end()))
        if not after or after[1] in ("&&&", "||", "|||"):
            continue
        regions = regions or ghost_regions(code)
        # After `x matches P ==>` the right side is read whole. After any other `==>` it is not.
        left = CLAUSE_START.split(code[max(0, match.start() - 400):match.start()])[-1]
        while (bare := re.sub(r"\([^()]*\)", "", left)) != left:  # `(x matches P) ==>` opens no such scope.
            left = bare
        if inside(regions, match.start()) and " matches " not in left:
            report(match.start(), "ghost-parse", f"Verus refuses `==> x matches P {after[1]} q`: write `==> (x matches P {after[1]} q)`")

    impls = None
    for match in NAMED_RESULT.finditer(code) if "verus_spec" in code else ():
        end = closing(code, code.index("(", match.start()))
        function = NEXT_FN.search(code, end) if ITEM_FN.match(code, end) else None  # A loop takes a `verus_spec` as well.
        if not function or RECEIVER.match(code, function.end()):
            continue
        # The mark of one function, where the `impl` holds others that Verus must not read.
        if "verus_impl_method_marker" in code[max(0, code.rfind("}", 0, match.start())):function.end()]:
            continue
        if impls is None:
            impls = [(item.start(), closing(code, item.end() - 1), item["attrs"]) for item in ANY_IMPL.finditer(code)]
        for first, last, attributes in impls:
            if first < match.start() < last and "verus_verify" not in attributes:
                report(match.start(), "impl-mark", f"`{function[1]}` takes no `self`, so Verus finds its contract only if the `impl` carries `verus_verify`")

    for match in WITH.finditer(code) if "with" in code else ():
        attribute = code.rfind("verus_spec", 0, match.start())
        if attribute < 0:
            continue
        limit = closing(code, code.index("(", attribute))
        # At a call the same words pass a value, which has no type.
        if match.start() > limit or not ITEM_FN.match(code, limit):
            continue
        stop = CLAUSE.search(code, match.end(), limit)
        at, limit = match.end(), stop.start() if stop else limit
        while ghost := GHOST_NAME.match(code, at):
            end = closing(code, ghost.end())
            argument = code[ghost.start():end]
            if not COLON.match(code, end):
                report(ghost.start(), "ghost-arg", f"`{argument}` has no type: write `{argument}: {ghost[0].strip()}<...>`")
            at, depth = end, 0
            while at < limit and (code[at] != "," or depth):
                depth += {"<": 1, "(": 1, "[": 1, ">": -1, ")": -1, "]": -1}.get(code[at], 0)
                at += 1
            at += 1
            while at < limit and code[at].isspace():
                at += 1
            if at >= limit:
                break

    if "not(verus_keep_ghost)" in code:
        sides: dict[tuple[str, str], dict[bool, int]] = defaultdict(dict)
        for match in PLAIN_FN.finditer(code):
            attributes = re.sub(r"\s", "", match["attrs"])
            shipped = "#[cfg(not(verus_keep_ghost))]" in attributes
            if (shipped or "#[cfg(verus_keep_ghost)]" in attributes) and "external_body" not in attributes:
                sides[match["indent"], match["name"]][shipped] = match.start("name")
        for (_, name), side in sides.items():
            if len(side) == 2 and (file, name) not in reviewed:
                report(side[True], "twin", f"Verus checks a second body of `{name}` that does not ship: keep one body, or review it in `ghost_cfg.tsv`")
    return found


# Link markers.

MARKER_WORD = re.compile(r"(?m)^[ \t]*//[ \t]*lean-link\b[^\n]*")
MARKER = re.compile(r"[ \t]*// lean-link: (?P<area>\w+)(?:::(?P<context>\w+))?(?: = (?P<lean>\S+))?\s*")
MARKED_ITEM = re.compile(r"[ \t]*(?:#\[[^\]\n]*\][ \t]*)*(?:[a-z][a-z_]*(?:\((?:in )?[\w:]+\))?[ \t]+)*(?P<kind>fn|struct|enum|type)[ \t]+\w+")


def markers(file: str, text: str) -> tuple[list[tuple[str, int, str, str]], list[Finding]]:
    """The (file, line, area, Lean name) rows of a file, and the markers that register nothing."""
    rows, found = [], []
    lines = None
    for match in MARKER_WORD.finditer(text):
        lines = lines or text.split("\n")
        number = line_at(text, match.start())
        marker = MARKER.fullmatch(match[0])
        if not marker:
            found.append(Finding(file, number, "marker", "expected `// lean-link: <area>[::<context>][ = <Lean name>]`"))
            continue
        below = number
        while below < len(lines) and MARKER_WORD.match(lines[below]):
            below += 1
        if below >= len(lines) or not MARKED_ITEM.match(lines[below]):
            found.append(Finding(file, number, "marker", "the marker is not directly above a definition"))
        rows.append((file, number, marker["area"], marker["lean"] or ""))
    return rows, found


# Controls.

@dataclass(frozen=True)
class Control:
    registry: str
    line: int
    name: str
    edits: tuple[dict, ...]
    expected: tuple[tuple[str, str], ...] = ()  # (file, function) that must fail.


class RepeatedKey(ValueError):
    pass


def load_json(text: str) -> object:
    def pairs(items):
        keys = dict(items)
        if len(keys) != len(items):
            names = [key for key, _ in items]
            raise RepeatedKey(f"repeats the key {next(name for name in names if names.count(name) > 1)!r}")
        return keys
    return json.loads(text, object_pairs_hook=pairs)


def is_edit(value: object) -> bool:
    return isinstance(value, dict) and isinstance(value.get("find"), str) and "replace" in value


def controls(registry: str, text: str, default_file: str | None = None) -> list[Control]:
    """Every mutation of a registry. The edits of one list apply in order, each to the last result."""
    found = []
    at, line = 0, 1

    def line_of(name: str) -> int:
        """The registry is walked in its own order, so each name stands behind the last one."""
        nonlocal at, line
        next_at = text.find(json.dumps(name, ensure_ascii=False), at)
        if next_at >= 0:
            line += text.count("\n", at, next_at)
            at = next_at
        return line

    def add(edits: list[dict], name: str, owner: dict, file: str | None) -> None:
        expected = owner.get("expect") if isinstance(owner.get("expect"), list) else []
        found.append(Control(
            registry, line_of(name), name,
            tuple({**edit, "file": edit.get("file", file)} for edit in edits),
            tuple((row["file"], row["function"]) for row in expected
                  if isinstance(row, dict) and isinstance(row.get("file"), str) and isinstance(row.get("function"), str))))

    def walk(value: object, name: str, file: str | None) -> None:
        if isinstance(value, dict):
            name = value["name"] if isinstance(value.get("name"), str) else name
            file = value["file"] if isinstance(value.get("file"), str) else file
            if is_edit(value):
                add([value], name, value, file)
            for key, child in value.items():
                if isinstance(child, list) and child and all(map(is_edit, child)) and not any("name" in edit for edit in child):
                    add(child, name, value, file)
                elif isinstance(child, (dict, list)):
                    walk(child, name if key in {"mutate", "edits", "controls", "fixture"} else key, file)
        elif isinstance(value, list):
            for child in value:
                walk(child, name, file)

    walk(load_json(text), Path(registry).stem, default_file)
    return found


def replace_once(text: str, edit: dict) -> str:
    """The rule of the runners: the text occurs once, and the edit changes it."""
    find, replace = edit["find"], edit["replace"]
    if not find or find == replace:
        raise ValueError("the edit changes nothing")
    if (count := text.count(find)) != 1:
        raise ValueError(f"find matches {count} times")
    return text.replace(find, replace, 1)


def control_findings(control: Control, read, apply=replace_once, elsewhere=lambda file: False) -> list[Finding]:
    found, changed = [], {}
    for edit in control.edits:
        file = edit["file"]
        if file is None or elsewhere(file):
            return found
        text = changed.get(file)
        text = read(file) if text is None else text
        if text is None:
            found.append(Finding(control.registry, control.line, "control", f"{control.name}: {file} does not exist", (file,)))
            return found
        try:
            changed[file] = apply(text, edit)
        except ValueError as error:
            reason = str(error).splitlines()[0]
            snippet = (edit["find"].strip().splitlines() or [""])[0][:80]
            found.append(Finding(control.registry, control.line, "control",
                                 f"{control.name}: {reason} in {file}: {snippet!r}", (file,)))
            break
    for file, function in control.expected:
        if elsewhere(file):
            continue
        text, name = read(file), re.escape(function.rpartition("::")[2])
        if text is None or not re.search(rf"\bfn\s+{name}\b", text):
            found.append(Finding(control.registry, control.line, "control",
                                 f"{control.name}: expects a failure in `{function}`, which {file} does not define", (file,)))
    return found


# One run.

class Estate:
    """What a repository tells this file about itself. `preflight_estate.py` overrides it."""
    root = HERE.parent
    lean_roots: tuple[tuple[str, str], ...] = ()  # (folder, first module part), for modules kept here.
    foreign: tuple[str, ...] = ()                 # First name parts whose Lean source is in another repository.
    marker_pins: dict[str, tuple[str, ...]] = {}  # Namespace to files pinning its Lean modules.
    registries: tuple[str, ...] = ()              # Git pathspecs of the control registries.
    ghost_reviews: str | None = None              # The reviewed twins.
    rules: tuple[str, ...] = ()                   # Methods with further checks, each `(files) -> [Finding]`.
    changed: frozenset[str] | None = None         # The paths in question, or None for all. A rule may skip the others.

    def __init__(self, root: Path | None = None):
        self.root = Path(root or self.root)

    def default_file(self, registry: str) -> str | None:
        """The file that an edit without a `file` changes."""
        return None

    def apply_edit(self, text: str, edit: dict) -> str:
        return replace_once(text, edit)

    def elsewhere(self, registry: str, file: str) -> bool:
        """Whether a registry names a file that this repository cannot read."""
        return False

    def source_reader(self):
        return reader(self.root)

    def pins(self, file: str) -> tuple[str, ...]:
        """Files whose edits can change the contents of this source."""
        return ()

    def link_file(self, area: str) -> str | None:
        """The Lean file that proves the correspondence of a Link area."""
        return None

    def generated_imports(self) -> frozenset[str]:
        """Modules that every Link area gets from generated code."""
        return frozenset()

    def marker_modules(self, namespace: str) -> dict[str, str]:
        """Pinned module names and their Lean source, for Link resolution only."""
        raise ValueError(f"no source for {namespace}")

    def skip(self, file: str) -> bool:
        """Files whose mistakes are deliberate, such as fixtures of a self-test."""
        return False


def census_findings(folder: str, read) -> list[Finding]:
    """The rows of the census tables that do not add up, as after a merge by hand. It counts nothing anew: a
    table that is only older than the sources passes."""
    found, total = [], None
    for name, key in (("census-units.tsv", "unit"), ("census.tsv", "path")):
        file = f"{folder}/{name}"
        if (text := read(file)) is None:
            continue
        lines = [(at, line.split("\t")) for at, line in enumerate(text.splitlines(), 1) if line and not line.startswith("#")]
        head = lines[0][1] if lines else []
        # The statuses stand between `items` and the first column that is no status.
        end = next((at for at, column in enumerate(head) if column in ("covered_pct", "planted", "areas")), 0)
        if key not in head or "items" not in head or head.index("items") >= end:
            found.append(Finding(file, 1, "census", "the first line does not name the columns"))
            continue
        items, added, before = head.index("items"), Counter(), len(found)
        for at, cells in lines[1:]:
            if len(cells) != len(head) or not all(cell.isdecimal() for cell in cells[items:end]):
                found.append(Finding(file, at, "census", f"{len(cells)} cells, or a count that is no number; the table has {len(head)} columns"))
                continue
            counts = dict(zip(head[items:end], map(int, cells[items:end])))
            by_status = sum(counts.values()) - counts["items"]
            if by_status != counts["items"]:
                found.append(Finding(file, at, "census", f"counts {by_status} items by status and {counts['items']} in all"))
            if key == "unit" and cells[head.index(key)] == "TOTAL":
                total = counts
            elif "tier" not in head or cells[head.index("tier")] != "not-shipped":  # these are counted beside the total
                added.update(counts)
        if len(found) == before and total is not None and any(added[column] != count for column, count in total.items()):
            found.append(Finding(file, 1, "census", "the rows together are not the row `TOTAL` of census-units.tsv"))
    return found


def git(root: Path, *arguments: str, check: bool = True) -> list[str]:
    done = subprocess.run(["git", *arguments], cwd=root, capture_output=True, text=True, check=False)
    if check and done.returncode:
        raise SystemExit(f"preflight: git {arguments[0]} failed: {done.stderr.strip()}")
    return [part for part in done.stdout.split("\0") if part]


def reader(root: Path):
    @cache
    def read(file: str) -> str | None:
        try:
            return (root / file).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            return None
    return read


ESTATE: Estate | None = None
FILES: list[str] = []
CHANGED: frozenset[str] | None = None  # None reads every file.
REVIEWED: frozenset[tuple[str, str]] = frozenset()


def of_interest(*files: str | None) -> bool:
    return CHANGED is None or not CHANGED.isdisjoint(files)


def work(task: tuple[str, object]) -> tuple[str, object, list[Finding]]:
    kind, load = task
    read = ESTATE.source_reader() if kind == "control" else reader(ESTATE.root)
    if kind == "lean":
        facts, found = {}, []
        for file in load:
            if (text := read(file)) is not None:
                code = mask_lean(text)
                facts[file] = lean_commands(code)
                if of_interest(file):
                    facts[file] = replace(facts[file], core=core_names(code))
                    found += lean_findings(file, code)
        return kind, facts, found
    if kind == "rust":
        rows, found = [], []
        for file in load:
            if (text := read(file)) is None:
                continue
            here, wrong = markers(file, text)
            rows += here
            found += wrong
            if of_interest(file) and ("verus" in text or "spec fn" in text or "proof fn" in text):
                found += rust_findings(file, mask_rust(text), REVIEWED)
        return kind, rows, found
    if kind == "control":
        return kind, None, [row for control in load for row in control_findings(
            control, read, ESTATE.apply_edit, lambda file: ESTATE.elsewhere(control.registry, file))]
    return kind, None, getattr(ESTATE, load)(FILES)


def spread(tasks: list[tuple[str, object]], count: int) -> list[tuple[str, object, list[Finding]]]:
    """Do the tasks in forked processes. A process that has no parent left ends at its next write."""
    assert len(tasks) < 256
    # The queue is a pipe that holds one byte for each task, so a free process takes the next one.
    queue, fill = os.pipe()
    os.write(fill, bytes(range(len(tasks))))
    os.close(fill)
    sys.stdout.flush()
    children = []
    for _ in range(count):
        results, answer = os.pipe()
        if child := os.fork():
            os.close(answer)
            children.append((child, results))
            continue
        status = 1
        try:
            done = []
            while number := os.read(queue, 1):
                done.append(work(tasks[number[0]]))
            with os.fdopen(answer, "wb") as out:
                pickle.dump(done, out)
            status = 0
        except BaseException:  # The parent reports the failure.
            traceback.print_exc()
        finally:
            sys.stderr.flush()
            os._exit(status)
    os.close(queue)
    done, failed = [], False
    for child, results in children:
        with os.fdopen(results, "rb") as answer:
            content = answer.read()
        failed |= os.waitpid(child, 0)[1] != 0
        done += pickle.loads(content) if content and not failed else []
    if failed:
        raise SystemExit("preflight: a worker failed, so there is no result")
    return done


def chunks(items: list, count: int) -> list[list]:
    return [part for at in range(count) if (part := items[at::count])]


def module_of(estate: Estate, file: str) -> str | None:
    for folder, first in estate.lean_roots:
        if file.startswith(folder + "/"):
            name = file[len(folder) + 1:].removesuffix(".lean").replace("/", ".")
            if name == first or name.startswith(first + "."):
                return name
    return None


def lean_references(estate: Estate, facts: dict[str, LeanFile], rows: list[tuple[str, int, str, str]]) -> list[Finding]:
    """Check each name that one file takes from another."""
    found = []
    read = reader(estate.root)
    pinned: dict[str, str] = {}
    names: dict[str, list[str]] = defaultdict(list)
    kinds, spaces, modules = {}, defaultdict(set), {}
    for file, fact in facts.items():
        for name, kind in fact.names.items():
            names[name].append(file)
            kinds[name] = kind
        for space in fact.spaces:
            spaces[space].add(file)
        if module := module_of(estate, file):
            modules[module] = file
    firsts = {first for _, first in estate.lean_roots}
    def member(owner: str, name: str) -> bool:
        """A constructor, a field or a generated name of a declared type."""
        return kinds.get(owner) in TYPE_KINDS and (
            name in {"mk", "rec", "casesOn", "recOn", "ctorIdx", "toCtorIdx"} or name.startswith("to")
            or any(re.search(rf"\b{re.escape(name)}\b", pinned[file] if file in pinned else read(file) or "")
                   for file in names[owner]))

    @cache
    def introduces(file: str, name: str) -> bool:
        """A line that can declare a constructor, a field, a notation or an export."""
        text = read(file) or ""
        return name in text and any(
            LEAN_MEMBER.match(line) or line[:line.index(name)].strip(" ({|") == ""
            for line in text.split("\n") if name in line and re.search(rf"\b{re.escape(name)}\b", line))

    def exists(name: str) -> bool:
        owner, _, last = name.rpartition(".")
        return name in names or member(owner, last)

    def generated(module: str) -> bool:
        return ".Link." in f"{module}."

    for file, fact in facts.items():
        for line, module in fact.imports:
            if module.split(".")[0] in firsts and module not in modules and not generated(module):
                found.append(Finding(file, line, "import", f"no file holds the module `{module}`", name=module))
        for line, space, wanted in fact.opens:
            # A relative name can belong to another package, so only a full one is judged.
            if space.split(".")[0] not in firsts or space not in spaces:
                continue
            for name in wanted:
                last = name.rpartition(".")[2]
                if not (exists(f"{space}.{name}") or any(introduces(home, last) for home in spaces[space])):
                    found.append(Finding(file, line, "import", f"`{space}` declares no `{name}`", name=f"{space}.{name}"))

    # Resolve dependency markers against the locked declarations and follow their
    # imports without treating dependency files as local Lean audit targets.
    facts = facts.copy()
    unavailable = {}
    for namespace in {unescaped(row[3]).partition(".")[0] for row in rows} & estate.marker_pins.keys():
        try:
            sources = estate.marker_modules(namespace)
        except (OSError, ValueError) as error:
            unavailable[namespace] = str(error)
            continue
        for module, source in sources.items():
            fact = lean_commands(mask_lean(source))
            pinned[module] = source
            modules[module] = module
            facts[module] = fact
            for name, kind in fact.names.items():
                if name.startswith(namespace + "."):
                    names[name].append(module)
                    kinds[name] = kind

    reach: dict[str, set[str] | None] = {}

    def closure(area: str) -> set[str] | None:
        if area not in reach:
            start = estate.link_file(area)
            if start is None or start not in facts:
                reach[area] = None
            else:
                seen, stack = set(), [start, *(modules[name] for name in estate.generated_imports() if name in modules)]
                while stack:
                    file = stack.pop()
                    if file not in seen:
                        seen.add(file)
                        stack.extend(modules[name] for _, name in facts[file].imports if name in modules)
                reach[area] = seen
        return reach[area]

    for file, line, area, lean in rows:
        start = estate.link_file(area)
        if start is not None and start not in facts:
            found.append(Finding(file, line, "marker", f"no Link area `{area}`: {start} does not exist", (start,)))
            continue
        name = unescaped(lean)
        if not name or name.split(".")[0] in {*estate.foreign, *LEAN_CORE}:
            continue
        namespace = name.partition(".")[0]
        pins = estate.marker_pins.get(namespace, ())
        if namespace in unavailable:
            found.append(Finding(file, line, "marker", f"cannot resolve `{name}`: {unavailable[namespace]}", pins))
            continue
        if not exists(name):
            last = name.rpartition(".")[2]
            near = sorted(other for other in names if other.endswith("." + last))[:2]
            hint = f": the nearest is `{'` or `'.join(near)}`" if near else ""
            found.append(Finding(file, line, "marker", f"Lean declares no `{name}`{hint}", pins, name=name))
            continue
        homes = names.get(name) or names[name.rpartition(".")[0]]
        seen = closure(area)
        if seen is not None and not seen.intersection(homes):
            # A local intermediary may have dropped the import that exposed the name.
            intermediaries = sorted(seen - {start} - pinned.keys())
            found.append(Finding(file, line, "marker", f"`{name}` is in {homes[0]}, which {start} does not import",
                                 (start, *homes, *pins, *intermediaries)))
    return found


def toolchain(estate: Estate) -> Path | None:
    """The sources of the pinned Lean, if this machine has them."""
    for folder, _ in estate.lean_roots:
        pin = estate.root / folder / "lean-toolchain"
        if pin.is_file():
            name = pin.read_text(encoding="utf-8").strip().replace("/", "--").replace(":", "---")
            source = Path.home() / ".elan/toolchains" / name / "src/lean"
            return source if (source / "Init").is_dir() else None
    return None


def unknown_names(estate: Estate, facts: dict[str, LeanFile]) -> list[Finding]:
    """Core names whose last part no Lean source holds. A name that is only in another namespace is not found."""
    ourselves = {first for _, first in estate.lean_roots} | {"Init", "Std", "Lean", *estate.foreign}
    users, borrowers = defaultdict(list), []
    for file, fact in facts.items():
        for _, module in fact.imports:
            users[module].append(file)
            if module.split(".")[0] not in ourselves:
                borrowers.append(file)
    # Mathlib adds names to `Nat` and `List`, so a file that can see it is not judged.
    seen = set()
    while borrowers:
        if (file := borrowers.pop()) not in seen:
            seen.add(file)
            borrowers += users.get(module_of(estate, file), ())
    ours = {name.rpartition(".")[2] for fact in facts.values() for name in fact.names}
    facts = {file: fact for file, fact in facts.items() if file not in seen}
    wanted = {name.rpartition(".")[2] for fact in facts.values() for name, _ in fact.core} - ours
    if not wanted or not (source := toolchain(estate)):
        return []
    for folder in ("Init", "Std", "Lean"):
        for path in (source / folder).rglob("*.lean"):
            if not wanted:
                return []
            text = path.read_text(encoding="utf-8")
            wanted = {word for word in wanted if word not in text}
    return [Finding(file, line, "unknown", f"the pinned Lean has no `{name}`")
            for file, fact in facts.items() for name, line in fact.core if name.rpartition(".")[2] in wanted]


def scan(estate: Estate, workers: int | None = None, changed: set[str] | None = None) -> list[Finding]:
    """The findings of the checkout, or those that a change to the given paths can cause."""
    global CHANGED, ESTATE, FILES, REVIEWED
    ESTATE = estate
    CHANGED = None if changed is None else frozenset(changed)
    estate.changed = CHANGED
    root = estate.root
    # Deleted files are still in the index, and a new file may not be yet.
    FILES = [file for file in dict.fromkeys(git(root, "ls-files", "-z", "--cached", "--others", "--exclude-standard"))
             if not estate.skip(file)]
    lean = [file for file in FILES if file.endswith(".lean")]
    known = set(FILES)
    rust = [file for file in git(root, "grep", "--untracked", "-lzE", "verus|lean-link|(spec|proof) fn", "--", "*.rs", check=False)
            if file in known]
    if estate.ghost_reviews and (reviews := root / estate.ghost_reviews).is_file():
        REVIEWED = frozenset((row.split("\t")[0], row.split("\t")[1].rpartition("::")[2])
                             for row in reviews.read_text(encoding="utf-8").splitlines()[1:] if "\t" in row)
    else:
        REVIEWED = frozenset()
    found, jobs = [], []
    read = reader(root)
    paths = git(root, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *estate.registries) if estate.registries else []
    for registry in dict.fromkeys(paths):
        text = None if estate.skip(registry) else read(registry)
        if text is None:
            continue
        try:
            jobs += controls(registry, text, estate.default_file(registry))
        except ValueError as error:
            found.append(Finding(registry, getattr(error, "lineno", 1), "control", f"the registry does not load: {error}"))

    def affected(control: Control) -> bool:
        if of_interest(control.registry):
            return True
        files = [edit["file"] for edit in control.edits] + [file for file, _ in control.expected]
        return any(file and of_interest(file, *estate.pins(file)) for file in files)

    jobs = [control for control in jobs if affected(control)]
    # Controls of one file stay together, so that a worker reads it once.
    jobs.sort(key=lambda control: control.edits[0]["file"] or "")
    count = workers or max(1, min(10, (os.cpu_count() or 2) - 1))
    size = max(1, len(jobs) // (3 * count) + 1)
    # The largest pieces start first.
    tasks = [("rule", name) for name in estate.rules]
    if (CHANGED is None or any(file.endswith((".lean", ".rs")) for file in CHANGED)
            or any(not CHANGED.isdisjoint(pins) for pins in estate.marker_pins.values())):
        tasks += [("lean", part) for part in chunks(lean, 3 * count)] + [("rust", part) for part in chunks(rust, 3 * count)]
    tasks += [("control", jobs[at:at + size]) for at in range(0, len(jobs), size)]
    facts, rows = {}, []
    for kind, value, more in map(work, tasks) if count == 1 else spread(tasks, count):
        found += more
        if kind == "lean":
            facts.update(value)
        elif kind == "rust":
            rows += value
    found += unknown_names(estate, facts) + lean_references(estate, facts, rows)
    if changed is not None:
        for index, row in enumerate(found):
            pins = {pin for file in row.also for pin in estate.pins(file)}
            if pins:
                found[index] = replace(row, also=(*row.also, *sorted(pins)))
    return sorted(set(found))


def touched(root: Path, base: str) -> tuple[str, set[str]]:
    """The commit that this branch left, and every path that differs from it, new and deleted ones too."""
    start = subprocess.run(["git", "merge-base", base, "HEAD"], cwd=root, capture_output=True, text=True, check=False)
    if start.returncode:
        raise SystemExit(f"preflight: no common commit with {base}: run `git fetch origin`, or name another with --base")
    commit = start.stdout.strip()
    paths = set(git(root, "diff", "--name-only", "--no-renames", "-z", commit, "--"))
    return commit, paths | set(git(root, "ls-files", "-z", "--others", "--exclude-standard"))


def concerning(root: Path, commit: str, paths: set[str], found: list[Finding]) -> list[Finding]:
    """The findings that the changed paths can have caused."""
    kept = [row for row in found if row.file in paths or paths.intersection(row.also)]
    # A removed Lean name breaks files that the branch did not touch.
    missing = [row for row in found if row.name and row not in kept]
    if missing and (sources := [path for path in paths if path.endswith(".lean")]):
        before = "\n".join(subprocess.run(["git", "show", f"{commit}:{path}"], cwd=root, capture_output=True, text=True,
                                          check=False).stdout for path in sources)
        moved = {path.removesuffix(".lean").replace("/", ".") for path in sources}
        kept += [row for row in missing if re.search(rf"\b{re.escape(row.name.rpartition('.')[2])}\b", before)
                 or any(path.endswith(row.name) for path in moved)]
    return sorted(kept)


def main(argv: list[str] | None = None, estate: Estate | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument("--changed", action="store_true", help="report what this branch can have caused (the default)")
    scope.add_argument("--all", action="store_true", help="report every finding in the repository")
    parser.add_argument("--base", default="origin/main", help="what --changed compares with (default: %(default)s)")
    parser.add_argument("--json", action="store_true", help="print one JSON document")
    parser.add_argument("--advice", action="store_true", help="with --all, print advice in full")
    parser.add_argument("--root", type=Path, help="another checkout of this repository")
    parser.add_argument("--workers", type=int, help=argparse.SUPPRESS)
    options = parser.parse_args(argv)
    started = time.monotonic()
    if estate is None:
        from preflight_estate import Repository
        estate = Repository(options.root)
    if options.all:
        found = scan(estate, options.workers)
    else:
        commit, paths = touched(estate.root, options.base)
        found = concerning(estate.root, commit, paths, scan(estate, options.workers, paths))
    errors = [row for row in found if row.check not in ADVICE]
    advice = [row for row in found if row.check in ADVICE]
    seconds = time.monotonic() - started
    if options.json:
        print(json.dumps({
            "scope": "all" if options.all else "changed", "seconds": round(seconds, 2),
            "errors": [asdict(row) for row in errors], "advice": [asdict(row) for row in advice],
        }, indent=2, ensure_ascii=False))
    else:
        for row in errors:
            print(f"{row.file}:{row.line}: {row.check}: {row.message}")
        if not options.all or options.advice:
            for row in advice:
                print(f"{row.file}:{row.line}: advice: {row.message}")
        print(f"preflight: {len(errors)} to repair, {len(advice)} to consider, in {seconds:.1f} s. Nothing was compiled or proved.")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.path.insert(0, str(HERE))
    # The estate imports this module by name and has to get this one, with the same classes.
    sys.modules["preflight"] = sys.modules["__main__"]
    raise SystemExit(main())
