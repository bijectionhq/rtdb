"""List the lemmas that are shared, so that a proof calls one instead of proving it again.

`proof_index.py` declares the files of its repository's library. Its `--lemmas` mode prints
every public lemma and specification function in them, with the line to read and the
statement to match. Words after the flag narrow the list: each has to occur in the name, the
statement or the comment.

    proof_index.py --lemmas
    proof_index.py --lemmas before concat

The list is read from source each time, so it has no stored copy that can fall behind. It does
not say that a proof ran. A quantifier whose trigger is left to Verus is marked, because a caller
cannot see from the statement what instantiates it.

`lemmas.py` in Bijection searches every statement of the three repositories. This is the short
list to read first.

This file is the same in Bijection, RTDB and Logkeeper.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
import re

RUST = re.compile(
    r"^[ \t]*pub(?:\s*\([^)]*\))?\s+(?:(?:open|closed|uninterp)(?:\s*\([^)]*\))?\s+)?"
    r"(?P<kind>(?:broadcast\s+)?(?:axiom|proof)|spec(?:\s*\(checked\))?)\s+fn\s+(?P<name>\w+)", re.M)
LEAN = re.compile(
    r"^[ \t]*(?:@\[[^\]]*\]\s*)*(?P<hidden>private\s+)?(?:(?:protected|nonrec)\s+)*(?:theorem|lemma)\s+(?P<name>\S+)",
    re.M)
RUST_COMMENT = re.compile(r"//[^\n]*|/\*.*?\*/", re.S)
LEAN_EDGE = re.compile(r"/-|-/|--[^\n]*")
CLAUSE = re.compile(r"\b(?:requires|ensures|decreases|recommends|returns)\b")
QUANTIFIER = re.compile(r"\b(?:forall|exists|choose)\s*\|")
TRIGGER = re.compile(r"#!?\s*\[\s*(?:trigger\b|auto\b|all_triggers\b)")
OPEN, CLOSE = "([{⟨", ")]}⟩"
LONGEST = 600


@dataclass(frozen=True)
class Lemma:
    path: str
    line: int
    kind: str
    name: str
    statement: str
    comment: str

    @property
    def unstated_trigger(self) -> bool:
        """Whether a quantifier of the statement leaves its trigger to Verus."""
        return self.kind != "theorem" and len(QUANTIFIER.findall(self.statement)) > len(TRIGGER.findall(self.statement))


def blank(text: str) -> str:
    """Spaces of the same length and lines, so that every offset keeps its meaning."""
    return re.sub(r"[^\n]", " ", text)


def rust_code(text: str) -> str:
    return RUST_COMMENT.sub(lambda found: blank(found[0]), text)


def lean_code(text: str) -> str:
    """Lean source with its comments blanked. Block comments nest."""
    kept, depth, at = [], 0, 0
    while edge := LEAN_EDGE.search(text, at):
        between = text[at:edge.start()]
        kept.append(blank(between) if depth else between)
        end = edge.end()
        if edge[0] == "/-":
            depth += 1
        elif edge[0] == "-/":
            depth = max(0, depth - 1)
        elif depth:
            # `--` starts nothing inside a block, whose end may follow on the same line.
            end = edge.start() + (1 if edge[0].startswith("--/") else 2)
        kept.append(blank(text[edge.start():end]))
        at = end
    kept.append(blank(text[at:]) if depth else text[at:])
    return "".join(kept)


def body_end(code: str, start: int) -> int:
    """One past the brace that closes the one at `start`."""
    depth = 0
    for at in range(start, len(code)):
        depth += (code[at] == "{") - (code[at] == "}")
        if depth == 0:
            return at + 1
    return len(code)


def rust_statement(code: str, start: int, spec: bool) -> str:
    """The signature with its clauses, and for a specification function also what it means."""
    depth, at = 0, start
    while at < len(code):
        char = code[at]
        if char == ";" and depth == 0:
            break
        if char == "{" and depth == 0:
            before = code[start:at]
            alone = not before.rpartition("\n")[2].strip()
            if alone or before.rstrip().endswith(",") or not CLAUSE.search(before):
                return code[start:body_end(code, at) if spec else at]
            # A brace inside a clause, such as `ensures match x { ... },`.
            at = body_end(code, at)
            continue
        depth += (char in "([") - (char in ")]")
        at += 1
    return code[start:at]


def lean_statement(code: str, start: int) -> str:
    """The text before the proof: a `:=` or a match arm outside every bracket."""
    depth = 0
    for at in range(start, len(code)):
        if code[at] in OPEN:
            depth += 1
        elif code[at] in CLOSE:
            depth -= 1
        elif depth == 0 and code.startswith(":=", at):
            return code[start:at]
        elif depth == 0 and code[at] == "|" and not code[start:at].rpartition("\n")[2].strip():
            return code[start:at]
    return code[start:]


def comment_before(text: str, start: int, rust: bool) -> str:
    """The doc comment that ends where the declaration begins, attributes aside."""
    head = text[:start].rstrip()
    if not rust:
        begin = head.rfind("/-")
        if not head.endswith("-/") or begin < 0 or not head.startswith("/--", begin):
            return ""
        return " ".join(head[begin + 3:-2].split())
    lines = []
    for line in reversed(head.splitlines()):
        line = line.strip()
        if line.startswith("///"):
            lines.append(line[3:].strip())
        elif lines or not line.startswith(("#[", "//")):
            break
    return " ".join(reversed(lines))


def read(root: Path, path: str) -> list[Lemma]:
    """The public lemmas of one file. A helper that the file keeps private is no part of the library."""
    text = (root / path).read_text(encoding="utf-8")
    rust = path.endswith(".rs")
    code = rust_code(text) if rust else lean_code(text)
    found = []
    for item in (RUST if rust else LEAN).finditer(code):
        if not rust and item["hidden"]:
            continue
        if rust:
            kind = " ".join(item["kind"].split())
            statement = rust_statement(code, item.end(), kind.startswith("spec"))
        else:
            kind, statement = "theorem", lean_statement(code, item.end())
        # The match starts at the line of an attribute, and a comment stands before that.
        found.append(Lemma(path, code.count("\n", 0, item.start("name")) + 1, kind, item["name"],
                           " ".join(statement.split()), comment_before(text, item.start(), rust)))
    return found


def library(root: Path, paths: Iterable[str]) -> list[Lemma]:
    return [lemma for path in paths for lemma in read(root, path)]


def listing(lemmas: Iterable[Lemma], words: Sequence[str]) -> list[str]:
    """The lemmas that hold every word, each under its file."""
    wanted = [word.lower() for word in words]
    lines, path = [], None
    for lemma in lemmas:
        text = f"{lemma.name} {lemma.statement} {lemma.comment}".lower()
        if not all(word in text for word in wanted):
            continue
        if lemma.path != path:
            path = lemma.path
            lines.append(path)
        statement = lemma.statement if len(lemma.statement) <= LONGEST else lemma.statement[:LONGEST] + " ..."
        lines.append(f"  {lemma.line}: {lemma.kind} {lemma.name}")
        lines.append(f"      {statement}")
        if lemma.comment:
            lines.append(f"      -- {lemma.comment}")
        if lemma.unstated_trigger:
            lines.append("      -- Verus chooses a trigger here.")
    return lines


def audit(root: Path, paths: Sequence[str]) -> Iterable[str]:
    """Each file of the library exists, is named once and has something to share."""
    for path in dict.fromkeys(paths):
        if paths.count(path) > 1:
            yield f"{path}: the lemma library names this file twice"
        if not (root / path).is_file():
            yield f"{path}: the lemma library names this file and it does not exist"
        elif not read(root, path):
            yield f"{path}: the lemma library names this file and it has no public lemma"
