#!/usr/bin/env python3
"""Repair negative controls whose `find` text no longer names one place in its source.

A negative control plants one defect: it replaces `find` by `replace` in a shipped file, and a proof or a test must
then fail. A refactor that renames, moves or reformats the text around the defect leaves the control without its
place. This tool reads the control registers of a checkout (`area.json`, `controls.json`, `in_place_controls.json`,
`runtime_controls.json`, `cases/*.json`), finds each edit that does not match exactly once, and carries it from the
last commit where it did match to the current source.

    python3 verification/heal_controls.py --check       # list what drifted, propose nothing
    python3 verification/heal_controls.py --dry-run     # show each repair and each refusal (the default)
    python3 verification/heal_controls.py --apply       # write the repairs into the registers
    python3 verification/heal_controls.py --json        # the same report as JSON, with any mode
    python3 verification/heal_controls.py --dry-run NAME ...   # only the controls with these names

A repair keeps the defect. The tool reduces the edit to its core, the tokens that `find` and `replace` differ in, and
follows that core through each commit that changed the file. A step is accepted only if all of this holds:

  - the core stands in the same function, whose name the diff keeps or renames;
  - the whole statement, arm or clause around the core has the same tokens, apart from proved renames;
  - a rename maps one name to one new name, the old name is gone from the function, the new name was not in it
    before, and the same diff renames a declaration of it;
  - the statement occurs as often in the function as before, and the core is the same occurrence;
  - each name that `replace` puts in still exists.

Anything else is MANUAL_REVIEW, with the commit and the reason. The tool never guesses. It runs no compiler, prover
or test, so a repaired control is still owed its run. The copies in RTDB and Logkeeper are identical.

Exit code: 0 when no drift is left, 1 when some is, 2 when the registers cannot be read.
"""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import difflib
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from typing import Any, Iterator, NamedTuple

ROOT = Path(__file__).resolve().parents[1]
HEALED, MANUAL = "HEALED", "MANUAL_REVIEW"
SEQUENCES = ("mutate", "mutations", "edits")
UPSTREAMS = ("logkeeper", "datum")
MAX_DIFF_TOKENS = 6_000
MAX_EVIDENCE_FILES = 60


class Refusal(Exception):
    """Why an edit cannot be repaired without a person, and the versions between which that happened."""

    def __init__(self, reason: str, change: tuple[str, str | None] | None = None):
        super().__init__(reason)
        self.change = change


# ---- Tokens ------------------------------------------------------------------------------------

class Token(NamedTuple):
    text: str
    start: int
    end: int
    line: int


BRACE = {".rs", ".ts", ".tsx", ".js", ".mjs", ".go", ".java"}
OPERATORS = ("<==>", "==>", "<==", "===", "!==", "&&&", "|||", "=~=", "..=", "...", "::", "=>", "->", "==", "!=", "<=",
             ">=", "&&", "||", "..", "+=", "-=", "*=", "/=", "|=", "&=", ":=", "?.", "??", "++", "<|", "|>", "←")
OPERATOR = "|".join(re.escape(text) for text in OPERATORS)
WORD = r"[^\W\d]\w*"
NUMBER = r"\d\w*(?:\.\d\w*)?"
RUST = re.compile(rf"""(?P<skip>\s+|//[^\n]*)|(?P<block>/\*)
    |(?P<raw>b?r(?P<hashes>\#*)".*?"(?P=hashes))|(?P<string>b?"(?:[^"\\]|\\.)*"|b?'(?:\\[^\n]{{1,10}}?|[^'\\\n])')
    |(?P<life>'{WORD})|(?P<word>{WORD})|(?P<number>{NUMBER})|(?P<op>{OPERATOR}|.)""", re.S | re.X)
SCRIPT = re.compile(rf"""(?P<skip>\s+|//[^\n]*)|(?P<block>/\*)
    |(?P<string>"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|`(?:[^`\\]|\\.)*`)
    |(?P<word>(?:[^\W\d]|\$)[\w$]*)|(?P<number>{NUMBER})|(?P<op>{OPERATOR}|.)""", re.S | re.X)
LEAN = re.compile(rf"""(?P<skip>\s+|--[^\n]*)|(?P<block>/-)
    |(?P<string>"(?:[^"\\]|\\.)*"|«[^»\n]*»)|(?P<word>{WORD}[\w'!?]*)|(?P<number>{NUMBER})
    |(?P<op>{OPERATOR}|.)""", re.S | re.X)
PLAIN = re.compile(rf"""(?P<skip>\s+)|(?P<string>"(?:[^"\\\n]|\\.)*")|(?P<word>{WORD})|(?P<number>{NUMBER})
    |(?P<op>{OPERATOR}|.)""", re.S | re.X)
WORD_ONLY = re.compile(r"(?:[^\W\d]|\$)[\w$'!?]*")
KEYWORDS = frozenset("""as async await break case class const continue crate def do else enum export extends false fn for forall
    exists from fun function if impl import in inductive interface let loop match mod move mut new none open pub ref return
    self Self some spec proof static struct structure super switch then theorem this throw trait true try type undefined
    union unsafe use var where while with yield ensures requires invariant decreases recommends""".split())


def language(path: str) -> re.Pattern[str]:
    suffix = Path(path).suffix
    if suffix == ".rs":
        return RUST
    if suffix in BRACE:
        return SCRIPT
    return LEAN if suffix == ".lean" else PLAIN


def skip_block(text: str, at: int, opening: str) -> int:
    closing = opening[::-1]
    depth, at = 1, at + 2
    while depth and at < len(text):
        if text.startswith(opening, at):
            depth, at = depth + 1, at + 2
        elif text.startswith(closing, at):
            depth, at = depth - 1, at + 2
        else:
            at += 1
    return at


@lru_cache(maxsize=256)
def tokenize(text: str, path: str) -> tuple[Token, ...]:
    """The tokens of a source without its comments."""
    pattern = language(path)
    out, at, line = [], 0, 1
    while at < len(text):
        match = pattern.match(text, at)
        assert match is not None
        end = match.end()
        if match.lastgroup == "block":
            end = skip_block(text, at, match[0])
        elif match.lastgroup != "skip":
            out.append(Token(text[at:end], at, end, line))
        line += text.count("\n", at, end)
        at = end
    return tuple(out)


def words(tokens: Any) -> list[str]:
    return [token.text for token in tokens]


def is_name(text: str) -> bool:
    return WORD_ONLY.fullmatch(text) is not None and text not in KEYWORDS


# ---- One version of one source -----------------------------------------------------------------

OPEN, CLOSE = {"(": ")", "[": "]", "{": "}"}, {")", "]", "}"}
CLAUSES = {"ensures", "requires", "invariant", "decreases", "recommends"}
SIGNATURE_GOES_ON = {",", "&", "|", "=", "!", "<", ">", "+", "-", "*", "/", "%", ".", "?", "^", ")", "]", "else", "==",
                     "!=", "<=", ">=", "&&", "||", "==>", "<==>", "&&&", "|||"}


class Scope(NamedTuple):
    start: int
    end: int
    name: int | None


class Version:
    """A source text with its tokens, brackets and functions."""

    def __init__(self, text: str, path: str):
        self.text, self.path = text, path
        self.tokens = tokenize(text, path)
        self.braces = Path(path).suffix in BRACE
        self.pair: dict[int, int] = {}
        self.outer: list[int | None] = []
        stack: list[int] = []
        for index, token in enumerate(self.tokens):
            if token.text in CLOSE and stack and OPEN[self.tokens[stack[-1]].text] == token.text:
                opening = stack.pop()
                self.pair[opening], self.pair[index] = index, opening
            self.outer.append(stack[-1] if stack else None)
            if token.text in OPEN:
                stack.append(index)
        self.scopes = self.functions() if path.endswith(".rs") else self.commands() if path.endswith(".lean") else []

    def functions(self) -> list[Scope]:
        """Each `fn` item from its first attribute to the end of its body."""
        tokens, found = self.tokens, []
        for index in range(len(tokens) - 1):
            if tokens[index].text != "fn" or not is_name(tokens[index + 1].text):
                continue
            start = index
            while start and tokens[start - 1].text not in {";", "{", "}"}:
                start = self.pair.get(start - 1, start - 1) if tokens[start - 1].text in CLOSE else start - 1
            end = index + 2
            while end < len(tokens) and tokens[end].text not in {";", "}"}:
                if tokens[end].text in OPEN:
                    closing = self.pair.get(end, len(tokens) - 1)
                    after = tokens[closing + 1].text if closing + 1 < len(tokens) else ""
                    if tokens[end].text == "{" and after not in SIGNATURE_GOES_ON:
                        end = closing
                        break
                    end = closing
                end += 1
            found.append(Scope(start, min(end + 1, len(tokens)), index + 1))
        return found

    def commands(self) -> list[Scope]:
        """Each Lean command, which starts at the first column."""
        starts = [index for index, token in enumerate(self.tokens)
                  if (token.start == 0 or self.text[token.start - 1] == "\n") and token.text not in {"|", ")", "}", "⟩"}]
        return [Scope(start, end, start + 1 if end > start + 1 else None)
                for start, end in zip(starts, [*starts[1:], len(self.tokens)])]

    def scope(self, index: int) -> Scope:
        held = [scope for scope in self.scopes if scope.start <= index < scope.end]
        return min(held, key=lambda scope: scope.end - scope.start, default=Scope(0, len(self.tokens), None))

    def ends_clause(self, index: int) -> bool:
        """Whether this token ends a statement, an arm, a field or a contract clause."""
        text = self.tokens[index].text
        if text in {";", "{", "}"} or text in CLAUSES:
            return True
        if text != ",":
            return False
        outer = self.outer[index]
        if outer is None or self.tokens[outer].text == "{":
            return True
        return outer > 0 and self.tokens[outer - 1].text == "verus_spec"

    def statement(self, start: int, end: int) -> tuple[int, int]:
        """The smallest whole statement, arm or clause around the tokens [start, end)."""
        if not self.braces:
            # Layout is part of these languages: take the whole lines.
            first, last = self.tokens[start].line, self.tokens[end - 1].line
            while start and self.tokens[start - 1].line == first:
                start -= 1
            while end < len(self.tokens) and self.tokens[end].line == last:
                end += 1
            return start, end
        while start and not self.ends_clause(start - 1):
            start = self.pair.get(start - 1, start - 1) if self.tokens[start - 1].text in {")", "]"} else start - 1
        while end < len(self.tokens) and not self.ends_clause(end):
            end = self.pair.get(end, end) + 1 if self.tokens[end].text in {"(", "["} else end + 1
        return start, end


# ---- What the runners do with an edit ----------------------------------------------------------

def occurrences(text: str, find: str) -> int:
    """Overlapping occurrences: the strictest rule that a runner applies."""
    count, at = 0, text.find(find)
    while at != -1:
        count, at = count + 1, text.find(find, at + 1)
    return count


class Applier:
    """Apply an edit as the runner of this checkout does, or raise ValueError."""

    def __init__(self, root: Path):
        self.scoped = None
        if (root / "verification/verus" / "source_graph.py").is_file():
            sys.path.insert(0, str(root / "verification/verus"))
            try:
                import source_graph
            finally:
                sys.path.pop(0)
            # The runner's rule reads every function of the file for each edit. Read each version once.
            spans_of = lru_cache(maxsize=512)(source_graph.function_spans.__wrapped__
                                              if hasattr(source_graph.function_spans, "__wrapped__")
                                              else lambda lines, read=source_graph.function_spans: read(list(lines)))
            source_graph.function_spans = lambda lines: spans_of(tuple(lines))
            self.scoped = source_graph.mutate_source_with_offset

    def site(self, text: str, edit: dict[str, Any]) -> int:
        if not edit["find"] or edit["find"] == edit["replace"]:
            raise ValueError("the edit changes nothing")
        if edit.get("declaration") and self.scoped:
            return self.scoped(text, edit)[0]
        count = occurrences(text, edit["find"])
        if count != 1:
            raise ValueError(f"find matches {count} times")
        return text.index(edit["find"])

    def apply(self, text: str, edit: dict[str, Any]) -> str:
        at = self.site(text, edit)
        return text[:at] + edit["replace"] + text[at + len(edit["find"]):]

    def matches(self, text: str, edit: dict[str, Any]) -> bool:
        try:
            self.site(text, edit)
        except ValueError:
            return False
        return True


# ---- Git ---------------------------------------------------------------------------------------

class Repository:
    """One checkout, or one upstream clone read at a pinned commit."""

    def __init__(self, root: Path, tip: str | None = None):
        self.root, self.tip = root, tip

    def git(self, *args: str) -> str:
        done = subprocess.run(["git", *args], cwd=self.root, capture_output=True, check=False)
        return done.stdout.decode("utf-8", "replace") if done.returncode == 0 else ""

    @lru_cache(maxsize=4096)
    def blob(self, commit: str, path: str) -> str | None:
        done = subprocess.run(["git", "show", f"{commit}:{path}"], cwd=self.root, capture_output=True, check=False)
        return done.stdout.decode("utf-8", "replace") if done.returncode == 0 else None

    @lru_cache(maxsize=4096)
    def current(self, path: str) -> str | None:
        if self.tip:
            return self.blob(self.tip, path)
        file = self.root / path
        return file.read_bytes().decode("utf-8", "replace") if file.is_file() else None

    def commits(self, path: str, first_parent: bool) -> Iterator[str]:
        """The commits that changed a file, newest first. The walk goes only as far as the caller reads."""
        line = ("--first-parent",) if first_parent else ()
        walk = subprocess.Popen(["git", "log", *line, "--format=%H", self.tip or "HEAD", "--", path], cwd=self.root,
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        try:
            for commit in walk.stdout:
                yield commit.strip()
        finally:
            walk.stdout.close()
            walk.kill()
            walk.wait()

    @lru_cache(maxsize=1024)
    def source_of(self, commit: str, path: str) -> str | None:
        """The path that `commit` renamed to `path`."""
        for row in self.git("diff-tree", "-r", "-M50%", "--diff-filter=R", "--name-status", f"{commit}^1", commit).splitlines():
            _, old, new = row.split("\t")
            if new == path:
                return old
        return None

    @lru_cache(maxsize=1024)
    def moved_to(self, path: str) -> str | None:
        """The path that a deleted file was renamed to."""
        commit = next(self.commits(path, True), None) or next(self.commits(path, False), None)
        if commit is None:
            return None
        for row in self.git("diff-tree", "-r", "-M50%", "--diff-filter=R", "--name-status", f"{commit}^1", commit).splitlines():
            _, old, new = row.split("\t")
            if old == path:
                return new
        return None

    @lru_cache(maxsize=1024)
    def renamed_in(self, before: str, after: str | None, name: str, suffix: str) -> tuple[str, ...]:
        """The files that mention `name` at `before` and differ at `after`, where None is the working tree."""
        changed = [path for path in self.git("diff", "--name-only", before, *([after] if after else [])).splitlines()
                   if path.endswith(suffix)]
        if not changed:
            return ()
        rows = self.git("grep", "-l", "-w", "-F", "-e", name, before, "--", *changed[:2_000]).splitlines()
        return tuple(row.split(":", 1)[1] for row in rows)[:MAX_EVIDENCE_FILES]


# ---- Alignment and renames ---------------------------------------------------------------------

class Alignment:
    """Which token of the old version is which token of the new one."""

    def __init__(self, old: Version, new: Version):
        self.old, self.new = old, new
        self.to: dict[int, int] = {}
        self.renamed: dict[int, int] = {}
        left, right = self.lines(old), self.lines(new)
        keys = [tuple(words(old.tokens[a:b])) for a, b in left], [tuple(words(new.tokens[a:b])) for a, b in right]
        for tag, i, j, k, m in difflib.SequenceMatcher(None, *keys, autojunk=False).get_opcodes():
            if tag == "equal":
                first, second = left[i][0], right[k][0]
                for step in range(left[j - 1][1] - first):
                    self.to[first + step] = second + step
            elif tag == "replace":
                self.block(left[i][0], left[j - 1][1], right[k][0], right[m - 1][1])

    @staticmethod
    def lines(version: Version) -> list[tuple[int, int]]:
        starts = [index for index, token in enumerate(version.tokens)
                  if index == 0 or token.line != version.tokens[index - 1].line]
        return list(zip(starts, [*starts[1:], len(version.tokens)]))

    def block(self, i: int, j: int, k: int, m: int) -> None:
        if max(j - i, m - k) > MAX_DIFF_TOKENS:
            return
        a, b = words(self.old.tokens[i:j]), words(self.new.tokens[k:m])
        for tag, w, x, y, z in difflib.SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
            if tag == "equal":
                self.to.update((i + w + step, k + y + step) for step in range(x - w))
            elif tag == "replace" and x - w == z - y and all(
                    p == q or is_name(p) and is_name(q) for p, q in zip(a[w:x], b[y:z])):
                for step in range(x - w):
                    self.to[i + w + step] = k + y + step
                    self.renamed[i + w + step] = k + y + step


def declares(version: Version, index: int) -> bool:
    """Whether the name at `index` is declared or bound there, and not merely used."""
    tokens = version.tokens
    before = tokens[index - 1].text if index else ""
    after = tokens[index + 1].text if index + 1 < len(tokens) else ""
    if before in {"fn", "struct", "enum", "union", "trait", "type", "const", "static", "mod", "let", "mut", "for", "macro_rules",
                  "function", "class", "interface", "var", "def", "theorem", "lemma", "abbrev", "inductive", "structure"}:
        return True
    outer = version.outer[index]
    if version.path.endswith(".lean"):
        # A binder of the command's own signature.
        scope = version.scope(index)
        head = next((at for at in range(scope.start, scope.end) if tokens[at].text in {":=", "|", "where"}), scope.end)
        return index < head and outer is not None and after == ":"
    if outer is None:
        return False
    opening = tokens[outer].text
    if after == ":" and opening == "(":
        # A parameter: the list follows the name of a function, or its generics.
        at = outer - 1
        while at >= 0 and tokens[at].text not in {"fn", "function", ";", "{", "}", "(", ","}:
            at -= 1
        return at >= 0 and tokens[at].text in {"fn", "function"}
    if opening == "{" and (before in {"{", ",", "]", "pub", ")"}):
        # A field of a struct declaration or a variant of an enum declaration.
        at = outer - 1
        while at >= 0 and tokens[at].text not in {";", "{", "}"}:
            if tokens[at].text in {"struct", "union"}:
                return after == ":"
            if tokens[at].text == "enum":
                return after in {",", "(", "{", "}", "="}
            at = version.pair.get(at, at) - 1 if tokens[at].text in CLOSE else at - 1
    return False


class Step(NamedTuple):
    """One change of a source: the versions and the commits that hold them. No `after` is the working tree."""
    repository: Repository
    before: str
    after: str | None
    old: Version
    new: Version


def declared_rename(step: Step, alignment: Alignment, old: str, new: str) -> str | None:
    """Where the same diff renames a declaration of `old` to `new`."""
    def place(aligned: Alignment, path: str) -> str | None:
        for i, j in aligned.renamed.items():
            if aligned.old.tokens[i].text == old and aligned.new.tokens[j].text == new and declares(aligned.old, i) \
                    and declares(aligned.new, j):
                return f"{path}:{aligned.new.tokens[j].line}"
        return None

    if found := place(alignment, step.new.path):
        return found
    for path in step.repository.renamed_in(step.before, step.after, old, Path(step.new.path).suffix):
        before = step.repository.blob(step.before, path)
        after = step.repository.blob(step.after, path) if step.after else step.repository.current(path)
        if path != step.new.path and before and after and re.search(rf"\b{re.escape(new)}\b", after):
            if found := place(Alignment(Version(before, path), Version(after, path)), path):
                return found
    return None


# ---- One edit through one change ---------------------------------------------------------------

class Core(NamedTuple):
    """The tokens [start, end) that the edit changes, never none, and the text that stands there afterwards."""
    start: int
    end: int
    text: str


def core_of(version: Version, at: int, find: str, replace: str) -> Core:
    """Reduce an edit to the whole tokens it changes."""
    head = len(os.path.commonprefix([find, replace]))
    tail = len(os.path.commonprefix([find[head:][::-1], replace[head:][::-1]]))
    low, high = at + head, at + len(find) - tail
    middle = replace[head:len(replace) - tail]
    touched = [index for index, token in enumerate(version.tokens) if token.start <= high and low <= token.end]
    # A token that only borders the change belongs to it when the change could grow or cut it.
    touched = [index for index in touched
               if version.tokens[index].end > low and version.tokens[index].start < high
               or version.tokens[index].end == low and (middle[:1].strip() or low < high and version.text[low].strip())
               or version.tokens[index].start == high and (middle[-1:].strip() or low < high and version.text[high - 1].strip())]
    if not touched:
        # An insertion between two tokens has a place only beside one that the author quoted.
        before = [index for index, token in enumerate(version.tokens) if at <= token.start and token.end <= low]
        after = [index for index, token in enumerate(version.tokens) if high <= token.start and token.end <= at + len(find)]
        if not (touched := before[-1:] or after[:1]):
            raise Refusal("the edit quotes no code")
    first, last = touched[0], touched[-1] + 1
    start, end = min(low, version.tokens[first].start), max(high, version.tokens[last - 1].end)
    text = (version.text[start:low] + middle + version.text[high:end]).strip()
    if words(tokenize(text, version.path)) == words(version.tokens[first:last]):
        raise Refusal("the edit changes only comments or layout")
    return Core(first, last, text)


class Outcome(NamedTuple):
    edit: dict[str, Any]
    kinds: frozenset[str]
    renames: dict[str, str]


def rename_text(text: str, path: str, renames: dict[str, str]) -> str:
    out, at = [], 0
    for token in tokenize(text, path):
        out += [text[at:token.start], renames.get(token.text, token.text)]
        at = token.end
    return "".join([*out, text[at:]])


def count_runs(tokens: list[str], run: list[str]) -> list[int]:
    return [at for at in range(len(tokens) - len(run) + 1) if tokens[at:at + len(run)] == run]


def carry(applier: Applier, step: Step, at: int, edit: dict[str, Any]) -> Outcome:
    """Restate an edit, which stands at offset `at` of the old version, on the new version."""
    old, new = step.old, step.new
    core = core_of(old, at, edit["find"], edit["replace"])
    alignment = Alignment(old, new)
    scope = old.scope(core.start)
    kinds: set[str] = set()

    # The function.
    if scope.name is not None:
        name = alignment.to.get(scope.name)
        landed = next((s for s in new.scopes if s.name == name), None) if name is not None else None
        if landed is None:
            raise Refusal(f"`{old.tokens[scope.name].text}` was removed, moved or rewritten")
    else:
        landed = Scope(0, len(new.tokens), None)

    # The names that this change replaces within the function.
    gone, fresh = set(words(new.tokens[landed.start:landed.end])), set(words(old.tokens[scope.start:scope.end]))
    pairs: dict[str, set[str]] = {}
    for i, j in alignment.renamed.items():
        if scope.start <= i < scope.end and landed.start <= j < landed.end and old.tokens[i].text != new.tokens[j].text:
            pairs.setdefault(old.tokens[i].text, set()).add(new.tokens[j].text)
    proved: dict[str, str] = {}

    def rename(name: str) -> str:
        if name in proved:
            return proved[name]
        targets = pairs.get(name, set())
        if len(targets) != 1:
            raise Refusal(f"`{name}` was replaced by {', '.join(f'`{t}`' for t in sorted(targets)) or 'other code'}")
        target = next(iter(targets))
        if name in gone or target in fresh or sum(target in other for other in pairs.values()) != 1:
            raise Refusal(f"`{name}` became `{target}`, but not everywhere in the function, so it is another value")
        if declared_rename(step, alignment, name, target) is None:
            raise Refusal(f"`{name}` became `{target}`, and no declaration was renamed with it")
        proved[name] = target
        return target

    # The statement around the core.
    first, last = old.statement(core.start, core.end)
    first, last = max(first, scope.start), min(last, scope.end)
    if not first <= core.start < core.end <= last:
        raise Refusal("the edit reaches beyond one function")
    mapped = [alignment.to.get(index) for index in range(first, last)]
    if None in mapped or mapped != list(range(mapped[0], mapped[0] + len(mapped))):
        raise Refusal("the statement that the edit changes was itself changed")
    start, end = mapped[0], mapped[-1] + 1
    for i, j in zip(range(first, last), range(start, end)):
        if old.tokens[i].text != new.tokens[j].text:
            rename(old.tokens[i].text)
    low, high = start + core.start - first, start + core.end - first
    if not landed.start <= start < end <= landed.end:
        raise Refusal("the statement moved to another function")
    if new.braces and new.statement(low, high) != (start, end):
        raise Refusal("the statement that the edit changes was extended")

    # The occurrence.
    ours, theirs = words(old.tokens[scope.start:scope.end]), words(new.tokens[landed.start:landed.end])
    was, now = count_runs(ours, words(old.tokens[first:last])), count_runs(theirs, words(new.tokens[start:end]))
    if len(was) != len(now) or was.index(first - scope.start) != now.index(start - landed.start):
        raise Refusal(f"the statement occurs {len(now)} times in the function and occurred {len(was)} times")

    # The names that the replacement puts in.
    known, present = set(words(old.tokens)), set(words(new.tokens))
    for name in dict.fromkeys(words(tokenize(core.text, old.path))):
        if is_name(name) and name in known:
            if name in pairs and name not in gone:
                rename(name)
            elif name not in present:
                raise Refusal(f"the replacement uses `{name}`, which is gone")
    text = rename_text(core.text, old.path, proved)

    # The window: what the author quoted when it survived whole, else the statement.
    quoted = [i for i, token in enumerate(old.tokens)
              if at <= token.start and token.end <= at + len(edit["find"]) and scope.start <= i < scope.end]
    left, right = min([*quoted[:1], core.start]), max([*(i + 1 for i in quoted[-1:]), core.end])
    context = [alignment.to.get(index) for index in range(left, right)]
    whole = context and None not in context and context == list(range(context[0], context[0] + len(context))) \
        and context[0] >= landed.start and context[-1] < landed.end
    if whole:
        for i, j in zip(range(left, right), context):
            if old.tokens[i].text != new.tokens[j].text:
                try:
                    rename(old.tokens[i].text)
                except Refusal:
                    whole = False
                    break
    if whole:
        left, right = context[0], context[-1] + 1
    else:
        kinds.add("context")
        left, right = start, end
    if len(quoted) != right - left and len(quoted) and not whole or occurrences(new.text, edit["find"]) > 1:
        kinds.add("context")
    if proved:
        kinds.add("rename")

    healed = {**edit, "file": edit["file"]}
    if edit.get("declaration") and scope.name is not None and old.path.endswith(".rs"):
        name = new.tokens[landed.name].text
        if name != edit["declaration"] and old.tokens[scope.name].text == edit["declaration"]:
            rename(edit["declaration"])
            kinds.add("rename")
            healed["declaration"] = name
            if (item := edit.get("item", "")).rpartition("::")[2] == edit["declaration"]:
                healed["item"] = item.rpartition("::")[0] + "::" + name

    left, right = place_window(applier, new, landed, healed, edit, left, right, low, high, text)
    if not kinds:
        kinds.add("layout")
    changed = applier.apply(new.text, healed)
    expected = words(new.tokens[:low]) + words(tokenize(text, new.path)) + words(new.tokens[high:])
    if words(tokenize(changed, new.path)) != expected:
        raise Refusal("the repaired edit does not plant the same defect")
    return Outcome(healed, frozenset(kinds), dict(proved))


def place_window(applier: Applier, new: Version, scope: Scope, healed: dict[str, Any], edit: dict[str, Any],
                 left: int, right: int, low: int, high: int, text: str) -> tuple[int, int]:
    """Quote the fewest whole tokens around the core that the runner finds once. Fills `find` and `replace`."""
    tokens = new.tokens
    lead = edit["find"][:len(edit["find"]) - len(edit["find"].lstrip())]
    trail = edit["find"][len(edit["find"].rstrip()):]
    turn = 0
    while True:
        begin, finish = tokens[left].start, tokens[right - 1].end
        position, stop = tokens[low].start, tokens[high - 1].end
        if not text and high < right:
            stop = tokens[high].start
        # Keep the author's outer whitespace where the source still has it.
        if lead and new.text[max(0, begin - len(lead)):begin] == lead:
            begin -= len(lead)
        if trail and new.text[finish:finish + len(trail)] == trail:
            finish += len(trail)
            if not text and high == right:
                stop = finish
        healed["find"] = new.text[begin:finish]
        healed["replace"] = new.text[begin:position] + text + new.text[stop:finish]
        if applier.matches(new.text, healed):
            return left, right
        if left <= scope.start and right >= scope.end:
            raise Refusal("no quotation within the function is unique")
        if (turn % 2 == 0 or right >= scope.end) and left > scope.start:
            left -= 1
        elif right < scope.end:
            right += 1
        turn += 1


# ---- One edit through its history --------------------------------------------------------------

class Repair(NamedTuple):
    edit: dict[str, Any]
    kinds: list[str]
    renames: dict[str, str]
    # Where the text broke. None when it stands and only runs past the declaration that scopes it.
    commit: str | None


def short(commit: str | None) -> str:
    return commit[:12] if commit else "the working tree"


class Healer:
    def __init__(self, applier: Applier):
        self.applier = applier

    def located(self, text: str, edit: dict[str, Any]) -> int | None:
        """Where the edit stands: by the runner's rule, else by the only occurrence in the file."""
        try:
            return self.applier.site(text, edit)
        except ValueError:
            find = edit["find"]
            return text.index(find) if find and occurrences(text, find) == 1 else None

    def history(self, repository: Repository, path: str, edit: dict[str, Any], first_parent: bool):
        """The versions from the current one back to the last where the edit stood, newest first."""
        chain: list[tuple[str | None, str, str]] = []
        current = repository.current(path)
        assert current is not None
        if repository.tip is None and repository.blob("HEAD", path) != current:
            chain.append((None, path, current))
        for _ in range(4):
            oldest = None
            for commit in repository.commits(path, first_parent):
                oldest = commit
                text = repository.blob(commit, path)
                if text is None:
                    continue
                chain.append((commit, path, text))
                if self.located(text, edit) is not None:
                    return chain
            source = repository.source_of(oldest, path) if oldest else None
            if source is None:
                return None
            path = source
        return None

    def heal(self, repository: Repository, path: str, edit: dict[str, Any]) -> Repair:
        current = repository.current(path)
        if current is None:
            moved = repository.moved_to(path)
            raise Refusal(f"{path} is gone" + (f"; it was renamed to {moved}" if moved else ""))
        if (at := self.located(current, edit)) is not None:
            # The text stands; it only runs out of the declaration that scopes it.
            version = Version(current, path)
            tip = repository.tip or repository.git("rev-parse", "HEAD").strip()
            outcome = carry(self.applier, Step(repository, tip, repository.tip, version, version), at, edit)
            return Repair(outcome.edit, ["scope"], {}, None)
        chain = self.history(repository, path, edit, True) or self.history(repository, path, edit, False)
        if chain is None:
            raise Refusal("no version of the file ever held this text once" + self.hint(repository, path, current, edit, None))
        chain.reverse()
        try:
            return self.walk(repository, chain, edit)
        except Refusal as refusal:
            if len(chain) > 2:
                try:
                    return self.walk(repository, [chain[0], chain[-1]], edit)
                except Refusal:
                    pass
            raise Refusal(str(refusal) + self.hint(repository, path, current, edit, refusal.change, chain[0][2])) from None

    def walk(self, repository: Repository, chain: list, edit: dict[str, Any]) -> Repair:
        kinds: set[str] = set()
        renames: dict[str, str] = {}
        broken = None
        for (before, was, old), (after, now, new) in zip(chain, chain[1:]):
            if self.applier.matches(new, edit):
                continue
            at = self.located(old, edit)
            if at is None:
                raise Refusal(f"{short(after)}: the edit does not stand in the version before")
            parent = before if len(chain) == 2 or after is None else f"{after}^1"
            broken = broken or after
            try:
                outcome = carry(self.applier, Step(repository, parent or "HEAD", after, Version(old, was), Version(new, now)),
                                at, edit)
            except Refusal as refusal:
                raise Refusal(f"{short(after)}: {refusal}", (parent or "HEAD", after)) from None
            edit = outcome.edit
            kinds |= outcome.kinds
            renames |= outcome.renames
        if not self.applier.matches(chain[-1][2], edit):
            raise Refusal("the repaired text does not match once")
        return Repair(edit, sorted(kinds), renames, short(broken))

    def hint(self, repository: Repository, path: str, current: str, edit: dict[str, Any],
             change: tuple[str, str | None] | None, matched: str | None = None) -> str:
        """What a person should look at first."""
        run = words(tokenize(edit["replace"], path))
        if matched is not None and len(run) >= 3 and len(count_runs(words(tokenize(current, path)), run)) > len(
                count_runs(words(tokenize(matched, path)), run)):
            return "; THE SOURCE NOW HOLDS THE DEFECT ITSELF: read the change before the control"
        longest = max((line.strip() for line in edit["find"].splitlines()), key=len)
        if change and len(longest) >= 16:
            before, after = change
            changed = [other for other in repository.git("diff", "--name-only", before, *([after] if after else [])).splitlines()
                       if other != path and Path(other).suffix == Path(path).suffix]
            rows = repository.git("grep", "-l", "-F", "-e", longest, *([after] if after else []), "--",
                                  *changed[:2_000]).splitlines() if changed else []
            others = [row.split(":", 1)[1] if after else row for row in rows]
            if others:
                return f"; that change put the text in {', '.join(others[:3])}" + (" and others" if len(others) > 3 else "")
        return ""


# ---- Registers ---------------------------------------------------------------------------------

class Control(NamedTuple):
    register: str
    name: str
    # Each edit with the JSON path of its object.
    edits: list[tuple[tuple, dict[str, Any]]]


def is_edit(value: Any) -> bool:
    return isinstance(value, dict) and isinstance(value.get("find"), str) and isinstance(value.get("replace"), str)


def controls_in(register: str, document: Any) -> Iterator[Control]:
    """Every control of a register. A list of edits without names is one control, applied in order."""
    link = str(Path(register).with_name("Equivalences.lean"))

    def edits(items: list[tuple[tuple, dict]], file: str | None) -> list[tuple[tuple, dict]]:
        return [(path, {**edit, "file": edit.get("file") or file or link}) for path, edit in items]

    def walk(value: Any, path: tuple, file: str | None, name: str) -> Iterator[Control]:
        if isinstance(value, dict):
            file = value["file"] if isinstance(value.get("file"), str) else file
            name = value["name"] if isinstance(value.get("name"), str) else name
            if is_edit(value):
                yield Control(register, name, edits([(path, value)], file))
                return
            for key in SEQUENCES:
                items = value.get(key)
                if isinstance(items, list) and items and all(map(is_edit, items)):
                    staged = [((*path, key, index), item) for index, item in enumerate(items)]
                    if is_edit(value.get("fixture")):
                        staged.insert(0, ((*path, "fixture"), value["fixture"]))
                    yield Control(register, name, edits(staged, file))
                    return
            for key, item in value.items():
                yield from walk(item, (*path, key), file, name if key in {"controls", "units", "cases", "crates"} else key)
        elif isinstance(value, list):
            if value and all(is_edit(item) and "name" not in item for item in value):
                yield Control(register, name, edits([((*path, index), item) for index, item in enumerate(value)], file))
                return
            for index, item in enumerate(value):
                yield from walk(item, (*path, index), file, name)

    yield from walk(document, (), None, Path(register).parent.name)


def registers(root: Path) -> Iterator[tuple[str, Any, str]]:
    """The tracked JSON files under verification/ that can hold controls."""
    listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "verification"],
                            cwd=root, capture_output=True, check=True).stdout.decode("utf-8")
    for name in sorted(filter(None, listed.split("\0"))):
        if name.endswith(".json") and (root / name).is_file():
            text = (root / name).read_bytes().decode("utf-8")
            if '"find"' in text:
                yield name, json.loads(text), text


# ---- Rewriting one string of a register --------------------------------------------------------

SPACE = re.compile(r"[ \t\r\n]*")
SCALAR = re.compile(r"[^,\]}\s]+")


def spans(text: str) -> dict[tuple, tuple[int, int]]:
    """The place of every string value of a JSON text by its path."""
    from json.decoder import scanstring
    found: dict[tuple, tuple[int, int]] = {}

    def value(at: int, path: tuple) -> int:
        at = SPACE.match(text, at).end()
        if text[at] == '"':
            _, end = scanstring(text, at + 1)
            found[path] = (at, end)
            return end
        if text[at] not in "{[":
            return SCALAR.match(text, at).end()
        mapping, index = text[at] == "{", 0
        at = SPACE.match(text, at + 1).end()
        while text[at] not in "}]":
            key: Any = index
            if mapping:
                key, at = scanstring(text, at + 1)
                at = text.index(":", at) + 1
            at = SPACE.match(text, value(at, (*path, key))).end()
            if text[at] == ",":
                at = SPACE.match(text, at + 1).end()
            index += 1
        return at + 1

    value(0, ())
    return found


def rewrite(text: str, changes: dict[tuple, str]) -> str:
    """Replace string values and nothing else. A register that escapes non-ASCII text keeps doing so."""
    places = spans(text)
    ascii_only = text.isascii()
    for path in sorted(changes, key=lambda path: places[path], reverse=True):
        start, end = places[path]
        text = text[:start] + json.dumps(changes[path], ensure_ascii=ascii_only) + text[end:]
    return text


def store(path: Path, text: str) -> None:
    with tempfile.NamedTemporaryFile("wb", dir=path.parent, delete=False) as stream:
        stream.write(text.encode("utf-8"))
    os.chmod(stream.name, path.stat().st_mode)
    os.replace(stream.name, path)


# ---- The survey --------------------------------------------------------------------------------

class Upstream:
    """Sources of Logkeeper and Datum that RTDB mounts, each at the commit pinned in its lock file."""

    def __init__(self, root: Path, clones: dict[str, Path]):
        self.root = root
        locks = [lock.read_text(encoding="utf-8") for lock in (root / "Cargo.lock", root / "rust" / "Cargo.lock") if lock.is_file()]
        common = subprocess.run(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=root,
                                capture_output=True, text=True, check=False).stdout.strip()
        self.repositories: dict[str, Repository] = {}
        for name in UPSTREAMS:
            pins = {pin for lock in locks for pin in
                    re.findall(rf'source = "git\+[^"]*/{name}(?:\.git)?(?:\?[^"#]*)?#([0-9a-f]{{40}})"', lock)}
            clone = clones.get(name) or (Path(common).parent.parent / name if common else None)
            if clone and clone.is_dir() and len(pins) == 1:
                repository = Repository(clone, next(iter(pins)))
                # A clone without the pinned commit reads nothing. In one that has it, an absent file is drift.
                if repository.git("cat-file", "-t", repository.tip).strip() == "commit":
                    self.repositories[name] = repository

    def path(self, register: str, document: Any, file: str) -> tuple[str, str] | None:
        """The repository and path of a file that the runner stages from upstream, or None for a file of this checkout."""
        name, _, rest = file.partition("/")
        if name in UPSTREAMS and rest and not (self.root / file).exists():
            return name, rest
        if isinstance(document, dict) and Path(file).parent == Path(register).parent:
            for path in document.get("logkeeper_sources") or []:
                if Path(path).name == Path(file).name:
                    return "logkeeper", path
        return None


def survey(root: Path, clones: dict[str, Path] | None = None, names: frozenset[str] = frozenset(), repair: bool = True):
    """Return a report of every drifted control and the new text of each register that a repair changes."""
    applier, home, upstream = Applier(root), Repository(root), Upstream(root, clones or {})
    healer = Healer(applier)
    known: dict[str, Repair | Refusal] = {}
    held = list(registers(root))
    found = inspect(applier, home, upstream, healer, held, names, False, known)
    if not repair or not found[0]:
        return found

    def attempt(work: tuple[str, Repository, str, dict[str, Any]]) -> tuple[str, Repair | Refusal]:
        key, repository, source, edit = work
        try:
            return key, healer.heal(repository, source, edit)
        except Refusal as refusal:
            return key, refusal

    work = {row["work"][0]: row["work"] for row in found[0]}
    # Reading history waits for the disk, so the drifted edits are followed side by side.
    with ThreadPoolExecutor(max_workers=8) as pool:
        known |= pool.map(attempt, work.values())
    touched = {row["register"] for row in found[0]}
    findings, texts, _ = inspect(applier, home, upstream, healer, [row for row in held if row[0] in touched], names, True, known)
    return findings, texts, found[2]


def inspect(applier: Applier, home: Repository, upstream: Upstream, healer: Healer, held: list, names: frozenset[str],
            repair: bool, known: dict[str, Repair | Refusal]):
    """Apply every edit of the registers as the runner does. With `repair`, go on from what is known or found."""
    findings: list[dict[str, Any]] = []
    texts: dict[str, str] = {}
    counts = Counter()
    for register, document, raw in held:
        changes: dict[tuple, str] = {}
        for control in controls_in(register, document):
            if names and control.name not in names:
                continue
            counts["controls"] += 1
            staged: dict[str, str] = {}
            rows: list[dict[str, Any]] = []
            planned: dict[tuple, str] = {}
            for number, (path, edit) in enumerate(control.edits, 1):
                file = edit["file"]
                repository, source = home, file
                if (outside := upstream.path(register, document, file)) is not None:
                    if outside[0] not in upstream.repositories:
                        counts["upstream edits not read"] += 1
                        continue
                    repository, source = upstream.repositories[outside[0]], outside[1]
                text = staged[file] if file in staged else repository.current(source)
                counts["edits"] += 1
                try:
                    if text is None:
                        raise ValueError(f"{source} is missing")
                    staged[file] = applier.apply(text, edit)
                    continue
                except ValueError as error:
                    row = {"register": register, "control": control.name, "edit": number, "file": source,
                           "drift": str(error), "find": edit["find"], "replace": edit["replace"]}
                    rows.append(row)
                key = json.dumps([file, source, edit["find"], edit["replace"], edit.get("declaration"), edit.get("item")])
                if not repair:
                    row["work"] = key, repository, source, edit
                    continue
                if key not in known:
                    try:
                        known[key] = healer.heal(repository, source, edit)
                    except Refusal as refusal:
                        known[key] = refusal
                result = known[key]
                if isinstance(result, Repair) and text is not None:
                    try:
                        staged[file] = applier.apply(text, result.edit)
                    except ValueError as error:
                        result = Refusal(f"after the edits before it, {error}")
                if isinstance(result, Refusal):
                    row |= {"state": MANUAL, "reason": str(result)}
                    continue
                fields = {field: result.edit[field] for field in ("find", "replace", "declaration", "item")
                          if field in edit and result.edit[field] != edit[field]}
                planned |= {(*path, field): value for field, value in fields.items()}
                row |= {"state": HEALED, "kinds": result.kinds, "commit": result.commit, "renames": result.renames,
                        "repair": fields}
            if any(row.get("state") == MANUAL for row in rows):
                # A control is repaired whole or not at all.
                for row in rows:
                    if row["state"] == HEALED:
                        for field in ("kinds", "commit", "renames", "repair"):
                            del row[field]
                        row |= {"state": MANUAL, "reason": "another edit of this control needs a person"}
            else:
                changes |= planned
            findings += rows
        if changes:
            texts[register] = rewrite(raw, changes)
    counts["drifted edits"] = len(findings)
    return findings, texts, counts


def render(finding: dict[str, Any]) -> str:
    where = f"{finding['register']}: {finding['control']} (edit {finding['edit']}, {finding['file']})"
    state = finding.get("state")
    if state is None:
        return f"DRIFT {where}\n    {finding['drift']}: {finding['find'].strip().splitlines()[0][:110] if finding['find'].strip() else ''}"
    if state == MANUAL:
        return f"{MANUAL} {where}\n    {finding['drift']}; {finding['reason']}"
    lines = [f"{HEALED} [{', '.join(finding['kinds'])}] {where}", f"    broken by {finding['commit']}" if finding["commit"] else "    the text runs past its declaration"]
    lines += [f"    renamed {old} -> {new}" for old, new in finding["renames"].items()]
    for field, after in finding["repair"].items():
        lines += [f"    {field}:", *(f"      - {line}" for line in finding.get(field, "").split("\n")),
                  *(f"      + {line}" for line in after.split("\n"))]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="list the drifted controls without looking for repairs")
    mode.add_argument("--dry-run", action="store_true", help="show the repairs and the refusals (default)")
    mode.add_argument("--apply", action="store_true", help="write the repairs into the registers")
    parser.add_argument("--json", action="store_true", help="print one JSON report")
    parser.add_argument("--root", type=Path, default=ROOT, help="checkout to read (default: this one)")
    for name in UPSTREAMS:
        parser.add_argument(f"--{name}", type=Path,
                            help=f"clone that holds the pinned {name.capitalize()} commit (default: a sibling of this repository)")
    parser.add_argument("names", nargs="*", help="only the controls with these names")
    args = parser.parse_args(argv)
    try:
        clones = {name: clone for name in UPSTREAMS if (clone := getattr(args, name))}
        findings, texts, counts = survey(args.root.resolve(), clones, frozenset(args.names), not args.check)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"cannot read the control registers: {error}", file=sys.stderr)
        return 2
    for finding in findings:
        finding.pop("work", None)
    if args.apply:
        for register, text in texts.items():
            store(args.root.resolve() / register, text)
    if args.json:
        print(json.dumps({"counts": counts, "applied": sorted(texts) if args.apply else [], "findings": findings},
                         indent=2, ensure_ascii=False))
    else:
        for finding in findings:
            print(render(finding))
        print(", ".join(f"{count} {name}" for name, count in counts.items()))
    left = [finding for finding in findings if not (args.apply and finding.get("state") == HEALED)]
    return 1 if left else 0


if __name__ == "__main__":
    sys.exit(main())
