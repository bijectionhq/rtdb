#!/usr/bin/env python3
"""Rank the reviewed shells and trusted functions that no deterministic simulation puts under fault.

A target is a function that no proof covers: a row of `census-classified.tsv` with the status
`shell` or `trusted`, or shipped code that Verus takes without a proof (`external_body`,
`verifier::external`, a unit of the tier `trusted`). The tool follows calls from each simulation
harness of `dst-shell-map.json` through the Rust source, and says for each target which harnesses
can reach it and which classes of fault they inject.

  crash_disk        a crash, a torn, lost or damaged write, a failed read or sync
  clock             skew, a jump, a pause, an expiry
  network_wire      a lost, late, cut, repeated or refused message
  key_erasure       a key that is retired or unavailable, an erase or a restore between steps
  concurrent_retry  a race, a lost reply and its retry, a yield between two steps

A target is in one state:

  unreached  no call path from any harness
  guessed    only through a method call whose receiver the names do not settle
  unfaulted  reached, but by no harness that injects a class of fault that the target handles
  partial    reached under some of the classes that it handles
  mapped     reached under each class that it handles (or it handles none)

THIS IS A READING OF THE SOURCE, NOT A MEASUREMENT. `mapped` says that a call path exists from a
harness with that fault. It does not say that a seed took the path, nor that the fault fell there. A
function behind a match on the kind of a request counts as reached though no harness sends that kind.
`unreached` is the strong answer, with two limits: a call made only by generated code, or through
a type that no reached function names, is not seen. The names of a call are resolved by crate,
module, impl, trait and number of arguments, and a method of a type counts only when reached code
names that type. A new simulation file that no entry names counts at once, from its test functions, and
a note asks for its entry: only an entry gives its command and the injectors of its own. A type of `host_only` in the config is never one that a simulation runs.

  dst_shell_map.py                    the ranked list (--limit N, 0 for all)
  dst_shell_map.py --summary          counts by state, class, crate and harness
  dst_shell_map.py --uncovered        only `unreached` and `guessed`
  dst_shell_map.py --by-fault-class   for each class, the targets that handle it and never meet it
  dst_shell_map.py --json             everything, for a program
  dst_shell_map.py --why PATH[::FN]   the call path from each harness to one target
  dst_shell_map.py --check            refuse a harness, injector or exclusion that names nothing
  --with CHECKOUT                     join another repository, its targets and its harnesses. Its
                                      simulations then count for the shells of this one. Repeatable
  --path PREFIX                       only targets below PREFIX. Third-party code (the tier `trusted`) is told only so

The file is the same in Bijection, RTDB and Logkeeper. Each has its own `dst-shell-map.json`.
It reads files only: no compiler, prover or test runs. It keeps what it read in ~/.cache/dst-shell-map.
"""

from __future__ import annotations

import argparse
import csv
import fnmatch
import functools
import gc
import hashlib
import json
import math
import multiprocessing
import os
import pickle
import re
import subprocess
import sys
import tomllib
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONFIG = "dst-shell-map.json"
CLASSES = ("crash_disk", "clock", "network_wire", "key_erasure", "concurrent_retry")
STATES = ("unreached", "guessed", "unfaulted", "partial", "mapped")
EXPOSURE = {"unreached": 1.0, "guessed": 0.7, "unfaulted": 0.6, "partial": 0.3, "mapped": 0.0}
# What a missed fault costs: an erase or a key cannot be undone, a lost write loses data.
WEIGHT = {"key_erasure": 5, "crash_disk": 4, "concurrent_retry": 3, "network_wire": 2, "clock": 2}
TRUSTED_WEIGHT = 3

# Which faults a function handles, read from its name and its code. Words are matched in snake case
# and in camel case alike: `_` and a change of case end a word.
HANDLES = {
    "crash_disk": r"fsync|fdatasync|sync_all|sync_data|pread|pwrite|O_DIRECT|io_uring|OpenOptions|File::|fs::|"
                  r"(?<![A-Za-z])(?:[Ww]al|WAL|[Jj]ournal|[Cc]heckpoint|[Dd]isk|[Ss]pill|[Rr]eplay|[Rr]ecover[a-z]*|[Rr]eopen)(?![a-z])",
    "clock": r"Instant::|SystemTime|(?<![A-Za-z])(?:[Nn]ow|[Cc]lock|[Ww]all|[Mm]onotonic|[Dd]eadline|[Ee]xpir[a-z]*|[Ll]ease|"
             r"[Tt]imeout|[Ss]leep|[Ss]kew|[Uu]ntil)(?![a-z])",
    "network_wire": r"(?<![A-Za-z])(?:[Dd]ial|[Cc]onnect[a-z]*|[Ss]ocket|[Ss]tream|[Tt]cp|[Tt]ls|[Hh]ttp|[Gg]rpc|[Rr]pc|[Rr]esponse|"
                    r"[Tt]ransport|[Pp]eer|[Hh]andshake|[Ww]ire|[Ee]ndpoint|[Cc]hannel)(?![a-z])",
    "key_erasure": r"(?<![A-Za-z])(?:[Kk]ms|KMS|[Kk]ek|KEK|[Dd]ek|DEK|[Ee]ras[a-z]*|[Rr]etir[a-z]*|[Uu]nwrap_key|[Ww]rap_key|[Dd]estroy[a-z]*|"
                   r"[Ss]hred|[Pp]urg[a-z]*|[Tt]ombstone|[Kk]ey_?[Hh]ome|[Dd]ecrypt|[Ee]ncrypt|[Ss]egment_keys?|[Dd]ata_keys?|SegmentKey|DataKey)(?![a-z])",
    "concurrent_retry": r"compare_exchange|fetch_(?:add|sub|or|and|max)|(?<![A-Za-z])(?:[Rr]etry|[Rr]etries|[Bb]ackoff|[Cc]as|"
                        r"[Cc]onflict|[Ll]ock|[Ss]pawn|[Ss]elect!|[Nn]otify|[Ss]emaphore|[Ii]dempot[a-z]*|[Aa]mbiguous|OutcomeUnknown|"
                        r"[Rr]ace|[Bb]usy|[Ff]ence)(?![a-z])",
}
HANDLES = {name: re.compile(text) for name, text in HANDLES.items()}

# A method that the standard library also has: without the name of its type in the file, no evidence.
COMMON = set("""
abs all and and_then any append apply as_bytes as_mut as_ref as_slice as_str borrow borrow_mut build bytes chain
chars clear clone close cloned cmp collect commit contains contains_key copied count default deref drain drop elapsed
encode decode entry enumerate eq err expect extend filter filter_map find finish first flat_map flatten flush fmt fold
for_each from get get_mut get_or_insert_with hash id index init insert inspect into into_inner into_iter is_empty
is_err is_none is_ok is_some iter iter_mut join key keys kind last len load lock map map_err max min name ne new next
none notify now ok ok_or or or_default or_else parse partial_cmp path poll pop position push push_back push_str read
recv remove replace reserve reset resize retain rev run send set shutdown skip sort spawn split start state status stop
store sub sum swap take then to_owned to_string to_vec try_from try_into try_recv unwrap unwrap_or unwrap_or_default
unwrap_or_else update value values wait with write zip
""".split())
# Traits whose methods make a value: the library calls none of them by itself. `.into()`, `.parse()` and
# `Default::default()` name no type, so they are guesses. `?` makes an error out of another.
MAKERS = {"From", "TryFrom", "Default", "FromStr", "FromIterator", "Deserialize", "DeserializeOwned"}
MAKING_CALLS = {"into", "try_into", "parse", "default", "collect", "unwrap_or_default", "from_slice", "from_str"}
TEXT_TRAITS = {"Debug", "Display", "Error"}       # they name faults and handle none
MAX_GUESSES = 12        # above this many candidates a method name says nothing
KEYWORDS = {"if", "while", "for", "match", "return", "loop", "fn", "in", "as", "move", "let", "else", "unsafe",
            "async", "await", "box", "where", "impl", "dyn", "ref", "mut", "pub", "use", "crate", "super", "self"}
TEST_DIRS = {"tests", "benches", "examples", "fuzz", "fuzz_targets", "testdata", "test_support"}
TEST_FILE = re.compile(r"(?:^|/)(?:tests?|[a-z0-9_]+_tests?|test_[a-z0-9_]+|build)\.rs$")
TEST_TARGET = re.compile(r"((?:.*/)?(?:tests|benches|examples)/[^/.]+)")

LEXEME = re.compile(
    r"//[^\n]*|/\*"
    r"|(?<![A-Za-z0-9_])[bc]?r(?P<hash>#*)\"[\s\S]*?\"(?P=hash)"
    r"|(?<![A-Za-z0-9_])[bc]?\"(?:[^\"\\]|\\[\s\S])*\"|\"(?:[^\"\\]|\\[\s\S])*\""
    r"|'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^\\'\n])'")
NOT_NEWLINE = re.compile(r"[^\n]")
STRUCTURE = re.compile(
    r"[{}()\[\];]"
    r"|\bfn\s+(?P<fn>[A-Za-z_]\w*)|\b(?P<impl>impl)\b|\bmod\s+(?P<mod>[A-Za-z_]\w*)"
    r"|\b(?:trait)\s+(?P<trait>[A-Za-z_]\w*)|\b(?:struct|enum|union)\s+(?P<type>[A-Za-z_]\w*)"
    r"|\bmacro_rules!\s*(?P<macro>[A-Za-z_]\w*)")
CALL = re.compile(r"\b(?P<name>[A-Za-z_]\w*)\s*(?:(?:::\s*<[^;(){}]*?>\s*)?(?P<open>\()|!(?!=))")
PATH_VALUE = re.compile(r"(?<=::)(?P<name>[a-z_]\w*)\b(?!\s*(?:::|\(|!))")
VALUE = re.compile(r"(?<=[(,\s])(?P<name>[a-z_]\w*)(?=\s*[,)])")
OWN = re.compile(r"(?<![\w.])self\s*\.\Z")
SEGMENT = re.compile(r"[A-Za-z_]\w*\Z")
TITLE = re.compile(r"\b([A-Z]\w*)(?:::[A-Z]\w*)*")       # a variant after `Type::` is no type of its own
CLOSURE = re.compile(r"\blet\s+(?:mut\s+)?([a-z_]\w*)\s*=\s*(?:async\s+)?(?:move\s+)?\|")
BOUND = re.compile(r"\b([A-Z]\w*)\s*:(?!:)\s*((?:[^,<>{};()]|::|<[^<>]*>|\([^()]*\))+)")   # of a generic parameter
PARAMETER = re.compile(r"([a-z_]\w*)\s*:(?!:)")
WORD = re.compile(r"[A-Za-z_]\w*")
USE = re.compile(r"\buse\s+([^;]+);")
TEST_ATTR = re.compile(r"#\s*\[\s*(?:test\b|(?:\w+\s*::\s*)+test\b|test_case|rstest|cfg\s*\(\s*(?:(?:any|all)\s*\([^\]]*)?\btest\b)")
# Code that only a test build of its own crate has. `any(test, feature = "sim")` is not that.
OWN_TEST_ATTR = re.compile(r"#\s*\[\s*(?:test\b|(?:\w+\s*::\s*)+test\b|test_case|rstest|cfg\s*\(\s*(?:all\s*\([^\]]*)?\btest\b)")
GHOST_ATTR = re.compile(r"#\s*\[\s*cfg\s*\(\s*verus_keep_ghost\s*\)")
TRUST_ATTR = re.compile(r"\bexternal_body\b|\bverifier\s*::\s*external\s*\]|\bverifier\s*::\s*external\s*\)|\bverifier\s*\(\s*external\s*\)")
GHOST_FN = re.compile(r"\b(?:spec|proof)\b(?:\s*\([^)]*\))?\s*$")
CONTRACT = re.compile(r"\b(?:requires|ensures|decreases|returns)\b")
PATH_ATTR = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')


# ---------------------------------------------------------------- one file

def blank(text: str) -> str:
    """The source with comments and literals blanked. Offsets and lines stay."""
    out, at, pos = [], 0, 0
    while True:
        m = LEXEME.search(text, pos)
        if m is None:
            break
        end = m.end()
        if m.group() == "/*":
            depth = 1
            while depth:
                opened, closed = text.find("/*", end), text.find("*/", end)
                if closed < 0:
                    end = len(text)
                    break
                if 0 <= opened < closed:
                    depth, end = depth + 1, opened + 2
                else:
                    depth, end = depth - 1, closed + 2
        out.append(text[at:m.start()])
        # A quote stays for a literal: it is an argument of the call that it stands in.
        comment = m.group()[0] == "/"
        out.append(("" if comment else '"') + NOT_NEWLINE.sub(" ", text[m.start() + (not comment):end]))
        at = pos = end
    out.append(text[at:])
    return "".join(out)


def without_generics(text: str) -> str:
    """The text without anything between `<` and `>`. The `>` of an arrow closes nothing."""
    out, depth = [], 0
    for i, c in enumerate(text):
        if c == "<":
            depth += 1
        elif c == ">" and text[i - 1:i] not in ("-", "="):
            depth = max(0, depth - 1)
        elif depth == 0:
            out.append(c)
    return "".join(out)


def after_generics(code: str, at: int) -> int:
    """The bracket that opens the parameters of the function at `at`, after its generic ones."""
    m = re.compile(r"fn\s+\w+\s*").match(code, at)
    i = m.end() if m else at
    if code[i:i + 1] == "<":
        depth = 0
        while i < len(code):
            if code[i] == "<":
                depth += 1
            elif code[i] == ">" and code[i - 1] not in "-=":
                depth -= 1
                if depth == 0:
                    break
            i += 1
    return code.find("(", i)


def impl_names(header: str) -> tuple[str, str]:
    """(type, trait) of the text between `impl` and its brace."""
    head = re.split(r"\bwhere\b", without_generics(header))[0]
    parts = re.split(r"\bfor\b", head)

    def last(text):
        words = [w for w in WORD.findall(text) if w not in {"dyn", "mut", "const", "unsafe", "ref"}]
        return words[-1] if words else ""

    return (last(parts[1]), last(parts[0])) if len(parts) > 1 else (last(parts[0]), "")


def variant_payloads(text: str) -> str:
    """The text of an enum without the names of its variants: `Full(Page)` names the type Page only."""
    out, depth = [], 0
    for piece in re.split(r"([{}()\[\]])", text):
        depth += (piece in ("{", "(", "[")) - (piece in ("}", ")", "]"))
        out.append(piece if depth != 1 else TITLE.sub(" ", piece))
    return "".join(out)


def use_paths(tree: str, prefix=()) -> list[tuple[str, tuple[str, ...]]]:
    """(local name, full path) of each import. A glob has the local name `*`."""
    tree = tree.strip()
    brace = tree.find("{")
    if brace >= 0:
        head = tuple(WORD.findall(tree[:brace]))
        inner, depth, start, out = tree[brace + 1:tree.rfind("}")], 0, 0, []
        for i, c in enumerate(inner + ","):
            if c == "{":
                depth += 1
            elif c == "}":
                depth -= 1
            elif c == "," and depth == 0:
                if inner[start:i].strip():
                    out += use_paths(inner[start:i], prefix + head)
                start = i + 1
        return out
    path, _, alias = tree.partition(" as ")
    words = prefix + tuple(WORD.findall(path))
    if path.rstrip().endswith("*"):
        return [("*", words)]
    if not words:
        return []
    if words[-1] == "self":
        words = words[:-1]
    return [(alias.strip() or (words[-1] if words else ""), words)] if words else []


def arity(code: str, start: int, end: int) -> int | None:
    """Arguments between two brackets, or None when the text does not settle the number."""
    text = code[start:end]
    if "|" in text or "<" in text:
        text = without_generics(text) if "|" not in text else None
        if text is None:
            return None
    if not text.strip():
        return 0
    depth = commas = 0
    for c in text:
        if c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
        elif c == "," and depth == 0:
            commas += 1
    return commas + (0 if text.rstrip().endswith(",") else 1)


def structure(code: str):
    """Blocks of the file: functions, impls, traits, types, modules and macros, each with its attributes."""
    blocks, gated = [], []           # finished blocks; `mod name;` with attributes
    stack, brackets = [], {}         # open blocks; open bracket -> close
    opened = []                      # open brackets of the current block
    boundary, pending = 0, None
    base = [(boundary, opened)]
    for m in STRUCTURE.finditer(code):
        c = m.group()
        if c in "([":
            opened.append(m.start())
        elif c in ")]":
            if opened:
                brackets[opened.pop()] = m.start()
        elif c == "{":
            block = None
            if pending and len(opened) == pending["depth"]:
                block, pending = pending, None
                block["open"] = m.start()
            stack.append((block, boundary, opened, pending))
            boundary, opened, pending = m.end(), [], None
        elif c == "}":
            if not stack:
                continue
            block, boundary, opened, pending = stack.pop()
            if block:
                block["end"] = m.end()
                rest = code[m.end():m.end() + 80].lstrip()
                if block["kind"] == "fn" and rest[:1] in (",", "{", "&", "|", "=") and \
                        CONTRACT.search(code, block["at"], block["open"]):
                    pending = block              # that brace belonged to the contract
                    continue
                blocks.append(block)
            if not opened:
                boundary = m.end()
        elif c == ";":
            if not opened:
                if pending and pending["kind"] == "mod":
                    gated.append((pending["name"], code[pending["from"]:pending["at"]], pending["from"], pending["at"]))
                if pending and pending["kind"] == "type":
                    pending.update(open=pending["at"], end=m.end())
                    blocks.append(pending)
                pending, boundary = None, m.end()
        elif pending is None and not opened:
            kind = m.lastgroup
            pending = {"kind": kind, "name": m.group(kind), "at": m.start(), "from": boundary, "depth": 0,
                       "outer": [b for b, *_ in stack if b]}
    return blocks, gated, brackets


def path_before(code: str, at: int) -> tuple[str, ...]:
    """The segments of the path that ends with `::` at `at`, without their generic arguments."""
    out = []
    while True:
        head = code[max(0, at - 200):at].rstrip()
        if not head.endswith("::"):
            return tuple(reversed(out))
        head = head[:-2].rstrip()
        if head.endswith(">"):
            depth, i = 0, len(head)
            while i > 0:
                i -= 1
                if head[i] == ">" and head[i - 1:i] not in ("-", "="):
                    depth += 1
                elif head[i] == "<":
                    depth -= 1
                    if depth == 0:
                        break
            head = head[:i].rstrip()
            head = head[:-2].rstrip() if head.endswith("::") else head
        m = SEGMENT.search(head, max(0, len(head) - 80))
        if m is None:
            return tuple(reversed(out))
        out.append(m.group())
        at -= len(code[max(0, at - 200):at]) - m.start()


def file_is_test(path: str) -> bool:
    return bool(TEST_DIRS & set(path.split("/")[:-1])) or bool(TEST_FILE.search(path))


def read_file(path: str) -> dict:
    """Everything the graph needs from one file. Runs in a worker process."""
    text = Path(path).read_text(errors="replace")
    code = blank(text)
    blocks, declared, brackets = structure(code)
    starts = [0] + [m.end() for m in re.finditer("\n", code)]
    line = lambda pos: bisect_right(starts, pos)
    whole_test = bool(re.search(r"#!\[\s*cfg\s*\(\s*(?:any\s*\(\s*)?test\b", code[:6000]))
    imports, globs = {}, []
    for m in USE.finditer(code):
        for name, full in use_paths(m.group(1)):
            globs.append(full) if name == "*" else imports.__setitem__(name, full)
    fns, types, traits = [], [], []
    local = {b["name"] for b in blocks if b["kind"] == "fn"}
    for block in blocks:
        kind = block["kind"]
        attrs = code[block["from"]:block["at"]]
        outer = block["outer"]
        attrs_all = [attrs] + [code[b["from"]:b["at"]] for b in outer]
        if any(GHOST_ATTR.search(a) for a in attrs_all):
            continue
        if kind == "type":
            parts = code[block["at"]:block["end"]]
            parts = variant_payloads(parts) if parts.startswith("enum") else parts
            types.append((block["name"], sorted(set(TITLE.findall(parts)) - {block["name"]})))
        if kind == "trait":
            traits.append(block["name"])
        if kind not in ("fn", "macro") or (kind == "fn" and GHOST_FN.search(attrs)):
            continue
        self_type = trait = ""
        for b in outer:
            if b["kind"] == "impl":
                self_type, trait = impl_names(code[b["at"] + 4:b["open"]])
            elif b["kind"] == "trait":
                self_type, trait = b["name"], b["name"]
            elif b["kind"] == "fn":
                self_type = trait = ""
        bracket = after_generics(code, block["at"])
        close = brackets.get(bracket, -1)
        params, has_self = None, False
        if kind == "fn" and 0 <= bracket < block["open"] and close > 0:
            params = arity(code, bracket + 1, close)
            has_self = bool(re.match(r"\s*(?:&\s*(?:'\w+\s*)?)?(?:mut\s+)?self\b", code[bracket + 1:close]))
            if has_self and params is not None:
                params -= 1
        calls = set()
        start, end = block["open"], block["end"]
        # A parameter of this name hides the function: `replay(&log, state)` runs the closure it was given.
        bound = set(CLOSURE.findall(code, start, end))
        if params is not None:
            bound.update(PARAMETER.findall(code, bracket + 1, close))
        for m in CALL.finditer(code, start, end):
            name, at = m.group("name"), m.start()
            segments = path_before(code, at)
            if not m.group("open"):
                calls.add(("macro", (), name, None))
                continue
            if name in KEYWORDS:
                continue
            close = brackets.get(m.end() - 1)
            count = arity(code, m.end(), close) if close else None
            before = code[max(0, at - 24):at].rstrip()
            if segments:
                calls.add(("path", segments, name, count))
            elif before.endswith("..") or not before.endswith((".", ">::")):
                if not name[0].isupper() and name not in bound:
                    calls.add(("plain", (), name, count))
            elif before.endswith("."):
                calls.add(("self" if OWN.search(before) else "method", (), name, count))
            else:
                calls.add(("method", (), name, None))         # `<T as Trait>::name(`
        for m in PATH_VALUE.finditer(code, start, end):
            segments = path_before(code, m.start())
            if segments:
                calls.add(("path", segments, m.group("name"), None))
        for m in VALUE.finditer(code, start, end):            # a function handed on by name
            if m.group("name") in local or m.group("name") in imports:
                calls.add(("value", (), m.group("name"), None))
        shape = code[block["at"]:block["end"]]
        fns.append({
            "name": block["name"], "kind": kind, "type": self_type, "trait": trait, "line": line(block["at"]),
            "lines": line(block["end"]) - line(block["at"]) + 1, "params": params, "self": has_self,
            "test": whole_test or any(TEST_ATTR.search(a) for a in attrs_all),
            "own_test": whole_test or any(OWN_TEST_ATTR.search(a) for a in attrs_all),
            "trusted": any(TRUST_ATTR.search(a) for a in attrs_all),
            "calls": sorted(calls, key=repr), "names": frozenset(TITLE.findall(shape)), "span": (block["at"], block["end"]),
            "bounds": {name: frozenset(TITLE.findall(traits)) for text in
                       [code[b["at"]:b["open"]] for b in outer if b["kind"] == "impl"] + [code[block["at"]:block["open"]]]
                       for name, traits in BOUND.findall(text)},
            "mods": tuple(b["name"] for b in outer if b["kind"] == "mod"),
        })
    gated = []
    for name, attrs, start, at in declared:
        why = next((why for why, pattern in (("own_test", OWN_TEST_ATTR), ("test", TEST_ATTR), ("ghost", GHOST_ATTR),
                                             ("trusted", TRUST_ATTR)) if pattern.search(attrs)), "")
        if why:
            renamed = PATH_ATTR.search(text[start:at])
            gated.append((renamed.group(1) if renamed else name, why))
    return {"fns": fns, "types": types, "traits": traits, "imports": imports, "globs": globs, "gated": gated,
            "names": frozenset(TITLE.findall(code))}


def read_repo(repo: Repo, jobs: int) -> dict:
    """The files of a repository. What was read is kept under the user's cache directory by the digest of the
    file and of the reader above, so another worktree or a later commit reads only what changed."""
    kept = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")) / "dst-shell-map" / f"{repo.name}.pickle"
    engine = hashlib.sha256(Path(__file__).read_text().partition("\ndef read_repo(")[0].encode()).digest()
    digests = {p: hashlib.sha256(engine + (repo.root / p).read_bytes()).digest() for p in repo.rust()}
    try:
        known = pickle.loads(kept.read_bytes())
    except (OSError, EOFError, pickle.UnpicklingError):
        known = {}
    todo = sorted({d: p for p, d in digests.items() if d not in known}.items(), key=lambda kv: kv[1])
    if todo:
        with multiprocessing.get_context("fork").Pool(jobs) as pool:
            read = pool.map(read_file, [str(repo.root / p) for _, p in todo], 32)
        known.update({d: data for (d, _), data in zip(todo, read)})
        kept.parent.mkdir(parents=True, exist_ok=True)
        fresh = kept.with_suffix(f".{os.getpid()}")
        fresh.write_bytes(pickle.dumps({d: known[d] for d in digests.values()}, pickle.HIGHEST_PROTOCOL))
        fresh.replace(kept)
    return {(repo.name, p): known[d] for p, d in digests.items()}


# ---------------------------------------------------------------- one repository

class Repo:
    def __init__(self, config: Path):
        self.config_path = config
        self.config = json.loads(config.read_text())
        self.home = config.parent
        self.scope = json.loads((self.home / "census-scope.json").read_text())
        self.root = (self.home / self.scope["root"]).resolve()
        self.name = self.scope["name"]
        self.units = sorted(self.scope["units"], key=lambda u: -len(u["prefix"]))
        self.files = self.tracked()
        self.errors, self.adopted = self.config_errors(), []
        self.adopt()
        with (self.home / "census-classified.tsv").open(newline="") as handle:
            self.classified = [r for r in csv.DictReader(handle, delimiter="\t") if r["status"] in ("shell", "trusted")]

    def tracked(self) -> list[str]:
        out = subprocess.check_output(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                                      cwd=self.root, text=True)
        return sorted({p for p in out.split("\0") if p and (self.root / p).is_file()})

    def rust(self) -> list[str]:
        """Shipped code, tests and harnesses. Under `verification/` only what an entry names."""
        named = {p for h in self.config["harnesses"] for p in self.match(h["files"] + h.get("support", []))}
        return [p for p in self.files if p.endswith(".rs") and (p in named or not self.unscoped(p))]

    def match(self, patterns) -> list[str]:
        return sorted({p for g in patterns for p in ([g] if g in self.file_set() else fnmatch.filter(self.files, g))})

    def file_set(self):
        if not hasattr(self, "_set"):
            self._set = set(self.files)
        return self._set

    def unscoped(self, path: str) -> bool:
        """The census reads nothing here, and only a harness entry brings a file of it in."""
        return path.startswith(tuple(self.scope.get("exclude", [])))

    def tier(self, path: str) -> str:
        if self.unscoped(path):
            return "out-of-scope"
        return next((u["tier"] for u in self.units if path.startswith(u["prefix"])), "kernel")

    def config_errors(self) -> list[str]:
        """What `--check` refuses, apart from an injector that matches nothing."""
        errors, named = [], set()
        for h in self.config["harnesses"]:
            if set(h) - {"name", "files", "roots", "support", "run", "note"} or not h.get("run"):
                errors.append(f"harness {h.get('name')}: needs name, files and run, and may have roots, support and note")
            for g in h["files"] + h.get("support", []):
                found = self.match([g])
                named.update(found)
                if not found:
                    errors.append(f"harness {h['name']}: {g} names no file")
        repeated = [n for n, k in Counter(h["name"] for h in self.config["harnesses"]).items() if k > 1]
        errors += [f"harness {n}: named twice" for n in repeated]
        for i in self.config["injectors"]:
            if i.get("class") not in CLASSES or not i.get("what"):
                errors.append(f"injector {i.get('pattern')}: needs a class of {', '.join(CLASSES)} and what it does")
        for x in self.config.get("not_harness", []):
            found = self.match([x["files"]])
            named.update(found)
            if not found or not x.get("reason"):
                errors.append(f"not_harness {x['files']}: names no file or gives no reason")
        errors += [f"host_only {h.get('type')}: gives no reason" for h in self.config.get("host_only", []) if not h.get("reason")]
        looks = re.compile(self.config["harness_files"])
        self.unnamed = [p for p in self.files if p.endswith(".rs") and looks.search(p) and p not in named]
        return errors

    def adopt(self):
        """Take each simulation file that no entry names as a harness that starts at its test functions."""
        taken = {h["name"] for h in self.config["harnesses"]}
        for p in self.unnamed:
            name = Path(p).stem if Path(p).stem not in taken else p
            taken.add(name)
            self.adopted.append(name)
            self.config["harnesses"].append({"name": name, "files": [p], "run": f"not stated: see {p}"})

    def host_only(self) -> set[str]:
        """Types that stand for the real machine: a port names them in every build and no simulation builds them."""
        return {h["type"] for h in self.config.get("host_only", [])}

    def crates(self) -> list[dict]:
        """Packages with their Rust name and the Rust names of what they depend on."""
        manifests = {p: tomllib.loads((self.root / p).read_text()) for p in self.files if Path(p).name == "Cargo.toml"}
        renames = {}
        for data in manifests.values():
            for name, spec in data.get("workspace", {}).get("dependencies", {}).items():
                renames[name] = spec.get("package", name) if isinstance(spec, dict) else name
        out = []
        for path, data in manifests.items():
            if "package" not in data:
                continue
            tables = [data, *data.get("target", {}).values()]
            needs, dev = {}, set()
            for table in tables:
                for section in ("dependencies", "dev-dependencies"):
                    for name, spec in table.get(section, {}).items():
                        package = spec.get("package", renames.get(name, name)) if isinstance(spec, dict) else name
                        key = name.replace("-", "_")
                        if section == "dev-dependencies" and key not in needs:
                            dev.add(key)
                        needs[key] = package
            package = data["package"]["name"]
            out.append({"dir": str(Path(path).parent), "package": package, "needs": needs, "dev": dev,
                        "lib": data.get("lib", {}).get("name", package).replace("-", "_")})
        return out


# ---------------------------------------------------------------- the call graph

class Graph:
    """Functions of all joined repositories, and the calls between them by name."""

    def __init__(self, repos: list[Repo], jobs: int):
        self.repos = {r.name: r for r in repos}
        self.injectors = [(r.name, i) for r in repos for i in r.config["injectors"]]
        self.files = {}
        for r in repos:
            self.files.update(read_repo(r, jobs))
        self.place()
        self.index()
        self.link(jobs)

    # ---- crates and gates

    def place(self):
        for key in self.files:
            self.inherit(*key)
        self.crate_dirs, self.crate_ids, by_package = {}, {}, {}
        for r in self.repos.values():
            for c in r.crates():
                c["repo"], c["id"] = r.name, f"{r.name}:{c['dir']}"
                self.crate_dirs[(r.name, c["dir"])] = c
                by_package.setdefault(c["package"], c)
        self.crates = {c["id"]: c for c in self.crate_dirs.values()}
        for c in self.crates.values():
            c["externs"] = {n: by_package[p]["id"] for n, p in c["needs"].items() if p in by_package}
            c["externs"][c["lib"]] = c["id"]
            for n, p in c["needs"].items():
                if p in by_package:
                    c["externs"].setdefault(by_package[p]["lib"], by_package[p]["id"])
        plain = {c["id"]: {by_package[p]["id"] for n, p in c["needs"].items() if p in by_package and n not in c["dev"]}
                 for c in self.crates.values()}
        self.ships_with = {}
        for start in self.crates:
            seen, todo = {start}, [start]
            while todo:
                for other in plain[todo.pop()]:
                    if other not in seen:
                        seen.add(other)
                        todo.append(other)
            self.ships_with[start] = seen
        # Only the tests of a crate see its dev-dependencies, and each of those only what it ships with.
        self.visible = {c["id"]: {c["id"]}.union(*(self.ships_with[o] for o in set(c["externs"].values())))
                        for c in self.crates.values()}
        self.gates = {}
        for (repo, path), data in self.files.items():
            here = Path(path)
            below = here.parent if here.name in ("mod.rs", "lib.rs", "main.rs") else here.with_suffix("")
            for name, why in data["gated"]:
                targets = [here.parent / name] if name.endswith(".rs") else [below / f"{name}.rs", below / name / "mod.rs"]
                for t in targets:
                    self.gates[(repo, os.path.normpath(t))] = why

    def inherit(self, repo: str, path: str) -> dict:
        """The file with what `use super::*` takes from its parent: the names there and its imports."""
        data = self.files[(repo, path)]
        if "scope" in data:
            return data
        data = self.files[(repo, path)] = {**data, "scope": data["names"]}      # the kept copy stays as it was read
        ups = max((len(g) for g in data["globs"] if set(g) == {"super"}), default=0)
        here = Path(path)
        for _ in range(ups):
            folder = here.parent.parent if here.name == "mod.rs" else here.parent
            around = (folder.parent / f"{folder.name}.rs", *(folder / n for n in ("mod.rs", "lib.rs", "main.rs")))
            here = next((p for p in around if (repo, str(p)) in self.files and p != here), None)
            if here is None:
                break
            parent = self.inherit(repo, str(here))
            data["scope"] = data["scope"] | parent["scope"]
            data["imports"] = {**parent["imports"], **data["imports"]}
        return data

    def crate_of(self, repo: str, path: str) -> str | None:
        if (repo, path) not in self.crate_ids:
            homes = (self.crate_dirs.get((repo, str(parent))) for parent in Path(path).parents)
            self.crate_ids[(repo, path)] = next((home["id"] for home in homes if home), None)
        return self.crate_ids[(repo, path)]

    def gate(self, repo: str, path: str) -> str:
        if (repo, path) in self.gates:
            return self.gates[(repo, path)]
        for parent in Path(path).parents:
            if str(parent) == ".":
                break
            for key in (str(parent) + ".rs", str(parent / "mod.rs")):
                if key != path and (repo, key) in self.gates:
                    return self.gates[(repo, key)]
        return ""

    # ---- functions by name

    def index(self):
        self.fns, self.methods, self.free, self.macros = [], defaultdict(list), defaultdict(list), defaultdict(list)
        self.members, self.in_file = defaultdict(list), defaultdict(list)
        self.type_parts, self.own_traits, self.homes = defaultdict(set), set(), defaultdict(set)
        self.trait_homes = defaultdict(set)
        for (repo, path), data in sorted(self.files.items()):
            gate = self.gate(repo, path)
            if gate == "ghost":
                continue
            crate, tier, file_test = self.crate_of(repo, path), self.repos[repo].tier(path), file_is_test(path)
            stem = Path(path).stem
            module = Path(path).parent.name if stem in ("mod", "lib", "main") else stem
            self.own_traits.update(data["traits"])
            for name in data["traits"]:
                self.trait_homes[name].add(crate)
            for name, parts in data["types"]:
                self.type_parts[(crate, name)].update((repo, path, p) for p in parts)
                self.homes[name].add(crate)
            for f in map(dict, data["fns"]):          # one text can stand at two paths
                f.update(repo=repo, path=path, crate=crate, module=module,
                         shipped=not (f["test"] or file_test or gate in ("test", "own_test") or tier == "out-of-scope"),
                         own_test=f["own_test"] or gate == "own_test",
                         trusted=f["trusted"] or gate == "trusted" or tier == "trusted", third_party=tier == "trusted")
                n = len(self.fns)
                self.fns.append(f)
                self.in_file[(repo, path)].append(n)
                if f["kind"] == "macro":
                    self.macros[f["name"]].append(n)
                elif f["type"]:
                    self.members[(f["type"], f["name"])].append(n)
                    if f["trait"] and f["trait"] != f["type"]:
                        self.members[(f["trait"], f["name"])].append(n)
                    self.methods[f["name"]].append(n)
                else:
                    self.free[f["name"]].append(n)
        self.host_types = {r.name: r.host_only() for r in self.repos.values()}
        self.dispatched = defaultdict(list)       # method name -> implementations of our own traits
        for name, found in self.methods.items():
            self.dispatched[name] = [n for n in found if self.fns[n]["trait"] in self.own_traits
                                     and self.fns[n]["type"] not in self.host_types[self.fns[n]["repo"]]]
        self.near = {}
        for key, data in self.files.items():
            externs = self.crates[self.crate_of(*key)]["externs"] if self.crate_of(*key) else {}
            heads = {full[0] for full in data["imports"].values()} | {g[0] for g in data["globs"] if g} \
                | {call[1][0] for f in data["fns"] for call in f["calls"] if call[1]}
            crate = self.crate_of(*key)
            self.near[key] = self.visible.get(crate, {crate}) if any(g and g[0] in ("super", "crate") for g in data["globs"]) \
                else {crate}.union(*(self.ships_with[externs[h]] for h in heads if h in externs))
        self.meaning = {}
        self.type_parts = {key: {k for repo, path, p in parts for k in self.types(p, key[0], repo, path)}
                           for key, parts in self.type_parts.items()}
        for f in self.fns:
            where = f["crate"], f["repo"], f["path"]
            f["owner"] = self.types(f["type"], *where)
            f["uses"] = {k for t in f["names"] for k in self.types(t, *where)}
        self.file_types = {(repo, path): {k for t in data["names"] for k in self.types(t, self.crate_of(repo, path), repo, path)}
                           for (repo, path), data in self.files.items()}
        # The library calls these itself: a drop at the end of a scope, a loop, `?`, a format, a poll.
        self.driven, self.made = defaultdict(list), defaultdict(list)
        for n, f in enumerate(self.fns):
            if f["trait"] and f["trait"] not in self.own_traits and f["type"] not in self.host_types[f["repo"]]:
                made = f["trait"] in MAKERS and not (f["trait"] == "From" and f["type"].endswith("Error"))
                for key in f["owner"]:
                    (self.made if made else self.driven)[key].append(n)

    def types(self, name, crate, repo, path) -> frozenset:
        """The types (crate, name) that a name can mean in this file: what it imports, else its own crate's, else one
        of a crate that the file names. A file that takes the names of its parent can mean any visible crate's."""
        key = name, repo, path
        if key not in self.meaning:
            self.meaning[key] = self.mean(name, crate, repo, path)
        return self.meaning[key]

    def mean(self, name, crate, repo, path) -> frozenset:
        if not name or not self.homes.get(name) and name not in self.files[(repo, path)]["imports"]:
            return frozenset()
        data = self.files[(repo, path)]
        full = data["imports"].get(name)
        if full:
            if full[0] in ("std", "core", "alloc"):
                return frozenset()
            home = self.crates[crate]["externs"].get(full[0]) if crate in self.crates else None
            name = full[-1]
            if home:
                homes = self.homes.get(name, set())
                return frozenset({(home, name)}) if home in homes else \
                    frozenset((c, name) for c in homes if c in self.ships_with[home])
        homes = self.homes.get(name, set())
        if crate in homes:
            return frozenset({(crate, name)})
        near = self.near[(repo, path)]
        return frozenset((c, name) for c in homes if c in near)

    def may_call(self, f, n) -> bool:
        """Code that is not a test calls no test, and no other crate or test target calls one. Nothing that a
        harness runs calls a type of `host_only`."""
        t = self.fns[n]
        if t["type"] in self.host_types[t["repo"]]:
            return f["type"] == t["type"] and f["repo"] == t["repo"]
        if t["own_test"]:
            return t["crate"] == f["crate"] and (f["own_test"] or not f["shipped"] and f["path"] == t["path"])
        target = self.target_of(t["repo"], t["path"])
        return not target or (t["repo"] == f["repo"] and f["path"].startswith((target + ".", target + "/")))

    @functools.lru_cache(maxsize=None)
    def target_of(self, repo: str, path: str) -> str:
        """The test target that alone has this file, or nothing: `tests/support/` belongs to each that mounts it."""
        found = TEST_TARGET.match(path)
        own = found and any((repo, found[1] + end) in self.files for end in (".rs", "/main.rs"))
        return found[1] if own else ""

    def fits(self, n: int, count: int | None, as_method: bool) -> bool:
        f = self.fns[n]
        if count is None or f["params"] is None:
            return True
        return count == f["params"] or (not as_method and f["self"] and count == f["params"] + 1)

    def nearest(self, found, crate: str, wanted: str | None, repo: str, path: str) -> tuple[list[int], bool]:
        """The candidates of the closest home, and whether they are of one crate."""
        found = [n for n in found if self.fns[n]["crate"] in self.visible.get(crate, {crate})]
        for test in (lambda f: f["path"] == path and f["repo"] == repo,
                     lambda f: wanted is not None and f["crate"] == wanted,
                     lambda f: f["crate"] == crate):
            near = [n for n in found if test(self.fns[n])]
            if near:
                return near, True
        return found, len({self.fns[n]["crate"] for n in found}) <= 1

    @functools.lru_cache(maxsize=None)
    def method_pool(self, crate: str, name: str, count: int | None, shipped: bool) -> list[int]:
        visible = (self.ships_with if shipped else self.visible).get(crate, {crate})
        return [n for n in self.methods.get(name, ()) if self.fns[n]["crate"] in visible and self.fits(n, count, True)]

    def dispatch(self, f: dict, name: str, count: int | None, traits=None) -> list:
        """Implementations of a trait that the caller sees, in whatever crate they are. A crate above the caller, or
        the harness itself, may give the port its type, so `admits` decides for each harness."""
        visible = self.visible.get(f["crate"], {f["crate"]})
        return [(n, True, True) for n in self.dispatched.get(name, ())
                if (traits is None or self.fns[n]["trait"] in traits) and self.fns[n]["type"] != self.fns[n]["trait"]
                and self.trait_homes[self.fns[n]["trait"]] & visible and self.fits(n, count, True)]

    def resolve(self, f: dict, call, data: dict):
        """(callee, sure, needs a live type) for one call."""
        how, segments, name, count = call
        crate, repo, path = f["crate"], f["repo"], f["path"]
        visible = (self.ships_with if f["shipped"] else self.visible).get(crate, {crate})
        externs = self.crates[crate]["externs"] if crate in self.crates else {}
        near = lambda found, wanted=None: self.nearest(
            [n for n in found if self.fns[n]["crate"] in visible and self.may_call(f, n)], crate, wanted, repo, path)
        if how == "macro":
            found, sure = near(self.macros.get(name, ()))
            return [(n, sure, False) for n in found]
        if how == "path":
            head = segments[0]
            full = data["imports"].get(head, (head,)) + segments[1:]
            wanted = externs.get(full[0])
            owner = full[-1]
            if owner == "Self":
                owner = f["type"]
            if owner in f["bounds"]:             # `P::step(..)` runs the plan that the caller chose
                return self.dispatch(f, name, None, f["bounds"][owner])
            if owner[:1].isupper():
                found = [n for n in self.members.get((owner, name), ()) if self.fits(n, count, False)]
                if owner in self.own_traits:
                    own = [(n, True, False) for n in found if self.fns[n]["type"] == owner]
                    return own + [(n, True, True) for n in found if self.fns[n]["type"] != owner and n in
                                  {k for k, _, _ in self.dispatch(f, name, None, {owner})}]
                found, sure = near(found, wanted)
                # Naming a trait calls whichever implementation runs.
                return [(n, sure and (self.fns[n]["type"] == owner or owner not in MAKERS), self.fns[n]["type"] != owner)
                        for n in found]
            pool = [n for n in self.free.get(name, ()) if self.fits(n, count, False)]
            local = full[0] in ("self", "super", "crate")
            if local and owner != full[0]:
                own = [n for n in pool if self.fns[n]["crate"] == crate and self.may_call(f, n)]
                exact = [n for n in own if self.fns[n]["module"] == owner or owner in self.fns[n]["mods"]]
                # The module may hand on a function of a module below it.
                own = exact or [n for n in own if f"/{owner}/" in self.fns[n]["path"]] or own
                return [(n, len(own) == 1 or own is exact, False) for n in own]
            pool, _ = near(pool, wanted) if wanted or local else \
                ([n for n in pool if self.fns[n]["crate"] in visible and self.may_call(f, n)], True)
            exact = [n for n in pool if self.fns[n]["module"] == owner or owner in self.fns[n]["mods"]]
            if exact:
                exact, sure = near(exact, wanted)
                return [(n, sure, False) for n in exact]
            if wanted or owner in ("self", "super", "crate"):
                return [(n, len(pool) == 1, False) for n in pool]
            return []
        if how in ("plain", "value"):
            pool = [n for n in self.free.get(name, ()) if self.fits(n, count, False)]
            here = [n for n in pool if self.fns[n]["path"] == path and self.fns[n]["repo"] == repo and self.may_call(f, n)]
            if here:
                return [(n, True, False) for n in here]
            full = data["imports"].get(name)
            if full and len(full) > 1:
                pool = [n for n in self.free.get(full[-1], ()) if self.fits(n, count, False)]
                pool, _ = near(pool, externs.get(full[0]))
                exact = [n for n in pool if self.fns[n]["module"] == full[-2] or full[-2] in self.fns[n]["mods"]] or pool
                return [(n, len(exact) == 1 or len(exact) < len(pool), False) for n in exact]
            if how == "value":
                return []
            if not data["globs"]:
                return []           # a bare name of another module needs an import
            wanted = next((externs[g[0]] for g in data["globs"] if g and g[0] in externs), None)
            pool = [n for n in pool if self.fns[n]["crate"] in (crate, wanted) and self.may_call(f, n)]
            return [(n, len(pool) == 1, False) for n in pool]
        pool = [n for n in self.method_pool(crate, name, count, f["shipped"]) if self.may_call(f, n)
                and (name not in COMMON or self.fns[n]["shipped"] or not f["shipped"])]
        if how == "self" and f["type"]:
            own = [n for n in pool if f["type"] in (self.fns[n]["type"], self.fns[n]["trait"])
                   or (f["trait"] and f["trait"] == self.fns[n]["type"])]
            if own:
                own, _ = near(own)
                own = [(n, True, self.fns[n]["type"] != f["type"]) for n in own]
                # A default method of a trait calls the method of whichever type it runs for.
                return own + (self.dispatch(f, name, count, {f["type"]}) if f["type"] in self.own_traits else [])
        here = self.file_types[(repo, path)]
        named = [n for n in pool if self.fns[n]["owner"] & here
                 or (self.fns[n]["trait"] and self.fns[n]["trait"] in data["scope"])]
        ports = self.dispatch(f, name, count, data["scope"])
        if named or ports:
            # An iterator has a `next` too: a common name needs its type in this function or in a field of `self`.
            close = f["uses"].union(*(self.type_parts.get(t, ()) for t in f["owner"]))
            return [(n, name not in COMMON or bool(self.fns[n]["owner"] & close or self.fns[n]["trait"] in f["names"]), True)
                    for n in named] + ports
        if name not in COMMON:
            # A field can hold a port whose trait only its own file names.
            ports = self.dispatch(f, name, count)
            if ports:
                one = len({self.fns[n]["trait"] for n, _, _ in ports}) == 1
                return [(n, one, True) for n, _, _ in ports]
        if name in COMMON or not pool or len(pool) > MAX_GUESSES:
            return []
        return [(n, len(pool) == 1, True) for n in pool]

    def link(self, jobs: int):
        global GRAPH
        GRAPH = self
        homes = [list(ns) for ns in self.in_file.values()]
        self.edges, callers = [()] * len(self.fns), Counter()
        with multiprocessing.get_context("fork").Pool(jobs) as pool:
            for done in pool.imap_unordered(link_file, homes, 64):
                for n, out in done:
                    self.edges[n] = out
                    if self.fns[n]["shipped"]:
                        callers.update(c for c, sure, _ in out if sure)
        self.callers = callers

    @functools.lru_cache(maxsize=4096)
    def text(self, repo: str, path: str) -> str:
        return blank((self.repos[repo].root / path).read_text(errors="replace"))

    def faults(self, n: int):
        """(injector, line) for each injector that the text of a function matches."""
        f = self.fns[n]
        code, (start, end) = self.text(f["repo"], f["path"]), f["span"]
        for i, (_, spec) in enumerate(self.injectors):
            m = re.compile(spec["pattern"]).search(code, start, end)
            if m:
                yield i, code.count("\n", 0, m.start()) + 1

    def handles(self, n: int) -> list[str]:
        f = self.fns[n]
        if f["trait"] in TEXT_TRAITS:
            return []
        code, span = self.text(f["repo"], f["path"]), f["span"]
        return [c for c in CLASSES if HANDLES[c].search(code, *span)]

    # ---- what one harness reaches

    def reach(self, roots, own_files) -> tuple[dict[int, int], dict[int, int]]:
        """Functions reached by settled calls and by guesses, each with the function that called it."""
        sure, live, waiting = {n: -1 for n in roots}, set(), defaultdict(list)
        homes = {self.fns[n]["crate"] for n in roots}
        linked = set().union(*(self.visible.get(c, {c}) for c in homes))
        targets = {self.target_of(self.fns[n]["repo"], self.fns[n]["path"]) for n in roots}

        def admits(n) -> bool:
            """The harness links the crate of the function, tests only of its own crate and target, and of the files
            outside the census (`verification/dst`, where one crate holds many binaries) those that its entry names."""
            f = self.fns[n]
            if self.repos[f["repo"]].unscoped(f["path"]) and (f["repo"], f["path"]) not in own_files:
                return False
            return f["crate"] in linked and (not f["own_test"] or f["crate"] in homes) and \
                self.target_of(f["repo"], f["path"]) in targets | {""}

        guesses = {}

        def grow(todo, seen, follow_guesses):
            while todo:
                n = todo.pop()
                if any(call[2] in MAKING_CALLS for call in self.fns[n]["calls"]):
                    for t in self.fns[n]["uses"]:
                        for callee in self.made.get(t, ()):
                            if callee in sure or callee in seen or not admits(callee):
                                continue
                            if follow_guesses:
                                seen[callee] = n
                                todo.append(callee)
                            else:
                                guesses.setdefault(callee, n)
                fresh = [t for t in self.fns[n]["uses"] if t not in live]
                while fresh:
                    t = fresh.pop()
                    if t in live:
                        continue
                    live.add(t)
                    fresh += [p for p in self.type_parts.get(t, ()) if p not in live]
                    for callee, caller, certain in waiting.pop(t, []) + [(d, n, True) for d in self.driven.get(t, ())]:
                        if callee not in sure and callee not in seen and admits(callee):
                            if certain or follow_guesses:
                                seen[callee] = caller
                                todo.append(callee)
                            else:
                                guesses.setdefault(callee, caller)
                for callee, certain, needs in self.edges[n]:
                    if callee in sure or callee in seen or not admits(callee):
                        continue
                    if needs and not (self.fns[callee]["owner"] & live):
                        for t in self.fns[callee]["owner"]:
                            waiting[t].append((callee, n, certain))
                    elif certain or follow_guesses:
                        seen[callee] = n
                        todo.append(callee)
                    else:
                        guesses.setdefault(callee, n)

        grow(list(roots), sure, False)
        first, guessed = dict(guesses), {}
        for n, caller in first.items():
            if n not in sure:
                guessed[n] = caller
        grow(list(guessed), guessed, True)
        return sure, {n: c for n, c in guessed.items() if n not in sure}


GRAPH: Graph | None = None      # read by the forked workers


def link_file(home: list[int]):
    """The calls of the functions of one file as (callee, settled, only if its type is live)."""
    graph, answers, found = GRAPH, {}, []
    for caller in home:
        f, out = graph.fns[caller], {}
        data = graph.files[(f["repo"], f["path"])]
        for call in f["calls"]:                             # one file asks the same question often
            key = call, f["shipped"], f["own_test"]
            if call[0] == "self" or call[1][-1:] == ("Self",):
                key += f["type"], f["trait"]
            if key not in answers:
                answers[key] = graph.resolve(f, call, data)
            for n, sure, live in answers[key]:
                old = out.get(n)
                out[n] = (sure, live) if old is None else (sure or old[0], live and old[1])
        found.append((caller, [(n, sure, live and bool(graph.fns[n]["owner"]))
                               for n, (sure, live) in out.items()]))
    return found


def run_harness(job):
    repo, name, files, named, adopted, support = job
    graph = GRAPH
    # A shipped file may hold a simulation among its tests: only the tests start it.
    roots = [n for p in files for n in graph.in_file[(repo, p)]
             if not graph.fns[n]["shipped"] and (not named or graph.fns[n]["name"] in named)
             and (not adopted or graph.fns[n]["own_test"])]
    sure, guessed = graph.reach(roots, {(repo, p) for p in (*files, *support)})
    faults = {}
    for n in sure:
        f = graph.fns[n]
        if f["shipped"]:
            continue                # a word of the shipped code injects nothing
        for i, line in graph.faults(n):
            if graph.injectors[i][0] in (repo, f["repo"]):
                faults.setdefault(graph.injectors[i][1]["class"], {}).setdefault(i, f"{f['path']}:{line}")
    return (repo, name), sure, guessed, faults


# ---------------------------------------------------------------- the map

class Map:
    def __init__(self, repos: list[Repo], jobs: int, judged=True):
        global GRAPH
        self.repos = repos
        self.graph = GRAPH = Graph(repos, jobs)
        work = [(r.name, h["name"], r.match(h["files"]), h.get("roots", []), h["name"] in r.adopted,
                 r.match(h.get("support", []))) for r in repos for h in r.config["harnesses"]]
        with multiprocessing.get_context("fork").Pool(min(jobs, max(1, len(work)))) as pool:
            done = pool.map(run_harness, work, 1)
        self.harnesses = {key: {"sure": sure, "guessed": guessed, "faults": faults} for key, sure, guessed, faults in done}
        self.errors = [f"{r.name}: {e}" for r in repos for e in r.errors] + self.idle_injectors() + self.lost_roots() \
            + [f"{r.name}: host_only {t}: no such type has a method" for r in repos for t in sorted(r.host_only())
               if not any(f["type"] == t and f["repo"] == r.name for f in self.graph.fns)]
        self.stale, self.rows = [], []
        if judged:
            self.targets()

    def idle_injectors(self) -> list[str]:
        used = {i for h in self.harnesses.values() for hits in h["faults"].values() for i in hits}
        return [f"{repo}: injector {spec['pattern']}: no harness reaches code that matches it"
                for i, (repo, spec) in enumerate(self.graph.injectors) if i not in used]

    def lost_roots(self) -> list[str]:
        out = []
        for r in self.repos:
            for h in r.config["harnesses"]:
                if h["name"] in r.adopted:
                    continue
                tests = {self.graph.fns[n]["name"] for p in r.match(h["files"]) for n in self.graph.in_file[(r.name, p)]
                         if not self.graph.fns[n]["shipped"]}
                lost = sorted(set(h.get("roots", [])) - tests) if tests else ["its files"]
                out += [f"{r.name}: harness {h['name']}: {name} names no function outside the shipped code" for name in lost]
        return out

    def targets(self):
        g = self.graph
        chosen: dict[int, tuple[str, str]] = {n: ("trusted", "Verus takes it without a proof")
                                              for n, f in enumerate(g.fns) if f["trusted"] and f["shipped"] and f["kind"] == "fn"}
        for r in self.repos:
            for row in r.classified:
                found = [n for n in g.in_file.get((r.name, row["path"]), ())
                         if g.fns[n]["shipped"] and row["item"] in ("*", g.fns[n]["name"])]
                if not found:
                    self.stale.append(f"{r.name}: {row['path']} {row['item']}")
                for n in found:
                    if chosen.get(n, ("",))[0] != "trusted":
                        chosen[n] = (row["status"], row["reason"])
        for n, (status, reason) in chosen.items():
            self.rows.append(self.judge(n, status, reason))
        self.rows.sort(key=lambda r: (-r["risk"], r["repo"], r["path"], r["line"]))

    def judge(self, n: int, status: str, reason: str) -> dict:
        f = self.graph.fns[n]
        sure = [k for k, h in self.harnesses.items() if n in h["sure"]]
        guessed = [k for k, h in self.harnesses.items() if n in h["guessed"]]
        met = {c for k in sure for c in self.harnesses[k]["faults"]}
        handles = self.graph.handles(n)
        missing = [c for c in handles if c not in met]
        if not sure:
            state = "guessed" if guessed else "unreached"
        elif not missing:
            state = "mapped"
        else:
            state = "unfaulted" if len(missing) == len(handles) else "partial"
        callers = self.graph.callers[n]
        impact = (1 + (TRUSTED_WEIGHT if status == "trusted" else 0) + sum(WEIGHT[c] for c in missing)
                  + min(3.0, math.log2(1 + callers)))
        return {"repo": f["repo"], "path": f["path"], "line": f["line"], "item": f["name"], "type": f["type"],
                "crate": self.graph.crates[f["crate"]]["package"] if f["crate"] else "-", "status": status, "state": state,
                "risk": round(EXPOSURE[state] * impact, 2), "handles": handles, "met": [c for c in CLASSES if c in met],
                "missing": missing, "harnesses": [" ".join(k) for k in sure], "guessed_harnesses": [" ".join(k) for k in guessed],
                "callers": callers, "lines": f["lines"], "third_party": f["third_party"], "reason": reason, "nearest": "", "fn": n}

    def add_nearest(self, rows):
        """Name for each gap the harness that already reaches most of its file, else of its crate."""
        if not hasattr(self, "_near"):
            self._near = {}
            for key, h in self.harnesses.items():
                for n in h["sure"]:
                    f = self.graph.fns[n]
                    if f["shipped"]:
                        for home in ((f["repo"], f["path"]), f["crate"]):
                            self._near.setdefault(home, Counter())[" ".join(key)] += 1
        for r in rows:
            for home in ((r["repo"], r["path"]), self.graph.fns[r["fn"]]["crate"]):
                if self._near.get(home):
                    r["nearest"] = min(self._near[home].items(), key=lambda kv: (-kv[1], kv[0]))[0]
                    break

    def path_to(self, key, n: int) -> list[int]:
        h, out = self.harnesses[key], [n]
        while True:
            n = h["guessed"].get(n, h["sure"].get(n, -1))
            if n < 0:
                return out[::-1]
            out.append(n)


# ---------------------------------------------------------------- output

def label(f: dict) -> str:
    return f"{f['path']}:{f['line']} {f['type'] + '::' if f['type'] else ''}{f.get('item') or f['name']}"


def print_rows(rows, limit: int, many: bool):
    shown = rows if limit == 0 else rows[:limit]
    for r in shown:
        where = f"{r['repo']} " if many else ""
        print(f"{r['risk']:6.2f}  {r['state']:<9} {r['status']:<7} {where}{label(r)}")
        need = ", ".join(r["missing"]) or "-"
        print(f"        needs {need}; met {', '.join(r['met']) or '-'}; callers {r['callers']}; "
              f"start from {r['nearest'] or 'a new harness: none reaches its crate'}")
    if len(shown) < len(rows):
        print(f"... {len(rows) - len(shown)} more (--limit 0 for all)")


def counts(rows) -> str:
    by = Counter(r["state"] for r in rows)
    return "  ".join(f"{s} {by[s]}" for s in STATES)


def print_summary(m: Map, rows):
    for repo in m.repos:
        mine = [r for r in rows if r["repo"] == repo.name]
        for status in ("shell", "trusted"):
            some = [r for r in mine if r["status"] == status]
            print(f"{repo.name} {status}: {len(some)}  {counts(some)}")
    print("\nfault class        handle it   meet it   never")
    for c in CLASSES:
        some = [r for r in rows if c in r["handles"]]
        never = sum(c in r["missing"] for r in some)
        print(f"{c:<18} {len(some):>9} {len(some) - never:>9} {never:>7}")
    print("\ncrates by the risk of their gaps")
    crates = defaultdict(list)
    for r in rows:
        crates[(r["repo"], r["crate"])].append(r)
    for (repo, crate), some in sorted(crates.items(), key=lambda kv: -sum(r["risk"] for r in kv[1]))[:25]:
        print(f"{sum(r['risk'] for r in some):8.1f}  {repo} {crate}: {len(some)}  {counts(some)}")
    print("\nharnesses: targets reached, by guess only, classes injected")
    ids = {r["fn"] for r in rows}
    for (repo, name), h in sorted(m.harnesses.items()):
        print(f"{len(ids & h['sure'].keys()):>6} {len(ids & h['guessed'].keys()):>6}  {repo} {name}: "
              f"{', '.join(c for c in CLASSES if c in h['faults']) or 'none'}")
    if m.stale:
        print(f"\n{len(m.stale)} rows of census-classified.tsv name no shipped function (--json lists them)")


def print_classes(rows, limit: int, many: bool):
    for c in sorted(CLASSES, key=lambda c: -WEIGHT[c]):
        some = [r for r in rows if c in r["missing"]]
        print(f"== {c}: {len(some)} targets handle it and never meet it")
        print_rows(some, limit, many)
        print()


def print_why(m: Map, wanted: str) -> int:
    path, _, item = wanted.partition("::")
    rows = [r for r in m.rows if r["path"] == path and item in ("", r["item"])]
    if not rows:
        print(f"no target {wanted}", file=sys.stderr)
        return 1
    for r in rows:
        print(f"{label(r)}: {r['status']}, {r['state']}, risk {r['risk']}\n  review: {r['reason']}")
        print(f"  handles {', '.join(r['handles']) or 'no class of fault'}; never meets {', '.join(r['missing']) or 'none'}")
        for key, h in m.harnesses.items():
            for how in ("sure", "guessed"):
                if r["fn"] in h[how]:
                    print(f"  {' '.join(key)}{' (guessed)' if how == 'guessed' else ''}: "
                          f"{', '.join(c for c in CLASSES if c in h['faults']) or 'no faults'}")
                    for n in m.path_to(key, r["fn"]):
                        print(f"      {label(m.graph.fns[n])}")
    return 0


def as_json(m: Map, rows) -> dict:
    head = lambda r: subprocess.run(["git", "rev-parse", "HEAD"], cwd=r.root, capture_output=True, text=True).stdout.strip()
    return {
        "basis": "static call paths by name; no execution evidence",
        "repositories": {r.name: head(r) for r in m.repos},
        "states": dict(Counter(r["state"] for r in rows)),
        "harnesses": [{"repo": repo, "name": name, "functions": len(h["sure"]),
                       "run": next(x["run"] for x in m.graph.repos[repo].config["harnesses"] if x["name"] == name),
                       "faults": {c: {m.graph.injectors[i][1]["what"]: at for i, at in hits.items()}
                                  for c, hits in h["faults"].items()}}
                      for (repo, name), h in sorted(m.harnesses.items())],
        "targets": [{k: v for k, v in r.items() if k != "fn"} for r in rows],
        "stale_classifications": m.stale, "config_errors": m.errors,
        "unnamed_simulations": [f"{r.name}: {p}" for r in m.repos for p in r.unnamed],
    }


def find_config(checkout: Path) -> Path:
    for place in ("verification", "verification/rtdb", "verification/inventory"):
        if (checkout / place / CONFIG).is_file():
            return checkout / place / CONFIG
    raise SystemExit(f"{checkout}: no {CONFIG}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    for flag in ("--summary", "--uncovered", "--by-fault-class", "--json", "--check"):
        mode.add_argument(flag, action="store_true")
    mode.add_argument("--why", metavar="PATH[::FN]")
    parser.add_argument("--with", dest="others", action="append", default=[], type=Path, metavar="CHECKOUT")
    parser.add_argument("--path", default="", metavar="PREFIX")
    parser.add_argument("--limit", type=int, default=40)
    parser.add_argument("--jobs", type=int, default=max(1, min(8, (os.cpu_count() or 2) // 2)))
    parser.add_argument("--config", type=Path, default=HERE / CONFIG, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    gc.disable()    # The graph lives to the end. A collection walks all of it, and in a worker also copies its pages.
    m = Map([Repo(args.config), *(Repo(find_config(p.resolve())) for p in args.others)], args.jobs, judged=not args.check)
    for r in m.repos:
        for p in r.unnamed:
            print(f"note: {r.name}: {p} looks like a simulation: give it an entry in {CONFIG}", file=sys.stderr)
    if args.check:
        for e in m.errors:
            print(e, file=sys.stderr)
        return 1 if m.errors else 0
    if args.why:
        return print_why(m, args.why)
    rows = [r for r in m.rows if r["path"].startswith(args.path) and (args.path or not r["third_party"])]
    if args.uncovered:
        rows = [r for r in rows if r["state"] in ("unreached", "guessed")]
    m.add_nearest(rows)
    if args.json:
        json.dump(as_json(m, rows), sys.stdout, indent=1)
        print()
    elif args.summary:
        print_summary(m, rows)
    elif args.by_fault_class:
        print_classes(rows, args.limit, len(m.repos) > 1)
    else:
        print_rows([r for r in rows if r["state"] != "mapped"], args.limit, len(m.repos) > 1)
    for e in m.errors:
        print(f"config: {e}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
