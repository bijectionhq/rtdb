#!/usr/bin/env python3
"""Rank the checks that VERIFY-DEBT.md owes, and drain those that already passed.

The ledger is prose. A check is read from a command (`cargo test -p NAME`,
`lake build MODULE`, a run of a proof runner), from an area ID (`verus/NAME`) or
from a name in backquotes that its sentence introduces ("Run the Link areas
`read` and `lake`"). A check counts as passed when a proof cache record, from
any machine, was made from exactly the inputs that are in this checkout.

The queue holds each owed check once. First comes the one that the most other
owed checks need, then the one that the most checks of the estate need.

`--write` edits the ledger:

- An entry goes when it says nothing but checks, and they all passed or an
  earlier entry owes them in the same words.
- An entry of which only some checks passed gets a line that names them.
- Every other entry stays as it is. No crate, test or script leaves a record.

It runs no build, test or proof. This file is the same in Bijection, RTDB and
Logkeeper. `debt_estate.py` beside it says what each repository can check.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import shlex
import sys
import tomllib
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from proof_cache import LEAN_MODULES, lean_digests, lean_reads, mirror_records, recorded  # noqa: E402

KINDS = ("lean", "verus", "link", "tla", "crate")
NOTE = "Already passed on these inputs: "

HEADING_RE = re.compile(r"(#+) +(.*?)\s*$")
ITEM_RE = re.compile(r"(?:[-*]|\d+\.) ")
TOKEN_RE = re.compile(r"`(?P<code>[^`]+)`|(?P<stop>\.(?=\s|$))|(?P<word>[A-Za-z][A-Za-z'-]*)")
COMMAND_RE = re.compile(
    r"(?:cd \S+ && )?(?:[A-Z_][A-Z0-9_]*=\S+ )*"
    r"(?:python3(?:\.\d+)?|cargo|lake|bash|sh|node|npm|npx|pnpm|go|just|terraform|\S+\.(?:py|sh)) "
)
SCRIPT_RE = re.compile(r"\S+\.(?:py|sh)")
# These flags make a runner do something else than judge the areas it names.
OTHER_RUNS = frozenset(("--selftest", "--self-test", "--mutants", "--profile", "--list", "--emit", "--status"))
# What an entry may say around its checks and still be nothing but checks.
GLUE = frozenset("""
a an and area areas both build check compile control controls crate crates each first for in its lake lean link module
modules new of owed owes run runs the their then unit units verify verus with
one two three four five six seven eight nine ten eleven twelve
""".split())
CUES = {
    **dict.fromkeys(("lean", "module", "modules"), "lean"),
    "verus": "verus",
    "link": "link",
    **dict.fromkeys(("tla", "tlc"), "tla"),
    **dict.fromkeys(("compile", "clippy", "crate", "crates", "suite", "suites", "test", "tests", "typecheck"), "crate"),
    **dict.fromkeys(("area", "areas", "unit", "units"), "area"),
    **dict.fromkeys(("run", "build", "verify"), "run"),
}
# A sentence that starts with one of these reports or asks, and owes no check.
REPORTS = frozenset(("decide", "evidence", "no", "not", "nothing", "open", "still"))
# The introduction of a section whose entries are all gone.
STOCK_RE = re.compile(r"(?:(?:By reading only|Written without any run|Nothing was)[^.]*\.\s*)+")


@dataclass(frozen=True)
class Entry:
    """A list item, a table row or a paragraph: the lines from `start` to before `end`."""

    start: int
    end: int
    heading: int | None
    text: str


@dataclass
class Owed:
    """What one entry owes. `words` holds each check as written, `other` whatever else the entry says."""

    checks: list[str] = field(default_factory=list)
    words: set[str] = field(default_factory=set)
    other: list[str] = field(default_factory=list)

    def add(self, checks: Iterable[str], words: str) -> None:
        self.words.add(words)
        self.checks.extend(check for check in checks if check not in self.checks)


def is_note(line: str) -> bool:
    return line.strip().startswith(NOTE)


def read_entries(lines: list[str]) -> list[Entry]:
    entries: list[Entry] = []
    start: int | None = None
    heading: int | None = None
    fenced = False

    def close(end: int) -> None:
        nonlocal start
        if start is None:
            return
        while not lines[end - 1].strip():
            end -= 1
        text = "\n".join(line for line in lines[start:end] if not is_note(line))
        entries.append(Entry(start, end, heading, text))
        start = None

    for number, line in enumerate(lines):
        if line.lstrip().startswith("```"):
            fenced = not fenced
            start = number if start is None else start
        elif fenced or not line.strip() or is_note(line):
            continue
        elif HEADING_RE.match(line):
            close(number)
            heading = number
        elif start is None:
            start = number
        elif ITEM_RE.match(line) or line.startswith("|") or not (lines[number - 1].strip() or line[0].isspace()):
            close(number)
            start = number
    close(len(lines))
    return entries


def find_name(kind: str, text: str, names: Mapping[str, set[str]], prefix: str) -> str | None:
    known = names.get(kind, set())
    candidates = (text, f"{prefix}.{text}") if kind == "lean" else (text,)
    return next((f"{kind}/{name}" for name in candidates if name in known), None)


def command_checks(command: str, names: Mapping[str, set[str]], estate: Any) -> list[str]:
    """The checks that one command runs, or the command itself when it names one that is not known."""
    unknown = [f"run/{command}"]
    try:
        words = shlex.split(command)
    except ValueError:
        return unknown
    if "&&" in words:
        words = words[words.index("&&") + 1:]
    while words and re.match(r"[A-Z_][A-Z0-9_]*=", words[0]):
        words = words[1:]
    if not words or OTHER_RUNS.intersection(words):
        return unknown

    def after(*options: str) -> list[str]:
        return [value for option, value in zip(words, words[1:]) if option in options]

    targets: list[tuple[str, str]] = []
    if words[0] == "cargo":
        targets = [("crate", name) for name in after("-p", "--package")]
    elif words == ["lake", "build"]:
        targets = [("lean", name) for name in estate.LEAN_DEFAULT]
    elif words[:2] == ["lake", "build"]:
        targets = [("lean", name.removeprefix("+")) for name in words[2:] if not name.startswith("-")]
    elif script := next((word for word in words if word.endswith(".py")), None):
        arguments = [word for word in words[words.index(script) + 1:] if not word.startswith("-")]
        if after("--area"):
            targets = [("link", name) for name in after("--area")]
        elif Path(script).name == "gate.py":
            targets = [(kind, name) for kind, _, name in (argument.partition("/") for argument in arguments)]
        elif Path(script).name in ("run.py", "run_area.py"):
            targets = [("verus", name) for name in arguments]
    found = [find_name(kind, name, names, estate.LEAN_PREFIX) for kind, name in targets]
    return [check for check in found if check] if found and all(found) else unknown


def named_checks(code: str, cues: set[str], names: Mapping[str, set[str]], estate: Any) -> list[str]:
    """The checks that a name means after the words that introduced it."""
    kind, _, name = code.partition("/")
    if name in names.get(kind, ()):
        return [code]
    found = {kind: check for kind in KINDS if (check := find_name(kind, code, names, estate.LEAN_PREFIX))}
    if introduced := [kind for kind in KINDS if kind in cues]:
        return [found[kind] for kind in introduced if kind in found]
    if "area" in cues:
        return [found[kind] for kind in ("verus", "link") if kind in found][:1]
    # Without an introduction, only a name that is no ordinary word counts.
    if len(found) == 1 and ("run" in cues and "crate" not in found or re.search(r"[./_-]", code)):
        return list(found.values())
    return []


def read_owed(text: str, names: Mapping[str, set[str]], estate: Any) -> Owed:
    """Read the checks that one entry owes."""
    owed = Owed()
    cues: set[str] = set()
    named = False  # whether a name followed the last cue
    first = True
    reports = False
    controls = False
    # A checkbox and emphasis are layout.
    text = re.sub(r"^((?:[-*]|\d+\.) )\[[ xX]\] ", r"\1", text).replace("**", "")
    for token in TOKEN_RE.finditer(text):
        if token["stop"]:
            cues, first, reports = set(), True, False
        elif token["word"]:
            word = token["word"].lower()
            if first:
                first, reports = False, word in REPORTS
            controls = controls or word in ("control", "controls")
            if cue := CUES.get(word):
                if named:
                    cues, named = set(), False
                cues.add(cue)
            if reports or word not in GLUE:
                owed.other.append(word)
        else:
            first, named = False, True
            code = " ".join(token["code"].split())
            command = COMMAND_RE.match(code) or ("run" in cues and SCRIPT_RE.fullmatch(code))
            if reports:
                checks = []
            elif command:
                checks = command_checks(code, names, estate)
            else:
                checks = named_checks(code, cues, names, estate)
            if checks:
                owed.add(checks, code if command else " ".join(sorted(checks)))
            else:
                owed.other.append(code)
    if controls and any(check.startswith("lean/") for check in owed.checks):
        # A recorded Lean build says nothing about the controls of a module.
        owed.other.append("controls")
    return owed


def lean_needs(lean_dir: Path, modules: Iterable[str]) -> dict[str, set[str]]:
    """The modules of this package that each module imports."""
    paths = {lean_dir.joinpath(*name.split(".")).with_suffix(".lean"): name for name in modules}
    return {
        f"lean/{name}": {
            f"lean/{paths[read]}" for read in lean_reads(lean_dir, path, path.read_text(encoding="utf-8")) if read in paths
        }
        for path, name in paths.items() if path.is_file()
    }


def cargo_packages(root: Path) -> dict[str, Path]:
    """Each package of the workspace and its directory."""
    members = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]["members"]
    manifests = {
        manifest for member in members
        for manifest in ([root / "Cargo.toml"] if member == "." else root.glob(f"{member}/Cargo.toml"))
    }
    return {
        package["name"]: manifest.parent for manifest in sorted(manifests)
        if (package := tomllib.loads(manifest.read_text(encoding="utf-8")).get("package"))
    }


def cargo_needs(
    root: Path, packages: Mapping[str, Path], sections: Iterable[str] = ("dependencies", "build-dependencies"),
) -> dict[str, set[str]]:
    """The workspace packages that each package needs to compile. Its tests also need its `dev-dependencies`."""
    shared = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))["workspace"].get("dependencies", {})
    needs = {}
    for name, directory in packages.items():
        manifest = tomllib.loads((directory / "Cargo.toml").read_text(encoding="utf-8"))
        found = set()
        for table in (manifest, *manifest.get("target", {}).values()):
            for section in sections:
                for alias, dependency in table.get(section, {}).items():
                    if isinstance(dependency, dict) and dependency.get("workspace"):
                        dependency = shared.get(alias, {})
                    target = dependency.get("package", alias) if isinstance(dependency, dict) else alias
                    if target in packages:
                        found.add(f"crate/{target}")
        needs[f"crate/{name}"] = found
    return needs


def passed_lean_modules(lean_dir: Path, repo: str, modules: Iterable[str]) -> set[str]:
    """The modules that a recorded build covered with the sources that are here now."""
    current = lean_digests(lean_dir, modules)
    return {
        name for record in recorded(LEAN_MODULES, repo) if record.get("status") == "PASS"
        for name, digest in record.get("modules", {}).items() if current.get(name) == digest
    }


def all_passed(wanted: set[str], parts: Mapping[str, set[str]], passed: set[str]) -> set[str]:
    """Add the parts of every whole that passed, and each whole of which every part passed."""
    known = passed | {part for check in passed for part in parts.get(check, ())}
    return {check for check in wanted if check in known or parts.get(check) and parts[check] <= known}


def rank(
    owed: Mapping[str, list[int]], needs: Mapping[str, set[str]], parts: Mapping[str, set[str]],
) -> list[dict[str, Any]]:
    """The owed checks, the one that blocks the most first. `owed` gives the ledger lines of each."""
    readers: dict[str, set[str]] = {}
    for check, needed in needs.items():
        for need in needed:
            readers.setdefault(need, set()).add(check)
    wholes: dict[str, set[str]] = {}
    for check, inside in parts.items():
        for part in inside:
            wholes.setdefault(part, set()).add(check)
    rows = []
    for check, lines in owed.items():
        own = {check, *parts.get(check, ())}
        blocked: set[str] = set()
        pending = [reader for part in own for reader in readers.get(part, ())]
        while pending:
            reader = pending.pop()
            if reader not in blocked and reader not in own:
                blocked.add(reader)
                pending.extend(readers.get(reader, ()))
        # An owed area is blocked when one of its units is.
        above = {whole for reader in blocked for whole in wholes.get(reader, ()) if check not in parts[whole]}
        rows.append({
            "check": check,
            "unblocks_owed": len((blocked | above) & owed.keys() - {check}),
            "unblocks": len(blocked),
            "part_of": sorted(whole for whole in wholes.get(check, ()) if whole in owed and whole != check),
            "lines": lines,
        })
    return sorted(rows, key=lambda row: (-row["unblocks_owed"], -row["unblocks"], -len(row["lines"]), row["check"]))


def drained(entries: list[Entry], owed: list[Owed], passed: set[str]) -> set[int]:
    """The entries that say nothing but checks which passed, or which an earlier such entry owes in the same words."""
    gone = set()
    kept: set[str] = set()
    for index, (entry, debt) in enumerate(zip(entries, owed)):
        if not debt.checks or debt.other or entry.text.startswith("|"):
            continue
        if passed.issuperset(debt.checks) or debt.words <= kept:
            gone.add(index)
        else:
            kept |= debt.words
    return gone


def slug(title: str) -> str:
    return re.sub(r"[^\w\- ]", "", title.lower()).replace(" ", "-")


def emptied_sections(lines: list[str], entries: list[Entry], gone: set[int]) -> Iterable[range]:
    """The sections that lost entries and have only their introduction left, unless something links to them."""
    sections: dict[int, list[int]] = {}
    for index, entry in enumerate(entries):
        if entry.heading is not None:
            sections.setdefault(entry.heading, []).append(index)
    for heading, inside in sections.items():
        left = [index for index in inside if index not in gone]
        if len(left) == len(inside) or not all(STOCK_RE.fullmatch(entries[index].text) for index in left):
            continue
        level, title = HEADING_RE.match(lines[heading]).groups()
        end = max(entries[index].end for index in inside)
        # A deeper heading after it belongs to this section, so the section is not empty.
        after = next((line for line in lines[end:] if HEADING_RE.match(line)), "")
        if len(level) > 1 and not after.startswith(level + "#") and not any(f"(#{slug(title)})" in line for line in lines):
            yield range(heading, end)


def rewrite(lines: list[str], entries: list[Entry], owed: list[Owed], passed: set[str]) -> str:
    """The ledger without its drained entries, and with a note under each that passed in part."""
    gone = drained(entries, owed, passed)
    dropped = {number for index in gone for number in range(entries[index].start, entries[index].end)}
    for section in emptied_sections(lines, entries, gone):
        dropped.update(section)
    notes = {}
    for index, (entry, debt) in enumerate(zip(entries, owed)):
        done = [f"`{check}`" for check in debt.checks if check in passed]
        if done and index not in gone and not entry.text.startswith("|"):
            indent = "  " if ITEM_RE.match(entry.text) else ""
            notes[entry.end - 1] = f"{indent}{NOTE}{', '.join(done)}."

    output: list[str] = []
    cut = False
    for number, line in enumerate(lines):
        if number in dropped:
            cut = True
            continue
        if not is_note(line) and (line.strip() or not cut or not output or output[-1].strip()):
            # Of the blank lines on both sides of a cut, one side stays.
            output.append(line)
        cut = cut and not line.strip()
        if number in notes:
            output.append(notes[number])
    return "\n".join(output).rstrip("\n") + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--write", action="store_true", help="drain the ledger in place")
    parser.add_argument("--offline", action="store_true", help="read the results on this machine and ask S3 nothing")
    parser.add_argument("--kind", choices=(*KINDS, "run"), action="append", help="show only this kind; repeat for more")
    parser.add_argument("--limit", type=int, default=25, help="how many checks to show, 0 for all (default: 25)")
    parser.add_argument("--json", action="store_true", help="print the whole queue as JSON")
    args = parser.parse_args(argv)

    import debt_estate as estate

    source = estate.LEDGER.read_text(encoding="utf-8")
    lines = source.split("\n")
    names, parts = estate.names(), estate.parts()
    entries = read_entries(lines)
    owed = [read_owed(entry.text, names, estate) for entry in entries]
    places: dict[str, list[int]] = {}
    for entry, debt in zip(entries, owed):
        for check in debt.checks:
            places.setdefault(check, []).append(entry.start + 1)

    if not args.offline:
        for prefix, *patterns in estate.RECORDS:
            if not mirror_records(prefix, *patterns):
                print(f"{prefix}: S3 was not read, so only results on this machine count", file=sys.stderr)
    wanted = {*places, *(part for check in places for part in parts.get(check, ()))}
    passed = all_passed(wanted, parts, estate.passed(wanted))
    queue = rank({check: found for check, found in places.items() if check not in passed}, estate.needs(), parts)
    gone = drained(entries, owed, passed)

    if args.json:
        print(json.dumps({"passed": sorted(passed & places.keys()), "queue": queue}, indent=2))
    else:
        print(f"{len(places)} checks owed in {sum(map(len, places.values()))} places: "
              f"{len(passed & places.keys())} already passed, {len(queue)} to run. "
              f"{len(gone)} of {len(entries)} entries can go.")
        shown = [row for row in queue if not args.kind or row["check"].partition("/")[0] in args.kind]
        for row in shown[:args.limit or None]:
            found = ",".join(map(str, row["lines"][:4])) + (",..." if len(row["lines"]) > 4 else "")
            part = f"  part of {row['part_of'][0]}" if row["part_of"] else ""
            print(f"{row['unblocks_owed']:5} owed {row['unblocks']:5} in all  {row['check']}  L{found}{part}")
            if command := estate.command(row["check"]):
                print(f"{'':20}{command}")
    if args.write:
        # Another session may have added an entry while the records were read.
        if estate.LEDGER.read_text(encoding="utf-8") != source:
            print(f"{estate.LEDGER.name} changed during the run. Run it again.", file=sys.stderr)
            return 1
        estate.LEDGER.write_text(rewrite(lines, entries, owed, passed), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
