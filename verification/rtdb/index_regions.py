"""Own the index tables that live inside hand-written Markdown.

A region is the text between two comments:

    <!-- begin index: verus-areas. ... -->
    <!-- end index: verus-areas -->

`proof_index.py` declares each region of its repository with the function that
renders it from the files that decide its content. `--write` replaces the
regions and nothing else. `--check` prints how each region differs from what it
should be. An audit compares the row names of a hand-written table with the
source, where only the prose of the rows needs a person. `--lemmas` lists the
shared lemmas that the repository's `proof_index.py` names.

This file is the same in Bijection, RTDB and Logkeeper.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
import difflib
from pathlib import Path
import re
import sys

import lemma_library

BEGIN = re.compile(r"<!-- begin index: (?P<name>[a-z][a-z0-9-]*)\b[^\n]*-->")
END = re.compile(r"<!-- end index: (?P<name>[a-z][a-z0-9-]*) -->")
CELL = re.compile(r"(?<!\\)\|")


class IndexFault(ValueError):
    """A document or a source from which no index can be read."""


@dataclass(frozen=True)
class Region:
    document: str
    name: str
    render: Callable[[Path], list[str]]


# An audit returns one line for each difference that it finds.
Audit = Callable[[Path], Iterable[str]]


def cell(value: object) -> str:
    """One table cell: a single line in which every bar is escaped."""
    return CELL.sub(r"\\|", " ".join(str(value).split())) or "-"


def table(header: Sequence[str], rows: Iterable[Sequence[object]], numbers: Iterable[str] = ()) -> list[str]:
    """A Markdown table. The columns named in `numbers` are aligned to the right."""
    right = set(numbers)
    if unknown := right - set(header):
        raise IndexFault(f"no column is named {', '.join(sorted(unknown))}")
    lines = [
        "| " + " | ".join(header) + " |",
        "| " + " | ".join("---:" if name in right else "---" for name in header) + " |",
    ]
    for row in rows:
        if len(row) != len(header):
            raise IndexFault(f"a row of {len(row)} cells under {len(header)} columns: {row!r}")
        lines.append("| " + " | ".join(cell(value) for value in row) + " |")
    return lines


def code(names: Iterable[str]) -> str:
    return ", ".join(f"`{name}`" for name in names)


def table_rows(text: str, header: str) -> list[list[str]]:
    """The cells of the one hand-written table whose header line starts with `header`."""
    lines = text.splitlines()
    starts = [number for number, line in enumerate(lines) if line.startswith(header)]
    if len(starts) != 1:
        raise IndexFault(f"expected one table that starts with {header!r}, found {len(starts)}")
    rows = []
    for line in lines[starts[0] + 2:]:
        if not line.startswith("|"):
            break
        rows.append([part.strip() for part in CELL.split(line)[1:-1]])
    return rows


def spans(text: str, document: str) -> dict[str, tuple[int, int]]:
    """Where the content of each region starts and ends, without its two marker lines."""
    found: dict[str, tuple[int, int]] = {}
    opened = None
    marks = [*((mark, True) for mark in BEGIN.finditer(text)), *((mark, False) for mark in END.finditer(text))]
    for mark, begins in sorted(marks, key=lambda item: item[0].start()):
        name = mark["name"]
        if begins:
            if opened is not None:
                raise IndexFault(f"{document}: {name} begins inside {opened[0]}")
            if name in found:
                raise IndexFault(f"{document}: {name} has two regions")
            opened = name, mark.end()
        else:
            if opened is None or opened[0] != name:
                raise IndexFault(f"{document}: {name} ends where it is not open")
            found[name] = opened[1], mark.start()
            opened = None
    if opened is not None:
        raise IndexFault(f"{document}: {opened[0]} has no end")
    return found


def rendered(root: Path, document: str, text: str, regions: Sequence[Region]) -> str:
    """The document with each of its regions as the sources state it."""
    present = spans(text, document)
    declared = {region.name: region for region in regions}
    if len(declared) != len(regions):
        raise IndexFault(f"{document}: a region is declared twice")
    if missing := sorted(declared.keys() - present.keys()):
        raise IndexFault(f"{document}: no region for {', '.join(missing)}")
    if unknown := sorted(present.keys() - declared.keys()):
        raise IndexFault(f"{document}: nothing renders {', '.join(unknown)}")
    # From the last region to the first, so that earlier positions stay valid.
    for name, (start, end) in sorted(present.items(), key=lambda item: item[1], reverse=True):
        body = "\n".join(declared[name].render(root))
        text = f"{text[:start]}\n\n{body}\n\n{text[end:]}"
    return text


def run(root: Path, regions: Sequence[Region], audits: Sequence[Audit] = (), argv: Sequence[str] | None = None,
        description: str = "", lemmas: Sequence[str] = ()) -> int:
    parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="fail when a region or an audited table differs")
    mode.add_argument("--write", action="store_true", help="render every region")
    if lemmas:
        mode.add_argument("--lemmas", nargs="*", metavar="WORD",
                          help="list the shared lemmas that hold every word, to call before proving")
    args = parser.parse_args(argv)
    if lemmas and args.lemmas is not None:
        try:
            lines = lemma_library.listing(lemma_library.library(root, lemmas), args.lemmas)
        except OSError as error:
            print(f"{type(error).__name__}: {error}", file=sys.stderr)
            return 2
        print("\n".join(lines) if lines else "No shared lemma holds these words.")
        return 0 if lines else 1
    documents: dict[str, list[Region]] = {}
    for region in regions:
        documents.setdefault(region.document, []).append(region)
    try:
        # Every document is rendered before the first is written.
        results = []
        for document, owned in documents.items():
            before = (root / document).read_text(encoding="utf-8")
            results.append((document, before, rendered(root, document, before, owned)))
        if args.write:
            for document, before, after in results:
                if after != before:
                    (root / document).write_text(after, encoding="utf-8")
                    print(f"wrote {document}")
            return 0
        problems = [problem for audit in audits for problem in audit(root)]
        problems.extend(lemma_library.audit(root, lemmas))
    except (OSError, ValueError, KeyError) as error:
        print(f"{type(error).__name__}: {error}", file=sys.stderr)
        return 2
    stale = [result for result in results if result[1] != result[2]]
    for document, before, after in stale:
        sys.stdout.writelines(difflib.unified_diff(
            before.splitlines(keepends=True), after.splitlines(keepends=True), document, f"{document} (from source)",
            n=0,
        ))
    for problem in problems:
        print(problem)
    if stale:
        print("An index is stale. Run proof_index.py --write.", file=sys.stderr)
    return 1 if stale or problems else 0
