#!/usr/bin/env python3
"""Render the index tables of RTDB's proof documents from the files that decide them.

| Document | Region | Source |
| --- | --- | --- |
| verification/rtdb/TRACE.md | guarantee-premises | the guarantee blocks of spec/rtdb.allium |
| verification/rtdb/TRACE.md | verus-areas | each area.json |
| verification/rtdb/SHELL-LAWS.md | live-shells | verification/rtdb/shells/*.json |
| verification/rtdb/link/inventory.md | link-theorems | the `lean-link` markers and link/specs.json |

`--check` compares them with source and `--write` renders them.
`--check` also compares the rows of the hand-written guarantee table with the spec.
Both read files only and run no compiler or prover.
A table says what is registered, not that a proof ran.
`--lemmas [WORD ...]` lists the shared lemmas of the files in `LEMMAS`. Read it before proving a fact about
sequences, bytes, order or arithmetic.
`test_proof_index.py` holds the cases of the readers here.
"""

import json
from pathlib import Path
import posixpath
import re
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
sys.path.append(str(HERE / "link"))

from index_regions import IndexFault, Region, code, run, table, table_rows  # noqa: E402
from registry import load_specs  # noqa: E402

SPEC = "spec/rtdb.allium"
TRACE = "verification/rtdb/TRACE.md"
AREAS = ("verification/verus", "verification/rtdb/dependencies")
GUARANTEE = re.compile(r"^guarantee (\w+) \{\n(.*?)^\}", re.M | re.S)
# A premise is a camel-case name, with the entity that owns it before a dot.
PREMISE = re.compile(r"\b[A-Z][a-z]+(?:[A-Z]\w*)?(?:\.[A-Z]\w+)?\b")
SHELL_FIELDS = {"paths", "exclude", "require", "forbid", "note"}


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def guarantees(root):
    """Each guarantee of the spec with its premises and its class."""
    stated = {}
    for name, body in GUARANTEE.findall((root / SPEC).read_text(encoding="utf-8")):
        lines = []
        for field in ("premises", "class"):
            found = re.findall(rf"^\s*-- {field}: (.+)$", body, re.M)
            if len(found) != 1:
                raise IndexFault(f"{SPEC}: guarantee {name} has {len(found)} `{field}:` lines")
            lines.append(found[0].strip().removesuffix("."))
        if name in stated:
            raise IndexFault(f"{SPEC}: guarantee {name} is stated twice")
        stated[name] = lines
    if not stated:
        raise IndexFault(f"{SPEC}: no guarantee")
    return stated


def quoted(text):
    """The text with each premise name in code style. A plain capitalised word stays as it is."""
    return PREMISE.sub(
        lambda name: f"`{name[0]}`" if re.search(r"\.|[a-z][A-Z]", name[0]) else name[0], text)


def guarantee_premises(root):
    return table(("Guarantee", "Premises", "Class"),
                 ((f"`{name}`", quoted(premises), kind) for name, (premises, kind) in guarantees(root).items()))


def guarantee_rows(root):
    """The hand-written table has one row for each guarantee of the spec."""
    rows = [row[0].strip("`") for row in table_rows(
        (root / TRACE).read_text(encoding="utf-8"), "| Guarantee | Owning specs |")]
    stated = guarantees(root)
    for name in sorted({name for name in rows if rows.count(name) > 1}):
        yield f"{TRACE}: {name} has more than one row"
    for name in sorted(stated.keys() - set(rows)):
        yield f"{TRACE}: no row for guarantee {name}"
    for name in sorted(set(rows) - stated.keys()):
        yield f"{TRACE}: {name} is no guarantee of {SPEC}"


def verus_areas(root):
    rows = []
    for manifest in sorted(path for home in AREAS for path in (root / home).glob("*/area.json")):
        area = read_json(manifest)
        sources = {path for path in area["required_functions"].values() if not path.startswith("verification/")}
        link = posixpath.relpath(manifest.relative_to(root).as_posix(), posixpath.dirname(TRACE))
        rows.append((f"[`{manifest.parent.name}`]({link})", len(area["required_functions"]),
                     len(area.get("controls", {})), code(sorted(sources))))
    return table(("Verus area", "Required functions", "Controls", "Sources of the required functions"), rows,
                 ("Required functions", "Controls"))


def shell_scope(pattern):
    """The crate that a path pattern reads, or the first two parts of any other path."""
    if crate := re.match(r"rust/crates/([^/]+)", pattern):
        return "every crate" if crate[1] == "*" else f"`{crate[1]}`"
    return f"`{'/'.join(pattern.split('/')[:2])}`"


def live_shells(root):
    rows = []
    for path in sorted((root / "verification/rtdb/shells").glob("*.json")):
        checks = read_json(path)["checks"]
        scopes = {shell_scope(pattern) for check in checks for pattern in check.get("paths", ())}
        rows.append((
            f"[`{path.stem}`](shells/{path.name})",
            sum(len(check.get("require", {})) for check in checks),
            sum(len(check.get("forbid", {})) for check in checks),
            code(sorted({field for check in checks for field in check} - SHELL_FIELDS)),
            ", ".join(sorted(scopes)),
        ))
    return table(("Shell", "Required laws", "Forbidden forms", "Structural checks", "Reads"), rows,
                 ("Required laws", "Forbidden forms"))


def link_theorems(root):
    rows = []
    for area, files in load_specs(root).items():
        names = dict.fromkeys(f"link_{name}" for path, entries in files.items() if path != "types"
                              for name, reference in entries.items() if reference is not None)
        rows.append((f"[`{area}`](areas/{area}/Equivalences.lean)", code(names)))
    return table(("Area", "Registered theorems"), rows)


REGIONS = (
    Region(TRACE, "guarantee-premises", guarantee_premises),
    Region(TRACE, "verus-areas", verus_areas),
    Region("verification/rtdb/SHELL-LAWS.md", "live-shells", live_shells),
    Region("verification/rtdb/link/inventory.md", "link-theorems", link_theorems),
)


# The files whose public lemmas every proof may use. A lemma that a second proof needs moves into one of them.
LEMMAS = (
    "rust/crates/scalar/src/lex.rs",
    "rust/crates/storage-encoding/src/sequence.rs",
    "rust/crates/scalar/src/comparison.rs",
    "rust/crates/value/src/framing.rs",
    "rust/crates/scalar/src/big_endian.rs",
    "rust/crates/scalar/src/word_bits.rs",
    "rust/crates/scalar/src/limbs.rs",
    "rust/crates/scalar/src/tens.rs",
    "rust/crates/storage-encoding/src/field.rs",
    "verification/rtdb/link/Bridge.lean",
)


if __name__ == "__main__":
    sys.exit(run(ROOT, REGIONS, (guarantee_rows,), description=__doc__, lemmas=LEMMAS))
