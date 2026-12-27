"""Hold `contracts/verification.json` to RTDB's proof areas.

The ids use the same prefixes as the verification queue.
Verus includes the areas that read pinned Logkeeper sources.
Link areas come from production registrations, since a proof file alone does not register an area.
This check reads sources and checks the spelling of a status.
Only a proof run can justify changing it from unproved.
"""

import argparse
from collections import Counter
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "verification/rtdb/link"))
from registry import load_specs

MANIFEST = "contracts/verification.json"
SCHEMA = "verification/v1"
OWNER = "rtdb"
ABOUT = ("Public proof areas and their verification status reported by RTDB. "
         "Held to source by dev/lint-verification-contract.py.")
KEYS = ["schema", "owner", "about", "areas"]
AREA_KEYS = ["id", "status"]
AREA_ID = re.compile(r"\w[\w.-]*(?:/\w[\w.-]*)*")
STATUSES = ("pass", "fail", "unproved")


def source_ids(root):
    """The proof families of verification/rtdb/debt_estate.py, without reading any pass records."""
    verification = root / "verification"
    here = verification / "rtdb"
    for directory in (verification / "verus", here / "dependencies"):
        for path in directory.glob("*/area.json"):
            if path.is_file():
                yield f"verus/{path.parent.name}"
    for path in (here / "RTDB.lean", *(here / "RTDB").rglob("*.lean")):
        if path.is_file():
            yield "lean/" + ".".join(path.relative_to(here).with_suffix("").parts)
    if (here / "link").is_dir():
        for area in load_specs(root):
            yield f"link/{area}"
    for path in (verification / "tla").glob("*/cases.json"):
        if path.is_file():
            yield f"tla/{path.parent.name}"


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate field")
    return fields


def problems(text, sources):
    try:
        manifest = json.loads(text, object_pairs_hook=unique_fields)
    except ValueError as error:
        return [f"{MANIFEST}: {error}"]
    if not isinstance(manifest, dict) or list(manifest) != KEYS or manifest["schema"] != SCHEMA:
        return [f"the manifest is not of the form {SCHEMA}"]
    if manifest["owner"] != OWNER or manifest["about"] != ABOUT:
        return ["the manifest does not state its owner and what it is about as this check does"]
    rows = manifest["areas"]
    if not isinstance(rows, list) or not rows:
        return ["expected a nonempty list of proof areas"]

    found = [] if text == json.dumps(manifest, indent=2) + "\n" else [f"{MANIFEST} is not written as `json.dumps(manifest, indent=2)`"]
    listed = []
    for number, row in enumerate(rows, 1):
        if not isinstance(row, dict) or list(row) != AREA_KEYS:
            found.append(f"area {number} must have only an id and a status")
            continue
        name = row["id"]
        if not isinstance(name, str) or not AREA_ID.fullmatch(name):
            found.append(f"area {number} has invalid id {name!r}")
            continue
        listed.append(name)
        if row["status"] not in STATUSES:
            found.append(f"{name} has unknown status {row['status']!r}")
    if listed != sorted(listed):
        found.append("the areas are not sorted by id")
    wanted, stated = Counter(sources), Counter(listed)
    for where, counts in (("sources", wanted), ("manifest", stated)):
        found += [f"duplicate id {name} in the {where}" for name in sorted(counts) if counts[name] > 1]
    found += [f"the manifest leaves out {name}" for name in sorted(wanted.keys() - stated.keys())]
    found += [f"the manifest names {name}, which has no source" for name in sorted(stated.keys() - wanted.keys())]
    return found


def selftest():
    sources = ["lean/RTDB", "lean/RTDB.Core.Fold", "link/fold", "tla/Turns", "verus/append_groups", "verus/fold"]
    with TemporaryDirectory() as directory:
        root = Path(directory)
        for path in ("rtdb/RTDB.lean", "rtdb/RTDB/Core/Fold.lean", "rtdb/link/areas/fold/Equivalences.lean",
                     "rtdb/link/selftest/Equivalences.lean", "tla/Turns/cases.json", "rtdb/dependencies/append_groups/area.json",
                     "verus/fold/area.json", "verus/foreign_contracts/proof.rs"):
            file = root / "verification" / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.touch()
        (root / "verification/rtdb/link/specs.json").write_text("{}", encoding="utf-8")
        (root / "verification/verus/fold/proof.rs").write_text("// lean-link: fold\nfn step() {}\n", encoding="utf-8")
        assert sorted(source_ids(root)) == sources

    rows = [{"id": name, "status": "unproved"} for name in sources]
    manifest = {"schema": SCHEMA, "owner": OWNER, "about": ABOUT, "areas": rows}

    def judge(ids=sources, **changes):
        return problems(json.dumps(manifest | changes, indent=2) + "\n", ids)

    assert judge() == []
    for status in ("pass", "fail"):
        assert judge(areas=[row | {"status": status} for row in rows]) == []
    text = json.dumps(manifest)
    controls = (
        ("duplicate field", problems(text.replace('"owner":', '"owner": "rtdb", "owner":'), sources)),
        ("duplicate field", problems(text.replace('"id":', '"id": "other", "id":', 1), sources)),
        ("of the form", judge(schema="verification/v2")),
        ("of the form", judge(extra=True)),
        ("state its owner", judge(owner="logkeeper")),
        ("state its owner", judge(about="")),
        ("nonempty", judge(areas=[])),
        ("only an id", judge(areas=[rows[0] | {"path": "proof.rs"}])),
        ("invalid id", judge(areas=[rows[0] | {"id": "lean/../fold"}])),
        ("unknown status", judge(areas=[rows[0] | {"status": "pending"}])),
        ("not sorted", judge(areas=rows[::-1])),
        ("duplicate id verus/fold in the manifest", judge(areas=rows + rows[-1:])),
        ("duplicate id verus/fold in the sources", judge(sources + sources[-1:])),
        ("leaves out verus/fold", judge(areas=rows[:-1])),
        ("has no source", judge(sources[:-1])),
        ("not written", problems(text, sources)),
    )
    for wording, found in controls:
        assert any(wording in problem for problem in found), (wording, found)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--selftest", action="store_true")
    options = parser.parse_args()
    if options.selftest:
        selftest()
        return 0
    root = options.root
    try:
        text = (root / MANIFEST).read_text(encoding="utf-8")
        found = problems(text, source_ids(root))
    except (OSError, ValueError) as error:
        found = [str(error)]
    for problem in found:
        print(f"verification-contract: {problem}", file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
