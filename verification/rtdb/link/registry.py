"""Read the Link registry from the markers beside each Rust definition.

A `lean-link` comment directly above a function registers it:

    // lean-link: root_cover = RTDB.Recovery.Cover.admits
    // lean-link: root_cover

The marker names the area and the Lean reference. Without a reference it
registers a helper. Above a struct or an enum it names a Rust carrier that the
emitter declares from source. The file and the name come from the source, so
moving a definition carries its registration along and deleting one leaves a
marker that is refused. Datum's sources cannot carry consumer markers, so
their registrations live in specs.json.
"""

import json
from pathlib import Path
import re
import subprocess
import sys

LINK = Path(__file__).resolve().parent
ROOT = LINK.parents[2]
SELFTEST = "verification/rtdb/link/selftest"
RUST_ROOTS = ("rust", "verification")
WORD = "lean-link"
NAME = r"[A-Za-z_][A-Za-z_0-9]*"
# A comment that starts with the word must be a marker. Doc text and string literals may name it.
INTENDED = re.compile(rf"\s*//\s*{WORD}\b")
MARKER = re.compile(rf"[ \t]*// {WORD}: (?P<area>[a-z][a-z_0-9]*)(?: = (?P<lean>\S+))?")
ITEM = re.compile(
    rf"[ \t]*(?:#\[[^\]\n]*\][ \t]*)*(?:[a-z][a-z_]*(?:\((?:in )?[\w:]+\))?[ \t]+)*"
    rf"(?P<kind>fn|struct|enum|type)[ \t]+(?P<name>{NAME})\b"
)


class RegistryError(ValueError):
    """A registration that does not name exactly one definition."""


def file_registrations(path, source):
    """Yield each marker of one file as (line, area, item kind, name, Lean reference)."""
    pending = []
    for number, line in enumerate(source.splitlines(), 1):
        if INTENDED.match(line):
            marker = MARKER.fullmatch(line.rstrip())
            if not marker:
                raise RegistryError(f"{path}:{number}: expected `// {WORD}: <area>[ = <Lean name>]`")
            pending.append((number, marker))
        elif pending:
            item = ITEM.match(line)
            if not item:
                break
            for at, marker in pending:
                if item["kind"] != "fn" and marker["lean"]:
                    raise RegistryError(f"{path}:{at}: a type marker names its area alone")
                yield at, marker["area"], item["kind"], item["name"], marker["lean"]
            pending = []
    if pending:
        raise RegistryError(f"{path}:{pending[0][0]}: the marker is not directly above a definition")


def marked_files(root, roots):
    """The Rust files that hold a marker, tracked or not, outside ignored build output."""
    present = [name for name in roots if (root / name).is_dir()]
    if not present:
        return []
    # `--untracked` skips every ignored path, a tracked one too, so tracked files are searched by themselves.
    scopes = ([], ["--untracked"]) if (root / ".git").exists() else (["--no-index"],)
    files = set()
    for scope in scopes:
        found = subprocess.run(
            ["git", "grep", *scope, "-l", "-z", "-F", "-e", WORD, "--", *(f"{name}/*.rs" for name in present)],
            cwd=root, capture_output=True, text=True, check=False,
        )
        if found.returncode not in (0, 1):
            raise RegistryError(f"could not search {root} for Link markers: {found.stderr.strip()}")
        files.update(filter(None, found.stdout.split("\0")))
    return sorted(files)


def load_specs(root=ROOT, *, selftest=False):
    """The registry as {area: {source: {function: Lean reference}}}, with an area's
    declared Rust carriers under `types` as {source: [name]}."""
    link = root / "verification/rtdb/link"
    paths = marked_files(root, (SELFTEST,)) if selftest else [
        path for path in marked_files(root, RUST_ROOTS) if not path.startswith(f"{SELFTEST}/")
    ]
    areas = {} if selftest else json.loads((link / "specs.json").read_text(encoding="utf-8"))
    for area, files in areas.items():
        for path, names in files.items():
            if not re.fullmatch(r"datum/geometry/src/(?:\w+/)*\w+\.rs", path) or not names:
                raise RegistryError(f"{area}: specs.json may only register pinned Datum geometry modules")
            for name, reference in names.items():
                if not re.fullmatch(NAME, name) or not re.fullmatch(r"RTDB(?:\.\w+)+", reference):
                    raise RegistryError(f"{area}: invalid Datum link {name} = {reference}")
    for path in paths:
        for line, area, kind, name, lean in file_registrations(path, (root / path).read_text(encoding="utf-8")):
            files = areas.setdefault(area, {})
            if kind == "fn":
                names = files.setdefault(path, {})
                if name in names:
                    raise RegistryError(f"{path}:{line}: {area} already registers {name}")
                names[name] = lean
            else:
                names = files.setdefault("types", {}).setdefault(path, [])
                if name in names:
                    raise RegistryError(f"{path}:{line}: {area} already declares {name}")
                names.append(name)
    if selftest:
        return areas
    for area in areas:
        if not (link / "areas" / area / "Equivalences.lean").is_file():
            raise RegistryError(f"a marker names {area}, which has no Link area")
    return dict(sorted(areas.items()))


def links(root=ROOT):
    """Every registration with a Lean reference, plus mechanically verified
    Verus-contract and proof-bridge bindings, for the production census."""
    specs = load_specs(root)
    direct = {
        (path, name): lean
        for files in specs.values() for path, names in files.items() if path != "types"
        for name, lean in names.items() if lean
    }
    link_dir = str(LINK)
    added = link_dir not in sys.path
    if added:
        sys.path.insert(0, link_dir)
    try:
        import contract_links
    finally:
        if added and link_dir in sys.path:
            sys.path.remove(link_dir)
    derived = contract_links.derived_links_map(root, specs)
    return {**derived, **direct}


if __name__ == "__main__":
    print(json.dumps(load_specs(), indent=2))
