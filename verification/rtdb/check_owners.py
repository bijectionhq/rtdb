"""Resolve one lane for every wave path and reject ambiguous assignments."""

import argparse
from collections import defaultdict
import csv
from pathlib import Path
import re
import sys

from check_inventory import LANES, inventory, tracked_paths
from gate import ERRORS, HERE
from run_area import manifests

FIELDS = ("pattern", "owner")
SCOPE = (
    "rust/crates", "rust/Cargo.toml", "rust/Cargo.lock", "server", "verification",
    "dev/lean", "dev/tla", "dev/doc", "allium", ".github/workflows/rtdb-kernel.yml",
)
W8 = "codex/funded-recovery-hosted-integration"
MULTI = re.compile(
    r"^(?:rust/crates/(?:db|multi|node|lineage)/"
    r"|(?:rust/crates/)?server/src/(?:multi/|multi\.rs$|custody_provider\.rs$))"
)


def owner_rules():
    with (HERE / "OWNERS.tsv").open(newline="") as file:
        reader = csv.DictReader(file, delimiter="\t")
        if tuple(reader.fieldnames or ()) != FIELDS:
            raise ValueError(f"OWNERS.tsv columns must be {', '.join(FIELDS)}")
        exact = defaultdict(list)
        prefixes = defaultdict(list)
        for line, row in enumerate(reader, 2):
            pattern, lane = row["pattern"], row["owner"]
            if not pattern or lane not in LANES or pattern.startswith("/") or ".." in Path(pattern).parts:
                raise ValueError(f"OWNERS.tsv:{line}: invalid pattern or lane")
            if pattern.endswith("/**"):
                prefixes[pattern[:-2]].append(lane)
            elif pattern.endswith("*"):
                prefixes[pattern[:-1]].append(lane)
            elif "*" not in pattern:
                exact[pattern].append(lane)
            else:
                raise ValueError(f"OWNERS.tsv:{line}: invalid wildcard")
        for group in (exact, prefixes):
            for pattern, lanes in group.items():
                if len(lanes) != 1:
                    raise ValueError(f"{pattern}: ambiguous owners {', '.join(lanes)}")
        return exact, prefixes


def owner_of(path, rules):
    exact, prefixes = rules
    if path in exact:
        return exact[path][0]
    matches = [prefix for prefix in prefixes if path.startswith(prefix)]
    if not matches:
        raise ValueError(f"{path}: no wave owner")
    return prefixes[max(matches, key=len)][0]


def check(paths, rules):
    for path in sorted(paths):
        owner = owner_of(path, rules)
        if MULTI.match(path) and owner != W8:
            raise ValueError(f"{path}: Multi lane owns this path")
    for (path, area), row in inventory().items():
        if area == "-" and row["state"] == "active" and owner_of(path, rules) != row["owner"]:
            raise ValueError(f"{path}: owner disagrees with inventory")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", help="look up paths, including planned files")
    parser.add_argument("--verus-owners", action="store_true", help="show the lanes whose sources each area includes")
    args = parser.parse_args()
    try:
        rules = owner_rules()
        if args.paths:
            for path in args.paths:
                print(f"{path}\t{owner_of(path, rules)}")
        elif args.verus_owners:
            from run_area import area_inputs

            for area, manifest in manifests().items():
                sources = {str(path.relative_to(HERE.parents[1])) for path in area_inputs(manifest)}
                owners = {owner_of(path, rules) for path in sources if not path.startswith("verification/verus/")}
                owners.add(owner_of(str(manifest.relative_to(HERE.parents[1])), rules))
                print(f"{area}\t{','.join(sorted(owners))}")
        else:
            paths = tracked_paths(*SCOPE)
            check(paths, rules)
            print(f"{len(paths)} wave paths resolve to one lane each")
        return 0
    except ERRORS as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
