"""Reject removed topology imports, identifiers, and crate paths."""

import re
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools/crate-graph"))
from cg import blank

CRATES = ROOT / "rust/crates"
GEOMETRY = CRATES / "geometry/src/topology/relation.rs"
REMOVED = re.compile(
    r"\brtdb_shard\w*\b|\b(?:Plane|NoPlane|PlaneRequest|PlaneAnswer|WriterShards|ShardPlane|"
    r"FollowerHome|OwnerFeedHome|home_port|plane_state|is_sharded|PlacedHead|ShardId|"
    r"HeadArm|PlacedArm|HeadDecisions|CutVerifier|PlacedEvidence|ShardRoot|ShardBase)\b"
)
REMOVED_CRATES = ("shard", "shard-api", "shard-proof")


def main():
    clean = True
    for dirname in REMOVED_CRATES:
        if (CRATES / dirname).exists():
            print(f"Removed crate present: {dirname}", file=sys.stderr)
            clean = False
    for path in sorted(CRATES.rglob("*.rs")):
        source = blank(path.read_text())
        for match in REMOVED.finditer(source):
            if path == GEOMETRY and match[0] == "Plane":
                continue
            line = source.count("\n", 0, match.start()) + 1
            print(f"{path.relative_to(ROOT)}:{line}: removed identifier {match[0]}", file=sys.stderr)
            clean = False
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
