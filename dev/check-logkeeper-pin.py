"""Refuse any Logkeeper pin site that names another commit than the workspace manifest.

`Cargo.toml`'s workspace dependencies are the one authority for the Logkeeper revision.
Every other site that selects Logkeeper must name that exact commit: both lock files, the keeper fleet's recorded
upstream module, the Lean proof dependency (declaration and manifest), and the persisted-name ledger.
"""

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rust/release"))
from build import declared_logkeeper_source, locked_logkeeper_revision
from manifest import composed_logkeeper_ref, proof_logkeeper_ref

PERSISTED = "tools/crate-graph/logkeeper-persisted.json"


def pin_sites(root, names):
    yield "Cargo.lock", lambda: locked_logkeeper_revision(root / "Cargo.lock", names)
    yield "bench/Cargo.lock", lambda: locked_logkeeper_revision(root / "bench/Cargo.lock")
    yield "aws/terraform/rtdb-cell/keeper-fleet/UPSTREAM", lambda: composed_logkeeper_ref(root)
    yield "verification/rtdb/lakefile.lean and lake-manifest.json", lambda: proof_logkeeper_ref(root)
    yield PERSISTED, lambda: json.loads((root / PERSISTED).read_text())["revision"]


def failures(root):
    try:
        pin, names = declared_logkeeper_source(root)
    except (OSError, KeyError, ValueError) as error:
        yield f"logkeeper-pin: {error}"
        return
    for site, revision in pin_sites(root, names):
        try:
            named = revision()
        except (OSError, KeyError, ValueError) as error:
            yield f"{site}: logkeeper-pin: {error}"
            continue
        if named != pin:
            yield f"{site}: logkeeper-pin: names Logkeeper {named}, Cargo.toml pins {pin}"


def main():
    found = list(failures(ROOT))
    for failure in found:
        print(failure, file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
