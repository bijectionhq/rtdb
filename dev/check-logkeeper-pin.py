"""Refuse any Logkeeper pin site that names another commit than the workspace manifest.

`Cargo.toml`'s workspace dependencies are the one authority for the Logkeeper revision.
Every other site that selects Logkeeper must name that exact commit: both lock files, the keeper fleet's recorded
upstream module, the Lean proof dependency (declaration and manifest), and the persisted-name ledger.
"""

import json
from pathlib import Path
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rust/release"))
from build import locked_logkeeper_revision
from manifest import composed_logkeeper_ref, proof_logkeeper_ref

REPOSITORY = "https://github.com/bijectionhq/logkeeper.git"
PERSISTED = "tools/crate-graph/logkeeper-persisted.json"


def manifest_pin(root):
    dependencies = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["dependencies"]
    revisions = {spec.get("rev") for spec in dependencies.values() if isinstance(spec, dict) and spec.get("git") == REPOSITORY}
    if len(revisions) != 1 or None in revisions:
        raise ValueError(f"Cargo.toml: every Logkeeper workspace dependency must name one rev, found {sorted(map(str, revisions))}")
    return revisions.pop()


def pin_sites(root):
    yield "Cargo.lock", lambda: locked_logkeeper_revision(root / "Cargo.lock")
    yield "bench/Cargo.lock", lambda: locked_logkeeper_revision(root / "bench/Cargo.lock")
    yield "aws/terraform/rtdb-cell/keeper-fleet/UPSTREAM", lambda: composed_logkeeper_ref(root)
    yield "verification/rtdb/lakefile.lean and lake-manifest.json", lambda: proof_logkeeper_ref(root)
    yield PERSISTED, lambda: json.loads((root / PERSISTED).read_text())["revision"]


def failures(root):
    try:
        pin = manifest_pin(root)
    except (OSError, KeyError, ValueError) as error:
        yield f"logkeeper-pin: {error}"
        return
    for site, revision in pin_sites(root):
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
