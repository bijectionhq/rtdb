"""Refuse a site that links another Logkeeper commit than the workspace manifest, or targets another contract version.

`Cargo.toml`'s workspace dependencies are the one authority for the Logkeeper commit that RTDB links.
The workspace lock file and the contract statement describe that linked code, so they name that exact commit.
The keeper fleet and the Lean proof package have revisions of their own: the fleet has to speak a contract version that
the linked client accepts, and the Lean package has to target the linked version itself.
When a site disagrees, the last line names the command that moves every site to the manifest's commit.
"""

import json
from pathlib import Path
import shlex
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rust/release"))
from build import declared_logkeeper_source, locked_logkeeper_revision
from manifest import LOGKEEPER_MODULE, composed_logkeeper_ref, proof_target
from upstream_evidence import CONTRACT, Contract, linked_contract_ref, unique_fields

TOPOLOGY = "contracts/topology.json"


def check_topology(root):
    topology = json.loads((root / TOPOLOGY).read_bytes(), object_pairs_hook=unique_fields)
    module = topology["external_contracts"]["logkeeper"]
    if f"git::{module['repository']}//{module['module_path']}" != LOGKEEPER_MODULE:
        raise ValueError("the topology must name the Logkeeper cluster module")
    if module["revision"] != composed_logkeeper_ref(root):
        raise ValueError("the topology revision must match the keeper fleet")


def linked_sites(root, names):
    """The sites that describe the code that RTDB links."""
    yield "Cargo.lock", lambda: locked_logkeeper_revision(root / "Cargo.lock", names)
    yield CONTRACT, lambda: linked_contract_ref(root)


def contract_sites(root, pin):
    """The sites that have to fit the contract version of the linked code."""
    yield ("aws/terraform/rtdb-cell/keepers.tf",
           lambda: Contract(root, pin).keeper(composed_logkeeper_ref(root), "the keeper fleet"))
    yield TOPOLOGY, lambda: check_topology(root)
    yield "verification/rtdb/lakefile.lean and lake-manifest.json", lambda: proof_target(root, Contract(root, pin))


def failures(root, pin, names):
    for site, revision in linked_sites(root, names):
        try:
            named = revision()
        except (OSError, KeyError, TypeError, ValueError) as error:
            yield f"{site}: logkeeper-pin: {error}"
            continue
        if named != pin:
            yield f"{site}: logkeeper-pin: names Logkeeper {named}, Cargo.toml pins {pin}"
    for site, judge in contract_sites(root, pin):
        try:
            judge()
        except (OSError, KeyError, TypeError, ValueError) as error:
            yield f"{site}: logkeeper-pin: {error}"


def repair(root, pin):
    return (f"logkeeper-pin: to repair, run in a Bijection checkout: python3 verification/gate/pin_sync.py "
            f"--apply --logkeeper {pin} --rtdb-repo {shlex.quote(str(root))}")


def main():
    try:
        pin, names = declared_logkeeper_source(ROOT)
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f"logkeeper-pin: {error}", file=sys.stderr)
        return 1
    found = list(failures(ROOT, pin, names))
    if not found:
        return 0
    for failure in found:
        print(failure, file=sys.stderr)
    print(repair(ROOT, pin), file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
