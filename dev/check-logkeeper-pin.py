"""Refuse any Logkeeper pin site that names another commit than the workspace manifest.

`Cargo.toml`'s workspace dependencies are the one authority for the Logkeeper revision.
Every other site that selects Logkeeper must name that exact commit: both lock files, the keeper fleet's recorded
upstream module, the Lean proof dependency (declaration and manifest), and the persisted-name ledger.
When a site disagrees, the last line names the command that moves every site to the manifest's commit.
"""

from pathlib import Path
import shlex
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rust/release"))
from build import declared_logkeeper_source, locked_logkeeper_revision
from manifest import PERSISTED, composed_logkeeper_ref, persisted_logkeeper_ref, proof_logkeeper_ref


def pin_sites(root, names):
    yield "Cargo.lock", lambda: locked_logkeeper_revision(root / "Cargo.lock", names)
    yield "bench/Cargo.lock", lambda: locked_logkeeper_revision(root / "bench/Cargo.lock")
    yield "aws/terraform/rtdb-cell/keeper-fleet/UPSTREAM", lambda: composed_logkeeper_ref(root)
    yield "verification/rtdb/lakefile.lean and lake-manifest.json", lambda: proof_logkeeper_ref(root)
    yield PERSISTED, lambda: persisted_logkeeper_ref(root)


def failures(root, pin, names):
    for site, revision in pin_sites(root, names):
        try:
            named = revision()
        except (OSError, KeyError, ValueError) as error:
            yield f"{site}: logkeeper-pin: {error}"
            continue
        if named != pin:
            yield f"{site}: logkeeper-pin: names Logkeeper {named}, Cargo.toml pins {pin}"


def repair(root, pin):
    return (f"logkeeper-pin: to repair, run in a Bijection checkout: python3 verification/gate/pin_sync.py "
            f"--apply --logkeeper {pin} --rtdb-repo {shlex.quote(str(root))}")


def main():
    try:
        pin, names = declared_logkeeper_source(ROOT)
    except (OSError, KeyError, ValueError) as error:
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
