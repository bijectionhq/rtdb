"""Export the whole-cell registry from Lean."""

import argparse
import os
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
PACKAGE = HERE.parents[1]
REGISTRY = HERE / "REGISTRY.md"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--emit-registry", action="store_true")
    mode.add_argument("--check-registry", action="store_true")
    mode.add_argument("--emit-targets", choices=("phase1a-red", "phase1a", "phase1b"))
    args = parser.parse_args()
    lake = os.environ.get("RTDB_LAKE", str(Path.home() / ".elan/bin/lake"))
    command = [lake, "env", "lean", "--run", "RTDB/System/Sim/RegistryMain.lean"]
    if args.emit_targets:
        rendered = subprocess.check_output([*command, "targets", args.emit_targets], cwd=PACKAGE)
        sys.stdout.buffer.write(rendered)
        return 0
    rendered = subprocess.check_output(command, cwd=PACKAGE)
    if args.emit_registry:
        REGISTRY.write_bytes(rendered)
        return 0
    if not REGISTRY.is_file() or REGISTRY.read_bytes() != rendered:
        print("REGISTRY.md differs from the Lean fault registry", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
