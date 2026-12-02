#!/usr/bin/env python3
"""Check that each selected Lean mutation fails at its named obligation."""

import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile


PARAMS = Path("RTDB/System/Params.lean")
ASSUMPTIONS = Path("RTDB/System/Assumptions.lean")
CONTROLS = Path("RTDB/System/Controls.lean")


@dataclass(frozen=True)
class Control:
    name: str
    source: Path
    before: str
    after: str
    proof: Path
    theorem: str
    diagnostic: str


CONTROLS_TO_RUN = (
    Control(
        "short-custody-quiet", PARAMS,
        "custody_quiet_margin : 4 * ceilMillis writerQuiet ≤ custodyQuietMs",
        "custody_quiet_margin : ceilMillis writerQuiet ≤ custodyQuietMs",
        PARAMS, "custody_quiet_covers_writer",
        "Type mismatch: After simplification, term",
    ),
    Control(
        "short-erasure-deadline", PARAMS,
        "+ 2 * uncertainty.microseconds * minimumRate",
        "+ 0 * uncertainty.microseconds * minimumRate",
        PARAMS, "arm_budget_positive",
        "omega could not prove the goal",
    ),
    Control(
        "volatile-kafka", ASSUMPTIONS,
        "(config.rackDiverseIsr || config.hasFlushBound)", "true",
        CONTROLS, "unqualified_kafka_is_refused_at_open",
        "Tactic `decide` proved that the proposition",
    ),
)


def declaration_lines(source, name):
    lines = source.splitlines()
    start = next((index for index, line in enumerate(lines, 1)
                  if line.startswith(f"theorem {name} ")), None)
    if start is None:
        raise ValueError(f"missing control theorem {name}")
    end = next((index for index, line in enumerate(lines[start:], start + 1)
                if line and not line[0].isspace()), len(lines) + 1)
    return range(start, end)


def shadow_baseline(destination, build, source):
    def omit_mutated_artifacts(directory, names):
        if Path(directory) == build / source.parent:
            return [name for name in names if name.startswith(f"{source.stem}.")]
        return []

    package = source.parts[0]
    shutil.copytree(build / package, destination / package, copy_function=os.symlink,
                    ignore=omit_mutated_artifacts)


def run(root, lake, lean_path, control):
    source = (root / control.source).read_text(encoding="utf-8")
    if source.count(control.before) != 1:
        raise ValueError(f"{control.name}: expected one mutation site in {control.source}")
    artifact = control.source.with_suffix(".olean")
    build = next((path for path in lean_path if (path / artifact).is_file()), None)
    if build is None:
        raise ValueError(f"{control.name}: build {artifact} before running controls")

    with tempfile.TemporaryDirectory(prefix="rtdb-system-control-") as directory:
        sandbox = Path(directory)
        shadow_baseline(sandbox, build, control.source)
        mutated = sandbox / control.source
        mutated.write_text(source.replace(control.before, control.after, 1), encoding="utf-8")
        search = os.pathsep.join(map(str, (sandbox, *lean_path)))
        command = [lake, "env", "env", f"LEAN_PATH={search}", "lean", f"--root={sandbox}", "-DwarningAsError=true"]

        proof = sandbox / control.proof
        if proof != mutated:
            subprocess.run([*command, "-o", str(mutated.with_suffix(".olean")), str(mutated)],
                           cwd=root, check=True)
            proof.write_bytes((root / control.proof).read_bytes())
        result = subprocess.run([*command, str(proof)], cwd=root, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        named = declaration_lines(proof.read_text(encoding="utf-8"), control.theorem)
        first_error = re.search(r"^(.+):(\d+):\d+: error: (.+)$", result.stdout, re.MULTILINE)
        if (result.returncode != 1 or first_error is None
                or Path(first_error[1]).resolve() != proof.resolve()
                or int(first_error[2]) not in named
                or not first_error[3].startswith(control.diagnostic)):
            raise ValueError(f"{control.name}: expected {control.diagnostic!r} in {control.theorem}\n{result.stdout}")
        print(f"{control.name}: rejected at {control.theorem}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", default=str(Path.home() / ".elan/bin/lake"))
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[3])
    args = parser.parse_args()
    root = args.root.resolve()
    try:
        search = subprocess.check_output([args.lake, "env", "printenv", "LEAN_PATH"], cwd=root, text=True)
        lean_path = tuple((root / part).resolve() for part in search.strip().split(os.pathsep))
        for control in CONTROLS_TO_RUN:
            if not any((path / control.proof.with_suffix(".olean")).is_file() for path in lean_path):
                raise ValueError(f"{control.name}: build {control.proof.with_suffix('.olean')} before running controls")
            run(root, args.lake, lean_path, control)
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
