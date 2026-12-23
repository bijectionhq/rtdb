"""Export the transitions of each actor core from the running code and check them with TLC.

usage: TLA2TOOLS_JAR=<tla2tools.jar> check.py [actor ...]

An actor is a directory here with `<actor>.tla`, its configurations and `cases.json`: the crate and the tests that write
the transitions, the baseline that must hold, and for each control the text of the violation that TLC must report.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def export(cases, directory):
    subprocess.run(
        ["cargo", "test", "--locked", "-p", cases["crate"], "--lib", "--", "--exact", *cases["export"]],
        cwd=ROOT, env={**os.environ, "RTDB_TLA_EXPORT": str(directory)}, check=True,
    )
    # Each test writes one module. A renamed test runs nothing and still passes.
    written = len(list(directory.glob("*.tla")))
    if written != len(cases["export"]):
        raise ValueError(f"{cases['export']} wrote {written} modules")


def run_tlc(jar, directory, actor, config, violation):
    """The baseline has no `violation` and must end without an error."""
    result = subprocess.run(
        ["java", "-XX:+UseParallelGC", "-cp", jar, "tlc2.TLC", "-workers", "1", "-noGenerateSpecTE",
         "-metadir", str(directory / f"{config}.states"), "-config", config, f"{actor}.tla"],
        cwd=directory, text=True, capture_output=True, timeout=300,
    )
    if violation is None:
        passed = result.returncode == 0 and "No error has been found" in result.stdout
    else:
        passed = result.returncode != 0 and violation in result.stdout
    return config, passed, result.stdout + result.stderr


def check(jar, actor):
    source = HERE / actor
    cases = json.loads((source / "cases.json").read_text())
    with tempfile.TemporaryDirectory(prefix="rtdb-tla-") as scratch:
        directory = Path(scratch)
        export(cases, directory)
        for path in [*HERE.glob("*.tla"), *source.glob("*.tla"), *source.glob("*.cfg")]:
            shutil.copy(path, directory)
        expected = {cases["baseline"]: None, **cases["controls"]}
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda case: run_tlc(jar, directory, actor, *case), expected.items()))
    for config, passed, output in results:
        print(f"{actor}/{config}: {'as expected' if passed else 'UNEXPECTED'}")
        if not passed:
            print(output, file=sys.stderr)
    return all(passed for _, passed, _ in results)


def main():
    jar = os.environ.get("TLA2TOOLS_JAR")
    if not jar:
        raise SystemExit("TLA2TOOLS_JAR must name tla2tools.jar")
    actors = sys.argv[1:] or sorted(path.parent.name for path in HERE.glob("*/cases.json"))
    return 0 if all([check(str(Path(jar).resolve()), actor) for actor in actors]) else 1


if __name__ == "__main__":
    sys.exit(main())
