"""Export the transitions of each actor core from the running code and check them with TLC.

usage: check.py [--tools | actor ...]

TLC comes from the shared cache. `TLA2TOOLS_JAR` names another one, and `--tools` only asks whether there is one.
A configuration that passed on these exact modules is not run again, on any machine.

An actor is a directory here with `<actor>.tla`, its configurations and `cases.json`: the crate and the tests that write
the transitions, the baseline that must hold, and for each control the text of the violation that TLC must report.
A model of a protocol that no single core carries out exports nothing, and its crate is the one that it is about.
"""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent / "rtdb"))
from proof_cache import CaseRecord, compute_key, find_java, shared_tool  # noqa: E402

# TLA+ Tools v1.8.0, TLC 2026.12.16.022133.
JAR_SHA256 = "b6cd3c359d6b9f5ee8af6699fb8e0e87606cbbff644954fbe79fd8f4b68da6f7"


def export(cases, directory):
    # Without a name after `--exact` cargo would run every test of the crate.
    if not cases["export"]:
        return
    subprocess.run(
        ["cargo", "test", "--locked", "-p", cases["crate"], "--lib", "--", "--exact", *cases["export"]],
        cwd=ROOT, env={**os.environ, "RTDB_TLA_EXPORT": str(directory)}, check=True,
    )
    # Each test writes one module. A renamed test runs nothing and still passes.
    written = len(list(directory.glob("*.tla")))
    if written != len(cases["export"]):
        raise ValueError(f"{cases['export']} wrote {written} modules")


def run_tlc(java, jar, directory, actor, config, violation):
    """The baseline has no `violation` and must end without an error."""
    result = subprocess.run(
        [java, "-XX:+UseParallelGC", "-cp", jar, "tlc2.TLC", "-workers", "1", "-noGenerateSpecTE",
         "-metadir", str(directory / f"{config}.states"), "-config", config, f"{actor}.tla"],
        cwd=directory, text=True, capture_output=True, timeout=300,
    )
    if violation is None:
        passed = result.returncode == 0 and "No error has been found" in result.stdout
    else:
        passed = result.returncode != 0 and violation in result.stdout
    return config, passed, result.stdout + result.stderr


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check(java, jar, actor):
    source = HERE / actor
    cases = json.loads((source / "cases.json").read_text())
    with tempfile.TemporaryDirectory(prefix="rtdb-tla-") as scratch:
        directory = Path(scratch)
        export(cases, directory)
        for path in [*HERE.glob("*.tla"), *source.glob("*.tla"), *source.glob("*.cfg")]:
            shutil.copy(path, directory)
        expected = {cases["baseline"]: None, **cases["controls"]}
        # The exported transitions are modules here too, so the key follows the code that they come from.
        record = CaseRecord("tla-v1", f"rtdb/{actor}", compute_key("tla-v1", {
            "jar": digest(Path(jar)), "judge": digest(Path(__file__)),
            "modules": {path.name: digest(path) for path in directory.glob("*.tla")},
        }))
        keys = {config: compute_key("configuration", {
            "config": config, "digest": digest(directory / config), "violation": violation,
        }) for config, violation in expected.items()}
        record.load(set(keys.values()))
        owed = {config: violation for config, violation in expected.items() if record.get(keys[config]) is None}
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda case: run_tlc(java, jar, directory, actor, *case), owed.items()))
        for config, passed, _ in results:
            if passed:
                record.pass_case(keys[config], {"passed": True})
        record.publish()
    for config in expected.keys() - owed.keys():
        print(f"{actor}/{config}: as expected, cached")
    for config, passed, output in results:
        print(f"{actor}/{config}: {'as expected' if passed else 'UNEXPECTED'}")
        if not passed:
            print(output, file=sys.stderr)
    return all(passed for _, passed, _ in results)


def main():
    jar = os.environ.get("TLA2TOOLS_JAR") or shared_tool(f"tools/tla2tools-{JAR_SHA256}.jar", JAR_SHA256)
    if not jar:
        raise SystemExit("the shared cache does not answer: TLA2TOOLS_JAR must name tla2tools.jar")
    java = find_java()
    if java is None:
        raise SystemExit("TLC needs Java")
    if sys.argv[1:] == ["--tools"]:
        return 0
    actors = sys.argv[1:] or sorted(path.parent.name for path in HERE.glob("*/cases.json"))
    return 0 if all([check(java, str(Path(jar).resolve()), actor) for actor in actors]) else 1


if __name__ == "__main__":
    sys.exit(main())
