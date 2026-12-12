"""Report new static check failures in the RTDB working tree."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
GRAPH = "tools/crate-graph"
BASELINE = ROOT / "dev/check-static-baseline.json"
CHECKS = (
    ("shell", "verification/rtdb/shell_gate.py", ("--missing-only",)),
    ("layering", f"{GRAPH}/ideal.py", ("--meta", "-")),
    ("cycles", f"{GRAPH}/cyclegate.py", ("--meta", "-", "--json")),
    ("persisted", f"{GRAPH}/persisted.py", ("--meta", "-", "--check", "--json")),
)


def run(script, args, stdin=None):
    # shell_gate.py imports peer modules directly.
    isolation = "-E" if script.endswith("/shell_gate.py") else "-I"
    return subprocess.run(
        [sys.executable, isolation, "-B", script, *args], cwd=ROOT, input=stdin,
        capture_output=True, encoding="utf-8",
    )


def diagnostics(check, meta):
    name, script, args = check
    result = run(script, args, meta if "--meta" in args else "")
    output = result.stderr if name == "shell" else result.stdout
    if result.returncode not in (0, 1) or (name != "shell" and result.stderr):
        raise ValueError(f"{script} exited {result.returncode}\n{result.stderr}{result.stdout}".rstrip())

    if "--json" in args:
        problems = json.loads(output)
    else:
        problems = output.splitlines()
    if bool(problems) != bool(result.returncode):
        raise ValueError(f"{script} returned inconsistent diagnostics (exit {result.returncode}): {output!r}")
    return problems if isinstance(problems, dict) else {problem: problem for problem in problems}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--print-baseline", action="store_true", help="print the current failure keys for review")
    args = parser.parse_args()
    try:
        baseline = {}
        if not args.print_baseline:
            baseline = json.loads(BASELINE.read_text(encoding="utf-8"))
            if not isinstance(baseline, dict) or baseline.keys() != {name for name, _, _ in CHECKS} or any(
                not isinstance(keys, list) or not all(isinstance(key, str) for key in keys)
                for keys in baseline.values()
            ):
                raise ValueError(f"invalid static check baseline: {BASELINE}")

        meta = run(f"{GRAPH}/meta_from_manifests.py", (str(ROOT),))
        if meta.returncode:
            raise ValueError(f"manifest metadata exited {meta.returncode}\n{meta.stderr}".rstrip())

        with ThreadPoolExecutor(max_workers=len(CHECKS)) as workers:
            results = {
                check[0]: workers.submit(diagnostics, check, meta.stdout)
                for check in CHECKS
            }
            failed = False
            for name, result in results.items():
                try:
                    problems = result.result()
                except (OSError, ValueError) as error:
                    print(f"static checks: {error}", file=sys.stderr)
                    failed = True
                    continue
                if args.print_baseline:
                    baseline[name] = sorted(problems)
                else:
                    for problem in sorted(problems.keys() - set(baseline[name])):
                        print(problems[problem], file=sys.stderr)
                        failed = True
        if failed:
            return 1
        if args.print_baseline:
            print(json.dumps(baseline, ensure_ascii=False, indent=2))
        else:
            print("Static checks passed")
        return 0
    except (OSError, ValueError) as error:
        print(f"static checks: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
