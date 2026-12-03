# W5 compaction-history-case-landed

- SHA: `fa2ac42d1ecdf914646a4206547d4ef9e88b21e0`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse, os, runpy, sys, tempfile
from pathlib import Path
sys.path.insert(0, "verification")
runner = runpy.run_path("verification/run.py")
prefixes = ("lean-compaction-intervals-", "lean-compaction-repr-")
retained = {"lean-compaction-baseline", "lean-compaction-read-from-other-bucket", "lean-compaction-write-to-other-bucket"}
cases = [case for case in runner["registered_cases"]() if case["name"].startswith(prefixes) or case["name"] in retained]
assert len(cases) == 13
assert all("verification/lean/History.lean" not in runner["case_inputs"](case) for case in cases)
retry = os.environ.get("RTDB_W5_RETRY_HISTORY_CASES")
if retry == "read-control":
    resume = {"lean-compaction-repr-events", "lean-compaction-repr-denotation", "lean-compaction-read-from-other-bucket"}
    cases = [case for case in cases if case["name"] in resume]
os.environ["ELAN_TOOLCHAIN"] = os.environ["RTDB_LEAN_TOOLCHAIN"]
directory = Path(tempfile.mkdtemp(prefix="rtdb-w5-repr-compaction-cases-"))
print("Lean case logs:", directory, flush=True)
logs = directory / "logs"
logs.mkdir()
args = argparse.Namespace(lean=os.environ["RTDB_LEAN"], evidence=logs)
errors = []
for case in cases:
    try:
        runner["verify_lean_case"](args, directory / "cases", case)
    except ValueError as error:
        errors.append(str(error))
        print(error, flush=True)
if errors:
    sys.exit(1)
'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Repr RTDB.Reclaim.Compaction` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-named-verus.sJIDuV/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.Compaction` (verification/rtdb): exit 0

The full case selection ran three prerequisites, three baselines and seven negative controls.
The package build completed 52 jobs and the axiom audit checked 5,499 RTDB declarations.

Result: PASS
