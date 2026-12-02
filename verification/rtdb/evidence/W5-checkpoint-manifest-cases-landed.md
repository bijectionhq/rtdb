# W5 checkpoint-manifest-cases-landed

- SHA: `8c10e4fc78b677f92446ed2e75eeb4590514c7e2`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 77.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse, os, runpy, sys, tempfile
from pathlib import Path
sys.path.insert(0, "verification")
runner = runpy.run_path("verification/run.py")
cases = [case for case in runner["registered_cases"]() if case["name"].startswith("lean-checkpoint-table-manifest-")]
assert len(cases) == 3
os.environ["ELAN_TOOLCHAIN"] = os.environ["RTDB_LEAN_TOOLCHAIN"]
with tempfile.TemporaryDirectory(prefix="rtdb-repr-checkpoint-cases-") as temporary:
    directory = Path(temporary)
    logs = directory / "logs"
    logs.mkdir()
    args = argparse.Namespace(lean=os.environ["RTDB_LEAN"], evidence=logs)
    runner["verify_registered"](args, directory / "cases", cases, "lean")
'` (.): exit 0

Result: PASS
