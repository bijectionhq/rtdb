# W5 iid-nibble-cases-landed

- SHA: `a781b8d1155c9847973e7aecd64431952687dcbf`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 55.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse, os, runpy, sys, tempfile
from pathlib import Path
sys.path.insert(0, "verification")
runner = runpy.run_path("verification/run.py")
cases = [case for case in runner["registered_cases"]() if case["name"].startswith("lean-trie-wire-paths-")]
assert len(cases) == 3
os.environ["ELAN_TOOLCHAIN"] = os.environ["RTDB_LEAN_TOOLCHAIN"]
with tempfile.TemporaryDirectory(prefix="rtdb-repr-wire-path-cases-") as temporary:
    directory = Path(temporary)
    logs = directory / "logs"
    logs.mkdir()
    args = argparse.Namespace(lean=os.environ["RTDB_LEAN"], evidence=logs)
    try:
        runner["verify_registered"](args, directory / "cases", cases, "lean")
    except ValueError:
        for log in sorted(logs.glob("*.stdout")):
            print(log.read_text(), flush=True)
        raise
'` (.): exit 0

Result: PASS
