# W5 layout-cases-landed

- SHA: `56658a83a7c157d38b619fa9721b460a5d500ac8`
- Host: `sachas-mini.home`
- Range: `HEAD~2..HEAD`
- Worktree changes: none
- free_disk_gib: 94.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse, os, runpy, sys, tempfile; from pathlib import Path; sys.path.insert(0, "verification"); runner = runpy.run_path("verification/run.py"); cases = [case for case in runner["registered_cases"]() if case["name"].startswith(("lean-leaf-runs-", "lean-trie-sibling-order-"))]; assert len(cases) == 11; assert all("verification/lean/IidByteOrder.lean" not in runner["case_inputs"](case) for case in cases); os.environ["ELAN_TOOLCHAIN"] = os.environ["RTDB_LEAN_TOOLCHAIN"]; work = tempfile.TemporaryDirectory(prefix="rtdb-layout-cases-"); directory = Path(work.name); logs = directory / "logs"; logs.mkdir(); args = argparse.Namespace(lean=os.environ["RTDB_LEAN"], evidence=logs); runner["verify_registered"](args, directory / "cases", cases, "lean"); work.cleanup()'` (.): exit 0

Result: PASS
