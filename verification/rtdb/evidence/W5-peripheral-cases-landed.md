# W5 peripheral-cases-landed

- SHA: `48f4879a30380955686c6b9dc92586667bd2fe8d`
- Host: `sachas-mini.home`
- Range: `HEAD~1..HEAD`
- Worktree changes: none
- free_disk_gib: 76.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import argparse, os, runpy, sys, tempfile; from pathlib import Path; sys.path.insert(0, "verification"); runner = runpy.run_path("verification/run.py"); prefixes = ("lean-compaction-merge-", "lean-compaction-planner-", "lean-memory-trie-", "lean-live-row-address-", "lean-run-encoding-", "lean-trie-wire-paths-"); cases = [case for case in runner["registered_cases"]() if case["name"].startswith(prefixes)]; assert {p for p in prefixes if any(c["name"].startswith(p) for c in cases)} == set(prefixes); os.environ["ELAN_TOOLCHAIN"] = os.environ["RTDB_LEAN_TOOLCHAIN"]; work = tempfile.TemporaryDirectory(prefix="rtdb-repr-cases-"); directory = Path(work.name); logs = directory / "logs"; logs.mkdir(); args = argparse.Namespace(lean=os.environ["RTDB_LEAN"], evidence=logs); runner["verify_registered"](args, directory / "cases", cases, "lean"); work.cleanup()'` (.): exit 0

Result: PASS
