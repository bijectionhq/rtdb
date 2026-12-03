# W5 compaction-group-retirement-landed

- SHA: `c5474448f4a5a254be004b7e2bc9e69e144275d4`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 54.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'exec('"'"'import argparse, os, runpy, sys, tempfile\nfrom pathlib import Path\nsys.path.insert(0, "verification")\nrunner = runpy.run_path("verification/run.py")\nselected = {"tlc-complete-compaction-group", "tlc-compaction-group-early-child", "tlc-compaction-group-early-parent", "tlc-compaction-group-pending-write", "tlc-compaction-group-reachable"}\ncases = [case for case in runner["registered_cases"]() if case["name"] in selected]\nassert {case["name"] for case in cases} == selected\nassert all(case["source"] == "verification/tla/RTDBCompaction.tla" for case in cases)\nwork = tempfile.TemporaryDirectory(prefix="rtdb-w5-group-retirement-")\ndirectory = Path(work.name)\nlogs = directory / "logs"\nlogs.mkdir()\nargs = argparse.Namespace(java=os.environ["RTDB_JAVA"], tlc=os.environ["RTDB_TLC"], evidence=logs)\ntry:\n    runner["verify_registered"](args, directory / "cases", cases, "tlc")\nexcept (ValueError, RuntimeError):\n    for result in sorted(logs.glob("*.stdout"), key=lambda path: path.stat().st_mtime)[-1:]:\n        print(result.read_text())\n    raise\nfinally:\n    work.cleanup()'"'"')'` (.): exit 0

Result: PASS
